"""Agent Runtime 端口契约合规自检套件（供存量自有表与自定义适配器做同构验收）。"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone

from tidaltolabs.agent_protocol import (
    ArtifactRef,
    AsyncTaskRecord,
    CanonicalMessage,
    TextBlock,
    ToolAuditRecord,
    ToolCallBlock,
    ToolResultBlock,
    TurnAuditRecord,
)

from tidaltolabs.agent_runtime._testing_fakes import (
    InMemoryEmptyReplyFallbackPort,
    InMemoryObjectStorageBackend,
    InMemoryToolResultPairingPort,
    InMemoryTurnPorts,
)
from tidaltolabs.agent_runtime.artifacts import ArtifactStore
from tidaltolabs.agent_runtime.audit import AuditStore
from tidaltolabs.agent_runtime.checkpoint_ports import (
    CanaryRoutingRule,
    CheckpointRecord,
    CheckpointStore,
    EvolveRunRecord,
    EvolveRunStore,
    InMemoryCheckpointStore,
    InMemoryEvolveRunStore,
    RuntimeRoutingPolicy,
)
from tidaltolabs.agent_runtime.errors import (
    ArtifactSecurityError,
    CheckpointConflictError,
    ConversationAccessError,
)
from tidaltolabs.agent_runtime.hitl_store import HitlDraft, HitlDraftStore
from tidaltolabs.agent_runtime.ports import (
    TOOL_RESULT_PLACEHOLDER_META_KEY,
    BatchToolResultPairingPort,
    EmptyReplyFallbackPort,
    PreparedTurn,
    TaskLedgerPort,
    ToolResultPairingPort,
    ToolResultUpsertItem,
    TurnContextLoader,
    TurnHistoryPort,
    TurnLoadRequest,
    default_upsert_tool_results,
)
from tidaltolabs.agent_runtime.stores import ConversationStore, InMemoryConversationStore


async def verify_history_port_contract(
    history: TurnHistoryPort,
    *,
    conversation_uid: str | None = None,
    user_id: str | int | None = None,
    other_user_id: str | int | None = None,
    check_owner_isolation: bool = False,
) -> None:
    """校验 TurnHistoryPort 最小历史读写与可选属主隔离契约（支持自有消息表同构验证）。"""
    cid = conversation_uid or f"conv_contract_{uuid.uuid4().hex[:8]}"
    m1 = CanonicalMessage(id=f"m1_{uuid.uuid4().hex[:6]}", role="user", blocks=[TextBlock(text="第一条")])
    m2 = CanonicalMessage(id=f"m2_{uuid.uuid4().hex[:6]}", role="assistant", blocks=[TextBlock(text="第二条")])
    m3 = CanonicalMessage(id=f"m3_{uuid.uuid4().hex[:6]}", role="user", blocks=[TextBlock(text="第三条")])
    await history.append_messages(cid, [m1, m2, m3], user_id=user_id)

    recent_all = await history.get_recent_messages(cid, limit=10, user_id=user_id)
    assert len(recent_all) >= 3, "append_messages 后 get_recent_messages 必须能读回消息"
    assert [m.blocks[0].text for m in recent_all[-3:] if isinstance(m.blocks[0], TextBlock)] == [
        "第一条",
        "第二条",
        "第三条",
    ], "get_recent_messages 必须保持正序排列"

    recent_two = await history.get_recent_messages(cid, limit=2, user_id=user_id)
    assert len(recent_two) == 2, "get_recent_messages(limit=2) 必须截取最近 2 条"

    if check_owner_isolation and user_id is not None and other_user_id is not None:
        try:
            await history.get_recent_messages(cid, limit=5, user_id=other_user_id)
        except ConversationAccessError:
            pass
        else:
            raise AssertionError("跨用户 get_recent_messages 必须抛出 ConversationAccessError")
        try:
            await history.append_messages(cid, [m1], user_id=other_user_id)
        except ConversationAccessError:
            pass
        else:
            raise AssertionError("跨用户 append_messages 必须抛出 ConversationAccessError")


async def verify_conversation_store_contract(
    store: ConversationStore,
    *,
    user_id: str | int = "contract_user",
    other_user_id: str | int = "contract_other",
) -> None:
    """校验完整 ConversationStore 端口契约（含多租户属主隔离、滚动摘要与交付卡片幂等）。"""
    cid = f"conv_full_{uuid.uuid4().hex[:8]}"
    created = await store.create_conversation(cid, user_id=user_id, mode="default", title="契约测试会话")
    assert created.conversation_uid == cid

    fetched_owner = await store.get_conversation(cid, user_id=user_id)
    assert fetched_owner is not None
    fetched_other = await store.get_conversation(cid, user_id=other_user_id)
    assert fetched_other is None, "get_conversation(user_id=...) 必须隔离非属主访问"

    await store.update_conversation(cid, rolling_summary="摘要v1")
    updated = await store.get_conversation(cid)
    assert updated is not None and updated.rolling_summary == "摘要v1"

    await verify_history_port_contract(
        store,
        conversation_uid=cid,
        user_id=user_id,
        other_user_id=other_user_id,
        check_owner_isolation=True,
    )

    task_uid = f"tsk_{uuid.uuid4().hex[:8]}"
    card = CanonicalMessage(id=f"d_{uuid.uuid4().hex[:6]}", role="assistant", blocks=[TextBlock(text="任务交付")])
    first = await store.append_delivery_message_atomic(cid, card, task_uid)
    second = await store.append_delivery_message_atomic(cid, card, task_uid)
    assert first is True and second is False, "append_delivery_message_atomic 必须按 (conv, task_uid) 幂等"


async def verify_task_ledger_contract(
    ledger: TaskLedgerPort,
    *,
    owner_id: str | int = "contract_user",
    conversation_uid: str | None = None,
    check_artifact_uid: bool = True,
) -> None:
    """校验 TaskLedgerPort 账本契约（含终态 CAS 防覆写单调性；支持禁用 artifact_uid 强校验适配存量扁平表）。"""
    uid = f"tsk_contract_{uuid.uuid4().hex[:8]}"
    cid = conversation_uid or f"conv_tsk_{uuid.uuid4().hex[:8]}"
    rec = AsyncTaskRecord(
        task_uid=uid,
        task_type="contract_job",
        title="契约测试任务",
        status="queued",
        stage="queued",
        progress_pct=0,
        conversation_uid=cid,
        owner_id=str(owner_id),
        worker_id="worker_contract",
    )
    created = await ledger.create_task(rec)
    assert created.task_uid == uid

    running = await ledger.update_task_progress(uid, status="running", stage="working", progress_pct=45)
    assert running.status == "running" and running.progress_pct == 45

    art = ArtifactRef(
        artifact_uid=f"art_{uuid.uuid4().hex[:8]}",
        filename="out.txt",
        mime_type="text/plain",
        size_bytes=12,
        storage_key=f"scope/{owner_id}/out.txt",
    )
    done = await ledger.complete_task(uid, artifact=art, summary_payload={"ok": True})
    assert done.status == "succeeded"
    if check_artifact_uid:
        assert done.artifact is not None and done.artifact.artifact_uid == art.artifact_uid
    else:
        assert done.artifact is not None and bool(done.artifact.artifact_uid)

    # 终态单调：已 succeeded 不可再被 progress 或 fail_task 回退
    late_prog = await ledger.update_task_progress(uid, status="running", stage="late", progress_pct=50)
    assert late_prog.status == "succeeded"
    late_fail = await ledger.fail_task(uid, error_message="迟到失败")
    assert late_fail.status == "succeeded"

    listed = await ledger.list_tasks(owner_id=owner_id, conversation_uid=cid)
    assert any(item.task_uid == uid for item in listed)


async def verify_audit_store_contract(
    audits: AuditStore,
    *,
    user_id: str | int = "contract_user",
    conversation_uid: str | None = None,
    run_id: str | None = None,
    check_audit_uid: bool = True,
) -> None:
    """校验 AuditStore 脱敏写入与分页查询契约（支持传入预设会话与禁用 audit_uid 强校验）。"""
    cid = conversation_uid or f"conv_aud_{uuid.uuid4().hex[:8]}"
    rid = run_id or f"run_aud_{uuid.uuid4().hex[:8]}"
    turn_rec = TurnAuditRecord(
        run_id=rid,
        conversation_uid=cid,
        user_id=str(user_id),
        mode="default",
        status="succeeded",
        finish_reason="stop",
        phase="done",
        total_steps=1,
    )
    await audits.record_turn_audit(turn_rec)
    turns = await audits.list_turn_audits(user_id=user_id, conversation_uid=cid)
    assert any(t.run_id == rid for t in turns)

    aud_uid = f"aud_{uuid.uuid4().hex[:8]}"
    tool_rec = ToolAuditRecord(
        audit_uid=aud_uid,
        run_id=rid,
        conversation_uid=cid,
        user_id=str(user_id),
        mode="default",
        step_id="step_1",
        phase="act_tools",
        tool_name="demo_tool",
        status="ok",
        ok=True,
    )
    await audits.record_tool_audit(tool_rec)
    tools = await audits.list_tool_audits(user_id=user_id, run_id=rid)
    if check_audit_uid:
        assert any(t.audit_uid == aud_uid for t in tools)
    else:
        assert any(t.run_id == rid and t.tool_name == "demo_tool" for t in tools)


async def verify_hitl_draft_store_contract(
    store: HitlDraftStore,
    *,
    user_id: str | int = "contract_user",
    other_user_id: str | int = "contract_other",
) -> None:
    """校验 HitlDraftStore 一次 CAS 消费与属主/会话隔离契约。"""
    did = f"draft_{uuid.uuid4().hex[:8]}"
    draft = HitlDraft(
        draft_id=did,
        task_kind="excel",
        tool_name="export_excel",
        user_id=str(user_id),
        conversation_uid="conv_1",
        mode="data",
        title="导出测试",
        public_args={"limit": 100},
        protected_payload={"sql": "SELECT 1"},
    )
    await store.save(draft, ttl_seconds=60)
    peek = await store.get(did)
    assert peek is not None and peek.draft_id == did

    # 错属主/错会话/错模式禁止消费
    assert await store.consume(did, user_id=other_user_id, conversation_uid="conv_1", mode="data") is None
    assert await store.consume(did, user_id=user_id, conversation_uid="conv_other", mode="data") is None
    assert await store.consume(did, user_id=user_id, conversation_uid="conv_1", mode="ops") is None

    # 合法首次消费成功，二次消费返回 None
    consumed = await store.consume(did, user_id=user_id, conversation_uid="conv_1", mode="data")
    assert consumed is not None and consumed.protected_payload == {"sql": "SELECT 1"}
    assert await store.consume(did, user_id=user_id, conversation_uid="conv_1", mode="data") is None


async def verify_tool_result_pairing_contract(
    history: TurnHistoryPort,
    pairing: ToolResultPairingPort,
    *,
    conversation_uid: str | None = None,
    check_placeholder_protection: bool = False,
) -> None:
    """校验 C7 HITL 暂停兄弟占位补齐、恢复原地覆写与可选占位保护契约。

    默认 `check_placeholder_protection=False` 以保证 `1.1.0` 旧适配器直接升级零红灯；
    完成 `only_if_placeholder` 改造后请显式传入 `check_placeholder_protection=True` 开启严检。
    """
    cid = conversation_uid or f"conv_pair_{uuid.uuid4().hex[:8]}"
    asst_msg = CanonicalMessage(
        id=f"asst_{uuid.uuid4().hex[:6]}",
        role="assistant",
        blocks=[
            ToolCallBlock(call_id="call_paused", name="dangerous_op", arguments={}),
            ToolCallBlock(call_id="call_sibling", name="read_op", arguments={}),
        ],
    )
    await history.append_messages(cid, [asst_msg])

    repaired = await pairing.repair_paused_siblings(
        cid,
        paused_call_id="call_paused",
        placeholder_content="占位暂未执行",
    )
    assert repaired >= 1, "repair_paused_siblings 必须为同批兄弟 call_sibling 补齐占位"

    mid = await history.get_recent_messages(cid, limit=10)
    paused_results = [
        blk.content
        for m in mid
        for blk in m.blocks
        if isinstance(blk, ToolResultBlock) and blk.call_id == "call_paused"
    ]
    assert paused_results == [], "repair_paused_siblings 严禁提前覆写或补齐 paused_call_id 本身"

    await pairing.upsert_tool_result(
        cid,
        call_id="call_sibling",
        name="read_op",
        content="真实结果",
        is_error=False,
    )
    # 二次幂等覆写：必须保持原地更新且只保留一条记录
    await pairing.upsert_tool_result(
        cid,
        call_id="call_sibling",
        name="read_op",
        content="二次覆写结果",
        is_error=False,
    )
    recent = await history.get_recent_messages(cid, limit=10)
    sibling_texts = [
        blk.content
        for m in recent
        for blk in m.blocks
        if isinstance(blk, ToolResultBlock) and blk.call_id == "call_sibling"
    ]
    assert sibling_texts == ["二次覆写结果"], "upsert_tool_result 必须原地覆写占位而不产生重复工具行"

    if check_placeholder_protection:
        # 1. 已执行真实结果在 only_if_placeholder=True 下不得被覆写，且返回值不得为 False（防诱导重复追加）
        protect_item = ToolResultUpsertItem(
            call_id="call_sibling",
            name="read_op",
            content="不应覆盖真结果的占位内容",
            is_error=False,
            only_if_placeholder=True,
        )
        if isinstance(pairing, BatchToolResultPairingPort):
            protect_res = await pairing.upsert_tool_results(cid, [protect_item])
        else:
            protect_res = await default_upsert_tool_results(pairing, cid, [protect_item])
        if isinstance(protect_res, Sequence) and not isinstance(protect_res, (str, bytes)):
            assert protect_res[0] is not False, "only_if_placeholder=True 命中真结果不得返回 False"
        else:
            assert protect_res is not False, "only_if_placeholder=True 命中真结果不得返回 False"

        after_protect = await history.get_recent_messages(cid, limit=10)
        protected_texts = [
            blk.content
            for m in after_protect
            for blk in m.blocks
            if isinstance(blk, ToolResultBlock) and blk.call_id == "call_sibling"
        ]
        assert protected_texts == ["二次覆写结果"], "only_if_placeholder=True 严禁覆写已执行真结果"

        # 2. 占位态必须允许被 only_if_placeholder=True 原地覆写并清除占位标记
        ph_asst = CanonicalMessage(
            id=f"asst_ph_{uuid.uuid4().hex[:6]}",
            role="assistant",
            blocks=[
                ToolCallBlock(call_id="call_ph_paused", name="dangerous_op", arguments={}),
                ToolCallBlock(call_id="call_ph", name="read_op", arguments={}),
            ],
        )
        await history.append_messages(cid, [ph_asst])
        await pairing.repair_paused_siblings(cid, paused_call_id="call_ph_paused", placeholder_content="待替换占位")
        replace_item = ToolResultUpsertItem(
            call_id="call_ph",
            name="read_op",
            content="占位已替换为真结果",
            is_error=False,
            only_if_placeholder=True,
        )
        if isinstance(pairing, BatchToolResultPairingPort):
            await pairing.upsert_tool_results(cid, [replace_item])
        else:
            await default_upsert_tool_results(pairing, cid, [replace_item])
        after_replace = await history.get_recent_messages(cid, limit=20)
        ph_matches = [
            (m, blk)
            for m in after_replace
            for blk in m.blocks
            if isinstance(blk, ToolResultBlock) and blk.call_id == "call_ph"
        ]
        assert len(ph_matches) == 1 and ph_matches[0][1].content == "占位已替换为真结果"
        assert not bool(ph_matches[0][0].metadata.get(TOOL_RESULT_PLACEHOLDER_META_KEY)), "覆写真结果后必须清除占位标记"
        assert not bool(ph_matches[0][0].metadata.get("is_placeholder")), "覆写真结果后必须清除 is_placeholder 占位标记"

        # 3. 未知 call_id 必须返回 False（允许上层按需追加新工具结果）
        miss_res = await pairing.upsert_tool_result(
            cid,
            call_id=f"call_missing_{uuid.uuid4().hex[:8]}",
            name="ghost_op",
            content="missing",
            is_error=False,
        )
        assert miss_res is False, "未知 call_id 的 upsert_tool_result 必须返回 False"


async def verify_empty_reply_fallback_contract(
    fallback: EmptyReplyFallbackPort,
    *,
    history: TurnHistoryPort | None = None,
    conversation_uid: str | None = None,
    since: datetime | None = None,
    expected_reply: str | None = None,
    exclude_texts: Sequence[str] = (),
) -> None:
    """校验 EmptyReplyFallbackPort 排除 tool_calls 独白、since 时间下界与 exclude_texts 的契约。"""
    cid = conversation_uid or f"conv_fallback_{uuid.uuid4().hex[:8]}"
    if history is not None:
        base_since = since or datetime.now(timezone.utc)
        await history.append_messages(
            cid,
            [
                CanonicalMessage(
                    id=f"old_{uuid.uuid4().hex[:6]}",
                    role="assistant",
                    blocks=[TextBlock(text="早于边界的旧纯正文")],
                    created_at=base_since - timedelta(seconds=30),
                ),
                CanonicalMessage(
                    id=f"mono_{uuid.uuid4().hex[:6]}",
                    role="assistant",
                    blocks=[
                        TextBlock(text="带工具调用的中间独白"),
                        ToolCallBlock(call_id="call_mid", name="query_op", arguments={}),
                    ],
                    created_at=base_since + timedelta(seconds=5),
                ),
                CanonicalMessage(
                    id=f"valid_{uuid.uuid4().hex[:6]}",
                    role="assistant",
                    blocks=[TextBlock(text="合法纯正文兜底")],
                    created_at=base_since + timedelta(seconds=10),
                ),
                CanonicalMessage(
                    id=f"excl_{uuid.uuid4().hex[:6]}",
                    role="assistant",
                    blocks=[TextBlock(text="应被排除的默认文案")],
                    created_at=base_since + timedelta(seconds=15),
                ),
            ],
        )
        got = await fallback.find_last_plain_assistant_reply(
            cid,
            since=base_since,
            exclude_texts=("应被排除的默认文案",),
        )
        assert got == "合法纯正文兜底", "必须忽略被排除文本与含 ToolCallBlock 的中间独白行"
        excluded_all = await fallback.find_last_plain_assistant_reply(
            cid,
            since=base_since,
            exclude_texts=("合法纯正文兜底", "应被排除的默认文案"),
        )
        assert excluded_all is None, "排除当前合法回复后，不得退回命中 tool_calls 中间独白或早于 since 的历史消息"
        future = await fallback.find_last_plain_assistant_reply(
            cid,
            since=base_since + timedelta(seconds=60),
        )
        assert future is None, "since 晚于全部消息时间时必须返回 None"
        return

    got = await fallback.find_last_plain_assistant_reply(cid, since=since, exclude_texts=exclude_texts)
    assert got == expected_reply, f"期望兜底回复 {expected_reply!r}，实际得到 {got!r}"
    if got is not None:
        after_excl = await fallback.find_last_plain_assistant_reply(
            cid,
            since=since,
            exclude_texts=(*exclude_texts, got),
        )
        assert after_excl != got, "exclude_texts 必须排除指定文本"


async def verify_turn_context_loader_contract(
    loader: TurnContextLoader,
    request: TurnLoadRequest,
) -> PreparedTurn:
    """校验 TurnContextLoader 返回强类型 PreparedTurn 的最小契约。"""
    prepared = await loader.load_turn(request)
    assert isinstance(prepared, PreparedTurn), "load_turn 必须返回 PreparedTurn 实例"
    assert isinstance(prepared.metadata, dict), "PreparedTurn.metadata 必须为 dict"
    return prepared


async def verify_artifact_store_contract(
    store: ArtifactStore,
    *,
    owner_id: str = "owner_a",
    other_owner_id: str = "owner_b",
) -> None:
    """校验 ArtifactStore 保存、属主隔离读写/删除、流式读取与过期清理契约。"""
    uid = f"art_c_{uuid.uuid4().hex[:8]}"
    payload = b"hello-artifact-contract-bytes"
    ref = await store.save(
        uid,
        "report.txt",
        "text/plain",
        payload,
        scope="contract",
        owner_id=owner_id,
    )
    assert ref.artifact_uid == uid
    assert ref.size_bytes == len(payload)

    got_ref = await store.get_ref(uid)
    assert got_ref is not None and got_ref.storage_key == ref.storage_key

    _, data = await store.read_bytes(ref.storage_key, expected_owner_id=owner_id)
    assert data == payload

    chunks: list[bytes] = []
    _, stream = await store.open_stream(ref.storage_key, expected_owner_id=owner_id, chunk_size=8)
    async for ch in stream:
        chunks.append(ch)
    assert b"".join(chunks) == payload

    # 跨属主读取与删除均必须抛 ArtifactSecurityError
    try:
        await store.read_bytes(ref.storage_key, expected_owner_id=other_owner_id)
    except ArtifactSecurityError:
        pass
    else:
        raise AssertionError("跨属主 read_bytes 必须抛出 ArtifactSecurityError")

    try:
        await store.delete(ref.storage_key, expected_owner_id=other_owner_id)
    except ArtifactSecurityError:
        pass
    else:
        raise AssertionError("跨属主 delete 必须抛出 ArtifactSecurityError")

    assert await store.delete(ref.storage_key, expected_owner_id=owner_id) is True
    assert await store.delete(ref.storage_key, expected_owner_id=owner_id) is False

    # 过期清理与 get_ref 过滤契约
    exp_uid = f"art_exp_{uuid.uuid4().hex[:8]}"
    await store.save(
        exp_uid,
        "expired.txt",
        "text/plain",
        b"old",
        scope="contract",
        owner_id=owner_id,
        ttl_seconds=1,
    )
    removed = await store.purge_expired(now=datetime.now(timezone.utc) + timedelta(seconds=10))
    assert removed >= 1
    assert await store.get_ref(exp_uid) is None, "已过期/清理产物的 get_ref 必须返回 None"

    # 非法 storage_key（反斜杠与 NUL 字符）必须抛 ArtifactSecurityError
    for bad_key in ("contract\\evil\\a.txt", "contract/bad\x00key/a.txt"):
        try:
            await store.read_bytes(bad_key, expected_owner_id=owner_id)
        except ArtifactSecurityError:
            pass
        else:
            raise AssertionError(f"非法 storage_key ({bad_key!r}) read_bytes 必须抛出 ArtifactSecurityError")
        try:
            await store.delete(bad_key, expected_owner_id=owner_id)
        except ArtifactSecurityError:
            pass
        else:
            raise AssertionError(f"非法 storage_key ({bad_key!r}) delete 必须抛出 ArtifactSecurityError")


async def assert_tool_result_pairing_port_batch_contract(
    history: TurnHistoryPort,
    pairing: ToolResultPairingPort,
    *,
    conversation_uid: str | None = None,
) -> None:
    """校验显式批量 `upsert_tool_results` 契约（幂等覆写 + 无占位回退语义）。"""
    cid = conversation_uid or f"conv_pair_batch_{uuid.uuid4().hex[:8]}"
    await history.append_messages(
        cid,
        [
            CanonicalMessage(
                id=f"asst_{uuid.uuid4().hex[:6]}",
                role="assistant",
                blocks=[
                    ToolCallBlock(call_id="c1", name="t1", arguments={}),
                    ToolCallBlock(call_id="c2", name="t2", arguments={}),
                ],
            )
        ],
    )
    await pairing.repair_paused_siblings(cid, paused_call_id="c1", placeholder_content="占位")
    if isinstance(pairing, BatchToolResultPairingPort):
        res = await pairing.upsert_tool_results(
            cid,
            [
                ToolResultUpsertItem(call_id="c2", name="t2", content="batch-v1"),
                ToolResultUpsertItem(call_id="c_missing", name="t_miss", content="miss"),
            ],
        )
    else:
        res = await default_upsert_tool_results(
            pairing,
            cid,
            [
                ToolResultUpsertItem(call_id="c2", name="t2", content="batch-v1"),
                ToolResultUpsertItem(call_id="c_missing", name="t_miss", content="miss"),
            ],
        )
    if isinstance(res, Sequence) and not isinstance(res, (str, bytes)):
        assert len(res) == 2
        assert res[0] is not False
    if isinstance(pairing, BatchToolResultPairingPort):
        await pairing.upsert_tool_results(cid, [ToolResultUpsertItem(call_id="c2", name="t2", content="batch-v2")])
    else:
        await default_upsert_tool_results(
            pairing, cid, [ToolResultUpsertItem(call_id="c2", name="t2", content="batch-v2")]
        )
    recent = await history.get_recent_messages(cid, limit=10)
    c2_texts = [
        blk.content
        for m in recent
        for blk in m.blocks
        if isinstance(blk, ToolResultBlock) and blk.call_id == "c2"
    ]
    assert c2_texts == ["batch-v2"], "批量 upsert_tool_results 必须原地幂等覆写"


async def verify_checkpoint_store_contract(
    store: CheckpointStore,
    *,
    runtime_key: str = "contract-rt",
    tenant_scope: str = "global",
) -> None:
    """校验 CheckpointStore 窄端口契约（不可变摘要、冲突保护、审阅元信息更新与路由读写）。"""
    cid_a = f"ckpt_a_{uuid.uuid4().hex[:8]}"
    cid_b = f"ckpt_b_{uuid.uuid4().hex[:8]}"
    rec_a = CheckpointRecord(
        runtime_key=runtime_key,
        tenant_scope=tenant_scope,
        checkpoint_id=cid_a,
        app_version="1.3.0",
        bundle={"system_prompts": {"core": "v1"}},
    )
    stored_a = await store.put(rec_a)
    assert stored_a.checkpoint_id == cid_a
    assert stored_a.content_sha256 == rec_a.content_sha256

    fetched_a = await store.get(runtime_key, cid_a, tenant_scope=tenant_scope)
    assert fetched_a is not None and fetched_a.content_sha256 == rec_a.content_sha256

    # 幂等重放相同摘要必须成功
    replayed = await store.put(rec_a)
    assert replayed.content_sha256 == rec_a.content_sha256

    # 同 ID 不同 bundle 摘要必须拒收（不可变约束）
    tampered = CheckpointRecord(
        runtime_key=runtime_key,
        tenant_scope=tenant_scope,
        checkpoint_id=cid_a,
        app_version="1.3.0",
        bundle={"system_prompts": {"core": "tampered"}},
    )
    try:
        await store.put(tampered)
    except CheckpointConflictError:
        pass
    else:
        raise AssertionError("同 ID 不同摘要的 put 必须抛出 CheckpointConflictError")

    rec_b = CheckpointRecord(
        runtime_key=runtime_key,
        tenant_scope=tenant_scope,
        checkpoint_id=cid_b,
        parent_id=cid_a,
        app_version="1.3.0",
        status="eval_passed",
        bundle={"system_prompts": {"core": "v2"}},
    )
    await store.put(rec_b)

    listed = await store.list_checkpoints(runtime_key, tenant_scope=tenant_scope)
    assert {item.checkpoint_id for item in listed} >= {cid_a, cid_b}

    reviewed = await store.update_review(
        runtime_key,
        cid_b,
        status="active",
        review_note="契约验收通过",
        reviewed_by="contract_reviewer",
        tenant_scope=tenant_scope,
    )
    assert reviewed is not None
    assert reviewed.status == "active"
    assert reviewed.review_note == "契约验收通过"
    assert reviewed.content_sha256 == rec_b.content_sha256, "update_review 严禁篡改 content_sha256"

    policy = RuntimeRoutingPolicy(
        runtime_key=runtime_key,
        tenant_scope=tenant_scope,
        active_checkpoint_id=cid_b,
        canary_rules=[CanaryRoutingRule(checkpoint_id=cid_a, superadmin_only=True)],
        updated_by="contract_reviewer",
    )
    await store.set_routing(policy)
    got_policy = await store.get_routing(runtime_key, tenant_scope=tenant_scope)
    assert got_policy is not None and got_policy.active_checkpoint_id == cid_b


async def verify_evolve_run_store_contract(
    store: EvolveRunStore,
    *,
    runtime_key: str = "contract-rt",
    tenant_scope: str = "global",
) -> None:
    """校验 EvolveRunStore 窄端口契约（创建、冲突拒收、状态更新与多维过滤查询）。"""
    run_id = f"ev_{uuid.uuid4().hex[:8]}"
    created = EvolveRunRecord(
        evolve_run_id=run_id,
        runtime_key=runtime_key,
        tenant_scope=tenant_scope,
        app_version="1.3.0",
        trigger_source="manual",
        stage="collecting",
        tokens_used=120,
        cost_usd=0.01,
    )
    stored = await store.create_run(created)
    assert stored.evolve_run_id == run_id

    try:
        await store.create_run(created)
    except CheckpointConflictError:
        pass
    else:
        raise AssertionError("重复 evolve_run_id 的 create_run 必须抛出 CheckpointConflictError")

    fetched = await store.get_run(run_id)
    assert fetched is not None and fetched.stage == "collecting"

    updated = created.model_copy(
        update={
            "stage": "awaiting_review",
            "diag_score": 0.92,
            "regression_score": 1.0,
            "holdout_score": 0.88,
            "tokens_used": 640,
            "cost_usd": 0.05,
        }
    )
    saved = await store.update_run(updated)
    assert saved.stage == "awaiting_review" and saved.holdout_score == 0.88

    by_stage = await store.list_runs(
        runtime_key=runtime_key,
        tenant_scope=tenant_scope,
        app_version="1.3.0",
        stage="awaiting_review",
    )
    assert any(item.evolve_run_id == run_id for item in by_stage)


assert_tool_result_pairing_port_contract = verify_tool_result_pairing_contract
assert_empty_reply_fallback_port_contract = verify_empty_reply_fallback_contract


__all__ = [
    "InMemoryCheckpointStore",
    "InMemoryConversationStore",
    "InMemoryEmptyReplyFallbackPort",
    "InMemoryEvolveRunStore",
    "InMemoryObjectStorageBackend",
    "InMemoryToolResultPairingPort",
    "InMemoryTurnPorts",
    "assert_empty_reply_fallback_port_contract",
    "assert_tool_result_pairing_port_batch_contract",
    "assert_tool_result_pairing_port_contract",
    "verify_artifact_store_contract",
    "verify_audit_store_contract",
    "verify_checkpoint_store_contract",
    "verify_conversation_store_contract",
    "verify_empty_reply_fallback_contract",
    "verify_evolve_run_store_contract",
    "verify_hitl_draft_store_contract",
    "verify_history_port_contract",
    "verify_task_ledger_contract",
    "verify_tool_result_pairing_contract",
    "verify_turn_context_loader_contract",
]
