"""ConversationStore、TaskLedgerStore 与 ArtifactStore 离线单测。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from tidaltolabs.agent_protocol import ArtifactRefBlock, AsyncTaskRecord, CanonicalMessage, TextBlock

from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    AsyncJobConfig,
    InMemoryArtifactStore,
    InMemoryConversationStore,
    InMemoryTaskLedgerStore,
    LocalFsArtifactStore,
)


async def test_conversation_store_crud_pagination_and_atomic_delivery() -> None:
    """验证会话 CRUD、分组过滤、游标分页及按 task_uid 幂等交付卡片回写。"""
    store = InMemoryConversationStore()
    c1 = await store.create_conversation("c1", user_id=10, mode="assistant", title="日报分析", group_name="运营")
    await store.create_conversation("c2", user_id=10, mode="strict_ro", title="审计核对", group_name="审计")
    assert c1.conversation_uid == "c1"

    assert await store.get_conversation("c1", user_id=999) is None
    assert await store.get_conversation("c1", user_id=10) is not None

    filtered = await store.list_conversations(10, group_name="审计")
    assert [c.conversation_uid for c in filtered] == ["c2"]

    await store.update_conversation("c1", rolling_summary="历史总结A", metadata={"pinned": True})
    updated = await store.get_conversation("c1")
    assert updated is not None and updated.rolling_summary == "历史总结A"

    msgs = [
        CanonicalMessage(id=f"m{i}", role="user" if i % 2 == 0 else "assistant", blocks=[TextBlock(text=f"t{i}")])
        for i in range(5)
    ]
    total = await store.append_messages("c1", msgs)
    assert total == 5
    page2 = await store.get_messages("c1", after_seq=2, limit=2)
    assert [m.id for m in page2] == ["m2", "m3"]

    # 同一 task_uid 两次回写必须幂等去重
    card = CanonicalMessage(
        id="m_deliv",
        role="assistant",
        blocks=[ArtifactRefBlock(task_uid="tsk_1", task_type="report", title="专项报告", status="succeeded")],
    )
    assert await store.append_delivery_message_atomic("c1", card, "tsk_1") is True
    assert await store.append_delivery_message_atomic("c1", card, "tsk_1") is False
    all_msgs = await store.get_messages("c1", after_seq=0, limit=20)
    assert len(all_msgs) == 6

    assert await store.delete_conversation("c1") is True
    assert await store.delete_conversation("c1") is False


async def test_task_ledger_state_machine_and_interrupted_recovery() -> None:
    """验证异步任务状态机流转、失败取消及启动中断自愈。"""
    ledger = InMemoryTaskLedgerStore()
    t1 = await ledger.create_task(
        AsyncTaskRecord(
            task_uid="t1",
            task_type="deep_report",
            title="报告1",
            status="queued",
            conversation_uid="c1",
        )
    )
    await ledger.create_task(
        AsyncTaskRecord(task_uid="t2", task_type="export", title="导出2", status="running", conversation_uid="c1")
    )
    assert t1.status == "queued"

    prog = await ledger.update_task_progress("t1", status="running", stage="fetch", progress_pct=40)
    assert prog.progress_pct == 40

    done = await ledger.complete_task("t1", summary_payload={"rows": 120})
    assert done.status == "succeeded" and done.progress_pct == 100

    # 运行中的 t2 在启动恢复/停机清理时变为 interrupted（终态受 CAS 保护，不可再被覆写）
    recovered = await ledger.mark_interrupted_running_tasks()
    assert recovered == 1
    t2_after = await ledger.get_task("t2")
    assert t2_after is not None and t2_after.status == "interrupted"

    still_interrupted = await ledger.fail_task("t2", error_message="迟到失败", status="failed")
    assert still_interrupted is not None and still_interrupted.status == "interrupted"

    # 非终态任务可正常流转为 failed
    await ledger.create_task(
        AsyncTaskRecord(task_uid="t3", task_type="export", title="导出3", status="running", conversation_uid="c1")
    )
    failed_t = await ledger.fail_task("t3", error_message="手动失败", status="failed")
    assert failed_t is not None and failed_t.status == "failed" and failed_t.error_message == "手动失败"


async def test_memory_and_local_fs_artifact_stores_security_and_ttl(tmp_path: Path) -> None:
    """验证 InMemoryArtifactStore 与 LocalFsArtifactStore 读写、越权阻断、目录穿越防御及 TTL 清理。"""
    for store in (InMemoryArtifactStore(), LocalFsArtifactStore(tmp_path / "artifacts")):
        ref = await store.save(
            "art_001",
            "../../evil/月度报告.md",
            "text/markdown",
            b"# Report Content",
            scope="reports",
            owner_id="user_a",
            ttl_seconds=60,
        )
        assert ref.filename == "月度报告.md"
        assert ".." not in ref.storage_key

        read_ref, raw = await store.read_bytes(ref.storage_key, expected_owner_id="user_a")
        assert read_ref.artifact_uid == "art_001"
        assert raw == b"# Report Content"
        assert await store.get_ref("art_001") is not None

        # 越权访问其他用户产物必须抛 ArtifactSecurityError
        with pytest.raises(ArtifactSecurityError):
            await store.read_bytes(ref.storage_key, expected_owner_id="user_b")

        # 路径穿越与非法段校验
        with pytest.raises(ArtifactSecurityError):
            await store.save("../hack", "a.txt", "text/plain", b"x")

        assert await store.get_ref("not_exist") is None
        assert await store.delete("default/not_exist/x.bin") is False

        # 手动删除存在产物并重新保存测 TTL 清理
        assert await store.delete(ref.storage_key) is True
        ref2 = await store.save(
            "art_002",
            "ttl.txt",
            "text/plain",
            b"ttl",
            scope="reports",
            owner_id="user_a",
            ttl_seconds=60,
        )

        # TTL 过期清理
        future = datetime.now(timezone.utc) + timedelta(seconds=120)
        purged = await store.purge_expired(now=future)
        assert purged == 1
        with pytest.raises(FileNotFoundError):
            await store.read_bytes(ref2.storage_key)

    # 额外验证 LocalFsArtifactStore read_bytes 直接传穿越路径抛出安全异常
    fs_store = LocalFsArtifactStore(tmp_path / "artifacts2")
    with pytest.raises(ArtifactSecurityError):
        await fs_store.read_bytes("../../etc/passwd")

    # 验证 save_file 与 open_stream 流式大文件归档读取及权限拦截
    src_copy = tmp_path / "big_copy.bin"
    src_copy.write_bytes(b"0123456789ABCDEF")
    src_move = tmp_path / "big_move.bin"
    src_move.write_bytes(b"MOVED_PAYLOAD")

    for store in (InMemoryArtifactStore(), LocalFsArtifactStore(tmp_path / "artifacts_stream")):
        ref_c = await store.save_file(
            "art_stream_1",
            "export.bin",
            "application/octet-stream",
            src_copy,
            owner_id="owner_x",
        )
        assert ref_c.size_bytes == 16
        stream_ref, stream = await store.open_stream(ref_c.storage_key, expected_owner_id="owner_x", chunk_size=5)
        parts = [chunk async for chunk in stream]
        assert stream_ref.artifact_uid == "art_stream_1"
        assert parts == [b"01234", b"56789", b"ABCDE", b"F"]
        with pytest.raises(ArtifactSecurityError):
            await store.open_stream(ref_c.storage_key, expected_owner_id="owner_other")

    ref_m = await fs_store.save_file(
        "art_stream_mv",
        "moved.bin",
        "application/octet-stream",
        src_move,
        move=True,
    )
    assert not src_move.exists()
    _, raw_m = await fs_store.read_bytes(ref_m.storage_key)
    assert raw_m == b"MOVED_PAYLOAD"


async def test_artifact_store_contract_delete_owner_isolation(tmp_path: Path) -> None:
    """验证 ArtifactStore.delete 属主隔离与官方契约测试函数（内存 + 本地磁盘）。"""
    from tidaltolabs.agent_runtime.testing import verify_artifact_store_contract

    mem = InMemoryArtifactStore()
    await verify_artifact_store_contract(mem, owner_id="u1", other_owner_id="u2")

    local = LocalFsArtifactStore(tmp_path / "contract_artifacts")
    await verify_artifact_store_contract(local, owner_id="u1", other_owner_id="u2")


async def test_async_task_runner_delivery_card_failure_keeps_succeeded() -> None:
    """验证任务 complete_task 成功后，交付卡片写入异常不会误落入 fail_task / status='failed' 分支。"""
    from tidaltolabs.agent_core import AgentContext, ArtifactResult

    from tidaltolabs.agent_runtime import AsyncJobManager, InMemoryRunBroker

    class _FailingDeliveryStore(InMemoryConversationStore):
        async def append_delivery_message_atomic(
            self,
            conversation_uid: str,
            message: CanonicalMessage,
            task_uid: str,
        ) -> bool:
            raise RuntimeError("delivery card DB hiccup")

    class _DummyHandler:
        task_kind = "report"

        async def run(
            self,
            _task_uid: str,
            _payload: dict[str, object],
            _ctx: AgentContext,
            _progress_cb: object,
        ) -> ArtifactResult:
            return ArtifactResult(filename="r.txt", mime_type="text/plain", content=b"hello")

    published_frames: list[object] = []

    class _SpyBroker(InMemoryRunBroker):
        async def publish(self, run_id: str, frame: object) -> int:
            published_frames.append(frame)
            return await super().publish(run_id, frame)  # type: ignore[arg-type]

    async def _listener(_cid: str, frame: object) -> None:
        published_frames.append(frame)

    ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    conversations = _FailingDeliveryStore()
    await conversations.create_conversation("c_ok", user_id="u1", mode="report")
    broker = _SpyBroker()
    fail_builder_called = False

    def _fail_builder(*_args: object) -> CanonicalMessage:
        nonlocal fail_builder_called
        fail_builder_called = True
        return CanonicalMessage(id="m_fail", role="assistant", blocks=[TextBlock(text="fail")])

    mgr = AsyncJobManager(
        task_ledger=ledger,
        artifacts=artifacts,
        broker=broker,
        conversations=conversations,
        config=AsyncJobConfig(task_event_listener=_listener, failure_message_builder=_fail_builder),
    )
    ctx = AgentContext(
        user_id="u1",
        username="u1",
        conversation_uid="c_ok",
        run_id="r_deliv_err",
        mode="report",
        principal="u1",
        llm=None,
    )
    rec = await mgr.submit(
        handler=_DummyHandler(),
        task_type="report",
        title="测试报告",
        payload={},
        ctx=ctx,
        task_uid="tsk_deliv_err",
        run_id="r_deliv_err",
    )
    final_rec = await mgr.wait_for(rec.task_uid)
    assert final_rec is not None
    assert final_rec.status == "succeeded"
    assert fail_builder_called is False
    assert any(
        getattr(f, "event", None) == "async_task_updated" and getattr(f.payload, "status", None) == "succeeded"  # type: ignore[attr-defined]
        for f in published_frames
    )
    assert not any(
        getattr(f, "event", None) == "async_task_updated" and getattr(f.payload, "status", None) == "failed"  # type: ignore[attr-defined]
        for f in published_frames
    )

    # 验证交付卡片写入期间抛出 CancelledError 时仍不得覆盖 succeeded 终态
    import asyncio as _asyncio

    class _CancellingDeliveryStore(InMemoryConversationStore):
        async def append_delivery_message_atomic(
            self,
            conversation_uid: str,
            message: CanonicalMessage,
            task_uid: str,
        ) -> bool:
            raise _asyncio.CancelledError("shutdown during delivery card")

    cancel_conv = _CancellingDeliveryStore()
    await cancel_conv.create_conversation("c_cancel", user_id="u1", mode="report")
    cancel_frames: list[object] = []

    async def _cancel_listener(_cid: str, frame: object) -> None:
        cancel_frames.append(frame)

    cancel_mgr = AsyncJobManager(
        task_ledger=ledger,
        artifacts=artifacts,
        broker=broker,
        conversations=cancel_conv,
        config=AsyncJobConfig(task_event_listener=_cancel_listener),
    )
    rec_c = await cancel_mgr.submit(
        handler=_DummyHandler(),
        task_type="report",
        title="取消竞态报告",
        payload={},
        ctx=AgentContext(
            user_id="u1",
            username="u1",
            conversation_uid="c_cancel",
            run_id="r_deliv_cancel",
            mode="report",
            principal="u1",
            llm=None,
        ),
        task_uid="tsk_deliv_cancel",
        run_id="r_deliv_cancel",
    )
    final_c = await cancel_mgr.wait_for(rec_c.task_uid)
    assert final_c is not None
    assert final_c.status == "succeeded"
    assert not any(
        getattr(f, "event", None) == "async_task_updated"
        and getattr(getattr(f, "payload", None), "status", None) in {"cancelled", "interrupted", "failed"}
        for f in cancel_frames
    )
