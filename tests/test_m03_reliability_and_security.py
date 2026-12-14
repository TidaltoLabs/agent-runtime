"""M03 可靠持久化、多租户隔离、Schema v2 迁移与 Broker/I/O 加固四层测试套件。"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from fastapi import FastAPI, Request
from sqlalchemy import Integer, String, create_engine, inspect
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    ArtifactResult,
    CoreError,
    GuardRefuse,
    GuardVerdict,
    ModeSpec,
    ToolResult,
    TurnInput,
    local_tool,
)
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, SlotBinding
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    CanonicalMessage,
    ContentDeltaPayload,
    DonePayload,
    ImageBlock,
    RunStartedPayload,
    SseEventFrame,
    TextBlock,
    ThinkingBlock,
    ToolCallBlock,
    ToolResultBlock,
    TurnAuditRecord,
)

from tidaltolabs.agent_runtime import (
    AgentSessionService,
    ArtifactSecurityError,
    AsyncJobManager,
    ConversationAccessError,
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryScheduleStore,
    InMemoryTaskLedgerStore,
    LocalFsArtifactStore,
    RedisStreamBroker,
    ScheduledJobRecord,
    ScheduleRunner,
    compute_next_cron_run,
    validate_cron_expr,
)
from tidaltolabs.agent_runtime.fastapi import RequestUser, create_fastapi_router
from tidaltolabs.agent_runtime.service import _canonical_to_history_dicts
from tidaltolabs.agent_runtime.sqlalchemy import (
    AGENT_SCHEMA_LATEST_VERSION,
    SqlAlchemyStoreSuite,
    make_alembic_include_object,
    render_agent_schema_sql,
    upgrade_agent_schema,
)


def _sse_response(chunks: list[dict[str, object]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


def _make_llm(handler: Callable[[httpx.Request], httpx.Response]) -> LlmRouter:
    cfg = LlmKitConfig(
        providers={"mock": ProviderConfig(id="mock", base_url="http://mock.local/v1")},
        models={
            "mock/chat-m": ModelSpec(
                id="mock/chat-m",
                provider="mock",
                model_name="mock-m",
                kind="chat",
                api="openai-completions",
            )
        },
        slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="mock/chat-m")},
    )
    return LlmRouter(cfg, http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))


# =====================================================================
# 1. 单元测试：近 N 条加载、无损历史、全终态审计、Cron 5-7 与 Broker TTL
# =====================================================================


async def test_recent_messages_and_owner_override_protection() -> None:
    """验证 100 条消息拉取近 40 条正序返回、向前翻页，以及禁止覆盖他人会话属主。"""
    mem = InMemoryConversationStore()
    await mem.create_conversation("c_long", user_id="u1")
    msgs = [
        CanonicalMessage(id=f"m_{i}", role="user" if i % 2 == 1 else "assistant", blocks=[TextBlock(text=f"msg-{i}")])
        for i in range(1, 101)
    ]
    await mem.append_messages("c_long", msgs)

    recent_40 = await mem.get_recent_messages("c_long", limit=40)
    assert [m.id for m in recent_40] == [f"m_{i}" for i in range(61, 101)]

    older_20 = await mem.get_recent_messages("c_long", limit=20, before_seq=61)
    assert [m.id for m in older_20] == [f"m_{i}" for i in range(41, 61)]

    with pytest.raises(ConversationAccessError):
        await mem.create_conversation("c_long", user_id="u2")

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    suite = SqlAlchemyStoreSuite.from_engine(engine)
    await suite.upgrade_schema()
    await suite.conversations.create_conversation("sa_long", user_id="u1")
    await suite.conversations.append_messages("sa_long", msgs)

    sa_recent = await suite.conversations.get_recent_messages("sa_long", limit=40)
    assert [m.id for m in sa_recent] == [f"m_{i}" for i in range(61, 101)]
    sa_prev = await suite.conversations.get_recent_messages("sa_long", limit=20, before_seq=61)
    assert [m.id for m in sa_prev] == [f"m_{i}" for i in range(41, 61)]

    with pytest.raises(ConversationAccessError):
        await suite.conversations.create_conversation("sa_long", user_id="u2")

    await engine.dispose()


def test_canonical_to_history_dicts_preserves_structured_tool_blocks() -> None:
    """验证 _canonical_to_history_dicts 无损保留 thinking/tool_call/tool_result/image 块。"""
    items = [
        CanonicalMessage(id="u1", role="user", blocks=[TextBlock(text="查天气")]),
        CanonicalMessage(
            id="a1",
            role="assistant",
            blocks=[
                ThinkingBlock(thinking="先调用天气工具"),
                ToolCallBlock(call_id="c1", name="weather", arguments={"city": "杭州"}),
            ],
        ),
        CanonicalMessage(
            id="t1",
            role="tool",
            blocks=[ToolResultBlock(call_id="c1", name="weather", content="晴 25C", is_error=False)],
        ),
        CanonicalMessage(
            id="u2",
            role="user",
            blocks=[TextBlock(text="看图"), ImageBlock(url="https://example.com/a.png")],
        ),
    ]
    out = _canonical_to_history_dicts(items)
    assert out[0] == {"role": "user", "content": "查天气"}
    assert out[1]["role"] == "assistant"
    assert [b["type"] for b in out[1]["blocks"]] == ["thinking", "tool_call"]
    assert out[2]["role"] == "tool"
    assert out[2]["blocks"][0]["callId"] == "c1"
    assert out[3]["blocks"][1]["type"] == "image"


async def test_service_intermediate_steps_and_turn_audit_terminal_states() -> None:
    """验证默认步级持久化、护栏 refused 审计与首步未捕获异常绝不误报 succeeded。"""

    # 1. 带工具调用轮次：验证中间步与最终快照落库，且 phase/transition_count 入审计表
    call_round = 0

    def _tool_handler(_req: httpx.Request) -> httpx.Response:
        nonlocal call_round
        call_round += 1
        if call_round == 1:
            return _sse_response(
                [
                    {
                        "choices": [
                            {
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": "call_ping",
                                            "type": "function",
                                            "function": {"name": "ping", "arguments": "{}"},
                                        }
                                    ]
                                },
                                "finish_reason": "tool_calls",
                            }
                        ]
                    }
                ]
            )
        return _sse_response([{"choices": [{"delta": {"content": "工具返回 pong"}, "finish_reason": "stop"}]}])

    @local_tool(name="ping", description="ping", parameters_schema={"type": "object", "properties": {}})
    async def _ping(_args: dict[str, Any], _ctx: AgentContext) -> ToolResult:
        return ToolResult(ok=True, text="pong")

    llm1 = _make_llm(_tool_handler)
    app1 = AgentRuntimeApp(llm=llm1)
    app1.register_mode(ModeSpec(name="default", system_prompt="sys"))
    app1.register_tool(_ping)

    audits = InMemoryAuditStore()
    convs = InMemoryConversationStore()
    svc1 = AgentSessionService(
        app=app1,
        broker=InMemoryRunBroker(),
        conversations=convs,
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        audits=audits,
        auto_compact_history=False,
    )
    cid1, rid1 = await svc1.start_turn(message="执行 ping", user_id="u1")
    frames1 = [f async for f in svc1.stream_run(rid1)]
    assert any(f.event == "phase_changed" for f in frames1)

    saved1 = await convs.get_messages(cid1)
    assert any(m.role == "tool" and m.metadata.get("intermediateStep") for m in saved1)
    turn_audits = await audits.list_turn_audits(user_id="u1")
    assert len(turn_audits) == 1
    assert turn_audits[0].status == "succeeded"
    assert turn_audits[0].phase == "done"
    assert turn_audits[0].transition_count >= 4

    # 2. 护栏拒绝：验证审计 status="refused"
    class _BlockHook:
        order = 1

        async def evaluate(self, _turn: TurnInput, _mode: ModeSpec, _ctx: AgentContext) -> GuardVerdict:
            return GuardRefuse("BLOCKED", "禁止访问敏感内容")

    app1.register_hook(_BlockHook())
    _, rid_ref = await svc1.start_turn(message="越权请求", user_id="u1", conversation_uid=cid1)
    _ = [f async for f in svc1.stream_run(rid_ref)]
    ref_audit = [a for a in await audits.list_turn_audits(user_id="u1") if a.run_id == rid_ref][0]
    assert ref_audit.status == "refused"

    # 3. 回合首步未出字即抛出未捕获异常：绝不落为 succeeded，必须为 failed
    def _broken_handler(_req: httpx.Request) -> httpx.Response:
        raise RuntimeError("boom_before_first_token")

    llm2 = _make_llm(_broken_handler)
    app2 = AgentRuntimeApp(llm=llm2)
    app2.register_mode(ModeSpec(name="default", system_prompt="sys"))

    async def _raise_hook(_step: int, _ctx: AgentContext) -> list[Any]:
        raise RuntimeError("pre_step_crash")

    svc2 = AgentSessionService(
        app=app2,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        audits=audits,
        auto_compact_history=False,
    )
    _, rid_err = await svc2.start_turn(message="触发崩溃", user_id="u2", before_step=_raise_hook)
    err_frames = [f async for f in svc2.stream_run(rid_err)]
    assert err_frames[-1].event == "error"
    err_audit = [a for a in await audits.list_turn_audits(user_id="u2") if a.run_id == rid_err][0]
    assert err_audit.status == "failed"

    await svc1.shutdown()
    await svc2.shutdown()
    await llm1.aclose()
    await llm2.aclose()


async def test_scheduler_cron_sunday_seven_fast_validation_and_lease_renewal() -> None:
    """验证 Cron 5-7 周日、反序列化 O(1) 校验、多租户隔离开关与长任务续租。"""
    now = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)  # 周五
    next_sun = compute_next_cron_run("0 9 * * 5-7", datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc))
    assert next_sun == datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)  # 周日

    t0 = time.perf_counter()
    validate_cron_expr("0 0 29 2 *", "UTC")
    rec = ScheduledJobRecord(
        job_uid="leap_job",
        name="闰年校验",
        cron_expr="0 0 29 2 *",
        next_run_at=now,
        prompt="check",
        owner_id="alice",
    )
    assert (time.perf_counter() - t0) < 0.2
    assert rec.owner_id == "alice"

    with pytest.raises(ValueError):
        ScheduledJobRecord(
            job_uid="bad_cal",
            name="非法日期",
            cron_expr="0 0 31 2 *",
            next_run_at=now,
            prompt="bad",
        )

    store = InMemoryScheduleStore()
    await store.upsert_job(rec)
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="bob_job",
            name="Bob 任务",
            interval_seconds=10,
            next_run_at=now - timedelta(seconds=1),
            prompt="hi",
            owner_id="bob",
        )
    )
    assert [j.job_uid for j in await store.list_jobs(owner_id="alice")] == ["leap_job"]
    with pytest.raises(PermissionError):
        await store.toggle_job("leap_job", enabled=False, owner_id="bob")
    toggled = await store.toggle_job("leap_job", enabled=False, owner_id="alice")
    assert toggled is not None and toggled.enabled is False

    # 测试长耗时执行期间续租防止第二 Worker 抢占
    renew_calls: list[str] = []
    orig_renew = store.renew_due_lock

    async def _spy_renew(job_uid: str, worker_id: str, *, ttl_seconds: int = 60, now: datetime | None = None) -> bool:
        renew_calls.append(worker_id)
        return await orig_renew(job_uid, worker_id, ttl_seconds=ttl_seconds, now=now)

    store.renew_due_lock = _spy_renew  # type: ignore[method-assign]

    async def _slow_trigger(_job: ScheduledJobRecord) -> None:
        await asyncio.sleep(0.16)

    runner = ScheduleRunner(store=store, trigger_fn=_slow_trigger, worker_id="w_renew", lock_ttl_seconds=1)
    # ScheduleRunner 最小续期间隔为 max(0.05, lock_ttl/2)，设 0.1 使 _slow_trigger(0.16) 触发续租
    runner._lock_ttl = 0  # 仅测内部间隔下限 max(0.05, 0)
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="renew_job",
            name="续租测试",
            interval_seconds=60,
            next_run_at=now - timedelta(seconds=1),
            prompt="slow",
            owner_id="alice",
        )
    )
    await runner.tick_once(now=now)
    assert len(renew_calls) >= 2


async def test_inmemory_broker_ttl_eviction() -> None:
    """验证 InMemoryRunBroker 按 retention_seconds 自动清理已过期终态 Run。"""
    broker = InMemoryRunBroker(retention_seconds=0.05)

    async def _fast(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid = await broker.start_run(conversation_uid="c_ttl", user_id="u1", runner_factory=_fast)
    _ = [f async for f in broker.subscribe(rid)]
    assert await broker.get_meta(rid) is not None
    await asyncio.sleep(0.07)
    assert await broker.get_meta(rid) is None


# =====================================================================
# 2. 集成测试：Schema v1->v2 迁移、FastAPI 权限矩阵与大文件流式下载
# =====================================================================


class _HostBizBase(DeclarativeBase):
    pass


class _HostBizOrder(_HostBizBase):
    __tablename__ = "biz_invoices"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    code: Mapped[str] = mapped_column(String(32))


async def test_sqlalchemy_v1_baseline_schema_and_alembic_guard(tmp_path: Path) -> None:
    """验证压平后的 1.0 基线 Schema（v1）幂等建表、唯一部分索引、无冗余索引及 Alembic 零冲突。"""
    db_path = tmp_path / "flat_v1.db"
    sync_engine = create_engine(f"sqlite:///{db_path}")
    _HostBizBase.metadata.create_all(sync_engine)
    sync_engine.dispose()

    async_engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    suite = SqlAlchemyStoreSuite.from_engine(async_engine)
    assert await suite.get_schema_version() == 0
    upgraded_ver = await upgrade_agent_schema(async_engine)
    assert upgraded_ver == AGENT_SCHEMA_LATEST_VERSION == 1
    assert await upgrade_agent_schema(async_engine) == 1

    async with async_engine.connect() as aconn:

        def _inspect_v1(sc: Any) -> dict[str, Any]:
            ins = inspect(sc)
            return {
                "task_cols": {c["name"] for c in ins.get_columns("agent_async_task")},
                "audit_cols": {c["name"] for c in ins.get_columns("agent_turn_audit")},
                "msg_idxs": {str(ix.get("name")) for ix in ins.get_indexes("agent_message")},
                "sched_idxs": {str(ix.get("name")) for ix in ins.get_indexes("agent_scheduled_job")},
            }

        meta_info = await aconn.run_sync(_inspect_v1)
        assert {"owner_id", "worker_id"}.issubset(meta_info["task_cols"])
        assert {"phase", "transition_count"}.issubset(meta_info["audit_cols"])
        assert "uq_agent_msg_conv_task" in meta_info["msg_idxs"]
        assert "ix_agent_msg_conv_task" not in meta_info["msg_idxs"]
        assert "ix_agent_sched_owner_next" in meta_info["sched_idxs"]

    # Alembic 守卫对 1.0 基线表与部分唯一索引零误报
    verify_sync = create_engine(f"sqlite:///{db_path}")
    with verify_sync.connect() as sconn:
        mc = MigrationContext.configure(
            sconn,
            opts={"target_metadata": _HostBizBase.metadata, "include_object": make_alembic_include_object()},
        )
        assert compare_metadata(mc, _HostBizBase.metadata) == []
    verify_sync.dispose()

    # 离线 DDL 导出覆盖 postgresql / sqlite / mysql
    assert "uq_agent_msg_conv_task" in render_agent_schema_sql(dialect_name="postgresql")
    assert "CREATE TABLE agent_turn_audit" in render_agent_schema_sql(dialect_name="mysql")

    # SqlAlchemyAuditStore 写入并读回 phase & transition_count
    await suite.audits.record_turn_audit(
        TurnAuditRecord(
            run_id="r_v1",
            conversation_uid="c_v1",
            user_id="u1",
            status="refused",
            phase="route",
            transition_count=2,
        )
    )
    fetched = await suite.audits.list_turn_audits(user_id="u1")
    assert len(fetched) == 1 and fetched[0].phase == "route" and fetched[0].transition_count == 2

    await async_engine.dispose()


async def test_fastapi_multitenant_security_streaming_last_event_id_and_capabilities(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证 FastAPI 权限矩阵、无会话任务隔离、匿名告警、流式下载、Last-Event-ID 与删除取消活跃 Run。"""
    llm = _make_llm(
        lambda _req: _sse_response(
            [
                {"choices": [{"delta": {"content": "hello "}}]},
                {"choices": [{"delta": {"content": "world"}, "finish_reason": "stop"}]},
            ]
        )
    )
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    fs_artifacts = LocalFsArtifactStore(tmp_path / "art_root")
    ledger = InMemoryTaskLedgerStore()
    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=ledger,
        artifacts=fs_artifacts,
    )

    with pytest.raises(ValueError, match="user_resolver"):
        create_fastapi_router(svc, allow_anonymous=False)

    with caplog.at_level(logging.WARNING, logger="tidaltolabs.agent_runtime.fastapi"):
        _ = create_fastapi_router(svc)
    assert any("user_resolver" in rec.message for rec in caplog.records)

    def _resolver(req: Request) -> RequestUser:
        uid = req.headers.get("x-user-id", "alice")
        return RequestUser(user_id=uid, username=uid)

    web = FastAPI()
    web.include_router(create_fastapi_router(svc, user_resolver=_resolver))

    # 创建无会话但有主的任务 + 无会话无主任务 + 有主大文件产物 + 无主产物
    await ledger.create_task(
        AsyncTaskRecord(task_uid="t_orphan_alice", task_type="job", title="A无会话", status="running", owner_id="alice")
    )
    await ledger.create_task(
        AsyncTaskRecord(task_uid="t_ownerless", task_type="job", title="无主", status="running")
    )
    big_bytes = b"A" * 200_000
    owned_art = await fs_artifacts.save(
        "art_stream_ok", "big.bin", "application/octet-stream", big_bytes, owner_id="alice"
    )
    ownerless_art = await fs_artifacts.save(
        "art_ownerless", "anon.bin", "application/octet-stream", b"secret"
    )

    # fail_closed：有用户身份探测时禁止读取无主产物
    with pytest.raises(ArtifactSecurityError):
        await fs_artifacts.read_bytes(ownerless_art.storage_key, expected_owner_id="bob")

    h_alice = {"x-user-id": "alice"}
    h_bob = {"x-user-id": "bob"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:
        # 创建会话 + 防越权覆盖
        c_res = await client.post("/conversations", headers=h_alice, json={"conversationUid": "c_alice", "title": "A"})
        assert c_res.status_code == 200
        assert (
            await client.post("/conversations", headers=h_bob, json={"conversationUid": "c_alice", "title": "偷"})
        ).status_code == 403

        # /capabilities 使用公开 API 正常返回
        caps_res = await client.get("/capabilities", headers=h_alice)
        assert caps_res.status_code == 200 and caps_res.json()["modes"][0]["name"] == "default"

        # /tasks SQL/Store 下推包含无会话自有任务，不含他人/无主任务
        alice_tasks = (await client.get("/tasks", headers=h_alice)).json()
        assert [t["taskUid"] for t in alice_tasks] == ["t_orphan_alice"]
        bob_tasks = (await client.get("/tasks", headers=h_bob)).json()
        assert bob_tasks == []

        # 无会话任务取消权限校验
        assert (await client.post("/tasks/t_orphan_alice/cancel", headers=h_bob)).status_code == 403
        assert (await client.post("/tasks/t_ownerless/cancel", headers=h_bob)).status_code == 403
        assert (await client.post("/tasks/t_orphan_alice/cancel", headers=h_alice)).json() == {"cancelled": True}

        # 流式大文件下载 & 无主产物 fail_closed 拦截
        dl_res = await client.get(f"/artifacts/{owned_art.artifact_uid}", headers=h_alice)
        assert dl_res.status_code == 200 and len(dl_res.content) == len(big_bytes)
        assert dl_res.headers.get("content-length") == str(len(big_bytes))
        assert (await client.get(f"/artifacts/{ownerless_art.artifact_uid}", headers=h_bob)).status_code == 403

        # 409 并发冲突不污染历史消息 + Last-Event-ID 断点续流
        gate = asyncio.Event()

        async def _slow_before(_step: int, _ctx: AgentContext) -> list[Any]:
            await gate.wait()
            return []

        cid_e2e, rid_e2e = await svc.start_turn(
            message="第一条唯一消息", user_id="alice", conversation_uid="c_busy_clean", before_step=_slow_before
        )
        await asyncio.sleep(0.01)
        r_409 = await client.post(
            "/runs", headers=h_alice, json={"message": "被409拦截的脏消息", "conversationUid": cid_e2e}
        )
        assert r_409.status_code == 409
        assert r_409.headers.get("X-Error-Code") == "RUN_BUSY"
        assert r_409.json()["detail"]["code"] == "RUN_BUSY"
        gate.set()
        full_sse = await client.get(f"/runs/{rid_e2e}/stream", headers=h_alice)
        assert full_sse.status_code == 200
        resumed_hdr = await client.get(
            f"/runs/{rid_e2e}/stream", headers={**h_alice, "Last-Event-ID": "2"}
        )
        assert resumed_hdr.status_code == 200 and resumed_hdr.text.count("event:") < full_sse.text.count("event:")

        conv_msgs = await svc.conversations.get_messages(cid_e2e)
        user_texts = [m.plain_text() for m in conv_msgs if m.role == "user"]
        assert user_texts == ["第一条唯一消息"]

        # DELETE /conversations/{uid} 同步取消活跃 Run
        gate2 = asyncio.Event()

        async def _hold_before(_step: int, _ctx: AgentContext) -> list[Any]:
            await gate2.wait()
            return []

        _, rid_del = await svc.start_turn(
            message="删除前挂起",
            user_id="alice",
            conversation_uid="c_del_cancel",
            before_step=_hold_before,
        )
        del_resp = await client.delete("/conversations/c_del_cancel", headers=h_alice)
        assert del_resp.status_code == 200 and del_resp.json()["deleted"] is True
        await asyncio.sleep(0.02)
        del_meta = await svc.get_run_meta(rid_del)
        assert del_meta is not None and del_meta.status == "cancelled"

        # CoreError HTTP 状态码映射（模拟拦截 CoreError(403)）
        orig_create = svc.conversations.create_conversation

        async def _raise_core(*args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise CoreError("QUOTA_FORBIDDEN", "配额拒绝", status_code=403)

        svc.conversations.create_conversation = _raise_core  # type: ignore[method-assign]
        try:
            r_core_403 = await client.post("/runs", headers=h_alice, json={"message": "hi"})
            assert r_core_403.status_code == 403
            assert r_core_403.headers.get("X-Error-Code") == "QUOTA_FORBIDDEN"
            assert r_core_403.json()["detail"]["code"] == "QUOTA_FORBIDDEN"
        finally:
            svc.conversations.create_conversation = orig_create  # type: ignore[method-assign]

    await svc.shutdown()
    await llm.aclose()


# =====================================================================
# 3. 故障注入：并发写库、双 Pod 隔离、AsyncJobManager 队列、Broker 边界
# =====================================================================


async def test_concurrent_sqlalchemy_append_and_idempotent_delivery(tmp_path: Path) -> None:
    """并发同会话 append_messages 与重复 append_delivery_message_atomic 零 IntegrityError（含双 Pod 独立连接竞争）。"""
    db_file = tmp_path / "dual_pod_conc.db"
    eng_a = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    eng_b = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    suite_a = SqlAlchemyStoreSuite.from_engine(eng_a)
    suite_b = SqlAlchemyStoreSuite.from_engine(eng_b)
    await suite_a.upgrade_schema()
    await suite_a.conversations.create_conversation("c_conc", user_id="u1")

    async def _append_worker(store: Any, i: int) -> int:
        return int(
            await store.append_messages(
                "c_conc",
                [CanonicalMessage(id=f"m_{i}", role="user", blocks=[TextBlock(text=f"txt_{i}")])],
            )
        )

    async def _delivery_worker(store: Any, mid: str) -> bool:
        return bool(
            await store.append_delivery_message_atomic(
                "c_conc",
                CanonicalMessage(id=mid, role="assistant", blocks=[TextBlock(text="card")]),
                "same_task_uid",
            )
        )

    results = await asyncio.gather(
        *[_append_worker(suite_a.conversations if i % 2 == 0 else suite_b.conversations, i) for i in range(6)],
        _delivery_worker(suite_a.conversations, "deliv_a"),
        _delivery_worker(suite_b.conversations, "deliv_b"),
    )
    delivery_flags = [r for r in results[-2:]]
    assert sorted(delivery_flags) == [False, True]
    all_msgs = await suite_a.conversations.get_messages("c_conc", limit=20)
    assert len(all_msgs) == 7
    await eng_a.dispose()
    await eng_b.dispose()


async def test_async_job_manager_semaphore_queued_and_dual_pod_recovery() -> None:
    """验证排队中任务保持 queued 状态及双 Pod 场景下仅回收当前节点任务。"""
    ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    convs = InMemoryConversationStore()

    pod_a = AsyncJobManager(
        task_ledger=ledger, artifacts=artifacts, conversations=convs, max_concurrency=1, worker_id="pod-a"
    )
    pod_b = AsyncJobManager(
        task_ledger=ledger, artifacts=artifacts, conversations=convs, max_concurrency=1, worker_id="pod-b"
    )

    gate_a1 = asyncio.Event()
    entered_a1 = asyncio.Event()
    gate_b1 = asyncio.Event()
    entered_b1 = asyncio.Event()

    class _GateExec:
        def __init__(self, entered: asyncio.Event, gate: asyncio.Event) -> None:
            self._entered = entered
            self._gate = gate

        @property
        def task_kind(self) -> str:
            return "gate_job"

        async def run(
            self,
            _task_uid: str,
            _payload: dict[str, Any],
            _ctx: AgentContext,
            _progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            self._entered.set()
            await self._gate.wait()
            return ArtifactResult(filename="ok.txt", mime_type="text/plain", content=b"ok")

    dummy_llm = _make_llm(lambda _req: httpx.Response(200))
    ctx_a = AgentContext(
        user_id="alice",
        username="alice",
        principal=None,
        mode="default",
        llm=dummy_llm,
        conversation_uid="c_a",
        run_id="r_a",
    )
    ctx_b = AgentContext(
        user_id="bob",
        username="bob",
        principal=None,
        mode="default",
        llm=dummy_llm,
        conversation_uid="c_b",
        run_id="r_b",
    )

    t_a1 = await pod_a.submit(handler=_GateExec(entered_a1, gate_a1), task_type="g", title="A1", payload={}, ctx=ctx_a)
    await entered_a1.wait()
    t_a2 = await pod_a.submit(
        handler=_GateExec(asyncio.Event(), asyncio.Event()),
        task_type="g",
        title="A2",
        payload={},
        ctx=ctx_a,
    )
    await asyncio.sleep(0.02)

    # A2 在等待信号量期间必须保持 queued 且带 owner_id/worker_id
    a2_rec = await ledger.get_task(t_a2.task_uid)
    assert a2_rec is not None and a2_rec.status == "queued"
    assert a2_rec.owner_id == "alice" and a2_rec.worker_id == "pod-a"

    t_b1 = await pod_b.submit(handler=_GateExec(entered_b1, gate_b1), task_type="g", title="B1", payload={}, ctx=ctx_b)
    await entered_b1.wait()

    # Pod-A 停机仅回收 pod-a 任务为 interrupted，Pod-B 的运行中任务不受影响
    await pod_a.shutdown(grace_seconds=0.05)
    a1_after = await ledger.get_task(t_a1.task_uid)
    a2_after = await ledger.get_task(t_a2.task_uid)
    b1_after = await ledger.get_task(t_b1.task_uid)
    assert a1_after is not None and a1_after.status == "interrupted"
    assert a2_after is not None and a2_after.status == "interrupted"
    assert b1_after is not None and b1_after.status == "running"

    gate_b1.set()
    await pod_b.wait_for(t_b1.task_uid)
    await pod_b.shutdown(grace_seconds=0.1)
    await dummy_llm.aclose()


async def test_redis_brokers_fault_injection_hash_expiry_throttle_and_bytes() -> None:
    """验证 RedisStreamBroker 过期容错/节流/Pipeline/停机中断/bytes 与 NX 原子锁。"""

    class _PipelineFakeRedis:
        def __init__(self, *, return_bytes: bool = False) -> None:
            self.kv: dict[str, bytes | str] = {}
            self.hashes: dict[str, dict[str, str]] = {}
            self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
            self.get_cancel_calls = 0
            self.last_xadd_kwargs: dict[str, Any] = {}
            self._seq = 0
            self._return_bytes = return_bytes

        async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
            _ = ex
            if nx and key in self.kv:
                return False
            self.kv[key] = value.encode("utf-8") if self._return_bytes else value
            return True

        async def get(self, key: str) -> Any:
            if ":cancel" in key:
                self.get_cancel_calls += 1
            return self.kv.get(key)

        async def delete(self, key: str) -> int:
            return 1 if self.kv.pop(key, None) is not None else 0

        async def eval(self, _script: str, _n: int, key: str, expected: str) -> int:
            raw = self.kv.get(key)
            if raw is None:
                return 0
            text_val = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            if text_val == expected or (text_val.startswith("{") and json.loads(text_val).get("runId") == expected):
                self.kv.pop(key, None)
                return 1
            return 0

        async def hincrby(self, key: str, field: str, inc: int = 1) -> int:
            b = self.hashes.setdefault(key, {})
            cur = int(b.get(field, "0")) + inc
            b[field] = str(cur)
            return cur

        async def hset(self, key: str, *, mapping: dict[str, str]) -> int:
            b = self.hashes.setdefault(key, {})
            b.update({str(k): str(v) for k, v in mapping.items()})
            return len(mapping)

        async def hgetall(self, key: str) -> dict[Any, Any]:
            raw = self.hashes.get(key, {})
            if self._return_bytes:
                return {k.encode("utf-8"): v.encode("utf-8") for k, v in raw.items()}
            return dict(raw)

        async def expire(self, _key: str, _ttl: int) -> bool:
            return True

        async def xadd(
            self, key: str, fields: dict[str, str], *, maxlen: int | None = None, approximate: bool = True
        ) -> str:
            self.last_xadd_kwargs = {"maxlen": maxlen, "approximate": approximate}
            self._seq += 1
            eid = f"{self._seq}-0"
            self.streams.setdefault(key, []).append((eid, dict(fields)))
            return eid

        async def xrange(self, key: str, min: str = "-", max: str = "+") -> list[tuple[Any, Any]]:
            _ = max
            entries = self.streams.get(key, [])
            if min != "-":
                anchor = min.lstrip("(")
                if anchor != "0-0":
                    anum = int(anchor.split("-")[0])
                    entries = [(e, f) for e, f in entries if int(e.split("-")[0]) > anum]
            if self._return_bytes:
                return [
                    (e.encode("utf-8"), {k.encode("utf-8"): v.encode("utf-8") for k, v in f.items()})
                    for e, f in entries
                ]
            return list(entries)

        async def xread(
            self,
            streams: dict[str, str],
            *,
            count: int = 100,
            block: int = 1500,
        ) -> list[tuple[Any, list[tuple[Any, Any]]]]:
            _ = (count, block)
            out: list[tuple[Any, list[tuple[Any, Any]]]] = []
            for skey, last_id in streams.items():
                items = await self.xrange(skey, min=f"({last_id}", max="+")
                if items:
                    out.append((skey.encode("utf-8") if self._return_bytes else skey, items))
            if not out:
                await asyncio.sleep(0.01)
            return out

        def pipeline(self, *, transaction: bool = False) -> Any:
            _ = transaction
            parent = self

            class _Pipe:
                def __init__(self) -> None:
                    self._ops: list[Any] = []

                def xadd(self, *args: Any, **kwargs: Any) -> None:
                    self._ops.append(("xadd", args, kwargs))

                def expire(self, *args: Any, **kwargs: Any) -> None:
                    self._ops.append(("expire", args, kwargs))

                def hset(self, *args: Any, **kwargs: Any) -> None:
                    self._ops.append(("hset", args, kwargs))

                async def execute(self) -> list[Any]:
                    out = []
                    for op, args, kwargs in self._ops:
                        out.append(await getattr(parent, op)(*args, **kwargs))
                    return out

            return _Pipe()

    fake = _PipelineFakeRedis()
    broker = RedisStreamBroker(
        redis_client=fake,
        cancel_check_interval_seconds=0.2,
        cancel_grace_seconds=0.05,
        stream_maxlen=1234,
    )

    started = asyncio.Event()

    async def _slow_runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=run_id, conversation_uid="c_r", mode="default"),
        )
        started.set()
        await asyncio.sleep(5)
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    rid = await broker.start_run(conversation_uid="c_r", user_id="u1", runner_factory=_slow_runner)
    await started.wait()
    assert fake.last_xadd_kwargs["maxlen"] == 1234

    # 200ms 本地节流：连续 5 次 is_cancelled 只访问一次 Redis
    for _ in range(5):
        assert await broker.is_cancelled(rid) is False
    assert fake.get_cancel_calls == 1

    # Hash TTL 过期（缺失 user_id/status）后再 publish，get_meta 对残缺 hash 安全返回 None（P0-5 fail-closed）
    orig_meta = await broker.get_meta(rid)
    assert orig_meta is not None
    fake.hashes.pop(broker._k_meta(rid), None)
    new_seq = await broker.publish(
        rid, SseEventFrame(event="content_delta", seq=2, payload=ContentDeltaPayload(seq=2, delta="hi"))
    )
    assert new_seq == 1
    assert await broker.get_meta(rid) is None

    # _save_meta 补回完整 meta 时绝不覆写并发 hincrby 产生的新 last_seq
    await broker._save_meta(orig_meta.model_copy(update={"last_seq": 0}))
    assert fake.hashes[broker._k_meta(rid)]["last_seq"] == "1"
    meta_recovered = await broker.get_meta(rid)
    assert meta_recovered is not None and meta_recovered.run_id == rid

    # shutdown 发射 RUN_INTERRUPTED(retryable=True) 并将 status 置为 interrupted
    await broker.shutdown(grace_seconds=0.05)
    meta_shut = await broker.get_meta(rid)
    assert meta_shut is not None and meta_shut.status == "interrupted"
    shut_frames = [f async for f in broker.subscribe(rid)]
    assert shut_frames[-1].event == "error"
    assert shut_frames[-1].payload.retryable is True  # type: ignore[union-attr]


async def test_m03_review_fixes_ownership_concurrency_and_incomplete_audit(tmp_path: Path) -> None:
    """复审回归：owner_id=None 403 越权、active-run 校验、SQLite 并发建会话、无终态审计修正及 ScheduleRunner。"""
    from fastapi.testclient import TestClient

    from tidaltolabs.agent_runtime.sqlalchemy import (
        SqlAlchemyConversationStore,
        SqlAlchemyTaskLedgerStore,
        build_agent_tables,
    )

    # 1. SQLite 并发 create_conversation 不冲突不越权 + TaskLedger 终态防倒退
    db_file = tmp_path / "concurrent.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    await upgrade_agent_schema(engine)
    tables = build_agent_tables()
    conv_store = SqlAlchemyConversationStore(engine, tables)
    task_store = SqlAlchemyTaskLedgerStore(engine, tables)

    same_user_res = await asyncio.gather(
        conv_store.create_conversation("c_same", user_id="u1", title="A"),
        conv_store.create_conversation("c_same", user_id="u1", title="A2"),
    )
    assert all(r.user_id == "u1" for r in same_user_res)

    t_rec = AsyncTaskRecord(
        task_uid="tsk_term",
        task_type="report",
        title="t",
        status="succeeded",
        conversation_uid="c_same",
        owner_id="u1",
    )
    await task_store.create_task(t_rec)
    kept = await task_store.update_task_progress("tsk_term", status="running", progress_pct=10)
    assert kept.status == "succeeded"
    await engine.dispose()

    # 2. FastAPI owner_id=None 无关联有效会话任务 403、active-run 属主核验、get_ref ArtifactSecurityError 403
    router = LlmRouter(LlmKitConfig())
    app = AgentRuntimeApp(llm=router)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    convs = InMemoryConversationStore()
    ledger = InMemoryTaskLedgerStore()
    broker = InMemoryRunBroker()
    audits = InMemoryAuditStore()
    artifacts = LocalFsArtifactStore(tmp_path / "art")
    svc = AgentSessionService(
        app=app,
        conversations=convs,
        broker=broker,
        task_ledger=ledger,
        audits=audits,
        artifacts=artifacts,
    )
    await ledger.create_task(
        AsyncTaskRecord(
            task_uid="tsk_orphan",
            task_type="r",
            title="orphan",
            status="running",
            conversation_uid="c_missing",
            owner_id=None,
        )
    )
    await convs.create_conversation("c_u1", user_id="u1")
    await ledger.create_task(
        AsyncTaskRecord(
            task_uid="tsk_u1_conv",
            task_type="r",
            title="conv owned",
            status="running",
            conversation_uid="c_u1",
            owner_id=None,
        )
    )

    f_app = FastAPI()
    f_app.include_router(
        create_fastapi_router(
            svc,
            user_resolver=lambda req: RequestUser(user_id=req.headers.get("X-User", "u2"), username="u"),
        )
    )
    tc = TestClient(f_app)
    r_403 = tc.post("/tasks/tsk_orphan/cancel", headers={"X-User": "u2"})
    assert r_403.status_code == 403
    r_403_b = tc.post("/tasks/tsk_u1_conv/cancel", headers={"X-User": "u2"})
    assert r_403_b.status_code == 403
    r_200 = tc.post("/tasks/tsk_u1_conv/cancel", headers={"X-User": "u1"})
    assert r_200.status_code == 200
    r_bad_art = tc.get("/artifacts/..%2Fetc", headers={"X-User": "u1"})
    assert r_bad_art.status_code in {403, 404}

    # 3. InMemoryRunBroker shutdown 置 interrupted + multi-subscriber wake 互不干扰
    gate = asyncio.Event()

    async def _hang(_rid: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=_rid, conversation_uid="c_mem", mode="default"),
        )
        await gate.wait()

    m_rid = await broker.start_run(conversation_uid="c_mem", user_id="u1", runner_factory=_hang)
    await asyncio.sleep(0.02)
    await broker.shutdown(grace_seconds=0.02)
    m_meta = await broker.get_meta(m_rid)
    assert m_meta is not None and m_meta.status == "interrupted"

    # 4. ScheduleRunner now=None 使用实时时间基准推进 next_run_at
    s_store = InMemoryScheduleStore()
    now_dt = datetime.now(timezone.utc)
    await s_store.upsert_job(
        ScheduledJobRecord(
            job_uid="j1",
            name="n",
            interval_seconds=60,
            next_run_at=now_dt - timedelta(seconds=10),
            prompt="hi",
            owner_id="u1",
        )
    )

    async def _slow_job(_rec: ScheduledJobRecord) -> None:
        await asyncio.sleep(0.05)

    runner_s = ScheduleRunner(store=s_store, trigger_fn=_slow_job)
    ran = await runner_s.tick_once()
    assert ran == ["j1"]
    updated_j = await s_store.get_job("j1")
    assert updated_j is not None and updated_j.next_run_at >= now_dt + timedelta(seconds=59)

    # 5. InMemoryTaskLedgerStore 禁止终态任务回退为 running & RedisStreamBroker._save_meta 取消释放活跃锁
    await ledger.create_task(
        AsyncTaskRecord(task_uid="tsk_term", task_type="job", title="term", status="cancelled", owner_id="u1")
    )
    prog_res = await ledger.update_task_progress("tsk_term", status="running", progress_pct=50)
    assert prog_res.status == "cancelled"

    class _CancelLockRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
            _ = ex
            if nx and key in self.kv:
                return False
            self.kv[key] = value
            return True

        async def get(self, key: str) -> str | None:
            return self.kv.get(key)

        async def eval(self, _script: str, _n: int, key: str, expected: str) -> int:
            if self.kv.get(key) == expected:
                self.kv.pop(key, None)
                return 1
            return 0

        async def hset(self, _key: str, *, mapping: dict[str, str]) -> int:
            _ = mapping
            await asyncio.sleep(5)
            return 1

    fake_redis = _CancelLockRedis()
    r_broker = RedisStreamBroker(redis_url="redis://fake", redis_client=fake_redis)

    async def _dummy_runner(_rid: str) -> AsyncIterator[SseEventFrame]:
        if False:
            yield  # pragma: no cover

    t_cancel = asyncio.create_task(
        r_broker.start_run(conversation_uid="c_cancel_lock", user_id="u1", runner_factory=_dummy_runner, run_id="r_c1")
    )
    await asyncio.sleep(0.01)
    assert any("c_cancel_lock" in k for k in fake_redis.kv)
    t_cancel.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t_cancel
    assert fake_redis.kv == {}

    await svc.shutdown()
    await app.aclose()
    await router.aclose()


async def test_b6_runtime_rc_fixes(tmp_path: Path) -> None:
    """验证 b6 RC 运行时修补：HTTP 结构化错误、HITL 多选、脱敏、schema 透传、孤儿清理与取消竞态。"""
    from fastapi.testclient import TestClient
    from sqlalchemy import MetaData
    from tidaltolabs.agent_protocol import DonePayload, ToolAuditRecord

    from tidaltolabs.agent_runtime.audit import sanitize_tool_audit
    from tidaltolabs.agent_runtime.broker import RedisDispatchPayloadStore
    from tidaltolabs.agent_runtime.sqlalchemy import build_agent_tables

    # 1. build_agent_tables 外部 MetaData + schema 显式透传，且无冗余 server_default
    ext_meta = MetaData()
    bundle = build_agent_tables(schema="agent_custom", metadata=ext_meta)
    assert bundle.schema == "agent_custom"
    assert all(tbl.schema == "agent_custom" for tbl in bundle.all_tables)
    assert bundle.turn_audit.c.transition_count.server_default is None

    # 2. sanitize_tool_audit 脱敏 error_code
    cleaned_audit = sanitize_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_1",
            run_id="r1",
            conversation_uid="c1",
            user_id="u1",
            mode="default",
            step_id="s1",
            phase="tool",
            tool_name="sql",
            pack="core",
            risk_level="read",
            status="error",
            ok=False,
            error_code="Bearer sk-secret-token-1234567890",
        )
    )
    assert "sk-secret-token-1234567890" not in (cleaned_audit.error_code or "")

    # 3. RedisDispatchPayloadStore.stash 支持 datetime（default=str）与 Redis 未启动即 cancel_run 清理锁
    saved_kv: dict[str, tuple[str, int | None]] = {}

    class _MiniRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}
            self.hashes: dict[str, dict[str, str]] = {}
            self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
            self._seq = 0

        async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
            if nx and key in self.kv:
                return False
            self.kv[key] = value
            saved_kv[key] = (value, ex)
            return True

        async def get(self, key: str) -> str | None:
            return self.kv.get(key)

        async def eval(self, _script: str, _n: int, key: str, expected: str) -> int:
            if self.kv.get(key) == expected:
                self.kv.pop(key, None)
                return 1
            return 0

        async def hincrby(self, key: str, field: str, inc: int = 1) -> int:
            b = self.hashes.setdefault(key, {})
            cur = int(b.get(field, "0")) + inc
            b[field] = str(cur)
            return cur

        async def hset(self, key: str, *, mapping: dict[str, str]) -> int:
            self.hashes.setdefault(key, {}).update(mapping)
            return len(mapping)

        async def hgetall(self, key: str) -> dict[str, str]:
            return dict(self.hashes.get(key, {}))

        async def expire(self, _key: str, _ttl: int) -> bool:
            return True

        async def xadd(self, key: str, fields: dict[str, str], **_kwargs: Any) -> str:
            self._seq += 1
            eid = f"{self._seq}-0"
            self.streams.setdefault(key, []).append((eid, dict(fields)))
            return eid

    mini_r = _MiniRedis()
    p_store = RedisDispatchPayloadStore(redis_client=mini_r)
    await p_store.stash("tsk_dt", {"ts": datetime(2026, 1, 1, tzinfo=timezone.utc)})
    assert "2026-01-01" in saved_kv["agent:dispatch_payload:tsk_dt"][0]

    rb = RedisStreamBroker(redis_client=mini_r)

    async def _never_started(_rid: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid_early = await rb.start_run(conversation_uid="c_early", user_id="u1", runner_factory=_never_started)
    # 立即在事件循环让 _drive_redis_run 运行前取消
    cancelled_early = await rb.cancel_run(rid_early)
    assert cancelled_early is True
    early_meta = await rb.get_meta(rid_early)
    assert early_meta is not None and early_meta.status == "cancelled"
    assert not any(k.endswith(":active_run") for k in mini_r.kv)

    # 4. AsyncJobManager 并发完成 CAS 未命中时删除孤儿产物
    ledger = InMemoryTaskLedgerStore()
    art_store = LocalFsArtifactStore(tmp_path / "orphan_art")
    convs = InMemoryConversationStore()
    mgr = AsyncJobManager(task_ledger=ledger, artifacts=art_store, conversations=convs, worker_id="w_cas")
    cancelled_externally = asyncio.Event()

    class _RaceHandler:
        task_kind = "race"

        async def run(
            self,
            t_uid: str,
            _payload: dict[str, Any],
            job_ctx: AgentContext,
            _progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            # 模拟外部通过账本先把任务标为 cancelled
            await ledger.fail_task(t_uid, error_message="external cancel", status="cancelled")
            assert await job_ctx.is_cancelled() is True
            cancelled_externally.set()
            return ArtifactResult(filename="orphan.txt", mime_type="text/plain", content=b"orphan")

    dummy_llm = _make_llm(lambda _req: httpx.Response(200))
    ctx_job = AgentContext(
        user_id="u1",
        username="u1",
        principal=None,
        mode="default",
        llm=dummy_llm,
        conversation_uid="c_race",
        run_id="r_race",
    )
    created_t = await mgr.submit(handler=_RaceHandler(), task_type="race", title="r", payload={}, ctx=ctx_job)
    await mgr.wait_for(created_t.task_uid)
    assert cancelled_externally.is_set()
    # 孤儿产物不可遗留在目录中，也不会发送交付卡片
    assert list((tmp_path / "orphan_art").rglob("orphan.txt")) == []
    assert await convs.get_messages("c_race") == []
    await mgr.shutdown(grace_seconds=0.05)

    # 5. FastAPI 结构化 404 错误响应与 HitlResolutionBody 多选及可空字段归一化
    app = AgentRuntimeApp(llm=dummy_llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    svc = AgentSessionService(
        app=app,
        conversations=convs,
        broker=InMemoryRunBroker(),
        task_ledger=ledger,
        artifacts=art_store,
    )
    f_app = FastAPI()
    f_app.include_router(
        create_fastapi_router(
            svc,
            user_resolver=lambda req: RequestUser(user_id=req.headers.get("X-User", "u1"), username="u1"),
        )
    )
    tc = TestClient(f_app)
    r404 = tc.get("/conversations/nonexistent_conv")
    assert r404.status_code == 404
    assert r404.headers.get("X-Error-Code") == "CONVERSATION_NOT_FOUND"
    assert r404.json()["detail"]["code"] == "CONVERSATION_NOT_FOUND"

    # 测试 nullable action / approved / selectedOptionIds 解析不报 422
    from tidaltolabs.agent_runtime.fastapi import HitlResolutionBody

    parsed_body = HitlResolutionBody.model_validate(
        {"requestId": "req1", "selectedOptionIds": ["a", "b"], "approved": False}
    )
    assert parsed_body.selected_option_ids == ["a", "b"] and parsed_body.action is None

    await svc.shutdown()
    await app.aclose()
    await dummy_llm.aclose()


async def test_b6_r2_runtime_atomic_lua_mode_check_and_cleanup(tmp_path: Any) -> None:
    """验证 b6-r2：Lua 原子发布不丢 done、未启动单终态、selectedOptionId=null、模式前检、孤儿异常清理与列宽对齐。"""
    import asyncio
    from datetime import datetime, timezone

    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from tidaltolabs.agent_core import (
        AgentRuntimeApp,
        ArtifactResult,
        CoreError,
        ModeSpec,
    )
    from tidaltolabs.agent_llm import LlmRouter
    from tidaltolabs.agent_protocol import (
        ContentDeltaPayload,
        DonePayload,
        SseEventFrame,
        TurnAuditRecord,
    )

    from tidaltolabs.agent_runtime import (
        AgentSessionService,
        AsyncJobManager,
        InMemoryConversationStore,
        InMemoryRunBroker,
        InMemoryScheduleStore,
        InMemoryTaskLedgerStore,
        LocalFsArtifactStore,
        RedisDispatchPayloadStore,
        RedisStreamBroker,
        ScheduledJobRecord,
        sanitize_turn_audit,
    )
    from tidaltolabs.agent_runtime.fastapi import HitlResolutionBody, RequestUser, create_fastapi_router

    # 1. HitlResolutionBody 兼容 selectedOptionId=null（不报 422）
    body_null = HitlResolutionBody.model_validate(
        {"requestId": "req_null", "selectedOptionId": None, "action": "cancel"}
    )
    assert body_null.selected_option_id is None

    # 2. RedisDispatchPayloadStore.pop 兼容 Redis<6.2 GETDEL 报错自动降级 Lua 与坏 JSON 容错
    class _LegacyRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        async def set(self, k: str, v: str, *, ex: int | None = None) -> None:
            _ = ex
            self.kv[k] = v

        async def getdel(self, _k: str) -> Any:
            raise RuntimeError("ERR unknown command 'GETDEL'")

        async def eval(self, _script: str, _n: int, k: str) -> str | None:
            return self.kv.pop(k, None)

    leg_cli = _LegacyRedis()
    dp_store = RedisDispatchPayloadStore(redis_client=leg_cli)
    await dp_store.stash("t_leg", {"sql": "SELECT 1"})
    assert await dp_store.pop("t_leg") == {"sql": "SELECT 1"}
    await leg_cli.set("agent:dispatch_payload:t_bad", "{broken-json")
    assert await dp_store.pop("t_bad") is None

    # 3. RedisStreamBroker 原子 Lua 发布（register_script 路径）并发不丢 done
    class _AtomicLuaFakeRedis:
        def __init__(self) -> None:
            self.strings: dict[str, str] = {}
            self.hashes: dict[str, dict[str, str]] = {}
            self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
            self._next_id = 0

        def register_script(self, _script: str) -> Any:
            return lambda keys=(), args=(): None

        async def set(self, k: str, v: Any, *, nx: bool = False, ex: int | None = None) -> bool:
            _ = ex
            if nx and k in self.strings:
                return False
            self.strings[k] = str(v)
            return True

        async def get(self, k: str) -> str | None:
            return self.strings.get(k)

        async def hset(self, k: str, mapping: dict[str, str] | None = None) -> int:
            if mapping:
                self.hashes.setdefault(k, {}).update(mapping)
            return 1

        async def hget(self, k: str, field: str) -> str | None:
            return self.hashes.get(k, {}).get(field)

        async def hgetall(self, k: str) -> dict[str, str]:
            return dict(self.hashes.get(k, {}))

        async def expire(self, _k: str, _ttl: int) -> bool:
            return True

        async def xrange(self, k: str, *, min: str = "-", max: str = "+") -> list[tuple[str, dict[str, str]]]:
            _ = max
            items = self.streams.get(k, [])
            if min == "-":
                return list(items)
            anchor = int(min[1:].split("-")[0]) if min.startswith("(") else int(min.split("-")[0])
            return [(eid, f) for eid, f in items if int(eid.split("-")[0]) > anchor]

        async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
            if "HINCRBY" in script:
                keys = args[:numkeys]
                argv = args[numkeys:]
                meta_k, stream_k = str(keys[0]), str(keys[1])
                ev, prefix, suffix, rid, now_iso = (
                    str(argv[0]),
                    str(argv[1]),
                    str(argv[2]),
                    str(argv[3]),
                    str(argv[4]),
                )
                h = self.hashes.setdefault(meta_k, {})
                seq = int(h.get("last_seq", "0")) + 1
                h["last_seq"] = str(seq)
                h["run_id"] = rid
                h["updated_at"] = now_iso
                self._next_id += 1
                eid = f"{self._next_id}-0"
                self.streams.setdefault(stream_k, []).append(
                    (eid, {"event": ev, "seq": str(seq), "payload": f"{prefix}{seq}{suffix}"})
                )
                return seq
            key, expected = str(args[0]), str(args[1])
            if self.strings.get(key) == expected:
                self.strings.pop(key, None)
                return 1
            return 0

    atomic_redis = _AtomicLuaFakeRedis()
    r_broker = RedisStreamBroker(redis_client=atomic_redis)
    gate = asyncio.Event()

    async def _holding_runner(rid: str) -> Any:
        await gate.wait()
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="ok"))
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    rid_a = await r_broker.start_run(conversation_uid="c_lua", user_id="u1", runner_factory=_holding_runner)
    await asyncio.sleep(0.01)
    # 并发向同一 run_id 发布与释放
    await r_broker.publish(
        rid_a, SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="pre"))
    )
    gate.set()
    sub_frames = [f async for f in r_broker.subscribe(rid_a)]
    assert sub_frames[-1].event == "done"

    # InMemoryRunBroker 未启动并发 cancel_run + shutdown 只写入唯一终态 error 帧
    mem_broker = InMemoryRunBroker()

    async def _never_started_runner(_rid: str) -> Any:
        await asyncio.sleep(5)
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid_m = await mem_broker.start_run(
        conversation_uid="c_mem_race", user_id="u1", runner_factory=_never_started_runner
    )
    await asyncio.gather(mem_broker.cancel_run(rid_m), mem_broker.shutdown(grace_seconds=0.05))
    frames_m = [f async for f in mem_broker.subscribe(rid_m)]
    assert sum(1 for f in frames_m if f.event == "error") == 1

    # 4. service.start_turn 前置模式校验不写入脏会话
    dummy_llm = LlmRouter.from_dict(
        {
            "providers": {"p": {"base_url": "http://mock/v1"}},
            "models": {"m": {"provider": "p", "model_name": "m", "kind": "chat", "api": "openai-completions"}},
            "slots": {"chat.main": {"kind": "chat", "primary": "m"}},
        }
    )
    app = AgentRuntimeApp(llm=dummy_llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    convs = InMemoryConversationStore()
    ledger = InMemoryTaskLedgerStore()
    art_store = LocalFsArtifactStore(tmp_path / "r2_arts")
    svc = AgentSessionService(
        app=app,
        conversations=convs,
        broker=InMemoryRunBroker(),
        task_ledger=ledger,
        artifacts=art_store,
    )
    try:
        await svc.start_turn(
            message="bad mode",
            user_id="u1",
            mode="nonexistent_mode",
            conversation_uid="c_bad_mode",
        )
        raise AssertionError("expected CoreError")
    except CoreError as exc:
        assert exc.error_code == "MODE_NOT_FOUND"
    assert await convs.get_conversation("c_bad_mode") is None

    # 5. FastAPI /runs 使用不存在模式同步返回 404 + X-Error-Code
    f_app = FastAPI()
    f_app.include_router(
        create_fastapi_router(
            svc,
            user_resolver=lambda _req: RequestUser(user_id="u1", username="u1"),
        )
    )
    client = TestClient(f_app)
    resp = client.post("/runs", json={"message": "hi", "mode": "no_such_mode"})
    assert resp.status_code == 404
    assert resp.headers.get("X-Error-Code") == "MODE_NOT_FOUND"

    # 6. AsyncJobManager complete_task 抛错时 finally 清理孤儿产物
    class _ErrLedger(InMemoryTaskLedgerStore):
        async def complete_task(self, task_uid: str, **kwargs: Any) -> Any:
            raise RuntimeError("db failure")

    class _TxtHandler:
        task_kind = "txt_job"

        async def run(self, task_uid: str, payload: dict[str, Any], ctx: Any, progress: Any) -> ArtifactResult:
            return ArtifactResult(filename="should_delete.txt", mime_type="text/plain", content=b"leak")

    err_ledger = _ErrLedger()
    job_mgr = AsyncJobManager(
        task_ledger=err_ledger,
        artifacts=art_store,
        conversations=convs,
        broker=svc.broker,
    )
    ctx_j = app.create_context(user_id="u1", username="u1")
    t_rec = await job_mgr.submit(handler=_TxtHandler(), task_type="txt_job", title="x", payload={}, ctx=ctx_j)
    await job_mgr.wait_for(t_rec.task_uid)
    assert list((tmp_path / "r2_arts").rglob("should_delete.txt")) == []
    await job_mgr.shutdown(grace_seconds=0.05)

    # 7. ScheduleStore.upsert_job 禁止跨属主覆写 & audit 截断严格不超 PG 列宽
    sched = InMemoryScheduleStore()
    job1 = ScheduledJobRecord(
        job_uid="j_owner",
        name="job",
        interval_seconds=60,
        next_run_at=datetime.now(timezone.utc),
        mode="default",
        prompt="hi",
        owner_id="u1",
    )
    await sched.upsert_job(job1)
    try:
        await sched.upsert_job(job1.model_copy(update={"owner_id": "u2"}))
        raise AssertionError("expected PermissionError")
    except PermissionError:
        pass

    ta = sanitize_turn_audit(
        TurnAuditRecord(
            run_id="r_a",
            conversation_uid="c_a",
            user_id="u1",
            mode="default",
            status="failed",
            guard_verdict="X" * 200,
            fast_lane_route="Y" * 300,
            error_code="E" * 300,
        )
    )
    assert len(ta.guard_verdict or "") <= 64
    assert len(ta.fast_lane_route or "") <= 128
    assert len(ta.error_code or "") <= 128

    await svc.shutdown()
    await app.aclose()
    await dummy_llm.aclose()
