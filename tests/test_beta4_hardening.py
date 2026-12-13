"""M07 (1.0.0b4) agent-runtime Broker 原子锁、CAS 终态、审计脱敏与非阻塞摘要回归测试。"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    CompactionConfig,
    ModeSpec,
    ToolResult,
    local_tool,
)
from tidaltolabs.agent_llm import (
    LlmKitConfig,
    LlmRouter,
    ModelSpec,
    ProviderConfig,
    SlotBinding,
)
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    CanonicalMessage,
    TextBlock,
    TurnAuditRecord,
)

from tidaltolabs.agent_runtime import (
    AgentSessionService,
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryTaskLedgerStore,
    RedisRawStreamBroker,
    RunNotFoundError,
    sanitize_turn_audit,
)
from tidaltolabs.agent_runtime.sqlalchemy import SqlAlchemyStoreSuite


def _sse_response(chunks: list[dict[str, Any]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks] + ["data: [DONE]\n\n"]
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


async def test_raw_broker_rollback_crash_lock_release_not_found_and_maxlen() -> None:
    """验证 register_run 失败回滚锁、崩溃先清锁再发 error、Redis 缺失抛 RunNotFoundError 与内存上限裁剪。"""
    # 1. Redis 模式：register_run hset 失败回滚活跃锁；subscribe_raw 不存在抛 RunNotFoundError
    class _FailingMetaRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        async def set(self, key: str, value: str, **_kwargs: Any) -> bool:
            if key in self.kv:
                return False
            self.kv[key] = value
            return True

        async def get(self, key: str) -> str | None:
            return self.kv.get(key)

        async def delete(self, key: str) -> int:
            return 1 if self.kv.pop(key, None) is not None else 0

        async def hset(self, *_args: Any, **_kwargs: Any) -> int:
            raise RuntimeError("redis hset failure")

        async def hgetall(self, _key: str) -> dict[str, str]:
            return {}

        async def xrange(self, _key: str, _start: str, _end: str) -> list[Any]:
            return []

    bad_redis = _FailingMetaRedis()
    r_broker = RedisRawStreamBroker(redis_provider=lambda: bad_redis, sub_redis_provider=lambda: bad_redis)

    async def _broken_register(**_kwargs: Any) -> None:
        raise RuntimeError("register_run failure")

    r_broker.register_run = _broken_register  # type: ignore[method-assign]

    async def _noop_stream(_cancel: Callable[[], Awaitable[bool]]) -> AsyncIterator[str]:
        yield 'event: done\ndata: {"seq":1,"finishReason":"stop"}\n\n'

    with pytest.raises(RuntimeError, match="register_run failure"):
        await r_broker.start_background_run(
            run_id="r_fail_reg",
            user_id=1,
            mode="data",
            user_message="hi",
            conversation_uid="c_rollback",
            runner_factory=_noop_stream,
        )
    # 活跃锁必须已回滚清理
    assert await r_broker.get_conversation_active_run("c_rollback", 1) is None

    with pytest.raises(RunNotFoundError):
        async for _ in r_broker.subscribe_raw("r_not_exists"):
            pass

    # P1-4: Redis 通信异常不可误判为 404 RunNotFoundError
    class _NetworkErrorRedis(_FailingMetaRedis):
        async def xrange(self, _key: str, _start: str, _end: str) -> list[Any]:
            raise ConnectionError("redis connection reset")

    net_err_broker = RedisRawStreamBroker(
        redis_provider=lambda: _NetworkErrorRedis(),
        sub_redis_provider=lambda: _NetworkErrorRedis(),
    )
    err_frames = [raw async for raw in net_err_broker.subscribe_raw("r_net_err")]
    assert err_frames == []

    # P0-4: 降级写入本地锁后即使 Redis 恢复，clear_conversation_active_run 仍须同步清除本地僵尸锁
    r_broker._mem_conv_active["c_fallback"] = {"runId": "r_fb_1", "userId": 1, "mode": "data", "status": "running"}
    await r_broker.clear_conversation_active_run("c_fallback", "r_fb_1")
    assert await r_broker.get_conversation_active_run("c_fallback", 1) is None

    # 2. 内存模式：stream_maxlen 裁剪（下限钳制为 100）+ 崩溃发 error 前已先释放活跃锁（消除 409 竞态）
    mem_broker = RedisRawStreamBroker(redis_provider=lambda: None, stream_maxlen=100)
    seen_lock_on_error: list[Any] = []

    async def _crash_stream(_cancel: Callable[[], Awaitable[bool]]) -> AsyncIterator[str]:
        yield 'event: run_started\ndata: {"seq":1,"runId":"r_crash","conversationUid":"c_crash","mode":"data"}\n\n'
        for idx in range(2, 108):
            yield f'event: content_delta\ndata: {{"seq":{idx},"delta":"x"}}\n\n'
        raise ValueError("boom")

    await mem_broker.start_background_run(
        run_id="r_crash",
        user_id=7,
        mode="data",
        user_message="crash",
        conversation_uid="c_crash",
        runner_factory=_crash_stream,
    )
    frames: list[str] = []
    async for raw in mem_broker.subscribe_raw("r_crash", after_seq=0):
        frames.append(raw)
        if "event: error\n" in raw:
            seen_lock_on_error.append(await mem_broker.get_conversation_active_run("c_crash", 7))
    assert seen_lock_on_error == [None]
    # 内存事件列表严格不超过 stream_maxlen=100
    assert len(mem_broker._mem_runs["r_crash"].events) <= 100


async def test_session_service_audit_dedup_meta_exclusion_and_async_compaction() -> None:
    """验证监听器幂等去重、tool_call_count 排除 is_meta、非法 guard_source 归一化与非阻塞后台摘要。"""
    compactor_started = asyncio.Event()
    compactor_release = asyncio.Event()

    async def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        if body.get("model") == "cmp":
            compactor_started.set()
            await compactor_release.wait()
            return httpx.Response(
                200,
                json={"choices": [{"finish_reason": "stop", "message": {"content": "异步摘要结果"}}]},
            )
        if len([m for m in body["messages"] if m["role"] == "tool"]) == 0:
            return _sse_response(
                [
                    {
                        "choices": [
                            {
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": "c_meta",
                                            "function": {"name": "meta_tool", "arguments": "{}"},
                                        },
                                        {
                                            "index": 1,
                                            "id": "c_real",
                                            "function": {"name": "real_tool", "arguments": "{}"},
                                        },
                                    ]
                                }
                            }
                        ]
                    },
                    {"choices": [{"delta": {}, "finish_reason": "tool_calls"}]},
                ]
            )
        return _sse_response(
            [
                {"choices": [{"delta": {"content": "答复内容足够长以触发异步摘要处理。"}}]},
                {"choices": [{"delta": {}, "finish_reason": "stop"}]},
            ]
        )

    router = LlmRouter(
        LlmKitConfig(
            providers={"p": ProviderConfig(id="p", base_url="http://mock.local/v1")},
            models={
                "p/main": ModelSpec(
                    id="p/main", provider="p", model_name="main", kind="chat", api="openai-completions"
                ),
                "p/cmp": ModelSpec(
                    id="p/cmp", provider="p", model_name="cmp", kind="chat", api="openai-completions"
                ),
            },
            slots={
                "chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/main"),
                "chat.compactor": SlotBinding(slot="chat.compactor", kind="chat", primary="p/cmp"),
            },
        ),
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    app = AgentRuntimeApp(
        llm=router,
        compaction_config=CompactionConfig(history_compact_trigger_tokens=5, keep_recent_history_messages=1),
    )
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    @local_tool(name="meta_tool", description="元工具", parameters_schema={"type": "object"}, is_meta=True)
    async def meta_tool(_args: dict[str, Any], _ctx: AgentContext) -> ToolResult:
        return ToolResult(ok=True, text="meta ok")

    @local_tool(name="real_tool", description="业务工具", parameters_schema={"type": "object"})
    async def real_tool(_args: dict[str, Any], _ctx: AgentContext) -> ToolResult:
        return ToolResult(ok=True, text="real ok")

    app.register_tool(meta_tool)
    app.register_tool(real_tool)

    audits = InMemoryAuditStore()
    convs = InMemoryConversationStore()
    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=convs,
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        audits=audits,
        auto_compact_history=True,
        compactor_slot="chat.compactor",
        persist_intermediate_steps=False,
    )
    # P1-3: 共享同一 app 与同一 audits 构造第二个 AgentSessionService 实例时不再重复挂载监听器
    before_count = len(getattr(app.registry, "_audit_listeners", []))
    AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=convs,
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        audits=audits,
    )
    assert len(getattr(app.registry, "_audit_listeners", [])) == before_count

    # 先预置两条历史消息确保触发摘要
    await convs.create_conversation("c_async_cmp", user_id="u1")
    await convs.append_messages(
        "c_async_cmp",
        [
            CanonicalMessage(id="m1", role="user", blocks=[TextBlock(text="历史问题一" * 10)]),
            CanonicalMessage(id="m2", role="assistant", blocks=[TextBlock(text="历史答复一" * 10)]),
        ],
    )

    t0 = time.monotonic()
    _cid, rid = await svc.start_turn(
        message="请帮我分析最新指标",
        user_id="u1",
        conversation_uid="c_async_cmp",
    )
    frames = [f async for f in svc.stream_run(rid)]
    done_elapsed = time.monotonic() - t0
    assert frames[-1].event == "done"
    # done 帧绝不被尚未释放的 compactor 阻塞
    assert done_elapsed < 1.0
    await asyncio.wait_for(compactor_started.wait(), timeout=2.0)
    compactor_release.set()
    await svc.wait_background_tasks()

    conv_after = await convs.get_conversation("c_async_cmp")
    assert conv_after is not None and conv_after.rolling_summary == "异步摘要结果"

    # tool_call_count 排除 is_meta
    turn_audits = await audits.list_turn_audits(conversation_uid="c_async_cmp")
    assert len(turn_audits) == 1
    assert turn_audits[0].tool_call_count == 1

    # get_recent_messages 在 metadata 暴露 seq
    recent = await convs.get_recent_messages("c_async_cmp", limit=2)
    assert [m.metadata.get("seq") for m in recent] == [3, 4]
    await svc.shutdown()
    await router.aclose()


async def test_sqlalchemy_cas_audit_sanitize_and_seq_exposure(tmp_path: Path) -> None:
    """验证 SQLAlchemy 终态 CAS 保护、审计并发幂等写入、全字段脱敏与消息 seq 暴露。"""
    # 1. sanitize_turn_audit 脱敏新增 4 字段 + post_sanitizer 钩子
    rec = TurnAuditRecord(
        run_id="r_san",
        conversation_uid="c_san",
        user_id="u1",
        mode="data",
        status="failed",
        error_code="ERR sk-1234567890abcdef123456",
        guard_verdict="refuse Bearer secret_token_abcdef1234567890",
        fast_lane_route="route password=supersecretval",
        tripped_scopes=["scope sk-abcdef1234567890abcdef"],
    )
    sanitized = sanitize_turn_audit(
        rec,
        post_sanitizer=lambda r: r.model_copy(
            update={"tripped_scopes": [sc.replace("scope ", "masked ") for sc in r.tripped_scopes]}
        ),
    )
    assert "sk-1234567890abcdef" not in (sanitized.error_code or "")
    assert "secret_token_abcdef1234567890" not in (sanitized.guard_verdict or "")
    assert "supersecretval" not in (sanitized.fast_lane_route or "")
    assert all(
        "sk-abcdef1234567890abcdef" not in sc and sc.startswith("masked ")
        for sc in sanitized.tripped_scopes
    )

    # P1-5: 验证 InMemoryAuditStore 与 SqlAlchemyStoreSuite 透传 post_sanitizer 钩子
    mem_audits = InMemoryAuditStore(
        post_sanitizer=lambda r: r.model_copy(update={"reason_detail": "post_cleaned"}),
    )
    saved_mem = await mem_audits.record_turn_audit(rec)
    assert saved_mem.reason_detail == "post_cleaned"

    # 2. SQLAlchemy 终态 CAS 保护（含 status=None 心跳）+ 重复 record_turn_audit 幂等更新 + seq 暴露
    db_path = tmp_path / "m07_cas.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    suite = SqlAlchemyStoreSuite.from_engine(
        engine,
        post_sanitizer=lambda r: r.model_copy(update={"reason_detail": "sql_post_cleaned"}),
    )
    await suite.upgrade_schema()
    try:
        await suite.conversations.create_conversation("c_sql", user_id="u1")
        await suite.conversations.append_messages(
            "c_sql",
            [
                CanonicalMessage(id="sm1", role="user", blocks=[TextBlock(text="q1")]),
                CanonicalMessage(id="sm2", role="assistant", blocks=[TextBlock(text="a1")]),
                CanonicalMessage(id="sm3", role="user", blocks=[TextBlock(text="q2")]),
            ],
        )
        recent = await suite.conversations.get_recent_messages("c_sql", limit=2)
        assert [m.metadata.get("seq") for m in recent] == [2, 3]

        await suite.task_ledger.create_task(
            AsyncTaskRecord(task_uid="tk_cas", task_type="export", title="导出", status="running")
        )
        done = await suite.task_ledger.complete_task("tk_cas", summary_payload={"rows": 10})
        assert done is not None and done.status == "succeeded" and done.progress_pct == 100
        # 终态后 update(status="running") / update(status=None 心跳) / fail 均不得覆盖
        after_prog = await suite.task_ledger.update_task_progress("tk_cas", status="running", progress_pct=50)
        assert after_prog is not None and after_prog.status == "succeeded" and after_prog.progress_pct == 100
        after_heartbeat = await suite.task_ledger.update_task_progress(
            "tk_cas", status=None, stage="stale_stage", progress_pct=30
        )
        assert (
            after_heartbeat is not None
            and after_heartbeat.status == "succeeded"
            and after_heartbeat.progress_pct == 100
            and after_heartbeat.stage != "stale_stage"
        )
        after_fail = await suite.task_ledger.fail_task("tk_cas", error_message="late fail")
        assert after_fail is not None and after_fail.status == "succeeded"

        # 内存 TaskLedgerStore 同样拒绝终态下 status=None 心跳覆写
        mem_ledger = InMemoryTaskLedgerStore()
        await mem_ledger.create_task(
            AsyncTaskRecord(task_uid="tk_m", task_type="export", title="导出", status="running")
        )
        await mem_ledger.complete_task("tk_m")
        mem_hb = await mem_ledger.update_task_progress("tk_m", status=None, stage="late", progress_pct=20)
        assert mem_hb.status == "succeeded" and mem_hb.progress_pct == 100 and mem_hb.stage != "late"

        # 审计表同 run_id 重复写入幂等更新且 post_sanitizer 生效
        a1 = TurnAuditRecord(run_id="r_dup", conversation_uid="c_sql", user_id="u1", mode="data", status="succeeded")
        a2 = a1.model_copy(update={"total_steps": 5})
        await suite.audits.record_turn_audit(a1)
        await suite.audits.record_turn_audit(a2)
        listed = await suite.audits.list_turn_audits(conversation_uid="c_sql")
        assert len(listed) == 1 and listed[0].total_steps == 5 and listed[0].reason_detail == "sql_post_cleaned"
    finally:
        await engine.dispose()


async def test_fastapi_hitl_resolution_passthrough_and_dispatch_summary_isolation() -> None:
    """验证 P0-1/P0-3：FastAPI HitlResolutionBody 透传 action/customInput，且异步派发敏感字段绝不外泄。"""
    from fastapi import FastAPI
    from tidaltolabs.agent_core import (
        ArtifactResult,
        RouteContinue,
        RouteDispatchAsync,
        RouteVerdict,
        TurnInput,
    )

    from tidaltolabs.agent_runtime.fastapi import create_fastapi_router

    seen_resolutions: list[dict[str, Any]] = []
    seen_exec_payloads: list[dict[str, Any]] = []
    exec_done = asyncio.Event()

    class _CaptureRouterHook:
        order = 5

        async def route(self, turn: TurnInput, mode: ModeSpec, ctx: AgentContext) -> RouteVerdict:
            _ = (mode, ctx)
            if turn.hitl_resolution is not None:
                seen_resolutions.append(
                    {
                        "request_id": turn.hitl_resolution.request_id,
                        "selected_option_id": turn.hitl_resolution.selected_option_id,
                        "approved": turn.hitl_resolution.approved,
                        "action": turn.hitl_resolution.action,
                        "custom_input": turn.hitl_resolution.custom_input,
                    }
                )
                return RouteDispatchAsync(
                    task_kind="secret_export",
                    payload={
                        "taskUid": "tsk_iso_01",
                        "title": "安全导出",
                        "sql": "SELECT secret_col FROM private_tbl",
                        "export_ticket": "tk_secret_99",
                    },
                    summary_payload={"taskUid": "tsk_iso_01", "title": "安全导出"},
                    immediate_reply="已安全派发导出任务。",
                )
            return RouteContinue()

    class _SecretExecutor:
        task_kind = "secret_export"

        async def run(
            self,
            task_uid: str,
            payload: dict[str, Any],
            ctx: AgentContext,
            progress: Any,
        ) -> ArtifactResult:
            _ = (task_uid, ctx, progress)
            seen_exec_payloads.append(dict(payload))
            exec_done.set()
            return ArtifactResult(filename="ok.txt", mime_type="text/plain", content=b"ok")

    cfg = LlmKitConfig(
        providers={"p": ProviderConfig(id="p", base_url="http://mock.local/v1")},
        models={
            "p/main": ModelSpec(
                id="p/main", provider="p", model_name="main", kind="chat", api="openai-completions"
            )
        },
        slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/main")},
    )
    router = LlmRouter(
        cfg,
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(
                    200, json={"choices": [{"finish_reason": "stop", "message": {"content": "ok"}}]}
                )
            )
        ),
    )
    app = AgentRuntimeApp(llm=router)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    app.register_hook(_CaptureRouterHook())
    app.register_executor(_SecretExecutor())

    ledger = InMemoryTaskLedgerStore()
    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=ledger,
        artifacts=InMemoryArtifactStore(),
        audits=InMemoryAuditStore(),
    )

    api = FastAPI()
    api.include_router(create_fastapi_router(svc))

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
        # 省略 selectedOptionId，同时传入 action="revise" 与 customInput，不应触发 422 且必须完整透传
        resp = await client.post(
            "/runs/stream",
            json={
                "message": "提交自定义修订",
                "mode": "default",
                "hitlResolution": {
                    "requestId": "hitl_req_1",
                    "action": "revise",
                    "customInput": "仅导出近7天",
                    "payload": {"values": {"title": "安全导出"}},
                },
            },
        )
        assert resp.status_code == 200
        body_text = resp.text
        # SSE 帧绝不得包含敏感 sql / export_ticket
        assert "SELECT secret_col" not in body_text
        assert "tk_secret_99" not in body_text
        assert "已安全派发导出任务" in body_text

    await asyncio.wait_for(exec_done.wait(), timeout=2.0)
    assert seen_resolutions == [
        {
            "request_id": "hitl_req_1",
            "selected_option_id": "",
            "approved": True,
            "action": "revise",
            "custom_input": "仅导出近7天",
        }
    ]
    # 后端执行器收到完整受保护字段，但账本任务记录 summary_payload 绝不泄露
    assert len(seen_exec_payloads) == 1
    assert seen_exec_payloads[0]["sql"] == "SELECT secret_col FROM private_tbl"
    assert seen_exec_payloads[0]["export_ticket"] == "tk_secret_99"
    task_rec = await ledger.get_task("tsk_iso_01")
    assert task_rec is not None
    assert "sql" not in task_rec.summary_payload
    assert "export_ticket" not in task_rec.summary_payload
    await svc.shutdown()
    await router.aclose()

