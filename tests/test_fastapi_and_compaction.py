"""FastAPI 路由适配器 7 端点集成测试与跨轮自动滚动摘要测试。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
from fastapi import FastAPI, Request
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    ArtifactResult,
    CompactionConfig,
    ModeSpec,
    RouteContinue,
    RouteDispatchAsync,
    RouteVerdict,
    ToolResult,
    TurnInput,
    local_tool,
)
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, SlotBinding

from tidaltolabs.agent_runtime import (
    AgentSessionService,
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryTaskLedgerStore,
    __version__,
)
from tidaltolabs.agent_runtime.fastapi import RequestUser, create_fastapi_router


def _sse_response(chunks: list[dict[str, object]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


def _build_llm(*, compactor_reply: str = "历史摘要：用户咨询了网关超时排查。", delay_chat: float = 0.0) -> LlmRouter:
    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if not body.get("stream", True):
            return httpx.Response(
                200,
                json={
                    "id": "cmp_1",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": compactor_reply}}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 8, "total_tokens": 18},
                },
            )
        if delay_chat > 0:
            await asyncio.sleep(delay_chat)
        return _sse_response(
            [
                {"choices": [{"delta": {"content": "已收到"}, "finish_reason": None}]},
                {
                    "choices": [{"delta": {"content": "，正在处理。"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 4, "total_tokens": 9},
                },
            ]
        )

    transport = httpx.MockTransport(handler)
    cfg = LlmKitConfig(
        providers={"mock": ProviderConfig(id="mock", base_url="http://mock/v1")},
        models={
            "mock/chat-m": ModelSpec(
                id="mock/chat-m",
                provider="mock",
                model_name="gpt-mock",
                kind="chat",
                api="openai-completions",
            ),
        },
        slots={
            "chat.main": SlotBinding(slot="chat.main", kind="chat", primary="mock/chat-m"),
            "chat.compactor": SlotBinding(slot="chat.compactor", kind="chat", primary="mock/chat-m"),
        },
    )
    return LlmRouter(cfg, http_client=httpx.AsyncClient(transport=transport))


class _DemoJobExecutor:
    def __init__(self, *, hold_seconds: float = 0.0) -> None:
        self._hold = hold_seconds

    @property
    def task_kind(self) -> str:
        return "demo_export"

    async def run(
        self,
        task_uid: str,
        payload: dict[str, Any],
        ctx: AgentContext,
        progress: Callable[[str, int, str], Awaitable[None]],
    ) -> ArtifactResult:
        _ = (task_uid, payload, ctx)
        await progress("prepare", 25, "准备导出")
        if self._hold > 0:
            await asyncio.sleep(self._hold)
        return ArtifactResult(
            filename="中文报告.md",
            mime_type="text/markdown",
            content="# 导出成功\n\n详情见附件。".encode(),
            summary_payload={"ok": True},
        )


class _DispatchHook:
    order = 10

    async def route(self, turn: TurnInput, mode: ModeSpec, ctx: AgentContext) -> RouteVerdict:
        _ = (mode, ctx)
        if "导出" in turn.message:
            return RouteDispatchAsync(
                task_kind="demo_export",
                payload={"topic": turn.message},
                immediate_reply="已为您发起异步导出任务。",
            )
        return RouteContinue()


def _header_user_resolver(request: Request) -> RequestUser:
    uid = request.headers.get("x-user-id", "u_alice")
    return RequestUser(user_id=uid, username=f"name_{uid}")


async def test_fastapi_router_end_to_end_and_ownership_guards() -> None:
    assert __version__ == "1.0.0b7"
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="你是测试助手"))
    app.register_executor(_DemoJobExecutor())
    app.register_hook(_DispatchHook())

    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
    )

    web = FastAPI()
    web.include_router(create_fastapi_router(svc, user_resolver=_header_user_resolver))

    headers_alice = {"x-user-id": "u_alice"}
    headers_bob = {"x-user-id": "u_bob"}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:
        # 1. 启动触发异步导出任务的对话轮次（携带 hitlResolution 验证透传解析）
        resp = await client.post(
            "/runs",
            headers=headers_alice,
            json={
                "message": "请帮我导出分析报告",
                "mode": "default",
                "conversationUid": "conv_f1",
                "hitlResolution": {"requestId": "h1", "selectedOptionId": "ok", "approved": True},
            },
        )
        assert resp.status_code == 200
        start_data = resp.json()
        assert start_data["conversationUid"] == "conv_f1"
        run_id = start_data["runId"]

        # 2. 消费完整 SSE 事件流
        stream_resp = await client.get(f"/runs/{run_id}/stream", headers=headers_alice)
        assert stream_resp.status_code == 200
        assert stream_resp.headers["content-type"].startswith("text/event-stream")
        raw_sse = stream_resp.text
        assert "event: async_task_created" in raw_sse
        assert "event: done" in raw_sse

        # 3. 携带 afterSeq 断点续流回放：跳过前 2 帧后帧数应严格少于全量
        resume_resp = await client.get(f"/runs/{run_id}/stream?afterSeq=2", headers=headers_alice)
        assert resume_resp.status_code == 200
        resume_count = resume_resp.text.count("event:")
        assert resume_count < raw_sse.count("event:")

        # 4. 等待后台异步任务完结，验证 /tasks 与 /artifacts/{artifact_uid}
        tasks_list = await svc.task_ledger.list_tasks(conversation_uid="conv_f1")
        assert len(tasks_list) == 1
        rec = await svc.jobs.wait_for(tasks_list[0].task_uid)
        assert rec is not None and rec.status == "succeeded" and rec.artifact is not None

        tasks_http = await client.get("/tasks?conversationUid=conv_f1", headers=headers_alice)
        assert tasks_http.status_code == 200
        assert len(tasks_http.json()) == 1

        art_uid = rec.artifact.artifact_uid
        dl_ok = await client.get(f"/artifacts/{art_uid}", headers=headers_alice)
        assert dl_ok.status_code == 200
        assert "导出成功" in dl_ok.text
        assert "filename*=UTF-8''" in dl_ok.headers["content-disposition"]

        # 5. 跨用户越权防护（403 / 404）与 active-run 空闲探测
        active_idle = await client.get("/conversations/conv_f1/active-run", headers=headers_alice)
        assert active_idle.status_code == 200
        assert active_idle.json() == {"activeRunId": None, "lastSeq": 0}

        r_bob_start = await client.post(
            "/runs", headers=headers_bob, json={"message": "hi", "conversationUid": "conv_f1"}
        )
        assert r_bob_start.status_code == 403
        assert (await client.get("/conversations/conv_f1/active-run", headers=headers_bob)).status_code == 403
        assert (await client.get(f"/runs/{run_id}/stream", headers=headers_bob)).status_code == 403
        assert (await client.post(f"/runs/{run_id}/cancel", headers=headers_bob)).status_code == 403
        assert (await client.get("/tasks?conversationUid=conv_f1", headers=headers_bob)).status_code == 403
        assert (await client.post(f"/tasks/{rec.task_uid}/cancel", headers=headers_bob)).status_code == 403
        assert (await client.get(f"/artifacts/{art_uid}", headers=headers_bob)).status_code == 403

        assert (await client.get("/runs/missing_run/stream", headers=headers_alice)).status_code == 404
        assert (await client.post("/runs/missing_run/cancel", headers=headers_alice)).status_code == 404
        assert (await client.get("/artifacts/missing_art", headers=headers_alice)).status_code == 404
        assert (await client.post("/tasks/missing_task/cancel", headers=headers_alice)).json() == {"cancelled": False}

    await svc.shutdown()
    await llm.aclose()


async def test_fastapi_busy_conflict_and_cancel_active_run_and_task() -> None:
    llm = _build_llm(delay_chat=0.2)
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="你是测试助手"))
    app.register_executor(_DemoJobExecutor(hold_seconds=0.3))
    app.register_hook(_DispatchHook())

    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
    )
    web = FastAPI()
    web.include_router(create_fastapi_router(svc))

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:
        r1 = await client.post("/runs", json={"message": "普通聊天先挂起一会儿", "conversationUid": "conv_busy"})
        assert r1.status_code == 200
        run_id = r1.json()["runId"]

        # 同会话并发触发应返回 409 RunBusyError
        r_busy = await client.post("/runs", json={"message": "插队提问", "conversationUid": "conv_busy"})
        assert r_busy.status_code == 409

        active = await client.get("/conversations/conv_busy/active-run")
        assert active.status_code == 200
        assert active.json()["activeRunId"] == run_id

        cancel_res = await client.post(f"/runs/{run_id}/cancel")
        assert cancel_res.status_code == 200
        assert cancel_res.json()["cancelled"] is True
        async for _ in svc.stream_run(run_id):
            pass

        # 再测取消异步长任务
        r2 = await client.post("/runs", json={"message": "帮我导出长报表", "conversationUid": "conv_busy"})
        assert r2.status_code == 200
        async for _ in svc.stream_run(r2.json()["runId"]):
            pass
        tasks = await svc.task_ledger.list_tasks(conversation_uid="conv_busy")
        assert len(tasks) == 1
        t_cancel = await client.post(f"/tasks/{tasks[0].task_uid}/cancel")
        assert t_cancel.status_code == 200
        assert t_cancel.json()["cancelled"] is True

    await svc.shutdown()
    await llm.aclose()


async def test_session_service_auto_compacts_history_into_rolling_summary() -> None:
    llm = _build_llm(compactor_reply="总结：用户连续追问星环集群与网关指标。")
    app = AgentRuntimeApp(
        llm=llm,
        compaction_config=CompactionConfig(
            history_compact_trigger_tokens=15,
            keep_recent_history_messages=2,
        ),
    )
    app.register_mode(ModeSpec(name="default", system_prompt="你是测试助手"))

    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        auto_compact_history=True,
        compactor_slot="chat.compactor",
    )

    # 运行两轮对话使消息数超过 keep_recent_history_messages=2 且总 token >= 15
    for idx in range(2):
        cid, rid = await svc.start_turn(
            message=f"第 {idx + 1} 轮请详细排查网关超时、内存水位与下游 StarRocks 连接数异常原因。",
            user_id="u1",
            conversation_uid="conv_cmp",
        )
        assert cid == "conv_cmp"
        frames = [frame async for frame in svc.stream_run(rid)]
        assert frames[-1].event == "done"

    await svc.wait_background_tasks()
    conv = await svc.conversations.get_conversation("conv_cmp")
    assert conv is not None
    assert conv.rolling_summary == "总结：用户连续追问星环集群与网关指标。"

    await svc.shutdown()
    await llm.aclose()


async def test_fastapi_new_endpoints_conversations_snapshots_and_audits() -> None:
    """验证 /runs/stream、会话 CRUD、turnSnapshot 持久化、/capabilities 与 /audits/* 隔离。"""
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="你是测试助手"))

    @local_tool(
        name="echo_tool",
        description="回显工具",
        parameters_schema={"type": "object", "properties": {"q": {"type": "string"}}},
    )
    async def _echo(args: dict[str, Any], _ctx: AgentContext) -> ToolResult:
        return ToolResult(ok=True, text=f"echo:{args.get('q', '')}")

    app.register_tool(_echo)

    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        audits=InMemoryAuditStore(),
        auto_compact_history=False,
    )
    web = FastAPI()
    web.include_router(create_fastapi_router(svc, user_resolver=_header_user_resolver))

    headers_alice = {"x-user-id": "u_alice"}
    headers_bob = {"x-user-id": "u_bob"}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:
        # 1. /capabilities 探活
        cap_resp = await client.get("/capabilities", headers=headers_alice)
        assert cap_resp.status_code == 200
        cap_body = cap_resp.json()
        assert cap_body["features"]["auditEnabled"] is True
        assert any(m["name"] == "default" for m in cap_body["modes"])

        # 2. 会话 CRUD 与跨用户越权拦截
        c_resp = await client.post(
            "/conversations",
            headers=headers_alice,
            json={"conversationUid": "conv_crud_1", "title": "初始标题", "groupName": "分组1"},
        )
        assert c_resp.status_code == 200
        assert c_resp.json()["title"] == "初始标题"

        list_resp = await client.get("/conversations?groupName=分组1", headers=headers_alice)
        assert list_resp.status_code == 200 and len(list_resp.json()) == 1

        p_resp = await client.patch(
            "/conversations/conv_crud_1",
            headers=headers_alice,
            json={"title": "更新标题"},
        )
        assert p_resp.status_code == 200 and p_resp.json()["title"] == "更新标题"
        assert (await client.get("/conversations/conv_crud_1", headers=headers_bob)).status_code == 403
        assert (await client.get("/conversations/conv_missing", headers=headers_alice)).status_code == 404

        # 3. POST /runs/stream 一步直连流式执行并落库 turnSnapshot
        stream_resp = await client.post(
            "/runs/stream",
            headers=headers_alice,
            json={"conversationUid": "conv_crud_1", "message": "请直接回答"},
        )
        assert stream_resp.status_code == 200
        assert "event: done" in stream_resp.text

        detail = (await client.get("/conversations/conv_crud_1", headers=headers_alice)).json()
        assert len(detail["messages"]) == 2
        snap = detail["messages"][1]["metadata"]["turnSnapshot"]
        assert snap["status"] == "completed"
        assert snap["cleanContent"]

        # 4. 手动调用一次工具触发 ToolAuditEvent -> /audits/turns & /audits/tools
        ctx = app.create_context(user_id="u_alice", username="alice", conversation_uid="conv_crud_1", run_id="r_tool")
        await app.registry.dispatch(
            "echo_tool",
            {"q": "hi"},
            app.get_mode("default"),
            ctx,
        )

        turns_alice = (await client.get("/audits/turns", headers=headers_alice)).json()
        tools_alice = (await client.get("/audits/tools", headers=headers_alice)).json()
        assert len(turns_alice) == 1
        assert len(tools_alice) == 1 and tools_alice[0]["toolName"] == "echo_tool"
        # Bob 看不到 Alice 的审计且访问他人 conversationUid 返 403
        assert (await client.get("/audits/turns", headers=headers_bob)).json() == []
        assert (await client.get("/audits/tools?conversationUid=conv_crud_1", headers=headers_bob)).status_code == 403

        # 5. 删除会话
        del_resp = await client.delete("/conversations/conv_crud_1", headers=headers_alice)
        assert del_resp.status_code == 200 and del_resp.json()["deleted"] is True

    await svc.shutdown()
    await llm.aclose()


async def test_session_service_passthrough_callbacks_and_cancel() -> None:
    """验证 start_turn 透传 before_step / on_step_persisted 与 broker.cancel_run 组合取消探针。"""
    from tidaltolabs.agent_llm import LlmMessage

    assert __version__ == "1.0.0b7"
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        auto_compact_history=False,
    )

    seen_before: list[int] = []
    seen_persisted: list[str] = []

    async def _before_step(step: int, _ctx: AgentContext) -> list[LlmMessage]:
        seen_before.append(step)
        return []

    async def _on_persisted(_msgs: Any, kind: str) -> None:
        seen_persisted.append(kind)

    conv_uid, run_id = await svc.start_turn(
        message="你好",
        user_id="u1",
        before_step=_before_step,
        on_step_persisted=_on_persisted,
    )
    frames = [f async for f in svc.stream_run(run_id)]
    assert conv_uid
    assert seen_before == [1]
    assert "final_answer" in seen_persisted
    assert frames[-1].event == "done"

    persisted_msgs = await svc.conversations.get_messages(conv_uid, limit=10)
    asst_msg = [m for m in persisted_msgs if m.role == "assistant"][-1]
    turn_snap = asst_msg.metadata["turnSnapshot"]
    assert turn_snap["phase"] == "done"
    assert isinstance(turn_snap["transitions"], list) and len(turn_snap["transitions"]) >= 2

    # 外部 is_cancelled 回调立即生效
    _, run_cancel = await svc.start_turn(
        message="中断",
        user_id="u1",
        conversation_uid=conv_uid,
        is_cancelled=lambda: asyncio.sleep(0, result=True),
    )
    c_frames = [f async for f in svc.stream_run(run_cancel)]
    assert c_frames[-1].event == "done"
    assert c_frames[-1].payload.finish_reason == "cancelled"  # type: ignore[union-attr]

    await svc.shutdown()
    await llm.aclose()
