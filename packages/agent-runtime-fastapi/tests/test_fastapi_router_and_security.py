"""FastAPI 路由适配器安全矩阵、动态端口挂载、OpenAPI Response Model 与并发冲突测试。"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    ArtifactResult,
    FailurePolicy,
    ModeSpec,
    RouteContinue,
    RouteDispatchAsync,
    ToolResult,
    TurnInput,
    local_tool,
)
from tidaltolabs.agent_core.hooks import RouteVerdict
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, RouterOptions, SlotBinding
from tidaltolabs.agent_protocol import AsyncTaskRecord
from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    AsyncJobManager,
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryTaskLedgerStore,
    LocalFsArtifactStore,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunnerConfig,
)

from tidaltolabs.agent_runtime_fastapi import (
    HitlResolutionBody,
    RequestUser,
    __version__,
    create_fastapi_router,
)


def _sse_response(chunks: list[dict[str, object]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


def _build_llm(*, delay_chat: float = 0.0) -> LlmRouter:
    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if not body.get("stream", True):
            return httpx.Response(
                200,
                json={
                    "id": "cmp_1",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}],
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
        slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="mock/chat-m")},
    )
    return LlmRouter(cfg, options=RouterOptions(http_client=httpx.AsyncClient(transport=transport)))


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
    failure_policy: FailurePolicy = "fail_closed"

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
    assert __version__ == "1.2.0rc1"
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="你是测试助手"))
    app.register_executor(_DemoJobExecutor())
    app.register_hook(_DispatchHook())

    broker = InMemoryRunBroker()
    conversations = InMemoryConversationStore()
    task_ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    jobs = AsyncJobManager(
        task_ledger=task_ledger,
        artifacts=artifacts,
        conversations=conversations,
        broker=broker,
    )
    coord = TurnLifecycleCoordinator(app=app, broker=broker, ports=TurnPorts(history=conversations, jobs=jobs))

    web = FastAPI()
    web.include_router(
        create_fastapi_router(
            coord,
            user_resolver=_header_user_resolver,
            conversations=conversations,
            task_ledger=task_ledger,
            artifacts=artifacts,
            jobs=jobs,
        )
    )

    headers_alice = {"x-user-id": "u_alice"}
    headers_bob = {"x-user-id": "u_bob"}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:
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

        stream_resp = await client.get(f"/runs/{run_id}/stream", headers=headers_alice)
        assert stream_resp.status_code == 200
        assert stream_resp.headers["content-type"].startswith("text/event-stream")
        raw_sse = stream_resp.text
        assert "event: async_task_created" in raw_sse
        assert "event: done" in raw_sse

        resume_resp = await client.get(f"/runs/{run_id}/stream?afterSeq=2", headers=headers_alice)
        assert resume_resp.status_code == 200
        assert resume_resp.text.count("event:") < raw_sse.count("event:")

        tasks_list = await task_ledger.list_tasks(conversation_uid="conv_f1")
        assert len(tasks_list) == 1
        rec = await jobs.wait_for(tasks_list[0].task_uid)
        assert rec is not None and rec.status == "succeeded" and rec.artifact is not None

        tasks_http = await client.get("/tasks?conversationUid=conv_f1", headers=headers_alice)
        assert tasks_http.status_code == 200
        assert len(tasks_http.json()) == 1

        art_uid = rec.artifact.artifact_uid
        dl_ok = await client.get(f"/artifacts/{art_uid}", headers=headers_alice)
        assert dl_ok.status_code == 200
        assert "导出成功" in dl_ok.text
        assert "filename*=UTF-8''" in dl_ok.headers["content-disposition"]
        assert dl_ok.headers["x-content-type-options"] == "nosniff"

        active_idle = await client.get("/conversations/conv_f1/active-run", headers=headers_alice)
        assert active_idle.status_code == 200
        assert active_idle.json() == {"activeRunId": None, "lastSeq": 0}

        assert (
            await client.post("/runs", headers=headers_bob, json={"message": "hi", "conversationUid": "conv_f1"})
        ).status_code == 403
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

    await coord.shutdown()
    await jobs.shutdown()
    await llm.aclose()


async def test_fastapi_busy_conflict_and_cancel_active_run_and_task() -> None:
    llm = _build_llm(delay_chat=0.2)
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="你是测试助手"))
    app.register_executor(_DemoJobExecutor(hold_seconds=0.3))
    app.register_hook(_DispatchHook())

    broker = InMemoryRunBroker()
    conversations = InMemoryConversationStore()
    task_ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    jobs = AsyncJobManager(
        task_ledger=task_ledger,
        artifacts=artifacts,
        conversations=conversations,
        broker=broker,
    )
    coord = TurnLifecycleCoordinator(app=app, broker=broker, ports=TurnPorts(history=conversations, jobs=jobs))

    web = FastAPI()
    web.include_router(
        create_fastapi_router(
            coord,
            allow_anonymous=True,
            conversations=conversations,
            task_ledger=task_ledger,
            artifacts=artifacts,
            jobs=jobs,
        )
    )

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:
        r1 = await client.post("/runs", json={"message": "普通聊天先挂起一会儿", "conversationUid": "conv_busy"})
        assert r1.status_code == 200
        run_id = r1.json()["runId"]

        r_busy = await client.post("/runs", json={"message": "插队提问", "conversationUid": "conv_busy"})
        assert r_busy.status_code == 409

        active = await client.get("/conversations/conv_busy/active-run")
        assert active.status_code == 200
        assert active.json()["activeRunId"] == run_id

        cancel_res = await client.post(f"/runs/{run_id}/cancel")
        assert cancel_res.status_code == 200
        assert cancel_res.json()["cancelled"] is True
        async for _ in coord.stream_sse(run_id):
            pass

        r2 = await client.post("/runs", json={"message": "帮我导出长报表", "conversationUid": "conv_busy"})
        assert r2.status_code == 200
        async for _ in coord.stream_sse(r2.json()["runId"]):
            pass
        tasks = await task_ledger.list_tasks(conversation_uid="conv_busy")
        assert len(tasks) == 1
        t_cancel = await client.post(f"/tasks/{tasks[0].task_uid}/cancel")
        assert t_cancel.status_code == 200
        assert t_cancel.json()["cancelled"] is True

    await coord.shutdown()
    await jobs.shutdown()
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

    conversations = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    task_ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    broker = InMemoryRunBroker()
    jobs = AsyncJobManager(
        task_ledger=task_ledger,
        artifacts=artifacts,
        conversations=conversations,
        broker=broker,
    )
    coord = TurnLifecycleCoordinator(
        app=app,
        broker=broker,
        ports=TurnPorts(history=conversations, audits=audits, jobs=jobs),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    web = FastAPI()
    web.include_router(
        create_fastapi_router(
            coord,
            user_resolver=_header_user_resolver,
            conversations=conversations,
            task_ledger=task_ledger,
            artifacts=artifacts,
            audits=audits,
            jobs=jobs,
        )
    )

    headers_alice = {"x-user-id": "u_alice"}
    headers_bob = {"x-user-id": "u_bob"}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:
        cap_resp = await client.get("/capabilities", headers=headers_alice)
        assert cap_resp.status_code == 200
        cap_body = cap_resp.json()
        assert cap_body["features"]["auditEnabled"] is True
        assert any(m["name"] == "default" for m in cap_body["modes"])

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

        ctx = app.create_context(user_id="u_alice", username="alice", conversation_uid="conv_crud_1", run_id="r_tool")
        await app.registry.dispatch("echo_tool", {"q": "hi"}, app.get_mode("default"), ctx)

        turns_alice = (await client.get("/audits/turns", headers=headers_alice)).json()
        tools_alice = (await client.get("/audits/tools", headers=headers_alice)).json()
        assert len(turns_alice) == 1
        assert len(tools_alice) == 1 and tools_alice[0]["toolName"] == "echo_tool"
        assert (await client.get("/audits/turns", headers=headers_bob)).json() == []
        assert (await client.get("/audits/tools?conversationUid=conv_crud_1", headers=headers_bob)).status_code == 403

        del_resp = await client.delete("/conversations/conv_crud_1", headers=headers_alice)
        assert del_resp.status_code == 200 and del_resp.json()["deleted"] is True

    await coord.shutdown()
    await jobs.shutdown()
    await llm.aclose()


async def test_fastapi_multitenant_security_and_modular_port_mounting(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证默认 allow_anonymous=False 安全拒绝、按端口动态挂载、OpenAPI response_model 与 HITL 透传。"""
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    fs_artifacts = LocalFsArtifactStore(tmp_path / "art_root")
    ledger = InMemoryTaskLedgerStore()
    conversations = InMemoryConversationStore()
    broker = InMemoryRunBroker()
    jobs = AsyncJobManager(
        task_ledger=ledger,
        artifacts=fs_artifacts,
        conversations=conversations,
        broker=broker,
    )
    coord = TurnLifecycleCoordinator(app=app, broker=broker, ports=TurnPorts(history=conversations, jobs=jobs))

    # 默认 allow_anonymous=False 时未传 user_resolver 必抛 ValueError
    with pytest.raises(ValueError, match="user_resolver"):
        create_fastapi_router(coord)

    with caplog.at_level(logging.WARNING, logger="tidaltolabs.agent_runtime_fastapi.router"):
        _ = create_fastapi_router(coord, allow_anonymous=True)
    assert any("user_resolver" in rec.message for rec in caplog.records)

    # 测试最小 TurnLifecycleCoordinator 动态挂载（无 audits/ledger/artifacts）
    minimal_api = FastAPI()
    minimal_api.include_router(
        create_fastapi_router(
            coord,
            user_resolver=lambda _req: RequestUser(user_id="u1", username="u1"),
        )
    )
    openapi = minimal_api.openapi()
    assert "/runs" in openapi["paths"]
    assert "/capabilities" in openapi["paths"]
    assert "/audits/turns" not in openapi["paths"]
    assert "/tasks" not in openapi["paths"]
    assert "StartTurnResponse" in openapi["components"]["schemas"]

    # 完整路由校验结构化 404/403 与 HitlResolutionBody 解析
    full_api = FastAPI()
    full_api.include_router(
        create_fastapi_router(
            coord,
            user_resolver=lambda req: RequestUser(user_id=req.headers.get("X-User", "u1"), username="u1"),
            conversations=conversations,
            task_ledger=ledger,
            artifacts=fs_artifacts,
            jobs=jobs,
        )
    )
    tc = TestClient(full_api)
    r404 = tc.get("/conversations/nonexistent_conv")
    assert r404.status_code == 404
    assert r404.headers.get("X-Error-Code") == "CONVERSATION_NOT_FOUND"
    assert r404.json()["detail"]["code"] == "CONVERSATION_NOT_FOUND"

    parsed_body = HitlResolutionBody.model_validate(
        {"requestId": "req1", "selectedOptionIds": ["a", "b"], "approved": False}
    )
    assert parsed_body.selected_option_ids == ["a", "b"] and parsed_body.action is None
    body_null = HitlResolutionBody.model_validate(
        {"requestId": "req_null", "selectedOptionId": None, "action": "cancel"}
    )
    assert body_null.selected_option_id is None

    # 无会话任务取消权限校验
    await ledger.create_task(AsyncTaskRecord(task_uid="t_orphan", task_type="job", title="无主", status="running"))
    assert tc.post("/tasks/t_orphan/cancel", headers={"X-User": "bob"}).status_code == 403

    owned_art = await fs_artifacts.save(
        "art_stream_ok", "big.bin", "application/octet-stream", b"A" * 1024, owner_id="u1"
    )
    assert tc.get(f"/artifacts/{owned_art.artifact_uid}", headers={"X-User": "bob"}).status_code == 403
    with pytest.raises(ArtifactSecurityError):
        await fs_artifacts.read_bytes(owned_art.storage_key, expected_owner_id="bob")

    # 404 模式错误透传
    r_mode = tc.post("/runs", json={"message": "hi", "mode": "no_such_mode"})
    assert r_mode.status_code == 404
    assert r_mode.headers.get("X-Error-Code") == "MODE_NOT_FOUND"

    await coord.shutdown()
    await jobs.shutdown()
    await llm.aclose()


async def test_fastapi_hitl_resolution_passthrough_and_dispatch_summary_isolation() -> None:
    """验证 FastAPI HitlResolutionBody 透传 action/customInput，且异步派发敏感字段绝不外泄。"""
    seen_resolutions: list[dict[str, Any]] = []
    seen_exec_payloads: list[dict[str, Any]] = []
    exec_done = asyncio.Event()

    class _CaptureRouterHook:
        order = 5
        failure_policy: FailurePolicy = "fail_closed"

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

    router = _build_llm()
    app = AgentRuntimeApp(llm=router)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    app.register_hook(_CaptureRouterHook())
    app.register_executor(_SecretExecutor())

    ledger = InMemoryTaskLedgerStore()
    conversations = InMemoryConversationStore()
    artifacts = InMemoryArtifactStore()
    audits = InMemoryAuditStore()
    broker = InMemoryRunBroker()
    jobs = AsyncJobManager(
        task_ledger=ledger,
        artifacts=artifacts,
        conversations=conversations,
        broker=broker,
    )
    coord = TurnLifecycleCoordinator(
        app=app, broker=broker, ports=TurnPorts(history=conversations, audits=audits, jobs=jobs)
    )

    api = FastAPI()
    api.include_router(
        create_fastapi_router(
            coord,
            allow_anonymous=True,
            conversations=conversations,
            task_ledger=ledger,
            artifacts=artifacts,
            audits=audits,
            jobs=jobs,
        )
    )

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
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
        assert "SELECT secret_col" not in body_text
        assert "tk_secret_99" not in body_text
        assert "已安全派发导出任务" in body_text

    await asyncio.wait_for(exec_done.wait(), timeout=2.0)
    assert seen_resolutions == [
        {
            "request_id": "hitl_req_1",
            "selected_option_id": "",
            "approved": False,
            "action": "revise",
            "custom_input": "仅导出近7天",
        }
    ]
    assert seen_exec_payloads[0]["sql"] == "SELECT secret_col FROM private_tbl"
    task_rec = await ledger.get_task("tsk_iso_01")
    assert task_rec is not None and "sql" not in task_rec.summary_payload
    await coord.shutdown()
    await jobs.shutdown()
    await router.aclose()
