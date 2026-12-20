"""M40a / v1.2.0-rc.1 FastAPI 专项测试：Handlers 解耦、Depends 互斥、信封包装、路由开关与 P2-3/P2-4。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Any

import pytest
from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
from tidaltolabs.agent_core import AgentRuntimeApp, ModeSpec
from tidaltolabs.agent_protocol import (
    ArtifactRef,
    ContentDeltaPayload,
    DonePayload,
    SseEventFrame,
)
from tidaltolabs.agent_runtime import (
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryTaskLedgerStore,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunnerConfig,
)

from tidaltolabs.agent_runtime_fastapi import (
    AgentRuntimeHandlers,
    RequestUser,
    create_fastapi_router,
)


async def _make_coord() -> tuple[
    TurnLifecycleCoordinator,
    InMemoryConversationStore,
    InMemoryAuditStore,
    InMemoryTaskLedgerStore,
    InMemoryArtifactStore,
    InMemoryRunBroker,
]:
    app_core = AgentRuntimeApp(llm=None)
    app_core.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _fake_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="hi"))
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    app_core.run_turn = _fake_stream  # type: ignore[method-assign]
    convs = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    broker = InMemoryRunBroker()
    coord = TurnLifecycleCoordinator(
        broker=broker,
        app=app_core,
        ports=TurnPorts(history=convs, audits=audits),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    return coord, convs, audits, ledger, artifacts, broker


@pytest.mark.asyncio
async def test_auth_dependency_mutex_response_wrapper_and_route_switches() -> None:
    """验证 auth_dependency 与 user_resolver 互斥、异步信封包装、跳过 SSE 流及 7 子路由开关。"""
    coord, convs, audits, ledger, artifacts, broker = await _make_coord()

    async def _dep(request: Request) -> RequestUser:
        return RequestUser(user_id=request.headers.get("X-Uid", "u_dep"))

    with pytest.raises(ValueError, match="互斥"):
        create_fastapi_router(
            coord,
            user_resolver=lambda _r: RequestUser(user_id="u1"),
            auth_dependency=_dep,
        )

    async def _wrap(data: Any) -> dict[str, Any]:
        payload = data.model_dump(by_alias=True, mode="json") if hasattr(data, "model_dump") else data
        return {"code": 0, "data": payload}

    api = FastAPI()
    api.include_router(
        create_fastapi_router(
            coord,
            auth_dependency=Depends(_dep),
            response_wrapper=_wrap,
            conversations=convs,
            audits=audits,
            task_ledger=ledger,
            artifacts=artifacts,
            include_hitl=False,
            include_audits=False,
            include_tasks=False,
            include_artifacts=False,
        )
    )
    with TestClient(api) as client:
        caps = client.get("/capabilities").json()
        assert caps["code"] == 0
        assert caps["data"]["features"]["hitl"] is False
        assert caps["data"]["features"]["auditEnabled"] is False
        assert caps["data"]["features"]["asyncJobs"] is False
        assert caps["data"]["features"]["conversations"] is True

        # 已禁用路由应返回 404
        assert client.get("/audits/turns").status_code == 404
        assert client.get("/tasks").status_code == 404
        assert client.get("/artifacts/any").status_code == 404

        # include_hitl=False 时带 hitl_resolution 的 start_turn 应返回 400
        bad_hitl = client.post(
            "/runs",
            json={"message": "ok", "hitlResolution": {"requestId": "req1", "action": "confirm"}},
        )
        assert bad_hitl.status_code == 400

        # response_wrapper 必须跳过 StreamingResponse
        sse = client.post("/runs/stream", json={"message": "hello"})
        assert sse.status_code == 200
        assert "event: done" in sse.text

    # 验证独立 AgentRuntimeHandlers 可直接传回 router 且未传 response_wrapper 保留 OpenAPI response_model
    handlers = AgentRuntimeHandlers(coord, conversations=convs, audits=audits, include_audits=False)
    # P1-8：预构建 handlers 与 router include_* 不一致必须 Fail-Fast 抛 ValueError
    with pytest.raises(ValueError, match="不一致"):
        create_fastapi_router(coord, allow_anonymous=True, handlers=handlers, include_audits=True)

    api2 = FastAPI()
    api2.include_router(
        create_fastapi_router(
            coord,
            allow_anonymous=True,
            handlers=handlers,
        )
    )
    openapi = api2.openapi()
    schema_ref = openapi["paths"]["/capabilities"]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
    assert "$ref" in schema_ref
    # 以 handlers.include_audits=False 为唯一事实源：/audits/turns 未挂载且 features.auditEnabled=False
    assert "/audits/turns" not in openapi["paths"]
    with TestClient(api2) as c2:
        assert c2.get("/capabilities").json()["features"]["auditEnabled"] is False
    await broker.shutdown()


@pytest.mark.asyncio
async def test_p2_3_user_resolver_error_boundary_and_p2_4_unknown_artifact_size() -> None:
    """P2-3：user_resolver 异常走领域错误边界；P2-4：size_bytes <= 0 省略 Content-Length 防截断。"""
    coord, convs, audits, _ledger, artifacts, broker = await _make_coord()

    def _bad_resolver(req: Request) -> RequestUser:
        kind = req.headers.get("X-Fail")
        if kind == "perm":
            raise PermissionError("无权限")
        if kind == "val":
            raise ValueError("参数错误")
        return RequestUser(user_id="u1")

    # 模拟存量未知大小（size_bytes=0 但流返回非空字节）产物存储
    class _UnknownSizeArtifacts:
        async def get_ref(self, artifact_uid: str) -> ArtifactRef | None:
            if artifact_uid != "art_zero":
                return None
            return ArtifactRef(
                artifact_uid="art_zero",
                filename="legacy.txt",
                mime_type="text/plain",
                size_bytes=0,
                storage_key="legacy/art_zero/legacy.txt",
                created_at=datetime.now(timezone.utc),
            )

        async def open_stream(
            self,
            storage_key: str,
            *,
            expected_owner_id: str | None = None,
            chunk_size: int = 65536,
        ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
            _ = (storage_key, expected_owner_id, chunk_size)
            ref = await self.get_ref("art_zero")
            assert ref is not None

            async def _gen() -> AsyncIterator[bytes]:
                yield b"actual-non-empty-bytes"

            return ref, _gen()

    api = FastAPI()
    api.include_router(
        create_fastapi_router(
            coord,
            user_resolver=_bad_resolver,
            conversations=convs,
            audits=audits,
            artifacts=_UnknownSizeArtifacts(),  # type: ignore[arg-type]
        )
    )
    with TestClient(api) as client:
        assert client.get("/capabilities", headers={"X-Fail": "perm"}).status_code == 403
        assert client.get("/capabilities", headers={"X-Fail": "val"}).status_code == 400

        resp = client.get("/artifacts/art_zero")
        assert resp.status_code == 200
        assert "content-length" not in {k.lower() for k in resp.headers}
        assert resp.content == b"actual-non-empty-bytes"

    _ = artifacts
    await broker.shutdown()


@pytest.mark.asyncio
async def test_r06_p2_6_prebuilt_handlers_rejects_port_kwargs() -> None:
    """R06 P2-6：传入预构建 handlers 时同时传入任何端口入参必须 Fail-Fast 抛 ValueError。"""
    coord, convs, audits, ledger, artifacts, broker = await _make_coord()
    try:
        prebuilt = AgentRuntimeHandlers(
            coord,
            conversations=convs,
            audits=audits,
            task_ledger=ledger,
            artifacts=artifacts,
        )
        for bad_kw in (
            {"conversations": convs},
            {"task_ledger": ledger},
            {"artifacts": artifacts},
            {"audits": audits},
            {"jobs": object()},
        ):
            with pytest.raises(ValueError, match="handlers"):
                create_fastapi_router(coord, allow_anonymous=True, handlers=prebuilt, **bad_kw)  # type: ignore[arg-type]
    finally:
        await broker.shutdown()
