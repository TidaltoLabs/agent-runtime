"""M36a FastAPI 专项回归测试：P0-A 拒绝保留键、P0-F 产物路由/404/断连取消、P0-G 分页与无表 capabilities。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any, cast

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from tidaltolabs.agent_core import AgentRuntimeApp, ModeSpec
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    CanonicalMessage,
    ContentDeltaPayload,
    DonePayload,
    SseEventFrame,
    TextBlock,
)
from tidaltolabs.agent_runtime import (
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryTaskLedgerStore,
    RunAccessError,
    RunStreamGapError,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunnerConfig,
)

from tidaltolabs.agent_runtime_fastapi import RequestUser, create_fastapi_router
from tidaltolabs.agent_runtime_fastapi._helpers import open_sse_response, stream_sse_response


async def _build_app(
    *,
    with_conversations: bool = True,
    user_id: str = "u1",
) -> tuple[FastAPI, InMemoryConversationStore, InMemoryTaskLedgerStore, InMemoryArtifactStore, InMemoryRunBroker]:
    app_core = AgentRuntimeApp(llm=None)
    app_core.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _fake_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="ok"))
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

    def _resolver(req: Request) -> RequestUser:
        return RequestUser(user_id=req.headers.get("X-User-Id", user_id))

    api = FastAPI()
    api.include_router(
        create_fastapi_router(
            coord,
            user_resolver=_resolver,
            conversations=convs if with_conversations else None,
            task_ledger=ledger,
            artifacts=artifacts,
            audits=audits,
        )
    )
    return api, convs, ledger, artifacts, broker


@pytest.mark.asyncio
async def test_p0a_rejects_reserved_metadata_keys() -> None:
    """P0-A：HTTP 入口拒绝大小写变体的 system_prefix_override / guard_system_prefix_append。"""
    api, _convs, _ledger, _arts, broker = await _build_app()
    with TestClient(api) as client:
        for bad_key in ("system_prefix_override", "SYSTEM_PREFIX_OVERRIDE", "Guard_System_Prefix_Append"):
            res = client.post("/runs", json={"message": "hi", "metadata": {bad_key: "injected"}})
            assert res.status_code == 422
    await broker.shutdown()


@pytest.mark.asyncio
async def test_p0f_task_artifact_download_and_owner_check() -> None:
    """P0-F：GET /tasks/{task_uid}/artifact/download 严格校验属主并返回产物。"""
    api, _convs, ledger, artifacts, broker = await _build_app()
    ref = await artifacts.save("art_dl", "out.txt", "text/plain", b"DATA-123", owner_id="u1")
    await ledger.create_task(
        AsyncTaskRecord(
            task_uid="tsk_dl",
            task_type="export",
            title="导出",
            status="succeeded",
            owner_id="u1",
            artifact=ref,
        )
    )
    with TestClient(api) as client:
        r_ok = client.get("/tasks/tsk_dl/artifact/download", headers={"X-User-Id": "u1"})
        assert r_ok.status_code == 200 and r_ok.content == b"DATA-123"
        assert r_ok.headers["x-content-type-options"] == "nosniff"
        assert client.get("/tasks/tsk_dl/artifact/download", headers={"X-User-Id": "u2"}).status_code == 403
        assert client.get("/tasks/missing/artifact/download", headers={"X-User-Id": "u1"}).status_code == 404
    await broker.shutdown()


@pytest.mark.asyncio
async def test_p0f_open_sse_response_404_410_and_disconnect_cancel() -> None:
    """P0-F：open_sse_response 对 RunNotFoundError 返 404、对 RunStreamGapError 返 410，断连取消后台任务。"""

    class _MissingCoord:
        async def get_run_meta(self, _run_id: str) -> Any:
            return None

    with pytest.raises(HTTPException) as exc404:
        await open_sse_response(cast(TurnLifecycleCoordinator, _MissingCoord()), "r_no")
    assert exc404.value.status_code == 404

    class _GapCoord:
        async def get_run_meta(self, _run_id: str) -> Any:
            return object()

        async def stream_sse(self, _run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = after_seq
            raise RunStreamGapError("r_gap", requested_after_seq=1, earliest_seq=10)
            yield ""  # pragma: no cover

    with pytest.raises(HTTPException) as exc410:
        await open_sse_response(cast(TurnLifecycleCoordinator, _GapCoord()), "r_gap", after_seq=1)
    assert exc410.value.status_code == 410

    cancelled_flag = False

    class _SlowCoord:
        async def stream_sse(self, _run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = after_seq
            yield 'id: 1\nevent: content_delta\ndata: {"seq": 1, "delta": "a"}\n\n'
            await asyncio.sleep(5.0)

    async def _on_disc() -> None:
        nonlocal cancelled_flag
        cancelled_flag = True

    resp = stream_sse_response(
        cast(TurnLifecycleCoordinator, _SlowCoord()),
        "r_disc",
        on_disconnect=_on_disc,
    )
    gen = cast(AsyncIterator[str], resp.body_iterator)
    assert "a" in await gen.__anext__()

    async def _next_chunk() -> str:
        return await gen.__anext__()

    next_fut: asyncio.Task[str] = asyncio.create_task(_next_chunk())
    await asyncio.sleep(0.05)
    next_fut.cancel()
    with pytest.raises(asyncio.CancelledError):
        await next_fut
    assert cancelled_flag is True


@pytest.mark.asyncio
async def test_p1_5_open_sse_response_timeout_does_not_block_or_drop_frame() -> None:
    """P1-5：首帧延迟超过短超时时立即返回 HTTP 200 SSE，且不丢首帧；头前取消确保关闭流。"""

    class _DelayedCoord:
        def __init__(self) -> None:
            self.closed = False

        async def get_run_meta(self, _run_id: str) -> Any:
            return object()

        async def stream_sse(self, _run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = after_seq
            try:
                await asyncio.sleep(0.2)
                yield 'id: 1\nevent: content_delta\ndata: {"seq": 1, "delta": "late"}\n\n'
            finally:
                self.closed = True

    coord = _DelayedCoord()
    resp = await asyncio.wait_for(
        open_sse_response(
            cast(TurnLifecycleCoordinator, coord),
            "r_slow",
            first_chunk_timeout_seconds=0.05,
        ),
        timeout=0.5,
    )
    assert resp.status_code == 200
    chunks = [c async for c in cast(AsyncIterator[str], resp.body_iterator)]
    assert len(chunks) == 1 and "late" in chunks[0]
    assert coord.closed is True

    # 头前取消：立即关闭底层 raw_stream
    started = asyncio.Event()
    coord2 = _DelayedCoord()

    async def _blocking_stream(_run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
        _ = after_seq
        started.set()
        try:
            await asyncio.sleep(5.0)
            yield ""  # pragma: no cover
        finally:
            coord2.closed = True

    coord2.stream_sse = _blocking_stream  # type: ignore[method-assign]
    probe_task = asyncio.create_task(
        open_sse_response(
            cast(TurnLifecycleCoordinator, coord2),
            "r_cancel",
            first_chunk_timeout_seconds=5.0,
        )
    )
    await asyncio.wait_for(started.wait(), timeout=1.0)
    probe_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe_task
    assert coord2.closed is True


@pytest.mark.asyncio
async def test_p0g_conversation_cursor_pagination_and_capabilities() -> None:
    """P0-G：GET /conversations/{uid} 支持游标分页；capabilities 反映 conversations 能力。"""
    api, convs, _ledger, _arts, broker = await _build_app(with_conversations=True)
    await convs.create_conversation("c_pg", user_id="u1", mode="default", title="长会话")
    await convs.append_messages(
        "c_pg",
        [CanonicalMessage(id=f"m_{i}", role="user", blocks=[TextBlock(text=f"msg-{i}")]) for i in range(1, 11)],
        user_id="u1",
    )
    with TestClient(api) as client:
        caps = client.get("/capabilities").json()
        assert caps["features"]["conversations"] is True

        d_latest = client.get("/conversations/c_pg?limit=3").json()
        assert [m["id"] for m in d_latest["messages"]] == ["m_8", "m_9", "m_10"]

        d_before = client.get("/conversations/c_pg?beforeSeq=8&limit=2").json()
        assert [m["id"] for m in d_before["messages"]] == ["m_6", "m_7"]

        d_after = client.get("/conversations/c_pg?afterSeq=8&limit=2").json()
        assert [m["id"] for m in d_after["messages"]] == ["m_9", "m_10"]
    await broker.shutdown()

    # 无表模式：conversations 未独立挂载且 history 实现 ConversationAdminPort 时仍自动复用；
    # 使用纯 TurnHistoryPort 时 capabilities.features.conversations 应为 False
    app_core = AgentRuntimeApp(llm=None)
    app_core.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    class _PureHistory:
        async def get_recent_messages(
            self,
            _cid: str,
            *,
            limit: int = 40,
            before_seq: int | None = None,
            user_id: str | int | None = None,
        ) -> list[CanonicalMessage]:
            _ = (limit, before_seq, user_id)
            return []

        async def append_messages(
            self,
            _cid: str,
            _msgs: list[CanonicalMessage],
            *,
            user_id: str | int | None = None,
        ) -> int:
            _ = user_id
            return 0

    broker2 = InMemoryRunBroker()
    coord2 = TurnLifecycleCoordinator(
        broker=broker2,
        app=app_core,
        ports=TurnPorts(history=_PureHistory()),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    api_stateless = FastAPI()
    api_stateless.include_router(create_fastapi_router(coord2, allow_anonymous=True))
    with TestClient(api_stateless) as client2:
        assert client2.get("/capabilities").json()["features"]["conversations"] is False
    await broker2.shutdown()


@pytest.mark.asyncio
async def test_m37_open_sse_response_preheader_cancel_and_error_mapping() -> None:
    """M37-Fix：open_sse_response 头前取消/异常均触发 on_disconnect，且非 404/410 领域异常转为脱敏 HTTP 错误。"""
    started = asyncio.Event()
    disc_calls = 0
    closed = False

    class _CancelCoord:
        async def get_run_meta(self, _run_id: str) -> Any:
            return object()

        async def stream_sse(self, _run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            nonlocal closed
            _ = after_seq
            started.set()
            try:
                await asyncio.sleep(5.0)
                yield ""  # pragma: no cover
            finally:
                closed = True

    async def _on_disc() -> None:
        nonlocal disc_calls
        disc_calls += 1

    task = asyncio.create_task(
        open_sse_response(
            cast(TurnLifecycleCoordinator, _CancelCoord()),
            "r_pre_cancel",
            on_disconnect=_on_disc,
            first_chunk_timeout_seconds=5.0,
        )
    )
    await asyncio.wait_for(started.wait(), timeout=1.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert closed is True
    assert disc_calls == 1

    # 非 404/410 领域异常（RunAccessError）转为 HTTP 403 且触发 on_disconnect
    disc_access = 0

    class _AccessErrorCoord:
        async def get_run_meta(self, _run_id: str) -> Any:
            return object()

        async def stream_sse(self, _run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = after_seq
            raise RunAccessError("无权访问该运行流")
            yield ""  # pragma: no cover

    async def _on_disc_access() -> None:
        nonlocal disc_access
        disc_access += 1

    with pytest.raises(HTTPException) as exc_info:
        await open_sse_response(
            cast(TurnLifecycleCoordinator, _AccessErrorCoord()),
            "r_forbid",
            on_disconnect=_on_disc_access,
            first_chunk_timeout_seconds=1.0,
        )
    assert exc_info.value.status_code == 403
    assert exc_info.value.headers is not None and exc_info.value.headers["X-Error-Code"] == "RUN_FORBIDDEN"
    assert disc_access == 1

    # 未知内部异常转为脱敏 HTTP 500 且不泄露内部细节
    disc_internal = 0

    class _InternalErrorCoord:
        async def get_run_meta(self, _run_id: str) -> Any:
            return object()

        async def stream_sse(self, _run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = after_seq
            raise RuntimeError("secret-db-password-leak")
            yield ""  # pragma: no cover

    async def _on_disc_internal() -> None:
        nonlocal disc_internal
        disc_internal += 1

    with pytest.raises(HTTPException) as exc_500:
        await open_sse_response(
            cast(TurnLifecycleCoordinator, _InternalErrorCoord()),
            "r_err",
            on_disconnect=_on_disc_internal,
            first_chunk_timeout_seconds=1.0,
        )
    assert exc_500.value.status_code == 500
    assert "secret-db-password-leak" not in str(exc_500.value.detail)
    assert disc_internal == 1


@pytest.mark.asyncio
async def test_m37_conversation_bodies_reject_reserved_metadata_keys() -> None:
    """M37-Fix：POST/PATCH 会话接口与 StartTurnBody 一致拒绝保留系统提示词覆盖键。"""
    api, convs, _ledger, _arts, broker = await _build_app(with_conversations=True)
    await convs.create_conversation("c_meta", user_id="u1", mode="default", title="t")
    with TestClient(api) as client:
        r_create = client.post(
            "/conversations",
            json={"title": "bad", "metadata": {"System_Prefix_Override": "evil"}},
        )
        assert r_create.status_code == 422

        r_patch = client.patch(
            "/conversations/c_meta",
            json={"metadata": {"guard_system_prefix_append": "evil"}},
        )
        assert r_patch.status_code == 422

        r_patch_ok = client.patch("/conversations/c_meta", json={"title": "ok", "metadata": {"tag": "v1"}})
        assert r_patch_ok.status_code == 200
    await broker.shutdown()
