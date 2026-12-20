"""M31a FastAPI 路由适配器权限过滤、无表门禁、错误边界矩阵、流防泄漏与 E2E 测试。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from fastapi import FastAPI, HTTPException, Request
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    ArtifactResult,
    CoreError,
    FailurePolicy,
    ModeAccessError,
    ModeSpec,
    RoleBasedAccessPolicy,
    RouteContinue,
    RouteDispatchAsync,
    ToolPolicyError,
    TurnInput,
)
from tidaltolabs.agent_core.hooks import RouteVerdict
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, RouterOptions, SlotBinding
from tidaltolabs.agent_protocol import (
    ArtifactRef,
    AsyncTaskRecord,
    CanonicalMessage,
    ErrorPayload,
    ProtocolValidationError,
    parse_sse_frame,
)
from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    ArtifactTooLargeError,
    AsyncJobManager,
    ConversationAccessError,
    ConversationRecord,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryTaskLedgerStore,
    LocalFsArtifactStore,
    RunAccessError,
    RunBusyError,
    RunConflictError,
    RunMeta,
    RunNotFoundError,
    TaskConflictError,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnTimeoutError,
)

from tidaltolabs.agent_runtime_fastapi import RequestUser, create_fastapi_router
from tidaltolabs.agent_runtime_fastapi._helpers import (
    build_sanitized_sse_error_frame,
    extract_sse_seq,
    raise_http_for_domain_error,
    stream_sse_response,
    to_hitl_resolution,
    validate_stateless_history_port,
)
from tidaltolabs.agent_runtime_fastapi.schemas import HitlResolutionBody


def _build_llm() -> LlmRouter:
    async def handler(request: httpx.Request) -> httpx.Response:
        _ = request
        lines = [
            f"data: {json.dumps({'choices': [{'delta': {'content': 'OK'}, 'finish_reason': 'stop'}]})}\n\n",
            "data: [DONE]\n\n",
        ]
        return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})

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
    return LlmRouter(cfg, options=RouterOptions(http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))))


class _RolePrincipal:
    def __init__(self, roles: tuple[str, ...]) -> None:
        self.roles = roles


def _role_user_resolver(request: Request) -> RequestUser:
    uid = request.headers.get("x-user-id", "u_guest")
    raw_roles = request.headers.get("x-roles", "")
    roles = tuple(r.strip() for r in raw_roles.split(",") if r.strip())
    return RequestUser(user_id=uid, username=f"name_{uid}", principal=_RolePrincipal(roles))


async def test_capabilities_role_filtering_and_zero_dirty_conversations() -> None:
    """验证 /capabilities 按 RoleBasedAccessPolicy 过滤模式，且鉴权/属主失败绝不产生脏会话。"""
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="public", system_prompt="pub"))
    app.register_mode(
        ModeSpec(
            name="analyst",
            system_prompt="analyst",
            access_policy=RoleBasedAccessPolicy(allowed_roles=frozenset({"ANALYST"})),
        )
    )
    app.register_mode(
        ModeSpec(
            name="owner_only",
            system_prompt="owner",
            access_policy=RoleBasedAccessPolicy(allowed_roles=frozenset({"OWNER"})),
        )
    )

    conversations = InMemoryConversationStore()
    coord = TurnLifecycleCoordinator(app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=conversations))
    api = FastAPI()
    api.include_router(
        create_fastapi_router(
            coord,
            user_resolver=_role_user_resolver,
            conversations=conversations,
        )
    )

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
        # 1. /capabilities 按角色严格过滤
        guest_caps = (await client.get("/capabilities", headers={"x-user-id": "g1"})).json()
        assert [m["name"] for m in guest_caps["modes"]] == ["public"]

        analyst_caps = (await client.get("/capabilities", headers={"x-user-id": "a1", "x-roles": "ANALYST"})).json()
        assert {m["name"] for m in analyst_caps["modes"]} == {"public", "analyst"}

        admin_caps = (await client.get("/capabilities", headers={"x-user-id": "adm", "x-roles": "ADMIN"})).json()
        assert {m["name"] for m in admin_caps["modes"]} == {"public", "analyst", "owner_only"}

        # 2. POST /conversations：无权 403、未知模式 404，均零脏会话
        r_forbid = await client.post(
            "/conversations",
            headers={"x-user-id": "g1"},
            json={"conversationUid": "dirty_c1", "mode": "analyst"},
        )
        assert r_forbid.status_code == 403
        assert await conversations.get_conversation("dirty_c1") is None

        r_not_found = await client.post(
            "/conversations",
            headers={"x-user-id": "g1"},
            json={"conversationUid": "dirty_c2", "mode": "no_mode"},
        )
        assert r_not_found.status_code == 404
        assert await conversations.get_conversation("dirty_c2") is None

        # 3. POST /runs 与 POST /runs/stream：先鉴权后建会话（零脏会话）
        for path in ("/runs", "/runs/stream"):
            cid_slug = path.strip("/").replace("/", "_")
            r1 = await client.post(
                path,
                headers={"x-user-id": "g1"},
                json={"conversationUid": f"dirty_{cid_slug}_1", "mode": "owner_only", "message": "x"},
            )
            assert r1.status_code == 403
            r2 = await client.post(
                path,
                headers={"x-user-id": "g1"},
                json={"conversationUid": f"dirty_{cid_slug}_2", "mode": "missing", "message": "x"},
            )
            assert r2.status_code == 404
            r3 = await client.post(
                path,
                headers={"x-user-id": "g1"},
                json={"mode": "owner_only", "message": "auto cid"},
            )
            assert r3.status_code == 403

        assert await conversations.list_conversations("g1") == []

        # 4. 合法会话属主校验：bob 复用 alice 的会话必须 403 且不覆盖
        created = await client.post(
            "/conversations",
            headers={"x-user-id": "alice"},
            json={"conversationUid": "alice_conv", "mode": "public"},
        )
        assert created.status_code == 200
        for path in ("/runs", "/runs/stream"):
            r_cross = await client.post(
                path,
                headers={"x-user-id": "bob"},
                json={"conversationUid": "alice_conv", "mode": "public", "message": "steal"},
            )
            assert r_cross.status_code == 403
        assert await conversations.list_conversations("bob") == []

    await coord.shutdown()
    await llm.aclose()


async def test_stateless_history_port_startup_gate_and_cross_user_guard() -> None:
    """验证无表模式启动期拒绝旧 TurnHistoryPort，支持 user_id 或 **kwargs 时跨用户拦截为 403。"""
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    class _LegacyHistory:
        async def get_recent_messages(
            self,
            conversation_uid: str,
            *,
            limit: int = 40,
            before_seq: int | None = None,
        ) -> list[CanonicalMessage]:
            _ = (conversation_uid, limit, before_seq)
            return []

        async def append_messages(
            self,
            conversation_uid: str,
            messages: list[CanonicalMessage],
            *,
            user_id: str | int | None = None,
        ) -> int:
            _ = (conversation_uid, messages, user_id)
            return 0

    class _PositionalOnlyUserIdHistory:
        async def get_recent_messages(
            self,
            conversation_uid: str,
            user_id: str | int | None = None,
            /,
            *,
            limit: int = 40,
        ) -> list[CanonicalMessage]:
            _ = (conversation_uid, user_id, limit)
            return []

        async def append_messages(
            self,
            conversation_uid: str,
            messages: list[CanonicalMessage],
            *,
            user_id: str | int | None = None,
        ) -> int:
            _ = (conversation_uid, messages, user_id)
            return 0

    class _OwnedStatelessHistory:
        def __init__(self) -> None:
            self.owners: dict[str, str] = {"conv_s1": "alice"}

        async def get_recent_messages(
            self,
            conversation_uid: str,
            *,
            limit: int = 40,
            before_seq: int | None = None,
            user_id: str | int | None = None,
        ) -> list[CanonicalMessage]:
            _ = (limit, before_seq)
            owner = self.owners.get(conversation_uid)
            if owner is not None and str(owner) != str(user_id):
                raise ConversationAccessError("无权访问他人无表会话。")
            return []

        async def append_messages(
            self,
            conversation_uid: str,
            messages: list[CanonicalMessage],
            *,
            user_id: str | int | None = None,
        ) -> int:
            if user_id is not None and conversation_uid not in self.owners:
                self.owners[conversation_uid] = str(user_id)
            return len(messages)

    class _KwargsStatelessHistory:
        async def get_recent_messages(
            self,
            conversation_uid: str,
            **kwargs: Any,
        ) -> list[CanonicalMessage]:
            _ = conversation_uid
            if kwargs.get("user_id") == "bob":
                raise ConversationAccessError("kwargs 属主拒绝。")
            return []

        async def append_messages(
            self,
            conversation_uid: str,
            messages: list[CanonicalMessage],
            **kwargs: Any,
        ) -> int:
            _ = (conversation_uid, kwargs)
            return len(messages)

    # 1. 启动期门禁拒绝无 user_id 参数的旧实现与 positional-only 实现
    for bad_history in (_LegacyHistory(), _PositionalOnlyUserIdHistory()):
        bad_coord = TurnLifecycleCoordinator(
            app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=cast(Any, bad_history))
        )
        with pytest.raises(ValueError, match="user_id"):
            create_fastapi_router(bad_coord, allow_anonymous=True)
        await bad_coord.shutdown()

    # 2. 支持 user_id 的纯 TurnHistoryPort：不挂载 /conversations，跨用户返回 403
    for good_history in (_OwnedStatelessHistory(), _KwargsStatelessHistory()):
        good_coord = TurnLifecycleCoordinator(
            app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=good_history)
        )
        api = FastAPI()
        api.include_router(create_fastapi_router(good_coord, user_resolver=_role_user_resolver))
        assert "/conversations" not in api.openapi()["paths"]

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
            for path in ("/runs", "/runs/stream"):
                r_forbid = await client.post(
                    path,
                    headers={"x-user-id": "bob"},
                    json={"conversationUid": "conv_s1", "message": "hi"},
                )
                assert r_forbid.status_code == 403
                assert r_forbid.headers["x-error-code"] == "CONVERSATION_ACCESS_DENIED"
            r_ok = await client.post(
                "/runs",
                headers={"x-user-id": "alice"},
                json={"conversationUid": "conv_s1", "message": "hello"},
            )
            assert r_ok.status_code == 200
        await good_coord.shutdown()

    await llm.aclose()


def test_raise_http_for_domain_error_complete_matrix() -> None:
    """校验全部领域异常映射到准确的 HTTP 状态码与错误码，未知异常严格脱敏。"""
    passthrough = HTTPException(status_code=418, detail="teapot")
    assert raise_http_for_domain_error(passthrough) is passthrough

    cases: list[tuple[Exception, int, str]] = [
        (RunBusyError("c1", "r1"), 409, "RUN_BUSY"),
        (RunConflictError("r1"), 409, "RUN_CONFLICT"),
        (RunNotFoundError("r1"), 404, "RUN_NOT_FOUND"),
        (ArtifactSecurityError("bad path"), 403, "ARTIFACT_SECURITY_ERROR"),
        (ArtifactTooLargeError("too big", size_bytes=200, max_size_bytes=100), 413, "ARTIFACT_TOO_LARGE"),
        (TaskConflictError("conflict"), 409, "TASK_CONFLICT"),
        (ConversationAccessError("denied"), 403, "CONVERSATION_ACCESS_DENIED"),
        (RunAccessError("forbidden"), 403, "RUN_FORBIDDEN"),
        (TurnTimeoutError("timeout", run_id="r1"), 504, "TURN_TIMEOUT"),
        (ModeAccessError("no mode"), 403, "MODE_ACCESS_DENIED"),
        (ToolPolicyError("no tool"), 403, "TOOL_POLICY_VIOLATION"),
        (CoreError("MODE_NOT_FOUND", "missing", status_code=404), 404, "MODE_NOT_FOUND"),
        (ProtocolValidationError("INVALID_JSON_PAYLOAD", "bad frame"), 400, "INVALID_JSON_PAYLOAD"),
        (PermissionError("denied"), 403, "FORBIDDEN"),
        (ValueError("bad table_secret_col"), 400, "INVALID_REQUEST"),
    ]
    for exc, expected_status, expected_code in cases:
        http_exc = raise_http_for_domain_error(exc)
        assert http_exc.status_code == expected_status
        assert http_exc.headers is not None and http_exc.headers["X-Error-Code"] == expected_code
        assert isinstance(http_exc.detail, dict) and http_exc.detail["code"] == expected_code
        if type(exc) is ValueError:
            assert http_exc.detail["message"] == "请求参数无效。"
            assert "table_secret_col" not in http_exc.detail["message"]

    # validate_stateless_history_port 对缺失方法与不可调用属性统一抛 ValueError
    with pytest.raises(ValueError, match="get_recent_messages"):
        validate_stateless_history_port(object())

    class _NonCallableHistory:
        get_recent_messages = "not_callable"

    with pytest.raises(ValueError, match="可调用"):
        validate_stateless_history_port(_NonCallableHistory())

    unknown_exc = raise_http_for_domain_error(RuntimeError("secret=password123"))
    assert unknown_exc.status_code == 500
    assert unknown_exc.headers is not None and unknown_exc.headers["X-Error-Code"] == "INTERNAL_ERROR"
    assert "password123" not in str(unknown_exc.detail)


async def _build_route_boundary_env() -> tuple[
    FastAPI,
    TurnLifecycleCoordinator,
    InMemoryConversationStore,
    InMemoryAuditStore,
    InMemoryTaskLedgerStore,
    LocalFsArtifactStore,
    Any,
]:
    """构建挂载全部 16 条路由的 FastAPI 异常边界测试环境。"""
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    conversations = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    ledger = InMemoryTaskLedgerStore()
    artifacts = LocalFsArtifactStore(Path("/tmp/nonexistent_unused_m31_root"))
    coord = TurnLifecycleCoordinator(
        app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=conversations, audits=audits)
    )
    api = FastAPI()
    api.include_router(
        create_fastapi_router(
            coord,
            user_resolver=_role_user_resolver,
            conversations=conversations,
            task_ledger=ledger,
            artifacts=artifacts,
            audits=audits,
        )
    )
    await conversations.create_conversation("c_race", user_id="u1", mode="default", title="t")
    await ledger.create_task(
        AsyncTaskRecord(task_uid="t_race", task_type="job", title="竞态", status="running", owner_id="u1")
    )
    return api, coord, conversations, audits, ledger, artifacts, llm


async def test_all_16_routes_mounted_and_run_conversation_error_boundaries() -> None:
    """校验 16 条路由完整挂载及 runs / capabilities / conversations 路由域异常边界。"""
    api, coord, conversations, _audits, _ledger, _artifacts, llm = await _build_route_boundary_env()

    expected_routes = {
        ("POST", "/runs"),
        ("POST", "/runs/stream"),
        ("GET", "/runs/{run_id}/stream"),
        ("POST", "/runs/{run_id}/cancel"),
        ("GET", "/capabilities"),
        ("GET", "/conversations"),
        ("POST", "/conversations"),
        ("GET", "/conversations/{conversation_uid}"),
        ("PATCH", "/conversations/{conversation_uid}"),
        ("DELETE", "/conversations/{conversation_uid}"),
        ("GET", "/conversations/{conversation_uid}/active-run"),
        ("GET", "/audits/turns"),
        ("GET", "/audits/tools"),
        ("GET", "/tasks"),
        ("POST", "/tasks/{task_uid}/cancel"),
        ("GET", "/tasks/{task_uid}/artifact/download"),
        ("GET", "/artifacts/{artifact_uid}"),
    }
    mounted_routes = {
        (method.upper(), path)
        for path, ops in api.openapi()["paths"].items()
        for method in ops
        if method.upper() in {"GET", "POST", "PATCH", "DELETE"}
    }
    assert expected_routes == mounted_routes

    async def _raise_timeout(**_kwargs: Any) -> tuple[str, str]:
        raise TurnTimeoutError("准备超时", run_id="r_to")

    async def _raise_conflict(**_kwargs: Any) -> tuple[str, str]:
        raise RunConflictError("r_dup")

    async def _raise_run_not_found(*_args: Any, **_kwargs: Any) -> bool:
        raise RunNotFoundError("r_gone")

    async def _get_active_run(conversation_uid: str) -> str | None:
        _ = conversation_uid
        return "r_gone"

    async def _raise_perm(*_args: Any, **_kwargs: Any) -> list[Any]:
        raise PermissionError("无权列出")

    async def _raise_val(*_args: Any, **_kwargs: Any) -> list[Any]:
        raise ValueError("secret_tbl_col")

    async def _raise_val_opt(*_args: Any, **_kwargs: Any) -> ConversationRecord | None:
        raise ValueError("secret_update_col")

    async def _raise_create_denied(*_args: Any, **_kwargs: Any) -> ConversationRecord:
        raise ConversationAccessError("禁止创建")

    async def _raise_run_meta_timeout(*_args: Any, **_kwargs: Any) -> RunMeta | None:
        raise TurnTimeoutError("查询元数据超时", run_id="r_meta")

    async def _raise_run_meta_forbidden(*_args: Any, **_kwargs: Any) -> RunMeta | None:
        raise RunAccessError("无权查看运行")

    async def _get_other_user_meta(*_args: Any, **_kwargs: Any) -> RunMeta | None:
        return RunMeta(run_id="r_other", conversation_uid="c_race", user_id="other_user")

    async def _get_self_meta(*_args: Any, **_kwargs: Any) -> RunMeta | None:
        return RunMeta(run_id="r_self", conversation_uid="c_race", user_id="u1")

    async def _raise_cancel_forbidden(*_args: Any, **_kwargs: Any) -> bool:
        raise RunAccessError("无权取消")

    def _raise_list_modes_core() -> dict[str, ModeSpec]:
        raise CoreError("CAPS_UNAVAILABLE", "能力列表暂不可用", status_code=503)

    orig_start = coord.start_turn
    orig_cancel = coord.cancel_run
    orig_active = coord.get_active_run_id
    orig_get_meta = coord.get_run_meta
    orig_list_modes = coord.app.list_modes
    orig_list_conv = conversations.list_conversations
    orig_create_conv = conversations.create_conversation
    orig_get_msgs = conversations.get_messages
    orig_update_conv = conversations.update_conversation

    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
            headers = {"x-user-id": "u1"}

            # 1. POST /runs：TurnTimeoutError -> 504
            coord.start_turn = _raise_timeout  # type: ignore[method-assign]
            r_to = await client.post("/runs", headers=headers, json={"message": "hi"})
            assert r_to.status_code == 504 and r_to.headers["x-error-code"] == "TURN_TIMEOUT"

            # 2. POST /runs/stream：RunConflictError -> 409
            coord.start_turn = _raise_conflict  # type: ignore[method-assign]
            r_cf = await client.post("/runs/stream", headers=headers, json={"message": "hi"})
            assert r_cf.status_code == 409 and r_cf.headers["x-error-code"] == "RUN_CONFLICT"

            # 3. GET /runs/{run_id}/stream：TurnTimeoutError -> 504
            coord.get_run_meta = _raise_run_meta_timeout  # type: ignore[method-assign]
            r_st = await client.get("/runs/r_meta/stream", headers=headers)
            assert r_st.status_code == 504 and r_st.headers["x-error-code"] == "TURN_TIMEOUT"

            # 4. POST /runs/{run_id}/cancel：RunAccessError -> 403
            coord.get_run_meta = _get_self_meta  # type: ignore[method-assign]
            coord.cancel_run = _raise_cancel_forbidden  # type: ignore[method-assign]
            r_cr = await client.post("/runs/r_self/cancel", headers=headers)
            assert r_cr.status_code == 403 and r_cr.headers["x-error-code"] == "RUN_FORBIDDEN"

            # 5. GET /capabilities：CoreError -> 503
            coord.app.list_modes = _raise_list_modes_core  # type: ignore[method-assign]
            r_cap = await client.get("/capabilities", headers=headers)
            assert r_cap.status_code == 503 and r_cap.headers["x-error-code"] == "CAPS_UNAVAILABLE"

            # 6. GET /conversations：PermissionError -> 403
            conversations.list_conversations = _raise_perm  # type: ignore[method-assign]
            assert (await client.get("/conversations", headers=headers)).status_code == 403

            # 7. POST /conversations：ConversationAccessError -> 403
            conversations.create_conversation = _raise_create_denied  # type: ignore[method-assign]
            r_cc = await client.post("/conversations", headers=headers, json={"mode": "default"})
            assert r_cc.status_code == 403 and r_cc.headers["x-error-code"] == "CONVERSATION_ACCESS_DENIED"

            # 8. GET /conversations/{cid}：隐藏他人 activeRunId + ValueError 脱敏 400
            coord.get_active_run_id = _get_active_run  # type: ignore[method-assign]
            coord.get_run_meta = _get_other_user_meta  # type: ignore[method-assign]
            r_detail = await client.get("/conversations/c_race", headers=headers)
            assert r_detail.status_code == 200 and r_detail.json()["activeRunId"] is None

            conversations.get_messages = _raise_val  # type: ignore[method-assign]
            r_detail_err = await client.get("/conversations/c_race", headers=headers)
            assert r_detail_err.status_code == 400
            assert r_detail_err.json()["detail"]["message"] == "请求参数无效。"
            assert "secret_tbl_col" not in r_detail_err.text

            # 9. PATCH /conversations/{cid}：ValueError 脱敏 400
            conversations.update_conversation = _raise_val_opt  # type: ignore[method-assign]
            r_patch = await client.patch("/conversations/c_race", headers=headers, json={"title": "new"})
            assert r_patch.status_code == 400 and "secret_update_col" not in r_patch.text

            # 10. GET /conversations/{cid}/active-run：RunAccessError -> 403
            coord.get_run_meta = _raise_run_meta_forbidden  # type: ignore[method-assign]
            r_ar = await client.get("/conversations/c_race/active-run", headers=headers)
            assert r_ar.status_code == 403 and r_ar.headers["x-error-code"] == "RUN_FORBIDDEN"

            # 11. DELETE /conversations/{cid}：取消活跃运行遇竞态 RunNotFoundError -> 忽略并成功删除
            coord.cancel_run = _raise_run_not_found  # type: ignore[method-assign]
            r_del = await client.delete("/conversations/c_race", headers=headers)
            assert r_del.status_code == 200 and r_del.json() == {"deleted": True}
    finally:
        coord.start_turn = orig_start  # type: ignore[method-assign]
        coord.cancel_run = orig_cancel  # type: ignore[method-assign]
        coord.get_active_run_id = orig_active  # type: ignore[method-assign]
        coord.get_run_meta = orig_get_meta  # type: ignore[method-assign]
        coord.app.list_modes = orig_list_modes  # type: ignore[method-assign]
        conversations.list_conversations = orig_list_conv  # type: ignore[method-assign]
        conversations.create_conversation = orig_create_conv  # type: ignore[method-assign]
        conversations.get_messages = orig_get_msgs  # type: ignore[method-assign]
        conversations.update_conversation = orig_update_conv  # type: ignore[method-assign]
        await coord.shutdown()
        await llm.aclose()


async def test_all_16_routes_audit_task_artifact_error_boundaries() -> None:
    """校验 audits / tasks / artifacts 路由域异常边界与竞态处理。"""
    api, coord, _conversations, audits, ledger, artifacts, llm = await _build_route_boundary_env()

    async def _raise_proto(*_args: Any, **_kwargs: Any) -> list[Any]:
        raise ProtocolValidationError("INVALID_JSON_PAYLOAD", "坏数据")

    async def _raise_val(*_args: Any, **_kwargs: Any) -> list[Any]:
        raise ValueError("secret_tbl_col")

    async def _raise_task_list_conflict(*_args: Any, **_kwargs: Any) -> list[AsyncTaskRecord]:
        raise TaskConflictError("任务查询冲突")

    async def _raise_task_conflict(*_args: Any, **_kwargs: Any) -> AsyncTaskRecord:
        raise TaskConflictError("任务已终结")

    async def _raise_key_error(*_args: Any, **_kwargs: Any) -> AsyncTaskRecord:
        raise KeyError("task_missing_race")

    async def _get_ref_dummy(artifact_uid: str) -> ArtifactRef | None:
        _ = artifact_uid
        return ArtifactRef(
            artifact_uid="a_big",
            filename="big.bin",
            mime_type="application/octet-stream",
            size_bytes=99999,
            storage_key="k/big.bin",
        )

    async def _open_too_large(*_args: Any, **_kwargs: Any) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
        raise ArtifactTooLargeError("超出限制", size_bytes=99999, max_size_bytes=1024)

    async def _open_missing(*_args: Any, **_kwargs: Any) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
        raise FileNotFoundError("missing")

    orig_list_turn_audits = audits.list_turn_audits
    orig_list_tool_audits = audits.list_tool_audits
    orig_list_tasks = ledger.list_tasks
    orig_fail_task = ledger.fail_task
    orig_get_ref = artifacts.get_ref
    orig_open_stream = artifacts.open_stream

    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
            headers = {"x-user-id": "u1"}

            # 12. GET /audits/turns：ProtocolValidationError -> 400
            audits.list_turn_audits = _raise_proto  # type: ignore[method-assign]
            r_proto = await client.get("/audits/turns", headers=headers)
            assert r_proto.status_code == 400 and r_proto.headers["x-error-code"] == "INVALID_JSON_PAYLOAD"

            # 13. GET /audits/tools：ValueError 脱敏 400
            audits.list_tool_audits = _raise_val  # type: ignore[method-assign]
            r_tool_err = await client.get("/audits/tools", headers=headers)
            assert r_tool_err.status_code == 400 and "secret_tbl_col" not in r_tool_err.text

            # 14. GET /tasks：TaskConflictError -> 409
            ledger.list_tasks = _raise_task_list_conflict  # type: ignore[method-assign]
            r_tl = await client.get("/tasks", headers=headers)
            assert r_tl.status_code == 409 and r_tl.headers["x-error-code"] == "TASK_CONFLICT"

            # 15. POST /tasks/{uid}/cancel：TaskConflictError -> 409，竞态 KeyError -> cancelled=False
            ledger.fail_task = _raise_task_conflict  # type: ignore[method-assign]
            r_tc = await client.post("/tasks/t_race/cancel", headers=headers)
            assert r_tc.status_code == 409 and r_tc.headers["x-error-code"] == "TASK_CONFLICT"

            ledger.fail_task = _raise_key_error  # type: ignore[method-assign]
            r_ke = await client.post("/tasks/t_race/cancel", headers=headers)
            assert r_ke.status_code == 200 and r_ke.json() == {"cancelled": False}

            # 16. GET /artifacts/{uid}：ArtifactTooLargeError -> 413，FileNotFoundError -> 404
            artifacts.get_ref = _get_ref_dummy  # type: ignore[method-assign]
            artifacts.open_stream = _open_too_large  # type: ignore[method-assign]
            r_413 = await client.get("/artifacts/a_big", headers=headers)
            assert r_413.status_code == 413 and r_413.headers["x-error-code"] == "ARTIFACT_TOO_LARGE"

            artifacts.open_stream = _open_missing  # type: ignore[method-assign]
            r_404 = await client.get("/artifacts/a_big", headers=headers)
            assert r_404.status_code == 404 and r_404.headers["x-error-code"] == "ARTIFACT_NOT_FOUND"
    finally:
        audits.list_turn_audits = orig_list_turn_audits  # type: ignore[method-assign]
        audits.list_tool_audits = orig_list_tool_audits  # type: ignore[method-assign]
        ledger.list_tasks = orig_list_tasks  # type: ignore[method-assign]
        ledger.fail_task = orig_fail_task  # type: ignore[method-assign]
        artifacts.get_ref = orig_get_ref  # type: ignore[method-assign]
        artifacts.open_stream = orig_open_stream  # type: ignore[method-assign]
        await coord.shutdown()
        await llm.aclose()


async def test_artifact_disconnect_closes_chunk_iterator_and_sets_nosniff() -> None:
    """验证产物下载响应头包含 nosniff，且消费者提前断连会触发底层 chunk_iter.aclose()。"""
    closed = False

    class _TrackedArtifacts:
        async def get_ref(self, artifact_uid: str) -> ArtifactRef | None:
            return ArtifactRef(
                artifact_uid=artifact_uid,
                filename="demo.txt",
                mime_type="text/plain",
                size_bytes=12,
                storage_key="u1/demo.txt",
            )

        async def open_stream(
            self,
            storage_key: str,
            *,
            expected_owner_id: str | None = None,
            chunk_size: int = 65536,
        ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
            _ = (storage_key, expected_owner_id, chunk_size)

            async def _gen() -> AsyncIterator[bytes]:
                nonlocal closed
                try:
                    yield b"chunk1"
                    yield b"chunk2"
                finally:
                    closed = True

            ref = ArtifactRef(
                artifact_uid="a1",
                filename="demo.txt",
                mime_type="text/plain",
                size_bytes=12,
                storage_key="u1/demo.txt",
            )
            return ref, _gen()

    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    coord = TurnLifecycleCoordinator(
        app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=InMemoryConversationStore())
    )
    router = create_fastapi_router(
        coord,
        allow_anonymous=True,
        artifacts=cast(Any, _TrackedArtifacts()),
    )

    dl_route = next(r for r in router.routes if getattr(r, "path", "") == "/artifacts/{artifact_uid}")
    streaming_resp = await dl_route.endpoint(  # type: ignore[attr-defined]
        artifact_uid="a1",
        user=RequestUser(user_id="u1", username="u1"),
    )
    assert streaming_resp.headers["x-content-type-options"] == "nosniff"
    body_iter = cast(AsyncIterator[bytes], streaming_resp.body_iterator)
    first = await anext(body_iter)
    assert first == b"chunk1"
    await body_iter.aclose()  # type: ignore[attr-defined]
    assert closed is True

    await coord.shutdown()
    await llm.aclose()


async def test_sse_stream_disconnect_aclosing_and_sanitized_error_frames() -> None:
    """验证 SSE 断连触发 stream_sse aclose()，且流内异常产出合法脱敏 event: error 帧。"""
    # 1. 断连触发底层生成器 aclose()
    closed = False

    class _FakeCoord:
        async def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = (run_id, after_seq)
            nonlocal closed
            try:
                yield 'id: 3\nevent: token\ndata: {"seq": 3, "delta": "hi"}\n\n'
                yield 'event: token\ndata: {"seq": 4, "delta": "bye"}\n\n'
            finally:
                closed = True

    resp = stream_sse_response(cast(TurnLifecycleCoordinator, _FakeCoord()), "r1", after_seq=1)
    it = cast(AsyncIterator[str], resp.body_iterator)
    chunk = await anext(it)
    assert "id: 3" in chunk
    await it.aclose()  # type: ignore[attr-defined]
    assert closed is True

    # 2. 流内 RunNotFoundError 静默结束
    class _NotFoundCoord:
        async def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = (run_id, after_seq)
            raise RunNotFoundError("r_missing")
            yield ""  # pragma: no cover

    resp_nf = stream_sse_response(cast(TurnLifecycleCoordinator, _NotFoundCoord()), "r_missing")
    chunks_nf = [c async for c in cast(AsyncIterator[str], resp_nf.body_iterator)]
    assert len(chunks_nf) == 1
    assert "event: error" in chunks_nf[0] and "RUN_NOT_FOUND" in chunks_nf[0]

    # 3. 流内 CancelledError 必须原样抛出（严禁 yield）
    class _CancelCoord:
        async def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = (run_id, after_seq)
            raise asyncio.CancelledError
            yield ""  # pragma: no cover

    resp_cancel = stream_sse_response(cast(TurnLifecycleCoordinator, _CancelCoord()), "r_cancel")
    with pytest.raises(asyncio.CancelledError):
        _ = [c async for c in cast(AsyncIterator[str], resp_cancel.body_iterator)]

    # 4. 流内未预期异常：经 parse_sse_frame 校验为合法脱敏 event: error 且 seq = last_seq + 1
    class _BoomCoord:
        async def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = (run_id, after_seq)
            yield 'event: token\ndata: {"seq": 5, "delta": "part"}\n\n'
            raise RuntimeError("DB_PASSWORD=top_secret_xyz")

    resp_boom = stream_sse_response(cast(TurnLifecycleCoordinator, _BoomCoord()), "r_boom", after_seq=2)
    chunks_boom = [c async for c in cast(AsyncIterator[str], resp_boom.body_iterator)]
    assert len(chunks_boom) == 2
    assert "top_secret_xyz" not in chunks_boom[1]
    err_frame = parse_sse_frame(chunks_boom[1])
    assert err_frame.event == "error"
    assert err_frame.seq == 6
    assert isinstance(err_frame.payload, ErrorPayload)
    assert err_frame.payload.error_code == "STREAM_INTERNAL_ERROR"
    assert err_frame.payload.retryable is False

    # 5. 覆盖辅助函数 seq 提取与各异常类型脱敏帧
    assert extract_sse_seq(": ping\n\n") is None
    assert extract_sse_seq("data: [DONE]\n\n") is None
    assert extract_sse_seq('id: bad\ndata: {"seq": true}\n\n') is None
    assert extract_sse_seq('id: 9\ndata: {"seq": 7}\n\n') == 9
    assert extract_sse_seq('data: {"seq": 12}\n\n') == 12
    assert extract_sse_seq('event: token\ndata: {\ndata: "seq": 15,\ndata: "delta": "multi"\ndata: }\n\n') == 15

    for exc, expected_code in (
        (TurnTimeoutError("超时了"), "TURN_TIMEOUT"),
        (CoreError("POLICY_DENY", "策略拒绝"), "POLICY_DENY"),
        (ProtocolValidationError("INVALID_JSON_PAYLOAD", "坏帧"), "INVALID_JSON_PAYLOAD"),
    ):
        parsed = parse_sse_frame(build_sanitized_sse_error_frame(exc, seq=0))
        assert parsed.event == "error" and parsed.seq == 1
        assert isinstance(parsed.payload, ErrorPayload)
        assert parsed.payload.error_code == expected_code


async def test_hitl_contradictory_payloads_return_422() -> None:
    """验证 3 类矛盾 HITL 载荷与空 requestId 返回 HTTP 422，且 revise 缺省 approved=False。"""
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    coord = TurnLifecycleCoordinator(
        app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=InMemoryConversationStore())
    )
    api = FastAPI()
    api.include_router(create_fastapi_router(coord, allow_anonymous=True))

    bad_payloads = [
        {"requestId": "r1", "action": "cancel", "approved": True},
        {"requestId": "r1", "action": "revise", "approved": True},
        {"requestId": "r1", "action": "confirm", "approved": False},
        {"requestId": "", "action": "confirm"},
    ]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
        for bad in bad_payloads:
            resp = await client.post("/runs", json={"message": "hi", "hitlResolution": bad})
            assert resp.status_code == 422, f"期望 422 但得到 {resp.status_code}: {bad}"

    revise_body = HitlResolutionBody.model_validate({"requestId": "r_rev", "action": "revise"})
    res = to_hitl_resolution(revise_body)
    assert res is not None and res.action == "revise" and res.approved is False

    confirm_body = HitlResolutionBody.model_validate({"requestId": "r_ok", "action": "confirm"})
    res_ok = to_hitl_resolution(confirm_body)
    assert res_ok is not None and res_ok.action == "confirm" and res_ok.approved is True

    await coord.shutdown()
    await llm.aclose()


async def test_e2e_coordinator_with_local_fs_artifact_store(tmp_path: Path) -> None:
    """E2E 联动 TurnLifecycleCoordinator + InMemoryConversationStore + LocalFsArtifactStore。"""
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    class _ExportHook:
        order = 5
        failure_policy: FailurePolicy = "fail_closed"

        async def route(self, turn: TurnInput, mode: ModeSpec, ctx: AgentContext) -> RouteVerdict:
            _ = (mode, ctx)
            if "生成文件" in turn.message:
                return RouteDispatchAsync(
                    task_kind="fs_export",
                    payload={"size": 128},
                    immediate_reply="开始生成本地文件。",
                )
            return RouteContinue()

    class _FsExecutor:
        task_kind = "fs_export"

        async def run(
            self,
            task_uid: str,
            payload: dict[str, Any],
            ctx: AgentContext,
            progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            _ = (task_uid, payload, ctx)
            await progress("write", 50, "写入中")
            return ArtifactResult(
                filename="report.txt",
                mime_type="text/plain",
                content=b"hello-local-fs",
            )

    app.register_hook(_ExportHook())
    app.register_executor(_FsExecutor())

    broker = InMemoryRunBroker()
    conversations = InMemoryConversationStore()
    ledger = InMemoryTaskLedgerStore()
    fs_artifacts = LocalFsArtifactStore(tmp_path / "artifacts", max_size_bytes=1024)
    jobs = AsyncJobManager(
        task_ledger=ledger,
        artifacts=fs_artifacts,
        conversations=conversations,
        broker=broker,
    )
    coord = TurnLifecycleCoordinator(app=app, broker=broker, ports=TurnPorts(history=conversations, jobs=jobs))

    api = FastAPI()
    api.include_router(
        create_fastapi_router(
            coord,
            user_resolver=_role_user_resolver,
            conversations=conversations,
            task_ledger=ledger,
            artifacts=fs_artifacts,
            jobs=jobs,
        )
    )

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
        stream_resp = await client.post(
            "/runs/stream",
            headers={"x-user-id": "alice"},
            json={"conversationUid": "c_fs", "message": "请生成文件"},
        )
        assert stream_resp.status_code == 200
        assert "event: done" in stream_resp.text

        tasks = await ledger.list_tasks(conversation_uid="c_fs")
        assert len(tasks) == 1
        rec = await jobs.wait_for(tasks[0].task_uid)
        assert rec is not None and rec.status == "succeeded" and rec.artifact is not None

        dl = await client.get(f"/artifacts/{rec.artifact.artifact_uid}", headers={"x-user-id": "alice"})
        assert dl.status_code == 200
        assert dl.content == b"hello-local-fs"
        assert dl.headers["x-content-type-options"] == "nosniff"
        assert "filename*=UTF-8''report.txt" in dl.headers["content-disposition"]
        r_bob = await client.get(f"/artifacts/{rec.artifact.artifact_uid}", headers={"x-user-id": "bob"})
        assert r_bob.status_code == 403

    await coord.shutdown()
    await jobs.shutdown()
    await llm.aclose()
