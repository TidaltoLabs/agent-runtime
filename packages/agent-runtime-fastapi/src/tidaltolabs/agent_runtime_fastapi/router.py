"""可选 FastAPI 路由适配器，仅直绑 TurnLifecycleCoordinator 并按显式端口动态挂载端点。"""

from __future__ import annotations

import contextlib
import inspect
import logging
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import StreamingResponse
from tidaltolabs.agent_core import ModeAccessError
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    ToolAuditRecord,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime import (
    ArtifactStore,
    AsyncJobManager,
    AuditQueryPort,
    ConversationAdminPort,
    ConversationRecord,
    RunNotFoundError,
    TaskLedgerPort,
    TurnHistoryPort,
    TurnLifecycleCoordinator,
    stringify_principal,
)

from tidaltolabs.agent_runtime_fastapi._helpers import (
    closing_async_iter,
    domain_error_boundary,
    http_error,
    open_sse_response,
    to_hitl_resolution,
    validate_stateless_history_port,
)
from tidaltolabs.agent_runtime_fastapi.schemas import (
    RESERVED_METADATA_KEYS_FOLDED,
    ActiveRunResponse,
    CancelResponse,
    CapabilitiesResponse,
    CapabilityFeatures,
    CapabilityModeItem,
    CapabilityPluginItem,
    ConversationDetailResponse,
    CreateConversationBody,
    DeleteResponse,
    HitlResolutionBody,
    StartTurnBody,
    StartTurnResponse,
    UpdateConversationBody,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RequestUser:
    """宿主认证中间件解析出的当前请求主体信息。"""

    user_id: str | int
    username: str = "anonymous"
    principal: Any = None


UserResolver = Callable[[Request], RequestUser | Awaitable[RequestUser]]


def _default_user_resolver(_request: Request) -> RequestUser:
    return RequestUser(user_id="anonymous", username="anonymous")


def create_fastapi_router(
    coordinator: TurnLifecycleCoordinator,
    *,
    user_resolver: UserResolver | None = None,
    prefix: str = "",
    allow_anonymous: bool = False,
    conversations: ConversationAdminPort | None = None,
    task_ledger: TaskLedgerPort | None = None,
    artifacts: ArtifactStore | None = None,
    audits: AuditQueryPort | None = None,
    jobs: AsyncJobManager | None = None,
) -> APIRouter:
    """创建与 `@tidaltolabs/agent-client` 对齐的 REST / SSE FastAPI 路由器（按显式端口动态挂载）。

    Args:
        coordinator: 轮次生命周期协调器实例（唯一必需核心入口）。
        user_resolver: 请求用户解析器；未提供且 `allow_anonymous=False` 时拒绝启动。
        prefix: 路由器 URL 前缀。
        allow_anonymous: 是否允许在未配置 `user_resolver` 时回退为匿名用户。
        conversations: 可选会话管理端口；未传时仅在 `coordinator.history` 实现该协议时复用。
        task_ledger: 可选异步任务台账端口。
        artifacts: 可选产物存储端口。
        audits: 可选审计查询端口；未传时仅在 `coordinator.audits` 实现该协议时复用。
        jobs: 可选异步任务执行管理器；未传时复用 `coordinator.jobs`。

    Returns:
        已完成端口检测、门禁校验与端点挂载的 FastAPI `APIRouter`。

    Raises:
        ValueError: 缺少 `user_resolver` 且禁用匿名回退，或无表模式历史端口不支持 `user_id` 校验时抛出。
    """
    if user_resolver is None:
        if not allow_anonymous:
            raise ValueError("未配置 user_resolver 且禁用了匿名回退（allow_anonymous=False），拒绝启动不安全路由。")
        logger.warning(
            "create_fastapi_router 未配置 user_resolver，当前所有请求将回退为 anonymous 用户；"
            "生产环境务必注入认证解析器。"
        )
    resolver = user_resolver or _default_user_resolver
    router = APIRouter(prefix=prefix)

    coord = coordinator
    conv_port: ConversationAdminPort | None = conversations or (
        coordinator.history if isinstance(coordinator.history, ConversationAdminPort) else None
    )
    audit_port: AuditQueryPort | None = audits or (
        coordinator.audits if isinstance(coordinator.audits, AuditQueryPort) else None
    )
    job_mgr: AsyncJobManager | None = jobs or coordinator.jobs
    ledger_port: TaskLedgerPort | None = task_ledger
    art_port: ArtifactStore | None = artifacts

    # 无表模式启动期门禁：拒绝缺失历史端口或无法执行跨用户属主校验的旧 TurnHistoryPort 实现
    stateless_history: TurnHistoryPort | None = None
    if conv_port is None:
        if coord.history is None:
            raise ValueError("无表模式（未挂载 conversations）要求 coordinator.history 不可为空。")
        validate_stateless_history_port(coord.history)
        stateless_history = coord.history

    async def _current_user(request: Request) -> RequestUser:
        resolved = resolver(request)
        if inspect.isawaitable(resolved):
            return await resolved
        return resolved

    async def _ensure_conversation_owner(conversation_uid: str, user: RequestUser) -> None:
        if conv_port is None:
            assert stateless_history is not None
            await stateless_history.get_recent_messages(conversation_uid, limit=1, user_id=user.user_id)
            return
        conv = await conv_port.get_conversation(conversation_uid)
        if conv is not None and str(conv.user_id) != str(user.user_id):
            raise http_error(403, "CONVERSATION_FORBIDDEN", "无权访问其他用户的会话资源。")

    async def _start_turn_for_user(body: StartTurnBody, user: RequestUser) -> tuple[str, str]:
        # 1. 先校验模式存在性与访问权限，避免未授权请求污染会话表
        mode_spec = coord.app.get_mode(body.mode)
        mode_spec.access_policy.check_mode_access(mode_spec.name, user.principal)

        # 2. 再校验已有会话属主（有表查 conv_port，无表调用 history.get_recent_messages）
        cid = body.conversation_uid
        existing_conv: ConversationRecord | None = None
        if conv_port is not None:
            if cid:
                existing_conv = await conv_port.get_conversation(cid)
                if existing_conv is not None and str(existing_conv.user_id) != str(user.user_id):
                    raise http_error(403, "CONVERSATION_FORBIDDEN", "无权访问其他用户的会话资源。")
        elif cid:
            await _ensure_conversation_owner(cid, user)

        # 3. 全部校验通过后再按需创建会话（零脏会话）
        if conv_port is not None:
            if not cid:
                created = await conv_port.create_conversation(
                    f"conv_{uuid.uuid4().hex[:12]}",
                    user_id=user.user_id,
                    mode=body.mode,
                    title=body.message[:30] if body.message else "新对话",
                    principal=stringify_principal(user.principal),
                )
                cid = created.conversation_uid
            elif existing_conv is None:
                await conv_port.create_conversation(
                    cid,
                    user_id=user.user_id,
                    mode=body.mode,
                    title=body.message[:30] if body.message else "新对话",
                    principal=stringify_principal(user.principal),
                )
        else:
            cid = cid or f"conv_{uuid.uuid4().hex[:12]}"

        # 4. 剥离任何可能绕过 Pydantic 的保留系统元数据键并启动后台异步运行流
        safe_metadata = {
            k: v
            for k, v in (body.metadata or {}).items()
            if not (isinstance(k, str) and k.casefold() in RESERVED_METADATA_KEYS_FOLDED)
        }
        return await coord.start_turn(
            conversation_uid=cid,
            message=body.message,
            user_id=user.user_id,
            username=user.username,
            mode=body.mode,
            principal=user.principal,
            hitl_resolution=to_hitl_resolution(body.hitl_resolution),
            metadata=safe_metadata,
        )

    @router.post("/runs", response_model=StartTurnResponse)
    async def start_turn_endpoint(
        body: StartTurnBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StartTurnResponse:
        """先完成模式鉴权与会话属主校验，再创建会话并启动后台流式运行。"""
        async with domain_error_boundary():
            cid, rid = await _start_turn_for_user(body, user)
            return StartTurnResponse(conversation_uid=cid, run_id=rid)

    @router.post("/runs/stream")
    async def stream_turn_direct_endpoint(
        body: StartTurnBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StreamingResponse:
        """一步直连启动对话轮次并即时返回标准 SSE 事件流（客户端断连自动取消后台流）。"""
        async with domain_error_boundary():
            _, rid = await _start_turn_for_user(body, user)

            async def _cancel_on_disconnect() -> None:
                await coord.cancel_run(rid, user_id=user.user_id)

            return await open_sse_response(
                coord,
                rid,
                after_seq=0,
                on_disconnect=_cancel_on_disconnect,
            )

    @router.get("/runs/{run_id}/stream")
    async def stream_run_endpoint(
        run_id: str,
        after_seq: int = Query(default=0, ge=0, alias="afterSeq"),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StreamingResponse:
        """建立 SSE 事件流或携带 `afterSeq` / `Last-Event-ID` 执行断点回放续流。"""
        async with domain_error_boundary():
            meta = await coord.get_run_meta(run_id)
            if meta is None:
                raise http_error(404, "RUN_NOT_FOUND", f"运行 {run_id} 不存在或已过期。")
            if str(meta.user_id) != str(user.user_id):
                raise http_error(403, "RUN_FORBIDDEN", "无权订阅其他用户的运行流。")

            eff_after = after_seq
            if last_event_id is not None:
                try:
                    parsed_id = int(last_event_id.strip())
                    if parsed_id > eff_after:
                        eff_after = parsed_id
                except ValueError:
                    pass
            return await open_sse_response(coord, run_id, after_seq=eff_after)

    @router.post("/runs/{run_id}/cancel", response_model=CancelResponse)
    async def cancel_run_endpoint(
        run_id: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> CancelResponse:
        """请求中断正在运行的流式执行。"""
        async with domain_error_boundary():
            meta = await coord.get_run_meta(run_id)
            if meta is None:
                raise http_error(404, "RUN_NOT_FOUND", f"运行 {run_id} 不存在或已过期。")
            cancelled = await coord.cancel_run(run_id, user_id=user.user_id)
            return CancelResponse(cancelled=cancelled)

    @router.get("/capabilities", response_model=CapabilitiesResponse)
    async def get_capabilities_endpoint(
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> CapabilitiesResponse:
        """返回当前主体有权访问的服务端模式、能力插件与运行时特性开关清单。"""
        async with domain_error_boundary():
            raw_modes = coord.app.list_modes()
            visible_modes: list[CapabilityModeItem] = []
            for key, mode_spec in raw_modes.items():
                mode_name = mode_spec.name or key
                try:
                    mode_spec.access_policy.check_mode_access(mode_name, user.principal)
                except ModeAccessError:
                    continue
                visible_modes.append(
                    CapabilityModeItem(
                        name=mode_name,
                        description=mode_spec.description,
                        max_steps=mode_spec.default_max_steps,
                    )
                )
            raw_caps = coord.app.list_capabilities()
            return CapabilitiesResponse(
                modes=visible_modes,
                capabilities=[
                    CapabilityPluginItem(
                        name=cap.name or key,
                        version=cap.version,
                    )
                    for key, cap in raw_caps.items()
                ],
                features=CapabilityFeatures(
                    audit_enabled=audit_port is not None,
                    stream_direct=True,
                    hitl=True,
                    async_jobs=ledger_port is not None and job_mgr is not None,
                    conversations=conv_port is not None,
                ),
            )

    if conv_port is not None:
        _conv = conv_port

        @router.get("/conversations", response_model=list[ConversationRecord])
        async def list_conversations_endpoint(
            mode: str | None = Query(default=None),
            group_name: str | None = Query(default=None, alias="groupName"),
            limit: int = Query(default=50, ge=1, le=200),
            offset: int = Query(default=0, ge=0),
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> list[ConversationRecord]:
            """分页列出当前登录用户的历史会话列表。"""
            async with domain_error_boundary():
                return await _conv.list_conversations(
                    user.user_id,
                    mode=mode,
                    group_name=group_name,
                    limit=limit,
                    offset=offset,
                )

        @router.post("/conversations", response_model=ConversationRecord)
        async def create_conversation_endpoint(
            body: CreateConversationBody,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> ConversationRecord:
            """先校验模式存在性与权限及已有会话属主，再显式创建会话记录。"""
            async with domain_error_boundary():
                mode_spec = coord.app.get_mode(body.mode)
                mode_spec.access_policy.check_mode_access(mode_spec.name, user.principal)
                if body.conversation_uid:
                    await _ensure_conversation_owner(body.conversation_uid, user)
                cid = body.conversation_uid or f"conv_{uuid.uuid4().hex[:12]}"
                return await _conv.create_conversation(
                    cid,
                    user_id=user.user_id,
                    mode=body.mode,
                    title=body.title,
                    principal=stringify_principal(user.principal),
                    group_name=body.group_name,
                    metadata=body.metadata,
                )

        @router.get("/conversations/{conversation_uid}", response_model=ConversationDetailResponse)
        async def get_conversation_detail_endpoint(
            conversation_uid: str,
            after_seq: int | None = Query(default=None, ge=0, alias="afterSeq"),
            before_seq: int | None = Query(default=None, ge=1, alias="beforeSeq"),
            limit: int = Query(default=100, ge=1, le=500),
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> ConversationDetailResponse:
            """读取指定会话元信息、游标分页历史 CanonicalMessage（无参默认返回最新 limit 条）与活跃 run。"""
            async with domain_error_boundary():
                conv = await _conv.get_conversation(conversation_uid)
                if conv is None:
                    raise http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
                if str(conv.user_id) != str(user.user_id):
                    raise http_error(403, "CONVERSATION_FORBIDDEN", "无权访问其他用户的会话资源。")
                get_msg_sig = inspect.signature(_conv.get_messages)
                has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in get_msg_sig.parameters.values())
                if has_var_kw or "before_seq" in get_msg_sig.parameters:
                    msgs = await _conv.get_messages(
                        conversation_uid,
                        after_seq=after_seq,
                        before_seq=before_seq,
                        limit=limit,
                    )
                else:
                    msgs = await _conv.get_messages(
                        conversation_uid,
                        after_seq=after_seq or 0,
                        limit=limit,
                    )
                active_run_id = await coord.get_active_run_id(conversation_uid)
                if active_run_id:
                    meta = await coord.get_run_meta(active_run_id)
                    if meta is not None and str(meta.user_id) != str(user.user_id):
                        active_run_id = None
                return ConversationDetailResponse(
                    conversation=conv,
                    messages=msgs,
                    active_run_id=active_run_id,
                )

        @router.patch("/conversations/{conversation_uid}", response_model=ConversationRecord)
        async def update_conversation_endpoint(
            conversation_uid: str,
            body: UpdateConversationBody,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> ConversationRecord:
            """更新当前用户指定会话的标题、分组、滚动摘要或扩展元数据。"""
            async with domain_error_boundary():
                conv = await _conv.get_conversation(conversation_uid)
                if conv is None:
                    raise http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
                if str(conv.user_id) != str(user.user_id):
                    raise http_error(403, "CONVERSATION_FORBIDDEN", "无权修改其他用户的会话资源。")
                updated = await _conv.update_conversation(
                    conversation_uid,
                    title=body.title,
                    group_name=body.group_name,
                    rolling_summary=body.rolling_summary,
                    metadata=body.metadata,
                )
                if updated is None:
                    raise http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
                return updated

        @router.delete("/conversations/{conversation_uid}", response_model=DeleteResponse)
        async def delete_conversation_endpoint(
            conversation_uid: str,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> DeleteResponse:
            """删除当前用户拥有的指定会话及其历史消息，若仍有活跃运行则尝试取消（忽略竞态过期）。"""
            async with domain_error_boundary():
                await _ensure_conversation_owner(conversation_uid, user)
                active_run_id = await coord.get_active_run_id(conversation_uid)
                if active_run_id:
                    with contextlib.suppress(RunNotFoundError):
                        await coord.cancel_run(active_run_id, user_id=user.user_id)
                deleted = await _conv.delete_conversation(conversation_uid)
                return DeleteResponse(deleted=deleted)

        @router.get("/conversations/{conversation_uid}/active-run", response_model=ActiveRunResponse)
        async def get_active_run_endpoint(
            conversation_uid: str,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> ActiveRunResponse:
            """探测指定会话当前是否仍有活跃运行（用于页面刷新自动断点续流）。"""
            async with domain_error_boundary():
                await _ensure_conversation_owner(conversation_uid, user)
                active_run_id = await coord.get_active_run_id(conversation_uid)
                if not active_run_id:
                    return ActiveRunResponse(active_run_id=None, last_seq=0)
                meta = await coord.get_run_meta(active_run_id)
                if meta is not None and str(meta.user_id) != str(user.user_id):
                    raise http_error(403, "RUN_FORBIDDEN", "无权访问其他用户的活跃运行。")
                return ActiveRunResponse(
                    active_run_id=active_run_id,
                    last_seq=meta.last_seq if meta is not None else 0,
                )

    if audit_port is not None:
        _audits = audit_port

        @router.get("/audits/turns", response_model=list[TurnAuditRecord])
        async def list_turn_audits_endpoint(
            conversation_uid: str | None = Query(default=None, alias="conversationUid"),
            mode: str | None = Query(default=None),
            status: str | None = Query(default=None),
            limit: int = Query(default=50, ge=1, le=200),
            offset: int = Query(default=0, ge=0),
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> list[TurnAuditRecord]:
            """分页查询当前登录用户的轮次决策与性能审计记录。"""
            async with domain_error_boundary():
                if conversation_uid:
                    await _ensure_conversation_owner(conversation_uid, user)
                return await _audits.list_turn_audits(
                    user_id=user.user_id,
                    conversation_uid=conversation_uid,
                    mode=mode,
                    status=status,
                    limit=limit,
                    offset=offset,
                )

        @router.get("/audits/tools", response_model=list[ToolAuditRecord])
        async def list_tool_audits_endpoint(
            conversation_uid: str | None = Query(default=None, alias="conversationUid"),
            run_id: str | None = Query(default=None, alias="runId"),
            mode: str | None = Query(default=None),
            status: str | None = Query(default=None),
            limit: int = Query(default=50, ge=1, le=200),
            offset: int = Query(default=0, ge=0),
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> list[ToolAuditRecord]:
            """分页查询当前登录用户的工具调用与越权拦截审计记录。"""
            async with domain_error_boundary():
                if conversation_uid:
                    await _ensure_conversation_owner(conversation_uid, user)
                return await _audits.list_tool_audits(
                    user_id=user.user_id,
                    conversation_uid=conversation_uid,
                    run_id=run_id,
                    mode=mode,
                    status=status,
                    limit=limit,
                    offset=offset,
                )

    if ledger_port is not None:
        _ledger = ledger_port

        @router.get("/tasks", response_model=list[AsyncTaskRecord])
        async def list_tasks_endpoint(
            conversation_uid: str | None = Query(default=None, alias="conversationUid"),
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> list[AsyncTaskRecord]:
            """查询当前用户的异步任务台账列表。"""
            async with domain_error_boundary():
                if conversation_uid:
                    await _ensure_conversation_owner(conversation_uid, user)
                return await _ledger.list_tasks(
                    conversation_uid=conversation_uid,
                    owner_id=str(user.user_id),
                )

        @router.post("/tasks/{task_uid}/cancel", response_model=CancelResponse)
        async def cancel_task_endpoint(
            task_uid: str,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> CancelResponse:
            """请求取消指定异步后台交付任务（对有主或无会话任务均强制校验属主）。"""
            async with domain_error_boundary():
                task = await _ledger.get_task(task_uid)
                if task is None:
                    return CancelResponse(cancelled=False)
                if task.owner_id is not None:
                    if str(task.owner_id) != str(user.user_id):
                        raise http_error(403, "TASK_FORBIDDEN", "无权取消其他用户的异步任务。")
                elif task.conversation_uid and conv_port is not None:
                    conv = await conv_port.get_conversation(task.conversation_uid)
                    if conv is None or str(conv.user_id) != str(user.user_id):
                        raise http_error(403, "TASK_FORBIDDEN", "无权取消归属缺失或非本人会话的异步任务。")
                else:
                    raise http_error(403, "TASK_FORBIDDEN", "无归属者标识的无会话任务禁止匿名取消。")
                if job_mgr is not None:
                    cancelled = await job_mgr.cancel(task_uid)
                elif task.status in {"queued", "running"}:
                    try:
                        failed = await _ledger.fail_task(task_uid, error_message="任务已取消", status="cancelled")
                        cancelled = failed.status == "cancelled"
                    except KeyError:
                        cancelled = False
                else:
                    cancelled = False
                return CancelResponse(cancelled=cancelled)

    if art_port is not None:
        _artifacts = art_port

        async def _stream_artifact_by_key(storage_key: str, user: RequestUser) -> StreamingResponse:
            try:
                stored_ref, chunk_iter = await _artifacts.open_stream(
                    storage_key,
                    expected_owner_id=str(user.user_id),
                )
            except FileNotFoundError as exc:
                raise http_error(404, "ARTIFACT_NOT_FOUND", "产物文件内容缺失或已过期。") from exc

            async def _safe_chunk_stream() -> AsyncIterator[bytes]:
                async with closing_async_iter(chunk_iter) as stream:
                    async for chunk in stream:
                        yield chunk

            encoded_name = quote(stored_ref.filename, safe="")
            headers = {
                "Content-Disposition": f"attachment; filename*=UTF-8''{encoded_name}",
                "Content-Length": str(stored_ref.size_bytes),
                "X-Content-Type-Options": "nosniff",
            }
            return StreamingResponse(_safe_chunk_stream(), media_type=stored_ref.mime_type, headers=headers)

        @router.get("/artifacts/{artifact_uid}")
        async def download_artifact_endpoint(
            artifact_uid: str,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> StreamingResponse:
            """按归属校验流式分块下载异步任务产物内容，并在断连时确保关闭底层流句柄。"""
            async with domain_error_boundary():
                ref = await _artifacts.get_ref(artifact_uid)
                if ref is None:
                    raise http_error(404, "ARTIFACT_NOT_FOUND", f"产物 {artifact_uid} 不存在。")
                return await _stream_artifact_by_key(ref.storage_key, user)

        if ledger_port is not None:
            _ledger_for_dl = ledger_port

            @router.get("/tasks/{task_uid}/artifact/download")
            async def download_task_artifact_endpoint(
                task_uid: str,
                user: RequestUser = Depends(_current_user),  # noqa: B008
            ) -> StreamingResponse:
                """按任务属主校验并复用流式分块下载对应异步任务产物（P0-F 对齐）。"""
                async with domain_error_boundary():
                    task = await _ledger_for_dl.get_task(task_uid)
                    if task is None:
                        raise http_error(404, "TASK_NOT_FOUND", f"异步任务 {task_uid} 不存在。")
                    if task.owner_id is not None:
                        if str(task.owner_id) != str(user.user_id):
                            raise http_error(403, "TASK_FORBIDDEN", "无权下载其他用户的异步任务产物。")
                    elif task.conversation_uid and conv_port is not None:
                        conv = await conv_port.get_conversation(task.conversation_uid)
                        if conv is None or str(conv.user_id) != str(user.user_id):
                            raise http_error(403, "TASK_FORBIDDEN", "无权下载归属缺失或非本人会话的任务产物。")
                    else:
                        raise http_error(403, "TASK_FORBIDDEN", "无归属者标识的无会话任务禁止下载。")
                    if task.artifact is None or not task.artifact.storage_key:
                        raise http_error(404, "ARTIFACT_NOT_FOUND", f"任务 {task_uid} 尚无可下载产物。")
                    return await _stream_artifact_by_key(task.artifact.storage_key, user)

    return router


__all__ = [
    "CreateConversationBody",
    "HitlResolutionBody",
    "RequestUser",
    "StartTurnBody",
    "UpdateConversationBody",
    "UserResolver",
    "create_fastapi_router",
]
