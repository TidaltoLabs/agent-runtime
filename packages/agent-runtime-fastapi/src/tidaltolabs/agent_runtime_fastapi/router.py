"""可选 FastAPI 路由适配器，支持 AgentSessionService 或无表微内核按端口动态装配。"""

from __future__ import annotations

import inspect
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import quote

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from tidaltolabs.agent_core import CoreError, HitlResolution
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    ToolAuditRecord,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    ArtifactStore,
    AsyncJobManager,
    AuditQueryPort,
    ConversationAccessError,
    ConversationAdminPort,
    ConversationRecord,
    RunAccessError,
    RunBusyError,
    RunNotFoundError,
    RuntimeErrorBase,
    TaskLedgerPort,
    TurnLifecycleCoordinator,
    stringify_principal,
)
from tidaltolabs.agent_runtime.service import AgentSessionService

from tidaltolabs.agent_runtime_fastapi.schemas import (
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
    target: AgentSessionService | TurnLifecycleCoordinator,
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
    """创建与 `@tidaltolabs/agent-client` 对齐的 REST / SSE FastAPI 路由器（按实际端口动态挂载端点）。"""
    if user_resolver is None:
        if not allow_anonymous:
            raise ValueError("未配置 user_resolver 且禁用了匿名回退（allow_anonymous=False），拒绝启动不安全路由。")
        logger.warning(
            "create_fastapi_router 未配置 user_resolver，当前所有请求将回退为 anonymous 用户；"
            "生产环境务必注入认证解析器。"
        )
    resolver = user_resolver or _default_user_resolver
    router = APIRouter(prefix=prefix)

    if isinstance(target, AgentSessionService):
        coord = target.coordinator
        conv_port: ConversationAdminPort | None = conversations or target.conversations
        ledger_port: TaskLedgerPort | None = task_ledger or target.task_ledger
        art_port: ArtifactStore | None = artifacts or target.artifacts
        audit_port: AuditQueryPort | None = audits or target.audits
        job_mgr: AsyncJobManager | None = jobs or target.jobs
    else:
        coord = target
        conv_port = conversations or (
            target.history if isinstance(target.history, ConversationAdminPort) else None
        )
        ledger_port = task_ledger
        art_port = artifacts
        audit_port = audits or (target.audits if isinstance(target.audits, AuditQueryPort) else None)
        job_mgr = jobs or target.jobs

    async def _current_user(request: Request) -> RequestUser:
        resolved = resolver(request)
        if inspect.isawaitable(resolved):
            return await resolved
        return resolved

    def _http_error(status_code: int, code: str, message: str) -> HTTPException:
        return HTTPException(
            status_code=status_code,
            detail={"code": code, "message": message},
            headers={"X-Error-Code": code},
        )

    async def _ensure_conversation_owner(conversation_uid: str, user: RequestUser) -> None:
        if conv_port is None:
            return
        conv = await conv_port.get_conversation(conversation_uid)
        if conv is not None and str(conv.user_id) != str(user.user_id):
            raise _http_error(403, "CONVERSATION_FORBIDDEN", "无权访问其他用户的会话资源。")

    def _raise_http_for_domain_error(exc: Exception) -> HTTPException:
        if isinstance(exc, RuntimeErrorBase):
            return _http_error(exc.status_code, exc.code, exc.message)
        if isinstance(exc, CoreError):
            err_code = str(exc.error_code or type(exc).__name__)
            return _http_error(exc.status_code, err_code, str(exc))
        return _http_error(500, "INTERNAL_ERROR", str(exc))

    def _to_hitl_resolution(body: HitlResolutionBody | None) -> HitlResolution | None:
        if body is None:
            return None
        action: Literal["confirm", "revise", "cancel"] = (
            body.action
            if body.action is not None
            else ("cancel" if body.approved is False else "confirm")
        )
        approved = (action != "cancel") if body.approved is None else body.approved
        return HitlResolution(
            request_id=body.request_id,
            selected_option_id=body.selected_option_id or "",
            selected_option_ids=list(body.selected_option_ids),
            approved=approved,
            action=action,
            custom_input=body.custom_input,
            payload=dict(body.payload),
        )

    async def _start_turn_for_user(body: StartTurnBody, user: RequestUser) -> tuple[str, str]:
        if isinstance(target, AgentSessionService):
            return await target.start_turn(
                message=body.message,
                user_id=user.user_id,
                username=user.username,
                mode=body.mode,
                conversation_uid=body.conversation_uid,
                principal=user.principal,
                hitl_resolution=_to_hitl_resolution(body.hitl_resolution),
                metadata=body.metadata,
            )
        cid = body.conversation_uid
        if conv_port is not None:
            if cid:
                existing = await conv_port.get_conversation(cid)
                if existing is not None:
                    if str(existing.user_id) != str(user.user_id):
                        raise ConversationAccessError("无权复用或覆盖其他用户的会话资源。")
                else:
                    await conv_port.create_conversation(
                        cid,
                        user_id=user.user_id,
                        mode=body.mode,
                        title=body.message[:30] if body.message else "新对话",
                        principal=stringify_principal(user.principal),
                    )
            else:
                created = await conv_port.create_conversation(
                    f"conv_{uuid.uuid4().hex[:12]}",
                    user_id=user.user_id,
                    mode=body.mode,
                    title=body.message[:30] if body.message else "新对话",
                    principal=stringify_principal(user.principal),
                )
                cid = created.conversation_uid
        else:
            cid = cid or f"conv_{uuid.uuid4().hex[:12]}"

        return await coord.start_turn(
            conversation_uid=cid,
            message=body.message,
            user_id=user.user_id,
            username=user.username,
            mode=body.mode,
            principal=user.principal,
            hitl_resolution=_to_hitl_resolution(body.hitl_resolution),
            metadata=body.metadata,
        )

    @router.post("/runs", response_model=StartTurnResponse)
    async def start_turn_endpoint(
        body: StartTurnBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StartTurnResponse:
        """落库用户消息并在 Broker 启动后台流式运行。"""
        if body.conversation_uid:
            await _ensure_conversation_owner(body.conversation_uid, user)
        try:
            cid, rid = await _start_turn_for_user(body, user)
        except (RunBusyError, ConversationAccessError, RuntimeErrorBase, CoreError) as exc:
            raise _raise_http_for_domain_error(exc) from exc
        return StartTurnResponse(conversation_uid=cid, run_id=rid)

    @router.post("/runs/stream")
    async def stream_turn_direct_endpoint(
        body: StartTurnBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StreamingResponse:
        """一步直连启动对话轮次并即时返回标准 SSE 事件流。"""
        if body.conversation_uid:
            await _ensure_conversation_owner(body.conversation_uid, user)
        try:
            _, rid = await _start_turn_for_user(body, user)
        except (RunBusyError, ConversationAccessError, RuntimeErrorBase, CoreError) as exc:
            raise _raise_http_for_domain_error(exc) from exc

        async def _sse_generator() -> Any:
            try:
                async for chunk in coord.stream_sse(rid, after_seq=0):
                    yield chunk
            except RunNotFoundError:
                return

        return StreamingResponse(
            _sse_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @router.get("/runs/{run_id}/stream")
    async def stream_run_endpoint(
        run_id: str,
        after_seq: int = Query(default=0, ge=0, alias="afterSeq"),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StreamingResponse:
        """建立 SSE 事件流或携带 `afterSeq` / `Last-Event-ID` 执行断点回放续流。"""
        meta = await coord.get_run_meta(run_id)
        if meta is None:
            raise _http_error(404, "RUN_NOT_FOUND", f"运行 {run_id} 不存在或已过期。")
        if str(meta.user_id) != str(user.user_id):
            raise _http_error(403, "RUN_FORBIDDEN", "无权订阅其他用户的运行流。")

        eff_after = after_seq
        if last_event_id is not None:
            try:
                parsed_id = int(last_event_id.strip())
                if parsed_id > eff_after:
                    eff_after = parsed_id
            except ValueError:
                pass

        async def _sse_generator() -> Any:
            try:
                async for chunk in coord.stream_sse(run_id, after_seq=eff_after):
                    yield chunk
            except RunNotFoundError:
                return

        return StreamingResponse(
            _sse_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @router.post("/runs/{run_id}/cancel", response_model=CancelResponse)
    async def cancel_run_endpoint(
        run_id: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> CancelResponse:
        """请求中断正在运行的流式执行。"""
        meta = await coord.get_run_meta(run_id)
        if meta is None:
            raise _http_error(404, "RUN_NOT_FOUND", f"运行 {run_id} 不存在或已过期。")
        try:
            cancelled = await coord.cancel_run(run_id, user_id=user.user_id)
        except RunAccessError as exc:
            raise _http_error(403, "RUN_FORBIDDEN", exc.message) from exc
        return CancelResponse(cancelled=cancelled)

    @router.get("/capabilities", response_model=CapabilitiesResponse)
    async def get_capabilities_endpoint(
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> CapabilitiesResponse:
        """返回服务端已注册模式、能力插件与运行时特性开关清单。"""
        _ = user
        raw_modes = coord.app.list_modes()
        raw_caps = coord.app.list_capabilities()
        return CapabilitiesResponse(
            modes=[
                CapabilityModeItem(
                    name=m.name or key,
                    description=m.description,
                    max_steps=m.default_max_steps,
                )
                for key, m in raw_modes.items()
            ],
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
            """显式新建或初始化一条由当前用户拥有的会话记录。"""
            if body.conversation_uid:
                await _ensure_conversation_owner(body.conversation_uid, user)
            cid = body.conversation_uid or f"conv_{uuid.uuid4().hex[:12]}"
            try:
                return await _conv.create_conversation(
                    cid,
                    user_id=user.user_id,
                    mode=body.mode,
                    title=body.title,
                    principal=stringify_principal(user.principal),
                    group_name=body.group_name,
                    metadata=body.metadata,
                )
            except (ConversationAccessError, RuntimeErrorBase, CoreError) as exc:
                raise _raise_http_for_domain_error(exc) from exc

        @router.get("/conversations/{conversation_uid}", response_model=ConversationDetailResponse)
        async def get_conversation_detail_endpoint(
            conversation_uid: str,
            after_seq: int = Query(default=0, ge=0, alias="afterSeq"),
            limit: int = Query(default=100, ge=1, le=500),
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> ConversationDetailResponse:
            """读取指定会话元信息、历史 CanonicalMessage（含 turnSnapshot）与当前活跃 run。"""
            conv = await _conv.get_conversation(conversation_uid)
            if conv is None:
                raise _http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
            if str(conv.user_id) != str(user.user_id):
                raise _http_error(403, "CONVERSATION_FORBIDDEN", "无权访问其他用户的会话资源。")
            msgs = await _conv.get_messages(conversation_uid, after_seq=after_seq, limit=limit)
            active_run_id = await coord.get_active_run_id(conversation_uid)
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
            conv = await _conv.get_conversation(conversation_uid)
            if conv is None:
                raise _http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
            if str(conv.user_id) != str(user.user_id):
                raise _http_error(403, "CONVERSATION_FORBIDDEN", "无权修改其他用户的会话资源。")
            updated = await _conv.update_conversation(
                conversation_uid,
                title=body.title,
                group_name=body.group_name,
                rolling_summary=body.rolling_summary,
                metadata=body.metadata,
            )
            if updated is None:
                raise _http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
            return updated

        @router.delete("/conversations/{conversation_uid}", response_model=DeleteResponse)
        async def delete_conversation_endpoint(
            conversation_uid: str,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> DeleteResponse:
            """删除当前用户拥有的指定会话及其历史消息，若仍有活跃运行则同步取消。"""
            await _ensure_conversation_owner(conversation_uid, user)
            active_run_id = await coord.get_active_run_id(conversation_uid)
            if active_run_id:
                try:
                    await coord.cancel_run(active_run_id, user_id=user.user_id)
                except RunAccessError as exc:
                    raise _http_error(403, "RUN_FORBIDDEN", exc.message) from exc
            deleted = await _conv.delete_conversation(conversation_uid)
            return DeleteResponse(deleted=deleted)

        @router.get("/conversations/{conversation_uid}/active-run", response_model=ActiveRunResponse)
        async def get_active_run_endpoint(
            conversation_uid: str,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> ActiveRunResponse:
            """探测指定会话当前是否仍有活跃运行（用于页面刷新自动断点续流）。"""
            await _ensure_conversation_owner(conversation_uid, user)
            active_run_id = await coord.get_active_run_id(conversation_uid)
            if not active_run_id:
                return ActiveRunResponse(active_run_id=None, last_seq=0)
            meta = await coord.get_run_meta(active_run_id)
            if meta is not None and str(meta.user_id) != str(user.user_id):
                raise _http_error(403, "RUN_FORBIDDEN", "无权访问其他用户的活跃运行。")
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
            task = await _ledger.get_task(task_uid)
            if task is None:
                return CancelResponse(cancelled=False)
            if task.owner_id is not None:
                if str(task.owner_id) != str(user.user_id):
                    raise _http_error(403, "TASK_FORBIDDEN", "无权取消其他用户的异步任务。")
            elif task.conversation_uid and conv_port is not None:
                conv = await conv_port.get_conversation(task.conversation_uid)
                if conv is None or str(conv.user_id) != str(user.user_id):
                    raise _http_error(403, "TASK_FORBIDDEN", "无权取消归属缺失或非本人会话的异步任务。")
            else:
                raise _http_error(403, "TASK_FORBIDDEN", "无归属者标识的无会话任务禁止匿名取消。")
            if job_mgr is not None:
                cancelled = await job_mgr.cancel(task_uid)
            else:
                if task.status in {"queued", "running"}:
                    failed = await _ledger.fail_task(task_uid, error_message="任务已取消", status="cancelled")
                    cancelled = failed.status == "cancelled"
                else:
                    cancelled = False
            return CancelResponse(cancelled=cancelled)

    if art_port is not None:
        _artifacts = art_port

        @router.get("/artifacts/{artifact_uid}")
        async def download_artifact_endpoint(
            artifact_uid: str,
            user: RequestUser = Depends(_current_user),  # noqa: B008
        ) -> StreamingResponse:
            """按归属校验流式分块下载异步任务产物内容，避免大文件整块读入内存。"""
            try:
                ref = await _artifacts.get_ref(artifact_uid)
                if ref is None:
                    raise _http_error(404, "ARTIFACT_NOT_FOUND", f"产物 {artifact_uid} 不存在。")
                stored_ref, chunk_iter = await _artifacts.open_stream(
                    ref.storage_key,
                    expected_owner_id=str(user.user_id),
                )
            except ArtifactSecurityError as exc:
                raise _raise_http_for_domain_error(exc) from exc
            except FileNotFoundError as exc:
                raise _http_error(404, "ARTIFACT_NOT_FOUND", "产物文件内容缺失或已过期。") from exc

            encoded_name = quote(stored_ref.filename, safe="")
            headers = {
                "Content-Disposition": f"attachment; filename*=UTF-8''{encoded_name}",
                "Content-Length": str(stored_ref.size_bytes),
            }
            return StreamingResponse(chunk_iter, media_type=stored_ref.mime_type, headers=headers)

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
