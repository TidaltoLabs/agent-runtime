"""可选 FastAPI 路由适配器，将 AgentSessionService 暴露为与 @tidaltolabs/agent-client 完全对齐的 REST/SSE 接口。"""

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
from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel
from tidaltolabs.agent_core import CoreError, HitlResolution

from tidaltolabs.agent_runtime.errors import (
    ArtifactSecurityError,
    ConversationAccessError,
    RunBusyError,
    RunNotFoundError,
    RuntimeErrorBase,
)
from tidaltolabs.agent_runtime.service import AgentSessionService

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RequestUser:
    """宿主认证中间件解析出的当前请求主体信息。"""

    user_id: str | int
    username: str = "anonymous"
    principal: Any = None


UserResolver = Callable[[Request], RequestUser | Awaitable[RequestUser]]


class HitlResolutionBody(BaseModel):
    """前端提交 HITL 确认回执的 CamelCase 请求载荷（支持多轮修订与自定义自由输入）。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    request_id: str
    selected_option_id: str = ""
    approved: bool = True
    action: Literal["confirm", "revise", "cancel"] = "confirm"
    custom_input: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)


class StartTurnBody(BaseModel):
    """前端 `@tidaltolabs/agent-client` 发起对话轮次的标准 CamelCase 请求体。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    message: str
    mode: str = "default"
    conversation_uid: str | None = None
    hitl_resolution: HitlResolutionBody | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class CreateConversationBody(BaseModel):
    """前端创建会话的标准 CamelCase 请求体。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    conversation_uid: str | None = None
    mode: str = "default"
    title: str = "新对话"
    group_name: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class UpdateConversationBody(BaseModel):
    """前端更新会话元信息的标准 CamelCase 请求体。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    title: str | None = None
    group_name: str | None = None
    rolling_summary: str | None = None
    metadata: dict[str, Any] | None = None


def _default_user_resolver(_request: Request) -> RequestUser:
    return RequestUser(user_id="anonymous", username="anonymous")


def create_fastapi_router(
    service: AgentSessionService,
    *,
    user_resolver: UserResolver | None = None,
    prefix: str = "",
    allow_anonymous: bool = True,
) -> APIRouter:
    """创建与 `@tidaltolabs/agent-client` 完全对齐的 REST / SSE FastAPI 路由器。"""
    if user_resolver is None:
        if not allow_anonymous:
            raise ValueError("未配置 user_resolver 且禁用了匿名回退（allow_anonymous=False），拒绝启动不安全路由。")
        logger.warning(
            "create_fastapi_router 未配置 user_resolver，当前所有请求将回退为 anonymous 用户；"
            "生产环境务必注入认证解析器。"
        )
    resolver = user_resolver or _default_user_resolver
    router = APIRouter(prefix=prefix)

    async def _current_user(request: Request) -> RequestUser:
        resolved = resolver(request)
        if inspect.isawaitable(resolved):
            return await resolved
        return resolved

    async def _ensure_conversation_owner(conversation_uid: str, user: RequestUser) -> None:
        conv = await service.conversations.get_conversation(conversation_uid)
        if conv is not None and str(conv.user_id) != str(user.user_id):
            raise HTTPException(status_code=403, detail="无权访问其他用户的会话资源。")

    def _raise_http_for_domain_error(exc: Exception) -> HTTPException:
        if isinstance(exc, RuntimeErrorBase):
            return HTTPException(
                status_code=exc.status_code,
                detail={"code": exc.code, "message": exc.message},
                headers={"X-Error-Code": exc.code},
            )
        if isinstance(exc, CoreError):
            err_code = str(getattr(exc, "error_code", None) or getattr(exc, "code", None) or type(exc).__name__)
            return HTTPException(
                status_code=exc.status_code,
                detail={"code": err_code, "message": str(exc)},
                headers={"X-Error-Code": err_code},
            )
        return HTTPException(
            status_code=500,
            detail={"code": "INTERNAL_ERROR", "message": str(exc)},
            headers={"X-Error-Code": "INTERNAL_ERROR"},
        )

    def _to_hitl_resolution(body: HitlResolutionBody | None) -> HitlResolution | None:
        if body is None:
            return None
        return HitlResolution(
            request_id=body.request_id,
            selected_option_id=body.selected_option_id,
            approved=body.approved,
            action=body.action,
            custom_input=body.custom_input,
            payload=dict(body.payload),
        )

    @router.post("/runs")
    async def start_turn_endpoint(
        body: StartTurnBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, str]:
        """落库用户消息并在 Broker 启动后台流式运行。"""
        if body.conversation_uid:
            await _ensure_conversation_owner(body.conversation_uid, user)

        try:
            cid, rid = await service.start_turn(
                message=body.message,
                user_id=user.user_id,
                username=user.username,
                mode=body.mode,
                conversation_uid=body.conversation_uid,
                principal=user.principal,
                hitl_resolution=_to_hitl_resolution(body.hitl_resolution),
                metadata=body.metadata,
            )
        except (RunBusyError, ConversationAccessError, RuntimeErrorBase, CoreError) as exc:
            raise _raise_http_for_domain_error(exc) from exc

        return {"conversationUid": cid, "runId": rid}

    @router.post("/runs/stream")
    async def stream_turn_direct_endpoint(
        body: StartTurnBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StreamingResponse:
        """一步直连启动对话轮次并即时返回标准 SSE 事件流（兼容 POST + streamTurnDirect）。"""
        if body.conversation_uid:
            await _ensure_conversation_owner(body.conversation_uid, user)

        try:
            _, rid = await service.start_turn(
                message=body.message,
                user_id=user.user_id,
                username=user.username,
                mode=body.mode,
                conversation_uid=body.conversation_uid,
                principal=user.principal,
                hitl_resolution=_to_hitl_resolution(body.hitl_resolution),
                metadata=body.metadata,
            )
        except (RunBusyError, ConversationAccessError, RuntimeErrorBase, CoreError) as exc:
            raise _raise_http_for_domain_error(exc) from exc

        async def _sse_generator() -> Any:
            try:
                async for chunk in service.stream_sse(rid, after_seq=0):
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

    @router.get("/conversations")
    async def list_conversations_endpoint(
        mode: str | None = Query(default=None),
        group_name: str | None = Query(default=None, alias="groupName"),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> list[dict[str, Any]]:
        """分页列出当前登录用户的历史会话列表。"""
        items = await service.conversations.list_conversations(
            user.user_id,
            mode=mode,
            group_name=group_name,
            limit=limit,
            offset=offset,
        )
        return [c.model_dump(by_alias=True, mode="json") for c in items]

    @router.post("/conversations")
    async def create_conversation_endpoint(
        body: CreateConversationBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, Any]:
        """显式新建或初始化一条由当前用户拥有的会话记录。"""
        if body.conversation_uid:
            await _ensure_conversation_owner(body.conversation_uid, user)
        cid = body.conversation_uid or f"conv_{uuid.uuid4().hex[:12]}"
        try:
            rec = await service.conversations.create_conversation(
                cid,
                user_id=user.user_id,
                mode=body.mode,
                title=body.title,
                principal=str(user.principal) if user.principal is not None else None,
                group_name=body.group_name,
                metadata=body.metadata,
            )
        except (ConversationAccessError, RuntimeErrorBase, CoreError) as exc:
            raise _raise_http_for_domain_error(exc) from exc
        return rec.model_dump(by_alias=True, mode="json")

    @router.get("/conversations/{conversation_uid}")
    async def get_conversation_detail_endpoint(
        conversation_uid: str,
        after_seq: int = Query(default=0, ge=0, alias="afterSeq"),
        limit: int = Query(default=100, ge=1, le=500),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, Any]:
        """读取指定会话元信息、历史 CanonicalMessage（含 turnSnapshot）与当前活跃 run。"""
        conv = await service.conversations.get_conversation(conversation_uid)
        if conv is None:
            raise HTTPException(status_code=404, detail=f"会话 {conversation_uid} 不存在。")
        if str(conv.user_id) != str(user.user_id):
            raise HTTPException(status_code=403, detail="无权访问其他用户的会话资源。")
        msgs = await service.conversations.get_messages(conversation_uid, after_seq=after_seq, limit=limit)
        active_run_id = await service.get_active_run_id(conversation_uid)
        return {
            "conversation": conv.model_dump(by_alias=True, mode="json"),
            "messages": [m.model_dump(by_alias=True, mode="json") for m in msgs],
            "activeRunId": active_run_id,
        }

    @router.patch("/conversations/{conversation_uid}")
    async def update_conversation_endpoint(
        conversation_uid: str,
        body: UpdateConversationBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, Any]:
        """更新当前用户指定会话的标题、分组、滚动摘要或扩展元数据。"""
        conv = await service.conversations.get_conversation(conversation_uid)
        if conv is None:
            raise HTTPException(status_code=404, detail=f"会话 {conversation_uid} 不存在。")
        if str(conv.user_id) != str(user.user_id):
            raise HTTPException(status_code=403, detail="无权修改其他用户的会话资源。")
        updated = await service.conversations.update_conversation(
            conversation_uid,
            title=body.title,
            group_name=body.group_name,
            rolling_summary=body.rolling_summary,
            metadata=body.metadata,
        )
        if updated is None:
            raise HTTPException(status_code=404, detail=f"会话 {conversation_uid} 不存在。")
        return updated.model_dump(by_alias=True, mode="json")

    @router.delete("/conversations/{conversation_uid}")
    async def delete_conversation_endpoint(
        conversation_uid: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, bool]:
        """删除当前用户拥有的指定会话及其历史消息，若仍有活跃运行则同步取消。"""
        await _ensure_conversation_owner(conversation_uid, user)
        active_run_id = await service.get_active_run_id(conversation_uid)
        if active_run_id:
            meta = await service.get_run_meta(active_run_id)
            if meta is not None and str(meta.user_id) != str(user.user_id):
                raise HTTPException(status_code=403, detail="无权终止其他用户的活跃运行。")
            await service.cancel_run(active_run_id)
        deleted = await service.conversations.delete_conversation(conversation_uid)
        return {"deleted": deleted}

    @router.get("/capabilities")
    async def get_capabilities_endpoint(
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, Any]:
        """返回服务端已注册模式、能力插件与运行时特性开关清单。"""
        _ = user
        list_modes_fn = getattr(service.app, "list_modes", None)
        list_caps_fn = getattr(service.app, "list_capabilities", None)
        raw_modes = list_modes_fn() if callable(list_modes_fn) else {}
        raw_caps = list_caps_fn() if callable(list_caps_fn) else {}
        modes_out = [
            {
                "name": str(getattr(m, "name", key)),
                "description": str(getattr(m, "description", "")),
                "maxSteps": int(getattr(m, "max_steps", getattr(m, "default_max_steps", 0))),
            }
            for key, m in raw_modes.items()
        ]
        caps_out = [
            {
                "name": str(getattr(cap, "name", key)),
                "version": str(getattr(cap, "version", "0.0.0")),
            }
            for key, cap in raw_caps.items()
        ]
        return {
            "modes": modes_out,
            "capabilities": caps_out,
            "features": {
                "auditEnabled": service.audits is not None,
                "streamDirect": True,
                "hitl": True,
                "asyncJobs": True,
            },
        }

    @router.get("/audits/turns")
    async def list_turn_audits_endpoint(
        conversation_uid: str | None = Query(default=None, alias="conversationUid"),
        mode: str | None = Query(default=None),
        status: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> list[dict[str, Any]]:
        """分页查询当前登录用户的轮次决策与性能审计记录。"""
        if service.audits is None:
            return []
        if conversation_uid:
            await _ensure_conversation_owner(conversation_uid, user)
        items = await service.audits.list_turn_audits(
            user_id=user.user_id,
            conversation_uid=conversation_uid,
            mode=mode,
            status=status,
            limit=limit,
            offset=offset,
        )
        return [it.model_dump(by_alias=True, mode="json") for it in items]

    @router.get("/audits/tools")
    async def list_tool_audits_endpoint(
        conversation_uid: str | None = Query(default=None, alias="conversationUid"),
        run_id: str | None = Query(default=None, alias="runId"),
        mode: str | None = Query(default=None),
        status: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> list[dict[str, Any]]:
        """分页查询当前登录用户的工具调用与越权拦截审计记录。"""
        if service.audits is None:
            return []
        if conversation_uid:
            await _ensure_conversation_owner(conversation_uid, user)
        items = await service.audits.list_tool_audits(
            user_id=user.user_id,
            conversation_uid=conversation_uid,
            run_id=run_id,
            mode=mode,
            status=status,
            limit=limit,
            offset=offset,
        )
        return [it.model_dump(by_alias=True, mode="json") for it in items]

    @router.get("/conversations/{conversation_uid}/active-run")
    async def get_active_run_endpoint(
        conversation_uid: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, Any]:
        """探测指定会话当前是否仍有活跃运行（用于页面刷新自动断点续流）。"""
        await _ensure_conversation_owner(conversation_uid, user)
        active_run_id = await service.get_active_run_id(conversation_uid)
        if not active_run_id:
            return {"activeRunId": None, "lastSeq": 0}
        meta = await service.get_run_meta(active_run_id)
        if meta is not None and str(meta.user_id) != str(user.user_id):
            raise HTTPException(status_code=403, detail="无权访问其他用户的活跃运行。")
        return {
            "activeRunId": active_run_id,
            "lastSeq": meta.last_seq if meta is not None else 0,
        }

    @router.get("/runs/{run_id}/stream")
    async def stream_run_endpoint(
        run_id: str,
        after_seq: int = Query(default=0, ge=0, alias="afterSeq"),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StreamingResponse:
        """建立 SSE 事件流或携带 `afterSeq` / `Last-Event-ID` 执行断点回放续流。"""
        meta = await service.get_run_meta(run_id)
        if meta is None:
            raise HTTPException(status_code=404, detail=f"运行 {run_id} 不存在或已过期。")
        if str(meta.user_id) != str(user.user_id):
            raise HTTPException(status_code=403, detail="无权订阅其他用户的运行流。")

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
                async for chunk in service.stream_sse(run_id, after_seq=eff_after):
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

    @router.post("/runs/{run_id}/cancel")
    async def cancel_run_endpoint(
        run_id: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, bool]:
        """请求中断正在运行的流式执行。"""
        meta = await service.get_run_meta(run_id)
        if meta is None:
            raise HTTPException(status_code=404, detail=f"运行 {run_id} 不存在或已过期。")
        if str(meta.user_id) != str(user.user_id):
            raise HTTPException(status_code=403, detail="无权取消其他用户的运行流。")
        cancelled = await service.cancel_run(run_id)
        return {"cancelled": cancelled}

    @router.get("/tasks")
    async def list_tasks_endpoint(
        conversation_uid: str | None = Query(default=None, alias="conversationUid"),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> list[dict[str, Any]]:
        """查询当前用户的异步任务台账列表（SQL/Store 层按 owner_id 过滤）。"""
        if conversation_uid:
            await _ensure_conversation_owner(conversation_uid, user)
        list_fn = service.task_ledger.list_tasks
        sig = inspect.signature(list_fn)
        if "owner_id" in sig.parameters:
            tasks = await list_fn(conversation_uid=conversation_uid, owner_id=str(user.user_id))
            return [t.model_dump(by_alias=True, mode="json") for t in tasks]
        convs = await service.conversations.list_conversations(user.user_id, limit=500)
        owned_cids = {c.conversation_uid for c in convs}
        tasks = await list_fn(conversation_uid=conversation_uid)
        visible = [
            t
            for t in tasks
            if (t.owner_id is not None and str(t.owner_id) == str(user.user_id))
            or (t.conversation_uid is not None and t.conversation_uid in owned_cids)
        ]
        return [t.model_dump(by_alias=True, mode="json") for t in visible]

    @router.post("/tasks/{task_uid}/cancel")
    async def cancel_task_endpoint(
        task_uid: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, bool]:
        """请求取消指定异步后台交付任务（对有主或无会话任务均强制校验属主）。"""
        task = await service.task_ledger.get_task(task_uid)
        if task is None:
            return {"cancelled": False}
        if task.owner_id is not None:
            if str(task.owner_id) != str(user.user_id):
                raise HTTPException(status_code=403, detail="无权取消其他用户的异步任务。")
        elif task.conversation_uid:
            conv = await service.conversations.get_conversation(task.conversation_uid)
            if conv is None or str(conv.user_id) != str(user.user_id):
                raise HTTPException(status_code=403, detail="无权取消归属缺失或非本人会话的异步任务。")
        else:
            raise HTTPException(status_code=403, detail="无归属者标识的无会话任务禁止匿名取消。")
        cancelled = await service.jobs.cancel(task_uid)
        return {"cancelled": cancelled}

    @router.get("/artifacts/{artifact_uid}")
    async def download_artifact_endpoint(
        artifact_uid: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StreamingResponse:
        """按归属校验流式分块下载异步任务产物内容，避免大文件整块读入内存。"""
        try:
            ref = await service.artifacts.get_ref(artifact_uid)
            if ref is None:
                raise HTTPException(status_code=404, detail=f"产物 {artifact_uid} 不存在。")
            stored_ref, chunk_iter = await service.artifacts.open_stream(
                ref.storage_key,
                expected_owner_id=str(user.user_id),
            )
        except ArtifactSecurityError as exc:
            raise _raise_http_for_domain_error(exc) from exc
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail="产物文件内容缺失或已过期。") from exc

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
