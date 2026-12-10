"""可选 FastAPI 路由适配器，将 AgentSessionService 暴露为与 @tidaltolabs/agent-client 完全对齐的 REST/SSE 接口。"""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel
from tidaltolabs.agent_core import HitlResolution

from tidaltolabs.agent_runtime.errors import ArtifactSecurityError, RunBusyError, RunNotFoundError
from tidaltolabs.agent_runtime.service import AgentSessionService


@dataclass(frozen=True, slots=True)
class RequestUser:
    """宿主认证中间件解析出的当前请求主体信息。"""

    user_id: str | int
    username: str = "anonymous"
    principal: Any = None


UserResolver = Callable[[Request], RequestUser | Awaitable[RequestUser]]


class HitlResolutionBody(BaseModel):
    """前端提交 HITL 确认回执的 CamelCase 请求载荷。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    request_id: str
    selected_option_id: str
    approved: bool = True
    payload: dict[str, Any] = Field(default_factory=dict)


class StartTurnBody(BaseModel):
    """前端 `@tidaltolabs/agent-client` 发起对话轮次的标准 CamelCase 请求体。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    message: str
    mode: str = "default"
    conversation_uid: str | None = None
    hitl_resolution: HitlResolutionBody | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


def _default_user_resolver(_request: Request) -> RequestUser:
    return RequestUser(user_id="anonymous", username="anonymous")


def create_fastapi_router(
    service: AgentSessionService,
    *,
    user_resolver: UserResolver | None = None,
    prefix: str = "",
) -> APIRouter:
    """创建对齐 `@tidaltolabs/agent-client` 7 个端点的 FastAPI 路由器。"""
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

    @router.post("/runs")
    async def start_turn_endpoint(
        body: StartTurnBody,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, str]:
        """落库用户消息并在 Broker 启动后台流式运行。"""
        if body.conversation_uid:
            await _ensure_conversation_owner(body.conversation_uid, user)

        hitl: HitlResolution | None = None
        if body.hitl_resolution is not None:
            hitl = HitlResolution(
                request_id=body.hitl_resolution.request_id,
                selected_option_id=body.hitl_resolution.selected_option_id,
                approved=body.hitl_resolution.approved,
                payload=dict(body.hitl_resolution.payload),
            )

        try:
            cid, rid = await service.start_turn(
                message=body.message,
                user_id=user.user_id,
                username=user.username,
                mode=body.mode,
                conversation_uid=body.conversation_uid,
                principal=user.principal,
                hitl_resolution=hitl,
                metadata=body.metadata,
            )
        except RunBusyError as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc

        return {"conversationUid": cid, "runId": rid}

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
        return {
            "activeRunId": active_run_id,
            "lastSeq": meta.last_seq if meta is not None else 0,
        }

    @router.get("/runs/{run_id}/stream")
    async def stream_run_endpoint(
        run_id: str,
        after_seq: int = Query(default=0, ge=0, alias="afterSeq"),
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> StreamingResponse:
        """建立 SSE 事件流或携带 `afterSeq` 执行断点回放续流。"""
        meta = await service.get_run_meta(run_id)
        if meta is None:
            raise HTTPException(status_code=404, detail=f"运行 {run_id} 不存在或已过期。")
        if str(meta.user_id) != str(user.user_id):
            raise HTTPException(status_code=403, detail="无权订阅其他用户的运行流。")

        async def _sse_generator() -> Any:
            try:
                async for chunk in service.stream_sse(run_id, after_seq=after_seq):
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
        """查询当前用户的异步任务台账列表。"""
        if conversation_uid:
            await _ensure_conversation_owner(conversation_uid, user)
        convs = await service.conversations.list_conversations(user.user_id, limit=500)
        owned_cids = {c.conversation_uid for c in convs}
        tasks = await service.task_ledger.list_tasks(conversation_uid=conversation_uid)
        visible = [t for t in tasks if t.conversation_uid is not None and t.conversation_uid in owned_cids]
        return [t.model_dump(by_alias=True, mode="json") for t in visible]

    @router.post("/tasks/{task_uid}/cancel")
    async def cancel_task_endpoint(
        task_uid: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> dict[str, bool]:
        """请求取消指定异步后台交付任务。"""
        task = await service.task_ledger.get_task(task_uid)
        if task is None:
            return {"cancelled": False}
        if task.conversation_uid:
            await _ensure_conversation_owner(task.conversation_uid, user)
        cancelled = await service.jobs.cancel(task_uid)
        return {"cancelled": cancelled}

    @router.get("/artifacts/{artifact_uid}")
    async def download_artifact_endpoint(
        artifact_uid: str,
        user: RequestUser = Depends(_current_user),  # noqa: B008
    ) -> Response:
        """按归属校验安全下载异步任务产物内容。"""
        ref = await service.artifacts.get_ref(artifact_uid)
        if ref is None:
            raise HTTPException(status_code=404, detail=f"产物 {artifact_uid} 不存在。")
        try:
            stored_ref, content = await service.artifacts.read_bytes(
                ref.storage_key,
                expected_owner_id=str(user.user_id),
            )
        except ArtifactSecurityError as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail="产物文件内容缺失或已过期。") from exc

        encoded_name = quote(stored_ref.filename, safe="")
        headers = {
            "Content-Disposition": f"attachment; filename*=UTF-8''{encoded_name}",
        }
        return Response(content=content, media_type=stored_ref.mime_type, headers=headers)

    return router


__all__ = [
    "RequestUser",
    "StartTurnBody",
    "UserResolver",
    "create_fastapi_router",
]
