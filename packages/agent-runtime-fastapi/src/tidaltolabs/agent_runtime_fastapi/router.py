"""可选 FastAPI 路由适配器：薄绑定 AgentRuntimeHandlers 并支持原生 Depends、响应信封与子路由开关。"""

from __future__ import annotations

import inspect
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.params import Depends as DependsParam
from fastapi.responses import StreamingResponse
from tidaltolabs.agent_protocol import AsyncTaskRecord, ToolAuditRecord, TurnAuditRecord
from tidaltolabs.agent_runtime import (
    ArtifactStore,
    AsyncJobManager,
    AuditQueryPort,
    CheckpointArchiver,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    ConversationAdminPort,
    ConversationRecord,
    EvolveRunRecord,
    EvolveRunStore,
    EvolveStage,
    RuntimeRoutingPolicy,
    TaskLedgerPort,
    TurnLifecycleCoordinator,
)

from tidaltolabs.agent_runtime_fastapi._helpers import domain_error_boundary
from tidaltolabs.agent_runtime_fastapi.handlers import AgentRuntimeHandlers
from tidaltolabs.agent_runtime_fastapi.schemas import (
    ActiveRunResponse,
    CancelResponse,
    CapabilitiesResponse,
    CheckpointReviewBody,
    CheckpointReviewResponse,
    ConversationDetailResponse,
    CreateConversationBody,
    DeleteResponse,
    HitlResolutionBody,
    StartTurnBody,
    StartTurnResponse,
    UpdateConversationBody,
    UpdateRoutingBody,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RequestUser:
    """宿主认证中间件解析出的当前请求主体信息。"""

    user_id: str | int
    username: str = "anonymous"
    principal: Any = None


UserResolver = Callable[[Request], RequestUser | Awaitable[RequestUser]]
ResponseWrapper = Callable[[Any], Any | Awaitable[Any]]


def _default_user_resolver(_request: Request) -> RequestUser:
    return RequestUser(user_id="anonymous", username="anonymous")


def create_fastapi_router(
    coordinator: TurnLifecycleCoordinator,
    *,
    user_resolver: UserResolver | None = None,
    auth_dependency: Any | None = None,
    response_wrapper: ResponseWrapper | None = None,
    handlers: AgentRuntimeHandlers | None = None,
    prefix: str = "",
    allow_anonymous: bool = False,
    conversations: ConversationAdminPort | None = None,
    task_ledger: TaskLedgerPort | None = None,
    artifacts: ArtifactStore | None = None,
    audits: AuditQueryPort | None = None,
    jobs: AsyncJobManager | None = None,
    checkpoint_store: CheckpointStore | None = None,
    evolve_run_store: EvolveRunStore | None = None,
    checkpoint_archiver: CheckpointArchiver | None = None,
    admin_auth_dependency: Any | None = None,
    archive_base_dir: Path | str | None = None,
    include_runs: bool | None = None,
    include_capabilities: bool = True,
    include_conversations: bool | None = None,
    include_hitl: bool | None = None,
    include_audits: bool | None = None,
    include_tasks: bool | None = None,
    include_artifacts: bool | None = None,
    include_evolve_admin: bool = False,
) -> APIRouter:
    """创建与 `@tidaltolabs/agent-client` 对齐的 REST / SSE FastAPI 路由器（兼容 1.1.0 并支持渐进解耦）。"""
    if user_resolver is not None and auth_dependency is not None:
        raise ValueError("user_resolver 与 auth_dependency 互斥，请仅传入其一。")

    if auth_dependency is not None:
        user_dep: Any = auth_dependency if isinstance(auth_dependency, DependsParam) else Depends(auth_dependency)
    else:
        if user_resolver is None:
            if not allow_anonymous:
                raise ValueError(
                    "未配置 user_resolver/auth_dependency 且禁用了匿名回退（allow_anonymous=False），拒绝启动。"
                )
            logger.warning(
                "create_fastapi_router 未配置 user_resolver/auth_dependency，"
                "将回退为 anonymous 用户；生产环境请注入认证。"
            )
        resolver = user_resolver or _default_user_resolver

        async def _current_user(request: Request) -> RequestUser:
            # P2-3：将 user_resolver 纳入统一领域异常边界，防止认证异常退化为裸 500
            async with domain_error_boundary():
                resolved = resolver(request)
                return await resolved if inspect.isawaitable(resolved) else resolved

        user_dep = Depends(_current_user)

    if handlers is not None:
        if any(
            p is not None
            for p in (
                conversations,
                task_ledger,
                artifacts,
                audits,
                jobs,
                checkpoint_store,
                evolve_run_store,
                checkpoint_archiver,
                archive_base_dir,
            )
        ):
            raise ValueError(
                "传入预构建 handlers 时，禁止同时传入端口入参。"
            )
        # P1-8：预构建 handlers 与 router include_* 开关必须一致，并以 handlers.include_* 为唯一事实源
        mismatches = [
            name
            for name, passed, actual in (
                ("include_runs", include_runs, handlers.include_runs),
                ("include_conversations", include_conversations, handlers.include_conversations),
                ("include_hitl", include_hitl, handlers.include_hitl),
                ("include_audits", include_audits, handlers.include_audits),
                ("include_tasks", include_tasks, handlers.include_tasks),
                ("include_artifacts", include_artifacts, handlers.include_artifacts),
            )
            if passed is not None and bool(passed) != bool(actual)
        ]
        if mismatches:
            raise ValueError(f"传入预构建 handlers 时，子路由开关与 handlers 不一致: {mismatches}")
        h = handlers
    else:
        h = AgentRuntimeHandlers(
            coordinator,
            conversations=conversations,
            task_ledger=task_ledger,
            artifacts=artifacts,
            audits=audits,
            jobs=jobs,
            checkpoint_store=checkpoint_store,
            evolve_run_store=evolve_run_store,
            checkpoint_archiver=checkpoint_archiver,
            archive_base_dir=archive_base_dir,
            include_runs=True if include_runs is None else include_runs,
            include_conversations=True if include_conversations is None else include_conversations,
            include_hitl=True if include_hitl is None else include_hitl,
            include_audits=True if include_audits is None else include_audits,
            include_tasks=True if include_tasks is None else include_tasks,
            include_artifacts=True if include_artifacts is None else include_artifacts,
            include_evolve_admin=include_evolve_admin,
        )

    eff_runs, eff_conversations = h.include_runs, h.include_conversations
    eff_audits, eff_tasks, eff_artifacts = h.include_audits, h.include_tasks, h.include_artifacts
    eff_evolve_admin = bool(include_evolve_admin or h.include_evolve_admin)
    admin_dep: Any = None
    if eff_evolve_admin:
        # 安全硬门禁 C88/C94：启用管理路由时强制要求独立管理员鉴权依赖，拒绝裸奔启动
        if admin_auth_dependency is None:
            raise ValueError("启用 include_evolve_admin=True 时必须显式传入 admin_auth_dependency。")
        admin_dep = (
            admin_auth_dependency
            if isinstance(admin_auth_dependency, DependsParam)
            else Depends(admin_auth_dependency)
        )

    def _rm(model: Any) -> Any:
        return None if response_wrapper is not None else model

    async def _wrap(result: Any) -> Any:
        if response_wrapper is None or isinstance(result, StreamingResponse):
            return result
        wrapped = response_wrapper(result)
        return await wrapped if inspect.isawaitable(wrapped) else wrapped

    router = APIRouter(prefix=prefix)

    if eff_runs:
        @router.post("/runs", response_model=_rm(StartTurnResponse))
        async def start_turn_endpoint(body: StartTurnBody, user: RequestUser = user_dep) -> Any:
            return await _wrap(await h.start_turn(body, user))

        @router.post("/runs/stream")
        async def stream_turn_direct_endpoint(body: StartTurnBody, user: RequestUser = user_dep) -> StreamingResponse:
            return await h.stream_turn_direct(body, user)

        @router.get("/runs/{run_id}/stream")
        async def stream_run_endpoint(
            run_id: str,
            after_seq: int = Query(default=0, ge=0, alias="afterSeq"),
            last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
            user: RequestUser = user_dep,
        ) -> StreamingResponse:
            return await h.stream_run(run_id, user, after_seq=after_seq, last_event_id=last_event_id)

        @router.post("/runs/{run_id}/cancel", response_model=_rm(CancelResponse))
        async def cancel_run_endpoint(run_id: str, user: RequestUser = user_dep) -> Any:
            return await _wrap(await h.cancel_run(run_id, user))

    if include_capabilities:
        @router.get("/capabilities", response_model=_rm(CapabilitiesResponse))
        async def get_capabilities_endpoint(user: RequestUser = user_dep) -> Any:
            return await _wrap(await h.get_capabilities(user))

    if eff_conversations and h.conversations is not None:
        @router.get("/conversations", response_model=_rm(list[ConversationRecord]))
        async def list_conversations_endpoint(
            mode: str | None = Query(default=None),
            group_name: str | None = Query(default=None, alias="groupName"),
            limit: int = Query(default=50, ge=1, le=200),
            offset: int = Query(default=0, ge=0),
            user: RequestUser = user_dep,
        ) -> Any:
            res = await h.list_conversations(user, mode=mode, group_name=group_name, limit=limit, offset=offset)
            return await _wrap(res)

        @router.post("/conversations", response_model=_rm(ConversationRecord))
        async def create_conversation_endpoint(body: CreateConversationBody, user: RequestUser = user_dep) -> Any:
            return await _wrap(await h.create_conversation(body, user))

        @router.get("/conversations/{conversation_uid}", response_model=_rm(ConversationDetailResponse))
        async def get_conversation_detail_endpoint(
            conversation_uid: str,
            after_seq: int | None = Query(default=None, ge=0, alias="afterSeq"),
            before_seq: int | None = Query(default=None, ge=1, alias="beforeSeq"),
            limit: int = Query(default=100, ge=1, le=500),
            user: RequestUser = user_dep,
        ) -> Any:
            res = await h.get_conversation_detail(
                conversation_uid, user, after_seq=after_seq, before_seq=before_seq, limit=limit
            )
            return await _wrap(res)

        @router.patch("/conversations/{conversation_uid}", response_model=_rm(ConversationRecord))
        async def update_conversation_endpoint(
            conversation_uid: str, body: UpdateConversationBody, user: RequestUser = user_dep
        ) -> Any:
            return await _wrap(await h.update_conversation(conversation_uid, body, user))

        @router.delete("/conversations/{conversation_uid}", response_model=_rm(DeleteResponse))
        async def delete_conversation_endpoint(conversation_uid: str, user: RequestUser = user_dep) -> Any:
            return await _wrap(await h.delete_conversation(conversation_uid, user))

        @router.get("/conversations/{conversation_uid}/active-run", response_model=_rm(ActiveRunResponse))
        async def get_active_run_endpoint(conversation_uid: str, user: RequestUser = user_dep) -> Any:
            return await _wrap(await h.get_active_run(conversation_uid, user))

    if eff_audits and h.audits is not None:
        @router.get("/audits/turns", response_model=_rm(list[TurnAuditRecord]))
        async def list_turn_audits_endpoint(
            conversation_uid: str | None = Query(default=None, alias="conversationUid"),
            mode: str | None = Query(default=None),
            status: str | None = Query(default=None),
            limit: int = Query(default=50, ge=1, le=200),
            offset: int = Query(default=0, ge=0),
            user: RequestUser = user_dep,
        ) -> Any:
            res = await h.list_turn_audits(
                user, conversation_uid=conversation_uid, mode=mode, status=status, limit=limit, offset=offset
            )
            return await _wrap(res)

        @router.get("/audits/tools", response_model=_rm(list[ToolAuditRecord]))
        async def list_tool_audits_endpoint(
            conversation_uid: str | None = Query(default=None, alias="conversationUid"),
            run_id: str | None = Query(default=None, alias="runId"),
            mode: str | None = Query(default=None),
            status: str | None = Query(default=None),
            limit: int = Query(default=50, ge=1, le=200),
            offset: int = Query(default=0, ge=0),
            user: RequestUser = user_dep,
        ) -> Any:
            res = await h.list_tool_audits(
                user, conversation_uid=conversation_uid, run_id=run_id, mode=mode,
                status=status, limit=limit, offset=offset,
            )
            return await _wrap(res)

    if eff_tasks and h.task_ledger is not None:
        @router.get("/tasks", response_model=_rm(list[AsyncTaskRecord]))
        async def list_tasks_endpoint(
            conversation_uid: str | None = Query(default=None, alias="conversationUid"),
            user: RequestUser = user_dep,
        ) -> Any:
            return await _wrap(await h.list_tasks(user, conversation_uid=conversation_uid))

        @router.post("/tasks/{task_uid}/cancel", response_model=_rm(CancelResponse))
        async def cancel_task_endpoint(task_uid: str, user: RequestUser = user_dep) -> Any:
            return await _wrap(await h.cancel_task(task_uid, user))

    if eff_artifacts and h.artifacts is not None:
        @router.get("/artifacts/{artifact_uid}")
        async def download_artifact_endpoint(artifact_uid: str, user: RequestUser = user_dep) -> StreamingResponse:
            return await h.download_artifact(artifact_uid, user)

        if eff_tasks and h.task_ledger is not None:
            @router.get("/tasks/{task_uid}/artifact/download")
            async def download_task_artifact_endpoint(task_uid: str, user: RequestUser = user_dep) -> StreamingResponse:
                return await h.download_task_artifact(task_uid, user)

    if eff_evolve_admin:
        # 5 类管理端点默认关闭，开启后全部强制走独立的 admin_auth_dependency 鉴权
        def _admin_actor_name(admin: Any) -> str | None:
            if admin is None:
                return None
            if isinstance(admin, RequestUser):
                return str(admin.username or admin.user_id)
            if isinstance(admin, str):
                return admin
            try:
                if admin.username:
                    return str(admin.username)
            except AttributeError:
                pass
            try:
                if admin.user_id is not None:
                    return str(admin.user_id)
            except AttributeError:
                pass
            return str(admin)

        @router.get("/checkpoints", response_model=_rm(list[CheckpointRecord]))
        async def list_checkpoints_endpoint(
            runtime_key: str | None = Query(default=None, alias="runtimeKey"),
            tenant_scope: str = Query(default="global", alias="tenantScope"),
            status: Annotated[CheckpointStatus | None, Query()] = None,
            app_version: str | None = Query(default=None, alias="appVersion"),
            limit: int = Query(default=50, ge=1, le=200),
            offset: int = Query(default=0, ge=0),
            _admin: Any = admin_dep,
        ) -> Any:
            res = await h.list_checkpoints(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                status=status,
                app_version=app_version,
                limit=limit,
                offset=offset,
            )
            return await _wrap(res)

        @router.get("/checkpoints/{checkpoint_id}/download")
        async def download_checkpoint_archive_endpoint(
            checkpoint_id: str,
            runtime_key: str | None = Query(default=None, alias="runtimeKey"),
            tenant_scope: str = Query(default="global", alias="tenantScope"),
            _admin: Any = admin_dep,
        ) -> StreamingResponse:
            return await h.download_checkpoint_archive(
                checkpoint_id,
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
            )

        @router.post("/checkpoints/{checkpoint_id}/review", response_model=_rm(CheckpointReviewResponse))
        async def review_checkpoint_endpoint(
            checkpoint_id: str,
            body: CheckpointReviewBody,
            admin: Any = admin_dep,
        ) -> Any:
            res = await h.review_checkpoint(checkpoint_id, body, admin_actor=_admin_actor_name(admin))
            return await _wrap(res)

        @router.get("/routing", response_model=_rm(RuntimeRoutingPolicy))
        async def get_routing_endpoint(
            runtime_key: str | None = Query(default=None, alias="runtimeKey"),
            tenant_scope: str = Query(default="global", alias="tenantScope"),
            _admin: Any = admin_dep,
        ) -> Any:
            return await _wrap(await h.get_routing(runtime_key=runtime_key, tenant_scope=tenant_scope))

        @router.put("/routing", response_model=_rm(RuntimeRoutingPolicy))
        async def update_routing_endpoint(
            body: UpdateRoutingBody,
            admin: Any = admin_dep,
        ) -> Any:
            return await _wrap(await h.update_routing(body, admin_actor=_admin_actor_name(admin)))

        @router.get("/evolve/runs", response_model=_rm(list[EvolveRunRecord]))
        async def list_evolve_runs_endpoint(
            runtime_key: str | None = Query(default=None, alias="runtimeKey"),
            tenant_scope: str | None = Query(default=None, alias="tenantScope"),
            app_version: str | None = Query(default=None, alias="appVersion"),
            stage: Annotated[EvolveStage | None, Query()] = None,
            limit: int = Query(default=50, ge=1, le=200),
            offset: int = Query(default=0, ge=0),
            _admin: Any = admin_dep,
        ) -> Any:
            res = await h.list_evolve_runs(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                app_version=app_version,
                stage=stage,
                limit=limit,
                offset=offset,
            )
            return await _wrap(res)

    return router


__all__ = [
    "AgentRuntimeHandlers",
    "CreateConversationBody",
    "HitlResolutionBody",
    "RequestUser",
    "ResponseWrapper",
    "StartTurnBody",
    "UpdateConversationBody",
    "UserResolver",
    "create_fastapi_router",
]
