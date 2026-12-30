"""独立可挂载的 Evolve / Checkpoint 管理端与 Worker 内部端 FastAPI 路由工厂。"""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Request, Response
from fastapi.params import Depends as DependsParam
from fastapi.responses import StreamingResponse
from pydantic import ValidationError
from tidaltolabs.agent_runtime import (
    DEFAULT_MAX_STATE_BYTES,
    CheckpointArchiver,
    CheckpointArchiveStorage,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    EvolveRunRecord,
    EvolveRunStore,
    EvolveStage,
    EvolveStateStore,
    JobDispatcherPort,
    RuntimeRoutingPolicy,
)

from tidaltolabs.agent_runtime_fastapi._helpers import http_error
from tidaltolabs.agent_runtime_fastapi.evolve_admin_handlers import (
    DEFAULT_INSPECTION_MAX_BYTES,
    HARD_INSPECTION_MAX_BYTES,
    EvolveAdminHandlers,
)
from tidaltolabs.agent_runtime_fastapi.evolve_schemas import (
    CancelEvolveRunResponse,
    CheckpointDetailResponse,
    CheckpointInspectionResponse,
    CheckpointReviewBody,
    CheckpointReviewFeedbackItem,
    CheckpointReviewResponse,
    TriggerEvolveRunBody,
    UpdateRoutingBody,
    WorkerCheckpointRegisterBody,
    WorkerRunEventBody,
)
from tidaltolabs.agent_runtime_fastapi.evolve_state_routers import mount_evolve_state_routes
from tidaltolabs.agent_runtime_fastapi.evolve_worker_handlers import EvolveWorkerHandlers


def _coerce_depends(dep: Any, *, name: str) -> Any:
    if dep is None:
        raise ValueError(f"必须显式传入 {name}（fail-closed 安全门禁，禁止匿名挂载）。")
    return dep if isinstance(dep, DependsParam) else Depends(dep)


def _extract_actor_name(actor: Any) -> str | None:
    if actor is None:
        return None
    if isinstance(actor, str):
        cleaned = actor.strip()
        return cleaned or None
    if isinstance(actor, Mapping):
        for key in ("username", "sub", "user_id", "userId", "id", "name"):
            val = actor.get(key)
            if val is not None and str(val).strip():
                return str(val).strip()
        return None
    for attr in ("username", "sub", "user_id", "id"):
        if attr == "username":
            try:
                val = actor.username
            except AttributeError:
                val = None
        elif attr == "sub":
            try:
                val = actor.sub
            except AttributeError:
                val = None
        elif attr == "user_id":
            try:
                val = actor.user_id
            except AttributeError:
                val = None
        else:
            try:
                val = actor.id
            except AttributeError:
                val = None
        if val is not None and str(val).strip():
            return str(val).strip()
    return str(actor)


_DISPLAY_NAME_KEYS: tuple[str, ...] = ("display_name", "displayName", "full_name", "fullName", "name")


def _extract_actor_display_name(actor: Any) -> str | None:
    """从管理员主体对象或映射中安全提取显示名（严守零 getattr）。"""
    if actor is None or isinstance(actor, str):
        return None
    if isinstance(actor, Mapping):
        for key in _DISPLAY_NAME_KEYS:
            val = actor.get(key)
            if val is not None and str(val).strip():
                return str(val).strip()
        return None
    for attr in _DISPLAY_NAME_KEYS:
        if attr == "display_name":
            try:
                val = actor.display_name
            except AttributeError:
                val = None
        elif attr == "displayName":
            try:
                val = actor.displayName
            except AttributeError:
                val = None
        elif attr == "full_name":
            try:
                val = actor.full_name
            except AttributeError:
                val = None
        elif attr == "fullName":
            try:
                val = actor.fullName
            except AttributeError:
                val = None
        else:
            try:
                val = actor.name
            except AttributeError:
                val = None
        if val is not None and str(val).strip():
            return str(val).strip()
    return None


def _attach_pagination_headers(
    target_response: Response,
    wrapped: Any,
    total: int,
    has_more: bool,
) -> Any:
    """将分页响应头写入实际返回对象（兼容 `response_wrapper` 直接返回 `Response`/`JSONResponse`）。"""
    header_target = wrapped if isinstance(wrapped, Response) else target_response
    header_target.headers["X-Total-Count"] = str(total)
    header_target.headers["X-Has-More"] = "true" if has_more else "false"
    return wrapped


_MAX_METADATA_JSON_BYTES = 1_048_576


async def _read_bounded_body(request: Request, *, max_bytes: int, label: str) -> bytes:
    """对请求体施加 Content-Length 预检与流式累计上限，防止超大载荷 DoS。"""
    raw_len = request.headers.get("content-length")
    if raw_len:
        try:
            declared = int(raw_len)
        except ValueError:
            declared = 0
        if declared > max_bytes:
            raise http_error(413, "ARCHIVE_TOO_LARGE", f"{label} 体积超过上限 {max_bytes} 字节。")
    buf = bytearray()
    async for chunk in request.stream():
        if len(buf) + len(chunk) > max_bytes:
            raise http_error(413, "ARCHIVE_TOO_LARGE", f"{label} 体积超过上限 {max_bytes} 字节。")
        buf.extend(chunk)
    return bytes(buf)


def _make_wrapper(response_wrapper: Callable[[Any], Any] | None) -> tuple[Callable[[Any], Any], Callable[[Any], Any]]:
    def _rm(model: Any) -> Any:
        return None if response_wrapper is not None else model

    async def _wrap(result: Any) -> Any:
        if response_wrapper is None or isinstance(result, StreamingResponse):
            return result
        wrapped = response_wrapper(result)
        return await wrapped if inspect.isawaitable(wrapped) else wrapped

    return _rm, _wrap


def create_evolve_admin_router(
    *,
    checkpoint_store: CheckpointStore | None = None,
    evolve_run_store: EvolveRunStore | None = None,
    admin_auth_dependency: Any,
    default_runtime_key: str | None = None,
    archive_storage: CheckpointArchiveStorage | None = None,
    archive_base_dir: str | Path | None = None,
    checkpoint_archiver: CheckpointArchiver | None = None,
    trigger_evolve_run: Callable[..., Any] | None = None,
    cancel_evolve_run: Callable[..., Any] | None = None,
    job_dispatcher: JobDispatcherPort | None = None,
    current_app_base_commit: str | None = None,
    current_app_version: str | None = None,
    leak_markers: tuple[str, ...] = (),
    admin_display_name_extractor: Callable[[Any], str | None] | None = None,
    response_wrapper: Callable[[Any], Any] | None = None,
    prefix: str = "",
) -> APIRouter:
    """创建独立于 `TurnLifecycleCoordinator` 的 Checkpoint / Evolve 管理端 APIRouter。"""
    admin_dep = _coerce_depends(admin_auth_dependency, name="admin_auth_dependency")
    display_name_fn = admin_display_name_extractor or _extract_actor_display_name
    handlers = EvolveAdminHandlers(
        checkpoint_store=checkpoint_store,
        evolve_run_store=evolve_run_store,
        default_runtime_key=default_runtime_key,
        archive_storage=archive_storage,
        archive_base_dir=archive_base_dir,
        checkpoint_archiver=checkpoint_archiver,
        trigger_evolve_run=trigger_evolve_run,
        cancel_evolve_run=cancel_evolve_run,
        job_dispatcher=job_dispatcher,
        current_app_base_commit=current_app_base_commit,
        current_app_version=current_app_version,
        leak_markers=leak_markers,
    )
    _rm, _wrap = _make_wrapper(response_wrapper)
    router = APIRouter(prefix=prefix)

    @router.get("/checkpoints", response_model=_rm(list[CheckpointRecord]))
    async def list_checkpoints_endpoint(
        response: Response,
        runtime_key: str | None = Query(default=None, alias="runtimeKey"),
        tenant_scope: str | None = Query(default="global", alias="tenantScope"),
        status: Annotated[CheckpointStatus | None, Query()] = None,
        app_version: str | None = Query(default=None, alias="appVersion"),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
        _admin: Any = admin_dep,
    ) -> Any:
        items, total, has_more = await handlers.list_checkpoints_page(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            status=status,
            app_version=app_version,
            limit=limit,
            offset=offset,
        )
        wrapped = await _wrap(items)
        return _attach_pagination_headers(response, wrapped, total, has_more)

    @router.get("/checkpoints/{checkpoint_id}", response_model=_rm(CheckpointDetailResponse))
    async def get_checkpoint_endpoint(
        checkpoint_id: str,
        runtime_key: str | None = Query(default=None, alias="runtimeKey"),
        tenant_scope: str = Query(default="global", alias="tenantScope"),
        _admin: Any = admin_dep,
    ) -> Any:
        res = await handlers.get_checkpoint(checkpoint_id, runtime_key=runtime_key, tenant_scope=tenant_scope)
        return await _wrap(res)

    @router.get("/checkpoints/{checkpoint_id}/inspection", response_model=_rm(CheckpointInspectionResponse))
    async def inspect_checkpoint_endpoint(
        checkpoint_id: str,
        runtime_key: str | None = Query(default=None, alias="runtimeKey"),
        tenant_scope: str = Query(default="global", alias="tenantScope"),
        sections: str | None = Query(default=None),
        max_bytes: int = Query(
            default=DEFAULT_INSPECTION_MAX_BYTES,
            ge=1024,
            le=HARD_INSPECTION_MAX_BYTES,
            alias="maxBytes",
        ),
        _admin: Any = admin_dep,
    ) -> Any:
        res = await handlers.get_checkpoint_inspection(
            checkpoint_id,
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            sections=sections,
            max_bytes=max_bytes,
        )
        return await _wrap(res)

    @router.get("/checkpoints/{checkpoint_id}/download")
    async def download_checkpoint_archive_endpoint(
        checkpoint_id: str,
        runtime_key: str | None = Query(default=None, alias="runtimeKey"),
        tenant_scope: str = Query(default="global", alias="tenantScope"),
        _admin: Any = admin_dep,
    ) -> StreamingResponse:
        return await handlers.download_checkpoint_archive(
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
        res = await handlers.review_checkpoint(
            checkpoint_id,
            body,
            admin_actor=_extract_actor_name(admin),
            admin_display_name=display_name_fn(admin),
        )
        return await _wrap(res)

    @router.get("/routing", response_model=_rm(RuntimeRoutingPolicy))
    async def get_routing_endpoint(
        runtime_key: str | None = Query(default=None, alias="runtimeKey"),
        tenant_scope: str = Query(default="global", alias="tenantScope"),
        _admin: Any = admin_dep,
    ) -> Any:
        return await _wrap(await handlers.get_routing(runtime_key=runtime_key, tenant_scope=tenant_scope))

    @router.put("/routing", response_model=_rm(RuntimeRoutingPolicy))
    async def update_routing_endpoint(
        body: UpdateRoutingBody,
        admin: Any = admin_dep,
    ) -> Any:
        return await _wrap(await handlers.update_routing(body, admin_actor=_extract_actor_name(admin)))

    @router.get("/evolve/runs", response_model=_rm(list[EvolveRunRecord]))
    async def list_evolve_runs_endpoint(
        response: Response,
        runtime_key: str | None = Query(default=None, alias="runtimeKey"),
        tenant_scope: str | None = Query(default=None, alias="tenantScope"),
        app_version: str | None = Query(default=None, alias="appVersion"),
        stage: Annotated[EvolveStage | None, Query()] = None,
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
        _admin: Any = admin_dep,
    ) -> Any:
        items, total, has_more = await handlers.list_evolve_runs_page(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            app_version=app_version,
            stage=stage,
            limit=limit,
            offset=offset,
        )
        wrapped = await _wrap(items)
        return _attach_pagination_headers(response, wrapped, total, has_more)

    @router.post("/evolve/runs")
    async def trigger_evolve_run_endpoint(
        body: TriggerEvolveRunBody,
        admin: Any = admin_dep,
    ) -> Any:
        return await _wrap(await handlers.trigger_evolve_run(body, admin_actor=_extract_actor_name(admin)))

    @router.post("/evolve/runs/{evolve_run_id}/cancel", response_model=_rm(CancelEvolveRunResponse))
    async def cancel_evolve_run_endpoint(
        evolve_run_id: str,
        reason: str | None = Query(default=None),
        admin: Any = admin_dep,
    ) -> Any:
        return await _wrap(
            await handlers.cancel_evolve_run(
                evolve_run_id,
                admin_actor=_extract_actor_name(admin),
                reason=reason,
            )
        )

    return router


def create_evolve_worker_router(
    *,
    checkpoint_store: CheckpointStore,
    evolve_run_store: EvolveRunStore,
    worker_auth_dependency: Any,
    archive_storage: CheckpointArchiveStorage | None = None,
    checkpoint_archiver: CheckpointArchiver | None = None,
    max_upload_bytes: int = 52_428_800,
    evolve_state_store: EvolveStateStore | None = None,
    max_state_bytes: int = DEFAULT_MAX_STATE_BYTES,
    state_leak_markers: Sequence[str] | None = None,
    response_wrapper: Callable[[Any], Any] | None = None,
    prefix: str = "/internal/evolve",
) -> APIRouter:
    """创建强制独立鉴权的 Worker 内部演进上报与回执同步 APIRouter。"""
    worker_dep = _coerce_depends(worker_auth_dependency, name="worker_auth_dependency")
    handlers = EvolveWorkerHandlers(
        checkpoint_store=checkpoint_store,
        evolve_run_store=evolve_run_store,
        archive_storage=archive_storage,
        checkpoint_archiver=checkpoint_archiver,
        max_upload_bytes=max_upload_bytes,
    )
    _rm, _wrap = _make_wrapper(response_wrapper)
    router = APIRouter(prefix=prefix)

    @router.post("/runs", response_model=_rm(EvolveRunRecord))
    async def ingest_run_event_endpoint(
        body: WorkerRunEventBody,
        _worker: Any = worker_dep,
    ) -> Any:
        return await _wrap(await handlers.ingest_run_event(body))

    @router.post("/checkpoints", response_model=_rm(CheckpointRecord))
    async def register_checkpoint_endpoint(
        request: Request,
        response: Response,
        _worker: Any = worker_dep,
    ) -> Any:
        ctype = (request.headers.get("content-type") or "").lower()
        archive_bytes: bytes | None = None
        max_json_bytes = ((max_upload_bytes + 2) // 3) * 4 + _MAX_METADATA_JSON_BYTES
        if ctype.startswith("multipart/form-data"):
            raw_len = request.headers.get("content-length")
            if raw_len:
                try:
                    declared = int(raw_len)
                except ValueError:
                    declared = 0
                if declared > max_upload_bytes + _MAX_METADATA_JSON_BYTES:
                    raise http_error(413, "ARCHIVE_TOO_LARGE", "multipart 请求体超过允许上限。")
            try:
                form = await request.form()
            except AssertionError as exc:
                raise http_error(
                    501,
                    "MULTIPART_NOT_INSTALLED",
                    "当前环境未安装 python-multipart，请安装该依赖或改用 JSON archiveBase64 上传。",
                ) from exc
            raw_payload = form.get("payload") or form.get("metadata")
            if raw_payload is None:
                raise http_error(400, "MISSING_PAYLOAD", "multipart 请求必须包含 payload JSON 字段。")
            try:
                if isinstance(raw_payload, str):
                    if len(raw_payload.encode("utf-8")) > _MAX_METADATA_JSON_BYTES:
                        raise http_error(413, "ARCHIVE_TOO_LARGE", "payload 字段体积超过允许上限。")
                    raw_json = json.loads(raw_payload)
                else:
                    payload_bytes = await raw_payload.read(_MAX_METADATA_JSON_BYTES + 1)
                    if len(payload_bytes) > _MAX_METADATA_JSON_BYTES:
                        raise http_error(413, "ARCHIVE_TOO_LARGE", "payload 字段体积超过允许上限。")
                    raw_json = json.loads(payload_bytes.decode("utf-8"))
                body = WorkerCheckpointRegisterBody.model_validate(raw_json)
            except (ValueError, ValidationError) as exc:
                raise http_error(422, "INVALID_PAYLOAD", f"payload 校验失败: {exc}") from exc
            archive_part = form.get("archive")
            if archive_part is not None and not isinstance(archive_part, str):
                archive_bytes = await archive_part.read(max_upload_bytes + 1)
        else:
            raw_body = await _read_bounded_body(request, max_bytes=max_json_bytes, label="请求体")
            try:
                raw_json = json.loads(raw_body.decode("utf-8"))
                body = WorkerCheckpointRegisterBody.model_validate(raw_json)
            except (ValueError, ValidationError) as exc:
                raise http_error(422, "INVALID_PAYLOAD", f"请求体校验失败: {exc}") from exc

        record, created = await handlers.register_checkpoint(body, archive_bytes=archive_bytes)
        response.status_code = 201 if created else 200
        return await _wrap(record)

    @router.get("/reviews", response_model=_rm(list[CheckpointReviewFeedbackItem]))
    async def list_reviews_endpoint(
        runtime_key: str | None = Query(default=None, alias="runtimeKey"),
        tenant_scope: str | None = Query(default="global", alias="tenantScope"),
        since: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        _worker: Any = worker_dep,
    ) -> Any:
        res = await handlers.list_reviews(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            since=since,
            limit=limit,
        )
        return await _wrap(res)

    if evolve_state_store is not None:
        mount_evolve_state_routes(
            router,
            evolve_state_store=evolve_state_store,
            worker_dep=worker_dep,
            actor_extractor=_extract_actor_name,
            max_state_bytes=max_state_bytes,
            state_leak_markers=state_leak_markers,
        )

    return router


__all__ = [
    "create_evolve_admin_router",
    "create_evolve_worker_router",
]
