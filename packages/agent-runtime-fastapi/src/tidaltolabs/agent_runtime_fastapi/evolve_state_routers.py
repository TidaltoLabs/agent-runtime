"""Harness² Worker 内部演进状态对象 FastAPI 路由挂载模块（C100，默认 fail-closed 不挂载）。"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

from fastapi import APIRouter, Header, Query, Request, Response
from fastapi.responses import JSONResponse
from tidaltolabs.agent_runtime import (
    DEFAULT_MAX_STATE_BYTES,
    EvolveStateConflictError,
    EvolveStateStore,
    effective_max_state_bytes,
    normalize_etag,
    scan_state_leak_markers,
    validate_runtime_key,
    validate_state_namespace,
    validate_tenant_scope,
)

from tidaltolabs.agent_runtime_fastapi._helpers import domain_error_boundary, http_error


async def _read_bounded_state_body(request: Request, *, max_bytes: int) -> bytes:
    """对状态 PUT 请求体施加 `Content-Length` 预检与流式字节上限（超限抛 413 `EVOLVE_STATE_TOO_LARGE`）。"""
    raw_len = request.headers.get("content-length")
    if raw_len:
        try:
            declared = int(raw_len)
        except ValueError:
            declared = 0
        if declared > max_bytes:
            raise http_error(
                413,
                "EVOLVE_STATE_TOO_LARGE",
                f"演进状态体积超过允许上限 {max_bytes} 字节。",
            )
    buf = bytearray()
    async for chunk in request.stream():
        if len(buf) + len(chunk) > max_bytes:
            raise http_error(
                413,
                "EVOLVE_STATE_TOO_LARGE",
                f"演进状态体积超过允许上限 {max_bytes} 字节。",
            )
        buf.extend(chunk)
    return bytes(buf)


def _validate_identifiers(runtime_key: str, tenant_scope: str, namespace: str) -> tuple[str, str, str]:
    """校验 `runtimeKey` / `tenantScope` / `namespace`，任一非法返回 HTTP 422。"""
    try:
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        ns = validate_state_namespace(namespace)
    except ValueError as exc:
        raise http_error(422, "INVALID_STATE_IDENTIFIER", str(exc)) from exc
    return rk, ts, ns


def _has_wildcard_header(raw_header: str | None) -> bool:
    if not raw_header:
        return False
    return any(part.strip() == "*" for part in raw_header.split(","))


def mount_evolve_state_routes(
    router: APIRouter,
    *,
    evolve_state_store: EvolveStateStore,
    worker_dep: Any,
    actor_extractor: Callable[[Any], str | None],
    max_state_bytes: int = DEFAULT_MAX_STATE_BYTES,
    state_leak_markers: Sequence[str] | None = None,
) -> None:
    """在已鉴权的 Worker APIRouter 上挂载 `GET/PUT /state/{namespace}`。"""
    eff_max_bytes = effective_max_state_bytes(max_state_bytes)
    leak_markers: tuple[str, ...] = tuple(m for m in (state_leak_markers or ()) if m)

    @router.get("/state/{namespace}")
    async def get_evolve_state_endpoint(
        namespace: str,
        runtime_key: str = Query(alias="runtimeKey"),
        tenant_scope: str = Query(default="global", alias="tenantScope"),
        _worker: Any = worker_dep,
    ) -> Response:
        async with domain_error_boundary():
            rk, ts, ns = _validate_identifiers(runtime_key, tenant_scope, namespace)
            obj = await evolve_state_store.get_state(rk, ns, tenant_scope=ts)
            if obj is None:
                raise http_error(404, "EVOLVE_STATE_NOT_FOUND", f"演进状态 {ns} 不存在。")
            norm_etag = normalize_etag(obj.etag) or obj.sha256
            headers = {
                "ETag": f'"{norm_etag}"',
                "X-Content-Sha256": obj.sha256,
                "X-Schema-Version": str(obj.schema_version),
                "X-Updated-At": obj.updated_at.isoformat(),
                "X-Content-Type-Options": "nosniff",
            }
            if obj.updated_by:
                headers["X-Updated-By"] = obj.updated_by
            return Response(
                content=obj.payload,
                status_code=200,
                media_type=obj.content_type or "application/json",
                headers=headers,
            )

    @router.put("/state/{namespace}")
    async def put_evolve_state_endpoint(
        namespace: str,
        request: Request,
        runtime_key: str = Query(alias="runtimeKey"),
        tenant_scope: str = Query(default="global", alias="tenantScope"),
        schema_version: int = Query(default=1, ge=1, alias="schemaVersion"),
        if_match: str | None = Header(default=None, alias="If-Match"),
        if_none_match: str | None = Header(default=None, alias="If-None-Match"),
        worker: Any = worker_dep,
    ) -> JSONResponse:
        # 严格顺序：鉴权（Depends 先执行）-> 标识符校验(422) -> 体积检查(413) -> 泄密扫描(422) -> 原子 CAS(412)
        async with domain_error_boundary():
            rk, ts, ns = _validate_identifiers(runtime_key, tenant_scope, namespace)
            payload = await _read_bounded_state_body(request, max_bytes=eff_max_bytes)
            scan_state_leak_markers(payload, leak_markers, namespace=ns)

            create_only = _has_wildcard_header(if_none_match)
            if_match_wildcard = _has_wildcard_header(if_match)
            expected_etag: str | None = None
            if create_only and (if_match is not None and if_match.strip()):
                raise EvolveStateConflictError(
                    "If-None-Match: * 与 If-Match 同时存在，条件冲突。",
                    runtime_key=rk,
                    namespace=ns,
                )
            if if_match_wildcard:
                existing = await evolve_state_store.get_state(rk, ns, tenant_scope=ts)
                if existing is None:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} 不存在，If-Match: * 拒绝写入。",
                        runtime_key=rk,
                        namespace=ns,
                    )
                existed_before = True
                expected_etag = existing.etag
            elif if_match is not None and if_match.strip():
                expected_etag = normalize_etag(if_match)
                existed_before = True
            elif create_only:
                existed_before = False
            else:
                existed_before = (await evolve_state_store.get_state(rk, ns, tenant_scope=ts)) is not None

            raw_ctype = (request.headers.get("content-type") or "application/json").split(";", 1)[0].strip()
            content_type = raw_ctype or "application/json"
            actor = actor_extractor(worker)
            saved = await evolve_state_store.put_state(
                rk,
                ns,
                payload,
                tenant_scope=ts,
                content_type=content_type,
                schema_version=schema_version,
                updated_by=actor,
                expected_etag=expected_etag,
                create_only=create_only,
                max_bytes=eff_max_bytes,
            )
            norm_etag = normalize_etag(saved.etag) or saved.sha256
            created = not existed_before
            return JSONResponse(
                status_code=201 if created else 200,
                content={
                    "runtimeKey": saved.runtime_key,
                    "tenantScope": saved.tenant_scope,
                    "namespace": saved.namespace,
                    "contentType": saved.content_type,
                    "sha256": saved.sha256,
                    "etag": norm_etag,
                    "sizeBytes": saved.size_bytes,
                    "schemaVersion": saved.schema_version,
                    "updatedBy": saved.updated_by,
                    "updatedAt": saved.updated_at.isoformat(),
                    "created": created,
                },
                headers={
                    "ETag": f'"{norm_etag}"',
                    "X-Content-Sha256": saved.sha256,
                    "X-Schema-Version": str(saved.schema_version),
                    "X-Content-Type-Options": "nosniff",
                },
            )


__all__ = ["mount_evolve_state_routes"]
