"""Harness² Worker 内部演进状态对象 FastAPI 路由挂载模块（C100，默认 fail-closed 不挂载）。"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Sequence
from typing import Any, Protocol, runtime_checkable

from fastapi import APIRouter, Header, Query, Request, Response
from fastapi.responses import JSONResponse
from tidaltolabs.agent_runtime import (
    DEFAULT_MAX_STATE_BYTES,
    EvolveStateConflictError,
    EvolveStateObject,
    EvolveStateStore,
    effective_max_state_bytes,
    normalize_etag,
    parse_if_none_match,
    parse_strict_if_match,
    scan_state_leak_markers,
    validate_runtime_key,
    validate_state_namespace,
    validate_tenant_scope,
)

from tidaltolabs.agent_runtime_fastapi._helpers import domain_error_boundary, http_error

_MAX_CONTENT_TYPE_LENGTH = 128


@runtime_checkable
class _PutWithStatusStore(Protocol):
    """支持原子返回 `(EvolveStateObject, created)` 的扩展存储协议。"""

    async def put_state_with_status(
        self,
        runtime_key: str,
        namespace: str,
        payload: bytes,
        *,
        tenant_scope: str = "global",
        content_type: str = "application/json",
        schema_version: int = 1,
        updated_by: str | None = None,
        expected_etag: str | None = None,
        create_only: bool = False,
        require_exists: bool = False,
        max_bytes: int = DEFAULT_MAX_STATE_BYTES,
    ) -> tuple[EvolveStateObject, bool]: ...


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


def _is_safe_header_value(value: str) -> bool:
    """校验 HTTP 响应头值不包含 CR/LF/控制字符且可编码为 latin-1。"""
    if not value or any(ord(ch) < 0x20 or ord(ch) == 0x7F or 0x80 <= ord(ch) <= 0x9F for ch in value):
        return False
    try:
        value.encode("latin-1")
    except UnicodeEncodeError:
        return False
    return True


def _validate_content_type_header(raw_header: str | None) -> str:
    """提取并校验 `Content-Type`（长度 <= 128 且不含控制字符，超限/非法返回 422）。"""
    raw_ctype = (raw_header or "application/json").split(";", 1)[0].strip()
    content_type = raw_ctype or "application/json"
    if len(content_type) > _MAX_CONTENT_TYPE_LENGTH or any(
        ord(ch) < 0x20 or ord(ch) == 0x7F or 0x80 <= ord(ch) <= 0x9F for ch in content_type
    ):
        raise http_error(422, "INVALID_CONTENT_TYPE", "Content-Type 长度超过 128 或包含非法控制字符。")
    return content_type


def _put_supports_require_exists(store: EvolveStateStore) -> bool:
    sig_params = inspect.signature(store.put_state).parameters
    return "require_exists" in sig_params or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in sig_params.values()
    )


def mount_evolve_state_routes(
    router: APIRouter,
    *,
    evolve_state_store: EvolveStateStore,
    worker_dep: Any,
    actor_extractor: Callable[[Any], str | None],
    max_state_bytes: int = DEFAULT_MAX_STATE_BYTES,
    state_leak_markers: Sequence[str] | None = None,
) -> None:
    """在已鉴权的 Worker APIRouter 上挂载 `GET/PUT/DELETE /state/{namespace}`。"""
    eff_max_bytes = effective_max_state_bytes(max_state_bytes)
    leak_markers: tuple[str, ...] = tuple(m for m in (state_leak_markers or ()) if m)
    supports_require_exists = _put_supports_require_exists(evolve_state_store)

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
            if obj.updated_by and _is_safe_header_value(obj.updated_by):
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
        # 严格顺序：鉴权 -> 标识符/Content-Type 校验(422) -> 体积检查(413) -> 泄密扫描(422) -> 原子 CAS(412)
        async with domain_error_boundary():
            rk, ts, ns = _validate_identifiers(runtime_key, tenant_scope, namespace)
            content_type = _validate_content_type_header(request.headers.get("content-type"))
            payload = await _read_bounded_state_body(request, max_bytes=eff_max_bytes)
            scan_state_leak_markers(payload, leak_markers, namespace=ns)

            if_match_cond = parse_strict_if_match(if_match, runtime_key=rk, namespace=ns)
            if_none_match_cond = parse_if_none_match(if_none_match, runtime_key=rk, namespace=ns)
            if if_none_match_cond is not None and if_none_match_cond.wildcard and if_match_cond is not None:
                raise EvolveStateConflictError(
                    "If-None-Match: * 与 If-Match 同时存在，条件冲突。",
                    runtime_key=rk,
                    namespace=ns,
                )

            actor = actor_extractor(worker)
            created: bool
            saved: EvolveStateObject
            if if_none_match_cond is not None and if_none_match_cond.wildcard:
                saved = await evolve_state_store.put_state(
                    rk,
                    ns,
                    payload,
                    tenant_scope=ts,
                    content_type=content_type,
                    schema_version=schema_version,
                    updated_by=actor,
                    create_only=True,
                    max_bytes=eff_max_bytes,
                )
                created = True
            elif if_none_match_cond is not None:
                existing = await evolve_state_store.get_state(rk, ns, tenant_scope=ts)
                if existing is not None:
                    cur_etag = normalize_etag(existing.etag) or existing.sha256
                    if cur_etag in if_none_match_cond.etags:
                        raise EvolveStateConflictError(
                            f"演进状态 {ns} 命中 If-None-Match，拒绝覆盖。",
                            runtime_key=rk,
                            namespace=ns,
                            actual_etag=existing.etag,
                        )
                    if (
                        if_match_cond is not None
                        and not if_match_cond.wildcard
                        and cur_etag not in if_match_cond.etags
                    ):
                        raise EvolveStateConflictError(
                            f"演进状态 {ns} 不满足 If-Match 条件，拒绝覆盖。",
                            runtime_key=rk,
                            namespace=ns,
                            actual_etag=existing.etag,
                        )
                    saved = await evolve_state_store.put_state(
                        rk,
                        ns,
                        payload,
                        tenant_scope=ts,
                        content_type=content_type,
                        schema_version=schema_version,
                        updated_by=actor,
                        expected_etag=existing.etag,
                        max_bytes=eff_max_bytes,
                    )
                    created = False
                else:
                    if if_match_cond is not None:
                        raise EvolveStateConflictError(
                            f"演进状态 {ns} 不存在，If-Match 条件失败。",
                            runtime_key=rk,
                            namespace=ns,
                        )
                    saved = await evolve_state_store.put_state(
                        rk,
                        ns,
                        payload,
                        tenant_scope=ts,
                        content_type=content_type,
                        schema_version=schema_version,
                        updated_by=actor,
                        create_only=True,
                        max_bytes=eff_max_bytes,
                    )
                    created = True
            elif if_match_cond is not None and if_match_cond.wildcard:
                if supports_require_exists:
                    saved = await evolve_state_store.put_state(
                        rk,
                        ns,
                        payload,
                        tenant_scope=ts,
                        content_type=content_type,
                        schema_version=schema_version,
                        updated_by=actor,
                        require_exists=True,
                        max_bytes=eff_max_bytes,
                    )
                else:
                    existing = await evolve_state_store.get_state(rk, ns, tenant_scope=ts)
                    if existing is None:
                        raise EvolveStateConflictError(
                            f"演进状态 {ns} 不存在，If-Match: * 拒绝写入。",
                            runtime_key=rk,
                            namespace=ns,
                        )
                    saved = await evolve_state_store.put_state(
                        rk,
                        ns,
                        payload,
                        tenant_scope=ts,
                        content_type=content_type,
                        schema_version=schema_version,
                        updated_by=actor,
                        expected_etag=existing.etag,
                        max_bytes=eff_max_bytes,
                    )
                created = False
            elif if_match_cond is not None and len(if_match_cond.etags) == 1:
                saved = await evolve_state_store.put_state(
                    rk,
                    ns,
                    payload,
                    tenant_scope=ts,
                    content_type=content_type,
                    schema_version=schema_version,
                    updated_by=actor,
                    expected_etag=if_match_cond.etags[0],
                    max_bytes=eff_max_bytes,
                )
                created = False
            elif if_match_cond is not None:
                existing = await evolve_state_store.get_state(rk, ns, tenant_scope=ts)
                if existing is None or (normalize_etag(existing.etag) or existing.sha256) not in if_match_cond.etags:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} ETag 不匹配，拒绝覆盖写入。",
                        runtime_key=rk,
                        namespace=ns,
                        actual_etag=existing.etag if existing is not None else None,
                    )
                saved = await evolve_state_store.put_state(
                    rk,
                    ns,
                    payload,
                    tenant_scope=ts,
                    content_type=content_type,
                    schema_version=schema_version,
                    updated_by=actor,
                    expected_etag=existing.etag,
                    max_bytes=eff_max_bytes,
                )
                created = False
            elif isinstance(evolve_state_store, _PutWithStatusStore):
                saved, created = await evolve_state_store.put_state_with_status(
                    rk,
                    ns,
                    payload,
                    tenant_scope=ts,
                    content_type=content_type,
                    schema_version=schema_version,
                    updated_by=actor,
                    max_bytes=eff_max_bytes,
                )
            else:
                existed_before = (await evolve_state_store.get_state(rk, ns, tenant_scope=ts)) is not None
                saved = await evolve_state_store.put_state(
                    rk,
                    ns,
                    payload,
                    tenant_scope=ts,
                    content_type=content_type,
                    schema_version=schema_version,
                    updated_by=actor,
                    max_bytes=eff_max_bytes,
                )
                created = not existed_before

            norm_etag = normalize_etag(saved.etag) or saved.sha256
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

    @router.delete("/state/{namespace}")
    async def delete_evolve_state_endpoint(
        namespace: str,
        runtime_key: str = Query(alias="runtimeKey"),
        tenant_scope: str = Query(default="global", alias="tenantScope"),
        if_match: str | None = Header(default=None, alias="If-Match"),
        _worker: Any = worker_dep,
    ) -> JSONResponse:
        async with domain_error_boundary():
            rk, ts, ns = _validate_identifiers(runtime_key, tenant_scope, namespace)
            if_match_cond = parse_strict_if_match(if_match, runtime_key=rk, namespace=ns)
            if if_match_cond is None:
                deleted = await evolve_state_store.delete_state(rk, ns, tenant_scope=ts)
                if not deleted:
                    raise http_error(404, "EVOLVE_STATE_NOT_FOUND", f"演进状态 {ns} 不存在。")
            elif if_match_cond.wildcard:
                deleted = await evolve_state_store.delete_state(rk, ns, tenant_scope=ts)
                if not deleted:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} 不存在，If-Match: * 拒绝删除。",
                        runtime_key=rk,
                        namespace=ns,
                    )
            elif len(if_match_cond.etags) == 1:
                deleted = await evolve_state_store.delete_state(
                    rk,
                    ns,
                    tenant_scope=ts,
                    expected_etag=if_match_cond.etags[0],
                )
                if not deleted:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} 不存在，If-Match 条件失败。",
                        runtime_key=rk,
                        namespace=ns,
                        expected_etag=if_match_cond.etags[0],
                    )
            else:
                existing = await evolve_state_store.get_state(rk, ns, tenant_scope=ts)
                if existing is None or (normalize_etag(existing.etag) or existing.sha256) not in if_match_cond.etags:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} ETag 不匹配，拒绝删除。",
                        runtime_key=rk,
                        namespace=ns,
                        actual_etag=existing.etag if existing is not None else None,
                    )
                deleted = await evolve_state_store.delete_state(
                    rk,
                    ns,
                    tenant_scope=ts,
                    expected_etag=existing.etag,
                )
                if not deleted:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} 已并发删除，If-Match 条件失败。",
                        runtime_key=rk,
                        namespace=ns,
                    )
            return JSONResponse(
                status_code=200,
                content={
                    "deleted": True,
                    "runtimeKey": rk,
                    "tenantScope": ts,
                    "namespace": ns,
                },
                headers={"X-Content-Type-Options": "nosniff"},
            )


__all__ = ["mount_evolve_state_routes"]
