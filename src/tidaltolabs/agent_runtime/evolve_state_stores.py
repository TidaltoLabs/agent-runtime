"""存储无关 `EvolveStateStore` 的内存与对象存储适配器（C100）。

严守 C95 / C100：
- 零 pydantic / sqlalchemy / fastapi / 云 SDK 依赖；
- 严守零动态反射；
- `ObjectStorageEvolveStateAdapter` 直接面向主包 `ObjectStorageBackend` 编程。
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
from datetime import datetime, timezone
from typing import Protocol, runtime_checkable

from tidaltolabs.agent_runtime._time import utc_now
from tidaltolabs.agent_runtime.artifacts.protocol import (
    ObjectStorageBackend,
    validate_object_key,
)
from tidaltolabs.agent_runtime.checkpoint_ports import (
    validate_runtime_key,
    validate_tenant_scope,
)
from tidaltolabs.agent_runtime.evolve_state_ports import (
    DEFAULT_MAX_STATE_BYTES,
    EvolveStateConflictError,
    EvolveStateObject,
    EvolveStateTooLargeError,
    compute_state_sha256_and_etag,
    effective_max_state_bytes,
    parse_strict_expected_etag,
    validate_state_namespace,
)

_ENVELOPE_FORMAT = "evolve_state_v1"


@runtime_checkable
class _ExistsBackend(Protocol):
    """可选的支持元数据存在性探测的对象存储后端协议（避免无条件 PUT 预读 16MiB）。"""

    async def exists(self, key: str) -> object: ...


def _validate_state_key_parts(
    runtime_key: str,
    tenant_scope: str,
    namespace: str,
) -> tuple[str, str, str]:
    """统一校验 `(runtime_key, tenant_scope, namespace)` 三段标识符防路径穿越。"""
    rk = validate_runtime_key(runtime_key)
    ts = validate_tenant_scope(tenant_scope)
    ns = validate_state_namespace(namespace)
    return rk, ts, ns


def _validate_schema_version(schema_version: int) -> int:
    if isinstance(schema_version, bool) or not isinstance(schema_version, int) or schema_version < 1:
        raise ValueError(f"schema_version 必须为 >= 1 的整数: {schema_version!r}")
    return schema_version


def _check_state_size(size_bytes: int, limit: int) -> None:
    if size_bytes > limit:
        raise EvolveStateTooLargeError(
            f"演进状态体积 {size_bytes} 字节超过允许上限 {limit} 字节。",
            size_bytes=size_bytes,
            max_bytes=limit,
        )


def _check_cas_args(
    *,
    runtime_key: str,
    namespace: str,
    expected_etag: str | None,
    create_only: bool,
    require_exists: bool = False,
) -> str | None:
    norm_expected = parse_strict_expected_etag(expected_etag, runtime_key=runtime_key, namespace=namespace)
    if create_only and norm_expected is not None:
        raise ValueError("create_only=True 与 expected_etag 互斥，请仅指定其一。")
    if create_only and require_exists:
        raise ValueError("create_only=True 与 require_exists=True 互斥，请仅指定其一。")
    if require_exists and norm_expected is not None:
        raise ValueError("require_exists=True 与 expected_etag 互斥，请仅指定其一。")
    return norm_expected


def _parse_iso_datetime(raw: str | None) -> datetime:
    if not raw:
        return utc_now()
    cleaned = raw.strip()
    if cleaned.endswith(("Z", "z")):
        cleaned = f"{cleaned[:-1]}+00:00"
    parsed = datetime.fromisoformat(cleaned)
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


class InMemoryEvolveStateStore:
    """带 `asyncio.Lock` 原子 CAS、字节上限与 SHA-256 校验的内存版 `EvolveStateStore`。"""

    def __init__(self, *, max_state_bytes: int = DEFAULT_MAX_STATE_BYTES) -> None:
        self._max_state_bytes = effective_max_state_bytes(max_state_bytes)
        self._lock = asyncio.Lock()
        self._records: dict[tuple[str, str, str], EvolveStateObject] = {}

    async def get_state(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
    ) -> EvolveStateObject | None:
        key = _validate_state_key_parts(runtime_key, tenant_scope, namespace)
        async with self._lock:
            return self._records.get(key)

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
    ) -> tuple[EvolveStateObject, bool]:
        """原子写入并返回 `(状态对象, created)`，避免外层路由预读大载荷。"""
        rk, ts, ns = _validate_state_key_parts(runtime_key, tenant_scope, namespace)
        ver = _validate_schema_version(schema_version)
        norm_expected = _check_cas_args(
            runtime_key=rk,
            namespace=ns,
            expected_etag=expected_etag,
            create_only=create_only,
            require_exists=require_exists,
        )
        raw = bytes(payload)
        limit = min(effective_max_state_bytes(max_bytes), self._max_state_bytes)
        _check_state_size(len(raw), limit)

        sha256, etag = compute_state_sha256_and_etag(raw)
        key = (rk, ts, ns)
        async with self._lock:
            existing = self._records.get(key)
            if create_only and existing is not None:
                raise EvolveStateConflictError(
                    f"演进状态 {ns} 已存在，If-None-Match: * 拒绝覆盖。",
                    runtime_key=rk,
                    namespace=ns,
                    actual_etag=existing.etag,
                )
            if require_exists and existing is None:
                raise EvolveStateConflictError(
                    f"演进状态 {ns} 不存在，If-Match: * 拒绝写入。",
                    runtime_key=rk,
                    namespace=ns,
                    actual_etag=None,
                )
            if norm_expected is not None:
                if existing is None or existing.etag != norm_expected:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} ETag 不匹配，拒绝覆盖写入。",
                        runtime_key=rk,
                        namespace=ns,
                        expected_etag=norm_expected,
                        actual_etag=existing.etag if existing is not None else None,
                    )
            created = existing is None
            obj = EvolveStateObject(
                runtime_key=rk,
                tenant_scope=ts,
                namespace=ns,
                content_type=content_type or "application/json",
                payload=raw,
                sha256=sha256,
                etag=etag,
                size_bytes=len(raw),
                schema_version=ver,
                updated_by=updated_by,
                updated_at=utc_now(),
            )
            self._records[key] = obj
            return obj, created

    async def put_state(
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
    ) -> EvolveStateObject:
        obj, _ = await self.put_state_with_status(
            runtime_key,
            namespace,
            payload,
            tenant_scope=tenant_scope,
            content_type=content_type,
            schema_version=schema_version,
            updated_by=updated_by,
            expected_etag=expected_etag,
            create_only=create_only,
            require_exists=require_exists,
            max_bytes=max_bytes,
        )
        return obj

    async def delete_state(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
        expected_etag: str | None = None,
    ) -> bool:
        rk, ts, ns = _validate_state_key_parts(runtime_key, tenant_scope, namespace)
        norm_expected = parse_strict_expected_etag(expected_etag, runtime_key=rk, namespace=ns)
        key = (rk, ts, ns)
        async with self._lock:
            existing = self._records.get(key)
            if existing is None:
                return False
            if norm_expected is not None and existing.etag != norm_expected:
                raise EvolveStateConflictError(
                    f"演进状态 {ns} ETag 不匹配，拒绝删除。",
                    runtime_key=rk,
                    namespace=ns,
                    expected_etag=norm_expected,
                    actual_etag=existing.etag,
                )
            del self._records[key]
            return True


class ObjectStorageEvolveStateAdapter:
    """基于主包 `ObjectStorageBackend` 的 `EvolveStateStore` 适配器。

    对象键严格限定为 `{prefix}evolve-state/{runtime_key}/{tenant_scope}/{namespace}.json`（全段防穿越）。

    并发边界说明：
        通用 `ObjectStorageBackend` 协议不提供原生原子条件写（`If-Match` / `If-None-Match`）。
        本适配器通过进程内 `asyncio.Lock` 结合读前 ETag 核验保障单进程串行 CAS；
        在多副本并发写入场景下，请结合外部分布式锁、原生条件写对象存储或
        `SqlAlchemyEvolveStateStore` 保障强一致 CAS。
    """

    def __init__(
        self,
        backend: ObjectStorageBackend,
        *,
        prefix: str = "",
        max_state_bytes: int = DEFAULT_MAX_STATE_BYTES,
    ) -> None:
        self._backend = backend
        cleaned = prefix.strip().strip("/")
        self._prefix = f"{validate_object_key(cleaned)}/" if cleaned else ""
        self._max_state_bytes = effective_max_state_bytes(max_state_bytes)
        self._lock = asyncio.Lock()

    def build_object_key(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
    ) -> str:
        """构建并全段校验规范对象键：`{prefix}evolve-state/{runtime_key}/{tenant_scope}/{namespace}.json`。"""
        rk, ts, ns = _validate_state_key_parts(runtime_key, tenant_scope, namespace)
        raw_key = f"{self._prefix}evolve-state/{rk}/{ts}/{ns}.json"
        return validate_object_key(raw_key)

    def _encode_envelope(self, obj: EvolveStateObject) -> bytes:
        envelope = {
            "_format": _ENVELOPE_FORMAT,
            "runtimeKey": obj.runtime_key,
            "tenantScope": obj.tenant_scope,
            "namespace": obj.namespace,
            "contentType": obj.content_type,
            "schemaVersion": obj.schema_version,
            "updatedBy": obj.updated_by,
            "updatedAt": obj.updated_at.isoformat(),
            "sha256": obj.sha256,
            "etag": obj.etag,
            "sizeBytes": obj.size_bytes,
            "payloadBase64": base64.b64encode(obj.payload).decode("ascii"),
        }
        return json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    def _decode_envelope(
        self,
        raw_bytes: bytes,
        *,
        runtime_key: str,
        tenant_scope: str,
        namespace: str,
    ) -> EvolveStateObject:
        try:
            parsed = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            parsed = None
        is_envelope = (
            isinstance(parsed, dict)
            and parsed.get("_format") == _ENVELOPE_FORMAT
            and ("payloadBase64" in parsed or "sha256" in parsed)
        )
        if is_envelope and isinstance(parsed, dict):
            b64_payload = parsed.get("payloadBase64")
            if not isinstance(b64_payload, str):
                raise ValueError("演进状态对象信封缺少合法 payloadBase64 字段。")
            try:
                payload = base64.b64decode(b64_payload, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise ValueError("演进状态对象信封 payloadBase64 解码失败。") from exc
            sha256, computed_etag = compute_state_sha256_and_etag(payload)
            stored_sha = parsed.get("sha256")
            if not isinstance(stored_sha, str) or stored_sha != sha256:
                raise ValueError("演进状态对象存储 SHA-256 校验失败，数据可能已被篡改。")
            if "sizeBytes" in parsed:
                stored_size = parsed["sizeBytes"]
                if isinstance(stored_size, bool) or stored_size != len(payload):
                    raise ValueError("演进状态对象信封 sizeBytes 校验失败。")
            for key_name, expected_val in (
                ("runtimeKey", runtime_key),
                ("tenantScope", tenant_scope),
                ("namespace", namespace),
            ):
                if key_name in parsed and str(parsed[key_name]) != expected_val:
                    raise ValueError(f"演进状态对象信封 {key_name} 与目标键不匹配。")
            stored_ver = parsed.get("schemaVersion", 1)
            ver = _validate_schema_version(stored_ver)
            raw_updated_by = parsed.get("updatedBy")
            # 严禁采信信封内可能被篡改的 etag 字段，始终使用由真实载荷重算的 computed_etag
            return EvolveStateObject(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                namespace=namespace,
                content_type=str(parsed.get("contentType") or "application/json"),
                payload=payload,
                sha256=sha256,
                etag=computed_etag,
                size_bytes=len(payload),
                schema_version=ver,
                updated_by=str(raw_updated_by) if raw_updated_by is not None else None,
                updated_at=_parse_iso_datetime(str(parsed.get("updatedAt") or "")),
            )
        # 兼容读取外部直接写入的裸 JSON/字节对象（含偶然携带 "_format": "evolve_state_v1" 的裸对象）
        sha256, etag = compute_state_sha256_and_etag(raw_bytes)
        return EvolveStateObject(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            namespace=namespace,
            content_type="application/json",
            payload=bytes(raw_bytes),
            sha256=sha256,
            etag=etag,
            size_bytes=len(raw_bytes),
            schema_version=1,
            updated_by=None,
            updated_at=utc_now(),
        )

    async def _read_unlocked(
        self,
        runtime_key: str,
        tenant_scope: str,
        namespace: str,
        object_key: str,
    ) -> EvolveStateObject | None:
        try:
            raw_bytes = await self._backend.get_bytes(object_key)
        except (FileNotFoundError, KeyError):
            return None
        return self._decode_envelope(
            bytes(raw_bytes),
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            namespace=namespace,
        )

    async def get_state(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
    ) -> EvolveStateObject | None:
        rk, ts, ns = _validate_state_key_parts(runtime_key, tenant_scope, namespace)
        obj_key = self.build_object_key(rk, ns, tenant_scope=ts)
        return await self._read_unlocked(rk, ts, ns, obj_key)

    async def _exists_unlocked(self, object_key: str) -> bool:
        if isinstance(self._backend, _ExistsBackend):
            return bool(await self._backend.exists(object_key))
        try:
            await self._backend.get_bytes(object_key)
        except (FileNotFoundError, KeyError):
            return False
        return True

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
    ) -> tuple[EvolveStateObject, bool]:
        """写入并返回 `(状态对象, created)`；后端支持 `exists` 时免预读载荷。"""
        rk, ts, ns = _validate_state_key_parts(runtime_key, tenant_scope, namespace)
        ver = _validate_schema_version(schema_version)
        norm_expected = _check_cas_args(
            runtime_key=rk,
            namespace=ns,
            expected_etag=expected_etag,
            create_only=create_only,
            require_exists=require_exists,
        )
        raw = bytes(payload)
        limit = min(effective_max_state_bytes(max_bytes), self._max_state_bytes)
        _check_state_size(len(raw), limit)

        obj_key = self.build_object_key(rk, ns, tenant_scope=ts)
        sha256, etag = compute_state_sha256_and_etag(raw)
        async with self._lock:
            created = False
            if create_only or norm_expected is not None:
                existing = await self._read_unlocked(rk, ts, ns, obj_key)
                if create_only and existing is not None:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} 已存在，If-None-Match: * 拒绝覆盖。",
                        runtime_key=rk,
                        namespace=ns,
                        actual_etag=existing.etag,
                    )
                if norm_expected is not None and (existing is None or existing.etag != norm_expected):
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} ETag 不匹配，拒绝覆盖写入。",
                        runtime_key=rk,
                        namespace=ns,
                        expected_etag=norm_expected,
                        actual_etag=existing.etag if existing is not None else None,
                    )
                created = existing is None
            elif require_exists:
                if not await self._exists_unlocked(obj_key):
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} 不存在，If-Match: * 拒绝写入。",
                        runtime_key=rk,
                        namespace=ns,
                        actual_etag=None,
                    )
                created = False
            else:
                created = not await self._exists_unlocked(obj_key)
            obj = EvolveStateObject(
                runtime_key=rk,
                tenant_scope=ts,
                namespace=ns,
                content_type=content_type or "application/json",
                payload=raw,
                sha256=sha256,
                etag=etag,
                size_bytes=len(raw),
                schema_version=ver,
                updated_by=updated_by,
                updated_at=utc_now(),
            )
            encoded = self._encode_envelope(obj)
            await self._backend.put_bytes(obj_key, encoded, content_type="application/json")
            return obj, created

    async def put_state(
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
    ) -> EvolveStateObject:
        obj, _ = await self.put_state_with_status(
            runtime_key,
            namespace,
            payload,
            tenant_scope=tenant_scope,
            content_type=content_type,
            schema_version=schema_version,
            updated_by=updated_by,
            expected_etag=expected_etag,
            create_only=create_only,
            require_exists=require_exists,
            max_bytes=max_bytes,
        )
        return obj

    async def delete_state(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
        expected_etag: str | None = None,
    ) -> bool:
        rk, ts, ns = _validate_state_key_parts(runtime_key, tenant_scope, namespace)
        norm_expected = parse_strict_expected_etag(expected_etag, runtime_key=rk, namespace=ns)
        obj_key = self.build_object_key(rk, ns, tenant_scope=ts)
        async with self._lock:
            if norm_expected is not None:
                existing = await self._read_unlocked(rk, ts, ns, obj_key)
                if existing is None:
                    return False
                if existing.etag != norm_expected:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} ETag 不匹配，拒绝删除。",
                        runtime_key=rk,
                        namespace=ns,
                        expected_etag=norm_expected,
                        actual_etag=existing.etag,
                    )
            return bool(await self._backend.delete_object(obj_key))


__all__ = [
    "InMemoryEvolveStateStore",
    "ObjectStorageEvolveStateAdapter",
]
