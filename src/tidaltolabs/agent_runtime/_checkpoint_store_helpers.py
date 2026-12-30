"""Checkpoint 存储与灰度路由默认辅助函数（超管判定、主体属性提取，严守零 `getattr`）。"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from tidaltolabs.agent_runtime.errors import CheckpointConflictError, CheckpointNotFoundError

if TYPE_CHECKING:
    from tidaltolabs.agent_runtime.checkpoint_ports import EvolveRunRecord, EvolveStage

SUPERADMIN_ROLES: frozenset[str] = frozenset({"superadmin", "super_admin"})


def _check_admin_principal_obj(principal: Any) -> bool:
    """检查非 Mapping 主体对象上的显式超管标记（零 getattr）。"""
    try:
        if principal.is_superadmin is True:
            return True
    except AttributeError:
        pass
    try:
        if str(principal.role or "").strip().lower() in SUPERADMIN_ROLES:
            return True
    except AttributeError:
        pass
    try:
        roles = principal.roles
    except AttributeError:
        roles = None
    if isinstance(roles, (list, tuple, set, frozenset)):
        return any(str(r).strip().lower() in SUPERADMIN_ROLES for r in roles)
    return False


def _check_admin_mapping(mapping: Mapping[str, Any]) -> bool:
    """检查 Mapping 上的显式超管标记或角色字段（零 getattr）。"""
    if mapping.get("is_superadmin") is True or mapping.get("isSuperadmin") is True:
        return True
    if str(mapping.get("role") or "").strip().lower() in SUPERADMIN_ROLES:
        return True
    roles = mapping.get("roles")
    if isinstance(roles, (list, tuple, set, frozenset)):
        return any(str(r).strip().lower() in SUPERADMIN_ROLES for r in roles)
    return False


def default_is_superadmin(ctx: Any) -> bool:
    """默认超管判定（Fail-Closed）：仅显式标记 `is_superadmin=True` 或角色为 superadmin/super_admin 时放行。"""
    if ctx is None:
        return False
    if isinstance(ctx, Mapping):
        if _check_admin_mapping(ctx):
            return True
        principal: Any = ctx.get("principal")
    else:
        if _check_admin_principal_obj(ctx):
            return True
        try:
            principal = ctx.principal
        except AttributeError:
            return False

    if principal is None or principal is ctx:
        return False
    if isinstance(principal, Mapping):
        return _check_admin_mapping(principal)
    if isinstance(principal, str):
        return principal.strip().lower() in SUPERADMIN_ROLES
    return _check_admin_principal_obj(principal)


def extract_user_id(ctx: Any) -> str:
    """从请求上下文安全提取 `user_id` 字符串（零 getattr）。"""
    if isinstance(ctx, Mapping):
        return str(ctx.get("user_id") or ctx.get("userId") or "")
    try:
        return str(ctx.user_id or "")
    except AttributeError:
        return ""


def _read_attr_mapping(obj: Any) -> dict[str, Any]:
    """从对象或字典读取 `attributes` 映射（零 getattr）。"""
    if isinstance(obj, Mapping):
        raw = obj.get("attributes")
        return dict(raw) if isinstance(raw, Mapping) else {}
    try:
        raw = obj.attributes
    except AttributeError:
        return {}
    return dict(raw) if isinstance(raw, Mapping) else {}


def extract_user_attributes(ctx: Any) -> dict[str, Any]:
    """从 ctx 与 principal 安全提取用于灰度 `allow_attributes` 匹配的上下文属性字典（零 getattr）。"""
    merged: dict[str, Any] = {}
    if ctx is None:
        return merged

    principal: Any = None
    if isinstance(ctx, Mapping):
        # 顶层标量键先入底表，attributes 子字典覆盖优先级更高
        for k, v in ctx.items():
            if k in ("attributes", "principal"):
                continue
            if isinstance(v, (str, int, float, bool)) or isinstance(v, (list, tuple, set, frozenset)):
                merged[str(k)] = v
        principal = ctx.get("principal")
    else:
        try:
            principal = ctx.principal
        except AttributeError:
            principal = None

    if isinstance(principal, Mapping):
        for k, v in principal.items():
            if k == "attributes":
                continue
            if isinstance(v, (str, int, float, bool)) or isinstance(v, (list, tuple, set, frozenset)):
                merged.setdefault(str(k), v)
        for k, v in _read_attr_mapping(principal).items():
            merged[str(k)] = v
    elif principal is not None:
        for k, v in _read_attr_mapping(principal).items():
            merged[str(k)] = v

    for k, v in _read_attr_mapping(ctx).items():
        merged[str(k)] = v
    return merged


class InMemoryEvolveRunStore:
    """内置零 DB 内存 `EvolveRunStore` 实现（线程/协程安全）。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._runs: dict[str, EvolveRunRecord] = {}

    async def create_run(self, record: EvolveRunRecord) -> EvolveRunRecord:
        async with self._lock:
            if record.evolve_run_id in self._runs:
                raise CheckpointConflictError(
                    f"演进运行 {record.evolve_run_id} 已存在。",
                    runtime_key=record.runtime_key,
                )
            self._runs[record.evolve_run_id] = record
            return record

    async def get_run(self, evolve_run_id: str) -> EvolveRunRecord | None:
        from tidaltolabs.agent_runtime.checkpoint_ports import validate_safe_identifier

        eid = validate_safe_identifier(evolve_run_id, field_name="evolve_run_id")
        async with self._lock:
            return self._runs.get(eid)

    async def update_run(self, record: EvolveRunRecord) -> EvolveRunRecord:
        async with self._lock:
            if record.evolve_run_id not in self._runs:
                raise CheckpointNotFoundError(
                    f"演进运行 {record.evolve_run_id} 不存在。",
                    runtime_key=record.runtime_key,
                )
            self._runs[record.evolve_run_id] = record
            return record

    def _filter_runs_locked(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
    ) -> list[EvolveRunRecord]:
        items = list(self._runs.values())
        if runtime_key is not None:
            items = [r for r in items if r.runtime_key == runtime_key]
        if tenant_scope is not None:
            items = [r for r in items if r.tenant_scope == tenant_scope]
        if app_version is not None:
            items = [r for r in items if r.app_version == app_version]
        if stage is not None:
            items = [r for r in items if r.stage == stage]
        return items

    async def list_runs(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[EvolveRunRecord]:
        async with self._lock:
            items = self._filter_runs_locked(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                app_version=app_version,
                stage=stage,
            )
        items.sort(key=lambda r: (r.started_at, r.evolve_run_id), reverse=True)
        safe_offset = max(0, int(offset))
        safe_limit = max(0, int(limit))
        return items[safe_offset : safe_offset + safe_limit]

    async def count_runs(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
    ) -> int:
        async with self._lock:
            return len(
                self._filter_runs_locked(
                    runtime_key=runtime_key,
                    tenant_scope=tenant_scope,
                    app_version=app_version,
                    stage=stage,
                )
            )


__all__ = [
    "InMemoryEvolveRunStore",
    "SUPERADMIN_ROLES",
    "default_is_superadmin",
    "extract_user_attributes",
    "extract_user_id",
]
