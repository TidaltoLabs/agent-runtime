"""Checkpoint 存储与灰度路由默认辅助函数（超管判定、主体属性提取，严守零 `getattr`）。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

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


__all__ = [
    "SUPERADMIN_ROLES",
    "default_is_superadmin",
    "extract_user_attributes",
    "extract_user_id",
]
