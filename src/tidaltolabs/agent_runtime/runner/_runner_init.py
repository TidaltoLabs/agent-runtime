"""TurnRunner 初始化校验与弱引用审计监听器辅助函数。"""

from __future__ import annotations

import contextlib
import math
import weakref
from collections.abc import Awaitable, Callable
from typing import Any

from tidaltolabs.agent_core import AgentContext, AgentRuntimeApp, ToolAuditEvent

from tidaltolabs.agent_runtime.ports import (
    DEFAULT_PAUSED_SIBLING_PLACEHOLDER_EN,
    DEFAULT_PAUSED_SIBLING_PLACEHOLDER_ZH,
)


def _validate_positive_finite(value: float, *, name: str) -> float:
    """校验超时时长必须为有限正数且拒收 bool。"""
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or float(value) <= 0
    ):
        raise ValueError(f"{name} 必须为有限正数: {value!r}")
    return float(value)


def _resolve_paused_sibling_placeholder(app: AgentRuntimeApp, explicit: str | None) -> str:
    """显式配置优先，否则按 `app.prompt_catalog.locale` 自动派生中/英文暂停占位文案（零 getattr）。"""
    if explicit is not None:
        return explicit
    raw_locale: Any = None
    try:
        catalog = app.prompt_catalog
    except AttributeError:
        catalog = None
    if catalog is not None:
        try:
            raw_locale = catalog.locale
        except AttributeError:
            raw_locale = None
    if isinstance(raw_locale, str) and raw_locale.strip().lower().startswith("en"):
        return DEFAULT_PAUSED_SIBLING_PLACEHOLDER_EN
    return DEFAULT_PAUSED_SIBLING_PLACEHOLDER_ZH


def _validate_pairing_port(pairing: Any) -> bool:
    """Fail-Fast 校验 pairing_port 必需方法并探测是否支持批量 `upsert_tool_results`（零 getattr）。"""
    for req_name in ("repair_paused_siblings", "upsert_tool_result"):
        try:
            fn = pairing.repair_paused_siblings if req_name == "repair_paused_siblings" else pairing.upsert_tool_result
        except AttributeError as exc:
            raise TypeError(f"pairing_port 缺少必需方法 {req_name}") from exc
        if not callable(fn):
            raise TypeError(f"pairing_port.{req_name} 必须为可调用对象")
    try:
        batch_fn = pairing.upsert_tool_results
    except AttributeError:
        return False
    return callable(batch_fn)


def _make_weak_audit_listener(
    runner_ref: weakref.ReferenceType[Any],
    *,
    registry: Any,
    key: str,
) -> Callable[[ToolAuditEvent, AgentContext], Awaitable[None]]:
    """构造弱引用工具审计监听器，避免 registry 强引用阻碍 TurnRunner 垃圾回收。"""

    async def _listener(event: ToolAuditEvent, ctx: AgentContext) -> None:
        runner = runner_ref()
        if runner is None:
            with contextlib.suppress(Exception):
                registry.remove_audit_listener(key=key)
            return
        await runner._on_tool_audit_event(event, ctx)

    return _listener


__all__ = [
    "_make_weak_audit_listener",
    "_resolve_paused_sibling_placeholder",
    "_validate_pairing_port",
    "_validate_positive_finite",
]
