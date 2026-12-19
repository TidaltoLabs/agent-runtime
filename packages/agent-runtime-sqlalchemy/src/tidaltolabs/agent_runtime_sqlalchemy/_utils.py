"""SQLAlchemy 适配层共享时间、属主归一化与表对象解析工具。"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import Table
from tidaltolabs.agent_runtime.broker.types import utc_now as _utc_now


def _as_utc(value: Any) -> datetime | None:
    """将 datetime 或 ISO 8601 字符串（兼容 Python 3.10 尾随 Z/z）归一化为 UTC aware 时间。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        if raw.endswith(("Z", "z")):
            raw = f"{raw[:-1]}+00:00"
        parsed = datetime.fromisoformat(raw)
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
    return None


def _as_utc_req(value: Any) -> datetime:
    """将输入归一化为 UTC aware 时间；缺失或无法解析时回退为当前 UTC 时间。"""
    return _as_utc(value) or _utc_now()


def _adapt_dt_for_column(
    col: Any,
    dt: datetime | None,
    *,
    naive_utc: bool | None = None,
) -> datetime | None:
    """按目标 SQLAlchemy 列的 `timezone` 声明自动适配 naive / aware UTC 时间。"""
    if dt is None:
        return None
    aware = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    has_tz = bool(getattr(getattr(col, "type", None), "timezone", False))
    use_naive = (not has_tz) if naive_utc is None else bool(naive_utc)
    return aware.replace(tzinfo=None) if use_naive else aware


def _resolve_sa_table(table_or_model: Any) -> Table:
    """从 SQLAlchemy Table 或声明式 ORM 模型类解析底层 Table 对象。"""
    if isinstance(table_or_model, Table):
        return table_or_model
    raw_tbl = getattr(table_or_model, "__table__", None)
    if isinstance(raw_tbl, Table):
        return raw_tbl
    raise TypeError(f"无法从 {table_or_model!r} 解析 SQLAlchemy Table 对象。")


def _normalize_owner_for_write(owner_id: Any) -> Any:
    """写路径属主值归一化：仅将空串/纯空白字符串转为 None，保留整型 0 等有效取值。"""
    if isinstance(owner_id, str) and not owner_id.strip():
        return None
    return owner_id


__all__ = [
    "_adapt_dt_for_column",
    "_as_utc",
    "_as_utc_req",
    "_normalize_owner_for_write",
    "_resolve_sa_table",
    "_utc_now",
]
