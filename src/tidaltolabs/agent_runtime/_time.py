"""运行时共享 UTC 时间工具。"""

from __future__ import annotations

from datetime import datetime, timezone


def utc_now() -> datetime:
    """返回当前 UTC 感知时间戳。"""
    return datetime.now(timezone.utc)


__all__ = ["utc_now"]
