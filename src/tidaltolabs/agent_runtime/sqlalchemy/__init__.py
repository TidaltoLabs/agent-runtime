"""可选 SQLAlchemy 兼容懒转发入口（真实实现位于独立包 `tidaltolabs-agent-runtime-sqlalchemy`）。"""

from __future__ import annotations

import importlib
from typing import Any

_TARGET_MODULE = "tidaltolabs.agent_runtime_sqlalchemy"


def _load_target() -> Any:
    try:
        return importlib.import_module(_TARGET_MODULE)
    except ModuleNotFoundError as exc:
        raise ImportError(
            "使用 SQLAlchemy 适配与套表需安装可选扩展包：`tidaltolabs-agent-runtime-sqlalchemy` "
            "（或 `pip install tidaltolabs-agent-runtime[sqlalchemy]`）。"
        ) from exc


def __getattr__(name: str) -> Any:
    mod = _load_target()
    return getattr(mod, name)


def __dir__() -> list[str]:
    mod = _load_target()
    return sorted(dir(mod))
