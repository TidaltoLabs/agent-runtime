"""可选 FastAPI 兼容懒转发入口（真实实现位于独立包 `tidaltolabs-agent-runtime-fastapi`）。"""

from __future__ import annotations

import importlib
from typing import Any

_TARGET_MODULE = "tidaltolabs.agent_runtime_fastapi"


def _load_target() -> Any:
    try:
        return importlib.import_module(_TARGET_MODULE)
    except ModuleNotFoundError as exc:
        raise ImportError(
            "使用 FastAPI 路由适配器需安装可选扩展包：`tidaltolabs-agent-runtime-fastapi` "
            "（或 `pip install tidaltolabs-agent-runtime[fastapi]`）。"
        ) from exc


def __getattr__(name: str) -> Any:
    mod = _load_target()
    return getattr(mod, name)


def __dir__() -> list[str]:
    mod = _load_target()
    return sorted(dir(mod))
