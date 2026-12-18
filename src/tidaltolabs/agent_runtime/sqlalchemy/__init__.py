"""可选 SQLAlchemy 兼容懒转发入口（真实实现位于独立包 `tidaltolabs-agent-runtime-sqlalchemy`）。

兼容性冻结策略：
    本转发垫片将在 `1.x` 主版本周期内保持零报错静默兼容（不会在 `1.0` 周期触发破坏性移除）；
    推荐新接入代码直接导入 `tidaltolabs.agent_runtime_sqlalchemy`，本垫片最早于 `2.0.0` 移除。
"""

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
