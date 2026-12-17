"""宿主业务 Alembic `autogenerate` 零冲突过滤守卫。"""

from __future__ import annotations

from typing import Any, Protocol

from tidaltolabs.agent_runtime_sqlalchemy.tables import AGENT_TABLE_SUFFIXES, validate_table_prefix


class AlembicIncludeObject(Protocol):
    """Alembic `EnvironmentContext.configure(include_object=...)` 回调签名。"""

    def __call__(
        self,
        object_: Any,
        name: str | None,
        type_: str,
        reflected: bool,
        compare_to: Any,
    ) -> bool: ...


def is_agent_table(
    table_name: str | None,
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    object_schema: str | None = None,
) -> bool:
    """判断给定表名（及可选 schema）是否属于 Agent Runtime 独立套表。"""
    if not table_name:
        return False
    prefix = validate_table_prefix(table_prefix)
    if schema is not None and object_schema != schema:
        return False
    return any(table_name == f"{prefix}{suffix}" for suffix in AGENT_TABLE_SUFFIXES)


def make_alembic_include_object(
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    inner: AlembicIncludeObject | None = None,
) -> AlembicIncludeObject:
    """生成供宿主 Alembic `env.py` 使用的 `include_object` 过滤器，防止 `autogenerate` 误删 Agent 套表。"""
    prefix = validate_table_prefix(table_prefix)

    def _include_object(
        object_: Any,
        name: str | None,
        type_: str,
        reflected: bool,
        compare_to: Any,
    ) -> bool:
        obj_schema = getattr(object_, "schema", None)
        if type_ == "table" and is_agent_table(
            name,
            table_prefix=prefix,
            schema=schema,
            object_schema=obj_schema,
        ):
            return False
        if type_ == "index":
            parent_table = getattr(object_, "table", None)
            parent_name = getattr(parent_table, "name", None)
            parent_schema = getattr(parent_table, "schema", None)
            if is_agent_table(
                parent_name,
                table_prefix=prefix,
                schema=schema,
                object_schema=parent_schema,
            ):
                return False
        if inner is not None:
            return inner(object_, name, type_, reflected, compare_to)
        return True

    return _include_object


__all__ = [
    "AlembicIncludeObject",
    "is_agent_table",
    "make_alembic_include_object",
]
