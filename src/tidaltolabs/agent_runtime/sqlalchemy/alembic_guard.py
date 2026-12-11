"""宿主 Alembic 零冲突守卫：避免业务 autogenerate 误删或感知 Agent 标准化套表。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from tidaltolabs.agent_runtime.sqlalchemy.tables import AGENT_TABLE_SUFFIXES, validate_table_prefix

AlembicIncludeObject = Callable[[Any, str | None, str, bool, Any], bool]


def _normalize_table_name(raw_name: str, *, schema: str | None) -> tuple[str | None, str]:
    if "." in raw_name:
        sch, tbl = raw_name.split(".", 1)
        return sch, tbl
    return schema, raw_name


def is_agent_table(
    name: str,
    *,
    table_prefix: str = "agent_",
    match_all_prefixed: bool = True,
) -> bool:
    """判断给定表名是否属于 Agent Runtime 标准化套表命名空间。"""
    prefix = validate_table_prefix(table_prefix)
    _, bare_name = _normalize_table_name(name, schema=None)
    if match_all_prefixed:
        return bare_name.startswith(prefix)
    known = {f"{prefix}{suffix}" for suffix in AGENT_TABLE_SUFFIXES}
    return bare_name in known


def make_alembic_include_object(
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    match_all_prefixed: bool = True,
    chained: AlembicIncludeObject | None = None,
) -> AlembicIncludeObject:
    """构造供宿主工程 `alembic/env.py` 传入 `context.configure(include_object=...)` 的过滤器。

    当业务库与 Agent 套表共享同一数据库时，对 `agent_*` 套表及其索引、唯一约束、列
    一律返回 ``False``，使业务自己的 `alembic_version` 与 `--autogenerate` 对 Agent 套表
    完全无感知，防止两者互相误删表或抢夺迁移历史。
    """
    prefix = validate_table_prefix(table_prefix)

    def _include_object(
        obj: Any,
        name: str | None,
        type_: str,
        reflected: bool,
        compare_to: Any,
    ) -> bool:
        # 1. 表级拦截：仅当表处于目标 schema（或双方均无 schema 过滤）且命中 Agent 表空间时屏蔽
        if type_ == "table" and name:
            obj_schema = getattr(obj, "schema", None)
            sch, bare_name = _normalize_table_name(name, schema=obj_schema)
            if (schema is None or sch == schema) and is_agent_table(
                bare_name,
                table_prefix=prefix,
                match_all_prefixed=match_all_prefixed,
            ):
                return False

        # 2. 附属对象拦截（索引/约束/列等）：父表属于 Agent 套表时一并屏蔽
        parent_table = getattr(obj, "table", None)
        if parent_table is not None:
            parent_name = getattr(parent_table, "name", None)
            parent_schema = getattr(parent_table, "schema", None)
            if isinstance(parent_name, str) and (schema is None or parent_schema == schema):
                if is_agent_table(
                    parent_name,
                    table_prefix=prefix,
                    match_all_prefixed=match_all_prefixed,
                ):
                    return False

        if chained is not None:
            return bool(chained(obj, name, type_, reflected, compare_to))
        return True

    return _include_object


__all__ = [
    "AlembicIncludeObject",
    "is_agent_table",
    "make_alembic_include_object",
]
