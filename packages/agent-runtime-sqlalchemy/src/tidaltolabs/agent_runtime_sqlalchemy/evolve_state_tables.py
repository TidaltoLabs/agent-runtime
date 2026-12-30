"""Agent Runtime 可选第 4 表 `agent_evolve_state` 表元数据工厂（C100，独立于既有 3 表）。"""

from __future__ import annotations

from sqlalchemy import (
    Column,
    DateTime,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    String,
    Table,
)

from tidaltolabs.agent_runtime_sqlalchemy.tables import validate_table_prefix

EVOLVE_STATE_TABLE_SUFFIX: str = "evolve_state"


def build_evolve_state_table(
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    metadata: MetaData | None = None,
) -> Table:
    """构建独立可选第 4 表 `agent_evolve_state`（对齐 A13 §四 DDL，不改动既有 3 表）。"""
    prefix = validate_table_prefix(table_prefix)
    meta = metadata if metadata is not None else MetaData(schema=schema)
    table_schema = schema if schema is not None else meta.schema

    return Table(
        f"{prefix}{EVOLVE_STATE_TABLE_SUFFIX}",
        meta,
        Column("runtime_key", String(128), primary_key=True),
        Column("tenant_scope", String(128), primary_key=True, default="global"),
        Column("namespace", String(64), primary_key=True),
        Column("content_type", String(128), nullable=False, default="application/json"),
        Column("payload", LargeBinary, nullable=False),
        Column("sha256", String(64), nullable=False),
        Column("etag", String(128), nullable=False),
        Column("size_bytes", Integer, nullable=False),
        Column("schema_version", Integer, nullable=False, default=1),
        Column("updated_by", String(128), nullable=True),
        Column("updated_at", DateTime(timezone=True), nullable=False),
        Index(f"ix_{prefix}evolve_state_updated", "updated_at"),
        schema=table_schema,
    )


__all__ = [
    "EVOLVE_STATE_TABLE_SUFFIX",
    "build_evolve_state_table",
]
