"""Agent Runtime 独立 Schema 版本迁移与离线 DDL 导出工具（支持全套或按表裁剪）。"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence

from sqlalchemy import Connection, Engine, inspect, select, text
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Dialect
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.schema import CreateIndex, CreateTable

from tidaltolabs.agent_runtime_sqlalchemy._utils import _utc_now
from tidaltolabs.agent_runtime_sqlalchemy.tables import (
    AGENT_SCHEMA_LATEST_VERSION,
    build_agent_tables,
)


def _advisory_lock_key(table_prefix: str, schema: str | None) -> int:
    """生成 PostgreSQL 64 位有符号事务级咨询锁键。"""
    raw = f"tidaltolabs:agent_schema:{schema or 'default'}:{table_prefix}".encode()
    digest = hashlib.blake2b(raw, digest_size=8).digest()
    val = int.from_bytes(digest, byteorder="big", signed=False)
    return val & 0x7FFF_FFFF_FFFF_FFFF


def _resolve_dialect(dialect_name: str) -> Dialect:
    low = dialect_name.strip().lower()
    if low in {"pg", "postgres", "postgresql"}:
        return postgresql.dialect()  # type: ignore[no-untyped-call]
    if low in {"sqlite", "sqlite3"}:
        return sqlite.dialect()
    if low == "mysql":
        from sqlalchemy.dialects import mysql

        return mysql.dialect()
    raise ValueError(f"不支持的方言名称: {dialect_name!r}，可选: postgresql / sqlite / mysql。")


def _upgrade_on_connection(
    conn: Connection,
    *,
    table_prefix: str,
    schema: str | None,
    target_version: int,
    include: Sequence[str] | None = None,
) -> int:
    if conn.dialect.name == "postgresql":
        lock_id = _advisory_lock_key(table_prefix, schema)
        conn.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": lock_id})

    eff_include: list[str] | None = None
    if include is not None:
        eff_include = list(dict.fromkeys(["schema_version", *include]))

    bundle = build_agent_tables(table_prefix=table_prefix, schema=schema, include=eff_include)
    inspector = inspect(conn)
    version_tbl = bundle.require("schema_version")
    version_table_name = version_tbl.name

    current_version = 0
    if inspector.has_table(version_table_name, schema=schema):
        row = conn.execute(
            select(version_tbl.c.version)
            .order_by(version_tbl.c.version.desc())
            .limit(1)
        ).first()
        if row is not None:
            current_version = int(row[0])

    if target_version < current_version:
        raise ValueError(
            f"Agent Schema 当前版本为 v{current_version}，不支持回退至更低版本 v{target_version}。"
        )
    if target_version == 0:
        return current_version

    if current_version < 1 and target_version >= 1:
        bundle.metadata.create_all(conn, checkfirst=True)
        existing_v1 = conn.execute(
            select(version_tbl.c.version).where(version_tbl.c.version == 1)
        ).first()
        if existing_v1 is None:
            conn.execute(
                version_tbl.insert().values(
                    version=1,
                    description="初始化 Agent Runtime 1.0 标准化套表（支持按需裁剪、租户属主与真 LT 审计）",
                    applied_at=_utc_now(),
                )
            )
        current_version = 1

    # 幂等补齐 1.1.0-rc.1 新增的 turn_audit.reasoning_tokens 列（兼容既有 v1 库且不破版本号契约）
    if bundle.turn_audit is not None and inspector.has_table(bundle.turn_audit.name, schema=schema):
        existing_cols = {c["name"] for c in inspector.get_columns(bundle.turn_audit.name, schema=schema)}
        if "reasoning_tokens" not in existing_cols:
            tbl_ref = conn.dialect.identifier_preparer.format_table(bundle.turn_audit)
            conn.execute(text(f"ALTER TABLE {tbl_ref} ADD COLUMN reasoning_tokens INTEGER NOT NULL DEFAULT 0"))

    return current_version


def upgrade_agent_schema_sync(
    engine_or_conn: Engine | Connection,
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    target_version: int | None = None,
    include: Sequence[str] | None = None,
) -> int:
    """同步升级 Agent Runtime 独立套表至指定版本（支持 `include` 按表裁剪），多进程幂等。"""
    resolved_target = AGENT_SCHEMA_LATEST_VERSION if target_version is None else target_version
    if resolved_target > AGENT_SCHEMA_LATEST_VERSION:
        raise ValueError(
            f"未知的 target_version={resolved_target}，当前最高仅支持 v{AGENT_SCHEMA_LATEST_VERSION}。"
        )
    if isinstance(engine_or_conn, Connection):
        return _upgrade_on_connection(
            engine_or_conn,
            table_prefix=table_prefix,
            schema=schema,
            target_version=resolved_target,
            include=include,
        )
    with engine_or_conn.begin() as conn:
        return _upgrade_on_connection(
            conn,
            table_prefix=table_prefix,
            schema=schema,
            target_version=resolved_target,
            include=include,
        )


async def upgrade_agent_schema(
    async_engine: AsyncEngine,
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    target_version: int | None = None,
    include: Sequence[str] | None = None,
) -> int:
    """异步升级 Agent Runtime 独立套表至指定版本（支持 `include` 按表裁剪）。"""
    resolved_target = AGENT_SCHEMA_LATEST_VERSION if target_version is None else target_version
    if resolved_target > AGENT_SCHEMA_LATEST_VERSION:
        raise ValueError(
            f"未知的 target_version={resolved_target}，当前最高仅支持 v{AGENT_SCHEMA_LATEST_VERSION}。"
        )
    async with async_engine.begin() as async_conn:
        return await async_conn.run_sync(
            lambda sync_conn: _upgrade_on_connection(
                sync_conn,
                table_prefix=table_prefix,
                schema=schema,
                target_version=resolved_target,
                include=include,
            )
        )


async def get_agent_schema_version(
    async_engine: AsyncEngine,
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
) -> int:
    """查询当前数据库中 Agent 套表已应用版本号（未初始化返回 0）。"""
    bundle = build_agent_tables(table_prefix=table_prefix, schema=schema, include=("schema_version",))
    version_tbl = bundle.require("schema_version")

    def _read_version(sync_conn: Connection) -> int:
        inspector = inspect(sync_conn)
        if not inspector.has_table(version_tbl.name, schema=schema):
            return 0
        row = sync_conn.execute(
            select(version_tbl.c.version)
            .order_by(version_tbl.c.version.desc())
            .limit(1)
        ).first()
        return int(row[0]) if row is not None else 0

    async with async_engine.connect() as async_conn:
        return await async_conn.run_sync(_read_version)


def render_agent_schema_sql(
    *,
    dialect_name: str = "postgresql",
    table_prefix: str = "agent_",
    schema: str | None = None,
    include: Sequence[str] | None = None,
) -> str:
    """离线导出 Agent 标准化套表的 DDL 建表 SQL（支持 `include` 仅导出所需子表）。"""
    dialect = _resolve_dialect(dialect_name)
    bundle = build_agent_tables(table_prefix=table_prefix, schema=schema, include=include)
    statements: list[str] = [
        f"-- TidaltoLabs Agent Runtime Schema v{AGENT_SCHEMA_LATEST_VERSION} ({dialect_name})"
    ]
    for table in bundle.all_tables:
        ddl = str(CreateTable(table).compile(dialect=dialect)).strip()
        statements.append(f"{ddl};")
        for idx in sorted(table.indexes, key=lambda item: str(item.name or "")):
            idx_ddl = str(CreateIndex(idx).compile(dialect=dialect)).strip()
            statements.append(f"{idx_ddl};")
    return "\n\n".join(statements) + "\n"


__all__ = [
    "get_agent_schema_version",
    "render_agent_schema_sql",
    "upgrade_agent_schema",
    "upgrade_agent_schema_sync",
]
