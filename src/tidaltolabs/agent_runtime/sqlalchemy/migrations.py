"""Agent Runtime 独立 Schema 版本迁移与离线 DDL 导出工具（与宿主业务 Alembic 完全隔离）。"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone

from sqlalchemy import Connection, Engine, inspect, select, text
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Dialect
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.schema import CreateIndex, CreateTable

from tidaltolabs.agent_runtime.sqlalchemy.tables import (
    AGENT_SCHEMA_LATEST_VERSION,
    build_agent_tables,
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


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
) -> int:
    if conn.dialect.name == "postgresql":
        lock_id = _advisory_lock_key(table_prefix, schema)
        conn.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": lock_id})

    bundle = build_agent_tables(table_prefix=table_prefix, schema=schema)
    inspector = inspect(conn)
    version_table_name = bundle.schema_version.name

    current_version = 0
    if inspector.has_table(version_table_name, schema=schema):
        row = conn.execute(
            select(bundle.schema_version.c.version)
            .order_by(bundle.schema_version.c.version.desc())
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
            select(bundle.schema_version.c.version).where(bundle.schema_version.c.version == 1)
        ).first()
        if existing_v1 is None:
            conn.execute(
                bundle.schema_version.insert().values(
                    version=1,
                    description="初始化 Agent Runtime 1.0 标准化 7 张套表（含租户属主、交付唯一索引与真 LT 审计字段）",
                    applied_at=_utc_now(),
                )
            )
        current_version = 1

    return current_version


def upgrade_agent_schema_sync(
    engine_or_conn: Engine | Connection,
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    target_version: int | None = None,
) -> int:
    """同步升级 Agent Runtime 独立套表至指定版本（默认最新版本），多进程/多 Pod 并发幂等。"""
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
        )
    with engine_or_conn.begin() as conn:
        return _upgrade_on_connection(
            conn,
            table_prefix=table_prefix,
            schema=schema,
            target_version=resolved_target,
        )


async def upgrade_agent_schema(
    async_engine: AsyncEngine,
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    target_version: int | None = None,
) -> int:
    """异步升级 Agent Runtime 独立套表至指定版本（PostgreSQL 自动附带 pg_advisory_xact_lock）。"""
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
            )
        )


async def get_agent_schema_version(
    async_engine: AsyncEngine,
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
) -> int:
    """查询当前数据库中 Agent 套表已应用版本号（未初始化返回 0）。"""
    bundle = build_agent_tables(table_prefix=table_prefix, schema=schema)

    def _read_version(sync_conn: Connection) -> int:
        inspector = inspect(sync_conn)
        if not inspector.has_table(bundle.schema_version.name, schema=schema):
            return 0
        row = sync_conn.execute(
            select(bundle.schema_version.c.version)
            .order_by(bundle.schema_version.c.version.desc())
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
) -> str:
    """离线导出 Agent 7 张标准化套表的完整 DDL 建表 SQL（供 DBA 评审或脚本手工部署）。"""
    dialect = _resolve_dialect(dialect_name)
    bundle = build_agent_tables(table_prefix=table_prefix, schema=schema)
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
