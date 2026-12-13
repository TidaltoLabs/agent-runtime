"""Agent Runtime 独立 Schema 版本迁移与离线 DDL 导出工具（与宿主业务 Alembic 完全隔离）。"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone

from sqlalchemy import Connection, Engine, and_, delete, func, inspect, select, text, update
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Dialect
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.schema import CreateIndex, CreateTable

from tidaltolabs.agent_runtime.sqlalchemy.tables import (
    AGENT_SCHEMA_LATEST_VERSION,
    AgentTableBundle,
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


def _format_table_name(conn: Connection, table_name: str, schema: str | None) -> str:
    preparer = conn.dialect.identifier_preparer
    if schema:
        return f"{preparer.quote_schema(schema)}.{preparer.quote(table_name)}"
    return preparer.quote(table_name)


def _dedup_task_delivery_messages(conn: Connection, bundle: AgentTableBundle) -> None:
    """升级唯一索引前，按 (conversation_uid, task_uid) 幂等去重，仅保留最小 seq 记录。"""
    msg_tbl = bundle.message
    dup_groups = conn.execute(
        select(
            msg_tbl.c.conversation_uid,
            msg_tbl.c.task_uid,
            func.min(msg_tbl.c.seq).label("keep_seq"),
        )
        .where(msg_tbl.c.task_uid.is_not(None))
        .group_by(msg_tbl.c.conversation_uid, msg_tbl.c.task_uid)
        .having(func.count() > 1)
    ).all()
    for conv_uid, task_uid, keep_seq in dup_groups:
        conn.execute(
            delete(msg_tbl).where(
                and_(
                    msg_tbl.c.conversation_uid == conv_uid,
                    msg_tbl.c.task_uid == task_uid,
                    msg_tbl.c.seq > int(keep_seq),
                )
            )
        )


def _apply_v2_migration(
    conn: Connection,
    *,
    bundle: AgentTableBundle,
    schema: str | None,
) -> None:
    """幂等应用 Schema v2 变更：多租户属主列、Worker 隔离、真 LT 审计列与交付唯一索引。"""
    inspector = inspect(conn)

    # 1. agent_async_task 新增 owner_id / worker_id 及对应索引
    task_tbl = bundle.async_task
    task_cols = {c["name"] for c in inspector.get_columns(task_tbl.name, schema=schema)}
    task_table_sql = _format_table_name(conn, task_tbl.name, schema)
    if "owner_id" not in task_cols:
        conn.execute(text(f"ALTER TABLE {task_table_sql} ADD COLUMN owner_id VARCHAR(128)"))
    if "worker_id" not in task_cols:
        conn.execute(text(f"ALTER TABLE {task_table_sql} ADD COLUMN worker_id VARCHAR(128)"))

    # 从已有会话记录回填历史异步任务缺失的 owner_id，避免升级后列表与取消校验全盘不可见
    conv_tbl = bundle.conversation
    backfill_rows = conn.execute(
        select(task_tbl.c.task_uid, conv_tbl.c.user_id)
        .join(conv_tbl, task_tbl.c.conversation_uid == conv_tbl.c.conversation_uid)
        .where(and_(task_tbl.c.owner_id.is_(None), task_tbl.c.conversation_uid.is_not(None)))
    ).all()
    for t_uid, u_id in backfill_rows:
        conn.execute(
            update(task_tbl).where(task_tbl.c.task_uid == t_uid).values(owner_id=str(u_id))
        )

    task_idxs = {str(ix.get("name") or "") for ix in inspector.get_indexes(task_tbl.name, schema=schema)}
    for idx in sorted(task_tbl.indexes, key=lambda x: str(x.name or "")):
        if str(idx.name or "") not in task_idxs:
            conn.execute(text(str(CreateIndex(idx, if_not_exists=True).compile(dialect=conn.dialect))))

    # 2. agent_scheduled_job 新增 owner_id 联合索引
    sched_tbl = bundle.scheduled_job
    sched_idxs = {str(ix.get("name") or "") for ix in inspector.get_indexes(sched_tbl.name, schema=schema)}
    for idx in sorted(sched_tbl.indexes, key=lambda x: str(x.name or "")):
        if str(idx.name or "") not in sched_idxs:
            conn.execute(text(str(CreateIndex(idx, if_not_exists=True).compile(dialect=conn.dialect))))

    # 3. agent_turn_audit 新增 phase / transition_count 列
    audit_tbl = bundle.turn_audit
    audit_cols = {c["name"] for c in inspector.get_columns(audit_tbl.name, schema=schema)}
    audit_table_sql = _format_table_name(conn, audit_tbl.name, schema)
    if "phase" not in audit_cols:
        conn.execute(text(f"ALTER TABLE {audit_table_sql} ADD COLUMN phase VARCHAR(32)"))
    if "transition_count" not in audit_cols:
        conn.execute(
            text(f"ALTER TABLE {audit_table_sql} ADD COLUMN transition_count INTEGER NOT NULL DEFAULT 0")
        )

    # 4. agent_message 去重后创建部分唯一索引 uq_{prefix}msg_conv_task
    msg_tbl = bundle.message
    msg_idxs = {str(ix.get("name") or "") for ix in inspector.get_indexes(msg_tbl.name, schema=schema)}
    uq_task_idx_name = f"uq_{bundle.table_prefix}msg_conv_task"
    if uq_task_idx_name not in msg_idxs:
        _dedup_task_delivery_messages(conn, bundle)
        for idx in sorted(msg_tbl.indexes, key=lambda x: str(x.name or "")):
            if str(idx.name or "") not in msg_idxs:
                conn.execute(text(str(CreateIndex(idx, if_not_exists=True).compile(dialect=conn.dialect))))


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
                    description="初始化 Agent Runtime 7 张标准化套表（会话/消息/任务/调度/双审计）",
                    applied_at=_utc_now(),
                )
            )
        current_version = 1

    if current_version < 2 and target_version >= 2:
        _apply_v2_migration(conn, bundle=bundle, schema=schema)
        existing_v2 = conn.execute(
            select(bundle.schema_version.c.version).where(bundle.schema_version.c.version == 2)
        ).first()
        if existing_v2 is None:
            conn.execute(
                bundle.schema_version.insert().values(
                    version=2,
                    description="Schema v2：任务属主/节点隔离、交付唯一索引与真 LT 审计状态字段",
                    applied_at=_utc_now(),
                )
            )
        current_version = 2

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
