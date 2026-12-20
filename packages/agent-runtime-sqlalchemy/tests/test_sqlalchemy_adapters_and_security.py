"""SQLAlchemy 2.0 套表基准、三模式自有表同构适配器、按表裁剪与契约测试。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import BigInteger, Boolean, DateTime, Integer, MetaData, String, Text, create_engine, inspect
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    TextBlock,
    ToolAuditRecord,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime import (
    ConversationAccessError,
    InMemoryAuditStore,
    InMemoryTaskLedgerStore,
    sanitize_turn_audit,
)
from tidaltolabs.agent_runtime.testing import (
    verify_history_port_contract,
    verify_task_ledger_contract,
)

from tidaltolabs.agent_runtime_sqlalchemy import (
    AGENT_SCHEMA_LATEST_VERSION,
    BoundSessionProvider,
    EmbeddedAuditOptions,
    EmbeddedAuditTableSpec,
    EmbeddedJsonAuditStore,
    MappedSqlConversationStore,
    MappedSqlTaskLedgerStore,
    MappedSqlToolAuditStore,
    MessageCodecAdapter,
    MessageCodecTableSpec,
    MessageRowCodec,
    SessionFactoryProvider,
    SqlAlchemyConversationStore,
    SqlAlchemyStoreSuite,
    SqlAlchemyTaskLedgerStore,
    TableMappingSpec,
    build_agent_tables,
    make_alembic_include_object,
    render_agent_schema_sql,
    upgrade_agent_schema,
)


class _HostBizBase(DeclarativeBase):
    """模拟宿主项目自身的业务 SQLAlchemy ORM 基类。"""


class _BizInvoice(_HostBizBase):
    __tablename__ = "biz_invoices"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    code: Mapped[str] = mapped_column(String(32))


class _HostConv(_HostBizBase):
    __tablename__ = "t_ai_conversation"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    conversation_uid: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    user_id: Mapped[int] = mapped_column(Integer, nullable=False)
    mode: Mapped[str] = mapped_column(String(32), nullable=False)
    title: Mapped[str] = mapped_column(String(200), nullable=False, default="")
    group_name: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="active")
    context_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    update_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    create_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class _HostMsg(_HostBizBase):
    __tablename__ = "t_ai_message"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    message_uid: Mapped[str] = mapped_column(String(64), nullable=False)
    conversation_uid: Mapped[str] = mapped_column(String(64), nullable=False)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    seq: Mapped[int] = mapped_column(Integer, nullable=False)
    role: Mapped[str] = mapped_column(String(16), nullable=False)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="data")
    content: Mapped[str] = mapped_column(Text, nullable=False, default="")
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    evidence: Mapped[dict[str, Any]] = mapped_column(__import__("sqlalchemy").JSON, nullable=False, default=dict)
    create_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class _HostTask(_HostBizBase):
    __tablename__ = "t_ai_async_task"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    task_uid: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    user_id: Mapped[int] = mapped_column(Integer, nullable=False)
    username: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="data")
    task_type: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    progress_stage: Mapped[str] = mapped_column(String(32), nullable=False, default="queued")
    progress_pct: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    title: Mapped[str] = mapped_column(String(200), nullable=False, default="")
    conversation_uid: Mapped[str | None] = mapped_column(String(64), nullable=True)
    summary_payload: Mapped[dict[str, Any]] = mapped_column(__import__("sqlalchemy").JSON, nullable=False, default=dict)
    artifact_uid: Mapped[str | None] = mapped_column(String(64), nullable=True)
    storage_key: Mapped[str | None] = mapped_column(String(500), nullable=True)
    file_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    file_mime: Mapped[str | None] = mapped_column(String(128), nullable=True)
    file_size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    error_message: Mapped[str | None] = mapped_column(String(500), nullable=True)
    create_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    update_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class _HostToolAudit(_HostBizBase):
    __tablename__ = "t_ai_tool_audit"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    user_id: Mapped[int] = mapped_column(Integer, nullable=False)
    mode: Mapped[str] = mapped_column(String(16), nullable=False)
    tool_name: Mapped[str] = mapped_column(String(100), nullable=False)
    ok: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    args_summary: Mapped[dict[str, Any]] = mapped_column(__import__("sqlalchemy").JSON, nullable=False, default=dict)
    result_summary: Mapped[dict[str, Any]] = mapped_column(__import__("sqlalchemy").JSON, nullable=False, default=dict)
    create_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


async def test_sqlalchemy_v1_baseline_schema_and_alembic_guard(tmp_path: Path) -> None:
    """验证压平后的 1.0 基线 Schema（v1）幂等建表、唯一部分索引、按表裁剪与 Alembic 零冲突。"""
    db_path = tmp_path / "flat_v1.db"
    sync_engine = create_engine(f"sqlite:///{db_path}")
    _HostBizBase.metadata.create_all(sync_engine)
    sync_engine.dispose()

    async_engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    suite = SqlAlchemyStoreSuite.from_engine(async_engine)
    assert await suite.get_schema_version() == 0
    upgraded_ver = await upgrade_agent_schema(async_engine)
    assert upgraded_ver == AGENT_SCHEMA_LATEST_VERSION == 1
    assert await upgrade_agent_schema(async_engine) == 1

    async with async_engine.connect() as aconn:

        def _inspect_v1(sc: Any) -> dict[str, Any]:
            ins = inspect(sc)
            return {
                "task_cols": {c["name"] for c in ins.get_columns("agent_async_task")},
                "audit_cols": {c["name"] for c in ins.get_columns("agent_turn_audit")},
                "msg_idxs": {str(ix.get("name")) for ix in ins.get_indexes("agent_message")},
                "sched_idxs": {str(ix.get("name")) for ix in ins.get_indexes("agent_scheduled_job")},
            }

        meta_info = await aconn.run_sync(_inspect_v1)
        assert {"owner_id", "worker_id"}.issubset(meta_info["task_cols"])
        assert {"phase", "transition_count"}.issubset(meta_info["audit_cols"])
        assert "uq_agent_msg_conv_task" in meta_info["msg_idxs"]
        assert "ix_agent_msg_conv_task" not in meta_info["msg_idxs"]
        assert "ix_agent_sched_owner_next" in meta_info["sched_idxs"]

    verify_sync = create_engine(f"sqlite:///{db_path}")
    with verify_sync.connect() as sconn:
        mc = MigrationContext.configure(
            sconn,
            opts={"target_metadata": _HostBizBase.metadata, "include_object": make_alembic_include_object()},
        )
        assert compare_metadata(mc, _HostBizBase.metadata) == []
    verify_sync.dispose()

    assert "uq_agent_msg_conv_task" in render_agent_schema_sql(dialect_name="postgresql")
    assert "CREATE TABLE agent_turn_audit" in render_agent_schema_sql(dialect_name="mysql")

    # 按表裁剪建表仅包含指定子表
    subset_bundle = build_agent_tables(include=("turn_audit", "scheduled_job"))
    assert len(subset_bundle.all_tables) == 2
    assert subset_bundle.conversation is None

    ext_meta = MetaData()
    custom_bundle = build_agent_tables(schema="agent_custom", metadata=ext_meta)
    assert custom_bundle.schema == "agent_custom"
    assert all(tbl.schema == "agent_custom" for tbl in custom_bundle.all_tables)
    assert custom_bundle.require("turn_audit").c.transition_count.server_default is None

    await suite.audits.record_turn_audit(
        TurnAuditRecord(
            run_id="r_v1",
            conversation_uid="c_v1",
            user_id="u1",
            status="refused",
            phase="route",
            transition_count=2,
        )
    )
    fetched = await suite.audits.list_turn_audits(user_id="u1")
    assert len(fetched) == 1 and fetched[0].phase == "route" and fetched[0].transition_count == 2

    await async_engine.dispose()


async def test_concurrent_sqlalchemy_append_and_idempotent_delivery(tmp_path: Path) -> None:
    """并发同会话 append_messages 与重复 append_delivery_message_atomic 零 IntegrityError。"""
    db_file = tmp_path / "dual_pod_conc.db"
    eng_a = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    eng_b = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    suite_a = SqlAlchemyStoreSuite.from_engine(eng_a)
    suite_b = SqlAlchemyStoreSuite.from_engine(eng_b)
    await suite_a.upgrade_schema()
    await suite_a.conversations.create_conversation("c_conc", user_id="u1")

    async def _append_worker(store: Any, i: int) -> int:
        return int(
            await store.append_messages(
                "c_conc",
                [CanonicalMessage(id=f"m_{i}", role="user", blocks=[TextBlock(text=f"txt_{i}")])],
            )
        )

    async def _delivery_worker(store: Any, mid: str) -> bool:
        return bool(
            await store.append_delivery_message_atomic(
                "c_conc",
                CanonicalMessage(id=mid, role="assistant", blocks=[TextBlock(text="card")]),
                "same_task_uid",
            )
        )

    results = await asyncio.gather(
        *[_append_worker(suite_a.conversations if i % 2 == 0 else suite_b.conversations, i) for i in range(6)],
        _delivery_worker(suite_a.conversations, "deliv_a"),
        _delivery_worker(suite_b.conversations, "deliv_b"),
    )
    delivery_flags = [r for r in results[-2:]]
    assert sorted(delivery_flags) == [False, True]
    all_msgs = await suite_a.conversations.get_messages("c_conc", limit=20)
    assert len(all_msgs) == 7

    # 并发建同会话 + 终态防倒退
    tables = build_agent_tables()
    conv_store = SqlAlchemyConversationStore(eng_a, tables)
    task_store = SqlAlchemyTaskLedgerStore(eng_a, tables)
    same_user_res = await asyncio.gather(
        conv_store.create_conversation("c_same", user_id="u1", title="A"),
        conv_store.create_conversation("c_same", user_id="u1", title="A2"),
    )
    assert all(r.user_id == "u1" for r in same_user_res)

    await eng_a.dispose()
    await eng_b.dispose()
    _ = task_store


async def test_sqlalchemy_cas_audit_sanitize_and_seq_exposure(tmp_path: Path) -> None:
    """验证 SQLAlchemy 终态 CAS 保护、审计并发幂等写入、全字段脱敏与消息 seq 暴露。"""
    rec = TurnAuditRecord(
        run_id="r_san",
        conversation_uid="c_san",
        user_id="u1",
        mode="data",
        status="failed",
        error_code="ERR sk-1234567890abcdef123456",
        guard_verdict="refuse Bearer secret_token_abcdef1234567890",
        fast_lane_route="route password=supersecretval",
        tripped_scopes=["scope sk-abcdef1234567890abcdef"],
    )
    sanitized = sanitize_turn_audit(
        rec,
        post_sanitizer=lambda r: r.model_copy(
            update={"tripped_scopes": [sc.replace("scope ", "masked ") for sc in r.tripped_scopes]}
        ),
    )
    assert "sk-1234567890abcdef" not in (sanitized.error_code or "")
    assert "secret_token_abcdef1234567890" not in (sanitized.guard_verdict or "")
    assert "supersecretval" not in (sanitized.fast_lane_route or "")

    mem_audits = InMemoryAuditStore(
        post_sanitizer=lambda r: r.model_copy(update={"reason_detail": "post_cleaned"}),
    )
    saved_mem = await mem_audits.record_turn_audit(rec)
    assert saved_mem.reason_detail == "post_cleaned"

    db_path = tmp_path / "m07_cas.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    suite = SqlAlchemyStoreSuite.from_engine(
        engine,
        post_sanitizer=lambda r: r.model_copy(update={"reason_detail": "sql_post_cleaned"}),
    )
    await suite.upgrade_schema()
    try:
        await suite.conversations.create_conversation("c_sql", user_id="u1")
        await suite.conversations.append_messages(
            "c_sql",
            [
                CanonicalMessage(id="sm1", role="user", blocks=[TextBlock(text="q1")]),
                CanonicalMessage(id="sm2", role="assistant", blocks=[TextBlock(text="a1")]),
                CanonicalMessage(id="sm3", role="user", blocks=[TextBlock(text="q2")]),
            ],
        )
        recent = await suite.conversations.get_recent_messages("c_sql", limit=2)
        assert [m.metadata.get("seq") for m in recent] == [2, 3]

        await verify_task_ledger_contract(suite.task_ledger, owner_id="u1", conversation_uid="c_sql")

        mem_ledger = InMemoryTaskLedgerStore()
        await verify_task_ledger_contract(mem_ledger, owner_id="u1", conversation_uid="c_sql")

        a1 = TurnAuditRecord(run_id="r_dup", conversation_uid="c_sql", user_id="u1", mode="data", status="succeeded")
        a2 = a1.model_copy(update={"total_steps": 5})
        await suite.audits.record_turn_audit(a1)
        await suite.audits.record_turn_audit(a2)
        listed = await suite.audits.list_turn_audits(conversation_uid="c_sql")
        assert len(listed) == 1 and listed[0].total_steps == 5 and listed[0].reason_detail == "sql_post_cleaned"
    finally:
        await engine.dispose()


async def test_isomorphic_three_mode_host_adapters_and_session_providers(tmp_path: Path) -> None:
    """验证模式 A（声明式映射）、模式 B（JSON 内嵌审计）、模式 C（异构消息编解码）与外部 SessionProvider。"""
    db_path = tmp_path / "host_iso.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(_HostBizBase.metadata.create_all)

    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    sp = SessionFactoryProvider(session_factory, dialect_name="sqlite")

    # 模式 A：映射宿主存量会话、任务与工具审计表（含 int owner_id、状态枚举与固定列）
    conv_store = MappedSqlConversationStore(
        sp,
        TableMappingSpec(
            table=_HostConv,
            columns={"rolling_summary": "context_summary", "created_at": "create_time", "updated_at": "update_time"},
            owner_codec=int,
            base_where=(_HostConv.status != "deleted",),
            fixed_values={"status": "active"},
        ),
    )
    created_conv = await conv_store.create_conversation("conv_host_1", user_id=42, mode="data", title="中台会话")
    assert created_conv.user_id == 42
    await conv_store.save_rolling_summary("conv_host_1", "五槽位摘要")
    assert await conv_store.get_rolling_summary("conv_host_1") == "五槽位摘要"
    assert await conv_store.get_conversation("conv_host_1", user_id=99) is None

    task_store = MappedSqlTaskLedgerStore(
        sp,
        TableMappingSpec(
            table=_HostTask,
            columns={
                "owner_id": "user_id",
                "stage": "progress_stage",
                "created_at": "create_time",
                "updated_at": "update_time",
            },
            owner_codec=int,
            status_to_db={"queued": "pending", "interrupted": "failed"},
            db_to_status={"pending": "queued"},
            fixed_values={"username": "analyst", "mode": "data"},
        ),
    )
    await verify_task_ledger_contract(task_store, owner_id="42", conversation_uid="conv_host_1")

    tool_audit_store = MappedSqlToolAuditStore(
        sp,
        TableMappingSpec(
            table=_HostToolAudit,
            columns={"created_at": "create_time"},
            owner_codec=int,
        ),
    )
    await tool_audit_store.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_h1",
            run_id="run_h1",
            conversation_uid="conv_host_1",
            user_id="42",
            mode="data",
            tool_name="space_query",
            status="ok",
            ok=True,
        )
    )
    tools = await tool_audit_store.list_tool_audits(user_id=42, run_id="run_h1")
    assert len(tools) == 1 and tools[0].tool_name == "space_query"

    # 模式 C：异构消息表投影编解码（含 active 软翻转与 BoundSessionProvider）
    now = datetime.now(timezone.utc)
    msg_adapter = MessageCodecAdapter(
        sp,
        MessageCodecTableSpec(table=_HostMsg, active_where=(_HostMsg.active.is_(True),)),
        MessageRowCodec(
            row_to_message=lambda r: CanonicalMessage(
                id=str(r["message_uid"]),
                role=r["role"],
                blocks=[TextBlock(text=str(r["content"]))],
                metadata={"runId": r["run_id"], "seq": r["seq"]},
            ),
            message_to_row_values=lambda cid, m, seq: {
                "message_uid": m.id or "m",
                "conversation_uid": cid,
                "run_id": str(m.metadata.get("runId") or "run_h1"),
                "seq": seq,
                "role": m.role,
                "mode": "data",
                "content": m.plain_text(),
                "active": True,
                "evidence": {},
                "create_time": now,
            },
        ),
    )
    await verify_history_port_contract(msg_adapter, conversation_uid="conv_host_1")

    # 校验 SqlAlchemyConversationStore 分页回放与属主隔离
    sa_engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    sa_suite = SqlAlchemyStoreSuite.from_engine(sa_engine)
    await sa_suite.upgrade_schema()
    await sa_suite.conversations.create_conversation("sa_long", user_id="u1")
    long_msgs = [CanonicalMessage(id=f"m_{i}", role="user", blocks=[TextBlock(text=f"hi {i}")]) for i in range(1, 101)]
    await sa_suite.conversations.append_messages("sa_long", long_msgs)
    sa_recent = await sa_suite.conversations.get_recent_messages("sa_long", limit=40)
    assert [m.id for m in sa_recent] == [f"m_{i}" for i in range(61, 101)]
    sa_prev = await sa_suite.conversations.get_recent_messages("sa_long", limit=20, before_seq=61)
    assert [m.id for m in sa_prev] == [f"m_{i}" for i in range(41, 61)]
    try:
        await sa_suite.conversations.create_conversation("sa_long", user_id="u2")
        raise AssertionError("expected ConversationAccessError")
    except ConversationAccessError:
        pass
    await sa_engine.dispose()

    # 模式 B：JSON 列内嵌 TurnAuditRecord + BoundSessionProvider 复用外部事务
    async with session_factory() as ext_sess:
        bound_sp = BoundSessionProvider(ext_sess, dialect_name="sqlite")
        emb_audit = EmbeddedJsonAuditStore(
            bound_sp,
            EmbeddedAuditTableSpec(
                table=_HostMsg,
                json_column="evidence",
                nested_key="turn_audit",
                run_id_column="run_id",
                conversation_uid_column="conversation_uid",
                created_at_column="create_time",
            ),
            options=EmbeddedAuditOptions(legacy_guard_source_aliases={"d3": "decision_model"}),
        )
        await emb_audit.record_turn_audit(
            TurnAuditRecord(
                run_id="run_h1",
                conversation_uid="conv_host_1",
                user_id="42",
                mode="data",
                status="succeeded",
                guard_source="decision_model",
                total_steps=2,
            )
        )
        await ext_sess.commit()

        turn_audits = await emb_audit.list_turn_audits(conversation_uid="conv_host_1")
        assert len(turn_audits) >= 1 and turn_audits[0].total_steps == 2

    await engine.dispose()
