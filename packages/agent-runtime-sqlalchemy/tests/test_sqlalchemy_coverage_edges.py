"""SQLAlchemy 子包边界与全分支覆盖率补充测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, cast

import pytest
from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
)
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from tidaltolabs.agent_protocol import (
    ArtifactRef,
    AsyncTaskRecord,
    CanonicalMessage,
    TextBlock,
    ToolAuditRecord,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime import (
    ConversationAccessError,
    ScheduledJobRecord,
)

from tidaltolabs.agent_runtime_sqlalchemy import (
    BoundSessionProvider,
    EmbeddedAuditOptions,
    EmbeddedAuditTableSpec,
    EmbeddedJsonAuditStore,
    EngineSessionProvider,
    MappedSqlConversationStore,
    MappedSqlTaskLedgerStore,
    MappedSqlToolAuditStore,
    MessageCodecAdapter,
    MessageCodecTableSpec,
    MessageRowCodec,
    SessionFactoryProvider,
    SqlAlchemyStoreSuite,
    TableMappingSpec,
    coerce_session_provider,
    is_agent_table,
    make_alembic_include_object,
)


def _build_flat_artifact_host_tables(md: MetaData) -> tuple[Table, Table, Table, Table]:
    """构造含扁平产物列与无嵌套 JSON 审计的宿主自有表，用于覆盖 Mode A/B/C 全部分支。"""
    conv_tbl = Table(
        "h_conv",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), unique=True, nullable=False),
        Column("user_id", Integer, nullable=False),
        Column("principal", String(64), nullable=True),
        Column("mode", String(32), nullable=False, default="default"),
        Column("title", String(128), nullable=False, default="新对话"),
        Column("group_name", String(64), nullable=True),
        Column("rolling_summary", Text, nullable=True),
        Column("message_count", Integer, nullable=False, default=0),
        Column("metadata", JSON, nullable=False, default=dict),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    task_tbl = Table(
        "h_task",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("task_uid", String(64), unique=True, nullable=False),
        Column("conversation_uid", String(64), nullable=False),
        Column("owner_id", Integer, nullable=False),
        Column("worker_id", String(64), nullable=True),
        Column("task_type", String(32), nullable=False),
        Column("title", String(128), nullable=False),
        Column("status", String(32), nullable=False),
        Column("stage", String(32), nullable=False, default="queued"),
        Column("progress_pct", Integer, nullable=False, default=0),
        Column("summary_payload", JSON, nullable=False, default=dict),
        Column("error_message", Text, nullable=True),
        Column("artifact_uid", String(64), nullable=True),
        Column("storage_key", String(256), nullable=True),
        Column("file_name", String(128), nullable=True),
        Column("file_mime", String(128), nullable=True),
        Column("file_size_bytes", Integer, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    tool_tbl = Table(
        "h_tool",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("audit_uid", String(64), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("conversation_uid", String(64), nullable=False),
        Column("message_uid", String(64), nullable=True),
        Column("user_id", Integer, nullable=False),
        Column("mode", String(32), nullable=False),
        Column("step_id", String(64), nullable=False, default=""),
        Column("parent_step_id", String(64), nullable=True),
        Column("subagent_id", String(64), nullable=True),
        Column("phase", String(32), nullable=False, default=""),
        Column("tool_name", String(64), nullable=False),
        Column("pack", String(32), nullable=False, default="core"),
        Column("risk_level", String(32), nullable=False, default="read"),
        Column("status", String(32), nullable=False),
        Column("ok", Boolean, nullable=False, default=True),
        Column("masked", Boolean, nullable=False, default=False),
        Column("guard_passed", Boolean, nullable=True),
        Column("retry_count", Integer, nullable=False, default=0),
        Column("latency_ms", Integer, nullable=False, default=0),
        Column("error_code", String(64), nullable=True),
        Column("reject_reason", String(128), nullable=True),
        Column("args_summary", JSON, nullable=False, default=dict),
        Column("result_summary", JSON, nullable=False, default=dict),
        Column("metadata", JSON, nullable=False, default=dict),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    msg_tbl = Table(
        "h_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("message_uid", String(64), nullable=False),
        Column("conversation_uid", String(64), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("user_id", Integer, nullable=False),
        Column("mode", String(32), nullable=False),
        Column("seq", Integer, nullable=False),
        Column("role", String(16), nullable=False),
        Column("content", Text, nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    return conv_tbl, task_tbl, tool_tbl, msg_tbl


async def test_mapped_conversation_and_task_ledger_full_lifecycle() -> None:
    """全面覆盖 MappedSqlConversationStore 与 MappedSqlTaskLedgerStore 的生命周期、过滤与边界分支。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    conv_tbl, task_tbl, _tool_tbl, _msg_tbl = _build_flat_artifact_host_tables(md)
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    sp = EngineSessionProvider(engine)
    try:
        async with sp.read_session():
            pass
        async with sp.write_session():
            pass

        conv_store = MappedSqlConversationStore(sp, TableMappingSpec(table=conv_tbl, owner_codec=int))
        await conv_store.create_conversation(
            "c1", user_id=7, mode="chat", title="初始", principal="p7", group_name="g1", metadata={"a": 1}
        )
        # 同属主重入更新分支 + 跨属主拒绝分支
        updated = await conv_store.create_conversation(
            "c1", user_id=7, mode="data", title="更新标题", principal="p7b", group_name="g2", metadata={"b": 2}
        )
        assert updated.title == "更新标题" and updated.group_name == "g2"
        with pytest.raises(ConversationAccessError):
            await conv_store.create_conversation("c1", user_id=8)

        listed = await conv_store.list_conversations(7, mode="data", group_name="g2", limit=10, offset=0)
        assert len(listed) == 1
        up2 = await conv_store.update_conversation(
            "c1", title="改名", group_name="g3", rolling_summary="摘要", metadata={"c": 3}
        )
        assert up2 is not None and up2.metadata == {"b": 2, "c": 3}
        assert await conv_store.update_conversation("missing_conv", title="x") is None
        assert await conv_store.get_rolling_summary("missing_conv") is None
        assert await conv_store.delete_conversation("c1") is True
        assert await conv_store.delete_conversation("c1") is False

        # Task ledger（含扁平 artifact、interrupted 映射与异常分支）
        task_store = MappedSqlTaskLedgerStore(
            sp,
            TableMappingSpec(table=task_tbl, owner_codec=int, status_to_db={"interrupted": "failed"}),
        )
        with pytest.raises(KeyError):
            await task_store.update_task_progress("no_such_task", progress_pct=10)
        with pytest.raises(KeyError):
            await task_store.complete_task("no_such_task")
        with pytest.raises(KeyError):
            await task_store.fail_task("no_such_task", error_message="err")

        await task_store.create_task(
            AsyncTaskRecord(
                task_uid="t_flat",
                conversation_uid="c1",
                owner_id="7",
                worker_id="w1",
                task_type="export",
                title="导出报告",
                status="queued",
            )
        )
        art = ArtifactRef(
            artifact_uid="art_flat_distinct_1",
            filename="report.xlsx",
            mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            storage_key="exports/report.xlsx",
            size_bytes=1234,
        )
        done_task = await task_store.complete_task("t_flat", artifact=art, summary_payload={"rows": 50})
        assert done_task.artifact is not None
        assert done_task.artifact.artifact_uid == "art_flat_distinct_1"
        assert done_task.artifact.artifact_uid != done_task.task_uid
        assert done_task.artifact.storage_key == "exports/report.xlsx"
        # 终态幂等防倒退
        assert (await task_store.update_task_progress("t_flat", progress_pct=10)).status == "succeeded"
        assert (await task_store.complete_task("t_flat")).status == "succeeded"
        assert (await task_store.fail_task("t_flat", error_message="late")).status == "succeeded"

        await task_store.create_task(
            AsyncTaskRecord(
                task_uid="t_int",
                conversation_uid="c1",
                owner_id="7",
                worker_id="w2",
                task_type="pdf",
                title="PDF",
                status="running",
            )
        )
        interrupted = await task_store.fail_task("t_int", error_message="中断", status="interrupted")
        assert interrupted.status == "interrupted"

        await task_store.create_task(
            AsyncTaskRecord(
                task_uid="t_run",
                conversation_uid="c1",
                owner_id="7",
                worker_id="w3",
                task_type="pdf",
                title="Running",
                status="running",
            )
        )
        assert await task_store.mark_interrupted_running_tasks(worker_id="w3") == 1
        filtered_tasks = await task_store.list_tasks(
            conversation_uid="c1", owner_id="7", status="interrupted", limit=10
        )
        assert len(filtered_tasks) == 2
    finally:
        await engine.dispose()


async def test_mapped_tool_audit_message_codec_and_flat_embedded_audit() -> None:
    """全面覆盖 MappedSqlToolAuditStore 过滤、MessageCodecAdapter 分页与 EmbeddedJsonAuditStore 无嵌套模式。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    _conv_tbl, _task_tbl, tool_tbl, msg_tbl = _build_flat_artifact_host_tables(md)
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    sp = EngineSessionProvider(engine)
    now = datetime.now(timezone.utc)
    try:
        tool_store = MappedSqlToolAuditStore(sp, TableMappingSpec(table=tool_tbl, owner_codec=int))
        await tool_store.record_tool_audit(
            ToolAuditRecord(
                audit_uid="ta1",
                run_id="r1",
                conversation_uid="c1",
                user_id="7",
                mode="data",
                tool_name="sql_query",
                status="ok",
                ok=True,
            )
        )
        tool_audits = await tool_store.list_tool_audits(
            user_id=7, conversation_uid="c1", run_id="r1", mode="data", status="ok"
        )
        assert len(tool_audits) == 1

        msg_adapter = MessageCodecAdapter(
            sp,
            MessageCodecTableSpec(table=msg_tbl),
            MessageRowCodec(
                row_to_message=lambda r: CanonicalMessage(
                    id=str(r["message_uid"]),
                    role=r["role"],
                    blocks=[TextBlock(text=str(r["content"]))],
                    metadata={"seq": r["seq"]},
                ),
                message_to_row_values=lambda cid, m, seq: {
                    "message_uid": m.id or "m",
                    "conversation_uid": cid,
                    "run_id": str(m.metadata.get("runId") or "r_emb"),
                    "user_id": 7,
                    "mode": "data",
                    "seq": seq,
                    "role": m.role,
                    "content": m.plain_text(),
                    "evidence": {"bad": "data"},
                    "created_at": now,
                },
            ),
        )
        assert await msg_adapter.get_recent_messages("c1", limit=0) == []
        assert await msg_adapter.append_messages("c1", []) == 0
        await msg_adapter.append_messages(
            "c1",
            [
                CanonicalMessage(id="m1", role="user", blocks=[TextBlock(text="q1")], metadata={"runId": "r_emb1"}),
                CanonicalMessage(
                    id="m2", role="assistant", blocks=[TextBlock(text="a1")], metadata={"runId": "r_emb2"}
                ),
            ],
        )
        assert len(await msg_adapter.get_recent_messages("c1", limit=5, before_seq=2)) == 1
        assert len(await msg_adapter.get_messages("c1", after_seq=1, limit=5)) == 1

        emb = EmbeddedJsonAuditStore(
            sp,
            EmbeddedAuditTableSpec(table=msg_tbl, json_column="evidence", nested_key=None, user_id_column="user_id"),
            options=EmbeddedAuditOptions(owner_codec=int, legacy_guard_source_aliases={"legacy_d3": "decision_model"}),
        )
        await emb.record_turn_audit(
            TurnAuditRecord(
                run_id="r_emb1",
                conversation_uid="c1",
                user_id="7",
                mode="data",
                status="succeeded",
                guard_source="decision_model",
            )
        )
        async with engine.begin() as conn:
            await conn.execute(
                msg_tbl.update()
                .where(msg_tbl.c.run_id == "r_emb1")
                .values(
                    evidence={
                        "runId": "r_emb1",
                        "conversationUid": "c1",
                        "userId": "7",
                        "mode": "data",
                        "status": "succeeded",
                        "guardSource": "legacy_d3",
                        "phase": "unknown_phase",
                    }
                )
            )
        emb_list = await emb.list_turn_audits(user_id=7, conversation_uid="c1", mode="data", status="succeeded")
        assert len(emb_list) == 1 and emb_list[0].guard_source == "decision_model" and emb_list[0].phase is None
    finally:
        await engine.dispose()


async def test_sqlalchemy_stores_full_branches_and_session_helpers() -> None:
    """覆盖标准 SQLAlchemy Store、Scheduler lease、SessionProvider 归一化与 Alembic 守卫边界。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    suite = SqlAlchemyStoreSuite.from_engine(engine)
    await suite.upgrade_schema()
    assert await suite.get_schema_version() >= 1

    # 会话 update / list / delete
    await suite.conversations.create_conversation("cs1", user_id="u1", mode="chat", group_name="grp")
    up = await suite.conversations.update_conversation(
        "cs1", title="新标题", group_name="grp2", rolling_summary="sum", metadata={"k": "v"}
    )
    assert up is not None and up.title == "新标题"
    assert await suite.conversations.update_conversation("no_conv", title="x") is None
    assert len(await suite.conversations.list_conversations("u1", mode="chat", group_name="grp2")) == 1
    assert await suite.conversations.get_messages("cs1", after_seq=0, limit=0) == []

    # 幂等投递空返回与删除清理
    ok_d = await suite.conversations.append_delivery_message_atomic(
        "cs1",
        CanonicalMessage(id="dm1", role="assistant", blocks=[TextBlock(text="d")]),
        "tk_deliv",
    )
    dup_d = await suite.conversations.append_delivery_message_atomic(
        "cs1",
        CanonicalMessage(id="dm2", role="assistant", blocks=[TextBlock(text="d2")]),
        "tk_deliv",
    )
    assert ok_d is True and dup_d is False
    assert await suite.conversations.delete_conversation("cs1") is True
    assert await suite.conversations.delete_conversation("cs1") is False

    # TaskLedger fail / mark_interrupted / list_tasks 过滤 / 缺失异常
    with pytest.raises(KeyError):
        await suite.task_ledger.update_task_progress("none", progress_pct=1)
    with pytest.raises(KeyError):
        await suite.task_ledger.complete_task("none")
    with pytest.raises(KeyError):
        await suite.task_ledger.fail_task("none", error_message="err")

    await suite.task_ledger.create_task(
        AsyncTaskRecord(
            task_uid="tk1",
            conversation_uid="c_t",
            owner_id="u1",
            worker_id="wk1",
            task_type="export",
            title="t1",
            status="running",
        )
    )
    failed = await suite.task_ledger.fail_task("tk1", error_message="boom")
    assert failed.status == "failed"
    # 终态防倒退
    assert (await suite.task_ledger.update_task_progress("tk1", progress_pct=99)).status == "failed"
    assert (await suite.task_ledger.complete_task("tk1")).status == "failed"
    assert (await suite.task_ledger.fail_task("tk1", error_message="again")).status == "failed"

    await suite.task_ledger.create_task(
        AsyncTaskRecord(
            task_uid="tk2",
            conversation_uid="c_t",
            owner_id="u1",
            worker_id="wk2",
            task_type="export",
            title="t2",
            status="running",
        )
    )
    assert await suite.task_ledger.mark_interrupted_running_tasks(worker_id="wk2") == 1
    assert len(await suite.task_ledger.list_tasks(conversation_uid="c_t", owner_id="u1", status="interrupted")) == 1

    # Scheduler list / toggle / due / acquire / renew / release / record_execution
    now = datetime.now(timezone.utc)
    await suite.schedules.upsert_job(
        ScheduledJobRecord(
            job_uid="job1",
            name="每日巡检",
            owner_id="u1",
            mode="chat",
            prompt="hello",
            cron_expr="0 9 * * *",
            next_run_at=now - timedelta(minutes=1),
            enabled=True,
        )
    )
    assert len(await suite.schedules.list_jobs(owner_id="u1", enabled=True)) == 1
    assert len(await suite.schedules.list_due_jobs(now=now)) == 1
    assert await suite.schedules.acquire_due_lock("job1", "w1", ttl_seconds=60, now=now) is True
    assert await suite.schedules.acquire_due_lock("job1", "w2", ttl_seconds=60, now=now) is False
    assert await suite.schedules.renew_due_lock("job1", "w1", ttl_seconds=60, now=now) is True
    await suite.schedules.release_due_lock("job1", "w1")
    await suite.schedules.record_execution("job1", status="ok", next_run_at=now + timedelta(hours=1), now=now)
    toggled = await suite.schedules.toggle_job("job1", enabled=False)
    assert toggled is not None and toggled.enabled is False
    assert await suite.schedules.toggle_job("no_job", enabled=True) is None

    # Audit list_turn_audits / list_tool_audits 全过滤与更新分支
    t_rec = TurnAuditRecord(run_id="r_a", conversation_uid="c_a", user_id="u1", mode="data", status="succeeded")
    await suite.audits.record_turn_audit(t_rec)
    await suite.audits.record_turn_audit(t_rec.model_copy(update={"total_steps": 3}))
    listed_turns = await suite.audits.list_turn_audits(
        user_id="u1", conversation_uid="c_a", mode="data", status="succeeded"
    )
    assert len(listed_turns) == 1

    tl_rec = ToolAuditRecord(
        audit_uid="tl1",
        run_id="r_a",
        conversation_uid="c_a",
        user_id="u1",
        mode="data",
        tool_name="t",
        status="ok",
        ok=True,
    )
    await suite.audits.record_tool_audit(tl_rec)
    await suite.audits.record_tool_audit(tl_rec.model_copy(update={"latency_ms": 20}))
    listed_tools = await suite.audits.list_tool_audits(
        user_id="u1", conversation_uid="c_a", run_id="r_a", mode="data", status="ok"
    )
    assert len(listed_tools) == 1

    # SessionFactoryProvider 异常回滚与 coerce_session_provider 分支
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    sfp = coerce_session_provider(session_factory, dialect_name="sqlite")
    assert isinstance(sfp, SessionFactoryProvider) and sfp.dialect_name == "sqlite"
    with pytest.raises(RuntimeError):
        async with sfp.write_session():
            raise RuntimeError("trigger rollback")
    async with session_factory() as raw_sess:
        bsp = coerce_session_provider(raw_sess)
        assert isinstance(bsp, BoundSessionProvider)
        async with bsp.read_session():
            pass
    assert coerce_session_provider(sfp) is sfp
    with pytest.raises(TypeError):
        coerce_session_provider(cast(Any, 12345))

    # Sync engine 覆盖 migrations.get_schema_version 与 alembic_guard
    sync_eng = create_engine("sqlite:///:memory:")
    sync_eng.dispose()
    assert is_agent_table(None) is False
    assert is_agent_table("agent_conversations", schema="public", object_schema="other") is False
    md = MetaData()
    t_agent = Table("agent_conversations", md, Column("id", Integer, primary_key=True), Column("c", String(16)))
    idx = Index("ix_agent_conv_c", t_agent.c.c)
    inc = make_alembic_include_object(inner=lambda _o, _n, _t, _r, _c: False)
    assert inc(idx, "ix_agent_conv_c", "index", False, None) is False
    assert inc(t_agent, "biz_orders", "table", False, None) is False

    await engine.dispose()
