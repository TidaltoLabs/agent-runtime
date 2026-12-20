"""M36a SQLAlchemy 专项回归测试：id_codec/status_to_db、复合主键、BoundSessionProvider、commit_on_write 与游标分页。"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import JSON, Column, DateTime, Integer, MetaData, String, Table, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    CanonicalMessage,
    TextBlock,
    ToolAuditRecord,
    ToolCallBlock,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime import ScheduledJobRecord

from tidaltolabs.agent_runtime_sqlalchemy import (
    BoundSessionProvider,
    EmbeddedAuditTableSpec,
    EmbeddedJsonAuditStore,
    MappedSqlConversationStore,
    MappedSqlTaskLedgerStore,
    MappedSqlToolAuditStore,
    ParentJoinSpec,
    SessionFactoryProvider,
    SqlAlchemyStoreSuite,
    TableMappingSpec,
    upgrade_agent_schema,
)


@pytest.mark.asyncio
async def test_session_factory_commit_on_write_false_fails_closed() -> None:
    """SessionFactoryProvider(commit_on_write=False) 默认抛出 ValueError 防止静默丢写。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    sf = async_sessionmaker(engine, expire_on_commit=False)
    try:
        with pytest.raises(ValueError, match="commit_on_write=False"):
            SessionFactoryProvider(sf, commit_on_write=False)
        # 显式确认后允许
        sp = SessionFactoryProvider(sf, commit_on_write=False, allow_uncommitted_write=True)
        assert sp.dialect_name == "sqlite"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_bound_session_provider_serial_lock_and_closed_guard() -> None:
    """BoundSessionProvider 串行化并发访问并在 mark_closed() 后报错阻止后台误用。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    sf = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sf() as session:
            bsp = BoundSessionProvider(session)
            in_flight = 0
            max_seen = 0

            async def _worker(i: int) -> int:
                nonlocal in_flight, max_seen
                async with bsp.read_session() as db:
                    in_flight += 1
                    max_seen = max(max_seen, in_flight)
                    await asyncio.sleep(0.01)
                    res = (await db.execute(text("SELECT :v"), {"v": i})).scalar_one()
                    in_flight -= 1
                    return int(res)

            out = await asyncio.gather(_worker(1), _worker(2), _worker(3))
            assert list(out) == [1, 2, 3]
            assert max_seen == 1

            # P1-6：锁内 asyncio.gather 并发访问同一 BoundSessionProvider 必须立即报错而非死锁
            async def _reenter_child() -> None:
                async with bsp.read_session():
                    pass

            async def _nested_gather(_db: object) -> None:
                await asyncio.gather(_reenter_child())

            with pytest.raises(RuntimeError, match="asyncio.gather"):
                await asyncio.wait_for(bsp.run_write(_nested_gather), timeout=2.0)

            bsp.mark_closed()
            with pytest.raises(RuntimeError, match="已关闭"):
                async with bsp.read_session():
                    pass
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_embedded_audit_composite_pk_exact_update() -> None:
    """EmbeddedJsonAuditStore 修复复合主键退化多行覆写。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    meta = MetaData()
    t_comp = Table(
        "msg_comp",
        meta,
        Column("tenant_id", String(16), primary_key=True),
        Column("id", Integer, primary_key=True),
        Column("run_id", String(32), nullable=False),
        Column("evidence", JSON, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    now = datetime.now(timezone.utc)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(meta.create_all)
            await conn.execute(
                t_comp.insert(),
                [
                    {"tenant_id": "t1", "id": 1, "run_id": "r1", "evidence": {}, "created_at": now},
                    {"tenant_id": "t2", "id": 1, "run_id": "r1", "evidence": {}, "created_at": now},
                ],
            )
        emb = EmbeddedJsonAuditStore(
            engine, EmbeddedAuditTableSpec(table=t_comp, json_column="evidence", primary_key_column="id")
        )
        await emb.record_turn_audit(
            TurnAuditRecord(
                run_id="r1",
                conversation_uid="c1",
                user_id="u1",
                mode="default",
                status="succeeded",
                reasoning_tokens=9,
            )
        )
        async with engine.connect() as conn:
            rows = (await conn.execute(select(t_comp).order_by(t_comp.c.tenant_id.asc()))).mappings().all()
        # 仅命中倒序第一行 (t2, 1)，绝不能误覆写 (t1, 1)
        written_count = sum(1 for r in rows if "turn_audit" in (r["evidence"] or {}))
        assert written_count == 1
        assert "turn_audit" not in rows[0]["evidence"]
        assert rows[1]["evidence"]["turn_audit"]["reasoningTokens"] == 9
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_id_codec_and_status_to_db_wired_everywhere() -> None:
    """验证 Conversation / TaskLedger / ParentJoin / ToolAudit 全部打通 id_codec 与 status_to_db。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    meta = MetaData()
    t_conv = Table(
        "conv_int",
        meta,
        Column("id", Integer, primary_key=True),
        Column("user_id", Integer, nullable=False),
        Column("title", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
    )
    t_task = Table(
        "task_map",
        meta,
        Column("task_id", Integer, primary_key=True),
        Column("task_type", String(32), nullable=False),
        Column("title", String(64), nullable=False),
        Column("status", String(32), nullable=False),
        Column("stage", String(32), nullable=True),
        Column("conv_fk", Integer, nullable=True),
    )
    t_tool = Table(
        "tool_map",
        meta,
        Column("audit_uid", String(32), primary_key=True),
        Column("run_id", String(32), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("tool_name", String(32), nullable=False),
        Column("status", String(32), nullable=False),
        Column("ok", Integer, nullable=False),
        Column("conv_fk", Integer, nullable=True),
    )
    try:
        async with engine.begin() as conn:
            await conn.run_sync(meta.create_all)
        conv_store = MappedSqlConversationStore(
            engine,
            TableMappingSpec(
                table=t_conv,
                columns={"conversation_uid": "id"},
                id_codec=int,
                owner_codec=int,
            ),
        )
        await conv_store.create_conversation("42", user_id="7", title="数字会话")
        assert await conv_store.get_conversation("42", user_id="7") is not None
        assert await conv_store.get_conversation("not_an_int") is None

        pj = ParentJoinSpec(
            parent_table=t_conv,
            fk_column="conv_fk",
            parent_pk_column="id",
            conversation_uid_column="id",
            user_id_column="user_id",
            owner_codec=int,
            id_codec=int,
        )
        ledger = MappedSqlTaskLedgerStore(
            engine,
            TableMappingSpec(
                table=t_task,
                columns={"task_uid": "task_id"},
                id_codec=int,
                status_to_db={"failed": "ERR_FAILED", "interrupted": "ERR_FAILED", "queued": "WAIT"},
                db_to_status={"ERR_FAILED": "failed", "WAIT": "queued"},
                parent_join=pj,
            ),
        )
        await ledger.create_task(
            AsyncTaskRecord(task_uid="100", task_type="exp", title="t", status="queued", conversation_uid="42")
        )
        await ledger.fail_task("100", error_message="boom", status="interrupted")
        got_task = await ledger.get_task("100")
        assert got_task is not None and got_task.status == "interrupted" and got_task.stage == "interrupted"

        tool_store = MappedSqlToolAuditStore(
            engine,
            TableMappingSpec(
                table=t_tool,
                status_to_db={"ok": "PASS", "error": "FAIL"},
                db_to_status={"PASS": "ok", "FAIL": "error"},
                parent_join=pj,
            ),
        )
        await tool_store.record_tool_audit(
            ToolAuditRecord(
                audit_uid="a1",
                run_id="r1",
                conversation_uid="42",
                user_id="7",
                mode="default",
                phase="act_tools",
                tool_name="sql",
                status="ok",
                ok=True,
            )
        )
        found = await tool_store.list_tool_audits(status="ok", conversation_uid="42")
        assert len(found) == 1 and found[0].status == "ok"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_suite_reasoning_tokens_backfill_pagination_and_fencing() -> None:
    """验证 reasoning_tokens 幂等补列、ConversationStore 游标分页/有界批扫与 ScheduleStore Fencing。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        # 模拟旧版 v1 turn_audit（缺 reasoning_tokens 列）
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "CREATE TABLE agent_schema_version ("
                    "version INTEGER PRIMARY KEY, description VARCHAR(255) NOT NULL, applied_at DATETIME NOT NULL)"
                )
            )
            await conn.execute(
                text(
                    "CREATE TABLE agent_turn_audit ("
                    "run_id VARCHAR(128) PRIMARY KEY, conversation_uid VARCHAR(128) NOT NULL, "
                    "user_id VARCHAR(128) NOT NULL, principal VARCHAR(255), mode VARCHAR(64) NOT NULL, "
                    "status VARCHAR(32) NOT NULL, finish_reason VARCHAR(64), reason_detail TEXT, "
                    "phase VARCHAR(32), transition_count INTEGER NOT NULL, total_steps INTEGER NOT NULL, "
                    "tool_call_count INTEGER NOT NULL, subagent_count INTEGER NOT NULL, "
                    "latency_ms INTEGER NOT NULL, ttft_ms INTEGER, prompt_tokens INTEGER NOT NULL, "
                    "completion_tokens INTEGER NOT NULL, total_tokens INTEGER NOT NULL, "
                    "cached_tokens INTEGER NOT NULL, model_slot VARCHAR(128), provider_id VARCHAR(128), "
                    "system1_ready BOOLEAN NOT NULL, guard_verdict VARCHAR(64), guard_source VARCHAR(64), "
                    "guard_latency_ms INTEGER NOT NULL, fast_lane_route VARCHAR(128), "
                    "compacted_layers JSON NOT NULL, tripped_scopes JSON NOT NULL, "
                    "error_code VARCHAR(128), error_message TEXT, telemetry JSON NOT NULL, "
                    "created_at DATETIME NOT NULL)"
                )
            )
            await conn.execute(
                text(
                    "INSERT INTO agent_schema_version (version, description, applied_at) "
                    "VALUES (1, 'legacy v1', '2026-12-01T00:00:00Z')"
                )
            )
        ver = await upgrade_agent_schema(engine)
        assert ver == 1
        suite = SqlAlchemyStoreSuite.from_engine(engine)
        async with engine.begin() as conn:
            await conn.run_sync(suite.tables.metadata.create_all)

        await suite.audits.record_turn_audit(
            TurnAuditRecord(
                run_id="r_rt",
                conversation_uid="c_rt",
                user_id="u1",
                mode="default",
                status="succeeded",
                reasoning_tokens=42,
            )
        )
        auds = await suite.audits.list_turn_audits(user_id="u1")
        assert auds[0].reasoning_tokens == 42

        # 游标分页：默认返最新 limit 条并保持 ASC
        await suite.conversations.create_conversation("c_pg", user_id="u1")
        await suite.conversations.append_messages(
            "c_pg",
            [
                CanonicalMessage(
                    id=f"m_{i}",
                    role="assistant" if i == 2 else "user",
                    blocks=[ToolCallBlock(call_id="tc1", name="t")] if i == 2 else [TextBlock(text=str(i))],
                )
                for i in range(1, 11)
            ],
            user_id="u1",
        )
        assert [m.id for m in await suite.conversations.get_messages("c_pg", limit=3)] == ["m_8", "m_9", "m_10"]
        assert [m.id for m in await suite.conversations.get_messages("c_pg", before_seq=8, limit=2)] == ["m_6", "m_7"]
        assert [m.id for m in await suite.conversations.get_messages("c_pg", after_seq=8, limit=2)] == ["m_9", "m_10"]
        assert await suite.conversations.repair_paused_siblings("c_pg", scan_batch_size=3, max_scan_rows=20) == 1

        # ScheduleStore Fencing
        now = datetime.now(timezone.utc)
        await suite.schedules.upsert_job(
            ScheduledJobRecord(
                job_uid="j1",
                name="j",
                interval_seconds=60,
                next_run_at=now - timedelta(seconds=1),
                prompt="p",
                owner_id="u1",
            )
        )
        assert await suite.schedules.acquire_due_lock("j1", "w_a", now=now) is True
        assert await suite.schedules.record_execution("j1", status="failed", next_run_at=now, worker_id="w_b") is False
        assert (
            await suite.schedules.record_execution("j1", status="succeeded", next_run_at=now, worker_id="w_a") is True
        )

        # P1-7：TTL 过期后无人抢占时，旧 worker 不可续约或写回执行记录
        expired_at = now + timedelta(seconds=120)
        assert await suite.schedules.renew_due_lock("j1", "w_a", ttl_seconds=60, now=expired_at) is False
        assert (
            await suite.schedules.record_execution(
                "j1", status="failed", next_run_at=expired_at, now=expired_at, worker_id="w_a"
            )
            is False
        )
    finally:
        await engine.dispose()


@pytest.mark.infra
@pytest.mark.asyncio
async def test_postgres_p1_1_id_codec_integer_columns() -> None:
    """P1-1 真 PG 回归：整型 task_uid/conversation_uid/run_id 映射全链路经 id_codec=int 无类型报错。"""
    pg_url = os.environ.get("TEST_POSTGRES_URL")
    if not pg_url:
        pytest.skip("未设置 TEST_POSTGRES_URL")
    engine = create_async_engine(pg_url)
    suffix = uuid.uuid4().hex[:8]
    meta = MetaData()
    t_task = Table(
        f"m36_task_{suffix}",
        meta,
        Column("task_id", Integer, primary_key=True),
        Column("task_type", String(32), nullable=False),
        Column("title", String(64), nullable=False),
        Column("status", String(32), nullable=False),
        Column("stage", String(32), nullable=True),
        Column("progress_pct", Integer, nullable=False, default=0),
        Column("conversation_id", Integer, nullable=True),
        Column("error_message", String(255), nullable=True),
    )
    t_tool = Table(
        f"m36_tool_{suffix}",
        meta,
        Column("audit_uid", String(32), primary_key=True),
        Column("run_id", Integer, nullable=False),
        Column("conversation_id", Integer, nullable=True),
        Column("mode", String(32), nullable=False),
        Column("tool_name", String(32), nullable=False),
        Column("status", String(32), nullable=False),
        Column("ok", Integer, nullable=False),
    )
    try:
        async with engine.begin() as conn:
            await conn.run_sync(meta.create_all)
        ledger = MappedSqlTaskLedgerStore(
            engine,
            TableMappingSpec(
                table=t_task,
                columns={"task_uid": "task_id", "conversation_uid": "conversation_id"},
                id_codec=int,
            ),
        )
        await ledger.create_task(
            AsyncTaskRecord(task_uid="101", task_type="exp", title="pg", status="queued", conversation_uid="55")
        )
        assert len(await ledger.list_tasks(conversation_uid="55")) == 1
        assert await ledger.list_tasks(conversation_uid="not_int") == []
        await ledger.update_task_progress("101", status="running", progress_pct=50)
        await ledger.complete_task("101")
        got = await ledger.get_task("101")
        assert got is not None and got.status == "succeeded"

        await ledger.create_task(
            AsyncTaskRecord(task_uid="102", task_type="exp", title="pg2", status="running", conversation_uid="55")
        )
        await ledger.fail_task("102", error_message="err", status="failed")
        got2 = await ledger.get_task("102")
        assert got2 is not None and got2.status == "failed"

        tool_store = MappedSqlToolAuditStore(
            engine,
            TableMappingSpec(
                table=t_tool,
                columns={"conversation_uid": "conversation_id"},
                id_codec=int,
            ),
        )
        await tool_store.record_tool_audit(
            ToolAuditRecord(
                audit_uid="ta1",
                run_id="777",
                conversation_uid="55",
                user_id="1",
                mode="default",
                phase="act_tools",
                tool_name="sql",
                status="ok",
                ok=True,
            )
        )
        assert len(await tool_store.list_tool_audits(conversation_uid="55", run_id="777")) == 1
        assert await tool_store.list_tool_audits(run_id="bad_id") == []
    finally:
        async with engine.begin() as conn:
            await conn.run_sync(meta.drop_all)
        await engine.dispose()
