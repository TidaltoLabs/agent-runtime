"""存量表 4 处 P0 硬伤修复、ParentJoinSpec、CompositeAuditStore 与契约测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    event,
    select,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from tidaltolabs.agent_protocol import (
    ArtifactRef,
    AsyncTaskRecord,
    ToolAuditRecord,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime.testing import verify_audit_store_contract

from tidaltolabs.agent_runtime_sqlalchemy import (
    CompositeAuditStore,
    EmbeddedAuditOptions,
    EmbeddedAuditTableSpec,
    EmbeddedJsonAuditStore,
    MappedSqlTaskLedgerStore,
    MappedSqlToolAuditStore,
    ParentJoinSpec,
    SqlAlchemyStoreSuite,
    TableMappingSpec,
)


def _build_legacy_pg_like_schema(md: MetaData) -> tuple[Table, Table, Table, Table]:
    """构建模拟存量业务库表（含 DateTime(timezone=False)、BigInt FK、role=user/assistant 同 run_id 多行）。"""
    t_conv = Table(
        "t_ai_conversation",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False, unique=True),
        Column("user_id", BigInteger, nullable=False),
    )
    t_msg = Table(
        "t_ai_message",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("t_ai_conversation.id"), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("role", String(16), nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    t_tool = Table(
        "t_ai_tool_audit",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("t_ai_conversation.id"), nullable=False),
        Column("audit_uid", String(64), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("tool_name", String(64), nullable=False),
        Column("ok", Integer, nullable=False),
        Column("status", String(32), nullable=False),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    t_task = Table(
        "t_ai_async_task",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("task_uid", String(64), nullable=False, unique=True),
        Column("task_type", String(64), nullable=False),
        Column("title", String(128), nullable=False),
        Column("status", String(32), nullable=False),
        Column("owner_id", BigInteger, nullable=False),
        Column("conversation_id", Integer, ForeignKey("t_ai_conversation.id"), nullable=True),
        Column("stage", String(64), nullable=True),
        Column("progress_pct", Integer, nullable=False, default=0),
        Column("artifact_uid", String(64), nullable=True),
        Column("storage_key", String(256), nullable=True),
        Column("file_name", String(128), nullable=True),
        Column("file_mime", String(64), nullable=True),
        Column("file_size_bytes", Integer, nullable=True),
        Column("error_message", String(256), nullable=True),
        Column("started_at", DateTime(timezone=False), nullable=True),
        Column("finished_at", DateTime(timezone=False), nullable=True),
        Column("expires_at", DateTime(timezone=False), nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
        Column("updated_at", DateTime(timezone=False), nullable=False),
    )
    return t_conv, t_msg, t_tool, t_task


async def test_embedded_json_multi_row_safety_parent_join_and_composite_contract() -> None:
    """验证 EmbeddedJsonAuditStore 同 run_id 多行零误覆写、ParentJoinSpec JOIN、by_alias 与 CompositeAuditStore。"""
    md = MetaData()
    t_conv, t_msg, t_tool, _t_task = _build_legacy_pg_like_schema(md)

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    sf = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    pj_msg = ParentJoinSpec(
        parent_table=t_conv,
        fk_column="conversation_id",
        parent_pk_column="id",
        conversation_uid_column="conversation_uid",
        user_id_column="user_id",
        owner_codec=int,
    )

    now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
    async with sf() as session:
        async with session.begin():
            await session.execute(t_conv.insert().values(id=10, conversation_uid="conv_u1", user_id=1001))
            await session.execute(t_conv.insert().values(id=20, conversation_uid="conv_u2", user_id=1002))
            # 同一 run_id 存在 user 与 assistant 两行；user 在前，assistant 已有 charts 不能被抹掉
            await session.execute(
                t_msg.insert().values(
                    id=1,
                    conversation_id=10,
                    run_id="run_same",
                    role="user",
                    evidence={"question": "hi"},
                    created_at=now_naive,
                )
            )
            await session.execute(
                t_msg.insert().values(
                    id=2,
                    conversation_id=10,
                    run_id="run_same",
                    role="assistant",
                    evidence={"charts": [{"id": "c1"}]},
                    created_at=now_naive,
                )
            )

    cropped_seen: list[dict[str, Any]] = []

    def _crop(bag: dict[str, Any]) -> dict[str, Any]:
        cropped_seen.append(dict(bag))
        bag["cropped"] = True
        return bag

    turn_store = EmbeddedJsonAuditStore(
        sf,
        EmbeddedAuditTableSpec(
            table=t_msg,
            json_column="evidence",
            nested_key="turn_audit",
            conversation_uid_column=None,
            base_where=[t_msg.c.role == "assistant"],
            primary_key_column="id",
            parent_join=pj_msg,
        ),
        options=EmbeddedAuditOptions(by_alias=False, before_write_json=_crop),
    )
    tool_store = MappedSqlToolAuditStore(
        sf,
        TableMappingSpec(
            table=t_tool,
            owner_codec=int,
            parent_join=pj_msg,
        ),
    )
    composite = CompositeAuditStore(turn_store=turn_store, tool_store=tool_store)

    # 1. 写入同一 run_id 的 TurnAuditRecord：只能命中 id=2 assistant 行且保留 charts，绝不污染 id=1 user 行
    await composite.record_turn_audit(
        TurnAuditRecord(
            run_id="run_same",
            conversation_uid="conv_u1",
            user_id="1001",
            mode="ops",
            status="succeeded",
            finish_reason="stop",
            phase="done",
            total_steps=2,
        )
    )
    async with sf() as session:
        user_ev = (await session.execute(select(t_msg.c.evidence).where(t_msg.c.id == 1))).scalar_one()
        asst_ev = (await session.execute(select(t_msg.c.evidence).where(t_msg.c.id == 2))).scalar_one()
    assert user_ev == {"question": "hi"}
    assert asst_ev["charts"] == [{"id": "c1"}]
    assert asst_ev["cropped"] is True
    # by_alias=False 使用 snake_case 键名
    assert "run_id" in asst_ev["turn_audit"] and "runId" not in asst_ev["turn_audit"]
    assert len(cropped_seen) == 1

    # 2. 通过 ParentJoinSpec SQL JOIN 进行租户与会话隔离查询
    u1_turns = await composite.list_turn_audits(user_id=1001, conversation_uid="conv_u1")
    u2_turns = await composite.list_turn_audits(user_id=1002, conversation_uid="conv_u1")
    assert len(u1_turns) == 1 and u1_turns[0].run_id == "run_same"
    assert u2_turns == []

    # 3. MappedSqlToolAuditStore 通过 ParentJoinSpec 自动回填 conversation_id FK 并查询
    await composite.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_pj_1",
            run_id="run_same",
            conversation_uid="conv_u1",
            user_id="1001",
            mode="ops",
            step_id="s1",
            phase="act_tools",
            tool_name="sql_query",
            status="ok",
            ok=True,
        )
    )
    tools_u1 = await composite.list_tool_audits(user_id=1001, conversation_uid="conv_u1")
    tools_u2 = await composite.list_tool_audits(user_id=1002, conversation_uid="conv_u1")
    assert len(tools_u1) == 1 and tools_u1[0].conversation_uid == "conv_u1"
    assert tools_u2 == []

    # 4. 预先插入一条会话与 assistant 消息后验证 CompositeAuditStore 的写入与读取闭环
    async with sf() as session:
        async with session.begin():
            await session.execute(t_conv.insert().values(id=30, conversation_uid="conv_contract_test", user_id=2001))
            await session.execute(
                t_msg.insert().values(
                    id=3,
                    conversation_id=30,
                    run_id="run_contract_test",
                    role="assistant",
                    evidence={},
                    created_at=now_naive,
                )
            )
    await composite.record_turn_audit(
        TurnAuditRecord(
            run_id="run_contract_test",
            conversation_uid="conv_contract_test",
            user_id="2001",
            mode="default",
        )
    )
    assert len(await composite.list_turn_audits(user_id=2001, conversation_uid="conv_contract_test")) == 1
    await engine.dispose()


async def test_naive_datetime_task_ledger_timestamps_and_owner_isolation() -> None:
    """验证 DateTime(timezone=False) 自动 naive UTC 适配、TaskLedger 生命周期时间戳及方法级 owner_id 校验。"""
    md = MetaData()
    t_conv, _t_msg, _t_tool, t_task = _build_legacy_pg_like_schema(md)

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    sf = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    pj = ParentJoinSpec(
        parent_table=t_conv,
        fk_column="conversation_id",
        parent_pk_column="id",
        conversation_uid_column="conversation_uid",
        user_id_column="user_id",
        owner_codec=int,
    )
    async with sf() as session:
        async with session.begin():
            await session.execute(t_conv.insert().values(id=1, conversation_uid="conv_tsk_1", user_id=42))

    spec = TableMappingSpec(table=t_task, owner_codec=int, parent_join=pj)
    ledger = MappedSqlTaskLedgerStore(sf, spec)

    rec = AsyncTaskRecord(
        task_uid="tsk_p0_1",
        task_type="export_excel",
        title="导出明细",
        status="queued",
        conversation_uid="conv_tsk_1",
        owner_id="42",
    )
    created = await ledger.create_task(rec)
    assert created.conversation_uid == "conv_tsk_1"

    # 测试 get_task / update_task_progress / complete_task 的 owner_id 属主校验
    assert await ledger.get_task("tsk_p0_1", owner_id=42) is not None
    assert await ledger.get_task("tsk_p0_1", owner_id=999) is None

    with pytest.raises(KeyError):
        await ledger.update_task_progress("tsk_p0_1", progress_pct=10, owner_id=999)

    await ledger.update_task_progress("tsk_p0_1", status="running", progress_pct=35, owner_id=42)
    exp_at = datetime.now(timezone.utc) + timedelta(days=3)
    done = await ledger.complete_task(
        "tsk_p0_1",
        artifact=ArtifactRef(
            artifact_uid="art_1",
            filename="out.xlsx",
            mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            size_bytes=1024,
            storage_key="k/out.xlsx",
            expires_at=exp_at,
        ),
        owner_id=42,
    )
    assert done.status == "succeeded"
    assert done.artifact is not None
    assert done.artifact.artifact_uid == "art_1" and done.artifact.artifact_uid != done.task_uid
    assert done.artifact.expires_at is not None

    # 验证底层 DateTime(timezone=False) 行中实际写入的是 naive datetime 且 started_at/finished_at/expires_at 均已落库
    async with sf() as session:
        row = (await session.execute(select(t_task).where(t_task.c.task_uid == "tsk_p0_1"))).mappings().one()
    assert row["started_at"] is not None and row["started_at"].tzinfo is None
    assert row["finished_at"] is not None and row["finished_at"].tzinfo is None
    assert row["expires_at"] is not None and row["expires_at"].tzinfo is None
    assert row["created_at"].tzinfo is None
    assert row["updated_at"].tzinfo is None

    # 测试 fail_task 更新 finished_at 与 owner_id 隔离
    rec2 = AsyncTaskRecord(
        task_uid="tsk_p0_2",
        task_type="export_pdf",
        title="导出PDF",
        status="running",
        conversation_uid="conv_tsk_1",
        owner_id="42",
    )
    await ledger.create_task(rec2)
    with pytest.raises(KeyError):
        await ledger.fail_task("tsk_p0_2", error_message="err", owner_id=999)
    await ledger.fail_task("tsk_p0_2", error_message="渲染失败", owner_id=42)
    async with sf() as session:
        row2 = (await session.execute(select(t_task).where(t_task.c.task_uid == "tsk_p0_2"))).mappings().one()
    assert row2["started_at"] is not None
    assert row2["finished_at"] is not None

    # 验证 CompositeAuditStore 通过 verify_audit_store_contract（搭配标准 SqlAlchemyStoreSuite turn_store）
    from tidaltolabs.agent_runtime_sqlalchemy import SqlAlchemyStoreSuite

    suite = SqlAlchemyStoreSuite.from_engine(engine, table_prefix="cmp_")
    await suite.upgrade_schema()
    comp = CompositeAuditStore(turn_store=suite.audits, tool_store=suite.audits)
    await verify_audit_store_contract(comp, user_id="u_cmp")

    await engine.dispose()


async def test_parent_join_owner_isolation_fail_closed_and_non_nullable_fk_guards() -> None:
    """验证无子表 owner_id 时通过 ParentJoinSpec 过滤/fail-closed、跨租户 FK 拒写及空 conversation_uid 回填。"""
    md = MetaData()
    t_conv = Table(
        "conv_p",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False, unique=True),
        Column("user_id", BigInteger, nullable=False),
    )
    t_conv_no_user = Table(
        "conv_no_user",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False, unique=True),
    )
    # 任务子表无 owner_id 列，仅通过 conversation_id NOT NULL 关联父表
    t_task_child = Table(
        "task_child",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("task_uid", String(64), nullable=False, unique=True),
        Column("task_type", String(32), nullable=False),
        Column("title", String(128), nullable=False),
        Column("status", String(32), nullable=False),
        Column("conversation_id", Integer, ForeignKey("conv_p.id"), nullable=False),
        Column("progress_pct", Integer, nullable=False, default=0),
        Column("created_at", DateTime(timezone=False), nullable=False),
        Column("updated_at", DateTime(timezone=False), nullable=False),
    )
    t_tool_plain = Table(
        "tool_plain",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("conv_no_user.id"), nullable=False),
        Column("audit_uid", String(64), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("tool_name", String(64), nullable=False),
        Column("ok", Integer, nullable=False),
        Column("status", String(32), nullable=False),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    t_msg_empty_conv = Table(
        "msg_empty_conv",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("conv_p.id"), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
    sf = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    async with sf() as session:
        async with session.begin():
            await session.execute(t_conv.insert().values(id=1, conversation_uid="c_u1", user_id=101))
            await session.execute(t_conv.insert().values(id=2, conversation_uid="c_u2", user_id=202))
            await session.execute(t_conv_no_user.insert().values(id=1, conversation_uid="c_nouser"))
            await session.execute(
                t_msg_empty_conv.insert().values(
                    id=1,
                    conversation_id=1,
                    run_id="r_empty_conv",
                    evidence={
                        "turn_audit": {
                            "runId": "r_empty_conv",
                            "conversationUid": "",
                            "userId": "101",
                            "mode": "default",
                        }
                    },
                    created_at=datetime.now(timezone.utc).replace(tzinfo=None),
                )
            )

    # 1. 子表无 owner_id 时通过 ParentJoinSpec(user_id_column="user_id") 完成读写属主隔离与回填
    pj_user = ParentJoinSpec(
        parent_table=t_conv,
        fk_column="conversation_id",
        parent_pk_column="id",
        conversation_uid_column="conversation_uid",
        user_id_column="user_id",
        owner_codec=int,
    )
    ledger_pj = MappedSqlTaskLedgerStore(sf, TableMappingSpec(table=t_task_child, parent_join=pj_user))

    # 1a. 非空 FK 下 conversation_uid 为空或 owner_id 与父表归属不匹配均直接抛出 KeyError
    with pytest.raises(KeyError):
        await ledger_pj.create_task(
            AsyncTaskRecord(
                task_uid="t_missing_conv",
                task_type="pdf",
                title="x",
                status="queued",
                conversation_uid=None,
            )
        )
    with pytest.raises(KeyError):
        await ledger_pj.create_task(
            AsyncTaskRecord(
                task_uid="t_cross_tenant",
                task_type="pdf",
                title="x",
                status="queued",
                conversation_uid="c_u1",
                owner_id="202",
            )
        )

    created = await ledger_pj.create_task(
        AsyncTaskRecord(
            task_uid="t_pj_ok",
            task_type="pdf",
            title="导出",
            status="queued",
            conversation_uid="c_u1",
            owner_id="101",
        )
    )
    assert created.owner_id == "101"
    assert await ledger_pj.get_task("t_pj_ok", owner_id=101) is not None
    assert await ledger_pj.get_task("t_pj_ok", owner_id=202) is None
    assert len(await ledger_pj.list_tasks(owner_id=101)) == 1
    assert await ledger_pj.list_tasks(owner_id=202) == []

    with pytest.raises(KeyError):
        await ledger_pj.update_task_progress("t_pj_ok", status="running", progress_pct=20, owner_id=202)
    with pytest.raises(KeyError):
        await ledger_pj.complete_task("t_pj_ok", owner_id=202)
    with pytest.raises(KeyError):
        await ledger_pj.fail_task("t_pj_ok", error_message="denied", owner_id=202)
    await ledger_pj.update_task_progress("t_pj_ok", status="running", progress_pct=50, owner_id=101)
    done = await ledger_pj.complete_task("t_pj_ok", owner_id=101)
    assert done.status == "succeeded" and done.owner_id == "101"

    # 2. 子表与父表均无 owner/user_id 列时必须 fail-closed
    pj_no_user = ParentJoinSpec(
        parent_table=t_conv_no_user,
        fk_column="conversation_id",
        parent_pk_column="id",
        conversation_uid_column="conversation_uid",
    )
    ledger_unverifiable = MappedSqlTaskLedgerStore(sf, TableMappingSpec(table=t_task_child, parent_join=pj_no_user))
    assert await ledger_unverifiable.get_task("t_pj_ok", owner_id=101) is None
    assert await ledger_unverifiable.list_tasks(owner_id=101) == []
    with pytest.raises(KeyError):
        await ledger_unverifiable.update_task_progress("t_pj_ok", progress_pct=60, owner_id=101)
    with pytest.raises(KeyError):
        await ledger_unverifiable.complete_task("t_pj_ok", owner_id=101)
    with pytest.raises(KeyError):
        await ledger_unverifiable.fail_task("t_pj_ok", error_message="err", owner_id=101)

    tool_unverifiable = MappedSqlToolAuditStore(sf, TableMappingSpec(table=t_tool_plain, parent_join=pj_no_user))
    with pytest.raises(KeyError):
        await tool_unverifiable.record_tool_audit(
            ToolAuditRecord(
                audit_uid="aud_no_conv",
                run_id="r1",
                conversation_uid="",
                user_id="101",
                mode="default",
                phase="act_tools",
                tool_name="sql",
                status="ok",
                ok=True,
            )
        )
    await tool_unverifiable.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_ok",
            run_id="r1",
            conversation_uid="c_nouser",
            user_id="101",
            mode="default",
            phase="act_tools",
            tool_name="sql",
            status="ok",
            ok=True,
        )
    )
    assert await tool_unverifiable.list_tool_audits(user_id=101) == []
    assert len(await tool_unverifiable.list_tool_audits(conversation_uid="c_nouser")) == 1

    # 3. EmbeddedJsonAuditStore 在 JSON 含空 conversation_uid 时仍能从父表回填，且缺省列 adapt_datetime 返回 aware UTC
    emb = EmbeddedJsonAuditStore(
        sf, EmbeddedAuditTableSpec(table=t_msg_empty_conv, conversation_uid_column=None, parent_join=pj_user)
    )
    turns = await emb.list_turn_audits(user_id=101)
    assert len(turns) == 1 and turns[0].conversation_uid == "c_u1"
    missing_col_dt = emb.adapt_datetime("not_exists_col", datetime(2026, 1, 1, 12, 0, 0))
    assert missing_col_dt is not None and missing_col_dt.tzinfo == timezone.utc

    await engine.dispose()


async def _setup_b11_env() -> tuple[Any, async_sessionmaker[AsyncSession], Table, Table, Table, Table, datetime]:
    """构建 b11 宿主演练表结构与初始会话/消息种子数据。"""
    md = MetaData()
    t_conv = Table(
        "conv_b11",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False, unique=True),
        Column("user_id", BigInteger, nullable=False),
    )
    t_msg = Table(
        "msg_b11",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("conv_b11.id"), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("role", String(16), nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    t_tool = Table(
        "tool_b11",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("conv_b11.id"), nullable=False),
        Column("message_id", BigInteger, nullable=True),
        Column("audit_uid", String(64), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("tool_name", String(64), nullable=False),
        Column("ok", Integer, nullable=False),
        Column("status", String(32), nullable=False),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    t_task = Table(
        "task_b11",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("task_uid", String(64), nullable=False, unique=True),
        Column("task_type", String(64), nullable=False),
        Column("title", String(128), nullable=False),
        Column("status", String(32), nullable=False),
        Column("stage", String(64), nullable=True),
        Column("worker_id", String(64), nullable=True),
        Column("error_message", String(256), nullable=True),
        Column("finished_at", DateTime(timezone=False), nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
        Column("updated_at", DateTime(timezone=False), nullable=False),
    )
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
    sf = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
    async with sf() as session:
        async with session.begin():
            await session.execute(t_conv.insert().values(id=1, conversation_uid="c_101", user_id=101))
            await session.execute(t_conv.insert().values(id=2, conversation_uid="c_202", user_id=202))
            await session.execute(
                t_msg.insert().values(
                    id=11,
                    conversation_id=1,
                    run_id="r_shared",
                    role="assistant",
                    evidence={"turn_audit": {"runId": "r_shared", "mode": "default", "status": "succeeded"}},
                    created_at=now_naive,
                )
            )
            await session.execute(
                t_msg.insert().values(
                    id=22,
                    conversation_id=2,
                    run_id="r_shared",
                    role="assistant",
                    evidence={"charts": ["keep_202"]},
                    created_at=now_naive,
                )
            )
    return engine, sf, t_conv, t_msg, t_tool, t_task, now_naive


async def test_b11_p0_parent_user_id_backfill_and_fk_guard() -> None:
    """验证 b11 P0：EmbeddedJsonAuditStore 回填 user_id、FK 收口与 user_id=0 不丢。"""
    engine, sf, t_conv, t_msg, _t_tool, _t_task, now_naive = await _setup_b11_env()
    try:
        pj = ParentJoinSpec(
            parent_table=t_conv,
            fk_column="conversation_id",
            parent_pk_column="id",
            conversation_uid_column="conversation_uid",
            user_id_column="user_id",
            owner_codec=int,
        )
        emb = EmbeddedJsonAuditStore(
            sf,
            EmbeddedAuditTableSpec(
                table=t_msg, conversation_uid_column=None, base_where=[t_msg.c.role == "assistant"], parent_join=pj
            ),
        )

        # list_turn_audits 从父表回填 user_id 与 conversation_uid
        listed = await emb.list_turn_audits(user_id=101)
        assert len(listed) == 1
        assert listed[0].user_id == "101" and listed[0].conversation_uid == "c_101"

        # record_turn_audit 经 parent_join 收口 FK（找不到父会话或空串时 fail-closed 不误改 c_202 行）
        await emb.record_turn_audit(
            TurnAuditRecord(
                run_id="r_shared", conversation_uid="c_101", user_id="101", mode="default", status="succeeded"
            )
        )
        await emb.record_turn_audit(
            TurnAuditRecord(
                run_id="r_shared", conversation_uid="c_not_exists", user_id="999", mode="default", status="succeeded"
            )
        )
        await emb.record_turn_audit(
            TurnAuditRecord(
                run_id="r_shared", conversation_uid="   ", user_id="101", mode="default", status="succeeded"
            )
        )
        async with sf() as session:
            row_22 = (await session.execute(select(t_msg.c.evidence).where(t_msg.c.id == 22))).scalar_one()
            assert row_22 == {"charts": ["keep_202"]}

        # user_id=0 不丢
        async with sf() as session:
            async with session.begin():
                await session.execute(t_conv.insert().values(id=3, conversation_uid="c_zero", user_id=0))
                await session.execute(
                    t_msg.insert().values(
                        id=33,
                        conversation_id=3,
                        run_id="r_zero",
                        role="assistant",
                        evidence={"turn_audit": {"runId": "r_zero", "mode": "default", "status": "succeeded"}},
                        created_at=now_naive,
                    )
                )
        zero_turns = await emb.list_turn_audits(user_id=0)
        assert len(zero_turns) == 1 and zero_turns[0].user_id == "0"
    finally:
        await engine.dispose()


async def test_b11_p0_id_codec_and_mark_interrupted_stage() -> None:
    """验证 b11 P0：encode_id 接线、String/空白 message_uid 不误编码及 mark_interrupted 写 stage。"""
    engine, sf, t_conv, _t_msg, t_tool, t_task, _now_naive = await _setup_b11_env()
    try:
        pj = ParentJoinSpec(
            parent_table=t_conv,
            fk_column="conversation_id",
            parent_pk_column="id",
            conversation_uid_column="conversation_uid",
            user_id_column="user_id",
            owner_codec=int,
        )
        tool_store = MappedSqlToolAuditStore(
            sf,
            TableMappingSpec(
                table=t_tool,
                columns={"message_uid": "message_id"},
                id_codec=int,
                parent_join=pj,
            ),
        )
        await tool_store.record_tool_audit(
            ToolAuditRecord(
                audit_uid="aud_keep_str",
                run_id="r_shared",
                conversation_uid="c_101",
                message_uid="456",
                user_id="101",
                mode="default",
                phase="act_tools",
                tool_name="sql",
                status="ok",
                ok=True,
            )
        )
        async with sf() as session:
            t_row = (await session.execute(select(t_tool))).mappings().one()
            assert t_row["message_id"] == 456
            assert t_row["audit_uid"] == "aud_keep_str"

        ledger = MappedSqlTaskLedgerStore(
            sf,
            TableMappingSpec(table=t_task, status_to_db={"interrupted": "failed"}),
        )
        await ledger.create_task(
            AsyncTaskRecord(task_uid="t_run_int", task_type="pdf", title="导出", status="running", worker_id="w1")
        )
        assert await ledger.mark_interrupted_running_tasks(worker_id="w1") == 1
        reloaded = await ledger.get_task("t_run_int")
        assert reloaded is not None and reloaded.status == "interrupted" and reloaded.stage == "interrupted"

        t_tool_str_msg = Table(
            "tool_str_msg_b11",
            t_conv.metadata,
            Column("id", Integer, primary_key=True, autoincrement=True),
            Column("conversation_id", Integer, ForeignKey("conv_b11.id"), nullable=False),
            Column("message_uid", String(64), nullable=True),
            Column("run_id", String(64), nullable=False),
            Column("mode", String(32), nullable=False),
            Column("tool_name", String(64), nullable=False),
            Column("created_at", DateTime(timezone=False), nullable=False),
        )
        async with engine.begin() as conn:
            await conn.run_sync(t_conv.metadata.create_all)
        str_msg_store = MappedSqlToolAuditStore(
            sf,
            TableMappingSpec(table=t_tool_str_msg, id_codec=int, parent_join=pj),
        )
        await str_msg_store.record_tool_audit(
            ToolAuditRecord(
                audit_uid="aud_str_msg",
                run_id="r_str",
                conversation_uid="c_101",
                message_uid="msg_non_numeric",
                user_id="101",
                mode="default",
                phase="act_tools",
                tool_name="sql",
                status="ok",
                ok=True,
            )
        )
        await tool_store.record_tool_audit(
            ToolAuditRecord(
                audit_uid="aud_blank_msg",
                run_id="r_blank",
                conversation_uid="c_101",
                message_uid="  ",
                user_id="101",
                mode="default",
                phase="act_tools",
                tool_name="sql",
                status="ok",
                ok=True,
            )
        )
        async with sf() as session:
            str_row = (await session.execute(select(t_tool_str_msg))).mappings().one()
            assert str_row["message_uid"] == "msg_non_numeric"
    finally:
        await engine.dispose()


async def _setup_b12_env() -> tuple[
    Any,
    async_sessionmaker[AsyncSession],
    MetaData,
    Table,
    Table,
    Table,
    ParentJoinSpec,
    datetime,
]:
    """构建 b12 批量写入、status_resolver 与契约测试表结构。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    t_conv = Table(
        "conv_b12",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False, unique=True),
        Column("user_id", BigInteger, nullable=False),
    )
    t_msg = Table(
        "msg_b12",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("conv_b12.id"), nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("role", String(16), nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    t_tool = Table(
        "tool_b12",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("conv_b12.id"), nullable=False),
        Column("message_id", BigInteger, nullable=True),
        Column("run_id", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("step_id", String(64), nullable=True),
        Column("tool_name", String(64), nullable=False),
        Column("ok", Boolean, nullable=False),
        Column("error_code", String(64), nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    sf = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    msg_dt = datetime(2026, 1, 2, 3, 4, 5)
    async with sf() as session:
        async with session.begin():
            await session.execute(t_conv.insert().values(id=1, conversation_uid="c_b12", user_id=42))
            await session.execute(
                t_msg.insert().values(
                    id=10,
                    conversation_id=1,
                    run_id="r_b12_legacy",
                    role="assistant",
                    evidence={
                        "turn_audit": {
                            "run_id": "r_b12_legacy",
                            "mode": "default",
                            "status": "succeeded",
                            "phase": "done",
                        }
                    },
                    created_at=msg_dt,
                )
            )
            await session.execute(
                t_msg.insert().values(
                    id=11,
                    conversation_id=1,
                    run_id="r_b12_contract",
                    role="assistant",
                    evidence={},
                    created_at=msg_dt,
                )
            )
    pj = ParentJoinSpec(
        parent_table=t_conv,
        fk_column="conversation_id",
        parent_pk_column="id",
        conversation_uid_column="conversation_uid",
        user_id_column="user_id",
        owner_codec=int,
    )
    return engine, sf, md, t_conv, t_msg, t_tool, pj, msg_dt


def _build_b12_batch_records() -> list[ToolAuditRecord]:
    base_t = datetime(2026, 2, 1, 0, 0, 0, tzinfo=timezone.utc)
    return [
        ToolAuditRecord(
            audit_uid=f"aud_b_{i}",
            run_id="r_batch",
            conversation_uid="c_b12",
            message_uid="10",
            user_id="42",
            mode="default",
            step_id=f"s{i}",
            phase="act_tools",
            tool_name="sql",
            status="ok" if i == 0 else "blocked" if i in (1, 2, 3) else "error",
            ok=(i == 0),
            error_code="FORBIDDEN_SCOPE" if i in (1, 2, 3) else ("SQL_ERR" if i == 4 else None),
            created_at=base_t + timedelta(seconds=i),
        )
        for i in range(5)
    ]


@pytest.mark.asyncio
async def test_b12_embedded_backfill_contract_and_batch_parent_query_count() -> None:
    """校验 verify_audit_store_contract(check_audit_uid=False)、created_at 回填与批量父表查询合并。"""
    engine, sf, _md, _t_conv, t_msg, t_tool, pj, msg_dt = await _setup_b12_env()
    try:
        emb = EmbeddedJsonAuditStore(
            sf,
            EmbeddedAuditTableSpec(
                table=t_msg,
                json_column="evidence",
                nested_key="turn_audit",
                base_where=[t_msg.c.role == "assistant"],
                parent_join=pj,
            ),
        )
        legacy_turns = await emb.list_turn_audits(user_id=42, conversation_uid="c_b12")
        assert len(legacy_turns) == 1
        assert legacy_turns[0].user_id == "42"
        assert legacy_turns[0].created_at == msg_dt.replace(tzinfo=timezone.utc)

        tool_store = MappedSqlToolAuditStore(
            sf,
            TableMappingSpec(table=t_tool, columns={"message_uid": "message_id"}, parent_join=pj, id_codec=int),
        )
        composite = CompositeAuditStore(turn_store=emb, tool_store=tool_store)
        await verify_audit_store_contract(
            composite,
            user_id=42,
            conversation_uid="c_b12",
            run_id="r_b12_contract",
            check_audit_uid=False,
        )

        # 统计批量插入期间对父会话表的 SELECT 次数（5 条同会话工具审计仅查 1 次父表）
        parent_queries = 0

        def _count_parent_select(_conn: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
            nonlocal parent_queries
            sql_upper = statement.lstrip().upper()
            if sql_upper.startswith("SELECT") and "CONV_B12" in sql_upper and "JOIN" not in sql_upper:
                parent_queries += 1

        event.listen(engine.sync_engine, "before_cursor_execute", _count_parent_select)
        try:
            inserted = await composite.record_tool_audits_batch(_build_b12_batch_records())
            assert len(inserted) == 5
            assert parent_queries == 1
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", _count_parent_select)

        blocked_page = await composite.list_tool_audits(
            user_id=42, run_id="r_batch", status="blocked", offset=1, limit=1
        )
        assert len(blocked_page) == 1
        assert blocked_page[0].step_id == "s2" and blocked_page[0].status == "blocked"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_b12_status_resolver_heterogeneous_batch_and_std_audit_batch() -> None:
    """校验自定义 status_resolver、异构字典批量写入与标准 SqlAlchemyAuditStore.record_tool_audits_batch。"""
    engine, sf, md, _t_conv, _t_msg, t_tool, pj, _msg_dt = await _setup_b12_env()
    try:
        resolver_store = MappedSqlToolAuditStore(
            sf,
            TableMappingSpec(table=t_tool, columns={"message_uid": "message_id"}, parent_join=pj, id_codec=int),
            status_resolver=lambda r: "cached" if r["ok"] else ("warn" if r["error_code"] == "SQL_ERR" else "blocked"),
        )
        await resolver_store.record_tool_audits_batch(_build_b12_batch_records())
        warn_rows = await resolver_store.list_tool_audits(user_id=42, run_id="r_batch", status="warn")
        assert len(warn_rows) == 1 and warn_rows[0].step_id == "s4" and warn_rows[0].status == "warn"
        cached_rows = await resolver_store.list_tool_audits(user_id=42, run_id="r_batch", status="cached")
        assert len(cached_rows) == 1 and cached_rows[0].step_id == "s0" and cached_rows[0].status == "cached"

        # 异构列键字典 + Integer ok 列批量写入与粗筛
        t_tool_int_ok = Table(
            "tool_b12_int_ok",
            md,
            Column("id", Integer, primary_key=True, autoincrement=True),
            Column("conversation_id", Integer, ForeignKey("conv_b12.id"), nullable=False),
            Column("run_id", String(64), nullable=False),
            Column("mode", String(32), nullable=False),
            Column("step_id", String(64), nullable=True),
            Column("tool_name", String(64), nullable=False),
            Column("ok", Integer, nullable=False),
            Column("error_code", String(64), nullable=False, server_default=""),
            Column("created_at", DateTime(timezone=False), nullable=False),
        )
        async with engine.begin() as conn:
            await conn.run_sync(md.create_all)
        int_ok_store = MappedSqlToolAuditStore(sf, TableMappingSpec(table=t_tool_int_ok, parent_join=pj))
        het_res = await int_ok_store.record_tool_audits_batch(
            [
                ToolAuditRecord(
                    audit_uid="aud_het_1",
                    run_id="r_het",
                    conversation_uid="c_b12",
                    user_id="42",
                    mode="default",
                    step_id="h1",
                    phase="act_tools",
                    tool_name="sql",
                    status="error",
                    ok=False,
                    error_code="E_FAIL",
                ),
                ToolAuditRecord(
                    audit_uid="aud_het_2",
                    run_id="r_het",
                    conversation_uid="c_b12",
                    user_id="42",
                    mode="default",
                    step_id="h2",
                    phase="act_tools",
                    tool_name="sql",
                    status="error",
                    ok=False,
                    error_code=None,
                ),
            ]
        )
        assert len(het_res) == 2
        assert len(await int_ok_store.list_tool_audits(user_id=42, run_id="r_het", status="error")) == 2

        # 验证标准 SqlAlchemyAuditStore.record_tool_audits_batch
        suite = SqlAlchemyStoreSuite.from_engine(engine, table_prefix="std_b12_")
        await suite.upgrade_schema()
        std_batch = await suite.audits.record_tool_audits_batch(
            [
                ToolAuditRecord(
                    audit_uid="std_aud_1",
                    run_id="std_r1",
                    conversation_uid="std_c1",
                    user_id="42",
                    mode="default",
                    step_id="s1",
                    phase="act_tools",
                    tool_name="sql",
                    status="ok",
                    ok=True,
                ),
                ToolAuditRecord(
                    audit_uid="std_aud_2",
                    run_id="std_r1",
                    conversation_uid="std_c1",
                    user_id="42",
                    mode="default",
                    step_id="s2",
                    phase="act_tools",
                    tool_name="sql",
                    status="ok",
                    ok=True,
                ),
            ]
        )
        assert [r.audit_uid for r in std_batch] == ["std_aud_1", "std_aud_2"]
    finally:
        await engine.dispose()


async def test_rc2_owner_codec_fail_closed_enricher_and_mode_backfill(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证 RC2：非法 owner_id 读取 Fail-Closed、post_sanitizer/row_enricher、mode_column 回填与自增 PK 跳过。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    convs = Table(
        "rc2_conv",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conv_uid", String(64), nullable=False, unique=True),
        Column("user_id", Integer, nullable=False),
        Column("mode", String(32), nullable=False, default="default"),
        Column("title", String(128), nullable=False, default=""),
    )
    msgs = Table(
        "rc2_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("role", String(16), nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    tools = Table(
        "rc2_tool",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("tool_name", String(64), nullable=False),
        Column("ok", Integer, nullable=False),
        Column("error_code", String(64), nullable=True),
        Column("created_at", DateTime(timezone=False), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        await conn.execute(convs.insert().values(id=1, conv_uid="c_rc2", user_id=7, mode="bi", title="t"))
        await conn.execute(
            msgs.insert().values(
                conversation_id=1,
                run_id="r_rc2",
                mode="bi",
                role="assistant",
                # 故意缺少 mode / user_id / conversation_uid，验证均从行与父表自动回填
                evidence={"turn_audit": {"run_id": "r_rc2", "status": "succeeded"}},
                created_at=datetime(2026, 12, 1, 10, 0, 0),
            )
        )

    pj = ParentJoinSpec(
        parent_table=convs,
        fk_column="conversation_id",
        parent_pk_column="id",
        conversation_uid_column="conv_uid",
        user_id_column="user_id",
        owner_codec=int,
    )
    from tidaltolabs.agent_runtime_sqlalchemy import MappedSqlConversationStore

    conv_store = MappedSqlConversationStore(
        engine,
        TableMappingSpec(
            table=convs,
            columns={"conversation_uid": "conv_uid"},
            owner_codec=int,
        ),
    )
    # 非数字 user_id 查询应 Fail-Closed 返回空而非抛 ValueError
    assert await conv_store.get_conversation("c_rc2", user_id="not-an-int") is None
    assert await conv_store.list_conversations(user_id="not-an-int") == []

    emb_store = EmbeddedJsonAuditStore(
        engine,
        EmbeddedAuditTableSpec(
            table=msgs, json_column="evidence", nested_key="turn_audit", mode_column="mode", parent_join=pj
        ),
    )
    assert await emb_store.list_turn_audits(user_id="not-an-int") == []
    turn_rows = await emb_store.list_turn_audits(user_id=7, mode="bi")
    assert len(turn_rows) == 1
    assert turn_rows[0].mode == "bi"
    assert turn_rows[0].user_id == "7"
    assert turn_rows[0].conversation_uid == "c_rc2"

    tool_store = MappedSqlToolAuditStore(
        engine,
        TableMappingSpec(
            table=tools,
            columns={"audit_uid": "id"},
            parent_join=pj,
        ),
        post_sanitizer=lambda rec: rec.model_copy(update={"tool_name": rec.tool_name.lower()}),
        row_enricher=lambda rec, _row: rec.model_copy(update={"metadata": {"enriched": True}}),
    )
    saved = await tool_store.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_str_ignored_for_autoinc_pk",
            run_id="r_rc2",
            conversation_uid="c_rc2",
            user_id="7",
            mode="bi",
            step_id="s1",
            phase="act_tools",
            tool_name="RUN_SQL",
            status="ok",
            ok=True,
        )
    )
    assert saved.tool_name == "run_sql"
    assert await tool_store.list_tool_audits(user_id="not-an-int") == []
    loaded = await tool_store.list_tool_audits(user_id=7, status="ok")
    assert len(loaded) == 1
    assert loaded[0].metadata == {"enriched": True}

    # 验证同时配置 id_codec=int 时仍跳过整型自增主键，且 max_scan_rows 硬上限生效
    tool_store_codec = MappedSqlToolAuditStore(
        engine,
        TableMappingSpec(
            table=tools,
            columns={"audit_uid": "id"},
            parent_join=pj,
            id_codec=int,
        ),
        max_scan_rows=2,
    )
    saved_codec = await tool_store_codec.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_non_int_with_codec",
            run_id="r_rc3",
            conversation_uid="c_rc2",
            user_id="7",
            mode="bi",
            step_id="s2",
            phase="act_tools",
            tool_name="RUN_SQL",
            status="ok",
            ok=True,
        )
    )
    assert saved_codec.run_id == "r_rc3"
    assert tool_store_codec._max_scan_rows == 2
    # 再写入第 3 条记录，验证内存状态过滤真正受 max_scan_rows=2 硬上限截断并打印告警
    await tool_store_codec.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_third_row",
            run_id="r_rc4",
            conversation_uid="c_rc2",
            user_id="7",
            mode="bi",
            step_id="s3",
            phase="act_tools",
            tool_name="RUN_SQL",
            status="ok",
            ok=True,
        )
    )
    import logging as _logging

    with caplog.at_level(_logging.WARNING):
        capped = await tool_store_codec.list_tool_audits(user_id=7, status="ok", limit=10)
    assert len(capped) == 2
    assert any("max_scan_rows=2" in rec.message for rec in caplog.records)

    await engine.dispose()
