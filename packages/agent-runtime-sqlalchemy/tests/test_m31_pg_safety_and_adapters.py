"""M31 SQLAlchemy 事务安全、自动方言探测、Fail-Closed 与拆包守卫综合测试。"""

from __future__ import annotations

import functools
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import (
    JSON,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    inspect,
    select,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker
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
    ConversationStore,
    ScheduledJobRecord,
    SummaryPort,
    TurnHistoryPort,
)
from tidaltolabs.agent_runtime.testing import (
    assert_tool_result_pairing_port_batch_contract,
    verify_conversation_store_contract,
    verify_history_port_contract,
    verify_task_ledger_contract,
    verify_tool_result_pairing_contract,
)

from tidaltolabs.agent_runtime_sqlalchemy import (
    BoundSessionProvider,
    EmbeddedAuditTableSpec,
    EmbeddedJsonAuditStore,
    EngineSessionProvider,
    MappedSqlConversationStore,
    MappedSqlTaskLedgerStore,
    MappedSqlToolAuditStore,
    MessageCodecAdapter,
    MessageCodecTableSpec,
    MessageRowCodec,
    ParentJoinSpec,
    SessionFactoryProvider,
    SqlAlchemyStoreSuite,
    TableMappingSpec,
    coerce_session_provider,
)
from tidaltolabs.agent_runtime_sqlalchemy._utils import _as_utc
from tidaltolabs.agent_runtime_sqlalchemy.session import detect_dialect_name


async def test_detect_dialect_eight_shapes_and_lazy_resolution() -> None:
    """覆盖 8 种工厂/会话自动方言探测、深度上限与不透明工厂首次懒回填。"""
    async_eng = create_async_engine("sqlite+aiosqlite:///:memory:")
    sync_eng = create_engine("sqlite:///:memory:")
    async_sf = async_sessionmaker(async_eng, expire_on_commit=False)
    sync_sf = sessionmaker(bind=sync_eng)
    unbound_sess = AsyncSession()

    class _BindWrapper:
        def __init__(self, bind: Any) -> None:
            self.bind = bind

    class _EngineWrapper:
        def __init__(self, engine: Any) -> None:
            self.engine = engine

    class _DeepNode:
        def __init__(self, child: Any) -> None:
            self.bind = child

    deep_chain: Any = async_eng
    for _ in range(6):
        deep_chain = _DeepNode(deep_chain)

    try:
        # 1. AsyncEngine
        assert detect_dialect_name(async_eng) == "sqlite"
        # 2. sync Engine
        assert detect_dialect_name(sync_eng) == "sqlite"
        # 3. async_sessionmaker
        assert detect_dialect_name(async_sf) == "sqlite"
        # 4. sync sessionmaker
        assert detect_dialect_name(sync_sf) == "sqlite"
        # 5. bound AsyncSession
        async with async_sf() as bound_sess:
            assert detect_dialect_name(bound_sess) == "sqlite"
            # 6. unbound AsyncSession 安全不抛 UnboundExecutionError
            assert detect_dialect_name(unbound_sess) is None
            assert BoundSessionProvider(unbound_sess).dialect_name == "unknown"
            # 7. functools.partial 包装会话构造器
            partial_factory = functools.partial(AsyncSession, bind=async_eng)
            assert detect_dialect_name(partial_factory) == "sqlite"
            assert isinstance(coerce_session_provider(partial_factory), SessionFactoryProvider)
            assert coerce_session_provider(partial_factory).dialect_name == "sqlite"
            # 8. 不透明 lambda 工厂：构造期回退安全中性 unknown，首次读写会话懒回填为 sqlite
            opaque_sfp = SessionFactoryProvider(lambda: async_sf())
            assert opaque_sfp.dialect_name == "unknown"
            assert opaque_sfp._dialect_resolved is False
            async with opaque_sfp.read_session():
                pass
            assert opaque_sfp.dialect_name == "sqlite"
            assert opaque_sfp._dialect_resolved is True

        # write_session 懒回填同样生效
        opaque_write_sfp = SessionFactoryProvider(lambda: async_sf())
        assert opaque_write_sfp.dialect_name == "unknown"
        async with opaque_write_sfp.write_session():
            pass
        assert opaque_write_sfp.dialect_name == "sqlite"

        # 额外边界：.bind / .engine 包装与递归深度 > 4 截断
        assert detect_dialect_name(_BindWrapper(sync_eng)) == "sqlite"
        assert detect_dialect_name(_EngineWrapper(async_eng)) == "sqlite"
        assert detect_dialect_name(deep_chain) is None
    finally:
        await unbound_sess.close()
        sync_eng.dispose()
        await async_eng.dispose()


def test_as_utc_parses_trailing_z_for_py310() -> None:
    """验证 _as_utc 正确解析 Python 3.10 不原生支持的尾随 Z/z 时间戳及空串。"""
    dt_upper = _as_utc("2026-12-19T11:22:00Z")
    dt_lower = _as_utc("2026-12-19T11:22:00z")
    assert dt_upper == datetime(2026, 12, 19, 11, 22, 0, tzinfo=timezone.utc)
    assert dt_lower == dt_upper
    assert _as_utc("   ") is None
    assert _as_utc(None) is None


async def test_upgrade_schema_include_and_engine_provider_autowire() -> None:
    """验证 upgrade_schema(include=('turn_audit',)) 仅建 2 表且自动关联 EngineSessionProvider.engine。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        ep = EngineSessionProvider(engine)
        suite = SqlAlchemyStoreSuite.from_session_provider(ep, include=("turn_audit",))
        assert suite.engine is engine
        assert suite.tables.included_suffixes == ("turn_audit",)

        ver = await suite.upgrade_schema()
        assert ver == 1
        assert await suite.get_schema_version() == 1

        async with engine.connect() as conn:
            names = await conn.run_sync(lambda sc: set(inspect(sc).get_table_names()))
        assert names == {"agent_schema_version", "agent_turn_audit"}

        # 显式传入 include 覆盖默认集合
        suite_full = SqlAlchemyStoreSuite.from_engine(engine, table_prefix="sub_")
        await suite_full.upgrade_schema(include=("turn_audit",))
        async with engine.connect() as conn:
            sub_names = await conn.run_sync(
                lambda sc: {n for n in inspect(sc).get_table_names() if n.startswith("sub_")}
            )
        assert sub_names == {"sub_schema_version", "sub_turn_audit"}
    finally:
        await engine.dispose()


async def test_bound_session_savepoint_and_conversation_contracts() -> None:
    """验证 BoundSessionProvider SAVEPOINT 隔离冲突不破坏外层事务，以及新端口契约全通过。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    suite = SqlAlchemyStoreSuite.from_engine(engine)
    await suite.upgrade_schema()

    md = MetaData()
    outer_tbl = Table(
        "outer_tx_guard",
        md,
        Column("id", Integer, primary_key=True),
        Column("tag", String(32), nullable=False),
    )
    mapped_conv_tbl = Table(
        "m_conv_sp",
        md,
        Column("conversation_uid", String(64), primary_key=True),
        Column("user_id", String(64), nullable=False),
        Column("title", String(128), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    # 先验证标准 Store 的完整端口契约（跨用户隔离、SummaryPort、ToolResultPairingPort 批量覆写）
    assert isinstance(suite.conversations, ConversationStore)
    assert isinstance(suite.conversations, SummaryPort)
    assert isinstance(suite.conversations, TurnHistoryPort)
    await verify_conversation_store_contract(suite.conversations, user_id="u_alice", other_user_id="u_bob")
    await verify_tool_result_pairing_contract(
        suite.conversations, suite.conversations, check_placeholder_protection=True
    )
    await assert_tool_result_pairing_port_batch_contract(suite.conversations, suite.conversations)

    # 外层事务内执行多路冲突写入，验证 SAVEPOINT 回滚后外层写入仍可正常提交
    sf = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    async with sf() as ext_sess:
        async with ext_sess.begin():
            await ext_sess.execute(outer_tbl.insert().values(id=1, tag="outer_alive"))
            bsp = BoundSessionProvider(ext_sess, use_savepoint=True)
            sp_suite = SqlAlchemyStoreSuite.from_session_provider(bsp)

            # 1. create_conversation 跨用户冲突抛 ConversationAccessError，不毁掉外层事务
            await sp_suite.conversations.create_conversation("c_sp", user_id="u1", title="v1")
            with pytest.raises(ConversationAccessError):
                await sp_suite.conversations.create_conversation("c_sp", user_id="u2", title="evil")
            # 同用户更新仍成功
            c_up = await sp_suite.conversations.create_conversation("c_sp", user_id="u1", title="v2")
            assert c_up.title == "v2"

            # 2. append_delivery_message_atomic 重复 task_uid 命中返回 False
            card = CanonicalMessage(id="dlv_1", role="assistant", blocks=[TextBlock(text="card")])
            assert await sp_suite.conversations.append_delivery_message_atomic("c_sp", card, "tk_dup") is True
            assert await sp_suite.conversations.append_delivery_message_atomic("c_sp", card, "tk_dup") is False

            # 3. upsert_job 冲突与越权拦截
            now = datetime.now(timezone.utc)
            await sp_suite.schedules.upsert_job(
                ScheduledJobRecord(
                    job_uid="j_sp",
                    name="job1",
                    interval_seconds=60,
                    next_run_at=now + timedelta(minutes=1),
                    prompt="p",
                    owner_id="u1",
                )
            )
            with pytest.raises(PermissionError):
                await sp_suite.schedules.upsert_job(
                    ScheduledJobRecord(
                        job_uid="j_sp",
                        name="job_evil",
                        interval_seconds=60,
                        next_run_at=now + timedelta(minutes=1),
                        prompt="p",
                        owner_id="u2",
                    )
                )

            # 4. MappedSqlConversationStore 冲突不破坏外层事务
            m_conv = MappedSqlConversationStore(bsp, TableMappingSpec(table=mapped_conv_tbl))
            await m_conv.create_conversation("mc_1", user_id="u1", title="t1")
            with pytest.raises(ConversationAccessError):
                await m_conv.create_conversation("mc_1", user_id="u2", title="bad")

            # 5. Audit 重复 upsert（含批内重复 audit_uid）
            t_rec = TurnAuditRecord(run_id="r_sp", conversation_uid="c_sp", user_id="u1", status="succeeded")
            await sp_suite.audits.record_turn_audit(t_rec)
            await sp_suite.audits.record_turn_audit(t_rec.model_copy(update={"total_steps": 4}))

    async with engine.connect() as conn:
        tag = (await conn.execute(select(outer_tbl.c.tag).where(outer_tbl.c.id == 1))).scalar_one()
    assert tag == "outer_alive"

    # 真实触发非 PG/SQLite 的 SAVEPOINT 回退路径（monkeypatch executor_dialect_name 返回 mysql）
    from tidaltolabs.agent_runtime_sqlalchemy.stores import audit as audit_mod

    mp = pytest.MonkeyPatch()
    mp.setattr(audit_mod, "executor_dialect_name", lambda _exec, _fb: "mysql")
    try:
        fb_t0 = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        fb_t1 = fb_t0 + timedelta(hours=2)
        await suite.audits.record_turn_audit(
            TurnAuditRecord(
                run_id="r_mysql_fb",
                conversation_uid="c_sp",
                user_id="u1",
                status="succeeded",
                total_steps=1,
                created_at=fb_t0,
            )
        )
        fb_turn_upd = await suite.audits.record_turn_audit(
            TurnAuditRecord(
                run_id="r_mysql_fb",
                conversation_uid="c_sp",
                user_id="u1",
                status="succeeded",
                total_steps=9,
                created_at=fb_t1,
            )
        )
        assert fb_turn_upd.total_steps == 9
        assert fb_turn_upd.created_at == fb_t0

        await suite.audits.record_tool_audit(
            ToolAuditRecord(
                audit_uid="aud_fb_1",
                run_id="r_mysql_fb",
                conversation_uid="c_sp",
                user_id="u1",
                tool_name="sql_v1",
                status="ok",
                ok=True,
                created_at=fb_t0,
            )
        )
        fb_batch = await suite.audits.record_tool_audits_batch(
            [
                ToolAuditRecord(
                    audit_uid="aud_fb_1",
                    run_id="r_mysql_fb",
                    conversation_uid="c_sp",
                    user_id="u1",
                    tool_name="sql_v2",
                    status="ok",
                    ok=True,
                    created_at=fb_t1,
                ),
                ToolAuditRecord(
                    audit_uid="aud_fb_2",
                    run_id="r_mysql_fb",
                    conversation_uid="c_sp",
                    user_id="u1",
                    tool_name="sql_new",
                    status="ok",
                    ok=True,
                    created_at=fb_t1,
                ),
            ]
        )
        fb_by_id = {r.audit_uid: r for r in fb_batch}
        assert fb_by_id["aud_fb_1"].tool_name == "sql_v2"
        assert fb_by_id["aud_fb_1"].created_at == fb_t0
        assert fb_by_id["aud_fb_2"].tool_name == "sql_new"
    finally:
        mp.undo()

    # 非恒等 owner_codec（如 "u_42" -> 42）在 MappedSqlConversationStore 幂等二次创建不得误报越权
    mapped_int_conv = Table(
        "m_conv_non_id_codec",
        md,
        Column("conversation_uid", String(64), primary_key=True),
        Column("user_id", Integer, nullable=False),
        Column("title", String(128), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
    non_id_store = MappedSqlConversationStore(
        engine,
        TableMappingSpec(
            table=mapped_int_conv,
            owner_codec=lambda u: int(str(u).removeprefix("u_")),
        ),
    )
    c_first = await non_id_store.create_conversation("mc_nonid", user_id="u_42", title="v1")
    c_second = await non_id_store.create_conversation("mc_nonid", user_id="u_42", title="v2")
    assert c_first.user_id == 42 and c_second.title == "v2"
    with pytest.raises(ConversationAccessError):
        await non_id_store.create_conversation("mc_nonid", user_id="u_99", title="evil")

    await engine.dispose()


async def test_mapped_task_ledger_flat_artifact_uid_fail_closed_and_compat(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证扁平模式缺 artifact_uid 默认抛错、兼容开关放行告警与现代扁平表读写。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    task_legacy = Table(
        "t_legacy_flat",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("task_uid", String(64), unique=True, nullable=False),
        Column("task_type", String(32), nullable=False),
        Column("title", String(128), nullable=False),
        Column("status", String(32), nullable=False),
        Column("owner_id", Integer, nullable=True),
        Column("stage", String(32), nullable=True),
        Column("progress_pct", Integer, nullable=False, default=0),
        Column("storage_key", String(256), nullable=True),
        Column("file_name", String(128), nullable=True),
        Column("file_mime", String(64), nullable=True),
        Column("file_size_bytes", Integer, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    task_legacy_conv = Table(
        "t_legacy_flat_conv",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("task_uid", String(64), unique=True, nullable=False),
        Column("conversation_uid", String(64), nullable=True),
        Column("task_type", String(32), nullable=False),
        Column("title", String(128), nullable=False),
        Column("status", String(32), nullable=False),
        Column("owner_id", Integer, nullable=True),
        Column("stage", String(32), nullable=True),
        Column("progress_pct", Integer, nullable=False, default=0),
        Column("storage_key", String(256), nullable=True),
        Column("file_name", String(128), nullable=True),
        Column("file_mime", String(64), nullable=True),
        Column("file_size_bytes", Integer, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    task_modern = Table(
        "t_modern_flat",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("task_uid", String(64), unique=True, nullable=False),
        Column("task_type", String(32), nullable=False),
        Column("title", String(128), nullable=False),
        Column("status", String(32), nullable=False),
        Column("owner_id", Integer, nullable=True),
        Column("stage", String(32), nullable=True),
        Column("progress_pct", Integer, nullable=False, default=0),
        Column("artifact_uid", String(64), nullable=True),
        Column("storage_key", String(256), nullable=True),
        Column("file_name", String(128), nullable=True),
        Column("file_mime", String(64), nullable=True),
        Column("file_size_bytes", Integer, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    art = ArtifactRef(
        artifact_uid="real_art_999",
        filename="a.txt",
        mime_type="text/plain",
        size_bytes=5,
        storage_key="k/a.txt",
    )
    try:
        # 1. 默认 Fail-Closed：create_task / complete_task / get_task 均拒伪造
        strict_ledger = MappedSqlTaskLedgerStore(engine, TableMappingSpec(table=task_legacy, owner_codec=int))
        with pytest.raises(ValueError, match="artifact_uid"):
            await strict_ledger.create_task(
                AsyncTaskRecord(task_uid="tsk_no_art_col", task_type="pdf", title="t", status="succeeded", artifact=art)
            )
        await strict_ledger.create_task(
            AsyncTaskRecord(
                task_uid="tsk_blank_owner",
                task_type="pdf",
                title="t",
                status="queued",
                owner_id="   ",  # 空串/空白必须归一化为 None，不触发 int("   ") 崩溃
            )
        )
        loaded_blank = await strict_ledger.get_task("tsk_blank_owner")
        assert loaded_blank is not None and loaded_blank.owner_id is None
        with pytest.raises(ValueError, match="artifact_uid"):
            await strict_ledger.complete_task("tsk_blank_owner", artifact=art)

        now = datetime.now(timezone.utc)
        async with engine.begin() as conn:
            await conn.execute(
                task_legacy.insert().values(
                    task_uid="tsk_raw_legacy",
                    task_type="pdf",
                    title="legacy",
                    status="succeeded",
                    storage_key="legacy/a.txt",
                    created_at=now,
                    updated_at=now,
                )
            )
        with pytest.raises(ValueError, match="artifact_uid"):
            await strict_ledger.get_task("tsk_raw_legacy")

        # 2. 显式开启 allow_legacy_task_uid_artifact_fallback=True 放行并记录 warning
        compat_ledger = MappedSqlTaskLedgerStore(
            engine,
            TableMappingSpec(table=task_legacy, owner_codec=int),
            allow_legacy_task_uid_artifact_fallback=True,
        )
        with caplog.at_level(logging.WARNING):
            compat_row = await compat_ledger.get_task("tsk_raw_legacy")
        assert compat_row is not None and compat_row.artifact is not None
        assert compat_row.artifact.artifact_uid == "tsk_raw_legacy"
        assert any("artifact_uid" in rec.message for rec in caplog.records)

        # 2b. 含 conversation_uid 的存量扁平表：check_artifact_uid=True 断言失败，关闭强校验后 100% 跑通契约套件
        compat_conv_ledger = MappedSqlTaskLedgerStore(
            engine,
            TableMappingSpec(table=task_legacy_conv, owner_codec=int),
            allow_legacy_task_uid_artifact_fallback=True,
        )
        with pytest.raises(AssertionError):
            await verify_task_ledger_contract(compat_conv_ledger, owner_id="101")
        await verify_task_ledger_contract(compat_conv_ledger, owner_id="101", check_artifact_uid=False)

        # 3. 现代扁平表在 create_task 即写入全部扁平列并真实回读（owner_id=0 不丢）
        modern_ledger = MappedSqlTaskLedgerStore(engine, TableMappingSpec(table=task_modern, owner_codec=int))
        created_modern = await modern_ledger.create_task(
            AsyncTaskRecord(
                task_uid="tsk_modern_1",
                task_type="pdf",
                title="modern",
                status="succeeded",
                owner_id="0",
                artifact=art,
            )
        )
        assert created_modern.owner_id == "0"
        assert created_modern.artifact is not None
        assert created_modern.artifact.artifact_uid == "real_art_999"
        assert created_modern.artifact.storage_key == "k/a.txt"
    finally:
        await engine.dispose()


async def test_mapped_tool_audit_blank_owner_dedupe_and_json_artifact_keep() -> None:
    """验证空串 user_id 写路径防崩、批内按 audit_uid 去重及 JSON 列 artifact 防覆写。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    tool_int_owner = Table(
        "t_tool_int_owner",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("run_id", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("tool_name", String(64), nullable=False),
        Column("user_id", Integer, nullable=True),
    )
    task_json = Table(
        "t_json_art",
        md,
        Column("task_uid", String(64), primary_key=True),
        Column("task_type", String(32), nullable=False),
        Column("title", String(64), nullable=False),
        Column("status", String(32), nullable=False),
        Column("artifact", JSON, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    art = ArtifactRef(
        artifact_uid="real_art_999",
        filename="a.txt",
        mime_type="text/plain",
        size_bytes=5,
        storage_key="k/a.txt",
    )
    try:
        tool_store = MappedSqlToolAuditStore(engine, TableMappingSpec(table=tool_int_owner, owner_codec=int))
        await tool_store.record_tool_audit(
            ToolAuditRecord(
                audit_uid="aud_empty_uid",
                run_id="r_e",
                conversation_uid="c_e",
                user_id="  ",
                mode="default",
                tool_name="sql",
                status="ok",
                ok=True,
            )
        )
        async with engine.connect() as conn:
            raw_user = (await conn.execute(select(tool_int_owner.c.user_id))).scalar_one()
        assert raw_user is None

        dedup_batch = await tool_store.record_tool_audits_batch(
            [
                ToolAuditRecord(
                    audit_uid="m_dup",
                    run_id="r_d",
                    conversation_uid="c_e",
                    user_id="7",
                    mode="default",
                    tool_name="old_name",
                    status="ok",
                    ok=True,
                ),
                ToolAuditRecord(
                    audit_uid="m_dup",
                    run_id="r_d",
                    conversation_uid="c_e",
                    user_id="7",
                    mode="default",
                    tool_name="new_name",
                    status="ok",
                    ok=True,
                ),
            ]
        )
        assert len(dedup_batch) == 1 and dedup_batch[0].tool_name == "new_name"

        json_ledger = MappedSqlTaskLedgerStore(engine, TableMappingSpec(table=task_json))
        with pytest.raises(ValueError, match="artifact_uid"):
            await json_ledger.create_task(
                AsyncTaskRecord(
                    task_uid="tsk_blank_art",
                    task_type="pdf",
                    title="t",
                    status="queued",
                    artifact=art.model_copy(update={"artifact_uid": "   "}),
                )
            )
        await json_ledger.create_task(
            AsyncTaskRecord(task_uid="tsk_keep_art", task_type="pdf", title="keep", status="running", artifact=art)
        )
        kept_done = await json_ledger.complete_task("tsk_keep_art", artifact=None)
        assert kept_done.artifact is not None and kept_done.artifact.artifact_uid == "real_art_999"
    finally:
        await engine.dispose()


async def test_all_adapters_missing_filter_columns_fail_closed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证全适配器缺失过滤列时一律 Fail-Closed 返回空/0 并打 warning。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    bare_conv = Table(
        "bare_conv",
        md,
        Column("conversation_uid", String(64), primary_key=True),
        Column("user_id", String(64), nullable=False),
    )
    bare_task = Table(
        "bare_task",
        md,
        Column("task_uid", String(64), primary_key=True),
        Column("task_type", String(32), nullable=False),
        Column("title", String(64), nullable=False),
        Column("status", String(32), nullable=False),
    )
    bare_tool = Table(
        "bare_tool",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("run_id", String(64), nullable=False),
        Column("mode", String(32), nullable=False),
        Column("tool_name", String(64), nullable=False),
    )
    staged_task = Table(
        "staged_task",
        md,
        Column("task_uid", String(64), primary_key=True),
        Column("task_type", String(32), nullable=False),
        Column("title", String(64), nullable=False),
        Column("status", String(32), nullable=False),
        Column("stage", String(32), nullable=True),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        await conn.execute(bare_conv.insert().values(conversation_uid="c1", user_id="u1"))
        await conn.execute(bare_task.insert().values(task_uid="t1", task_type="x", title="x", status="running"))
        await conn.execute(bare_tool.insert().values(run_id="r1", mode="data", tool_name="sql"))
        await conn.execute(
            staged_task.insert(),
            [
                {"task_uid": "s_fail", "task_type": "x", "title": "fail", "status": "failed", "stage": "render"},
                {"task_uid": "s_int", "task_type": "x", "title": "int", "status": "failed", "stage": "interrupted"},
            ],
        )

    with caplog.at_level(logging.WARNING):
        # 1. MappedSqlConversationStore 缺 mode / group_name
        conv_store = MappedSqlConversationStore(engine, TableMappingSpec(table=bare_conv))
        assert await conv_store.list_conversations("u1", mode="data") == []
        assert await conv_store.list_conversations("u1", group_name="g1") == []

        # 2. MappedSqlTaskLedgerStore 缺 conversation_uid / owner_id / worker_id / stage
        task_store = MappedSqlTaskLedgerStore(
            engine,
            TableMappingSpec(table=bare_task, status_to_db={"interrupted": "failed"}),
        )
        assert await task_store.list_tasks(conversation_uid="c1") == []
        assert await task_store.get_task("t1", owner_id="u1") is None
        assert await task_store.list_tasks(owner_id="u1") == []
        assert await task_store.mark_interrupted_running_tasks(worker_id="w1") == 0
        assert await task_store.list_tasks(status="interrupted") == []

        # 有 stage 列时仅返回 stage == "interrupted" 行，不混入普通 failed 行
        staged_store = MappedSqlTaskLedgerStore(
            engine,
            TableMappingSpec(table=staged_task, status_to_db={"interrupted": "failed"}),
        )
        int_rows = await staged_store.list_tasks(status="interrupted")
        assert [r.task_uid for r in int_rows] == ["s_int"]

        # 3. MappedSqlToolAuditStore 缺 user_id / conversation_uid / run_id / mode
        tool_store = MappedSqlToolAuditStore(engine, TableMappingSpec(table=bare_tool))
        assert await tool_store.list_tool_audits(user_id="u1") == []
        assert await tool_store.list_tool_audits(conversation_uid="c1") == []
        tool_no_run = MappedSqlToolAuditStore(
            engine,
            TableMappingSpec(table=bare_tool, columns={"run_id": "missing_run", "mode": "missing_mode"}),
        )
        assert await tool_no_run.list_tool_audits(run_id="r1") == []
        assert await tool_no_run.list_tool_audits(mode="data") == []

    assert any("Fail-Closed" in rec.message for rec in caplog.records)
    await engine.dispose()


async def test_audit_store_tool_post_sanitizer_and_duplicate_batch_idempotency() -> None:
    """验证 tool_post_sanitizer 透传与批内重复 audit_uid 后写覆盖先写幂等性。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    suite = SqlAlchemyStoreSuite.from_engine(
        engine,
        tool_post_sanitizer=lambda rec: rec.model_copy(update={"tool_name": f"san_{rec.tool_name}"}),
    )
    await suite.upgrade_schema()

    t0 = datetime(2026, 2, 1, 0, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=3)
    single = await suite.audits.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_s1",
            run_id="r1",
            conversation_uid="c1",
            user_id="u1",
            tool_name="sql",
            status="ok",
            ok=True,
            created_at=t0,
        )
    )
    assert single.tool_name == "san_sql"
    # 再次 UPSERT 相同 audit_uid 必须保留首次 created_at
    single_upd = await suite.audits.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_s1",
            run_id="r1",
            conversation_uid="c1",
            user_id="u1",
            tool_name="sql_v2",
            status="ok",
            ok=True,
            created_at=t1,
        )
    )
    assert single_upd.tool_name == "san_sql_v2" and single_upd.created_at == t0

    # TurnAudit UPSERT 同样保留首次 created_at
    await suite.audits.record_turn_audit(
        TurnAuditRecord(
            run_id="rt_ts", conversation_uid="c1", user_id="u1", status="succeeded", total_steps=1, created_at=t0
        )
    )
    rt_upd = await suite.audits.record_turn_audit(
        TurnAuditRecord(
            run_id="rt_ts", conversation_uid="c1", user_id="u1", status="succeeded", total_steps=6, created_at=t1
        )
    )
    assert rt_upd.total_steps == 6 and rt_upd.created_at == t0

    batch_res = await suite.audits.record_tool_audits_batch(
        [
            ToolAuditRecord(
                audit_uid="aud_dup",
                run_id="r1",
                conversation_uid="c1",
                user_id="u1",
                tool_name="v1",
                latency_ms=10,
                status="ok",
                ok=True,
            ),
            ToolAuditRecord(
                audit_uid="aud_other",
                run_id="r1",
                conversation_uid="c1",
                user_id="u1",
                tool_name="other",
                latency_ms=20,
                status="ok",
                ok=True,
            ),
            ToolAuditRecord(
                audit_uid="aud_dup",
                run_id="r1",
                conversation_uid="c1",
                user_id="u1",
                tool_name="v2",
                latency_ms=99,
                status="ok",
                ok=True,
            ),
        ]
    )
    assert len(batch_res) == 2
    by_id = {r.audit_uid: r for r in batch_res}
    assert by_id["aud_dup"].tool_name == "san_v2"
    assert by_id["aud_dup"].latency_ms == 99
    assert by_id["aud_other"].tool_name == "san_other"

    # 重复执行整批完全幂等且保留首次 created_at
    batch_again = await suite.audits.record_tool_audits_batch(
        [
            ToolAuditRecord(
                audit_uid="aud_dup",
                run_id="r1",
                conversation_uid="c1",
                user_id="u1",
                tool_name="v3",
                latency_ms=123,
                status="ok",
                ok=True,
                created_at=t1,
            )
        ]
    )
    assert batch_again[0].tool_name == "san_v3" and batch_again[0].latency_ms == 123
    assert batch_again[0].created_at == by_id["aud_dup"].created_at

    # from_session_provider 入口同样透传 tool_post_sanitizer
    suite2 = SqlAlchemyStoreSuite.from_session_provider(
        EngineSessionProvider(engine),
        tool_post_sanitizer=lambda rec: rec.model_copy(update={"pack": "custom_pack"}),
    )
    s2 = await suite2.audits.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_s2",
            run_id="r1",
            conversation_uid="c1",
            user_id="u1",
            tool_name="x",
            status="ok",
            ok=True,
        )
    )
    assert s2.pack == "custom_pack"
    await engine.dispose()


async def test_embedded_json_600_other_tenant_no_starvation_and_warnings(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证 EmbeddedJsonAuditStore SQL 下推过滤在 600 条他租户干扰行下不饿死、双引号键转义及未命中告警。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    msg_json = Table(
        "emb_600_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("run_id", String(64), nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    conv_tbl = Table(
        "emb_conv",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), unique=True, nullable=False),
        Column("user_id", Integer, nullable=False),
    )
    msg_pj = Table(
        "emb_pj_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, nullable=False),
        Column("run_id", String(64), nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    msg_quote = Table(
        "emb_quote_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("run_id", String(64), nullable=False),
        Column("evidence", JSON, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        base_dt = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
        rows: list[dict[str, Any]] = [
            {
                "run_id": "r_target",
                "evidence": {
                    "turn_audit": {
                        "runId": "r_target",
                        "conversationUid": "c_target",
                        "userId": 42,
                        "mode": "data",
                        "status": "succeeded",
                    }
                },
                "created_at": base_dt,
            }
        ]
        for i in range(600):
            rows.append(
                {
                    "run_id": f"r_other_{i}",
                    "evidence": {
                        "turn_audit": {
                            "runId": f"r_other_{i}",
                            "conversationUid": f"c_other_{i}",
                            "userId": "999",
                            "mode": "ops",
                            "status": "failed",
                        }
                    },
                    "created_at": base_dt + timedelta(seconds=i + 1),
                }
            )
        await conn.execute(msg_json.insert(), rows)
        await conn.execute(
            msg_quote.insert().values(
                run_id="r_quote",
                evidence={
                    'a"b': {
                        "runId": "r_quote",
                        "conversationUid": "c_q",
                        "userId": "42",
                        "mode": "data",
                        "status": "succeeded",
                    }
                },
                created_at=base_dt,
            )
        )

    try:
        emb = EmbeddedJsonAuditStore(
            engine,
            EmbeddedAuditTableSpec(
                table=msg_json,
                json_column="evidence",
                nested_key="turn_audit",
                conversation_uid_column=None,
                user_id_column=None,
                mode_column=None,
            ),
        )
        found = await emb.list_turn_audits(
            user_id="42", conversation_uid="c_target", mode="data", status="succeeded", limit=10
        )
        assert len(found) == 1 and found[0].run_id == "r_target"

        # 含双引号的 nested_key 在 SQLite 下必须安全转义并命中
        emb_quote = EmbeddedJsonAuditStore(
            engine,
            EmbeddedAuditTableSpec(
                table=msg_quote,
                json_column="evidence",
                nested_key='a"b',
                conversation_uid_column=None,
                user_id_column=None,
                mode_column=None,
            ),
        )
        q_found = await emb_quote.list_turn_audits(
            user_id="42", conversation_uid="c_q", mode="data", status="succeeded", limit=10
        )
        assert len(q_found) == 1 and q_found[0].run_id == "r_quote"

        pj = ParentJoinSpec(
            parent_table=conv_tbl,
            fk_column="conversation_id",
            parent_pk_column="id",
            conversation_uid_column="conversation_uid",
            user_id_column="user_id",
            owner_codec=int,
        )
        emb_pj = EmbeddedJsonAuditStore(engine, EmbeddedAuditTableSpec(table=msg_pj, parent_join=pj))
        with caplog.at_level(logging.WARNING):
            await emb.record_turn_audit(
                TurnAuditRecord(run_id="no_such_run", conversation_uid="c", user_id="42", status="succeeded")
            )
            await emb_pj.record_turn_audit(
                TurnAuditRecord(run_id="r1", conversation_uid="  ", user_id="42", status="succeeded")
            )
            await emb_pj.record_turn_audit(
                TurnAuditRecord(run_id="r1", conversation_uid="missing_conv", user_id="42", status="succeeded")
            )
            await emb_pj.record_turn_audit(
                TurnAuditRecord(run_id="r1", conversation_uid="c_x", user_id="not-an-int", status="succeeded")
            )
        assert any("未命中目标消息行" in r.message for r in caplog.records)
        assert any("缺少 conversation_uid" in r.message for r in caplog.records)
        assert any("未找到父会话记录" in r.message for r in caplog.records)
        assert any("无法按 parent_join.owner_codec 编码" in r.message for r in caplog.records)
    finally:
        await engine.dispose()


async def test_embedded_json_bool_blank_wrapped_type_and_non_json_fail_closed() -> None:
    """验证 SQLite 布尔 false/true 不撞 '0'/'1'、空串 runId 排除、nested_key=None、TypeDecorator 及非 JSON 列。"""
    from sqlalchemy.types import TypeDecorator

    class _OuterJson(TypeDecorator[Any]):
        impl = JSON
        cache_ok = True

    class _WrappedJson(_OuterJson):
        impl = _OuterJson  # type: ignore[assignment]
        cache_ok = True

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    msg_text = Table(
        "emb_text_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("run_id", String(64), nullable=False),
        Column("evidence", Text, nullable=True),
    )
    msg_edge = Table(
        "emb_edge_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("run_id", String(64), nullable=False),
        Column("evidence", _WrappedJson, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        ed_dt = datetime(2026, 3, 1, 0, 0, 0, tzinfo=timezone.utc)
        await conn.execute(
            msg_edge.insert(),
            [
                {
                    "run_id": "r_int0",
                    "evidence": {
                        "runId": "r_int0",
                        "conversationUid": "c_edge",
                        "userId": 0,
                        "mode": "data",
                        "status": "succeeded",
                    },
                    "created_at": ed_dt,
                },
                {
                    "run_id": "r_str0",
                    "evidence": {
                        "runId": "r_str0",
                        "conversationUid": "c_edge",
                        "userId": "0",
                        "mode": "data",
                        "status": "succeeded",
                    },
                    "created_at": ed_dt + timedelta(seconds=1),
                },
                {
                    "run_id": "r_false",
                    "evidence": {
                        "runId": "r_false",
                        "conversationUid": "c_edge",
                        "userId": False,
                        "mode": "data",
                        "status": "succeeded",
                    },
                    "created_at": ed_dt + timedelta(seconds=2),
                },
                {
                    "run_id": "r_true",
                    "evidence": {
                        "runId": "r_true",
                        "conversationUid": "c_edge",
                        "userId": True,
                        "mode": "data",
                        "status": "succeeded",
                    },
                    "created_at": ed_dt + timedelta(seconds=3),
                },
                {
                    "run_id": "r_blank",
                    "evidence": {
                        "runId": "   ",
                        "conversationUid": "c_edge",
                        "userId": "0",
                        "mode": "data",
                        "status": "succeeded",
                    },
                    "created_at": ed_dt + timedelta(seconds=4),
                },
                {
                    "run_id": "r_arr_uid",
                    "evidence": {
                        "runId": "r_arr_uid",
                        "conversationUid": "c_edge",
                        "userId": ["a"],
                        "mode": "data",
                        "status": "succeeded",
                    },
                    "created_at": ed_dt + timedelta(seconds=5),
                },
            ],
        )

    try:
        emb_flat = EmbeddedJsonAuditStore(
            engine,
            EmbeddedAuditTableSpec(
                table=msg_edge,
                json_column="evidence",
                nested_key=None,
                conversation_uid_column=None,
                user_id_column=None,
                mode_column=None,
            ),
        )
        matched_zero = await emb_flat.list_turn_audits(user_id="0", mode="data", status="succeeded")
        assert {r.run_id for r in matched_zero} == {"r_int0", "r_str0"}
        assert await emb_flat.list_turn_audits(user_id="1", mode="data", status="succeeded") == []
        # SQLite 下非标量数组 ["a"] 不得误匹配字符串 '["a"]'
        assert await emb_flat.list_turn_audits(user_id='["a"]', mode="data", status="succeeded") == []
        all_valid = await emb_flat.list_turn_audits(limit=20)
        assert {r.run_id for r in all_valid} == {"r_int0", "r_str0", "r_arr_uid"}

        emb_text = EmbeddedJsonAuditStore(
            engine,
            EmbeddedAuditTableSpec(
                table=msg_text,
                json_column="evidence",
                conversation_uid_column=None,
                user_id_column=None,
                mode_column=None,
                created_at_column=None,
            ),
        )
        assert await emb_text.list_turn_audits(user_id="42") == []
        assert await emb_text.list_turn_audits(conversation_uid="c1") == []
        assert await emb_text.list_turn_audits(mode="data") == []
        assert await emb_text.list_turn_audits(status="succeeded") == []
    finally:
        await engine.dispose()


async def test_message_codec_adapter_owner_isolation_and_fail_closed() -> None:
    """验证 MessageCodecAdapter 四种属主校验模式及未配置时带 user_id 抛 ConversationAccessError。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    conv_tbl = Table(
        "mc_conv",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), unique=True, nullable=False),
        Column("user_id", Integer, nullable=False),
    )
    msg_tbl = Table(
        "mc_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False),
        Column("user_id", Integer, nullable=False),
        Column("seq", Integer, nullable=False),
        Column("role", String(16), nullable=False),
        Column("content", Text, nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        await conn.execute(conv_tbl.insert().values(id=1, conversation_uid="c_own", user_id=101))

    def _row_to_msg(r: Any) -> CanonicalMessage:
        return CanonicalMessage(id=str(r["id"]), role=r["role"], blocks=[TextBlock(text=str(r["content"]))])

    def _msg_to_vals(cid: str, m: CanonicalMessage, seq: int) -> dict[str, Any]:
        return {"conversation_uid": cid, "user_id": 101, "seq": seq, "role": m.role, "content": m.plain_text()}

    sample_msg = CanonicalMessage(id="m1", role="user", blocks=[TextBlock(text="hello")])

    # 1. 未配置任何属主校验能力时带 user_id 一律 Fail-Closed 抛 ConversationAccessError
    unprotected = MessageCodecAdapter(
        engine,
        MessageCodecTableSpec(table=msg_tbl),
        MessageRowCodec(row_to_message=_row_to_msg, message_to_row_values=_msg_to_vals),
    )
    with pytest.raises(ConversationAccessError):
        await unprotected.get_recent_messages("c_own", user_id=101)
    with pytest.raises(ConversationAccessError):
        await unprotected.append_messages("c_own", [sample_msg], user_id=101)
    with pytest.raises(ConversationAccessError):
        await unprotected.append_messages("c_own", [], user_id=101)

    # 2. user_id_column + owner_codec=int
    by_col = MessageCodecAdapter(
        engine,
        MessageCodecTableSpec(table=msg_tbl, user_id_column="user_id", owner_codec=int),
        MessageRowCodec(row_to_message=_row_to_msg, message_to_row_values=_msg_to_vals),
    )
    await by_col.append_messages("c_own", [sample_msg], user_id=101)
    assert len(await by_col.get_recent_messages("c_own", user_id=101)) == 1
    with pytest.raises(ConversationAccessError):
        await by_col.get_recent_messages("c_own", user_id=202)
    with pytest.raises(ConversationAccessError):
        await by_col.get_messages("c_own", user_id=202)
    with pytest.raises(ConversationAccessError):
        await by_col.append_messages("c_own", [sample_msg], user_id=202)
    with pytest.raises(ConversationAccessError):
        await by_col.get_recent_messages("c_own", user_id="not-an-int")

    # 3. parent_join 校验
    pj = ParentJoinSpec(
        parent_table=conv_tbl,
        fk_column="conversation_id",
        parent_pk_column="id",
        conversation_uid_column="conversation_uid",
        user_id_column="user_id",
        owner_codec=int,
    )
    by_pj = MessageCodecAdapter(
        engine,
        MessageCodecTableSpec(table=msg_tbl, parent_join=pj),
        MessageRowCodec(row_to_message=_row_to_msg, message_to_row_values=_msg_to_vals),
    )
    assert len(await by_pj.get_recent_messages("c_own", user_id=101)) == 1
    with pytest.raises(ConversationAccessError):
        await by_pj.append_messages("c_own", [sample_msg], user_id=202)

    # 4. owner_checker 自定义异步校验
    async def _checker(_db: Any, _cid: str, uid: str | int) -> bool:
        return str(uid) == "101"

    by_checker = MessageCodecAdapter(
        engine,
        MessageCodecTableSpec(table=msg_tbl, owner_checker=_checker),
        MessageRowCodec(row_to_message=_row_to_msg, message_to_row_values=_msg_to_vals),
    )
    assert len(await by_checker.get_recent_messages("c_own", user_id="101")) == 1
    with pytest.raises(ConversationAccessError):
        await by_checker.get_recent_messages("c_own", user_id="999")

    # 5. 历史消息行 user_id=NULL 时单表校验必须 Fail-Closed 拒绝访问
    msg_null_owner = Table(
        "mc_msg_null",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False),
        Column("user_id", Integer, nullable=True),
        Column("seq", Integer, nullable=False),
        Column("role", String(16), nullable=False),
        Column("content", Text, nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        await conn.execute(
            msg_null_owner.insert().values(
                conversation_uid="c_null",
                user_id=None,
                seq=1,
                role="user",
                content="legacy",
            )
        )
    null_adapter = MessageCodecAdapter(
        engine,
        MessageCodecTableSpec(table=msg_null_owner, user_id_column="user_id", owner_codec=int),
        MessageRowCodec(row_to_message=_row_to_msg, message_to_row_values=_msg_to_vals),
    )
    with pytest.raises(ConversationAccessError):
        await null_adapter.get_recent_messages("c_null", user_id=101)
    with pytest.raises(ConversationAccessError):
        await null_adapter.append_messages("c_null", [sample_msg], user_id=101)

    await engine.dispose()


async def test_message_codec_parent_join_strict_encoded_owner_check() -> None:
    """回归：MessageCodecAdapter.parent_join 严禁以未编码 user_id 绕过属主校验。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    conv_tbl = Table(
        "mc_strict_conv",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), unique=True, nullable=False),
        Column("user_id", Integer, nullable=False),
    )
    msg_tbl = Table(
        "mc_strict_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False),
        Column("seq", Integer, nullable=False),
        Column("role", String(16), nullable=False),
        Column("content", String(128), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        # 外部 user_id="1" 经偏移编码 (+100) 后在 DB 中存为 101
        await conn.execute(conv_tbl.insert().values(conversation_uid="c_shift", user_id=101))
        await conn.execute(msg_tbl.insert().values(conversation_uid="c_shift", seq=1, role="user", content="secret"))
    pj = ParentJoinSpec(
        parent_table=conv_tbl,
        fk_column="conversation_uid",
        parent_pk_column="id",
        conversation_uid_column="conversation_uid",
        user_id_column="user_id",
        owner_codec=lambda u: int(u) + 100,
    )
    adapter = MessageCodecAdapter(
        engine,
        MessageCodecTableSpec(table=msg_tbl, parent_join=pj),
        MessageRowCodec(
            row_to_message=lambda r: CanonicalMessage(
                id=str(r["id"]), role=r["role"], blocks=[TextBlock(text=str(r["content"]))]
            ),
            message_to_row_values=lambda cid, m, seq: {
                "conversation_uid": cid,
                "seq": seq,
                "role": m.role,
                "content": m.plain_text(),
            },
        ),
    )
    try:
        # 合法用户 "1" -> encoded=101 允许读取
        assert len(await adapter.get_recent_messages("c_shift", user_id="1")) == 1
        # 攻击者传入未编码值 "101" -> encoded=201 != 101，必须拒绝
        with pytest.raises(ConversationAccessError):
            await adapter.get_recent_messages("c_shift", user_id="101")
    finally:
        await engine.dispose()


async def test_message_codec_adapter_parent_fk_child_table_and_fail_closed() -> None:
    """回归：拓扑 A（仅含整型 FK 列、无字符串 conversation_uid 列）完整读写隔离与 Fail-Closed。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    conv_tbl = Table(
        "mc_fk_conv",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), unique=True, nullable=False),
        Column("user_id", Integer, nullable=True),
    )
    msg_tbl = Table(
        "mc_fk_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("mc_fk_conv.id"), nullable=False),
        Column("seq", Integer, nullable=False),
        Column("role", String(16), nullable=False),
        Column("content", Text, nullable=False),
    )
    msg_owner_tbl = Table(
        "mc_fk_msg_owner",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_id", Integer, ForeignKey("mc_fk_conv.id"), nullable=False),
        Column("user_id", Integer, nullable=False),
        Column("seq", Integer, nullable=False),
        Column("role", String(16), nullable=False),
        Column("content", Text, nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        await conn.execute(conv_tbl.insert().values(id=10, conversation_uid="c_fk_1", user_id=101))
        await conn.execute(conv_tbl.insert().values(id=11, conversation_uid="c_fk_null_owner", user_id=None))

    def _row_to_msg(r: Any) -> CanonicalMessage:
        return CanonicalMessage(id=str(r["id"]), role=r["role"], blocks=[TextBlock(text=str(r["content"]))])

    def _msg_to_vals(_cid: str, m: CanonicalMessage, seq: int) -> dict[str, Any]:
        # 故意不返回 conversation_id 与 user_id，验证适配器自动回填
        return {"seq": seq, "role": m.role, "content": m.plain_text()}

    pj = ParentJoinSpec(
        parent_table=conv_tbl,
        fk_column="conversation_id",
        parent_pk_column="id",
        conversation_uid_column="conversation_uid",
        user_id_column="user_id",
        owner_codec=int,
    )
    msg_adapter = MessageCodecAdapter(
        engine,
        MessageCodecTableSpec(table=msg_tbl, conversation_id_column="conversation_id", parent_join=pj),
        MessageRowCodec(row_to_message=_row_to_msg, message_to_row_values=_msg_to_vals),
    )
    sample_msg = CanonicalMessage(id="m_fk", role="user", blocks=[TextBlock(text="hello")])

    try:
        await verify_history_port_contract(
            msg_adapter,
            conversation_uid="c_fk_1",
            user_id=101,
            other_user_id=202,
            check_owner_isolation=True,
        )
        # get_messages 正常按 seq 正序返回
        all_msgs = await msg_adapter.get_messages("c_fk_1", after_seq=1, limit=10, user_id=101)
        assert len(all_msgs) == 2

        # 跨用户读取/写入与不可编码属主必须拒绝
        with pytest.raises(ConversationAccessError):
            await msg_adapter.get_messages("c_fk_1", user_id=202)
        with pytest.raises(ConversationAccessError):
            await msg_adapter.get_recent_messages("c_fk_1", user_id="bad-owner")

        # 父表 user_id=NULL 时带 user_id 访问必须 Fail-Closed
        with pytest.raises(ConversationAccessError):
            await msg_adapter.get_recent_messages("c_fk_null_owner", user_id=101)
        with pytest.raises(ConversationAccessError):
            await msg_adapter.append_messages("c_fk_null_owner", [sample_msg], user_id=101)

        # 父会话不存在：读 Fail-Closed 返回 []，写（含空列表带 user_id）抛 ConversationAccessError
        assert await msg_adapter.get_recent_messages("c_missing", user_id=101) == []
        assert await msg_adapter.get_messages("c_missing", user_id=101) == []
        assert await msg_adapter.get_recent_messages("c_missing") == []
        with pytest.raises(ConversationAccessError):
            await msg_adapter.append_messages("c_missing", [sample_msg], user_id=101)
        with pytest.raises(ConversationAccessError):
            await msg_adapter.append_messages("c_missing", [], user_id=101)
        with pytest.raises(ConversationAccessError):
            await msg_adapter.append_messages("c_missing", [sample_msg])

        # 拓扑 A 子表带 user_id 列时自动回填外键与编码后属主
        owner_adapter = MessageCodecAdapter(
            engine,
            MessageCodecTableSpec(
                table=msg_owner_tbl,
                conversation_id_column="conversation_id",
                user_id_column="user_id",
                owner_codec=int,
                parent_join=pj,
            ),
            MessageRowCodec(row_to_message=_row_to_msg, message_to_row_values=_msg_to_vals),
        )
        assert await owner_adapter.append_messages("c_fk_1", [sample_msg], user_id="101") == 1
        async with engine.connect() as conn:
            row = (await conn.execute(select(msg_owner_tbl))).mappings().one()
            assert row["conversation_id"] == 10
            assert row["user_id"] == 101

        # 拓扑 B（子表自带字符串 conversation_uid 列）父会话不存在时带 user_id 亦必须 Fail-Closed
        msg_b_tbl = Table(
            "mc_b_missing_msg",
            md,
            Column("id", Integer, primary_key=True, autoincrement=True),
            Column("conversation_uid", String(64), nullable=False),
            Column("seq", Integer, nullable=False),
            Column("role", String(16), nullable=False),
            Column("content", Text, nullable=False),
        )
        async with engine.begin() as conn:
            await conn.run_sync(md.create_all)
        adapter_b = MessageCodecAdapter(
            engine,
            MessageCodecTableSpec(table=msg_b_tbl, parent_join=pj),
            MessageRowCodec(
                row_to_message=_row_to_msg,
                message_to_row_values=lambda cid, m, seq: {
                    "conversation_uid": cid,
                    "seq": seq,
                    "role": m.role,
                    "content": m.plain_text(),
                },
            ),
        )
        # 1.2.0rc1 拓扑 A/B 对齐：父会话不存在时读路径返回 []，写路径仍 Fail-Closed 抛 ConversationAccessError
        assert await adapter_b.get_recent_messages("c_missing", user_id=101) == []
        with pytest.raises(ConversationAccessError):
            await adapter_b.append_messages("c_missing", [sample_msg], user_id=101)
        with pytest.raises(ConversationAccessError):
            await adapter_b.append_messages("c_missing", [], user_id=101)
    finally:
        await engine.dispose()


def test_src_files_under_800_loc_and_pep420_namespace() -> None:
    """守卫测试：确保全部 src/ 单文件小于 800 行且 src/tidaltolabs 下保持零 __init__.py。"""
    pkg_root = Path(__file__).resolve().parent.parent
    namespace_init = pkg_root / "src" / "tidaltolabs" / "__init__.py"
    assert not namespace_init.exists(), "PEP 420 命名空间目录严禁放置 __init__.py"

    src_dir = pkg_root / "src" / "tidaltolabs" / "agent_runtime_sqlalchemy"
    py_files = sorted(src_dir.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        line_count = len(py_file.read_text(encoding="utf-8").splitlines())
        assert line_count < 800, f"{py_file} 行数为 {line_count}，超过 800 行上限"
