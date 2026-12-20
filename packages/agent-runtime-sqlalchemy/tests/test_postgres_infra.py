"""真实 PostgreSQL 基础设施集成测试（需显式设置 TEST_POSTGRES_URL 且安装 asyncpg）。"""

from __future__ import annotations

import asyncio
import importlib.util
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from sqlalchemy import JSON, Column, DateTime, Integer, MetaData, String, Table, UniqueConstraint, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.types import TypeDecorator
from tidaltolabs.agent_protocol import CanonicalMessage, TextBlock, ToolAuditRecord, TurnAuditRecord
from tidaltolabs.agent_runtime import ConversationAccessError, ScheduledJobRecord

from tidaltolabs.agent_runtime_sqlalchemy import (
    BoundSessionProvider,
    EmbeddedAuditOptions,
    EmbeddedAuditTableSpec,
    EmbeddedJsonAuditStore,
    MappedSqlConversationStore,
    MessageCodecAdapter,
    MessageCodecTableSpec,
    MessageRowCodec,
    SqlAlchemyStoreSuite,
    TableMappingSpec,
)

pytestmark = pytest.mark.infra


def _pg_url() -> str:
    url = os.environ.get("TEST_POSTGRES_URL", "").strip()
    if not url:
        pytest.skip("未设置 TEST_POSTGRES_URL，跳过真实 PostgreSQL 集成测试。")
    if importlib.util.find_spec("asyncpg") is None:
        pytest.skip("未安装 asyncpg 驱动，跳过真实 PostgreSQL 集成测试。")
    return url


@asynccontextmanager
async def _pg_infra_env() -> AsyncIterator[
    tuple[
        Any,
        async_sessionmaker[AsyncSession],
        SqlAlchemyStoreSuite,
        Table,
        Table,
        Table,
        str,
        datetime,
    ]
]:
    """创建隔离表前缀的真实 PostgreSQL 测试环境并在退出时完整清理。"""
    prefix = f"m31pg_{uuid.uuid4().hex[:6]}_"
    engine = create_async_engine(_pg_url())
    suite = SqlAlchemyStoreSuite.from_engine(engine, table_prefix=prefix)
    await suite.upgrade_schema()

    md = MetaData()
    outer_tbl = Table(
        f"{prefix}outer",
        md,
        Column("id", Integer, primary_key=True),
        Column("val", String(64), nullable=False),
    )
    msg_tbl = Table(
        f"{prefix}codec_msg",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conversation_uid", String(64), nullable=False),
        Column("seq", Integer, nullable=False),
        Column("role", String(16), nullable=False),
        Column("content", String(256), nullable=False),
        Column("evidence", JSONB, nullable=False),
        Column("aware_ts", DateTime(timezone=True), nullable=False),
        Column("naive_ts", DateTime(timezone=False), nullable=False),
        UniqueConstraint("conversation_uid", "seq", name=f"uq_{prefix}codec_seq"),
    )
    m_conv_tbl = Table(
        f"{prefix}mapped_conv",
        md,
        Column("conversation_uid", String(64), primary_key=True),
        Column("user_id", String(64), nullable=False),
        Column("title", String(128), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)

    sf = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    now = datetime.now(timezone.utc)
    try:
        yield engine, sf, suite, outer_tbl, msg_tbl, m_conv_tbl, prefix, now
    finally:
        async with engine.begin() as conn:
            for tbl in reversed(suite.tables.all_tables):

                def _drop_tbl(sc: Any, _t: Table = tbl) -> None:
                    _t.drop(sc, checkfirst=True)

                await conn.run_sync(_drop_tbl)
            await conn.run_sync(md.drop_all)
        await engine.dispose()


async def test_postgres_bound_session_savepoint_conflicts() -> None:
    """在真实 PostgreSQL 上验证 BoundSessionProvider SAVEPOINT 冲突绝不中止外层事务。"""
    async with _pg_infra_env() as (engine, sf, _suite, outer_tbl, _msg_tbl, m_conv_tbl, prefix, now):
        async with sf() as ext_sess:
            async with ext_sess.begin():
                await ext_sess.execute(outer_tbl.insert().values(id=1, val="pg_ok"))
                bsp = BoundSessionProvider(ext_sess, use_savepoint=True)
                sp_suite = SqlAlchemyStoreSuite.from_session_provider(bsp, table_prefix=prefix)

                await sp_suite.conversations.create_conversation("pg_c1", user_id="u1", title="init")
                with pytest.raises(ConversationAccessError):
                    await sp_suite.conversations.create_conversation("pg_c1", user_id="u2", title="evil")
                await sp_suite.conversations.append_messages(
                    "pg_c1",
                    [CanonicalMessage(id="pm1", role="user", blocks=[TextBlock(text="hi")])],
                )
                card = CanonicalMessage(id="pd1", role="assistant", blocks=[TextBlock(text="card")])
                assert await sp_suite.conversations.append_delivery_message_atomic("pg_c1", card, "tk1") is True
                assert await sp_suite.conversations.append_delivery_message_atomic("pg_c1", card, "tk1") is False

                await sp_suite.schedules.upsert_job(
                    ScheduledJobRecord(
                        job_uid="pg_j1",
                        name="j",
                        interval_seconds=60,
                        next_run_at=now + timedelta(minutes=1),
                        prompt="p",
                        owner_id="u1",
                    )
                )
                with pytest.raises(PermissionError):
                    await sp_suite.schedules.upsert_job(
                        ScheduledJobRecord(
                            job_uid="pg_j1",
                            name="evil",
                            interval_seconds=60,
                            next_run_at=now + timedelta(minutes=1),
                            prompt="p",
                            owner_id="u2",
                        )
                    )

                await sp_suite.audits.record_turn_audit(
                    TurnAuditRecord(run_id="pg_r1", conversation_uid="pg_c1", user_id="u1", status="succeeded")
                )
                await sp_suite.audits.record_turn_audit(
                    TurnAuditRecord(
                        run_id="pg_r1", conversation_uid="pg_c1", user_id="u1", status="succeeded", total_steps=5
                    )
                )
                await sp_suite.audits.record_tool_audits_batch(
                    [
                        ToolAuditRecord(
                            audit_uid="pg_a1",
                            run_id="pg_r1",
                            conversation_uid="pg_c1",
                            user_id="u1",
                            tool_name="t1",
                            status="ok",
                            ok=True,
                        ),
                        ToolAuditRecord(
                            audit_uid="pg_a1",
                            run_id="pg_r1",
                            conversation_uid="pg_c1",
                            user_id="u1",
                            tool_name="t2",
                            status="ok",
                            ok=True,
                        ),
                    ]
                )
                m_conv = MappedSqlConversationStore(bsp, TableMappingSpec(table=m_conv_tbl))
                await m_conv.create_conversation("pg_mc1", user_id="u1", title="v1")
                with pytest.raises(ConversationAccessError):
                    await m_conv.create_conversation("pg_mc1", user_id="u2", title="evil")

        async with engine.connect() as conn:
            assert (await conn.execute(select(outer_tbl.c.val).where(outer_tbl.c.id == 1))).scalar_one() == "pg_ok"


async def test_postgres_concurrent_append_messages_advisory_lock_and_utc() -> None:
    """在真实 PostgreSQL 上压测并发 append_messages 的 pg_advisory_xact_lock 唯一 seq 与 UTC 读写。"""
    async with _pg_infra_env() as (_engine, sf, suite, _outer_tbl, msg_tbl, _m_conv_tbl, _prefix, now):
        codec = MessageCodecAdapter(
            sf,
            MessageCodecTableSpec(table=msg_tbl),
            MessageRowCodec(
                row_to_message=lambda r: CanonicalMessage(
                    id=str(r["id"]),
                    role=r["role"],
                    blocks=[TextBlock(text=str(r["content"]))],
                    metadata={"seq": r["seq"]},
                ),
                message_to_row_values=lambda cid, m, seq: {
                    "conversation_uid": cid,
                    "seq": seq,
                    "role": m.role,
                    "content": m.plain_text(),
                    "evidence": {"seed": seq},
                    "aware_ts": now,
                    "naive_ts": now.replace(tzinfo=None),
                },
            ),
        )
        await asyncio.gather(
            *[
                codec.append_messages(
                    "pg_conc",
                    [CanonicalMessage(id=f"c_{i}", role="user", blocks=[TextBlock(text=f"m{i}")])],
                )
                for i in range(8)
            ]
        )
        loaded = await codec.get_messages("pg_conc", limit=20)
        assert [m.metadata.get("seq") for m in loaded] == list(range(1, 9))

        # 同时压测标准 SqlAlchemyConversationStore.append_messages 并发咨询锁无冲突、无空洞
        await suite.conversations.create_conversation("pg_std_conc", user_id="u1", title="conc")
        await asyncio.gather(
            *[
                suite.conversations.append_messages(
                    "pg_std_conc",
                    [CanonicalMessage(id=f"sc_{i}", role="user", blocks=[TextBlock(text=f"sm{i}")])],
                )
                for i in range(8)
            ]
        )
        std_loaded = await suite.conversations.get_messages("pg_std_conc", limit=20)
        assert len(std_loaded) == 8
        assert [m.metadata.get("seq") for m in std_loaded] == list(range(1, 9))


async def test_postgres_embedded_jsonb_for_update_pushdown_and_typeof_guard() -> None:
    """在真实 PostgreSQL 上验证 FOR UPDATE 并发、#>> 下推、双引号键与 jsonb_typeof 脏数据防护。"""
    async with _pg_infra_env() as (engine, sf, _suite, _outer_tbl, msg_tbl, _m_conv_tbl, _prefix, now):
        async with engine.begin() as conn:
            await conn.execute(
                msg_tbl.insert(),
                [
                    {
                        "conversation_uid": "pg_emb",
                        "seq": 1,
                        "role": "assistant",
                        "content": "x",
                        "evidence": {"charts": ["keep"]},
                        "aware_ts": now,
                        "naive_ts": now.replace(tzinfo=None),
                    },
                    {
                        "conversation_uid": "pg_dirty_bool",
                        "seq": 1,
                        "role": "assistant",
                        "content": "d1",
                        "evidence": {
                            'a"b': {
                                "runId": True,
                                "conversationUid": "pg_dirty_bool",
                                "userId": "u1",
                                "mode": "default",
                                "status": "succeeded",
                            }
                        },
                        "aware_ts": now,
                        "naive_ts": now.replace(tzinfo=None),
                    },
                    {
                        "conversation_uid": "pg_dirty_arr",
                        "seq": 1,
                        "role": "assistant",
                        "content": "d2",
                        "evidence": {
                            'a"b': {
                                "runId": [],
                                "conversationUid": "pg_dirty_arr",
                                "userId": "u1",
                                "mode": "default",
                                "status": "succeeded",
                            }
                        },
                        "aware_ts": now,
                        "naive_ts": now.replace(tzinfo=None),
                    },
                    {
                        "conversation_uid": "pg_quote_ok",
                        "seq": 1,
                        "role": "assistant",
                        "content": "ok",
                        "evidence": {
                            'a"b': {
                                "runId": "pg_quote_ok",
                                "conversationUid": "pg_quote_ok",
                                "userId": "0",
                                "mode": "default",
                                "status": "succeeded",
                            }
                        },
                        "aware_ts": now,
                        "naive_ts": now.replace(tzinfo=None),
                    },
                ],
            )
        emb = EmbeddedJsonAuditStore(
            sf,
            EmbeddedAuditTableSpec(
                table=msg_tbl,
                run_id_column="conversation_uid",
                conversation_uid_column=None,
                user_id_column=None,
                mode_column=None,
                created_at_column="aware_ts",
            ),
            options=EmbeddedAuditOptions(before_write_json=lambda b: dict(b)),
        )
        await asyncio.gather(
            emb.record_turn_audit(
                TurnAuditRecord(
                    run_id="pg_emb", conversation_uid="pg_emb", user_id="u1", status="succeeded", total_steps=1
                )
            ),
            emb.record_turn_audit(
                TurnAuditRecord(
                    run_id="pg_emb", conversation_uid="pg_emb", user_id="u1", status="succeeded", total_steps=2
                )
            ),
        )
        async with engine.connect() as conn:
            ev: dict[str, Any] = (
                await conn.execute(select(msg_tbl.c.evidence).where(msg_tbl.c.conversation_uid == "pg_emb"))
            ).scalar_one()
        assert ev["charts"] == ["keep"]
        assert "turn_audit" in ev

        pg_found = await emb.list_turn_audits(
            user_id="u1", conversation_uid="pg_emb", mode="default", status="succeeded", limit=10
        )
        assert len(pg_found) == 1 and pg_found[0].run_id == "pg_emb"
        assert await emb.list_turn_audits(user_id="other", conversation_uid="pg_emb", limit=10) == []

        # jsonb_typeof 脏数据防护 + 含双引号 nested_key
        emb_quote = EmbeddedJsonAuditStore(
            sf,
            EmbeddedAuditTableSpec(
                table=msg_tbl,
                nested_key='a"b',
                run_id_column="conversation_uid",
                conversation_uid_column=None,
                user_id_column=None,
                mode_column=None,
                created_at_column="aware_ts",
            ),
        )
        clean_rows = await emb_quote.list_turn_audits(limit=20)
        assert [r.run_id for r in clean_rows] == ["pg_quote_ok"]
        zero_rows = await emb_quote.list_turn_audits(user_id="0", mode="default", status="succeeded", limit=10)
        assert [r.run_id for r in zero_rows] == ["pg_quote_ok"]


async def test_postgres_embedded_json_variant_and_type_decorator_jsonb_typeof() -> None:
    """回归：JSON().with_variant(JSONB(), 'postgresql') 与 TypeDecorator 包裹均命中 jsonb_typeof。"""

    class _WrappedVariantJson(TypeDecorator[Any]):
        impl = JSON().with_variant(JSONB(), "postgresql")
        cache_ok = True

    prefix = f"m31var_{uuid.uuid4().hex[:6]}_"
    engine = create_async_engine(_pg_url())
    md = MetaData()
    tbl_variant = Table(
        f"{prefix}variant",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("run_id", String(64), nullable=False),
        Column("evidence", JSON().with_variant(JSONB(), "postgresql"), nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    tbl_wrapped = Table(
        f"{prefix}wrapped",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("run_id", String(64), nullable=False),
        Column("evidence", _WrappedVariantJson, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )
    now = datetime.now(timezone.utc)
    seed_rows = [
        {
            "run_id": "r_bool",
            "evidence": {
                "turn_audit": {
                    "runId": True,
                    "conversationUid": "c1",
                    "userId": "u1",
                    "mode": "default",
                    "status": "succeeded",
                }
            },
            "created_at": now,
        },
        {
            "run_id": "r_arr",
            "evidence": {
                "turn_audit": {
                    "runId": [],
                    "conversationUid": "c1",
                    "userId": "u1",
                    "mode": "default",
                    "status": "succeeded",
                }
            },
            "created_at": now,
        },
        {
            "run_id": "r_ok",
            "evidence": {
                "turn_audit": {
                    "runId": "r_ok",
                    "conversationUid": "c1",
                    "userId": "u1",
                    "mode": "default",
                    "status": "succeeded",
                }
            },
            "created_at": now,
        },
    ]
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
        await conn.execute(tbl_variant.insert(), seed_rows)
        await conn.execute(tbl_wrapped.insert(), seed_rows)
    try:
        for tbl in (tbl_variant, tbl_wrapped):
            emb = EmbeddedJsonAuditStore(
                engine,
                EmbeddedAuditTableSpec(table=tbl, conversation_uid_column=None, user_id_column=None, mode_column=None),
            )
            found = await emb.list_turn_audits(user_id="u1", mode="default", status="succeeded", limit=10)
            assert [r.run_id for r in found] == ["r_ok"]
    finally:
        async with engine.begin() as conn:
            await conn.run_sync(md.drop_all)
        await engine.dispose()


async def test_postgres_schedule_fencing_uses_db_server_now() -> None:
    """基于真实 PostgreSQL 验证 renew_due_lock 与 record_execution(worker_id=...) 在 now=None 时使用 DB 服务端时间。"""
    async with _pg_infra_env() as (_engine, _sf, suite, _outer_tbl, _msg_tbl, _m_conv_tbl, _prefix, now):
        await suite.schedules.upsert_job(
            ScheduledJobRecord(
                job_uid="pg_f1",
                name="pg-fence",
                interval_seconds=60,
                next_run_at=now - timedelta(seconds=5),
                prompt="ping",
                owner_id="u1",
            )
        )
        assert await suite.schedules.acquire_due_lock("pg_f1", "w1", ttl_seconds=60, now=now) is True
        # 未传 now -> 使用 PostgreSQL func.now() 续约与 Fencing
        assert await suite.schedules.renew_due_lock("pg_f1", "w1", ttl_seconds=120) is True
        assert (
            await suite.schedules.record_execution(
                "pg_f1",
                status="failed",
                next_run_at=now + timedelta(minutes=1),
                worker_id="w_other",
            )
            is False
        )
        assert (
            await suite.schedules.record_execution(
                "pg_f1",
                status="succeeded",
                next_run_at=now + timedelta(minutes=1),
                worker_id="w1",
            )
            is True
        )
        # 租约已过期（相对 DB now()）-> 未传 now 不可续约或写回
        tbl = suite.tables.require("scheduled_job")
        async with _engine.begin() as conn:
            await conn.execute(
                tbl.update().where(tbl.c.job_uid == "pg_f1").values(lease_expires_at=now - timedelta(seconds=30))
            )
        assert await suite.schedules.renew_due_lock("pg_f1", "w1", ttl_seconds=60) is False
        assert (
            await suite.schedules.record_execution(
                "pg_f1",
                status="failed",
                next_run_at=now + timedelta(minutes=2),
                worker_id="w1",
            )
            is False
        )
