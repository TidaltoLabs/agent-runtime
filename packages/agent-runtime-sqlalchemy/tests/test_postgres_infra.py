"""真实 PostgreSQL 基础设施集成测试（需显式设置 TEST_POSTGRES_URL 且安装 asyncpg）。"""

from __future__ import annotations

import asyncio
import importlib.util
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, UniqueConstraint, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from tidaltolabs.agent_protocol import CanonicalMessage, TextBlock, ToolAuditRecord, TurnAuditRecord
from tidaltolabs.agent_runtime import ConversationAccessError, ScheduledJobRecord

from tidaltolabs.agent_runtime_sqlalchemy import (
    BoundSessionProvider,
    EmbeddedJsonAuditStore,
    MappedSqlConversationStore,
    MessageCodecAdapter,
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


async def test_postgres_bound_session_conflicts_advisory_lock_and_utc() -> None:
    """在真实 PostgreSQL 上验证 SAVEPOINT 冲突、FOR UPDATE 并发、咨询锁与 asyncpg UTC 读写。"""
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
        # 1. BoundSessionProvider 下 6+ 冲突路径绝不中止外层 PG 事务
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

        # 2. 多协程 pg_advisory_xact_lock 并发写入唯一无空洞 seq + asyncpg aware/naive UTC
        codec = MessageCodecAdapter(
            sf,
            table=msg_tbl,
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

        # 3. EmbeddedJsonAuditStore 并发 FOR UPDATE 不丢失其他键
        async with engine.begin() as conn:
            await conn.execute(
                msg_tbl.insert().values(
                    conversation_uid="pg_emb",
                    seq=1,
                    role="assistant",
                    content="x",
                    evidence={"charts": ["keep"]},
                    aware_ts=now,
                    naive_ts=now.replace(tzinfo=None),
                )
            )
        emb = EmbeddedJsonAuditStore(
            sf,
            table=msg_tbl,
            run_id_column="conversation_uid",
            conversation_uid_column=None,
            user_id_column=None,
            mode_column=None,
            created_at_column="aware_ts",
            before_write_json=lambda b: dict(b),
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

        # 4. 真实 PG JSONB #>> 路径下推过滤断言
        pg_found = await emb.list_turn_audits(
            user_id="u1",
            conversation_uid="pg_emb",
            mode="default",
            status="succeeded",
            limit=10,
        )
        assert len(pg_found) == 1 and pg_found[0].run_id == "pg_emb"
        assert await emb.list_turn_audits(user_id="other", conversation_uid="pg_emb", limit=10) == []
    finally:
        async with engine.begin() as conn:
            for tbl in reversed(suite.tables.all_tables):

                def _drop_tbl(sc: Any, _t: Table = tbl) -> None:
                    _t.drop(sc, checkfirst=True)

                await conn.run_sync(_drop_tbl)
            await conn.run_sync(md.drop_all)
        await engine.dispose()
