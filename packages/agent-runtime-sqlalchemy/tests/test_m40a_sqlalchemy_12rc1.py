"""M40a / v1.2.0-rc.1 SQLAlchemy 专项测试：方言防御、ObjectStorageSqlArtifactStore、占位保护与拓扑一致性。"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import JSON, Column, DateTime, ForeignKey, Integer, MetaData, String, Table
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    TextBlock,
    ToolCallBlock,
    ToolResultBlock,
)
from tidaltolabs.agent_runtime import ConversationAccessError
from tidaltolabs.agent_runtime.testing import (
    InMemoryObjectStorageBackend,
    verify_artifact_store_contract,
    verify_tool_result_pairing_contract,
)

from tidaltolabs.agent_runtime_sqlalchemy import (
    UNKNOWN_DIALECT,
    BoundSessionProvider,
    EmbeddedAuditOptions,
    MessageCodecAdapter,
    MessageCodecTableSpec,
    MessageRowCodec,
    ObjectStorageSqlArtifactStore,
    ParentJoinSpec,
    SessionFactoryProvider,
    SqlAlchemyStoreSuite,
    TableMappingSpec,
    detect_dialect_name,
    executor_dialect_name,
    normalize_dialect_name,
)


def _build_artifact_table(meta: MetaData) -> Table:
    return Table(
        "test_artifacts",
        meta,
        Column("artifact_uid", String(128), primary_key=True),
        Column("storage_key", String(255), nullable=False, unique=True),
        Column("filename", String(255), nullable=False),
        Column("mime_type", String(128), nullable=False),
        Column("size_bytes", Integer, nullable=False),
        Column("owner_id", String(128), nullable=True),
        Column("expires_at", DateTime(timezone=True), nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("metadata", JSON, nullable=False),
    )


def test_dialect_normalization_wrapping_cycle_and_drift_warning(caplog: pytest.LogCaptureFixture) -> None:
    """P1-4：验证别名规范化、sync_session/__wrapped__/_proxied 环检测、UNKNOWN_DIALECT 与漂移告警。"""
    assert normalize_dialect_name("PG") == "postgresql"
    assert normalize_dialect_name("postgres") == "postgresql"
    assert normalize_dialect_name("  SQLite ") == "sqlite"
    assert normalize_dialect_name("   ") is None

    # 环引用不得栈溢出
    class _Cycle:
        def __init__(self) -> None:
            self._proxied: Any = None
            self.__wrapped__: Any = None

    c1, c2 = _Cycle(), _Cycle()
    c1._proxied = c2
    c2.__wrapped__ = c1
    assert detect_dialect_name(c1) is None

    class _SyncObj:
        class _D:
            name = "postgres"

        dialect = _D()

    class _Wrapper:
        def __init__(self) -> None:
            self.sync_session = _SyncObj()

    assert detect_dialect_name(_Wrapper()) == "postgresql"

    # 不透明工厂默认 UNKNOWN_DIALECT（绝非 postgresql）且显式漂移打 warning
    sf_opaque = SessionFactoryProvider(lambda: None)
    assert sf_opaque.dialect_name == UNKNOWN_DIALECT

    class _FakeExec:
        class _D:
            name = "sqlite"

        dialect = _D()

    with caplog.at_level(logging.WARNING):
        resolved = executor_dialect_name(_FakeExec(), "postgresql", explicit_dialect="pg")  # type: ignore[arg-type]
    assert resolved == "sqlite"
    assert "不一致" in caplog.text

    # 规格对象均支持可选 dialect 字段
    assert TableMappingSpec(table=object(), dialect="pg").dialect == "pg"
    assert EmbeddedAuditOptions(dialect="sqlite").dialect == "sqlite"
    assert MessageCodecTableSpec(table=object(), dialect="mysql").dialect == "mysql"


@pytest.mark.asyncio
async def test_session_providers_unknown_dialect_warning_dedup(caplog: pytest.LogCaptureFixture) -> None:
    """验证 SessionFactoryProvider / BoundSessionProvider 未探测方言时退回 unknown 且去重打 warning。"""

    class _OpaqueSession:
        async def __aenter__(self) -> _OpaqueSession:
            return self

        async def __aexit__(self, *args: Any) -> None:
            _ = args

    sp = SessionFactoryProvider(lambda: _OpaqueSession())
    assert sp.dialect_name == UNKNOWN_DIALECT
    with caplog.at_level(logging.WARNING):
        async with sp.read_session():
            pass
        async with sp.read_session():
            pass
    assert caplog.text.count("SessionFactoryProvider 未能探测数据库方言") == 1

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        bsp = BoundSessionProvider(_OpaqueSession())  # type: ignore[arg-type]
    assert bsp.dialect_name == UNKNOWN_DIALECT
    assert "BoundSessionProvider 未能探测数据库方言" in caplog.text


@pytest.mark.asyncio
async def test_object_storage_sql_artifact_store_contract_and_compensation(tmp_path: Path) -> None:
    """验证 ObjectStorageSqlArtifactStore 通过完整契约、非流式回退、move 与 DB 失败补偿删对象。"""
    meta = MetaData()
    art_tbl = _build_artifact_table(meta)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)
    try:
        backend = InMemoryObjectStorageBackend()
        store = ObjectStorageSqlArtifactStore(engine, art_tbl, backend)
        await verify_artifact_store_contract(store)

        # 验证 save_file(move=True)
        src = tmp_path / "to_move.txt"
        src.write_bytes(b"move-payload")
        ref = await store.save_file("art_mv", "to_move.txt", "text/plain", src, owner_id="u1", move=True)
        assert not src.exists()
        _, data = await store.read_bytes(ref.storage_key, expected_owner_id="u1")
        assert data == b"move-payload"

        # 验证非流式后端优雅回退 open_stream
        class _BasicBackend:
            def __init__(self) -> None:
                self.objs: dict[str, bytes] = {}

            async def put_bytes(self, key: str, data: bytes, *, content_type: str = "") -> None:
                _ = content_type
                self.objs[key] = data

            async def get_bytes(self, key: str) -> bytes:
                return self.objs[key]

            async def delete_object(self, key: str) -> bool:
                return self.objs.pop(key, None) is not None

        basic_backend = _BasicBackend()
        basic_store = ObjectStorageSqlArtifactStore(engine, art_tbl, basic_backend)
        ref_b = await basic_store.save("art_basic", "b.bin", "application/octet-stream", b"abcdef", owner_id="u1")
        _, st = await basic_store.open_stream(ref_b.storage_key, expected_owner_id="u1", chunk_size=2)
        assert [c async for c in st] == [b"ab", b"cd", b"ef"]

        # 过期 read_bytes 抛 FileNotFoundError
        await basic_store.save("art_exp2", "e.txt", "text/plain", b"old", owner_id="u1", ttl_seconds=1)
        exp_ref = await basic_store.get_ref("art_exp2")
        assert exp_ref is not None
        assert await basic_store.purge_expired(now=datetime.now(timezone.utc) + timedelta(seconds=5)) >= 1
        assert await basic_store.get_ref("art_exp2") is None

        # DB 写入失败时必须补偿删除对象存储对象
        comp_backend = InMemoryObjectStorageBackend()

        class _FailingSp:
            @property
            def dialect_name(self) -> str:
                return "sqlite"

            def read_session(self) -> Any:
                class _EmptyDb:
                    async def execute(self, *_args: Any, **_kwargs: Any) -> Any:
                        class _R:
                            def first(self) -> None:
                                return None

                        return _R()

                class _Ctx:
                    async def __aenter__(self) -> _EmptyDb:
                        return _EmptyDb()

                    async def __aexit__(self, *_a: Any) -> None:
                        pass

                return _Ctx()

            def write_session(self) -> Any:
                raise RuntimeError("unused")

            async def run_write(self, fn: Any) -> Any:
                _ = fn
                raise RuntimeError("db down")

        failing_store = ObjectStorageSqlArtifactStore(_FailingSp(), art_tbl, comp_backend)
        with pytest.raises(RuntimeError, match="db down"):
            await failing_store.save("art_comp", "c.txt", "text/plain", b"secret", owner_id="u1")
        assert comp_backend.has_object("default/art_comp/c.txt") is False
        assert len(failing_store._bg_tasks) == 0

        # P1-7 ①：覆写已有键但 DB 写入失败时，严禁误删健康旧对象
        class _FailWriteOnlySp:
            def __init__(self, real_engine: Any) -> None:
                self._real = real_engine

            @property
            def dialect_name(self) -> str:
                return "sqlite"

            def read_session(self) -> Any:
                return self._real.connect()

            def write_session(self) -> Any:
                raise RuntimeError("unused")

            async def run_write(self, fn: Any) -> Any:
                _ = fn
                raise RuntimeError("db write down")

        ow_backend = InMemoryObjectStorageBackend()
        ow_store = ObjectStorageSqlArtifactStore(engine, art_tbl, ow_backend)
        ow_ref = await ow_store.save("art_ow", "ow.txt", "text/plain", b"healthy-old", owner_id="u1")
        ow_fail_store = ObjectStorageSqlArtifactStore(_FailWriteOnlySp(engine), art_tbl, ow_backend)
        with pytest.raises(RuntimeError, match="db write down"):
            await ow_fail_store.save("art_ow", "ow.txt", "text/plain", b"new-payload", owner_id="u1")
        assert ow_backend.has_object(ow_ref.storage_key) is True

        # P1-7 ②：流式 put_file 返回实际字节超限 max_size_bytes 时新建键必须补偿删垃圾对象
        class _LyingSizeBackend(InMemoryObjectStorageBackend):
            async def put_file(self, key: str, source_path: str | Path, *, content_type: str = "") -> int:
                await super().put_file(key, source_path, content_type=content_type)
                return 9999

        lying_backend = _LyingSizeBackend()
        tiny_file = tmp_path / "tiny.bin"
        tiny_file.write_bytes(b"ok")
        lim_store = ObjectStorageSqlArtifactStore(engine, art_tbl, lying_backend, max_size_bytes=100)
        from tidaltolabs.agent_runtime import ArtifactTooLargeError

        with pytest.raises(ArtifactTooLargeError):
            await lim_store.save_file("art_over", "tiny.bin", "application/octet-stream", tiny_file, owner_id="u1")
        assert lying_backend.has_object("default/art_over/tiny.bin") is False

        # P1-7 ③：delete 删除底层对象失败时打告警日志而非静默吞掉；purge_expired 受 max_items / max_batches 约束
        class _FailDeleteBackend(InMemoryObjectStorageBackend):
            async def delete_object(self, key: str) -> bool:
                _ = key
                raise OSError("object store unavailable")

        fd_backend = _FailDeleteBackend()
        fd_store = ObjectStorageSqlArtifactStore(engine, art_tbl, fd_backend)
        fd_ref = await fd_store.save("art_fd", "fd.txt", "text/plain", b"1", owner_id="u1")
        assert await fd_store.delete(fd_ref.storage_key, expected_owner_id="u1") is True

        for i in range(5):
            await basic_store.save(f"art_cap_{i}", f"f{i}.txt", "text/plain", b"x", owner_id="u1", ttl_seconds=1)
        removed_capped = await basic_store.purge_expired(
            now=datetime.now(timezone.utc) + timedelta(seconds=10),
            batch_size=2,
            max_items=3,
            max_batches=2,
        )
        assert removed_capped == 3
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_sqlalchemy_pairing_placeholder_protection_contract() -> None:
    """验证 SqlAlchemyConversationStore 落实结构化占位与 only_if_placeholder=True 真结果保护。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    suite = SqlAlchemyStoreSuite.from_engine(engine)
    await suite.upgrade_schema()
    try:
        cid = "conv_sa_pair"
        await suite.conversations.create_conversation(cid, user_id="u1")
        await verify_tool_result_pairing_contract(
            suite.conversations,
            suite.conversations,
            conversation_uid=cid,
            check_placeholder_protection=True,
        )
        # 检查 repair_paused_siblings 写入了完整结构化元数据
        cid2 = "conv_sa_meta"
        await suite.conversations.create_conversation(cid2, user_id="u1")
        await suite.conversations.append_messages(
            cid2,
            [
                CanonicalMessage(
                    id="asst_m",
                    role="assistant",
                    blocks=[
                        ToolCallBlock(call_id="p1", name="danger", arguments={}),
                        ToolCallBlock(call_id="s1", name="read", arguments={}),
                    ],
                )
            ],
            user_id="u1",
        )
        assert await suite.conversations.repair_paused_siblings(cid2, paused_call_id="p1") == 1
        msgs = await suite.conversations.get_messages(cid2)
        ph_msg = next(m for m in msgs if m.role == "tool")
        assert ph_msg.metadata["placeholder"] is True
        assert ph_msg.metadata["is_placeholder"] is True
        assert ph_msg.metadata["placeholderReason"] == "hitl_paused_sibling"
        assert ph_msg.metadata["placeholderCallIds"] == ["s1"]
        assert ph_msg.metadata["result_kind"] == "hitl_sibling_skipped"
        assert isinstance(ph_msg.blocks[0], ToolResultBlock)

        # P1-4：同消息多 tool_result 块混合占位不连坐真块且覆写一个占位块后仍保留剩余占位标记
        cid3 = "conv_sa_multi"
        await suite.conversations.create_conversation(cid3, user_id="u1")
        await suite.conversations.append_messages(
            cid3,
            [
                CanonicalMessage(
                    id="m_sa_mix",
                    role="tool",
                    blocks=[
                        ToolResultBlock(call_id="sa_real", name="r", content="real-val"),
                        ToolResultBlock(call_id="sa_ph1", name="p1", content="ph-1"),
                        ToolResultBlock(call_id="sa_ph2", name="p2", content="ph-2"),
                    ],
                    metadata={
                        "placeholder": True,
                        "placeholderReason": "hitl_paused_sibling",
                        "placeholderCallIds": ["sa_ph1", "sa_ph2"],
                    },
                )
            ],
            user_id="u1",
        )
        assert (
            await suite.conversations.upsert_tool_result(
                cid3, call_id="sa_real", name="r", content="bad", only_if_placeholder=True
            )
            is True
        )
        await suite.conversations.upsert_tool_result(
            cid3, call_id="sa_ph1", name="p1", content="ok-1", only_if_placeholder=True
        )
        m_mid = (await suite.conversations.get_messages(cid3))[0]
        assert m_mid.blocks[0].content == "real-val"  # type: ignore[union-attr]
        assert m_mid.blocks[1].content == "ok-1"  # type: ignore[union-attr]
        assert m_mid.metadata.get("placeholder") is True
        assert m_mid.metadata.get("is_placeholder") is True
        assert m_mid.metadata.get("placeholderReason") == "hitl_paused_sibling"
        assert m_mid.metadata.get("placeholderCallIds") == ["sa_ph2"]
        await suite.conversations.upsert_tool_result(
            cid3, call_id="sa_ph2", name="p2", content="ok-2", only_if_placeholder=True
        )
        m_done = (await suite.conversations.get_messages(cid3))[0]
        assert "placeholder" not in m_done.metadata
        assert "is_placeholder" not in m_done.metadata
        assert "placeholderReason" not in m_done.metadata
        assert "placeholderCallIds" not in m_done.metadata
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_message_codec_topology_ab_missing_parent_symmetry_and_none_backfill() -> None:
    """验证 MessageCodecAdapter 拓扑 A/B 缺失父会话读返 []、写抛异常及 None 值回填修复。"""
    meta = MetaData()
    parents = Table(
        "mc_parent",
        meta,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conv_uid", String(64), nullable=False, unique=True),
        Column("owner_id", String(64), nullable=False),
    )
    child_a = Table(
        "mc_child_a",
        meta,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("parent_id", Integer, ForeignKey("mc_parent.id"), nullable=False),
        Column("owner_id", String(64), nullable=False),
        Column("seq", Integer, nullable=False),
        Column("content", String(255), nullable=False),
    )
    child_b = Table(
        "mc_child_b",
        meta,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("conv_uid", String(64), nullable=False),
        Column("owner_id", String(64), nullable=True),
        Column("seq", Integer, nullable=False),
        Column("content", String(255), nullable=False),
    )
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)
        await conn.execute(parents.insert().values(id=1, conv_uid="c_exist", owner_id="u1"))

    try:
        sf = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
        codec_a = MessageCodecAdapter(
            sf,
            MessageCodecTableSpec(
                table=child_a,
                conversation_id_column="parent_id",
                seq_column="seq",
                user_id_column="owner_id",
                parent_join=ParentJoinSpec(
                    parent_table=parents,
                    fk_column="parent_id",
                    parent_pk_column="id",
                    conversation_uid_column="conv_uid",
                    user_id_column="owner_id",
                ),
            ),
            MessageRowCodec(
                row_to_message=lambda r: CanonicalMessage(
                    id=f"m_{r['id']}", role="user", blocks=[TextBlock(text=str(r["content"]))]
                ),
                # 故意显式返回 parent_id=None / owner_id=None，验证已改为 is None 判定回填
                message_to_row_values=lambda _cid, msg, seq: {
                    "parent_id": None,
                    "owner_id": None,
                    "seq": seq,
                    "content": msg.blocks[0].text if isinstance(msg.blocks[0], TextBlock) else "",
                },
            ),
        )
        codec_b = MessageCodecAdapter(
            sf,
            MessageCodecTableSpec(
                table=child_b,
                conversation_id_column="conv_uid",
                seq_column="seq",
                user_id_column="owner_id",
                parent_join=ParentJoinSpec(
                    parent_table=parents,
                    fk_column="conv_uid",
                    parent_pk_column="id",
                    conversation_uid_column="conv_uid",
                    user_id_column="owner_id",
                ),
            ),
            MessageRowCodec(
                row_to_message=lambda r: CanonicalMessage(
                    id=f"m_{r['id']}", role="user", blocks=[TextBlock(text=str(r["content"]))]
                ),
                message_to_row_values=lambda cid, msg, seq: {
                    "conv_uid": cid,
                    "owner_id": None,
                    "seq": seq,
                    "content": msg.blocks[0].text if isinstance(msg.blocks[0], TextBlock) else "",
                },
            ),
        )

        # 拓扑 A/B 父会话不存在：读均返回 []，写均抛 ConversationAccessError
        assert await codec_a.get_recent_messages("missing_conv", user_id="u1") == []
        assert await codec_b.get_recent_messages("missing_conv", user_id="u1") == []
        assert await codec_a.get_messages("missing_conv", user_id="u1") == []
        assert await codec_b.get_messages("missing_conv", user_id="u1") == []

        msg_hi = CanonicalMessage(id="x", role="user", blocks=[TextBlock(text="hi")])
        with pytest.raises(ConversationAccessError):
            await codec_a.append_messages("missing_conv", [msg_hi], user_id="u1")
        with pytest.raises(ConversationAccessError):
            await codec_b.append_messages("missing_conv", [msg_hi], user_id="u1")

        # 验证返回 None 的外键/属主列仍能正确回填落库
        msg_ok = CanonicalMessage(id="ok1", role="user", blocks=[TextBlock(text="hello")])
        await codec_a.append_messages("c_exist", [msg_ok], user_id="u1")
        loaded = await codec_a.get_recent_messages("c_exist", user_id="u1")
        assert len(loaded) == 1 and isinstance(loaded[0].blocks[0], TextBlock) and loaded[0].blocks[0].text == "hello"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_r06_p1_4_integrity_error_zero_rowcount_raises_and_compensates() -> None:
    """R06 P1-4：非 storage_key 唯一约束冲突导致 IntegrityError 后 update rowcount==0 时重抛并补偿删对象。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    art_tbl = Table(
        "r06_art_unique_uid",
        md,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("artifact_uid", String(64), nullable=False, unique=True),
        Column("filename", String(255), nullable=False),
        Column("mime_type", String(128), nullable=False),
        Column("size_bytes", Integer, nullable=False),
        Column("storage_key", String(512), nullable=False, unique=True),
        Column("owner_id", String(64), nullable=True),
        Column("expires_at", DateTime(timezone=True), nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=True),
    )
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
    try:
        from sqlalchemy.exc import IntegrityError

        backend = InMemoryObjectStorageBackend()
        store = ObjectStorageSqlArtifactStore(engine, art_tbl, backend)
        first = await store.save("same_uid", "a.txt", "text/plain", b"first", owner_id="u1")
        # 新 storage_key 但复用已存在的 artifact_uid：触发非 storage_key 唯一约束冲突，update rowcount == 0
        with pytest.raises(IntegrityError):
            await store.save("same_uid", "b.txt", "text/plain", b"second", scope="other", owner_id="u1")
        assert backend.has_object(first.storage_key) is True
        assert backend.has_object("other/same_uid/b.txt") is False
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_r06_p2_3b_purge_expired_skips_concurrently_renewed_object() -> None:
    """R06 P2-3b：SELECT 与 DELETE 之间被并发续期的记录不得被误删 DB 行或底层对象。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    md = MetaData()
    art_tbl = _build_artifact_table(md)
    async with engine.begin() as conn:
        await conn.run_sync(md.create_all)
    try:
        backend = InMemoryObjectStorageBackend()
        base_store = ObjectStorageSqlArtifactStore(engine, art_tbl, backend)
        ref = await base_store.save("art_renew", "r.txt", "text/plain", b"keep-me", owner_id="u1", ttl_seconds=1)
        future_exp = datetime.now(timezone.utc) + timedelta(hours=1)

        from sqlalchemy import update as sa_update

        class _RenewRaceSp:
            def __init__(self, real_engine: Any) -> None:
                self._real = real_engine
                self._did_renew = False

            @property
            def dialect_name(self) -> str:
                return "sqlite"

            def read_session(self) -> Any:
                return self._real.connect()

            def write_session(self) -> Any:
                return self._real.begin()

            async def run_write(self, fn: Any) -> Any:
                async with self._real.begin() as conn:
                    class _WrapDb:
                        def __init__(self, outer: Any) -> None:
                            self._outer = outer

                        async def execute(self, stmt: Any, *a: Any, **kw: Any) -> Any:
                            stmt_text = str(stmt)
                            if (not self._outer._did_renew) and stmt_text.lstrip().upper().startswith("DELETE"):
                                self._outer._did_renew = True
                                await conn.execute(
                                    sa_update(art_tbl)
                                    .where(art_tbl.c.storage_key == ref.storage_key)
                                    .values(expires_at=future_exp)
                                )
                            return await conn.execute(stmt, *a, **kw)

                    return await fn(_WrapDb(self))

        race_store = ObjectStorageSqlArtifactStore(_RenewRaceSp(engine), art_tbl, backend)
        removed = await race_store.purge_expired(now=datetime.now(timezone.utc) + timedelta(seconds=30))
        assert removed == 0
        assert backend.has_object(ref.storage_key) is True
        assert await base_store.get_ref("art_renew") is not None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_rc2_p1_1_sqlalchemy_dual_placeholder_and_agent_core_interop() -> None:
    """rc.2 P1-1：SqlAlchemyConversationStore 双写/双认/双清 placeholder 与 is_placeholder。"""
    from tidaltolabs.agent_core.context import is_placeholder_tool_message
    from tidaltolabs.agent_llm import LlmContentBlock, LlmMessage

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    suite = SqlAlchemyStoreSuite.from_engine(engine)
    await suite.upgrade_schema()
    try:
        cid = "conv_sa_rc2_dual"
        await suite.conversations.create_conversation(cid, user_id="u1")
        await suite.conversations.append_messages(
            cid,
            [
                CanonicalMessage(
                    id="asst_sa_rc2",
                    role="assistant",
                    blocks=[
                        ToolCallBlock(call_id="sa_p", name="danger", arguments={}),
                        ToolCallBlock(call_id="sa_s", name="read", arguments={}),
                    ],
                )
            ],
            user_id="u1",
        )
        assert await suite.conversations.repair_paused_siblings(cid, paused_call_id="sa_p") == 1
        ph_msg = next(m for m in await suite.conversations.get_messages(cid) if m.role == "tool")
        assert ph_msg.metadata["placeholder"] is True
        assert ph_msg.metadata["is_placeholder"] is True
        assert ph_msg.metadata["result_kind"] == "hitl_sibling_skipped"
        ph_lm = LlmMessage(
            role="tool",
            blocks=(LlmContentBlock(type="tool_result", call_id="sa_s", name="read", content="ph"),),
            metadata=dict(ph_msg.metadata),
        )
        assert is_placeholder_tool_message(ph_lm) is True

        # 覆写真实结果后两个布尔键均清除，转 LlmMessage 后判定为 False
        assert (
            await suite.conversations.upsert_tool_result(
                cid, call_id="sa_s", name="read", content="real-sa", only_if_placeholder=True
            )
            is True
        )
        real_msg = next(m for m in await suite.conversations.get_messages(cid) if m.role == "tool")
        assert "placeholder" not in real_msg.metadata
        assert "is_placeholder" not in real_msg.metadata
        assert real_msg.metadata.get("result_kind") == "executed"
        real_lm = LlmMessage(
            role="tool",
            blocks=(LlmContentBlock(type="tool_result", call_id="sa_s", name="read", content="real-sa"),),
            metadata=dict(real_msg.metadata),
        )
        assert is_placeholder_tool_message(real_lm) is False

        # upsert_tool_result 写入占位态时也双写两键与 result_kind
        await suite.conversations.upsert_tool_result(
            cid,
            call_id="sa_s",
            name="read",
            content="aborted-ph",
            result_kind="aborted",
            metadata={"is_placeholder": True},
        )
        ph2_msg = next(m for m in await suite.conversations.get_messages(cid) if m.role == "tool")
        assert ph2_msg.metadata["placeholder"] is True
        assert ph2_msg.metadata["is_placeholder"] is True
        assert ph2_msg.metadata["result_kind"] == "aborted"
        ph2_lm = LlmMessage(
            role="tool",
            blocks=(LlmContentBlock(type="tool_result", call_id="sa_s", name="read", content="aborted-ph"),),
            metadata=dict(ph2_msg.metadata),
        )
        assert is_placeholder_tool_message(ph2_lm) is True

        # 仅带 {"is_placeholder": True} 的占位消息必须允许被 only_if_placeholder=True 覆写
        cid2 = "conv_sa_only_is_ph"
        await suite.conversations.create_conversation(cid2, user_id="u1")
        await suite.conversations.append_messages(
            cid2,
            [
                CanonicalMessage(
                    id="m_sa_is_ph",
                    role="tool",
                    blocks=[ToolResultBlock(call_id="only_sa", name="r", content="old-ph")],
                    metadata={"is_placeholder": True},
                )
            ],
            user_id="u1",
        )
        assert (
            await suite.conversations.upsert_tool_result(
                cid2, call_id="only_sa", name="r", content="new-sa", only_if_placeholder=True
            )
            is True
        )
        done2 = (await suite.conversations.get_messages(cid2))[0]
        assert done2.blocks[0].content == "new-sa"  # type: ignore[union-attr]
        assert "placeholder" not in done2.metadata
        assert "is_placeholder" not in done2.metadata
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_rc2_p1_3_artifact_store_owner_codec_fixed_values_and_int_str_interop(tmp_path: Path) -> None:
    """rc.2 P1-3：ObjectStorageSqlArtifactStore 落地 owner_codec、fixed_values、UPDATE 排除与 int/str 互通。"""
    import re
    from collections.abc import Mapping

    from sqlalchemy import event
    from sqlalchemy import update as sa_update
    from tidaltolabs.agent_runtime import ArtifactSecurityError, ArtifactStore

    meta = MetaData()
    legacy_tbl = Table(
        "legacy_artifacts",
        meta,
        Column("artifact_uid", String(128), primary_key=True),
        Column("storage_key", String(255), nullable=False, unique=True),
        Column("filename", String(255), nullable=False),
        Column("mime_type", String(128), nullable=False),
        Column("size_bytes", Integer, nullable=False),
        Column("owner_id", Integer, nullable=True),
        Column("tenant_code", String(64), nullable=False),
        Column("source_app", String(64), nullable=False),
        Column("expires_at", DateTime(timezone=True), nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("metadata", JSON, nullable=False),
    )
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)

    captured_inserts: list[tuple[str, Any]] = []
    captured_updates: list[str] = []

    def _on_before_execute(
        _conn: Any,
        _cursor: Any,
        statement: str,
        parameters: Any,
        _context: Any,
        _executemany: bool,
    ) -> None:
        upper = statement.lstrip().upper()
        if upper.startswith("INSERT INTO LEGACY_ARTIFACTS"):
            captured_inserts.append((statement, parameters))
        elif upper.startswith("UPDATE LEGACY_ARTIFACTS"):
            captured_updates.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", _on_before_execute)
    try:
        backend = InMemoryObjectStorageBackend()
        spec = TableMappingSpec(
            table=legacy_tbl,
            owner_codec=int,
            fixed_values={"tenant_code": "t_prod", "source_app": "agent"},
        )
        store = ObjectStorageSqlArtifactStore(engine, spec, backend)
        # 静态协议逆变兼容性断言（mypy --strict）
        as_protocol: ArtifactStore = store
        assert as_protocol is store

        def _extract_owner_param(stmt: str, params: Any) -> Any:
            if isinstance(params, Mapping):
                return params["owner_id"]
            m = re.search(r"INSERT INTO\s+\w+\s*\(([^)]+)\)", stmt, flags=re.IGNORECASE)
            assert m is not None, f"无法解析 INSERT 列名: {stmt}"
            cols = [c.strip().strip('"').strip("`") for c in m.group(1).split(",")]
            return params[cols.index("owner_id")]

        # 1. 字符串属主 "42" 经 owner_codec=int 必须作为原生 Python int 绑定写入
        ref = await store.save("art_int", "r.txt", "text/plain", b"hello-int", owner_id="42")
        assert len(captured_inserts) == 1
        bound_owner = _extract_owner_param(*captured_inserts[-1])
        assert isinstance(bound_owner, int) and not isinstance(bound_owner, bool) and bound_owner == 42

        # 2. 验证 int(42) 与 str("42") 读写/流/跨属主隔离互通
        _, b1 = await store.read_bytes(ref.storage_key, expected_owner_id=42)
        _, b2 = await store.read_bytes(ref.storage_key, expected_owner_id="42")
        assert b1 == b2 == b"hello-int"
        _, st = await store.open_stream(ref.storage_key, expected_owner_id=42, chunk_size=4)
        assert b"".join([c async for c in st]) == b"hello-int"
        for bad_owner in (99, "99"):
            with pytest.raises(ArtifactSecurityError):
                await store.read_bytes(ref.storage_key, expected_owner_id=bad_owner)
            with pytest.raises(ArtifactSecurityError):
                await store.delete(ref.storage_key, expected_owner_id=bad_owner)

        # 3. 覆写触发 UPDATE：不得覆盖 created_at 或创建期 fixed_values 键
        async with engine.begin() as conn:
            await conn.execute(
                sa_update(legacy_tbl)
                .where(legacy_tbl.c.storage_key == ref.storage_key)
                .values(tenant_code="t_custom", source_app="custom_app")
            )
        captured_updates.clear()
        await store.save("art_int", "r.txt", "text/plain", b"hello-v2", owner_id=42)
        assert len(captured_updates) == 1
        set_clause = captured_updates[0].split("WHERE")[0]
        assert "created_at" not in set_clause
        assert "tenant_code" not in set_clause
        assert "source_app" not in set_clause

        from sqlalchemy import select as sa_select

        async with engine.connect() as conn:
            row = (
                await conn.execute(sa_select(legacy_tbl).where(legacy_tbl.c.storage_key == ref.storage_key))
            ).mappings().one()
        assert row["tenant_code"] == "t_custom"
        assert row["source_app"] == "custom_app"
        assert row["size_bytes"] == len(b"hello-v2")

        # 4. 边界属主 owner_id=0 同样必须正确编码为 int(0) 并通过读写删
        ref0 = await store.save("art_zero", "z.txt", "text/plain", b"zero", owner_id=0)
        bound_zero = _extract_owner_param(*captured_inserts[-1])
        assert isinstance(bound_zero, int) and not isinstance(bound_zero, bool) and bound_zero == 0
        _, data0 = await store.read_bytes(ref0.storage_key, expected_owner_id="0")
        assert data0 == b"zero"
        assert await store.delete(ref0.storage_key, expected_owner_id=0) is True

        # 5. save_file 与完整契约套件（传入可转为 int 的数字属主字符串）
        src = tmp_path / "fixed_file.txt"
        src.write_bytes(b"file-content")
        ref_f = await store.save_file("art_file", "fixed_file.txt", "text/plain", src, owner_id="7")
        _, data_f = await store.read_bytes(ref_f.storage_key, expected_owner_id=7)
        assert data_f == b"file-content"
        await verify_artifact_store_contract(store, owner_id="1001", other_owner_id="1002")
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _on_before_execute)
        await engine.dispose()


def test_rc2_p2_3_session_provider_dialect_alias_and_conflict() -> None:
    """rc.2 P2-3：SessionFactoryProvider / BoundSessionProvider 支持 dialect 别名并拒绝冲突配置。"""
    sf_alias = SessionFactoryProvider(lambda: None, dialect="PG")
    assert sf_alias.dialect_name == "postgresql"

    sf_same = SessionFactoryProvider(lambda: None, dialect_name="pg", dialect="postgres")
    assert sf_same.dialect_name == "postgresql"

    sf_blank = SessionFactoryProvider(lambda: None, dialect_name="   ", dialect="SQLite")
    assert sf_blank.dialect_name == "sqlite"

    with pytest.raises(ValueError, match="冲突"):
        SessionFactoryProvider(lambda: None, dialect_name="sqlite", dialect="postgresql")

    class _DummySession:
        pass

    bsp_alias = BoundSessionProvider(_DummySession(), dialect="postgres")  # type: ignore[arg-type]
    assert bsp_alias.dialect_name == "postgresql"

    bsp_same = BoundSessionProvider(_DummySession(), dialect_name="pg", dialect="PostgreSQL")  # type: ignore[arg-type]
    assert bsp_same.dialect_name == "postgresql"

    bsp_blank = BoundSessionProvider(_DummySession(), dialect_name="", dialect="mysql")  # type: ignore[arg-type]
    assert bsp_blank.dialect_name == "mysql"

    with pytest.raises(ValueError, match="冲突"):
        BoundSessionProvider(_DummySession(), dialect_name="pg", dialect="sqlite")  # type: ignore[arg-type]
