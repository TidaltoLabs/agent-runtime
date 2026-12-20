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
        assert m_mid.metadata.get("placeholderReason") == "hitl_paused_sibling"
        assert m_mid.metadata.get("placeholderCallIds") == ["sa_ph2"]
        await suite.conversations.upsert_tool_result(
            cid3, call_id="sa_ph2", name="p2", content="ok-2", only_if_placeholder=True
        )
        m_done = (await suite.conversations.get_messages(cid3))[0]
        assert "placeholder" not in m_done.metadata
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
