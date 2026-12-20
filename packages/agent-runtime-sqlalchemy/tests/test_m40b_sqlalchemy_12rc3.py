"""M40b / v1.2.0-rc.3 SQLAlchemy 产物适配器专项回归测试（P0-1 / P1-7 / P1-8 / P2-4）。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine
from tidaltolabs.agent_runtime import ArtifactSecurityError
from tidaltolabs.agent_runtime.testing import InMemoryObjectStorageBackend

from tidaltolabs.agent_runtime_sqlalchemy import (
    ObjectStorageSqlArtifactStore,
    TableMappingSpec,
)


def _build_multi_tenant_artifact_table(meta: MetaData) -> Table:
    """构造含 tenant_code、is_deleted、owner_id 与 metadata 的多租户存量产物表。"""
    from sqlalchemy import JSON

    return Table(
        "mt_artifacts",
        meta,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("artifact_uid", String(64), nullable=False),
        Column("filename", String(255), nullable=False),
        Column("mime_type", String(128), nullable=False),
        Column("size_bytes", Integer, nullable=False),
        Column("storage_key", String(512), nullable=False, unique=True),
        Column("owner_id", String(128), nullable=True),
        Column("tenant_code", String(64), nullable=False, default="t1"),
        Column("is_deleted", Integer, nullable=False, default=0),
        Column("metadata", JSON, nullable=True),
        Column("expires_at", DateTime(timezone=True), nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
    )


@pytest.mark.asyncio
async def test_transforming_owner_codec_and_fail_closed_int_codec() -> None:
    """P0-1：验证变换型 owner_codec 对称读写删、'007' 配合 int 编码及非法属主 Fail-Closed。"""
    meta = MetaData()
    tbl = _build_multi_tenant_artifact_table(meta)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)
    try:
        # 1. 变换型字符串编码器：tenant:<id>
        backend1 = InMemoryObjectStorageBackend()
        spec1 = TableMappingSpec(
            table=tbl,
            owner_codec=lambda x: f"tenant:{x}",
        )
        store1 = ObjectStorageSqlArtifactStore(engine, spec1, backend1)
        ref = await store1.save("art_tx", "a.txt", "text/plain", b"secret-tx", owner_id="u1")

        # DB 中实际存储的是编码后的值
        async with engine.connect() as conn:
            row = (await conn.execute(select(tbl).where(tbl.c.storage_key == ref.storage_key))).mappings().one()
        assert row["owner_id"] == "tenant:u1"

        # 原始业务 ID "u1" 读写流删均应通过
        _, data = await store1.read_bytes(ref.storage_key, expected_owner_id="u1")
        assert data == b"secret-tx"
        _, st = await store1.open_stream(ref.storage_key, expected_owner_id="u1", chunk_size=3)
        assert b"".join([c async for c in st]) == b"secret-tx"

        # 传入已编码串 "tenant:u1" 会被二次编码成 "tenant:tenant:u1"，必须拒绝
        with pytest.raises(ArtifactSecurityError):
            await store1.read_bytes(ref.storage_key, expected_owner_id="tenant:u1")
        with pytest.raises(ArtifactSecurityError):
            await store1.delete(ref.storage_key, expected_owner_id="tenant:u1")

        # 同属主覆写允许，完成后正常删除
        await store1.save("art_tx", "a.txt", "text/plain", b"secret-tx-v2", owner_id="u1")
        _, data2 = await store1.read_bytes(ref.storage_key, expected_owner_id="u1")
        assert data2 == b"secret-tx-v2"
        assert await store1.delete(ref.storage_key, expected_owner_id="u1") is True

        # 2. 整型编码器：'007' 与 7 等价；非法字符串 'abc' 读写删全路径抛 ArtifactSecurityError
        meta_int = MetaData()
        int_tbl = Table(
            "int_artifacts",
            meta_int,
            Column("id", Integer, primary_key=True, autoincrement=True),
            Column("artifact_uid", String(64), nullable=False),
            Column("filename", String(255), nullable=False),
            Column("mime_type", String(128), nullable=False),
            Column("size_bytes", Integer, nullable=False),
            Column("storage_key", String(512), nullable=False, unique=True),
            Column("owner_id", Integer, nullable=True),
            Column("expires_at", DateTime(timezone=True), nullable=True),
            Column("created_at", DateTime(timezone=True), nullable=False),
        )
        async with engine.begin() as conn:
            await conn.run_sync(meta_int.create_all)
        spec_int = TableMappingSpec(table=int_tbl, owner_codec=int)
        store_int = ObjectStorageSqlArtifactStore(engine, spec_int, InMemoryObjectStorageBackend())
        ref7 = await store_int.save("art_7", "seven.txt", "text/plain", b"007-data", owner_id="007")
        _, data7 = await store_int.read_bytes(ref7.storage_key, expected_owner_id=7)
        assert data7 == b"007-data"
        _, data7s = await store_int.read_bytes(ref7.storage_key, expected_owner_id="007")
        assert data7s == b"007-data"
        # 同属主不同表示（int 7 vs str "007"）允许同键覆写
        await store_int.save("art_7", "seven.txt", "text/plain", b"007-v2", owner_id=7)
        # 非法编码在写/读/删均 Fail-Closed 抛 ArtifactSecurityError
        with pytest.raises(ArtifactSecurityError):
            await store_int.save("art_bad", "b.txt", "text/plain", b"x", owner_id="abc")
        with pytest.raises(ArtifactSecurityError):
            await store_int.read_bytes(ref7.storage_key, expected_owner_id="abc")
        with pytest.raises(ArtifactSecurityError):
            await store_int.delete(ref7.storage_key, expected_owner_id="abc")
        assert await store_int.delete(ref7.storage_key, expected_owner_id="007") is True

        # 3. 兼容无 try_encode_owner 的自定义 spec 对象（回退 encode_owner 捕获异常）
        class _LegacySpec:
            def __init__(self, inner: TableMappingSpec) -> None:
                self._inner = inner
                self.table = inner.table
                self.base_where = inner.base_where
                self.fixed_values = inner.fixed_values
                self.naive_utc = inner.naive_utc

            def col(self, logical: str) -> Any:
                return self._inner.col(logical)

            def col_name(self, logical: str) -> str:
                return self._inner.col_name(logical)

            def has_col(self, logical: str) -> bool:
                return self._inner.has_col(logical)

            def get_val(self, row: Any, logical: str, default: Any = None) -> Any:
                return self._inner.get_val(row, logical, default)

            def encode_owner(self, value: Any) -> Any:
                return int(value)

        legacy_store = ObjectStorageSqlArtifactStore(engine, int_tbl, InMemoryObjectStorageBackend())
        legacy_store._spec = _LegacySpec(spec_int)  # type: ignore[assignment]
        ref_l = await legacy_store.save("art_leg", "l.txt", "text/plain", b"leg", owner_id="5")
        _, dl = await legacy_store.read_bytes(ref_l.storage_key, expected_owner_id="005")
        assert dl == b"leg"
        with pytest.raises(ArtifactSecurityError):
            await legacy_store.read_bytes(ref_l.storage_key, expected_owner_id="not_a_number")
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_base_where_full_path_isolation() -> None:
    """验证 ObjectStorageSqlArtifactStore 全路径叠加 base_where（多租户与软删隔离）。"""
    meta = MetaData()
    tbl = _build_multi_tenant_artifact_table(meta)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)
    try:
        backend = InMemoryObjectStorageBackend()
        store_t1 = ObjectStorageSqlArtifactStore(
            engine,
            TableMappingSpec(
                table=tbl,
                base_where=(tbl.c.tenant_code == "t1", tbl.c.is_deleted == 0),
                fixed_values={"tenant_code": "t1", "is_deleted": 0},
            ),
            backend,
        )
        store_t2 = ObjectStorageSqlArtifactStore(
            engine,
            TableMappingSpec(
                table=tbl,
                base_where=(tbl.c.tenant_code == "t2", tbl.c.is_deleted == 0),
                fixed_values={"tenant_code": "t2", "is_deleted": 0},
            ),
            backend,
        )
        ref1 = await store_t1.save("art_mt", "mt.txt", "text/plain", b"t1-data", owner_id="u1", ttl_seconds=1)
        # 租户 t2 无法通过 get_ref / _key_exists / read_bytes / open_stream / delete / purge_expired 触达 t1 记录
        assert await store_t2.get_ref("art_mt") is None
        assert await store_t2._key_exists(ref1.storage_key) is False
        with pytest.raises(FileNotFoundError):
            await store_t2.read_bytes(ref1.storage_key, expected_owner_id="u1")
        with pytest.raises(FileNotFoundError):
            await store_t2.open_stream(ref1.storage_key, expected_owner_id="u1")
        assert await store_t2.delete(ref1.storage_key, expected_owner_id="u1") is False
        assert await store_t2.purge_expired(now=datetime.now(timezone.utc) + timedelta(seconds=10)) == 0
        assert backend.has_object(ref1.storage_key) is True

        # 软删后租户 t1 自身也不可再见/删/清理
        async with engine.begin() as conn:
            await conn.execute(update(tbl).where(tbl.c.storage_key == ref1.storage_key).values(is_deleted=1))
        assert await store_t1.get_ref("art_mt") is None
        assert await store_t1._key_exists(ref1.storage_key) is False
        assert await store_t1.delete(ref1.storage_key, expected_owner_id="u1") is False
        assert await store_t1.purge_expired(now=datetime.now(timezone.utc) + timedelta(seconds=10)) == 0
        assert backend.has_object(ref1.storage_key) is True
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_fixed_values_metadata_and_update_preserves_existing_metadata() -> None:
    """P1-7：fixed_values['metadata'] 在 INSERT 生效，UPDATE 不覆盖固定值也不清空 DB 既有 metadata。"""
    meta = MetaData()
    tbl = _build_multi_tenant_artifact_table(meta)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)
    try:
        backend = InMemoryObjectStorageBackend()
        # 场景 A：配置了 fixed_values["metadata"]
        store_fixed = ObjectStorageSqlArtifactStore(
            engine,
            TableMappingSpec(
                table=tbl,
                fixed_values={"tenant_code": "t_meta", "metadata": {"origin": "fixed"}},
            ),
            backend,
        )
        ref_a = await store_fixed.save("art_mf", "mf.txt", "text/plain", b"v1", owner_id="u1")
        async with engine.connect() as conn:
            row_a1 = (await conn.execute(select(tbl).where(tbl.c.storage_key == ref_a.storage_key))).mappings().one()
        assert row_a1["metadata"] == {"origin": "fixed"}

        # 业务方写入自定义 metadata 后同键覆写，必须保留自定义值而非回写 {} 或 fixed 值
        async with engine.begin() as conn:
            await conn.execute(
                update(tbl)
                .where(tbl.c.storage_key == ref_a.storage_key)
                .values(metadata={"origin": "custom", "tag": "keep"})
            )
        await store_fixed.save("art_mf", "mf.txt", "text/plain", b"v2", owner_id="u1")
        async with engine.connect() as conn:
            row_a2 = (await conn.execute(select(tbl).where(tbl.c.storage_key == ref_a.storage_key))).mappings().one()
        assert row_a2["metadata"] == {"origin": "custom", "tag": "keep"}
        assert row_a2["size_bytes"] == 2

        # 场景 B：未配置 fixed_values["metadata"] 时，INSERT 默认 {}，UPDATE 保留既有非空 metadata
        store_default = ObjectStorageSqlArtifactStore(engine, TableMappingSpec(table=tbl), backend)
        ref_b = await store_default.save("art_md", "md.txt", "text/plain", b"v1", owner_id="u1")
        async with engine.connect() as conn:
            row_b1 = (await conn.execute(select(tbl).where(tbl.c.storage_key == ref_b.storage_key))).mappings().one()
        assert row_b1["metadata"] == {}
        async with engine.begin() as conn:
            await conn.execute(
                update(tbl).where(tbl.c.storage_key == ref_b.storage_key).values(metadata={"keep": True})
            )
        await store_default.save("art_md", "md.txt", "text/plain", b"v22", owner_id="u1")
        async with engine.connect() as conn:
            row_b2 = (await conn.execute(select(tbl).where(tbl.c.storage_key == ref_b.storage_key))).mappings().one()
        assert row_b2["metadata"] == {"keep": True}
        assert row_b2["size_bytes"] == 3
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cross_owner_overwrite_rejected_and_integrity_error_conflict(tmp_path: Path) -> None:
    """P1-8a：跨用户同键覆写（含无主认领/去属主）先拦后写不污染对象存储，并发 IntegrityError 亦拒绝。"""
    meta = MetaData()
    art_tbl = _build_multi_tenant_artifact_table(meta)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)
    try:
        backend = InMemoryObjectStorageBackend()
        store = ObjectStorageSqlArtifactStore(engine, art_tbl, backend)

        # 1. u1 创建后，u2 或 None 覆写均在写对象前被拦截，原对象字节不受影响
        ref = await store.save("art_own", "secret.txt", "text/plain", b"u1-content", owner_id="u1")
        for attacker in ("u2", None):
            with pytest.raises(ArtifactSecurityError):
                await store.save("art_own", "secret.txt", "text/plain", b"hijacked", owner_id=attacker)
            _, cur_data = await store.read_bytes(ref.storage_key, expected_owner_id="u1")
            assert cur_data == b"u1-content"

        # save_file 同样先拦后写
        evil_src = tmp_path / "evil.txt"
        evil_src.write_bytes(b"evil-file")
        with pytest.raises(ArtifactSecurityError):
            await store.save_file("art_own", "secret.txt", "text/plain", evil_src, owner_id="u2")
        _, cur_data = await store.read_bytes(ref.storage_key, expected_owner_id="u1")
        assert cur_data == b"u1-content"

        # 2. 无主记录禁止被 u1 认领；相同 None 可继续覆写
        ref_anon = await store.save("art_anon", "anon.txt", "text/plain", b"anon-v1", owner_id=None)
        with pytest.raises(ArtifactSecurityError):
            await store.save("art_anon", "anon.txt", "text/plain", b"claimed", owner_id="u1")
        _, anon_data = await store.read_bytes(ref_anon.storage_key)
        assert anon_data == b"anon-v1"
        await store.save("art_anon", "anon.txt", "text/plain", b"anon-v2", owner_id=None)
        _, anon_data2 = await store.read_bytes(ref_anon.storage_key)
        assert anon_data2 == b"anon-v2"

        # 3. 模拟并发 IntegrityError 撞上他人属主记录时，_upsert_metadata 仍必须抛 ArtifactSecurityError
        class _RaceInsertDb:
            def __init__(self, real_conn: Any) -> None:
                self._conn = real_conn
                self._first_select = True

            async def execute(self, stmt: Any, *args: Any, **kwargs: Any) -> Any:
                sql_txt = str(stmt)
                if self._first_select and sql_txt.lstrip().upper().startswith("SELECT"):
                    self._first_select = False

                    class _Empty:
                        def first(self) -> None:
                            return None

                    return _Empty()
                if sql_txt.lstrip().upper().startswith("INSERT"):
                    raise IntegrityError(sql_txt, {}, Exception("unique"))
                return await self._conn.execute(stmt, *args, **kwargs)

            def begin_nested(self) -> Any:
                class _Nested:
                    async def __aenter__(self) -> None:
                        return None

                    async def __aexit__(self, *_a: Any) -> None:
                        return None

                return _Nested()

        class _RaceSp:
            @property
            def dialect_name(self) -> str:
                return "sqlite"

            def read_session(self) -> Any:
                return engine.connect()

            def write_session(self) -> Any:
                raise RuntimeError("unused")

            async def run_write(self, fn: Any) -> Any:
                async with engine.begin() as conn:
                    return await fn(_RaceInsertDb(conn))

        race_store = ObjectStorageSqlArtifactStore(_RaceSp(), art_tbl, backend)
        with pytest.raises(ArtifactSecurityError):
            await race_store._upsert_metadata(ref=ref, owner_id="u2", created_at=datetime.now(timezone.utc))
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_concurrent_toctou_skips_compensation_delete_and_wait_bg_tasks() -> None:
    """P1-8b + P2-4：补偿删除前复查 DB 避免误删并发已提交对象，并验证 wait_background_tasks。"""
    meta = MetaData()
    art_tbl = _build_multi_tenant_artifact_table(meta)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)
    try:
        backend = InMemoryObjectStorageBackend()
        real_store = ObjectStorageSqlArtifactStore(engine, art_tbl, backend)

        class _ToctouSp:
            """写前 _key_exists 返回不存在；run_write 模拟并发方已提交记录后再抛出瞬时异常。"""

            @property
            def dialect_name(self) -> str:
                return "sqlite"

            def read_session(self) -> Any:
                return engine.connect()

            def write_session(self) -> Any:
                raise RuntimeError("unused")

            async def run_write(self, fn: Any) -> Any:
                _ = fn
                # 模拟并发请求已先一步成功落库同键记录
                await real_store.save("art_race", "race.txt", "text/plain", b"winner-bytes", owner_id="u1")
                raise RuntimeError("transient network error")

        toctou_store = ObjectStorageSqlArtifactStore(_ToctouSp(), art_tbl, backend)
        with pytest.raises(RuntimeError, match="transient network error"):
            await toctou_store.save("art_race", "race.txt", "text/plain", b"loser-bytes", owner_id="u1")
        await toctou_store.wait_background_tasks(timeout=2.0)
        # 补偿删除复查发现 DB 已存在记录，绝不得删除底层健康对象
        assert backend.has_object("default/art_race/race.txt") is True

        # 验证 wait_background_tasks 在空集与有后台任务时均可正常收敛
        await real_store.wait_background_tasks()
        finished = asyncio.Event()

        async def _slow_bg() -> None:
            await asyncio.sleep(0.02)
            finished.set()

        bg_task: asyncio.Task[None] = asyncio.create_task(_slow_bg())
        real_store._track_bg_task(bg_task, storage_key="default/bg/a.txt")
        await real_store.wait_background_tasks(timeout=2.0)
        assert finished.is_set()
    finally:
        await engine.dispose()
