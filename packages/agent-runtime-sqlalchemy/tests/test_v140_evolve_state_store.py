"""v1.4.0 SQLAlchemy 测试：ObjectStorageBackend 同源重导出、独立第 4 表与原子 CAS 并发。"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from sqlalchemy import Column, DateTime, Integer, LargeBinary, MetaData, String, Table
from sqlalchemy.ext.asyncio import create_async_engine
from tidaltolabs.agent_runtime import (
    EvolveStateConflictError,
    EvolveStateStore,
    EvolveStateTooLargeError,
)
from tidaltolabs.agent_runtime import (
    ObjectStorageBackend as RuntimeObjectStorageBackend,
)
from tidaltolabs.agent_runtime import (
    StreamingObjectStorageBackend as RuntimeStreamingObjectStorageBackend,
)

from tidaltolabs.agent_runtime_sqlalchemy import (
    EVOLVE_STATE_TABLE_SUFFIX,
    MappedSqlEvolveStateStore,
    ObjectStorageBackend,
    SqlAlchemyEvolveStateStore,
    StreamingObjectStorageBackend,
    TableMappingSpec,
    build_checkpoint_tables,
    build_evolve_state_table,
)


def test_object_storage_protocol_reexported_from_main_package() -> None:
    """确认 SQLAlchemy 包与主包导出同一个协议对象且 `build_checkpoint_tables` 仍保持 3 表。"""
    assert ObjectStorageBackend is RuntimeObjectStorageBackend
    assert StreamingObjectStorageBackend is RuntimeStreamingObjectStorageBackend
    bundle = build_checkpoint_tables()
    assert len(bundle.all_tables) == 3
    assert EVOLVE_STATE_TABLE_SUFFIX == "evolve_state"
    tbl = build_evolve_state_table(table_prefix="custom_")
    assert tbl.name == "custom_evolve_state"
    assert {c.name for c in tbl.primary_key.columns} == {"runtime_key", "tenant_scope", "namespace"}


@pytest.mark.asyncio
async def test_sqlalchemy_evolve_state_store_atomic_cas_and_concurrency(tmp_path: Path) -> None:
    """验证 `SqlAlchemyEvolveStateStore` 真实 SQLite `ON CONFLICT` / 条件 UPDATE CAS 与并发竞争。"""
    db_path = tmp_path / "evolve_state.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    tbl = build_evolve_state_table()
    async with engine.begin() as conn:
        await conn.run_sync(tbl.metadata.create_all)

    try:
        store = SqlAlchemyEvolveStateStore(engine, table=tbl, max_state_bytes=1024)
        assert isinstance(store, EvolveStateStore)
        assert await store.get_state("rt-sql", "trace_cursor") is None

        # 1. 并发 create_only 仅 1 个成功，其余全部抛 412 EvolveStateConflictError
        create_results = await asyncio.gather(
            *[
                store.put_state(
                    "rt-sql",
                    "trace_cursor",
                    f'{{"idx":{i}}}'.encode(),
                    create_only=True,
                    updated_by=f"w-{i}",
                )
                for i in range(6)
            ],
            return_exceptions=True,
        )
        ok_items = [r for r in create_results if not isinstance(r, BaseException)]
        conflict_items = [r for r in create_results if isinstance(r, EvolveStateConflictError)]
        assert len(ok_items) == 1
        assert len(conflict_items) == 5
        first = ok_items[0]

        # 2. 并发相同 expected_etag CAS 仅 1 个成功，其余全部 412
        cas_results = await asyncio.gather(
            *[
                store.put_state(
                    "rt-sql",
                    "trace_cursor",
                    f'{{"cas":{i}}}'.encode(),
                    expected_etag=f'"{first.etag}"',
                    schema_version=2,
                )
                for i in range(6)
            ],
            return_exceptions=True,
        )
        cas_ok = [r for r in cas_results if not isinstance(r, BaseException)]
        cas_err = [r for r in cas_results if isinstance(r, EvolveStateConflictError)]
        assert len(cas_ok) == 1
        assert len(cas_err) == 5
        winner = cas_ok[0]

        # 3. 读回字节与 SHA-256 严格一致
        loaded = await store.get_state("rt-sql", "trace_cursor")
        assert loaded is not None
        assert loaded.payload == winner.payload
        assert loaded.sha256 == winner.sha256
        assert loaded.schema_version == 2

        # 4. 无条件 Upsert（新建 + 覆盖）与二进制载荷保真
        raw_bin = b"\x00\x01\x02hello\xff"
        b1 = await store.put_state("rt-sql", "trace_pool", raw_bin, content_type="application/octet-stream")
        b2 = await store.get_state("rt-sql", "trace_pool")
        assert b2 is not None and b2.payload == raw_bin and b2.sha256 == b1.sha256
        await store.put_state("rt-sql", "trace_pool", b'{"updated":true}')
        b3 = await store.get_state("rt-sql", "trace_pool")
        assert b3 is not None and b3.payload == b'{"updated":true}'

        # 5. 超限 413 与 create_only / expected_etag 互斥
        with pytest.raises(EvolveStateTooLargeError):
            await store.put_state("rt-sql", "epoch_meta", b"x" * 2048)
        with pytest.raises(ValueError):
            await store.put_state("rt-sql", "epoch_meta", b"{}", create_only=True, expected_etag="abc")

        # 6. P1-2: 非法/空白/弱 ETag 在 put_state / delete_state 一律 fail-closed 412
        for bad_etag in ("", "   ", '""', f'W/"{winner.etag}"', '"broken'):
            with pytest.raises(EvolveStateConflictError):
                await store.put_state("rt-sql", "trace_cursor", b'{"x":1}', expected_etag=bad_etag)
            with pytest.raises(EvolveStateConflictError):
                await store.delete_state("rt-sql", "trace_cursor", expected_etag=bad_etag)

        # 7. P2-4: require_exists 原子语义与 put_state_with_status 返回 created
        with pytest.raises(EvolveStateConflictError):
            await store.put_state("rt-sql", "epoch_meta", b'{"x":1}', require_exists=True)
        e_obj, e_created = await store.put_state_with_status("rt-sql", "epoch_meta", b'{"x":1}')
        assert e_created is True
        e_obj2, e_created2 = await store.put_state_with_status("rt-sql", "epoch_meta", b'{"x":2}', require_exists=True)
        assert e_created2 is False and e_obj2.etag != e_obj.etag

        # 8. delete_state CAS 失配 412、匹配删除 True、缺失返回 False
        with pytest.raises(EvolveStateConflictError):
            await store.delete_state("rt-sql", "trace_cursor", expected_etag="0" * 64)
        assert await store.delete_state("rt-sql", "trace_cursor", expected_etag=winner.etag) is True
        assert await store.delete_state("rt-sql", "trace_cursor", expected_etag=winner.etag) is False
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_mapped_sql_evolve_state_store_custom_columns(tmp_path: Path) -> None:
    """验证 `MappedSqlEvolveStateStore` 自定义表名、列映射与 `base_where` 隔离。"""
    db_path = tmp_path / "mapped_state.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    meta = MetaData()
    custom_tbl = Table(
        "t_ai_evolve_state",
        meta,
        Column("rt_key", String(128), primary_key=True),
        Column("tenant_id", String(128), primary_key=True),
        Column("ns", String(64), primary_key=True),
        Column("mime", String(128), nullable=False),
        Column("body", LargeBinary, nullable=False),
        Column("digest", String(64), nullable=False),
        Column("tag", String(128), nullable=False),
        Column("bytes_len", Integer, nullable=False),
        Column("ver", Integer, nullable=False),
        Column("actor", String(128), nullable=True),
        Column("mtime", DateTime(timezone=True), nullable=False),
    )
    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)

    try:
        store = MappedSqlEvolveStateStore(
            engine,
            table_mapping=TableMappingSpec(
                table=custom_tbl,
                columns={
                    "runtime_key": "rt_key",
                    "tenant_scope": "tenant_id",
                    "namespace": "ns",
                    "content_type": "mime",
                    "payload": "body",
                    "sha256": "digest",
                    "etag": "tag",
                    "size_bytes": "bytes_len",
                    "schema_version": "ver",
                    "updated_by": "actor",
                    "updated_at": "mtime",
                },
            ),
        )
        s1 = await store.put_state("rt-m", "epoch_meta", b'{"epoch":1}', create_only=True, updated_by="u1")
        s2 = await store.get_state("rt-m", "epoch_meta")
        assert s2 is not None and s2.payload == b'{"epoch":1}' and s2.etag == s1.etag
        assert await store.delete_state("rt-m", "epoch_meta", expected_etag=s1.etag) is True
    finally:
        await engine.dispose()
