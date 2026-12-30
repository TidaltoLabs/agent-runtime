"""SQLAlchemy 2.0 原子 CAS `EvolveStateStore` 适配器（C100，支持 PG / SQLite `ON CONFLICT`）。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, RowMapping, Table, and_, delete, insert, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from tidaltolabs.agent_runtime import (
    DEFAULT_MAX_STATE_BYTES,
    EvolveStateConflictError,
    EvolveStateObject,
    EvolveStateTooLargeError,
    compute_state_sha256_and_etag,
    effective_max_state_bytes,
    parse_strict_expected_etag,
    validate_runtime_key,
    validate_state_namespace,
    validate_tenant_scope,
)

from tidaltolabs.agent_runtime_sqlalchemy._utils import _as_utc_req, _utc_now
from tidaltolabs.agent_runtime_sqlalchemy.adapters.mapping import TableMappingSpec
from tidaltolabs.agent_runtime_sqlalchemy.evolve_state_tables import build_evolve_state_table
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
    executor_dialect_name,
)


def _coerce_spec(
    table_or_spec: Table | TableMappingSpec | Any,
    *,
    columns: Mapping[str, str] | None = None,
    naive_utc: bool | None = None,
    dialect: str | None = None,
) -> TableMappingSpec:
    if isinstance(table_or_spec, TableMappingSpec):
        return table_or_spec
    return TableMappingSpec(
        table=table_or_spec,
        columns=dict(columns or {}),
        naive_utc=naive_utc,
        dialect=dialect,
    )


def _validate_schema_version(schema_version: int) -> int:
    if isinstance(schema_version, bool) or not isinstance(schema_version, int) or schema_version < 1:
        raise ValueError(f"schema_version 必须为 >= 1 的整数: {schema_version!r}")
    return schema_version


class MappedSqlEvolveStateStore:
    """支持自定义表名与列映射（`TableMappingSpec`）的原子 CAS `EvolveStateStore` 实现。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        table_mapping: Table | TableMappingSpec | Any,
        *,
        columns: Mapping[str, str] | None = None,
        max_state_bytes: int = DEFAULT_MAX_STATE_BYTES,
        naive_utc: bool | None = None,
        dialect: str | None = None,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._spec = _coerce_spec(
            table_mapping,
            columns=columns,
            naive_utc=naive_utc,
            dialect=dialect,
        )
        self._max_state_bytes = effective_max_state_bytes(max_state_bytes)

    def _pk_conds(self, runtime_key: str, tenant_scope: str, namespace: str) -> list[ColumnElement[bool]]:
        s = self._spec
        return [
            *s.base_where,
            s.col("runtime_key") == runtime_key,
            s.col("tenant_scope") == tenant_scope,
            s.col("namespace") == namespace,
        ]

    def _row_to_state(self, row: RowMapping) -> EvolveStateObject:
        s = self._spec
        raw_payload = s.get_val(row, "payload")
        if isinstance(raw_payload, memoryview):
            payload = raw_payload.tobytes()
        elif isinstance(raw_payload, (bytes, bytearray)):
            payload = bytes(raw_payload)
        else:
            payload = str(raw_payload or "").encode("utf-8")
        return EvolveStateObject(
            runtime_key=str(s.get_val(row, "runtime_key")),
            tenant_scope=str(s.get_val(row, "tenant_scope") or "global"),
            namespace=str(s.get_val(row, "namespace")),
            content_type=str(s.get_val(row, "content_type") or "application/json"),
            payload=payload,
            sha256=str(s.get_val(row, "sha256")),
            etag=str(s.get_val(row, "etag")),
            size_bytes=int(s.get_val(row, "size_bytes") or len(payload)),
            schema_version=int(s.get_val(row, "schema_version") or 1),
            updated_by=s.opt_str(row, "updated_by"),
            updated_at=_as_utc_req(s.get_val(row, "updated_at")),
        )

    async def _insert_do_nothing(self, db: DbExecutor, ins_values: Mapping[str, Any]) -> bool:
        """按方言原生执行 `INSERT ... ON CONFLICT DO NOTHING`，未知方言回退 SAVEPOINT。"""
        s = self._spec
        dialect_name = self._spec.dialect or executor_dialect_name(db)
        pk_cols = [
            s.col_name("runtime_key"),
            s.col_name("tenant_scope"),
            s.col_name("namespace"),
        ]
        if dialect_name == "postgresql":
            stmt: Any = pg_insert(s.sa_table).values(**ins_values).on_conflict_do_nothing(index_elements=pk_cols)
            res = cast(CursorResult[Any], await db.execute(stmt))
            return int(res.rowcount or 0) > 0
        if dialect_name == "sqlite":
            stmt = sqlite_insert(s.sa_table).values(**ins_values).on_conflict_do_nothing(index_elements=pk_cols)
            res = cast(CursorResult[Any], await db.execute(stmt))
            return int(res.rowcount or 0) > 0
        try:
            async with db.begin_nested():
                await db.execute(insert(s.sa_table).values(**ins_values))
            return True
        except IntegrityError:
            return False

    async def get_state(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
    ) -> EvolveStateObject | None:
        """读取指定演进状态对象；缺失返回 `None`。"""
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        ns = validate_state_namespace(namespace)
        stmt = select(self._spec.sa_table).where(and_(*self._pk_conds(rk, ts, ns))).limit(1)
        async with self._sp.read_session() as db:
            row = (await db.execute(stmt)).mappings().first()
            return self._row_to_state(row) if row is not None else None

    async def put_state_with_status(
        self,
        runtime_key: str,
        namespace: str,
        payload: bytes,
        *,
        tenant_scope: str = "global",
        content_type: str = "application/json",
        schema_version: int = 1,
        updated_by: str | None = None,
        expected_etag: str | None = None,
        create_only: bool = False,
        require_exists: bool = False,
        max_bytes: int = DEFAULT_MAX_STATE_BYTES,
    ) -> tuple[EvolveStateObject, bool]:
        """原子写入并返回 `(状态对象, created)`（冲突抛 `EvolveStateConflictError` 412）。"""
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        ns = validate_state_namespace(namespace)
        ver = _validate_schema_version(schema_version)
        norm_expected = parse_strict_expected_etag(expected_etag, runtime_key=rk, namespace=ns)
        if create_only and norm_expected is not None:
            raise ValueError("create_only=True 与 expected_etag 互斥，请仅指定其一。")
        if create_only and require_exists:
            raise ValueError("create_only=True 与 require_exists=True 互斥，请仅指定其一。")
        if require_exists and norm_expected is not None:
            raise ValueError("require_exists=True 与 expected_etag 互斥，请仅指定其一。")
        raw = bytes(payload)
        limit = min(effective_max_state_bytes(max_bytes), self._max_state_bytes)
        if len(raw) > limit:
            raise EvolveStateTooLargeError(
                f"演进状态体积 {len(raw)} 字节超过允许上限 {limit} 字节。",
                size_bytes=len(raw),
                max_bytes=limit,
            )

        s = self._spec
        sha256, etag = compute_state_sha256_and_etag(raw)
        now = _utc_now()
        ctype = content_type or "application/json"
        upd_values: dict[str, Any] = {
            s.col_name("content_type"): ctype,
            s.col_name("payload"): raw,
            s.col_name("sha256"): sha256,
            s.col_name("etag"): etag,
            s.col_name("size_bytes"): len(raw),
            s.col_name("schema_version"): ver,
            s.col_name("updated_at"): s.encode_datetime("updated_at", now),
        }
        if s.has_col("updated_by"):
            upd_values[s.col_name("updated_by")] = updated_by
        ins_values: dict[str, Any] = {
            **dict(s.fixed_values),
            s.col_name("runtime_key"): rk,
            s.col_name("tenant_scope"): ts,
            s.col_name("namespace"): ns,
            **upd_values,
        }
        pk_conds = self._pk_conds(rk, ts, ns)

        async def _op(db: DbExecutor) -> tuple[EvolveStateObject, bool]:
            created = False
            if create_only:
                inserted = await self._insert_do_nothing(db, ins_values)
                if not inserted:
                    cur = (await db.execute(select(s.col("etag")).where(and_(*pk_conds)).limit(1))).first()
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} 已存在，拒绝 create_only 覆写。",
                        runtime_key=rk,
                        namespace=ns,
                        actual_etag=str(cur[0]) if cur is not None else None,
                    )
                created = True
            elif require_exists:
                res = cast(
                    CursorResult[Any],
                    await db.execute(update(s.sa_table).where(and_(*pk_conds)).values(**upd_values)),
                )
                if int(res.rowcount or 0) == 0:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} 不存在，If-Match: * 拒绝写入。",
                        runtime_key=rk,
                        namespace=ns,
                        actual_etag=None,
                    )
            elif norm_expected is not None:
                conds = [*pk_conds, s.col("etag") == norm_expected]
                res = cast(
                    CursorResult[Any],
                    await db.execute(update(s.sa_table).where(and_(*conds)).values(**upd_values)),
                )
                if int(res.rowcount or 0) == 0:
                    cur = (await db.execute(select(s.col("etag")).where(and_(*pk_conds)).limit(1))).first()
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} ETag 不匹配，拒绝覆盖写入。",
                        runtime_key=rk,
                        namespace=ns,
                        expected_etag=norm_expected,
                        actual_etag=str(cur[0]) if cur is not None else None,
                    )
            else:
                inserted = await self._insert_do_nothing(db, ins_values)
                if inserted:
                    created = True
                else:
                    res = cast(
                        CursorResult[Any],
                        await db.execute(update(s.sa_table).where(and_(*pk_conds)).values(**upd_values)),
                    )
                    if int(res.rowcount or 0) == 0:
                        raise EvolveStateConflictError(
                            f"演进状态 {ns} 写入冲突，目标记录不受当前过滤条件匹配。",
                            runtime_key=rk,
                            namespace=ns,
                        )
            return (
                EvolveStateObject(
                    runtime_key=rk,
                    tenant_scope=ts,
                    namespace=ns,
                    content_type=ctype,
                    payload=raw,
                    sha256=sha256,
                    etag=etag,
                    size_bytes=len(raw),
                    schema_version=ver,
                    updated_by=updated_by,
                    updated_at=now,
                ),
                created,
            )

        return await self._sp.run_write(_op)

    async def put_state(
        self,
        runtime_key: str,
        namespace: str,
        payload: bytes,
        *,
        tenant_scope: str = "global",
        content_type: str = "application/json",
        schema_version: int = 1,
        updated_by: str | None = None,
        expected_etag: str | None = None,
        create_only: bool = False,
        require_exists: bool = False,
        max_bytes: int = DEFAULT_MAX_STATE_BYTES,
    ) -> EvolveStateObject:
        """原子写入或按 ETag 条件更新演进状态对象（冲突抛 `EvolveStateConflictError` 412）。"""
        obj, _ = await self.put_state_with_status(
            runtime_key,
            namespace,
            payload,
            tenant_scope=tenant_scope,
            content_type=content_type,
            schema_version=schema_version,
            updated_by=updated_by,
            expected_etag=expected_etag,
            create_only=create_only,
            require_exists=require_exists,
            max_bytes=max_bytes,
        )
        return obj

    async def delete_state(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
        expected_etag: str | None = None,
    ) -> bool:
        """按可选 `expected_etag` 条件删除演进状态对象，返回删除前是否存在。"""
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        ns = validate_state_namespace(namespace)
        norm_expected = parse_strict_expected_etag(expected_etag, runtime_key=rk, namespace=ns)
        s = self._spec
        pk_conds = self._pk_conds(rk, ts, ns)

        async def _op(db: DbExecutor) -> bool:
            conds = [*pk_conds, s.col("etag") == norm_expected] if norm_expected is not None else pk_conds
            res = cast(CursorResult[Any], await db.execute(delete(s.sa_table).where(and_(*conds))))
            if int(res.rowcount or 0) > 0:
                return True
            if norm_expected is not None:
                cur = (await db.execute(select(s.col("etag")).where(and_(*pk_conds)).limit(1))).first()
                if cur is not None:
                    raise EvolveStateConflictError(
                        f"演进状态 {ns} ETag 不匹配，拒绝删除。",
                        runtime_key=rk,
                        namespace=ns,
                        expected_etag=norm_expected,
                        actual_etag=str(cur[0]),
                    )
            return False

        return await self._sp.run_write(_op)


class SqlAlchemyEvolveStateStore(MappedSqlEvolveStateStore):
    """基于独立第 4 表 `agent_evolve_state` 的 `EvolveStateStore` 便捷薄封装。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        *,
        table: Table | None = None,
        table_prefix: str = "agent_",
        schema: str | None = None,
        max_state_bytes: int = DEFAULT_MAX_STATE_BYTES,
    ) -> None:
        self.table = table if table is not None else build_evolve_state_table(
            table_prefix=table_prefix,
            schema=schema,
        )
        super().__init__(
            session_provider,
            table_mapping=self.table,
            max_state_bytes=max_state_bytes,
        )


__all__ = [
    "MappedSqlEvolveStateStore",
    "SqlAlchemyEvolveStateStore",
]
