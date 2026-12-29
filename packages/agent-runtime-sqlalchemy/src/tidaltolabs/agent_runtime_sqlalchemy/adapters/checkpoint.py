"""SQLAlchemy 2.0 `CheckpointStore` 与 `EvolveRunStore` 映射适配器及默认薄封装（P1-F）。"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, RowMapping, Table, and_, func, insert, select, update
from sqlalchemy.exc import IntegrityError
from tidaltolabs.agent_runtime import (
    CanaryRoutingRule,
    CheckpointConflictError,
    CheckpointNotFoundError,
    CheckpointRecord,
    CheckpointStatus,
    EvolveRunRecord,
    EvolveStage,
    RuntimeRoutingPolicy,
    validate_checkpoint_id,
    validate_runtime_key,
    validate_safe_identifier,
    validate_tenant_scope,
)

from tidaltolabs.agent_runtime_sqlalchemy._utils import _as_utc, _as_utc_req, _utc_now
from tidaltolabs.agent_runtime_sqlalchemy.adapters.mapping import TableMappingSpec
from tidaltolabs.agent_runtime_sqlalchemy.checkpoint_tables import (
    CheckpointTableBundle,
    build_checkpoint_tables,
)
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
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


def _decode_json_dict(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str) and raw.strip():
        parsed = json.loads(raw)
        return dict(parsed) if isinstance(parsed, Mapping) else {}
    return {}


def _decode_json_list(raw: Any) -> list[Any]:
    if isinstance(raw, list):
        return list(raw)
    if isinstance(raw, str) and raw.strip():
        parsed = json.loads(raw)
        return list(parsed) if isinstance(parsed, list) else []
    return []


class MappedSqlCheckpointStore:
    """支持自定义表名与列映射（`TableMappingSpec`）的 SQLAlchemy `CheckpointStore` 实现。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        checkpoint_mapping: Table | TableMappingSpec | Any,
        routing_mapping: Table | TableMappingSpec | Any,
        *,
        checkpoint_columns: Mapping[str, str] | None = None,
        routing_columns: Mapping[str, str] | None = None,
        naive_utc: bool | None = None,
        dialect: str | None = None,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._ckpt = _coerce_spec(
            checkpoint_mapping,
            columns=checkpoint_columns,
            naive_utc=naive_utc,
            dialect=dialect,
        )
        self._rt = _coerce_spec(
            routing_mapping,
            columns=routing_columns,
            naive_utc=naive_utc,
            dialect=dialect,
        )

    def _row_to_checkpoint(self, row: RowMapping) -> CheckpointRecord:
        s = self._ckpt
        raw_eval = s.get_val(row, "eval_summary")
        eval_summary = _decode_json_dict(raw_eval) if raw_eval is not None else None
        raw_status = str(s.get_val(row, "status") or "draft")
        return CheckpointRecord(
            runtime_key=str(s.get_val(row, "runtime_key")),
            tenant_scope=str(s.get_val(row, "tenant_scope") or "global"),
            checkpoint_id=str(s.get_val(row, "checkpoint_id")),
            parent_id=s.opt_str(row, "parent_id"),
            app_version=str(s.get_val(row, "app_version") or "0.0.0"),
            app_base_commit=str(s.get_val(row, "app_base_commit") or ""),
            min_code_version=str(s.get_val(row, "min_code_version") or "0.0.0"),
            content_sha256=str(s.get_val(row, "content_sha256") or ""),
            status=s.decode_status(raw_status),  # type: ignore[arg-type]
            origin=str(s.get_val(row, "origin") or "manual"),  # type: ignore[arg-type]
            evolve_run_id=s.opt_str(row, "evolve_run_id"),
            bundle=_decode_json_dict(s.get_val(row, "bundle")),
            eval_summary=eval_summary,
            archive_uri=s.opt_str(row, "archive_uri"),
            archive_sha256=s.opt_str(row, "archive_sha256"),
            review_note=s.opt_str(row, "review_note"),
            reviewed_by=s.opt_str(row, "reviewed_by"),
            reviewed_by_name=s.opt_str(row, "reviewed_by_name"),
            reviewed_at=_as_utc(s.get_val(row, "reviewed_at")),
            created_at=_as_utc_req(s.get_val(row, "created_at")),
        )

    def _row_to_routing(self, row: RowMapping) -> RuntimeRoutingPolicy:
        s = self._rt
        raw_rules = _decode_json_list(s.get_val(row, "canary_rules"))
        rules = [CanaryRoutingRule.model_validate(item) for item in raw_rules]
        return RuntimeRoutingPolicy(
            runtime_key=str(s.get_val(row, "runtime_key")),
            tenant_scope=str(s.get_val(row, "tenant_scope") or "global"),
            active_checkpoint_id=str(s.get_val(row, "active_checkpoint_id")),
            canary_rules=rules,
            updated_by=s.opt_str(row, "updated_by"),
            updated_at=_as_utc_req(s.get_val(row, "updated_at")),
        )

    def _build_filter_conds(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
    ) -> list[ColumnElement[bool]]:
        s = self._ckpt
        conds: list[ColumnElement[bool]] = list(s.base_where)
        if runtime_key is not None:
            conds.append(s.col("runtime_key") == validate_runtime_key(runtime_key))
        if tenant_scope is not None:
            conds.append(s.col("tenant_scope") == validate_tenant_scope(tenant_scope))
        if status is not None:
            conds.append(s.col("status") == s.encode_status(status))
        if app_version is not None:
            conds.append(s.col("app_version") == app_version)
        return conds

    async def get(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None:
        s = self._ckpt
        rk = validate_runtime_key(runtime_key)
        cid = validate_checkpoint_id(checkpoint_id)
        ts = validate_tenant_scope(tenant_scope)
        conds = [
            *s.base_where,
            s.col("runtime_key") == rk,
            s.col("tenant_scope") == ts,
            s.col("checkpoint_id") == cid,
        ]
        stmt = select(s.sa_table).where(and_(*conds)).limit(1)
        async with self._sp.read_session() as db:
            row = (await db.execute(stmt)).mappings().first()
            return self._row_to_checkpoint(row) if row is not None else None

    async def put(self, record: CheckpointRecord) -> CheckpointRecord:
        s = self._ckpt
        conds = [
            *s.base_where,
            s.col("runtime_key") == record.runtime_key,
            s.col("tenant_scope") == record.tenant_scope,
            s.col("checkpoint_id") == record.checkpoint_id,
        ]
        values: dict[str, Any] = dict(s.fixed_values)
        values[s.col_name("runtime_key")] = record.runtime_key
        values[s.col_name("tenant_scope")] = record.tenant_scope
        values[s.col_name("checkpoint_id")] = record.checkpoint_id
        values[s.col_name("content_sha256")] = record.content_sha256
        values[s.col_name("status")] = s.encode_status(record.status)
        values[s.col_name("bundle")] = dict(record.bundle)
        values[s.col_name("created_at")] = s.encode_datetime("created_at", record.created_at)
        s.put_optional(values, "parent_id", record.parent_id)
        s.put_optional(values, "app_version", record.app_version)
        s.put_optional(values, "app_base_commit", record.app_base_commit)
        s.put_optional(values, "min_code_version", record.min_code_version)
        s.put_optional(values, "origin", record.origin)
        s.put_optional(values, "evolve_run_id", record.evolve_run_id)
        s.put_optional(values, "eval_summary", dict(record.eval_summary) if record.eval_summary is not None else None)
        s.put_optional(values, "archive_uri", record.archive_uri)
        s.put_optional(values, "archive_sha256", record.archive_sha256)
        s.put_optional(values, "review_note", record.review_note)
        s.put_optional(values, "reviewed_by", record.reviewed_by)
        s.put_optional(values, "reviewed_by_name", record.reviewed_by_name)
        s.put_optional(values, "reviewed_at", s.encode_datetime("reviewed_at", record.reviewed_at))

        async def _op(db: DbExecutor) -> CheckpointRecord:
            row = (await db.execute(select(s.sa_table).where(and_(*conds)).limit(1))).mappings().first()
            if row is not None:
                existing = self._row_to_checkpoint(row)
                if existing.content_sha256 != record.content_sha256:
                    raise CheckpointConflictError(
                        f"Checkpoint {record.checkpoint_id} 已存在且摘要不同，禁止原地覆写。",
                        runtime_key=record.runtime_key,
                        checkpoint_id=record.checkpoint_id,
                    )
                return existing
            try:
                async with db.begin_nested():
                    await db.execute(insert(s.sa_table).values(**values))
            except IntegrityError as exc:
                raced_row = (await db.execute(select(s.sa_table).where(and_(*conds)).limit(1))).mappings().first()
                if raced_row is not None:
                    raced = self._row_to_checkpoint(raced_row)
                    if raced.content_sha256 == record.content_sha256:
                        return raced
                raise CheckpointConflictError(
                    f"Checkpoint {record.checkpoint_id} 并发写入冲突且摘要不一致。",
                    runtime_key=record.runtime_key,
                    checkpoint_id=record.checkpoint_id,
                ) from exc
            return record

        return await self._sp.run_write(_op)

    async def list_checkpoints(
        self,
        runtime_key: str | None = None,
        *,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CheckpointRecord]:
        s = self._ckpt
        conds = self._build_filter_conds(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            status=status,
            app_version=app_version,
        )
        stmt = select(s.sa_table)
        if conds:
            stmt = stmt.where(and_(*conds))
        stmt = (
            stmt.order_by(s.col("created_at").desc(), s.col("checkpoint_id").desc())
            .offset(max(0, int(offset)))
            .limit(max(0, int(limit)))
        )
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
            return [self._row_to_checkpoint(r) for r in rows]

    async def count_checkpoints(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
    ) -> int:
        s = self._ckpt
        conds = self._build_filter_conds(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            status=status,
            app_version=app_version,
        )
        stmt = select(func.count()).select_from(s.sa_table)
        if conds:
            stmt = stmt.where(and_(*conds))
        async with self._sp.read_session() as db:
            val = (await db.execute(stmt)).scalar_one()
            return int(val or 0)

    async def update_review(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        status: CheckpointStatus,
        review_note: str | None = None,
        reviewed_by: str | None = None,
        reviewed_by_name: str | None = None,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None:
        s = self._ckpt
        rk = validate_runtime_key(runtime_key)
        cid = validate_checkpoint_id(checkpoint_id)
        ts = validate_tenant_scope(tenant_scope)
        conds = [
            *s.base_where,
            s.col("runtime_key") == rk,
            s.col("tenant_scope") == ts,
            s.col("checkpoint_id") == cid,
        ]
        now = _utc_now()
        values: dict[str, Any] = {s.col_name("status"): s.encode_status(status)}
        if s.has_col("review_note"):
            values[s.col_name("review_note")] = review_note
        if s.has_col("reviewed_by"):
            values[s.col_name("reviewed_by")] = reviewed_by
        if s.has_col("reviewed_by_name"):
            values[s.col_name("reviewed_by_name")] = reviewed_by_name
        if s.has_col("reviewed_at"):
            values[s.col_name("reviewed_at")] = s.encode_datetime("reviewed_at", now)

        async def _op(db: DbExecutor) -> CheckpointRecord | None:
            res = cast(CursorResult[Any], await db.execute(update(s.sa_table).where(and_(*conds)).values(**values)))
            if (res.rowcount or 0) == 0:
                return None
            row = (await db.execute(select(s.sa_table).where(and_(*conds)).limit(1))).mappings().first()
            return self._row_to_checkpoint(row) if row is not None else None

        return await self._sp.run_write(_op)

    async def get_routing(
        self,
        runtime_key: str,
        *,
        tenant_scope: str = "global",
    ) -> RuntimeRoutingPolicy | None:
        s = self._rt
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        conds = [*s.base_where, s.col("runtime_key") == rk, s.col("tenant_scope") == ts]
        stmt = select(s.sa_table).where(and_(*conds)).limit(1)
        async with self._sp.read_session() as db:
            row = (await db.execute(stmt)).mappings().first()
            return self._row_to_routing(row) if row is not None else None

    async def set_routing(self, policy: RuntimeRoutingPolicy) -> RuntimeRoutingPolicy:
        s = self._rt
        now = _utc_now()
        updated = policy.model_copy(update={"updated_at": now})
        rules_json = [rule.model_dump(by_alias=True) for rule in updated.canary_rules]
        conds = [
            *s.base_where,
            s.col("runtime_key") == updated.runtime_key,
            s.col("tenant_scope") == updated.tenant_scope,
        ]

        async def _op(db: DbExecutor) -> RuntimeRoutingPolicy:
            upd_values: dict[str, Any] = {
                s.col_name("active_checkpoint_id"): updated.active_checkpoint_id,
                s.col_name("canary_rules"): rules_json,
            }
            if s.has_col("updated_by"):
                upd_values[s.col_name("updated_by")] = updated.updated_by
            if s.has_col("updated_at"):
                upd_values[s.col_name("updated_at")] = s.encode_datetime("updated_at", now)
            existing = (await db.execute(select(s.col("runtime_key")).where(and_(*conds)).limit(1))).first()
            if existing is not None:
                await db.execute(update(s.sa_table).where(and_(*conds)).values(**upd_values))
                return updated
            ins_values: dict[str, Any] = dict(s.fixed_values)
            ins_values[s.col_name("runtime_key")] = updated.runtime_key
            ins_values[s.col_name("tenant_scope")] = updated.tenant_scope
            ins_values[s.col_name("active_checkpoint_id")] = updated.active_checkpoint_id
            ins_values[s.col_name("canary_rules")] = rules_json
            s.put_optional(ins_values, "updated_by", updated.updated_by)
            s.put_optional(ins_values, "updated_at", s.encode_datetime("updated_at", now))
            try:
                async with db.begin_nested():
                    await db.execute(insert(s.sa_table).values(**ins_values))
            except IntegrityError:
                await db.execute(update(s.sa_table).where(and_(*conds)).values(**upd_values))
            return updated

        return await self._sp.run_write(_op)


class MappedSqlEvolveRunStore:
    """支持自定义表名与列映射（`TableMappingSpec`）的 SQLAlchemy `EvolveRunStore` 实现。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        table_mapping: Table | TableMappingSpec | Any,
        *,
        columns: Mapping[str, str] | None = None,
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

    def _eval_summary_key(self) -> str:
        """兼容默认列 `eval_summary_json` 与自定义映射逻辑键 `eval_summary`。"""
        s = self._spec
        if s.has_col("eval_summary_json"):
            return "eval_summary_json"
        if s.has_col("eval_summary"):
            return "eval_summary"
        return "eval_summary_json"

    def _row_to_run(self, row: RowMapping) -> EvolveRunRecord:
        s = self._spec
        raw_overfit = s.get_val(row, "overfit_suspected")
        raw_eval = s.get_val(row, self._eval_summary_key())
        eval_summary = _decode_json_dict(raw_eval) if raw_eval is not None else None
        return EvolveRunRecord(
            evolve_run_id=str(s.get_val(row, "evolve_run_id")),
            runtime_key=str(s.get_val(row, "runtime_key")),
            tenant_scope=str(s.get_val(row, "tenant_scope") or "global"),
            app_version=str(s.get_val(row, "app_version") or "0.0.0"),
            app_base_commit=str(s.get_val(row, "app_base_commit") or ""),
            trigger_source=str(s.get_val(row, "trigger_source") or "manual"),
            stage=str(s.get_val(row, "stage") or "collecting"),  # type: ignore[arg-type]
            base_checkpoint_id=s.opt_str(row, "base_checkpoint_id"),
            result_checkpoint_id=s.opt_str(row, "result_checkpoint_id"),
            dataset_sha256=s.opt_str(row, "dataset_sha256"),
            diag_score=s.get_val(row, "diag_score"),
            regression_score=s.get_val(row, "regression_score"),
            holdout_score=s.get_val(row, "holdout_score"),
            tool_error_rate=s.get_val(row, "tool_error_rate"),
            avg_steps=s.get_val(row, "avg_steps"),
            prompt_chars=s.get_val(row, "prompt_chars"),
            overfit_suspected=bool(raw_overfit) if raw_overfit is not None else None,
            eval_summary=eval_summary,
            tokens_used=int(s.get_val(row, "tokens_used") or 0),
            cost_usd=float(s.get_val(row, "cost_usd") or 0.0),
            error_message=s.opt_str(row, "error_message"),
            started_at=_as_utc_req(s.get_val(row, "started_at")),
            finished_at=_as_utc(s.get_val(row, "finished_at")),
        )

    def _run_to_values(self, record: EvolveRunRecord, *, include_pk: bool) -> dict[str, Any]:
        s = self._spec
        values: dict[str, Any] = dict(s.fixed_values) if include_pk else {}
        if include_pk:
            values[s.col_name("evolve_run_id")] = record.evolve_run_id
        values[s.col_name("runtime_key")] = record.runtime_key
        values[s.col_name("tenant_scope")] = record.tenant_scope
        values[s.col_name("stage")] = record.stage
        s.put_optional(values, "app_version", record.app_version)
        s.put_optional(values, "app_base_commit", record.app_base_commit)
        s.put_optional(values, "trigger_source", record.trigger_source)
        s.put_optional(values, "base_checkpoint_id", record.base_checkpoint_id)
        s.put_optional(values, "result_checkpoint_id", record.result_checkpoint_id)
        s.put_optional(values, "dataset_sha256", record.dataset_sha256)
        s.put_optional(values, "diag_score", record.diag_score)
        s.put_optional(values, "regression_score", record.regression_score)
        s.put_optional(values, "holdout_score", record.holdout_score)
        s.put_optional(values, "tool_error_rate", record.tool_error_rate)
        s.put_optional(values, "avg_steps", record.avg_steps)
        s.put_optional(values, "prompt_chars", record.prompt_chars)
        s.put_optional(values, "overfit_suspected", record.overfit_suspected)
        s.put_optional(
            values,
            self._eval_summary_key(),
            dict(record.eval_summary) if record.eval_summary is not None else None,
        )
        s.put_optional(values, "tokens_used", record.tokens_used)
        s.put_optional(values, "cost_usd", record.cost_usd)
        s.put_optional(values, "error_message", record.error_message)
        s.put_optional(values, "started_at", s.encode_datetime("started_at", record.started_at))
        s.put_optional(values, "finished_at", s.encode_datetime("finished_at", record.finished_at))
        return values

    def _build_filter_conds(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
    ) -> list[ColumnElement[bool]]:
        s = self._spec
        conds: list[ColumnElement[bool]] = list(s.base_where)
        if runtime_key is not None:
            conds.append(s.col("runtime_key") == validate_runtime_key(runtime_key))
        if tenant_scope is not None:
            conds.append(s.col("tenant_scope") == validate_tenant_scope(tenant_scope))
        if app_version is not None:
            conds.append(s.col("app_version") == app_version)
        if stage is not None:
            conds.append(s.col("stage") == stage)
        return conds

    async def create_run(self, record: EvolveRunRecord) -> EvolveRunRecord:
        s = self._spec
        values = self._run_to_values(record, include_pk=True)

        async def _op(db: DbExecutor) -> EvolveRunRecord:
            try:
                async with db.begin_nested():
                    await db.execute(insert(s.sa_table).values(**values))
            except IntegrityError as exc:
                raise CheckpointConflictError(
                    f"演进运行 {record.evolve_run_id} 已存在。",
                    runtime_key=record.runtime_key,
                ) from exc
            return record

        return await self._sp.run_write(_op)

    async def get_run(self, evolve_run_id: str) -> EvolveRunRecord | None:
        s = self._spec
        eid = validate_safe_identifier(evolve_run_id, field_name="evolve_run_id")
        conds = [*s.base_where, s.col("evolve_run_id") == eid]
        stmt = select(s.sa_table).where(and_(*conds)).limit(1)
        async with self._sp.read_session() as db:
            row = (await db.execute(stmt)).mappings().first()
            return self._row_to_run(row) if row is not None else None

    async def update_run(self, record: EvolveRunRecord) -> EvolveRunRecord:
        s = self._spec
        values = self._run_to_values(record, include_pk=False)
        conds = [*s.base_where, s.col("evolve_run_id") == record.evolve_run_id]

        async def _op(db: DbExecutor) -> EvolveRunRecord:
            res = cast(CursorResult[Any], await db.execute(update(s.sa_table).where(and_(*conds)).values(**values)))
            if (res.rowcount or 0) == 0:
                raise CheckpointNotFoundError(
                    f"演进运行 {record.evolve_run_id} 不存在。",
                    runtime_key=record.runtime_key,
                )
            return record

        return await self._sp.run_write(_op)

    async def list_runs(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[EvolveRunRecord]:
        s = self._spec
        conds = self._build_filter_conds(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            app_version=app_version,
            stage=stage,
        )
        stmt = select(s.sa_table)
        if conds:
            stmt = stmt.where(and_(*conds))
        stmt = (
            stmt.order_by(s.col("started_at").desc(), s.col("evolve_run_id").desc())
            .offset(max(0, int(offset)))
            .limit(max(0, int(limit)))
        )
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
            return [self._row_to_run(r) for r in rows]

    async def count_runs(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
    ) -> int:
        s = self._spec
        conds = self._build_filter_conds(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            app_version=app_version,
            stage=stage,
        )
        stmt = select(func.count()).select_from(s.sa_table)
        if conds:
            stmt = stmt.where(and_(*conds))
        async with self._sp.read_session() as db:
            val = (await db.execute(stmt)).scalar_one()
            return int(val or 0)


class SqlAlchemyCheckpointStore(MappedSqlCheckpointStore):
    """基于默认 3 张可选独立参考表的 `CheckpointStore` 便捷薄封装。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        *,
        tables: CheckpointTableBundle | None = None,
        table_prefix: str = "agent_",
        schema: str | None = None,
    ) -> None:
        self.tables = tables or build_checkpoint_tables(table_prefix=table_prefix, schema=schema)
        super().__init__(
            session_provider,
            checkpoint_mapping=self.tables.checkpoint,
            routing_mapping=self.tables.routing_policy,
        )


class SqlAlchemyEvolveRunStore(MappedSqlEvolveRunStore):
    """基于默认 3 张可选独立参考表的 `EvolveRunStore` 便捷薄封装。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        *,
        tables: CheckpointTableBundle | None = None,
        table_prefix: str = "agent_",
        schema: str | None = None,
    ) -> None:
        self.tables = tables or build_checkpoint_tables(table_prefix=table_prefix, schema=schema)
        super().__init__(
            session_provider,
            table_mapping=self.tables.evolve_run,
        )


__all__ = [
    "MappedSqlCheckpointStore",
    "MappedSqlEvolveRunStore",
    "SqlAlchemyCheckpointStore",
    "SqlAlchemyEvolveRunStore",
]
