"""基于 SessionProvider 的标准化双表审计存储（原生 ON CONFLICT / SAVEPOINT + 双层脱敏）。"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, cast

from sqlalchemy import CursorResult, RowMapping, Table, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine
from tidaltolabs.agent_core import TextSanitizer
from tidaltolabs.agent_protocol import (
    ToolAuditRecord,
    ToolAuditStatus,
    TurnAuditRecord,
    TurnAuditStatus,
    TurnPhase,
    is_turn_phase,
    normalize_guard_source,
)
from tidaltolabs.agent_runtime import sanitize_tool_audit, sanitize_turn_audit

from tidaltolabs.agent_runtime_sqlalchemy._utils import _as_utc_req
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
    executor_dialect_name,
)
from tidaltolabs.agent_runtime_sqlalchemy.tables import AgentTableBundle


class SqlAlchemyAuditStore:
    """基于 SessionProvider 的标准化双表审计存储（独立事务写入 + 原生 UPSERT + 内置凭据脱敏）。"""

    def __init__(
        self,
        target: AsyncEngine | SessionProvider | Any,
        tables: AgentTableBundle,
        *,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
        tool_post_sanitizer: Callable[[ToolAuditRecord], ToolAuditRecord] | None = None,
    ) -> None:
        self._sp = coerce_session_provider(target)
        self._tables = tables
        self._sanitizer = sanitizer or TextSanitizer()
        self._post_sanitizer = post_sanitizer
        self._tool_post_sanitizer = tool_post_sanitizer

    def _row_to_turn_audit(self, row: RowMapping) -> TurnAuditRecord:
        raw_phase = row["phase"]
        phase_val: TurnPhase | None = (
            cast(TurnPhase, str(raw_phase))
            if isinstance(raw_phase, str) and is_turn_phase(raw_phase)
            else None
        )
        raw_tc = row["transition_count"]
        return TurnAuditRecord(
            run_id=str(row["run_id"]),
            conversation_uid=str(row["conversation_uid"]),
            user_id=str(row["user_id"]),
            principal=str(row["principal"]) if row["principal"] is not None else None,
            mode=str(row["mode"]),
            status=cast(TurnAuditStatus, str(row["status"])),
            finish_reason=str(row["finish_reason"]) if row["finish_reason"] is not None else None,
            reason_detail=str(row["reason_detail"]) if row["reason_detail"] is not None else None,
            phase=phase_val,
            transition_count=int(raw_tc or 0),
            total_steps=int(row["total_steps"] or 0),
            tool_call_count=int(row["tool_call_count"] or 0),
            subagent_count=int(row["subagent_count"] or 0),
            latency_ms=int(row["latency_ms"] or 0),
            ttft_ms=int(row["ttft_ms"]) if row["ttft_ms"] is not None else None,
            prompt_tokens=int(row["prompt_tokens"] or 0),
            completion_tokens=int(row["completion_tokens"] or 0),
            total_tokens=int(row["total_tokens"] or 0),
            cached_tokens=int(row["cached_tokens"] or 0),
            reasoning_tokens=int(row["reasoning_tokens"] or 0) if "reasoning_tokens" in row else 0,
            model_slot=str(row["model_slot"]) if row["model_slot"] is not None else None,
            provider_id=str(row["provider_id"]) if row["provider_id"] is not None else None,
            system1_ready=bool(row["system1_ready"]),
            guard_verdict=str(row["guard_verdict"]) if row["guard_verdict"] is not None else None,
            guard_source=normalize_guard_source(row["guard_source"]) if row["guard_source"] is not None else None,
            guard_latency_ms=int(row["guard_latency_ms"] or 0),
            fast_lane_route=str(row["fast_lane_route"]) if row["fast_lane_route"] is not None else None,
            compacted_layers=list(row["compacted_layers"] or []),
            tripped_scopes=list(row["tripped_scopes"] or []),
            error_code=str(row["error_code"]) if row["error_code"] is not None else None,
            error_message=str(row["error_message"]) if row["error_message"] is not None else None,
            telemetry=dict(row["telemetry"] or {}),
            created_at=_as_utc_req(row["created_at"]),
        )

    def _row_to_tool_audit(self, row: RowMapping) -> ToolAuditRecord:
        return ToolAuditRecord(
            audit_uid=str(row["audit_uid"]),
            run_id=str(row["run_id"]),
            conversation_uid=str(row["conversation_uid"]),
            message_uid=str(row["message_uid"]) if row["message_uid"] is not None else None,
            user_id=str(row["user_id"]),
            mode=str(row["mode"]),
            step_id=str(row["step_id"] or ""),
            parent_step_id=str(row["parent_step_id"]) if row["parent_step_id"] is not None else None,
            subagent_id=str(row["subagent_id"]) if row["subagent_id"] is not None else None,
            phase=str(row["phase"] or ""),
            tool_name=str(row["tool_name"]),
            pack=str(row["pack"] or "core"),
            risk_level=str(row["risk_level"] or "read"),
            status=cast(ToolAuditStatus, str(row["status"])),
            ok=bool(row["ok"]),
            masked=bool(row["masked"]),
            guard_passed=bool(row["guard_passed"]) if row["guard_passed"] is not None else None,
            retry_count=int(row["retry_count"] or 0),
            latency_ms=int(row["latency_ms"] or 0),
            error_code=str(row["error_code"]) if row["error_code"] is not None else None,
            reject_reason=str(row["reject_reason"]) if row["reject_reason"] is not None else None,
            args_summary=dict(row["args_summary"] or {}),
            result_summary=dict(row["result_summary"] or {}),
            metadata=dict(row["metadata"] or {}),
            created_at=_as_utc_req(row["created_at"]),
        )

    async def _upsert_single_row(
        self,
        conn: DbExecutor,
        tbl: Table,
        pk_col: str,
        pk_val: str,
        values: dict[str, Any],
    ) -> None:
        """按实时方言执行单行幂等 UPSERT（冲突更新排除不可变列 created_at）。"""
        upd_values = {k: v for k, v in values.items() if k != "created_at"}
        dialect = executor_dialect_name(conn, self._sp.dialect_name)
        if dialect == "postgresql":
            stmt_pg = pg_insert(tbl).values(**{pk_col: pk_val, **values})
            stmt_pg = stmt_pg.on_conflict_do_update(index_elements=[tbl.c[pk_col]], set_=upd_values)
            await conn.execute(stmt_pg)
            return
        if dialect == "sqlite":
            stmt_sq = sqlite_insert(tbl).values(**{pk_col: pk_val, **values})
            stmt_sq = stmt_sq.on_conflict_do_update(index_elements=[tbl.c[pk_col]], set_=upd_values)
            await conn.execute(stmt_sq)
            return
        existing = (await conn.execute(select(tbl.c[pk_col]).where(tbl.c[pk_col] == pk_val))).first()
        if existing is not None:
            await conn.execute(update(tbl).where(tbl.c[pk_col] == pk_val).values(**upd_values))
            return
        try:
            async with conn.begin_nested():
                await conn.execute(tbl.insert().values(**{pk_col: pk_val, **values}))
        except IntegrityError as exc:
            res = await conn.execute(update(tbl).where(tbl.c[pk_col] == pk_val).values(**upd_values))
            if int(cast(CursorResult[Any], res).rowcount or 0) == 0:
                raise exc

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord:
        cleaned = sanitize_turn_audit(record, self._sanitizer, post_sanitizer=self._post_sanitizer)
        tbl = self._tables.require("turn_audit")
        values = {
            "conversation_uid": cleaned.conversation_uid,
            "user_id": cleaned.user_id,
            "principal": cleaned.principal,
            "mode": cleaned.mode,
            "status": cleaned.status,
            "finish_reason": cleaned.finish_reason,
            "reason_detail": cleaned.reason_detail,
            "phase": cleaned.phase,
            "transition_count": cleaned.transition_count,
            "total_steps": cleaned.total_steps,
            "tool_call_count": cleaned.tool_call_count,
            "subagent_count": cleaned.subagent_count,
            "latency_ms": cleaned.latency_ms,
            "ttft_ms": cleaned.ttft_ms,
            "prompt_tokens": cleaned.prompt_tokens,
            "completion_tokens": cleaned.completion_tokens,
            "total_tokens": cleaned.total_tokens,
            "cached_tokens": cleaned.cached_tokens,
            "reasoning_tokens": cleaned.reasoning_tokens,
            "model_slot": cleaned.model_slot,
            "provider_id": cleaned.provider_id,
            "system1_ready": cleaned.system1_ready,
            "guard_verdict": cleaned.guard_verdict,
            "guard_source": cleaned.guard_source,
            "guard_latency_ms": cleaned.guard_latency_ms,
            "fast_lane_route": cleaned.fast_lane_route,
            "compacted_layers": list(cleaned.compacted_layers),
            "tripped_scopes": list(cleaned.tripped_scopes),
            "error_code": cleaned.error_code,
            "error_message": cleaned.error_message,
            "telemetry": dict(cleaned.telemetry),
            "created_at": _as_utc_req(cleaned.created_at),
        }

        async def _op(conn: DbExecutor) -> TurnAuditRecord:
            await self._upsert_single_row(conn, tbl, "run_id", cleaned.run_id, values)
            fresh = (await conn.execute(select(tbl).where(tbl.c.run_id == cleaned.run_id))).mappings().one()
            return self._row_to_turn_audit(fresh)

        return await self._sp.run_write(_op)

    def _tool_audit_values(self, cleaned: ToolAuditRecord) -> dict[str, Any]:
        return {
            "run_id": cleaned.run_id,
            "conversation_uid": cleaned.conversation_uid,
            "message_uid": cleaned.message_uid,
            "user_id": cleaned.user_id,
            "mode": cleaned.mode,
            "step_id": cleaned.step_id,
            "parent_step_id": cleaned.parent_step_id,
            "subagent_id": cleaned.subagent_id,
            "phase": cleaned.phase,
            "tool_name": cleaned.tool_name,
            "pack": cleaned.pack,
            "risk_level": cleaned.risk_level,
            "status": cleaned.status,
            "ok": cleaned.ok,
            "masked": cleaned.masked,
            "guard_passed": cleaned.guard_passed,
            "retry_count": cleaned.retry_count,
            "latency_ms": cleaned.latency_ms,
            "error_code": cleaned.error_code,
            "reject_reason": cleaned.reject_reason,
            "args_summary": dict(cleaned.args_summary),
            "result_summary": dict(cleaned.result_summary),
            "metadata": dict(cleaned.metadata),
            "created_at": _as_utc_req(cleaned.created_at),
        }

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord:
        cleaned = sanitize_tool_audit(
            record,
            self._sanitizer,
            post_sanitizer=self._tool_post_sanitizer,
        )
        tbl = self._tables.require("tool_audit")
        values = self._tool_audit_values(cleaned)

        async def _op(conn: DbExecutor) -> ToolAuditRecord:
            await self._upsert_single_row(conn, tbl, "audit_uid", cleaned.audit_uid, values)
            fresh = (await conn.execute(select(tbl).where(tbl.c.audit_uid == cleaned.audit_uid))).mappings().one()
            return self._row_to_tool_audit(fresh)

        return await self._sp.run_write(_op)

    async def record_tool_audits_batch(
        self,
        records: Sequence[ToolAuditRecord],
    ) -> list[ToolAuditRecord]:
        """在单次写事务内批量脱敏、按 audit_uid 去重（后写覆盖先写）并幂等 UPSERT 工具调用审计记录。"""
        if not records:
            return []
        # 批内按 audit_uid 去重，后写覆盖先写，防止 PostgreSQL CardinalityViolationError
        dedup_map: dict[str, ToolAuditRecord] = {}
        for rec in records:
            cleaned = sanitize_tool_audit(
                rec,
                self._sanitizer,
                post_sanitizer=self._tool_post_sanitizer,
            )
            dedup_map[cleaned.audit_uid] = cleaned
        cleaned_list = list(dedup_map.values())
        tbl = self._tables.require("tool_audit")
        rows_to_insert = [{"audit_uid": c.audit_uid, **self._tool_audit_values(c)} for c in cleaned_list]
        uids = [c.audit_uid for c in cleaned_list]

        async def _op(conn: DbExecutor) -> list[ToolAuditRecord]:
            dialect = executor_dialect_name(conn, self._sp.dialect_name)
            if dialect == "postgresql":
                stmt_pg = pg_insert(tbl).values(rows_to_insert)
                upd_cols_pg = {
                    c.name: stmt_pg.excluded[c.name]
                    for c in tbl.columns
                    if c.name not in ("audit_uid", "created_at")
                }
                stmt_pg = stmt_pg.on_conflict_do_update(index_elements=[tbl.c.audit_uid], set_=upd_cols_pg)
                await conn.execute(stmt_pg)
            elif dialect == "sqlite":
                stmt_sq = sqlite_insert(tbl).values(rows_to_insert)
                upd_cols_sq = {
                    c.name: stmt_sq.excluded[c.name]
                    for c in tbl.columns
                    if c.name not in ("audit_uid", "created_at")
                }
                stmt_sq = stmt_sq.on_conflict_do_update(index_elements=[tbl.c.audit_uid], set_=upd_cols_sq)
                await conn.execute(stmt_sq)
            else:
                try:
                    async with conn.begin_nested():
                        await conn.execute(tbl.insert(), rows_to_insert)
                except IntegrityError:
                    for row_vals in rows_to_insert:
                        row_uid = str(row_vals["audit_uid"])
                        upd_vals = {k: v for k, v in row_vals.items() if k != "audit_uid"}
                        await self._upsert_single_row(conn, tbl, "audit_uid", row_uid, upd_vals)
            fresh_rows = (await conn.execute(select(tbl).where(tbl.c.audit_uid.in_(uids)))).mappings().all()
            by_uid = {str(row["audit_uid"]): self._row_to_tool_audit(row) for row in fresh_rows}
            return [by_uid[uid] for uid in uids if uid in by_uid]

        return await self._sp.run_write(_op)

    async def list_turn_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: TurnAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]:
        tbl = self._tables.require("turn_audit")
        stmt = select(tbl)
        if user_id is not None:
            stmt = stmt.where(tbl.c.user_id == str(user_id))
        if conversation_uid is not None:
            stmt = stmt.where(tbl.c.conversation_uid == conversation_uid)
        if mode is not None:
            stmt = stmt.where(tbl.c.mode == mode)
        if status is not None:
            stmt = stmt.where(tbl.c.status == str(status))
        stmt = stmt.order_by(tbl.c.created_at.desc()).offset(offset).limit(limit)
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_turn_audit(row) for row in rows]

    async def list_tool_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        run_id: str | None = None,
        mode: str | None = None,
        status: ToolAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ToolAuditRecord]:
        tbl = self._tables.require("tool_audit")
        stmt = select(tbl)
        if user_id is not None:
            stmt = stmt.where(tbl.c.user_id == str(user_id))
        if conversation_uid is not None:
            stmt = stmt.where(tbl.c.conversation_uid == conversation_uid)
        if run_id is not None:
            stmt = stmt.where(tbl.c.run_id == run_id)
        if mode is not None:
            stmt = stmt.where(tbl.c.mode == mode)
        if status is not None:
            stmt = stmt.where(tbl.c.status == str(status))
        stmt = stmt.order_by(tbl.c.created_at.desc()).offset(offset).limit(limit)
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_tool_audit(row) for row in rows]


__all__ = ["SqlAlchemyAuditStore"]
