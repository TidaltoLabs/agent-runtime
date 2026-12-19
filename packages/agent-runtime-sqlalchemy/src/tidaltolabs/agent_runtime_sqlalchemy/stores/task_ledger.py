"""基于 SessionProvider 的标准化异步任务状态机账本存储实现。"""

from __future__ import annotations

from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, RowMapping, and_, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine
from tidaltolabs.agent_protocol import ArtifactRef, AsyncTaskRecord, TaskStatus

from tidaltolabs.agent_runtime_sqlalchemy._utils import _as_utc, _as_utc_req, _utc_now
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
)
from tidaltolabs.agent_runtime_sqlalchemy.tables import AgentTableBundle


class SqlAlchemyTaskLedgerStore:
    """基于 SessionProvider 的异步任务状态机账本实现。"""

    def __init__(self, target: AsyncEngine | SessionProvider | Any, tables: AgentTableBundle) -> None:
        self._sp = coerce_session_provider(target)
        self._tables = tables

    def _row_to_task(self, row: RowMapping) -> AsyncTaskRecord:
        art_raw = row["artifact"]
        artifact = ArtifactRef.model_validate(art_raw) if isinstance(art_raw, dict) else None
        return AsyncTaskRecord(
            task_uid=str(row["task_uid"]),
            task_type=str(row["task_type"]),
            title=str(row["title"]),
            status=cast(TaskStatus, str(row["status"])),
            conversation_uid=str(row["conversation_uid"]) if row["conversation_uid"] is not None else None,
            owner_id=str(row["owner_id"]) if row["owner_id"] is not None else None,
            worker_id=str(row["worker_id"]) if row["worker_id"] is not None else None,
            stage=str(row["stage"]) if row["stage"] is not None else None,
            progress_pct=int(row["progress_pct"] or 0),
            artifact=artifact,
            summary_payload=dict(row["summary_payload"] or {}),
            error_message=str(row["error_message"]) if row["error_message"] is not None else None,
            created_at=_as_utc_req(row["created_at"]),
            updated_at=_as_utc_req(row["updated_at"]),
        )

    async def create_task(self, record: AsyncTaskRecord) -> AsyncTaskRecord:
        now = _utc_now()
        tbl = self._tables.require("async_task")
        dumped_art = record.artifact.model_dump(by_alias=True, mode="json") if record.artifact else None
        created = _as_utc(record.created_at) or now
        updated = _as_utc(record.updated_at) or now

        async def _op(conn: DbExecutor) -> AsyncTaskRecord:
            await conn.execute(
                tbl.insert().values(
                    task_uid=record.task_uid,
                    task_type=record.task_type,
                    title=record.title,
                    status=record.status,
                    conversation_uid=record.conversation_uid,
                    owner_id=str(record.owner_id) if record.owner_id is not None else None,
                    worker_id=record.worker_id,
                    stage=record.stage,
                    progress_pct=record.progress_pct,
                    artifact=dumped_art,
                    summary_payload=dict(record.summary_payload),
                    error_message=record.error_message,
                    created_at=created,
                    updated_at=updated,
                )
            )
            fresh = (await conn.execute(select(tbl).where(tbl.c.task_uid == record.task_uid))).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def get_task(self, task_uid: str) -> AsyncTaskRecord | None:
        tbl = self._tables.require("async_task")
        async with self._sp.read_session() as conn:
            row = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().first()
        return self._row_to_task(row) if row is not None else None

    async def list_tasks(
        self,
        *,
        conversation_uid: str | None = None,
        owner_id: str | int | None = None,
        status: TaskStatus | None = None,
        limit: int = 50,
    ) -> list[AsyncTaskRecord]:
        tbl = self._tables.require("async_task")
        stmt = select(tbl)
        if conversation_uid is not None:
            stmt = stmt.where(tbl.c.conversation_uid == conversation_uid)
        if owner_id is not None:
            stmt = stmt.where(tbl.c.owner_id == str(owner_id))
        if status is not None:
            stmt = stmt.where(tbl.c.status == status)
        stmt = stmt.order_by(tbl.c.created_at.desc()).limit(limit)
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_task(row) for row in rows]

    async def update_task_progress(
        self,
        task_uid: str,
        *,
        status: TaskStatus | None = None,
        stage: str | None = None,
        progress_pct: int | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        tbl = self._tables.require("async_task")

        async def _op(conn: DbExecutor) -> AsyncTaskRecord:
            existing = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            merged_summary = dict(existing["summary_payload"] or {})
            if summary_payload:
                merged_summary.update(summary_payload)
            eff_status = str(existing["status"])
            if eff_status in {"succeeded", "failed", "cancelled", "interrupted", "expired"}:
                return self._row_to_task(existing)
            if status is not None:
                eff_status = str(status)
            await conn.execute(
                update(tbl)
                .where(and_(tbl.c.task_uid == task_uid, tbl.c.status.in_(["queued", "running"])))
                .values(
                    status=eff_status,
                    stage=stage if stage is not None else existing["stage"],
                    progress_pct=progress_pct if progress_pct is not None else existing["progress_pct"],
                    summary_payload=merged_summary,
                    updated_at=_utc_now(),
                )
            )
            fresh = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def complete_task(
        self,
        task_uid: str,
        *,
        artifact: ArtifactRef | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        tbl = self._tables.require("async_task")

        async def _op(conn: DbExecutor) -> AsyncTaskRecord:
            existing = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            if str(existing["status"]) in {"succeeded", "failed", "cancelled", "interrupted", "expired"}:
                return self._row_to_task(existing)
            merged_summary = dict(existing["summary_payload"] or {})
            if summary_payload:
                merged_summary.update(summary_payload)
            dumped_art = artifact.model_dump(by_alias=True, mode="json") if artifact else None
            await conn.execute(
                update(tbl)
                .where(and_(tbl.c.task_uid == task_uid, tbl.c.status.in_(["queued", "running"])))
                .values(
                    status="succeeded",
                    progress_pct=100,
                    artifact=dumped_art,
                    summary_payload=merged_summary,
                    updated_at=_utc_now(),
                )
            )
            fresh = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def fail_task(
        self,
        task_uid: str,
        *,
        error_message: str,
        status: TaskStatus = "failed",
    ) -> AsyncTaskRecord:
        tbl = self._tables.require("async_task")

        async def _op(conn: DbExecutor) -> AsyncTaskRecord:
            existing = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            if str(existing["status"]) in {"succeeded", "failed", "cancelled", "interrupted", "expired"}:
                return self._row_to_task(existing)
            await conn.execute(
                update(tbl)
                .where(and_(tbl.c.task_uid == task_uid, tbl.c.status.in_(["queued", "running"])))
                .values(
                    status=status,
                    error_message=error_message,
                    updated_at=_utc_now(),
                )
            )
            fresh = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def mark_interrupted_running_tasks(self, *, worker_id: str | None = None) -> int:
        tbl = self._tables.require("async_task")
        now = _utc_now()
        cond: ColumnElement[bool] = tbl.c.status.in_(["queued", "running"])
        if worker_id is not None:
            cond = and_(cond, tbl.c.worker_id == worker_id)

        async def _op(conn: DbExecutor) -> int:
            res = await conn.execute(
                update(tbl)
                .where(cond)
                .values(
                    status="interrupted",
                    error_message=func.coalesce(tbl.c.error_message, "服务重启或主动停止导致任务中断"),
                    updated_at=now,
                )
            )
            return int(cast(CursorResult[Any], res).rowcount or 0)

        return await self._sp.run_write(_op)


__all__ = ["SqlAlchemyTaskLedgerStore"]
