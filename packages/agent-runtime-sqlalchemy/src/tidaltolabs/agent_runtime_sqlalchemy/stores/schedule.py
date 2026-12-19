"""基于 SessionProvider 的分布式原子防重入定时调度存储实现。"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, cast

from sqlalchemy import CursorResult, RowMapping, and_, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine
from tidaltolabs.agent_runtime import ScheduledJobRecord

from tidaltolabs.agent_runtime_sqlalchemy._utils import _as_utc, _as_utc_req, _utc_now
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
    executor_dialect_name,
)
from tidaltolabs.agent_runtime_sqlalchemy.tables import AgentTableBundle


class SqlAlchemyScheduleStore:
    """基于 SessionProvider 的分布式原子防重入定时调度存储实现。"""

    def __init__(self, target: AsyncEngine | SessionProvider | Any, tables: AgentTableBundle) -> None:
        self._sp = coerce_session_provider(target)
        self._tables = tables

    def _row_to_job(self, row: RowMapping) -> ScheduledJobRecord:
        return ScheduledJobRecord(
            job_uid=str(row["job_uid"]),
            name=str(row["name"]),
            interval_seconds=int(row["interval_seconds"]) if row["interval_seconds"] is not None else None,
            cron_expr=str(row["cron_expr"]) if row["cron_expr"] is not None else None,
            timezone=str(row["timezone"] or "UTC"),
            next_run_at=_as_utc_req(row["next_run_at"]),
            enabled=bool(row["enabled"]),
            mode=str(row["mode"]),
            prompt=str(row["prompt"]),
            owner_id=str(row["owner_id"]),
            principal=str(row["principal"]) if row["principal"] is not None else None,
            metadata=dict(row["metadata"] or {}),
            last_run_at=_as_utc(row["last_run_at"]),
            last_status=str(row["last_status"]) if row["last_status"] is not None else None,
            last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        )

    async def upsert_job(self, job: ScheduledJobRecord) -> ScheduledJobRecord:
        tbl = self._tables.require("scheduled_job")
        values = {
            "name": job.name,
            "interval_seconds": job.interval_seconds,
            "cron_expr": job.cron_expr,
            "timezone": job.timezone,
            "next_run_at": _as_utc_req(job.next_run_at),
            "enabled": job.enabled,
            "mode": job.mode,
            "prompt": job.prompt,
            "owner_id": job.owner_id,
            "principal": job.principal,
            "metadata": dict(job.metadata),
            "last_run_at": _as_utc(job.last_run_at),
            "last_status": job.last_status,
            "last_error": job.last_error,
        }

        async def _op(conn: DbExecutor) -> ScheduledJobRecord:
            existing = (
                await conn.execute(select(tbl.c.job_uid, tbl.c.owner_id).where(tbl.c.job_uid == job.job_uid))
            ).first()
            if existing is not None:
                if str(existing[1]) != str(job.owner_id):
                    raise PermissionError(f"无权覆写其他用户的定时任务: {job.job_uid}")
                await conn.execute(update(tbl).where(tbl.c.job_uid == job.job_uid).values(**values))
            else:
                try:
                    # 使用 SAVEPOINT 隔离插入冲突，防止中止外层 PostgreSQL 事务
                    async with conn.begin_nested():
                        await conn.execute(
                            tbl.insert().values(
                                job_uid=job.job_uid,
                                lease_owner=None,
                                lease_expires_at=None,
                                **values,
                            )
                        )
                except IntegrityError as exc:
                    existing2 = (
                        await conn.execute(select(tbl.c.job_uid, tbl.c.owner_id).where(tbl.c.job_uid == job.job_uid))
                    ).first()
                    if existing2 is None:
                        raise
                    if str(existing2[1]) != str(job.owner_id):
                        raise PermissionError(f"无权覆写其他用户的定时任务: {job.job_uid}") from exc
                    await conn.execute(update(tbl).where(tbl.c.job_uid == job.job_uid).values(**values))
            fresh = (await conn.execute(select(tbl).where(tbl.c.job_uid == job.job_uid))).mappings().one()
            return self._row_to_job(fresh)

        for attempt in range(2):
            try:
                return await self._sp.run_write(_op)
            except IntegrityError:
                if attempt == 1:
                    raise
        raise AssertionError("unreachable")

    async def get_job(self, job_uid: str) -> ScheduledJobRecord | None:
        tbl = self._tables.require("scheduled_job")
        async with self._sp.read_session() as conn:
            row = (await conn.execute(select(tbl).where(tbl.c.job_uid == job_uid))).mappings().first()
        return self._row_to_job(row) if row is not None else None

    async def list_jobs(
        self,
        *,
        owner_id: str | None = None,
        enabled: bool | None = None,
    ) -> list[ScheduledJobRecord]:
        tbl = self._tables.require("scheduled_job")
        stmt = select(tbl)
        if owner_id is not None:
            stmt = stmt.where(tbl.c.owner_id == str(owner_id))
        if enabled is not None:
            stmt = stmt.where(tbl.c.enabled.is_(bool(enabled)))
        stmt = stmt.order_by(tbl.c.next_run_at.asc())
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_job(row) for row in rows]

    async def toggle_job(
        self,
        job_uid: str,
        *,
        enabled: bool,
        owner_id: str | None = None,
    ) -> ScheduledJobRecord | None:
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> ScheduledJobRecord | None:
            existing = (await conn.execute(select(tbl).where(tbl.c.job_uid == job_uid))).mappings().first()
            if existing is None:
                return None
            if owner_id is not None and str(existing["owner_id"]) != str(owner_id):
                raise PermissionError(f"无权操作其他用户的定时任务: {job_uid}")
            await conn.execute(update(tbl).where(tbl.c.job_uid == job_uid).values(enabled=bool(enabled)))
            fresh = (await conn.execute(select(tbl).where(tbl.c.job_uid == job_uid))).mappings().one()
            return self._row_to_job(fresh)

        return await self._sp.run_write(_op)

    async def list_due_jobs(self, now: datetime | None = None) -> list[ScheduledJobRecord]:
        tbl = self._tables.require("scheduled_job")
        async with self._sp.read_session() as conn:
            use_db_now = now is None and executor_dialect_name(conn, self._sp.dialect_name) == "postgresql"
            cutoff_expr: Any = func.now() if use_db_now else (_as_utc_req(now) if now is not None else _utc_now())
            stmt = (
                select(tbl)
                .where(and_(tbl.c.enabled.is_(True), tbl.c.next_run_at <= cutoff_expr))
                .order_by(tbl.c.next_run_at.asc())
            )
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_job(row) for row in rows]

    async def acquire_due_lock(
        self,
        job_uid: str,
        worker_id: str,
        *,
        ttl_seconds: int = 60,
        now: datetime | None = None,
    ) -> bool:
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> bool:
            use_db_now = now is None and executor_dialect_name(conn, self._sp.dialect_name) == "postgresql"
            cur_expr: Any = func.now() if use_db_now else (_as_utc_req(now) if now is not None else _utc_now())
            expires_expr: Any = (
                func.now() + timedelta(seconds=ttl_seconds)
                if use_db_now
                else cur_expr + timedelta(seconds=ttl_seconds)
            )
            res = await conn.execute(
                update(tbl)
                .where(
                    and_(
                        tbl.c.job_uid == job_uid,
                        or_(
                            tbl.c.lease_owner.is_(None),
                            tbl.c.lease_owner == worker_id,
                            tbl.c.lease_expires_at <= cur_expr,
                        ),
                    )
                )
                .values(lease_owner=worker_id, lease_expires_at=expires_expr)
            )
            return int(cast(CursorResult[Any], res).rowcount or 0) > 0

        return await self._sp.run_write(_op)

    async def release_due_lock(self, job_uid: str, worker_id: str) -> None:
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> None:
            await conn.execute(
                update(tbl)
                .where(and_(tbl.c.job_uid == job_uid, tbl.c.lease_owner == worker_id))
                .values(lease_owner=None, lease_expires_at=None)
            )

        await self._sp.run_write(_op)

    async def renew_due_lock(
        self,
        job_uid: str,
        worker_id: str,
        *,
        ttl_seconds: int = 60,
        now: datetime | None = None,
    ) -> bool:
        ttl = max(1, ttl_seconds)
        cur = _as_utc_req(now) if now is not None else _utc_now()
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> bool:
            use_pg_now = now is None and executor_dialect_name(conn, self._sp.dialect_name) == "postgresql"
            now_expr: Any = func.now() if use_pg_now else cur
            expires_expr: Any = (
                func.now() + timedelta(seconds=ttl) if use_pg_now else cur + timedelta(seconds=ttl)
            )
            res = await conn.execute(
                update(tbl)
                .where(
                    and_(
                        tbl.c.job_uid == job_uid,
                        tbl.c.lease_owner == worker_id,
                        tbl.c.lease_expires_at > now_expr,
                    )
                )
                .values(lease_expires_at=expires_expr)
            )
            return int(cast(CursorResult[Any], res).rowcount or 0) > 0

        return await self._sp.run_write(_op)

    async def record_execution(
        self,
        job_uid: str,
        *,
        status: str,
        next_run_at: datetime,
        error: str | None = None,
        now: datetime | None = None,
        worker_id: str | None = None,
    ) -> bool:
        cur = _as_utc_req(now) if now is not None else _utc_now()
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> bool:
            use_pg_now = now is None and executor_dialect_name(conn, self._sp.dialect_name) == "postgresql"
            now_expr: Any = func.now() if use_pg_now else cur
            conds = [tbl.c.job_uid == job_uid]
            if worker_id is not None:
                conds.append(tbl.c.lease_owner == worker_id)
                conds.append(tbl.c.lease_expires_at > now_expr)
            res = await conn.execute(
                update(tbl)
                .where(and_(*conds))
                .values(
                    last_run_at=now_expr,
                    last_status=status,
                    last_error=error,
                    next_run_at=_as_utc_req(next_run_at),
                )
            )
            return int(cast(CursorResult[Any], res).rowcount or 0) > 0

        return await self._sp.run_write(_op)


__all__ = ["SqlAlchemyScheduleStore"]
