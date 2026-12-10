"""分布式防重入定时调度器（ScheduleStore Port + ScheduleRunner）。"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class ScheduledJobRecord(BaseModel):
    """定时任务配置与最近执行状态记录。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    job_uid: str
    name: str
    interval_seconds: int = Field(ge=1)
    next_run_at: datetime
    enabled: bool = True
    mode: str = "default"
    prompt: str
    owner_id: str = "system"
    principal: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    last_run_at: datetime | None = None
    last_status: str | None = None
    last_error: str | None = None


class ScheduleStore(Protocol):
    """定时任务配置持久化与分布式防重入互斥锁端口协议。"""

    async def upsert_job(self, job: ScheduledJobRecord) -> ScheduledJobRecord: ...

    async def get_job(self, job_uid: str) -> ScheduledJobRecord | None: ...

    async def list_due_jobs(self, now: datetime | None = None) -> list[ScheduledJobRecord]: ...

    async def acquire_due_lock(
        self,
        job_uid: str,
        worker_id: str,
        *,
        ttl_seconds: int = 60,
        now: datetime | None = None,
    ) -> bool: ...

    async def release_due_lock(self, job_uid: str, worker_id: str) -> None: ...

    async def record_execution(
        self,
        job_uid: str,
        *,
        status: str,
        next_run_at: datetime,
        error: str | None = None,
        now: datetime | None = None,
    ) -> None: ...


class InMemoryScheduleStore:
    """内存定时任务存储实现，带过期租约锁以模拟多 Worker 互斥防重入。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._jobs: dict[str, ScheduledJobRecord] = {}
        self._leases: dict[str, tuple[str, datetime]] = {}

    async def upsert_job(self, job: ScheduledJobRecord) -> ScheduledJobRecord:
        async with self._lock:
            self._jobs[job.job_uid] = job.model_copy(deep=True)
            return job.model_copy(deep=True)

    async def get_job(self, job_uid: str) -> ScheduledJobRecord | None:
        async with self._lock:
            rec = self._jobs.get(job_uid)
            return rec.model_copy(deep=True) if rec else None

    async def list_due_jobs(self, now: datetime | None = None) -> list[ScheduledJobRecord]:
        cutoff = now or _utc_now()
        async with self._lock:
            due = [j for j in self._jobs.values() if j.enabled and j.next_run_at <= cutoff]
            due.sort(key=lambda j: j.next_run_at)
            return [j.model_copy(deep=True) for j in due]

    async def acquire_due_lock(
        self,
        job_uid: str,
        worker_id: str,
        *,
        ttl_seconds: int = 60,
        now: datetime | None = None,
    ) -> bool:
        cur = now or _utc_now()
        async with self._lock:
            lease = self._leases.get(job_uid)
            if lease is not None:
                holder, expires_at = lease
                if holder != worker_id and expires_at > cur:
                    return False
            self._leases[job_uid] = (worker_id, cur + timedelta(seconds=max(1, ttl_seconds)))
            return True

    async def release_due_lock(self, job_uid: str, worker_id: str) -> None:
        async with self._lock:
            lease = self._leases.get(job_uid)
            if lease is not None and lease[0] == worker_id:
                self._leases.pop(job_uid, None)

    async def record_execution(
        self,
        job_uid: str,
        *,
        status: str,
        next_run_at: datetime,
        error: str | None = None,
        now: datetime | None = None,
    ) -> None:
        cur = now or _utc_now()
        async with self._lock:
            rec = self._jobs.get(job_uid)
            if rec is None:
                return
            self._jobs[job_uid] = rec.model_copy(
                update={
                    "last_run_at": cur,
                    "last_status": status,
                    "last_error": error,
                    "next_run_at": next_run_at,
                }
            )


JobTriggerFn = Callable[[ScheduledJobRecord], Awaitable[None]]


class ScheduleRunner:
    """周期性扫描到期任务并通过分布式锁执行无头 Agent 回合的调度运行器。"""

    def __init__(
        self,
        *,
        store: ScheduleStore,
        trigger_fn: JobTriggerFn,
        worker_id: str | None = None,
        poll_interval_seconds: float = 5.0,
        lock_ttl_seconds: int = 60,
    ) -> None:
        self._store = store
        self._trigger_fn = trigger_fn
        self._worker_id = worker_id or f"worker_{uuid.uuid4().hex[:8]}"
        self._poll_interval = poll_interval_seconds
        self._lock_ttl = lock_ttl_seconds
        self._loop_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    @property
    def worker_id(self) -> str:
        """当前调度器实例持有的 Worker 标识。"""
        return self._worker_id

    async def tick_once(self, now: datetime | None = None) -> list[str]:
        """执行单次到期扫描与抢锁调度，返回本轮实际执行成功的 job_uid 列表。"""
        cur = now or _utc_now()
        executed: list[str] = []
        due_jobs = await self._store.list_due_jobs(now=cur)

        for job in due_jobs:
            locked = await self._store.acquire_due_lock(
                job.job_uid,
                self._worker_id,
                ttl_seconds=self._lock_ttl,
                now=cur,
            )
            if not locked:
                continue

            try:
                # 抢锁后二次校验状态与到期时间，防止等待期间已被其他 Worker 执行完毕
                latest = await self._store.get_job(job.job_uid)
                if latest is None or not latest.enabled or latest.next_run_at > cur:
                    continue

                next_at = cur + timedelta(seconds=latest.interval_seconds)
                try:
                    await self._trigger_fn(latest)
                except Exception as exc:
                    await self._store.record_execution(
                        latest.job_uid,
                        status="failed",
                        next_run_at=next_at,
                        error=str(exc),
                        now=cur,
                    )
                else:
                    await self._store.record_execution(
                        latest.job_uid,
                        status="succeeded",
                        next_run_at=next_at,
                        error=None,
                        now=cur,
                    )
                    executed.append(latest.job_uid)
            finally:
                await self._store.release_due_lock(job.job_uid, self._worker_id)

        return executed

    def start(self) -> None:
        """在当前事件循环中启动后台定时轮询协程。"""
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._stop_event.clear()
        self._loop_task = asyncio.create_task(self._loop(), name=f"schedule-runner-{self._worker_id}")

    async def _loop(self) -> None:
        while not self._stop_event.is_set():
            with contextlib.suppress(Exception):
                await self.tick_once()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._poll_interval)

    async def stop(self) -> None:
        """优雅停止后台轮询循环。"""
        self._stop_event.set()
        if self._loop_task is not None and not self._loop_task.done():
            await asyncio.gather(self._loop_task, return_exceptions=True)
        self._loop_task = None
