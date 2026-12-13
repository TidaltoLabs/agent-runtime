"""分布式防重入定时调度器（ScheduleStore Port + ScheduleRunner）。"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic.alias_generators import to_camel


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_cron_field(expr: str, low: int, high: int, *, sunday_seven: bool = False) -> set[int]:
    """解析标准 Cron 单字段（支持 `*`、`*/n`、`a-b`、`a-b/n`、`a,b`；星期字段支持 0 与 7 表示周日）。"""
    out: set[int] = set()
    max_bound = 7 if (sunday_seven and high == 6) else high
    for part in expr.split(","):
        token = part.strip()
        if not token:
            raise ValueError(f"非法 Cron 字段片段: {expr!r}")
        step = 1
        if "/" in token:
            base, step_s = token.split("/", 1)
            step = int(step_s)
            if step <= 0:
                raise ValueError(f"Cron 步长必须大于 0: {token!r}")
        else:
            base = token
        if base == "*":
            start, end = low, high
        elif "-" in base:
            s_a, s_b = base.split("-", 1)
            start, end = int(s_a), int(s_b)
        else:
            start = end = int(base)
        if start < low or end > max_bound or start > end:
            raise ValueError(f"Cron 范围越界 [{low}..{max_bound}]: {token!r}")
        for val in range(start, end + 1, step):
            out.add(0 if sunday_seven and val == 7 else val)
    if not out:
        raise ValueError(f"Cron 字段不能为空集: {expr!r}")
    return out


_MONTH_MAX_DAYS = {
    1: 31,
    2: 29,
    3: 31,
    4: 30,
    5: 31,
    6: 30,
    7: 31,
    8: 31,
    9: 30,
    10: 31,
    11: 30,
    12: 31,
}


def _parse_and_validate_cron(
    cron_expr: str,
    tz_name: str,
) -> tuple[set[int], set[int], set[int], set[int], set[int], bool, bool]:
    parts = [p for p in cron_expr.strip().split() if p]
    if len(parts) != 5:
        raise ValueError(f"仅支持标准 5 段 Cron 表达式: {cron_expr!r}")
    mins = _parse_cron_field(parts[0], 0, 59)
    hours = _parse_cron_field(parts[1], 0, 23)
    doms = _parse_cron_field(parts[2], 1, 31)
    months = _parse_cron_field(parts[3], 1, 12)
    dows = _parse_cron_field(parts[4], 0, 7, sunday_seven=True)
    dom_wildcard = parts[2].strip() == "*"
    dow_wildcard = parts[4].strip() == "*"
    ZoneInfo(tz_name)
    if not dom_wildcard and dow_wildcard:
        if not any(d <= _MONTH_MAX_DAYS[m] for m in months for d in doms):
            raise ValueError(f"Cron 月日组合在历法上永不成立: {cron_expr!r}")
    return mins, hours, doms, months, dows, dom_wildcard, dow_wildcard


def validate_cron_expr(cron_expr: str, tz_name: str = "UTC") -> None:
    """O(1) 轻量校验 5 段 Cron 语法、字段范围与时区有效性（避免反序列化暴力分钟扫描）。"""
    _parse_and_validate_cron(cron_expr, tz_name)


def compute_next_cron_run(
    cron_expr: str,
    after: datetime,
    tz_name: str = "UTC",
) -> datetime:
    """计算 5 段标准 Cron（分 时 日 月 周，支持指定时区）在 `after` 之后的下一次 UTC 触发时间。"""
    mins, hours, doms, months, dows, dom_wildcard, dow_wildcard = _parse_and_validate_cron(
        cron_expr, tz_name
    )

    tz = ZoneInfo(tz_name)
    aware_after = after.replace(tzinfo=timezone.utc) if after.tzinfo is None else after
    cur = aware_after.astimezone(tz).replace(second=0, microsecond=0) + timedelta(minutes=1)

    # 最多向后推演 4 年（覆盖闰年 2 月 29 日场景）
    limit_minutes = 4 * 366 * 24 * 60
    for _ in range(limit_minutes):
        # Python weekday() 为 周一=0..周日=6，转为标准 Cron 周日=0、周一=1..周六=6
        cron_dow = (cur.weekday() + 1) % 7
        if cur.month in months and cur.hour in hours and cur.minute in mins:
            dom_match = cur.day in doms
            dow_match = cron_dow in dows
            if dom_wildcard and dow_wildcard:
                day_ok = True
            elif dom_wildcard:
                day_ok = dow_match
            elif dow_wildcard:
                day_ok = dom_match
            else:
                day_ok = dom_match or dow_match
            if day_ok:
                return cur.astimezone(timezone.utc)
        cur += timedelta(minutes=1)
    raise ValueError(f"无法在 4 年窗口内推导出下一次 Cron 触发时间: {cron_expr!r}")


class ScheduledJobRecord(BaseModel):
    """定时任务配置与最近执行状态记录（支持固定间隔或 5 段 Cron + 时区）。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    job_uid: str
    name: str
    interval_seconds: int | None = Field(default=None, ge=1)
    cron_expr: str | None = None
    timezone: str = "UTC"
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

    @model_validator(mode="after")
    def _validate_schedule_rule(self) -> ScheduledJobRecord:
        if self.interval_seconds is None and not self.cron_expr:
            raise ValueError("ScheduledJobRecord 必须至少设置 interval_seconds 或 cron_expr")
        if self.cron_expr:
            validate_cron_expr(self.cron_expr, tz_name=self.timezone)
        else:
            ZoneInfo(self.timezone)
        return self


class ScheduleStore(Protocol):
    """定时任务配置持久化与分布式防重入互斥锁端口协议。"""

    async def upsert_job(self, job: ScheduledJobRecord) -> ScheduledJobRecord: ...

    async def get_job(self, job_uid: str) -> ScheduledJobRecord | None: ...

    async def list_jobs(
        self,
        *,
        owner_id: str | None = None,
        enabled: bool | None = None,
    ) -> list[ScheduledJobRecord]: ...

    async def toggle_job(
        self,
        job_uid: str,
        *,
        enabled: bool,
        owner_id: str | None = None,
    ) -> ScheduledJobRecord | None: ...

    async def list_due_jobs(self, now: datetime | None = None) -> list[ScheduledJobRecord]: ...

    async def acquire_due_lock(
        self,
        job_uid: str,
        worker_id: str,
        *,
        ttl_seconds: int = 60,
        now: datetime | None = None,
    ) -> bool: ...

    async def renew_due_lock(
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

    async def list_jobs(
        self,
        *,
        owner_id: str | None = None,
        enabled: bool | None = None,
    ) -> list[ScheduledJobRecord]:
        async with self._lock:
            items = list(self._jobs.values())
            if owner_id is not None:
                items = [j for j in items if j.owner_id == str(owner_id)]
            if enabled is not None:
                items = [j for j in items if j.enabled is bool(enabled)]
            items.sort(key=lambda j: j.next_run_at)
            return [j.model_copy(deep=True) for j in items]

    async def toggle_job(
        self,
        job_uid: str,
        *,
        enabled: bool,
        owner_id: str | None = None,
    ) -> ScheduledJobRecord | None:
        async with self._lock:
            rec = self._jobs.get(job_uid)
            if rec is None:
                return None
            if owner_id is not None and rec.owner_id != str(owner_id):
                raise PermissionError(f"无权操作其他用户的定时任务: {job_uid}")
            updated = rec.model_copy(update={"enabled": bool(enabled)})
            self._jobs[job_uid] = updated
            return updated.model_copy(deep=True)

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

    async def renew_due_lock(
        self,
        job_uid: str,
        worker_id: str,
        *,
        ttl_seconds: int = 60,
        now: datetime | None = None,
    ) -> bool:
        """由当前持锁 Worker 续期内存租约锁。"""
        cur = now or _utc_now()
        async with self._lock:
            lease = self._leases.get(job_uid)
            if lease is None or lease[0] != worker_id:
                return False
            self._leases[job_uid] = (worker_id, cur + timedelta(seconds=max(1, ttl_seconds)))
            return True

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

                def _calc_next_at(_job: ScheduledJobRecord = latest) -> datetime:
                    base_after = max(cur, _utc_now()) if now is None else cur
                    if _job.cron_expr:
                        return compute_next_cron_run(_job.cron_expr, base_after, tz_name=_job.timezone)
                    assert _job.interval_seconds is not None
                    return base_after + timedelta(seconds=_job.interval_seconds)

                renew_fn = getattr(self._store, "renew_due_lock", None)
                renew_stop = asyncio.Event()
                renew_task: asyncio.Task[None] | None = None
                if callable(renew_fn):
                    interval = max(0.05, min(float(self._lock_ttl) / 2.0, 30.0))

                    async def _keep_lease_alive(
                        _fn: Any = renew_fn,
                        _job_uid: str = latest.job_uid,
                        _stop: asyncio.Event = renew_stop,
                        _interval: float = interval,
                    ) -> None:
                        while not _stop.is_set():
                            try:
                                await asyncio.wait_for(_stop.wait(), timeout=_interval)
                                break
                            except asyncio.TimeoutError:
                                with contextlib.suppress(Exception):
                                    await _fn(
                                        _job_uid,
                                        self._worker_id,
                                        ttl_seconds=self._lock_ttl,
                                    )

                    renew_task = asyncio.create_task(
                        _keep_lease_alive(), name=f"sched-renew-{latest.job_uid[:8]}"
                    )

                try:
                    await self._trigger_fn(latest)
                except Exception as exc:
                    next_at = _calc_next_at()
                    await self._store.record_execution(
                        latest.job_uid,
                        status="failed",
                        next_run_at=next_at,
                        error=str(exc),
                        now=max(cur, _utc_now()) if now is None else cur,
                    )
                else:
                    next_at = _calc_next_at()
                    await self._store.record_execution(
                        latest.job_uid,
                        status="succeeded",
                        next_run_at=next_at,
                        error=None,
                        now=max(cur, _utc_now()) if now is None else cur,
                    )
                    executed.append(latest.job_uid)
                finally:
                    renew_stop.set()
                    if renew_task is not None:
                        await asyncio.gather(renew_task, return_exceptions=True)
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
