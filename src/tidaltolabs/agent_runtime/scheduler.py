"""分布式防重入定时调度器（ScheduleStore Port + ScheduleRunner）。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic.alias_generators import to_camel

logger = logging.getLogger(__name__)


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
    """计算 5 段标准 Cron（分 时 日 月 周，支持指定时区）在 `after` 之后的下一次 UTC 触发时间（字段跳进算法）。"""
    mins, hours, doms, months, dows, dom_wildcard, dow_wildcard = _parse_and_validate_cron(
        cron_expr, tz_name
    )
    sorted_mins = sorted(mins)
    sorted_hours = sorted(hours)
    sorted_months = sorted(months)
    min_hour = sorted_hours[0]
    min_min = sorted_mins[0]

    tz = ZoneInfo(tz_name)
    aware_after = after.replace(tzinfo=timezone.utc) if after.tzinfo is None else after
    # 统一从 UTC 整分起点推进，避免秋季 DST 回拨期间直接对本地时间加 1 分钟丢失 fold 信息
    utc_after = aware_after.astimezone(timezone.utc)
    utc_start = utc_after.replace(second=0, microsecond=0) + timedelta(minutes=1)
    local_cur = utc_start.astimezone(tz)
    max_year = local_cur.year + 5

    # 若起点落在秋季 DST 回拨重叠小时内，按 15 分钟探测（覆盖 Australia/Lord_Howe 等半小时回拨）
    y0, m0, d0, h0 = local_cur.year, local_cur.month, local_cur.day, local_cur.hour
    is_overlap_hour = any(
        datetime(y0, m0, d0, h0, probe_m, tzinfo=tz, fold=1).astimezone(timezone.utc)
        > datetime(y0, m0, d0, h0, probe_m, tzinfo=tz, fold=0).astimezone(timezone.utc)
        for probe_m in (0, 15, 30, 45)
    )
    if is_overlap_hour and m0 in months and h0 in hours:
        cur_d0 = datetime(y0, m0, d0, tzinfo=tz).date()
        dow0 = (cur_d0.weekday() + 1) % 7
        if dom_wildcard and dow_wildcard:
            d0_ok = True
        elif dom_wildcard:
            d0_ok = dow0 in dows
        elif dow_wildcard:
            d0_ok = d0 in doms
        else:
            d0_ok = (d0 in doms) or (dow0 in dows)
        if d0_ok:
            overlap_candidates: list[datetime] = []
            for cand_min in sorted_mins:
                for fold in (0, 1):
                    cand = datetime(y0, m0, d0, h0, cand_min, tzinfo=tz, fold=fold)
                    u_dt = cand.astimezone(timezone.utc)
                    rt = u_dt.astimezone(tz)
                    if (rt.year, rt.month, rt.day, rt.hour, rt.minute) == (y0, m0, d0, h0, cand_min):
                        if u_dt > utc_after and u_dt not in overlap_candidates:
                            overlap_candidates.append(u_dt)
            if overlap_candidates:
                return min(overlap_candidates)

    # 基于 月 -> 日 -> 时 -> 分 字段跳进推演，最多数十次迭代覆盖闰年 2 月 29 日
    year, month, day = local_cur.year, local_cur.month, local_cur.day
    hour, minute = local_cur.hour, local_cur.minute
    while year <= max_year:
        if month not in months:
            next_months = [m for m in sorted_months if m > month]
            if next_months:
                month = next_months[0]
            else:
                year += 1
                month = sorted_months[0]
            day, hour, minute = 1, min_hour, min_min
            continue

        try:
            cur_date = datetime(year, month, day, tzinfo=tz).date()
        except ValueError:
            # 当月无该日（如 2 月 30 日），跳进至下月 1 日
            if month == 12:
                year += 1
                month = 1
            else:
                month += 1
            day, hour, minute = 1, min_hour, min_min
            continue

        cron_dow = (cur_date.weekday() + 1) % 7
        dom_match = day in doms
        dow_match = cron_dow in dows
        if dom_wildcard and dow_wildcard:
            day_ok = True
        elif dom_wildcard:
            day_ok = dow_match
        elif dow_wildcard:
            day_ok = dom_match
        else:
            day_ok = dom_match or dow_match

        if not day_ok:
            next_date = cur_date + timedelta(days=1)
            year, month, day = next_date.year, next_date.month, next_date.day
            hour, minute = min_hour, min_min
            continue

        if hour not in hours:
            next_hours = [h for h in sorted_hours if h > hour]
            if next_hours:
                hour = next_hours[0]
                minute = min_min
            else:
                next_date = cur_date + timedelta(days=1)
                year, month, day = next_date.year, next_date.month, next_date.day
                hour, minute = min_hour, min_min
            continue

        if minute not in mins:
            next_mins = [m for m in sorted_mins if m > minute]
            if next_mins:
                minute = next_mins[0]
            else:
                next_hours = [h for h in sorted_hours if h > hour]
                if next_hours:
                    hour = next_hours[0]
                    minute = min_min
                else:
                    next_date = cur_date + timedelta(days=1)
                    year, month, day = next_date.year, next_date.month, next_date.day
                    hour, minute = min_hour, min_min
            continue

        # 真 DST 往返校验：春季缺失时间往返不一致直接跳过；秋季重叠时间检查 fold=0/1 防跳失第二次
        valid_utc_candidates: list[datetime] = []
        for fold in (0, 1):
            candidate = datetime(year, month, day, hour, minute, tzinfo=tz, fold=fold)
            utc_dt = candidate.astimezone(timezone.utc)
            rt = utc_dt.astimezone(tz)
            if (rt.year, rt.month, rt.day, rt.hour, rt.minute) == (year, month, day, hour, minute):
                if utc_dt not in valid_utc_candidates:
                    valid_utc_candidates.append(utc_dt)
        valid_utc_candidates.sort()
        for utc_dt in valid_utc_candidates:
            if utc_dt > utc_after:
                return utc_dt
        minute += 1
        if minute >= 60:
            minute = 0
            hour += 1
            if hour >= 24:
                next_date = cur_date + timedelta(days=1)
                year, month, day = next_date.year, next_date.month, next_date.day
                hour = 0

    raise ValueError(f"无法在 5 年窗口内推导出下一次 Cron 触发时间: {cron_expr!r}")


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
        worker_id: str | None = None,
    ) -> bool | None: ...


class InMemoryScheduleStore:
    """内存定时任务存储实现，带过期租约锁以模拟多 Worker 互斥防重入。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._jobs: dict[str, ScheduledJobRecord] = {}
        self._leases: dict[str, tuple[str, datetime]] = {}

    async def upsert_job(self, job: ScheduledJobRecord) -> ScheduledJobRecord:
        async with self._lock:
            existing = self._jobs.get(job.job_uid)
            if existing is not None and str(existing.owner_id) != str(job.owner_id):
                raise PermissionError(f"无权覆写其他用户的定时任务: {job.job_uid}")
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
            if lease is None or lease[0] != worker_id or lease[1] <= cur:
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
        worker_id: str | None = None,
    ) -> bool:
        cur = now or _utc_now()
        async with self._lock:
            rec = self._jobs.get(job_uid)
            if rec is None:
                return False
            # Fencing 校验：传入 worker_id 时仅允许仍持有效租约锁的节点写回执行结果
            if worker_id is not None:
                lease = self._leases.get(job_uid)
                if lease is None or lease[0] != worker_id or lease[1] <= cur:
                    return False
            self._jobs[job_uid] = rec.model_copy(
                update={
                    "last_run_at": cur,
                    "last_status": status,
                    "last_error": error,
                    "next_run_at": next_run_at,
                }
            )
            return True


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
        due_jobs = await self._store.list_due_jobs(now=None if now is None else cur)

        for job in due_jobs:
            locked = await self._store.acquire_due_lock(
                job.job_uid,
                self._worker_id,
                ttl_seconds=self._lock_ttl,
                now=None if now is None else cur,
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

                renew_stop = asyncio.Event()
                lease_lost = asyncio.Event()
                interval = max(0.05, min(float(self._lock_ttl) / 2.0, 30.0))
                async def _run_trigger(_job: ScheduledJobRecord = latest) -> None:
                    await self._trigger_fn(_job)

                trigger_task: asyncio.Task[None] = asyncio.create_task(
                    _run_trigger(), name=f"sched-job-{latest.job_uid[:8]}"
                )

                async def _keep_lease_alive(
                    _job_uid: str = latest.job_uid,
                    _stop: asyncio.Event = renew_stop,
                    _lost: asyncio.Event = lease_lost,
                    _interval: float = interval,
                    _trigger: asyncio.Task[None] = trigger_task,
                ) -> None:
                    while not _stop.is_set():
                        try:
                            await asyncio.wait_for(_stop.wait(), timeout=_interval)
                            break
                        except asyncio.TimeoutError:
                            try:
                                renewed = await self._store.renew_due_lock(
                                    _job_uid,
                                    self._worker_id,
                                    ttl_seconds=self._lock_ttl,
                                    now=None if now is None else cur,
                                )
                            except Exception:
                                logger.warning(
                                    "定时任务续约异常，判定失锁并中断执行 job_uid=%s worker_id=%s",
                                    _job_uid,
                                    self._worker_id,
                                    exc_info=True,
                                )
                                renewed = False
                            if not renewed:
                                logger.warning(
                                    "定时任务租约锁已丢失，取消本地执行任务 job_uid=%s worker_id=%s",
                                    _job_uid,
                                    self._worker_id,
                                )
                                _lost.set()
                                if not _trigger.done():
                                    _trigger.cancel()
                                return

                renew_task = asyncio.create_task(
                    _keep_lease_alive(), name=f"sched-renew-{latest.job_uid[:8]}"
                )

                try:
                    await trigger_task
                except asyncio.CancelledError:
                    if lease_lost.is_set():
                        continue
                    raise
                except Exception as exc:
                    if lease_lost.is_set():
                        continue
                    next_at = _calc_next_at()
                    recorded = await self._store.record_execution(
                        latest.job_uid,
                        status="failed",
                        next_run_at=next_at,
                        error=str(exc),
                        now=None if now is None else cur,
                        worker_id=self._worker_id,
                    )
                    if recorded is False:
                        logger.warning(
                            "定时任务失败状态写回未生效（租约锁已丢失或被接管）job_uid=%s worker_id=%s",
                            latest.job_uid,
                            self._worker_id,
                        )
                else:
                    if lease_lost.is_set():
                        continue
                    next_at = _calc_next_at()
                    recorded = await self._store.record_execution(
                        latest.job_uid,
                        status="succeeded",
                        next_run_at=next_at,
                        error=None,
                        now=None if now is None else cur,
                        worker_id=self._worker_id,
                    )
                    if recorded is not False:
                        executed.append(latest.job_uid)
                    else:
                        logger.warning(
                            "定时任务成功状态写回未生效（租约锁已丢失或被接管）job_uid=%s worker_id=%s",
                            latest.job_uid,
                            self._worker_id,
                        )
                finally:
                    renew_stop.set()
                    if not trigger_task.done():
                        trigger_task.cancel()
                    if not renew_task.done():
                        renew_task.cancel()
                    await asyncio.gather(trigger_task, renew_task, return_exceptions=True)
            finally:
                with contextlib.suppress(Exception):
                    await asyncio.shield(self._store.release_due_lock(job.job_uid, self._worker_id))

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

    async def stop(self, *, grace_seconds: float = 0.0) -> None:
        """优雅停止后台轮询循环，宽限期超时后显式 cancel 并等待收敛。"""
        self._stop_event.set()
        task = self._loop_task
        if task is not None and not task.done():
            if grace_seconds > 0:
                _, pending = await asyncio.wait({task}, timeout=grace_seconds)
            else:
                pending = {task}
            if pending and not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self._loop_task = None
