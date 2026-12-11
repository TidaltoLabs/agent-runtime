"""SSE 运行事件流托管与跨 Worker 断点续流经纪人（Memory & Redis Streams）。"""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from typing import Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel
from tidaltolabs.agent_protocol import (
    DonePayload,
    ErrorPayload,
    RunStartedPayload,
    SseEventFrame,
    parse_sse_frame,
)

from tidaltolabs.agent_runtime.errors import RunBusyError, RunNotFoundError

RunStatus = Literal["running", "completed", "failed", "cancelled", "interrupted"]

_TERMINAL_EVENTS = frozenset({"done", "error"})

# 仅当 active_run 等于当前 run_id 时才删除锁键，防止误删后续新 run 持有的锁
_LUA_CLEAR_ACTIVE_RUN = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then "
    "return redis.call('DEL', KEYS[1]) else return 0 end"
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


_SSE_SENTINEL = object()


async def _frames_to_sse_with_heartbeat(
    frames: AsyncIterator[SseEventFrame],
    *,
    heartbeat_interval_seconds: float | None,
) -> AsyncIterator[str]:
    """将异步事件帧迭代器包装为带空闲 `: ping` 心跳的 SSE 文本流（不取消上游迭代器）。"""
    if heartbeat_interval_seconds is None or heartbeat_interval_seconds <= 0:
        async for frame in frames:
            yield frame.to_sse()
        return

    queue: asyncio.Queue[object] = asyncio.Queue()

    async def _pump() -> None:
        try:
            async for frame in frames:
                await queue.put(frame)
            await queue.put(_SSE_SENTINEL)
        except BaseException as exc:
            await queue.put(exc)

    pump_task = asyncio.create_task(_pump())
    try:
        while True:
            try:
                item = await asyncio.wait_for(queue.get(), timeout=heartbeat_interval_seconds)
            except asyncio.TimeoutError:
                yield ": ping\n\n"
                continue
            if item is _SSE_SENTINEL:
                break
            if isinstance(item, BaseException):
                raise item
            assert isinstance(item, SseEventFrame)
            yield item.to_sse()
    finally:
        if not pump_task.done():
            pump_task.cancel()
        with contextlib.suppress(BaseException):
            await pump_task


class RunMeta(BaseModel):
    """单次后台流式运行元信息。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    run_id: str
    conversation_uid: str
    user_id: str
    status: RunStatus = "running"
    last_seq: int = 0
    error_message: str | None = None
    created_at: datetime = Field(default_factory=_utc_now)
    updated_at: datetime = Field(default_factory=_utc_now)


RunnerFactory = Callable[[str], AsyncIterator[SseEventFrame]]


class RunStreamBroker(Protocol):
    """SSE 断点续流、会话防重入锁与后台运行生命周期托管端口。"""

    async def start_run(
        self,
        *,
        conversation_uid: str,
        user_id: str | int,
        runner_factory: RunnerFactory,
        run_id: str | None = None,
    ) -> str: ...

    async def publish(self, run_id: str, frame: SseEventFrame) -> int: ...

    def subscribe(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]: ...

    async def cancel_run(self, run_id: str) -> bool: ...

    async def is_cancelled(self, run_id: str) -> bool: ...

    async def get_meta(self, run_id: str) -> RunMeta | None: ...

    async def get_active_run_id(self, conversation_uid: str) -> str | None: ...

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None: ...


class _MemRunState:
    def __init__(self, meta: RunMeta) -> None:
        self.meta = meta
        self.frames: list[SseEventFrame] = []
        self.cond = asyncio.Condition()
        self.task: asyncio.Task[None] | None = None
        self.cancel_requested = False
        self.started = False


class InMemoryRunBroker:
    """单进程内存 SSE 流经纪人，支持多消费者并发订阅与 afterSeq 历史回放。"""

    def __init__(self, *, retention_seconds: int = 3600) -> None:
        self._retention_seconds = retention_seconds
        self._lock = asyncio.Lock()
        self._runs: dict[str, _MemRunState] = {}
        self._active_by_conv: dict[str, str] = {}

    async def _release_active_lock(self, state: _MemRunState) -> None:
        if not state.meta.conversation_uid:
            return
        async with self._lock:
            if self._active_by_conv.get(state.meta.conversation_uid) == state.meta.run_id:
                self._active_by_conv.pop(state.meta.conversation_uid, None)

    async def start_run(
        self,
        *,
        conversation_uid: str,
        user_id: str | int,
        runner_factory: RunnerFactory,
        run_id: str | None = None,
    ) -> str:
        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        async with self._lock:
            if conversation_uid:
                existing = self._active_by_conv.get(conversation_uid)
                if existing and existing in self._runs and self._runs[existing].meta.status == "running":
                    raise RunBusyError(conversation_uid, existing)
            now = _utc_now()
            meta = RunMeta(
                run_id=rid,
                conversation_uid=conversation_uid,
                user_id=str(user_id),
                status="running",
                last_seq=0,
                created_at=now,
                updated_at=now,
            )
            state = _MemRunState(meta=meta)
            self._runs[rid] = state
            if conversation_uid:
                self._active_by_conv[conversation_uid] = rid

        state.task = asyncio.create_task(self._drive_run(state, runner_factory), name=f"agent-run-{rid}")
        return rid

    async def _drive_run(self, state: _MemRunState, runner_factory: RunnerFactory) -> None:
        state.started = True
        rid = state.meta.run_id
        saw_terminal = False
        try:
            async for raw_frame in runner_factory(rid):
                if state.cancel_requested:
                    break
                if not state.meta.conversation_uid and isinstance(raw_frame.payload, RunStartedPayload):
                    cid = raw_frame.payload.conversation_uid
                    if cid:
                        async with self._lock:
                            state.meta.conversation_uid = cid
                            self._active_by_conv.setdefault(cid, rid)
                if raw_frame.event in _TERMINAL_EVENTS:
                    await self._release_active_lock(state)
                    await self.publish(rid, raw_frame)
                    saw_terminal = True
                    finish = (
                        raw_frame.payload.finish_reason
                        if isinstance(raw_frame.payload, DonePayload)
                        else ""
                    )
                    final_status: RunStatus = (
                        "failed"
                        if raw_frame.event == "error"
                        else ("cancelled" if finish == "cancelled" else "completed")
                    )
                    await self._finish_run(state, status=final_status)
                    break
                await self.publish(rid, raw_frame)

            if state.cancel_requested and not saw_terminal:
                await self._release_active_lock(state)
                seq = state.meta.last_seq + 1
                await self.publish(
                    rid,
                    SseEventFrame(event="done", seq=seq, payload=DonePayload(seq=seq, finish_reason="cancelled")),
                )
                await self._finish_run(state, status="cancelled")
            elif not saw_terminal:
                await self._release_active_lock(state)
                seq = state.meta.last_seq + 1
                await self.publish(
                    rid,
                    SseEventFrame(event="done", seq=seq, payload=DonePayload(seq=seq, finish_reason="stop")),
                )
                await self._finish_run(state, status="completed")
        except asyncio.CancelledError:
            await self._release_active_lock(state)
            if not saw_terminal:
                seq = state.meta.last_seq + 1
                await self._append_frame_direct(
                    state,
                    SseEventFrame(
                        event="error",
                        seq=seq,
                        payload=ErrorPayload(
                            seq=seq,
                            error_code="RUN_CANCELLED",
                            message="运行已取消",
                            retryable=False,
                        ),
                    ),
                )
            await self._finish_run(state, status="cancelled")
        except Exception as exc:
            await self._release_active_lock(state)
            seq = state.meta.last_seq + 1
            await self._append_frame_direct(
                state,
                SseEventFrame(
                    event="error",
                    seq=seq,
                    payload=ErrorPayload(
                        seq=seq,
                        error_code="RUN_INTERNAL_ERROR",
                        message=str(exc),
                        retryable=False,
                    ),
                ),
            )
            await self._finish_run(state, status="failed", error_message=str(exc))
        finally:
            await self._release_active_lock(state)

    async def _append_frame_direct(self, state: _MemRunState, frame: SseEventFrame) -> int:
        async with state.cond:
            seq = state.meta.last_seq + 1
            updated_payload = frame.payload.model_copy(update={"seq": seq})
            stored = SseEventFrame(event=frame.event, seq=seq, payload=updated_payload)
            state.frames.append(stored)
            state.meta.last_seq = seq
            state.meta.updated_at = _utc_now()
            state.cond.notify_all()
            return seq

    async def _finish_run(
        self,
        state: _MemRunState,
        *,
        status: RunStatus,
        error_message: str | None = None,
    ) -> None:
        async with state.cond:
            state.meta.status = status
            state.meta.error_message = error_message
            state.meta.updated_at = _utc_now()
            state.cond.notify_all()

    async def publish(self, run_id: str, frame: SseEventFrame) -> int:
        state = self._runs.get(run_id)
        if state is None:
            raise RunNotFoundError(run_id)
        return await self._append_frame_direct(state, frame)

    async def subscribe(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        state = self._runs.get(run_id)
        if state is None:
            raise RunNotFoundError(run_id)

        cursor = max(0, after_seq)
        while True:
            async with state.cond:
                while cursor >= len(state.frames) and state.meta.status == "running":
                    await state.cond.wait()
                batch = state.frames[cursor:]
                done_after_batch = state.meta.status != "running"

            for frame in batch:
                cursor += 1
                if frame.seq > after_seq:
                    yield frame

            if done_after_batch and cursor >= len(state.frames):
                break

    async def subscribe_sse(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        heartbeat_interval_seconds: float | None = 15.0,
    ) -> AsyncIterator[str]:
        """订阅标准 SSE 文本帧，并在空闲超时周期内输出 `: ping` 心跳保活注释。"""
        async for chunk in _frames_to_sse_with_heartbeat(
            self.subscribe(run_id, after_seq=after_seq),
            heartbeat_interval_seconds=heartbeat_interval_seconds,
        ):
            yield chunk

    async def cancel_run(self, run_id: str) -> bool:
        state = self._runs.get(run_id)
        if state is None or state.meta.status != "running":
            return False
        state.cancel_requested = True
        if state.task and not state.task.done():
            state.task.cancel()
        if not state.started:
            # 后台任务尚未进入 _drive_run try 块时即被取消，直接补充终态避免订阅方无限等待
            seq = state.meta.last_seq + 1
            await self._append_frame_direct(
                state,
                SseEventFrame(
                    event="error",
                    seq=seq,
                    payload=ErrorPayload(
                        seq=seq,
                        error_code="RUN_CANCELLED",
                        message="运行已取消",
                        retryable=False,
                    ),
                ),
            )
            await self._finish_run(state, status="cancelled")
            async with self._lock:
                if self._active_by_conv.get(state.meta.conversation_uid) == run_id:
                    self._active_by_conv.pop(state.meta.conversation_uid, None)
        return True

    async def is_cancelled(self, run_id: str) -> bool:
        state = self._runs.get(run_id)
        return bool(state and state.cancel_requested)

    async def get_meta(self, run_id: str) -> RunMeta | None:
        state = self._runs.get(run_id)
        return state.meta.model_copy(deep=True) if state else None

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        async with self._lock:
            rid = self._active_by_conv.get(conversation_uid)
            if rid and rid in self._runs and self._runs[rid].meta.status == "running":
                return rid
            return None

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        running = [st for st in self._runs.values() if st.meta.status == "running"]
        tasks = [st.task for st in running if st.task and not st.task.done()]
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=max(0.1, grace_seconds))
            for t in pending:
                t.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

        for st in running:
            if st.meta.status == "running":
                seq = st.meta.last_seq + 1
                await self._append_frame_direct(
                    st,
                    SseEventFrame(
                        event="error",
                        seq=seq,
                        payload=ErrorPayload(
                            seq=seq,
                            error_code="RUN_INTERRUPTED",
                            message="服务停机导致运行中断",
                            retryable=True,
                        ),
                    ),
                )
                await self._finish_run(st, status="interrupted", error_message="服务停机导致运行中断")


class RedisStreamBroker:
    """基于 Redis Streams 的跨 Worker SSE 断点续流经纪人（支持 XREAD 阻塞、心跳保活与无 Redis 自动降级）。"""

    def __init__(
        self,
        *,
        redis_client: Any = None,
        sub_redis_client: Any = None,
        redis_provider: Callable[[], Any] | None = None,
        sub_redis_provider: Callable[[], Any] | None = None,
        redis_url: str | None = None,
        key_prefix: str = "agent:run:",
        stream_ttl_seconds: int = 3600,
        active_lock_ttl_seconds: int = 600,
        poll_interval_seconds: float = 0.05,
        xread_block_ms: int = 5000,
        heartbeat_interval_seconds: float = 15.0,
        auto_fallback: bool = True,
    ) -> None:
        self._client = redis_client or (redis_provider() if redis_provider is not None else None)
        self._sub_client = sub_redis_client or (sub_redis_provider() if sub_redis_provider is not None else None)
        self._redis_url = redis_url
        self._prefix = key_prefix
        self._stream_ttl = stream_ttl_seconds
        self._active_ttl = active_lock_ttl_seconds
        self._poll_interval = poll_interval_seconds
        self._xread_block_ms = max(50, int(xread_block_ms))
        self._heartbeat_interval = float(heartbeat_interval_seconds)
        self._auto_fallback = auto_fallback
        self._fallback = InMemoryRunBroker(retention_seconds=stream_ttl_seconds)
        self._using_fallback = False
        self._local_tasks: dict[str, asyncio.Task[None]] = {}
        self._local_wake: dict[str, asyncio.Event] = {}

        if self._client is None and self._redis_url:
            try:
                import redis.asyncio as aioredis

                self._client = aioredis.from_url(self._redis_url, decode_responses=True)
            except Exception:
                if not self._auto_fallback:
                    raise
                self._using_fallback = True
        elif self._client is None:
            if not self._auto_fallback:
                raise ValueError("未提供 redis_client 或 redis_url，且禁用了 auto_fallback。")
            self._using_fallback = True

    def _get_sub_client(self) -> Any:
        return self._sub_client if self._sub_client is not None else self._client

    async def _release_active_lock(self, conversation_uid: str, run_id: str) -> None:
        if self._client is None or not conversation_uid:
            return
        with contextlib.suppress(Exception):
            await self._client.eval(_LUA_CLEAR_ACTIVE_RUN, 1, self._k_active(conversation_uid), run_id)

    async def _publish_terminal_with_retry(self, run_id: str, frame: SseEventFrame) -> int:
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                return await self.publish(run_id, frame)
            except Exception as exc:
                last_exc = exc
                await asyncio.sleep(0.02 * (attempt + 1))
        assert last_exc is not None
        raise last_exc

    @property
    def is_using_fallback(self) -> bool:
        """当前是否处于内存降级模式。"""
        return self._using_fallback

    def _k_events(self, run_id: str) -> str:
        return f"{self._prefix}{run_id}:events"

    def _k_meta(self, run_id: str) -> str:
        return f"{self._prefix}{run_id}:meta"

    def _k_cancel(self, run_id: str) -> str:
        return f"{self._prefix}{run_id}:cancel"

    def _k_active(self, conversation_uid: str) -> str:
        return f"{self._prefix}conv:{conversation_uid}:active_run"

    def _wake_subscribers(self, run_id: str) -> None:
        ev = self._local_wake.get(run_id)
        if ev is not None:
            ev.set()

    async def start_run(
        self,
        *,
        conversation_uid: str,
        user_id: str | int,
        runner_factory: RunnerFactory,
        run_id: str | None = None,
    ) -> str:
        if self._using_fallback or self._client is None:
            return await self._fallback.start_run(
                conversation_uid=conversation_uid,
                user_id=user_id,
                runner_factory=runner_factory,
                run_id=run_id,
            )

        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        if conversation_uid:
            active_key = self._k_active(conversation_uid)
            try:
                acquired = await self._client.set(active_key, rid, nx=True, ex=self._active_ttl)
            except Exception:
                if not self._auto_fallback:
                    raise
                self._using_fallback = True
                return await self._fallback.start_run(
                    conversation_uid=conversation_uid,
                    user_id=user_id,
                    runner_factory=runner_factory,
                    run_id=run_id,
                )

            if not acquired:
                current = await self._client.get(active_key)
                raise RunBusyError(conversation_uid, str(current or "unknown"))

        now = _utc_now()
        meta = RunMeta(
            run_id=rid,
            conversation_uid=conversation_uid,
            user_id=str(user_id),
            status="running",
            last_seq=0,
            created_at=now,
            updated_at=now,
        )
        await self._save_meta(meta)
        self._local_wake.setdefault(rid, asyncio.Event())
        task = asyncio.create_task(self._drive_redis_run(meta, runner_factory), name=f"redis-run-{rid}")
        self._local_tasks[rid] = task
        return rid

    async def _save_meta(self, meta: RunMeta) -> None:
        assert self._client is not None
        meta_key = self._k_meta(meta.run_id)
        mapping = {
            "run_id": meta.run_id,
            "conversation_uid": meta.conversation_uid,
            "user_id": meta.user_id,
            "status": meta.status,
            "last_seq": str(meta.last_seq),
            "error_message": meta.error_message or "",
            "created_at": meta.created_at.isoformat(),
            "updated_at": meta.updated_at.isoformat(),
        }
        await self._client.hset(meta_key, mapping=mapping)
        await self._client.expire(meta_key, self._stream_ttl)

    async def _drive_redis_run(self, meta: RunMeta, runner_factory: RunnerFactory) -> None:
        rid = meta.run_id
        saw_terminal = False
        try:
            async for raw_frame in runner_factory(rid):
                if await self.is_cancelled(rid):
                    break
                if not meta.conversation_uid and isinstance(raw_frame.payload, RunStartedPayload):
                    cid = raw_frame.payload.conversation_uid
                    if cid and self._client is not None:
                        meta.conversation_uid = cid
                        await self._save_meta(meta)
                        with contextlib.suppress(Exception):
                            await self._client.set(self._k_active(cid), rid, nx=True, ex=self._active_ttl)

                if raw_frame.event in _TERMINAL_EVENTS:
                    # 终态帧落流前先行原子释放会话防重入锁，避免客户端收到 done 立即续问误碰 409
                    await self._release_active_lock(meta.conversation_uid, rid)
                    seq = await self._publish_terminal_with_retry(rid, raw_frame)
                    meta.last_seq = seq
                    saw_terminal = True
                    finish = (
                        raw_frame.payload.finish_reason
                        if isinstance(raw_frame.payload, DonePayload)
                        else ""
                    )
                    final_status: RunStatus = (
                        "failed"
                        if raw_frame.event == "error"
                        else ("cancelled" if finish == "cancelled" else "completed")
                    )
                    meta.status = final_status
                    meta.updated_at = _utc_now()
                    await self._save_meta(meta)
                    break

                seq = await self.publish(rid, raw_frame)
                meta.last_seq = seq

            if not saw_terminal:
                cancelled = await self.is_cancelled(rid)
                await self._release_active_lock(meta.conversation_uid, rid)
                seq = meta.last_seq + 1
                await self._publish_terminal_with_retry(
                    rid,
                    SseEventFrame(
                        event="done",
                        seq=seq,
                        payload=DonePayload(seq=seq, finish_reason="cancelled" if cancelled else "stop"),
                    ),
                )
                meta.last_seq = seq
                meta.status = "cancelled" if cancelled else "completed"
                meta.updated_at = _utc_now()
                await self._save_meta(meta)
        except asyncio.CancelledError:
            await self._release_active_lock(meta.conversation_uid, rid)
            if not saw_terminal:
                seq = meta.last_seq + 1
                await self._publish_terminal_with_retry(
                    rid,
                    SseEventFrame(
                        event="error",
                        seq=seq,
                        payload=ErrorPayload(
                            seq=seq,
                            error_code="RUN_CANCELLED",
                            message="运行已取消",
                            retryable=False,
                        ),
                    ),
                )
                meta.last_seq = seq
            meta.status = "cancelled"
            meta.updated_at = _utc_now()
            await self._save_meta(meta)
        except Exception as exc:
            await self._release_active_lock(meta.conversation_uid, rid)
            seq = meta.last_seq + 1
            await self._publish_terminal_with_retry(
                rid,
                SseEventFrame(
                    event="error",
                    seq=seq,
                    payload=ErrorPayload(
                        seq=seq,
                        error_code="RUN_INTERNAL_ERROR",
                        message=str(exc),
                        retryable=False,
                    ),
                ),
            )
            meta.last_seq = seq
            meta.status = "failed"
            meta.error_message = str(exc)
            meta.updated_at = _utc_now()
            await self._save_meta(meta)
        finally:
            self._local_tasks.pop(rid, None)
            self._wake_subscribers(rid)
            await self._release_active_lock(meta.conversation_uid, rid)

    async def publish(self, run_id: str, frame: SseEventFrame) -> int:
        if self._using_fallback or self._client is None:
            return await self._fallback.publish(run_id, frame)

        meta_key = self._k_meta(run_id)
        seq = int(await self._client.hincrby(meta_key, "last_seq", 1))
        dumped = frame.payload.model_copy(update={"seq": seq}).model_dump(by_alias=True, exclude_none=True)
        stream_key = self._k_events(run_id)
        await self._client.xadd(
            stream_key,
            {"event": frame.event, "seq": str(seq), "payload": json.dumps(dumped, ensure_ascii=False, default=str)},
        )
        await self._client.expire(stream_key, self._stream_ttl)
        await self._client.hset(meta_key, mapping={"updated_at": _utc_now().isoformat()})
        await self._client.expire(meta_key, self._stream_ttl)
        self._wake_subscribers(run_id)
        return seq

    async def subscribe(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        if self._using_fallback or self._client is None:
            async for frame in self._fallback.subscribe(run_id, after_seq=after_seq):
                yield frame
            return

        meta = await self.get_meta(run_id)
        if meta is None:
            raise RunNotFoundError(run_id)

        stream_key = self._k_events(run_id)
        last_redis_id = "-"
        sent_max_seq = max(0, after_seq)
        wake = self._local_wake.setdefault(run_id, asyncio.Event())
        sub_client = self._get_sub_client()
        has_xread = callable(getattr(sub_client, "xread", None))

        def _decode_entry(entry_id: Any, fields: dict[Any, Any]) -> SseEventFrame | None:
            nonlocal last_redis_id, sent_max_seq
            last_redis_id = entry_id if isinstance(entry_id, str) else entry_id.decode("utf-8")
            seq_raw = fields.get("seq") or fields.get(b"seq")
            ev_raw = fields.get("event") or fields.get(b"event")
            pl_raw = fields.get("payload") or fields.get(b"payload")
            seq = int(seq_raw.decode("utf-8") if isinstance(seq_raw, bytes) else (seq_raw or 0))
            ev = ev_raw.decode("utf-8") if isinstance(ev_raw, bytes) else str(ev_raw)
            pl_str = pl_raw.decode("utf-8") if isinstance(pl_raw, bytes) else str(pl_raw)
            if seq <= sent_max_seq:
                return None
            sent_max_seq = seq
            return parse_sse_frame(f"event: {ev}\ndata: {pl_str}\n\n")

        while True:
            start_id = "-" if last_redis_id == "-" else f"({last_redis_id}"
            entries = await sub_client.xrange(stream_key, min=start_id, max="+")
            if not entries and has_xread:
                xread_cursor = "0-0" if last_redis_id == "-" else last_redis_id
                xread_res = await sub_client.xread(
                    {stream_key: xread_cursor},
                    count=100,
                    block=self._xread_block_ms,
                )
                if xread_res:
                    entries = xread_res[0][1]

            for entry_id, fields in entries:
                decoded = _decode_entry(entry_id, fields)
                if decoded is not None:
                    yield decoded

            cur_meta = await self.get_meta(run_id)
            if cur_meta is None or cur_meta.status != "running":
                tail_start = "-" if last_redis_id == "-" else f"({last_redis_id}"
                tail_entries = await sub_client.xrange(stream_key, min=tail_start, max="+")
                for entry_id, fields in tail_entries:
                    decoded = _decode_entry(entry_id, fields)
                    if decoded is not None:
                        yield decoded
                break

            if not has_xread:
                wake.clear()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(wake.wait(), timeout=self._poll_interval)

    async def subscribe_sse(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        heartbeat_interval_seconds: float | None = None,
    ) -> AsyncIterator[str]:
        """订阅标准 SSE 文本帧并在空闲超时期间周期性输出 `: ping` 心跳保活注释。"""
        hb = self._heartbeat_interval if heartbeat_interval_seconds is None else heartbeat_interval_seconds
        async for chunk in _frames_to_sse_with_heartbeat(
            self.subscribe(run_id, after_seq=after_seq),
            heartbeat_interval_seconds=hb,
        ):
            yield chunk

    async def cancel_run(self, run_id: str) -> bool:
        if self._using_fallback or self._client is None:
            return await self._fallback.cancel_run(run_id)

        meta = await self.get_meta(run_id)
        if meta is None or meta.status != "running":
            return False
        await self._client.set(self._k_cancel(run_id), "1", ex=self._stream_ttl)
        local_task = self._local_tasks.get(run_id)
        if local_task and not local_task.done():
            local_task.cancel()
        self._wake_subscribers(run_id)
        return True

    async def is_cancelled(self, run_id: str) -> bool:
        if self._using_fallback or self._client is None:
            return await self._fallback.is_cancelled(run_id)
        val = await self._client.get(self._k_cancel(run_id))
        return val is not None

    async def get_meta(self, run_id: str) -> RunMeta | None:
        if self._using_fallback or self._client is None:
            return await self._fallback.get_meta(run_id)

        raw = await self._client.hgetall(self._k_meta(run_id))
        if not raw:
            return None
        decoded: dict[str, str] = {
            (k.decode("utf-8") if isinstance(k, bytes) else str(k)): (
                v.decode("utf-8") if isinstance(v, bytes) else str(v)
            )
            for k, v in raw.items()
        }
        return RunMeta(
            run_id=decoded["run_id"],
            conversation_uid=decoded["conversation_uid"],
            user_id=decoded["user_id"],
            status=decoded.get("status", "running"),  # type: ignore[arg-type]
            last_seq=int(decoded.get("last_seq", "0")),
            error_message=decoded.get("error_message") or None,
            created_at=datetime.fromisoformat(decoded["created_at"]),
            updated_at=datetime.fromisoformat(decoded["updated_at"]),
        )

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        if self._using_fallback or self._client is None:
            return await self._fallback.get_active_run_id(conversation_uid)
        val = await self._client.get(self._k_active(conversation_uid))
        if val is None:
            return None
        return val.decode("utf-8") if isinstance(val, bytes) else str(val)

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        if self._using_fallback or self._client is None:
            await self._fallback.shutdown(grace_seconds=grace_seconds)
            return

        tasks = [t for t in self._local_tasks.values() if not t.done()]
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=max(0.1, grace_seconds))
            for t in pending:
                t.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
