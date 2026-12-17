"""SSE 运行事件流托管与跨 Worker 断点续流经纪人（Memory & Redis Streams）。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import time
import uuid
import weakref
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal, Protocol, TypeVar, cast

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel
from tidaltolabs.agent_core import InMemoryDispatchPayloadStore
from tidaltolabs.agent_protocol import (
    DonePayload,
    ErrorPayload,
    RunStartedPayload,
    SseEventFrame,
    parse_sse_frame,
)

from tidaltolabs.agent_runtime.errors import RunAccessError, RunBusyError, RunNotFoundError

RunStatus = Literal["running", "completed", "failed", "cancelled", "interrupted"]

_TERMINAL_EVENTS = frozenset({"done", "error"})

# 仅当 active_run 等于当前 run_id 时才删除锁键，防止误删后续新 run 持有的锁
_LUA_CLEAR_ACTIVE_RUN = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
)
_LUA_GETDEL = "local v = redis.call('GET', KEYS[1]); if v then redis.call('DEL', KEYS[1]) end; return v"
# 原子递增 last_seq、拼接首键 seq 并 XADD 落流与刷新 TTL，消除并发发布乱序丢帧
_LUA_PUBLISH_EVENT = (
    "local seq = tonumber(redis.call('HINCRBY', KEYS[1], 'last_seq', 1))\n"
    "local payload = ARGV[2] .. tostring(seq) .. ARGV[3]\n"
    "local maxlen = tonumber(ARGV[8])\n"
    "if maxlen and maxlen > 0 then\n"
    "  redis.call('XADD', KEYS[2], 'MAXLEN', '~', tostring(maxlen), '*', "
    "'event', ARGV[1], 'seq', tostring(seq), 'payload', payload)\n"
    "else\n"
    "  redis.call('XADD', KEYS[2], '*', 'event', ARGV[1], 'seq', tostring(seq), 'payload', payload)\n"
    "end\n"
    "local ttl = tonumber(ARGV[6])\n"
    "redis.call('EXPIRE', KEYS[2], ttl)\n"
    "redis.call('HSET', KEYS[1], 'run_id', ARGV[4], 'updated_at', ARGV[5])\n"
    "redis.call('EXPIRE', KEYS[1], ttl)\n"
    "local active_ttl = tonumber(ARGV[7])\n"
    "if KEYS[3] and KEYS[3] ~= '' and active_ttl and active_ttl > 0 then\n"
    "  redis.call('EXPIRE', KEYS[3], active_ttl)\n"
    "end\n"
    "return seq"
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


_SSE_SENTINEL = object()
_IterItemT = TypeVar("_IterItemT")


@contextlib.asynccontextmanager
async def _closing_async_iter(it: AsyncIterator[_IterItemT]) -> AsyncIterator[AsyncIterator[_IterItemT]]:
    """确保异步迭代器在提前退出或取消时确定性调用 aclose()。"""
    try:
        yield it
    finally:
        close_fn = getattr(it, "aclose", None)
        if callable(close_fn):
            await close_fn()


@dataclass(slots=True)
class _LocalRedisRunState:
    """本机托管的 Redis 运行任务元状态（防止未启动即取消/停机漏写终态或双写重复终态）。"""

    meta: RunMeta
    task: asyncio.Task[None] | None = None
    started: bool = False
    terminal_handled: bool = False


async def frames_to_sse_with_heartbeat(
    frames: AsyncIterator[SseEventFrame],
    *,
    heartbeat_interval_seconds: float | None,
) -> AsyncIterator[str]:
    """将异步事件帧迭代器包装为带空闲 `: ping` 心跳的 SSE 文本流（不取消上游迭代器）。"""
    if heartbeat_interval_seconds is None or heartbeat_interval_seconds <= 0:
        async with _closing_async_iter(frames) as closed_frames:
            async for frame in closed_frames:
                yield frame.to_sse()
        return

    queue: asyncio.Queue[object] = asyncio.Queue()

    async def _pump() -> None:
        try:
            async with _closing_async_iter(frames) as closed_frames:
                async for frame in closed_frames:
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
    metadata: dict[str, Any] = Field(default_factory=dict)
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
        metadata: dict[str, Any] | None = None,
    ) -> str: ...

    async def publish(self, run_id: str, frame: SseEventFrame) -> int: ...

    def subscribe(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]: ...

    def subscribe_frames(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]: ...

    def subscribe_sse(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        heartbeat_interval_seconds: float | None = 15.0,
    ) -> AsyncIterator[str]: ...

    async def cancel_run(self, run_id: str, *, user_id: str | int | None = None) -> bool: ...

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
    """单进程内存 SSE 流经纪人，支持多消费者并发订阅、afterSeq 历史回放与 TTL 过期淘汰。"""

    def __init__(self, *, retention_seconds: float = 3600) -> None:
        self._retention_seconds = float(retention_seconds)
        self._lock = asyncio.Lock()
        self._runs: dict[str, _MemRunState] = {}
        self._active_by_conv: dict[str, str] = {}
        self._shutting_down = False

    def _prune_expired_locked(self) -> int:
        """清理超过保留期且已进入终态的运行记录及残留锁映射（调用方需持有 self._lock）。"""
        if self._retention_seconds < 0:
            return 0
        now = _utc_now()
        expired_ids = [
            rid
            for rid, st in self._runs.items()
            if st.meta.status != "running" and (now - st.meta.updated_at).total_seconds() >= self._retention_seconds
        ]
        for rid in expired_ids:
            st = self._runs.pop(rid, None)
            if st is not None and st.meta.conversation_uid:
                if self._active_by_conv.get(st.meta.conversation_uid) == rid:
                    self._active_by_conv.pop(st.meta.conversation_uid, None)
        return len(expired_ids)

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
        metadata: dict[str, Any] | None = None,
    ) -> str:
        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        async with self._lock:
            self._prune_expired_locked()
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
                metadata=dict(metadata or {}),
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
            async with _closing_async_iter(runner_factory(rid)) as run_stream:
                async for raw_frame in run_stream:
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
                        finish = raw_frame.payload.finish_reason if isinstance(raw_frame.payload, DonePayload) else ""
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
            is_shutting_down = self._shutting_down
            if not saw_terminal:
                seq = state.meta.last_seq + 1
                await self._append_frame_direct(
                    state,
                    SseEventFrame(
                        event="error",
                        seq=seq,
                        payload=ErrorPayload(
                            seq=seq,
                            error_code="RUN_INTERRUPTED" if is_shutting_down else "RUN_CANCELLED",
                            message="服务停机导致运行中断" if is_shutting_down else "运行已取消",
                            retryable=is_shutting_down,
                        ),
                    ),
                )
            await self._finish_run(
                state,
                status="interrupted" if is_shutting_down else "cancelled",
                error_message="服务停机导致运行中断" if is_shutting_down else None,
            )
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

    async def subscribe_frames(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        """订阅强类型 `SseEventFrame` 流（`subscribe` 的语义化对称别名）。"""
        async with contextlib.aclosing(cast(Any, self.subscribe(run_id, after_seq=after_seq))) as stream:
            async for frame in stream:
                yield frame

    async def subscribe_sse(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        heartbeat_interval_seconds: float | None = 15.0,
    ) -> AsyncIterator[str]:
        """订阅标准 SSE 文本帧，并在空闲超时周期内输出 `: ping` 心跳保活注释。"""
        async for chunk in frames_to_sse_with_heartbeat(
            self.subscribe(run_id, after_seq=after_seq),
            heartbeat_interval_seconds=heartbeat_interval_seconds,
        ):
            yield chunk

    async def _append_terminal_if_running(
        self,
        state: _MemRunState,
        *,
        error_code: str,
        message: str,
        retryable: bool,
        status: RunStatus,
        error_message: str | None = None,
    ) -> bool:
        """持 condition 锁原子检查 running 状态并写入唯一终态错误帧，防并发 cancel/shutdown 双写。"""
        async with state.cond:
            if state.meta.status != "running":
                return False
            seq = state.meta.last_seq + 1
            frame = SseEventFrame(
                event="error",
                seq=seq,
                payload=ErrorPayload(
                    seq=seq,
                    error_code=error_code,
                    message=message,
                    retryable=retryable,
                ),
            )
            state.frames.append(frame)
            state.meta.last_seq = seq
            state.meta.status = status
            state.meta.error_message = error_message
            state.meta.updated_at = _utc_now()
            state.cond.notify_all()
        await self._release_active_lock(state)
        return True

    async def cancel_run(self, run_id: str, *, user_id: str | int | None = None) -> bool:
        state = self._runs.get(run_id)
        if state is None:
            return False
        if user_id is not None and str(state.meta.user_id) != str(user_id):
            raise RunAccessError()
        if state.meta.status != "running":
            return False
        state.cancel_requested = True
        if state.task and not state.task.done():
            state.task.cancel()
        if not state.started:
            # 后台任务尚未进入 _drive_run try 块时即被取消，持锁原子补充唯一终态避免并发双写
            await self._append_terminal_if_running(
                state,
                error_code="RUN_CANCELLED",
                message="运行已取消",
                retryable=False,
                status="cancelled",
            )
        return True

    async def is_cancelled(self, run_id: str) -> bool:
        state = self._runs.get(run_id)
        return bool(state and state.cancel_requested)

    async def get_meta(self, run_id: str) -> RunMeta | None:
        async with self._lock:
            self._prune_expired_locked()
            state = self._runs.get(run_id)
        return state.meta.model_copy(deep=True) if state else None

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        async with self._lock:
            rid = self._active_by_conv.get(conversation_uid)
            if rid and rid in self._runs and self._runs[rid].meta.status == "running":
                return rid
            return None

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        self._shutting_down = True
        try:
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
                    await self._append_terminal_if_running(
                        st,
                        error_code="RUN_INTERRUPTED",
                        message="服务停机导致运行中断",
                        retryable=True,
                        status="interrupted",
                        error_message="服务停机导致运行中断",
                    )
        finally:
            self._shutting_down = False


class RedisStreamBroker:
    """基于 Redis Streams 的跨 Worker SSE 断点续流经纪人（支持运行期懒解析、不锁死自动降级与动态 TTL）。"""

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
        ttl_provider: Callable[[], int] | None = None,
        active_ttl_provider: Callable[[], int] | None = None,
        poll_interval_seconds: float = 0.05,
        xread_block_ms: int = 5000,
        heartbeat_interval_seconds: float = 15.0,
        auto_fallback: bool = True,
        stream_maxlen: int = 5000,
        cancel_check_interval_seconds: float = 0.2,
        cancel_grace_seconds: float = 0.2,
    ) -> None:
        self._static_client = redis_client
        self._static_sub_client = sub_redis_client
        self._redis_provider = redis_provider
        self._sub_redis_provider = sub_redis_provider
        self._url_client: Any = None
        self._redis_url = redis_url
        self._prefix = key_prefix
        self._stream_ttl = max(1, int(stream_ttl_seconds))
        self._active_ttl = max(1, int(active_lock_ttl_seconds))
        self._ttl_provider = ttl_provider
        self._active_ttl_provider = active_ttl_provider
        self._poll_interval = poll_interval_seconds
        self._xread_block_ms = max(50, int(xread_block_ms))
        self._heartbeat_interval = float(heartbeat_interval_seconds)
        self._auto_fallback = auto_fallback
        self._stream_maxlen = max(100, int(stream_maxlen))
        self._cancel_check_interval = max(0.0, float(cancel_check_interval_seconds))
        self._cancel_grace_seconds = max(0.0, float(cancel_grace_seconds))
        self._fallback = InMemoryRunBroker(retention_seconds=self._stream_ttl)
        self._fallback_run_ids: set[str] = set()
        self._static_fallback = False
        self._last_fallback_state = False
        self._shutting_down = False
        self._local_tasks: dict[str, asyncio.Task[None]] = {}
        self._local_runs: dict[str, _LocalRedisRunState] = {}
        self._conv_by_run: dict[str, str] = {}
        self._local_wake: dict[str, set[asyncio.Event]] = {}
        self._publish_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()
        self._cancel_cache: OrderedDict[str, tuple[float, bool]] = OrderedDict()
        self._cancel_cache_maxlen = 2048
        self._xadd_kwargs_cache: dict[int, dict[str, Any]] = {}

        if self._static_client is None and self._redis_url:
            try:
                import redis.asyncio as aioredis

                self._url_client = aioredis.from_url(self._redis_url, decode_responses=True)
            except Exception:
                if self._redis_provider is None:
                    if not self._auto_fallback:
                        raise
                    self._static_fallback = True
                    self._last_fallback_state = True
        elif self._static_client is None and self._redis_provider is None:
            if not self._auto_fallback:
                raise ValueError("未提供 redis_client、redis_provider 或 redis_url，且禁用了 auto_fallback。")
            self._static_fallback = True
            self._last_fallback_state = True

    def _resolve_stream_ttl(self) -> int:
        if self._ttl_provider is not None:
            return max(1, int(self._ttl_provider()))
        return self._stream_ttl

    def _resolve_active_ttl(self) -> int:
        if self._active_ttl_provider is not None:
            return max(1, int(self._active_ttl_provider()))
        if self._ttl_provider is not None:
            return max(1, min(self._active_ttl, int(self._ttl_provider())))
        return self._active_ttl

    def _compute_xadd_kwargs_for(self, client: Any) -> dict[str, Any]:
        if client is None:
            return {}
        cid = id(client)
        cached = self._xadd_kwargs_cache.get(cid)
        if cached is not None:
            return cached
        xadd_fn = getattr(client, "xadd", None)
        if not callable(xadd_fn):
            self._xadd_kwargs_cache[cid] = {}
            return {}
        try:
            sig = inspect.signature(xadd_fn)
        except (TypeError, ValueError):
            self._xadd_kwargs_cache[cid] = {}
            return {}
        kwargs: dict[str, Any] = {}
        if "maxlen" in sig.parameters:
            kwargs["maxlen"] = self._stream_maxlen
        if "approximate" in sig.parameters:
            kwargs["approximate"] = True
        # 控制缓存容量避免长跑测试对象频繁重建无限增长
        if len(self._xadd_kwargs_cache) >= 32:
            self._xadd_kwargs_cache.clear()
        self._xadd_kwargs_cache[cid] = kwargs
        return kwargs

    async def _resolve_client(self) -> Any:
        """运行期按需解析主 Redis 客户端（支持延迟初始化、同步/异步 provider 与恢复自动切回）。"""
        if self._static_fallback:
            self._last_fallback_state = True
            return None
        if self._static_client is not None:
            self._last_fallback_state = False
            return self._static_client
        if self._url_client is not None:
            self._last_fallback_state = False
            return self._url_client
        if self._redis_provider is not None:
            try:
                client = self._redis_provider()
                if inspect.isawaitable(client):
                    client = await client
            except Exception:
                if not self._auto_fallback:
                    raise
                self._last_fallback_state = True
                return None
            if client is None:
                if not self._auto_fallback:
                    raise RuntimeError("redis_provider 返回 None，且禁用了 auto_fallback。")
                self._last_fallback_state = True
                return None
            self._last_fallback_state = False
            return client
        if not self._auto_fallback:
            raise RuntimeError("Redis 客户端不可用，且禁用了 auto_fallback。")
        self._last_fallback_state = True
        return None

    async def _resolve_sub_client(self, main_client: Any) -> Any:
        """按需解析订阅专用 Redis 客户端，未配置或不可用时回退主客户端。"""
        if self._static_sub_client is not None:
            return self._static_sub_client
        if self._sub_redis_provider is not None:
            try:
                sub = self._sub_redis_provider()
                if inspect.isawaitable(sub):
                    sub = await sub
                if sub is not None:
                    return sub
            except Exception:
                return main_client
        return main_client

    async def _release_active_lock(
        self,
        conversation_uid: str,
        run_id: str,
        *,
        client: Any = None,
    ) -> None:
        if not conversation_uid:
            return
        target = client if client is not None else await self._resolve_client()
        if target is None:
            return
        with contextlib.suppress(Exception):
            await target.eval(_LUA_CLEAR_ACTIVE_RUN, 1, self._k_active(conversation_uid), run_id)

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
        """当前或最近一次操作是否处于内存降级模式。"""
        return self._static_fallback or self._last_fallback_state

    def _k_events(self, run_id: str) -> str:
        return f"{self._prefix}{run_id}:events"

    def _k_meta(self, run_id: str) -> str:
        return f"{self._prefix}{run_id}:meta"

    def _k_cancel(self, run_id: str) -> str:
        return f"{self._prefix}{run_id}:cancel"

    def _k_active(self, conversation_uid: str) -> str:
        return f"{self._prefix}conv:{conversation_uid}:active_run"

    def _wake_subscribers(self, run_id: str) -> None:
        for ev in list(self._local_wake.get(run_id, ())):
            ev.set()

    def _set_cancel_cache(self, run_id: str, ts: float, cancelled: bool) -> None:
        self._cancel_cache[run_id] = (ts, cancelled)
        self._cancel_cache.move_to_end(run_id)
        while len(self._cancel_cache) > self._cancel_cache_maxlen:
            self._cancel_cache.popitem(last=False)

    async def _start_fallback_run(
        self,
        *,
        conversation_uid: str,
        user_id: str | int,
        runner_factory: RunnerFactory,
        run_id: str | None,
        metadata: dict[str, Any] | None,
    ) -> str:
        rid = await self._fallback.start_run(
            conversation_uid=conversation_uid,
            user_id=user_id,
            runner_factory=runner_factory,
            run_id=run_id,
            metadata=metadata,
        )
        # 同步剔除已被 InMemoryStreamBroker TTL 淘汰的历史记录，避免长驻进程集合无界增长
        active_fallback_runs = getattr(self._fallback, "_runs", None)
        if isinstance(active_fallback_runs, dict) and self._fallback_run_ids:
            self._fallback_run_ids.intersection_update(active_fallback_runs.keys())
        self._fallback_run_ids.add(rid)
        return rid

    async def start_run(
        self,
        *,
        conversation_uid: str,
        user_id: str | int,
        runner_factory: RunnerFactory,
        run_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        client = await self._resolve_client()
        if client is None:
            return await self._start_fallback_run(
                conversation_uid=conversation_uid,
                user_id=user_id,
                runner_factory=runner_factory,
                run_id=run_id,
                metadata=metadata,
            )

        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        active_ttl = self._resolve_active_ttl()
        if conversation_uid:
            active_key = self._k_active(conversation_uid)
            try:
                acquired = await client.set(active_key, rid, nx=True, ex=active_ttl)
            except Exception:
                if not self._auto_fallback:
                    raise
                self._last_fallback_state = True
                return await self._start_fallback_run(
                    conversation_uid=conversation_uid,
                    user_id=user_id,
                    runner_factory=runner_factory,
                    run_id=rid,
                    metadata=metadata,
                )

            if not acquired:
                current = await client.get(active_key)
                cur_str = current.decode("utf-8") if isinstance(current, bytes) else str(current or "unknown")
                raise RunBusyError(conversation_uid, cur_str)

        now = _utc_now()
        meta = RunMeta(
            run_id=rid,
            conversation_uid=conversation_uid,
            user_id=str(user_id),
            status="running",
            last_seq=0,
            metadata=dict(metadata or {}),
            created_at=now,
            updated_at=now,
        )
        try:
            await self._save_meta(meta, include_last_seq=True, client=client)
        except BaseException:
            with contextlib.suppress(Exception):
                await asyncio.shield(self._release_active_lock(conversation_uid, rid, client=client))
            raise
        if conversation_uid:
            self._conv_by_run[rid] = conversation_uid
        local_state = _LocalRedisRunState(meta=meta)
        self._local_runs[rid] = local_state
        task = asyncio.create_task(
            self._drive_redis_run(meta, runner_factory, local_state=local_state, client=client),
            name=f"redis-run-{rid}",
        )
        local_state.task = task
        self._local_tasks[rid] = task
        return rid

    async def _save_meta(
        self,
        meta: RunMeta,
        *,
        include_last_seq: bool = False,
        client: Any = None,
    ) -> None:
        target = client if client is not None else await self._resolve_client()
        if target is None:
            return
        meta_key = self._k_meta(meta.run_id)
        mapping: dict[str, str] = {
            "run_id": meta.run_id,
            "conversation_uid": meta.conversation_uid,
            "user_id": meta.user_id,
            "status": meta.status,
            "error_message": meta.error_message or "",
            "metadata": json.dumps(meta.metadata, ensure_ascii=False, default=str),
            "created_at": meta.created_at.isoformat(),
            "updated_at": meta.updated_at.isoformat(),
        }
        if include_last_seq:
            mapping["last_seq"] = str(meta.last_seq)
        stream_ttl = self._resolve_stream_ttl()
        await target.hset(meta_key, mapping=mapping)
        await target.expire(meta_key, stream_ttl)

    async def _drive_redis_run(
        self,
        meta: RunMeta,
        runner_factory: RunnerFactory,
        *,
        local_state: _LocalRedisRunState | None = None,
        client: Any = None,
    ) -> None:
        if local_state is not None:
            if local_state.terminal_handled:
                return
            local_state.started = True
        rid = meta.run_id
        saw_terminal = False
        try:
            async with _closing_async_iter(runner_factory(rid)) as run_stream:
                async for raw_frame in run_stream:
                    if await self.is_cancelled(rid):
                        break
                    if not meta.conversation_uid and isinstance(raw_frame.payload, RunStartedPayload):
                        cid = raw_frame.payload.conversation_uid
                        cur_client = client if client is not None else await self._resolve_client()
                        if cid and cur_client is not None:
                            meta.conversation_uid = cid
                            self._conv_by_run[rid] = cid
                            await self._save_meta(meta, client=cur_client)
                            with contextlib.suppress(Exception):
                                await cur_client.set(
                                    self._k_active(cid),
                                    rid,
                                    nx=True,
                                    ex=self._resolve_active_ttl(),
                                )

                    if raw_frame.event in _TERMINAL_EVENTS:
                        # 终态帧落流前先行原子释放会话防重入锁，避免客户端收到 done 立即续问误碰 409
                        await self._release_active_lock(meta.conversation_uid, rid, client=client)
                        seq = await self._publish_terminal_with_retry(rid, raw_frame)
                        meta.last_seq = seq
                        saw_terminal = True
                        finish = raw_frame.payload.finish_reason if isinstance(raw_frame.payload, DonePayload) else ""
                        final_status: RunStatus = (
                            "failed"
                            if raw_frame.event == "error"
                            else ("cancelled" if finish == "cancelled" else "completed")
                        )
                        meta.status = final_status
                        meta.updated_at = _utc_now()
                        await self._save_meta(meta, client=client)
                        break

                    seq = await self.publish(rid, raw_frame)
                    meta.last_seq = seq

            if not saw_terminal:
                cancelled = await self.is_cancelled(rid)
                await self._release_active_lock(meta.conversation_uid, rid, client=client)
                seq = meta.last_seq + 1
                seq = await self._publish_terminal_with_retry(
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
                await self._save_meta(meta, client=client)
        except asyncio.CancelledError:
            await self._release_active_lock(meta.conversation_uid, rid, client=client)
            is_shutting_down = self._shutting_down
            if not saw_terminal:
                seq = meta.last_seq + 1
                seq = await self._publish_terminal_with_retry(
                    rid,
                    SseEventFrame(
                        event="error",
                        seq=seq,
                        payload=ErrorPayload(
                            seq=seq,
                            error_code="RUN_INTERRUPTED" if is_shutting_down else "RUN_CANCELLED",
                            message="服务停机导致运行中断" if is_shutting_down else "运行已取消",
                            retryable=is_shutting_down,
                        ),
                    ),
                )
                meta.last_seq = seq
            meta.status = "interrupted" if is_shutting_down else "cancelled"
            if is_shutting_down:
                meta.error_message = "服务停机导致运行中断"
            meta.updated_at = _utc_now()
            await self._save_meta(meta, client=client)
        except Exception as exc:
            await self._release_active_lock(meta.conversation_uid, rid, client=client)
            seq = meta.last_seq + 1
            seq = await self._publish_terminal_with_retry(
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
            await self._save_meta(meta, client=client)
        finally:
            self._local_tasks.pop(rid, None)
            self._local_runs.pop(rid, None)
            self._conv_by_run.pop(rid, None)
            self._cancel_cache.pop(rid, None)
            self._wake_subscribers(rid)
            await self._release_active_lock(meta.conversation_uid, rid, client=client)

    async def _resolve_conv_for_publish(self, run_id: str, meta_key: str, *, client: Any) -> str:
        cached = self._conv_by_run.get(run_id)
        if cached:
            return cached
        local = self._local_runs.get(run_id)
        if local is not None and local.meta.conversation_uid:
            self._conv_by_run[run_id] = local.meta.conversation_uid
            return local.meta.conversation_uid
        hget_fn = getattr(client, "hget", None)
        if callable(hget_fn):
            with contextlib.suppress(Exception):
                raw_conv = await hget_fn(meta_key, "conversation_uid")
                if raw_conv:
                    conv_uid = raw_conv.decode("utf-8") if isinstance(raw_conv, bytes) else str(raw_conv)
                    if conv_uid:
                        self._conv_by_run[run_id] = conv_uid
                        return conv_uid
        return ""

    def _get_publish_lock(self, run_id: str) -> asyncio.Lock:
        lock = self._publish_locks.get(run_id)
        if lock is None:
            lock = asyncio.Lock()
            self._publish_locks[run_id] = lock
        return lock

    async def publish(self, run_id: str, frame: SseEventFrame) -> int:
        if run_id in self._fallback_run_ids:
            return await self._fallback.publish(run_id, frame)
        client = await self._resolve_client()
        if client is None:
            return await self._fallback.publish(run_id, frame)

        async with self._get_publish_lock(run_id):
            meta_key = self._k_meta(run_id)
            stream_key = self._k_events(run_id)
            now_iso = _utc_now().isoformat()
            stream_ttl = self._resolve_stream_ttl()
            active_ttl = self._resolve_active_ttl()
            conv_uid = (
                await self._resolve_conv_for_publish(run_id, meta_key, client=client)
                if frame.event not in _TERMINAL_EVENTS
                else ""
            )

            # 真实 redis-py（具备 register_script）走单条 Lua 原子 HINCRBY+XADD+EXPIRE；
            # 测试 FakeRedis 在上层 _get_publish_lock(run_id) 互斥串行化下执行
            if callable(getattr(client, "register_script", None)):
                raw_dumped = frame.payload.model_dump(by_alias=True, exclude_none=True)
                rest = {k: v for k, v in raw_dumped.items() if k != "seq"}
                rest_json = json.dumps(rest, ensure_ascii=False, default=str)
                payload_suffix = "}" if rest_json == "{}" else ("," + rest_json[1:])
                xadd_kwargs = self._compute_xadd_kwargs_for(client)
                maxlen_val = int(xadd_kwargs.get("maxlen") or 0)
                keys = [meta_key, stream_key]
                if conv_uid:
                    keys.append(self._k_active(conv_uid))
                seq = int(
                    await client.eval(
                        _LUA_PUBLISH_EVENT,
                        len(keys),
                        *keys,
                        frame.event,
                        '{"seq":',
                        payload_suffix,
                        run_id,
                        now_iso,
                        str(stream_ttl),
                        str(active_ttl if conv_uid else 0),
                        str(maxlen_val),
                    )
                )
            else:
                seq = int(await client.hincrby(meta_key, "last_seq", 1))
                dumped = frame.payload.model_copy(update={"seq": seq}).model_dump(by_alias=True, exclude_none=True)
                xadd_fields = {
                    "event": frame.event,
                    "seq": str(seq),
                    "payload": json.dumps(dumped, ensure_ascii=False, default=str),
                }
                xadd_kwargs = self._compute_xadd_kwargs_for(client)
                pipe_fn = getattr(client, "pipeline", None)
                if callable(pipe_fn):
                    pipe = pipe_fn(transaction=False)
                    pipe.xadd(stream_key, xadd_fields, **xadd_kwargs)
                    pipe.expire(stream_key, stream_ttl)
                    pipe.hset(meta_key, mapping={"run_id": run_id, "updated_at": now_iso})
                    pipe.expire(meta_key, stream_ttl)
                    if conv_uid:
                        pipe.expire(self._k_active(conv_uid), active_ttl)
                    await pipe.execute()
                else:
                    await client.xadd(stream_key, xadd_fields, **xadd_kwargs)
                    await client.expire(stream_key, stream_ttl)
                    await client.hset(meta_key, mapping={"run_id": run_id, "updated_at": now_iso})
                    await client.expire(meta_key, stream_ttl)
                    if conv_uid:
                        await client.expire(self._k_active(conv_uid), active_ttl)

        self._wake_subscribers(run_id)
        return seq

    async def subscribe(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        if run_id in self._fallback_run_ids:
            async for frame in self._fallback.subscribe(run_id, after_seq=after_seq):
                yield frame
            return
        client = await self._resolve_client()
        if client is None:
            async for frame in self._fallback.subscribe(run_id, after_seq=after_seq):
                yield frame
            return

        meta = await self.get_meta(run_id)
        if meta is None:
            raise RunNotFoundError(run_id)

        stream_key = self._k_events(run_id)
        last_redis_id = "-"
        sent_max_seq = max(0, after_seq)
        wake = asyncio.Event()
        waiters = self._local_wake.setdefault(run_id, set())
        waiters.add(wake)
        sub_client = await self._resolve_sub_client(client)
        has_xread = callable(getattr(sub_client, "xread", None))

        def _decode_entry(entry_id: Any, fields: dict[Any, Any]) -> tuple[SseEventFrame | None, bool]:
            nonlocal last_redis_id, sent_max_seq
            last_redis_id = entry_id if isinstance(entry_id, str) else entry_id.decode("utf-8")
            seq_raw = fields.get("seq") or fields.get(b"seq")
            ev_raw = fields.get("event") or fields.get(b"event")
            pl_raw = fields.get("payload") or fields.get(b"payload")
            seq = int(seq_raw.decode("utf-8") if isinstance(seq_raw, bytes) else (seq_raw or 0))
            ev = ev_raw.decode("utf-8") if isinstance(ev_raw, bytes) else str(ev_raw)
            pl_str = pl_raw.decode("utf-8") if isinstance(pl_raw, bytes) else str(pl_raw)
            is_term = ev in _TERMINAL_EVENTS
            if seq <= sent_max_seq:
                return None, is_term
            sent_max_seq = seq
            return parse_sse_frame(f"event: {ev}\ndata: {pl_str}\n\n"), is_term

        saw_terminal = False
        try:
            while not saw_terminal:
                # 在读取流之前先清空本订阅者的 wake 标志，防止读取与 wait 之间的并发遗漏通知
                wake.clear()
                start_id = "-" if last_redis_id == "-" else f"({last_redis_id}"
                entries = await sub_client.xrange(stream_key, min=start_id, max="+")
                if not entries:
                    cur_meta = await self.get_meta(run_id)
                    if cur_meta is None or cur_meta.status != "running":
                        tail_start = "-" if last_redis_id == "-" else f"({last_redis_id}"
                        tail_entries = await sub_client.xrange(stream_key, min=tail_start, max="+")
                        for entry_id, fields in tail_entries:
                            decoded, _ = _decode_entry(entry_id, fields)
                            if decoded is not None:
                                yield decoded
                        break

                if not entries and has_xread and not wake.is_set():
                    xread_cursor = "0-0" if last_redis_id == "-" else last_redis_id
                    try:
                        xread_res = await sub_client.xread(
                            {stream_key: xread_cursor},
                            count=100,
                            block=self._xread_block_ms,
                        )
                        if xread_res:
                            entries = xread_res[0][1]
                    except Exception:
                        entries = []

                for entry_id, fields in entries:
                    decoded, is_term = _decode_entry(entry_id, fields)
                    if is_term:
                        saw_terminal = True
                    if decoded is not None:
                        yield decoded

                if saw_terminal:
                    break

                if not entries:
                    cur_meta = await self.get_meta(run_id)
                    if cur_meta is None or cur_meta.status != "running":
                        tail_start = "-" if last_redis_id == "-" else f"({last_redis_id}"
                        tail_entries = await sub_client.xrange(stream_key, min=tail_start, max="+")
                        for entry_id, fields in tail_entries:
                            decoded, _ = _decode_entry(entry_id, fields)
                            if decoded is not None:
                                yield decoded
                        break

                    if not has_xread and not wake.is_set():
                        with contextlib.suppress(asyncio.TimeoutError):
                            await asyncio.wait_for(wake.wait(), timeout=self._poll_interval)
        finally:
            cur_waiters = self._local_wake.get(run_id)
            if cur_waiters is not None:
                cur_waiters.discard(wake)
                if not cur_waiters:
                    self._local_wake.pop(run_id, None)

    async def subscribe_frames(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        """订阅强类型 `SseEventFrame` 流（`subscribe` 的语义化对称别名）。"""
        async with contextlib.aclosing(cast(Any, self.subscribe(run_id, after_seq=after_seq))) as stream:
            async for frame in stream:
                yield frame

    async def subscribe_sse(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        heartbeat_interval_seconds: float | None = None,
    ) -> AsyncIterator[str]:
        """订阅标准 SSE 文本帧并在空闲超时期间周期性输出 `: ping` 心跳保活注释。"""
        hb = self._heartbeat_interval if heartbeat_interval_seconds is None else heartbeat_interval_seconds
        async for chunk in frames_to_sse_with_heartbeat(
            self.subscribe(run_id, after_seq=after_seq),
            heartbeat_interval_seconds=hb,
        ):
            yield chunk

    async def cancel_run(self, run_id: str, *, user_id: str | int | None = None) -> bool:
        if run_id in self._fallback_run_ids:
            return await self._fallback.cancel_run(run_id, user_id=user_id)
        client = await self._resolve_client()
        if client is None:
            return await self._fallback.cancel_run(run_id, user_id=user_id)

        meta = await self.get_meta(run_id)
        if meta is None:
            return False
        if user_id is not None and str(meta.user_id) != str(user_id):
            raise RunAccessError()
        if meta.status != "running":
            return False

        stream_ttl = self._resolve_stream_ttl()
        await client.set(self._k_cancel(run_id), "1", ex=stream_ttl)
        self._set_cancel_cache(run_id, time.monotonic(), True)
        self._wake_subscribers(run_id)

        # 协作式取消：先置标志并给予短宽限期优雅收尾，超时未退出再强杀协程
        local_state = self._local_runs.get(run_id)
        local_task = self._local_tasks.get(run_id)
        if local_task and not local_task.done():
            if self._cancel_grace_seconds > 0 and (local_state is None or local_state.started):
                _, pending = await asyncio.wait({local_task}, timeout=self._cancel_grace_seconds)
                if pending and not local_task.done():
                    local_task.cancel()
            else:
                local_task.cancel()
            await asyncio.gather(local_task, return_exceptions=True)

        if local_state is not None and not local_state.started:
            if local_state.terminal_handled or local_state.meta.status != "running":
                return False
            local_state.terminal_handled = True
            # 协程在进入 _drive_redis_run try 块前即被取消，补发终态帧并释放锁
            await self._release_active_lock(meta.conversation_uid, run_id, client=client)
            seq = meta.last_seq + 1
            with contextlib.suppress(Exception):
                seq = await self._publish_terminal_with_retry(
                    run_id,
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
            local_state.meta.last_seq = seq
            local_state.meta.status = "cancelled"
            local_state.meta.updated_at = _utc_now()
            await self._save_meta(local_state.meta, client=client)
            self._local_tasks.pop(run_id, None)
            self._local_runs.pop(run_id, None)
            self._conv_by_run.pop(run_id, None)
            self._cancel_cache.pop(run_id, None)
            self._wake_subscribers(run_id)
        return True

    async def is_cancelled(self, run_id: str) -> bool:
        if run_id in self._fallback_run_ids:
            return await self._fallback.is_cancelled(run_id)
        client = await self._resolve_client()
        if client is None:
            return await self._fallback.is_cancelled(run_id)
        now = time.monotonic()
        cached = self._cancel_cache.get(run_id)
        if cached is not None:
            self._cancel_cache.move_to_end(run_id)
            cached_at, cached_val = cached
            if cached_val or (self._cancel_check_interval > 0 and (now - cached_at) < self._cancel_check_interval):
                return cached_val
        val = await client.get(self._k_cancel(run_id))
        is_c = val is not None
        self._set_cancel_cache(run_id, now, is_c)
        return is_c

    async def get_meta(self, run_id: str) -> RunMeta | None:
        if run_id in self._fallback_run_ids:
            return await self._fallback.get_meta(run_id)
        client = await self._resolve_client()
        if client is None:
            return await self._fallback.get_meta(run_id)

        raw = await client.hgetall(self._k_meta(run_id))
        if not raw:
            return None
        decoded: dict[str, str] = {
            (k.decode("utf-8") if isinstance(k, bytes) else str(k)): (
                v.decode("utf-8") if isinstance(v, bytes) else str(v)
            )
            for k, v in raw.items()
        }
        if "user_id" not in decoded or "status" not in decoded:
            return None
        now = _utc_now()
        raw_created = decoded.get("created_at")
        raw_updated = decoded.get("updated_at")
        try:
            created_dt = datetime.fromisoformat(raw_created) if raw_created else now
        except ValueError:
            created_dt = now
        try:
            updated_dt = datetime.fromisoformat(raw_updated) if raw_updated else now
        except ValueError:
            updated_dt = now

        parsed_metadata: dict[str, Any] = {}
        raw_meta_json = decoded.get("metadata")
        if raw_meta_json:
            try:
                loaded_meta = json.loads(raw_meta_json)
                if isinstance(loaded_meta, dict):
                    parsed_metadata = loaded_meta
            except (ValueError, TypeError):
                parsed_metadata = {}

        raw_status = decoded.get("status", "running")
        status_val: RunStatus = (
            raw_status  # type: ignore[assignment]
            if raw_status in {"running", "completed", "failed", "cancelled", "interrupted"}
            else "running"
        )
        return RunMeta(
            run_id=decoded.get("run_id") or run_id,
            conversation_uid=decoded.get("conversation_uid", ""),
            user_id=decoded.get("user_id", ""),
            status=status_val,
            last_seq=int(decoded.get("last_seq") or 0),
            error_message=decoded.get("error_message") or None,
            metadata=parsed_metadata,
            created_at=created_dt,
            updated_at=updated_dt,
        )

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        client = await self._resolve_client()
        if client is None:
            return await self._fallback.get_active_run_id(conversation_uid)
        val = await client.get(self._k_active(conversation_uid))
        if val is not None:
            return val.decode("utf-8") if isinstance(val, bytes) else str(val)
        if self._fallback_run_ids:
            return await self._fallback.get_active_run_id(conversation_uid)
        return None

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        await self._fallback.shutdown(grace_seconds=grace_seconds)
        self._fallback_run_ids.clear()
        client = await self._resolve_client()
        if client is None:
            return

        self._shutting_down = True
        try:
            snapshot = list(self._local_runs.items())
            tasks = [t for t in self._local_tasks.values() if not t.done()]
            if tasks:
                _, pending = await asyncio.wait(tasks, timeout=max(0.1, grace_seconds))
                for t in pending:
                    t.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)

            for rid, lst in snapshot:
                if not lst.started and lst.meta.status == "running" and not lst.terminal_handled:
                    lst.terminal_handled = True
                    await self._release_active_lock(lst.meta.conversation_uid, rid, client=client)
                    seq = lst.meta.last_seq + 1
                    with contextlib.suppress(Exception):
                        seq = await self._publish_terminal_with_retry(
                            rid,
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
                    lst.meta.last_seq = seq
                    lst.meta.status = "interrupted"
                    lst.meta.error_message = "服务停机导致运行中断"
                    lst.meta.updated_at = _utc_now()
                    await self._save_meta(lst.meta, client=client)
                    self._local_tasks.pop(rid, None)
                    self._local_runs.pop(rid, None)
                    self._conv_by_run.pop(rid, None)
                    self._cancel_cache.pop(rid, None)
                    self._wake_subscribers(rid)
        finally:
            self._shutting_down = False


class RedisDispatchPayloadStore:
    """分布式 Redis 异步任务敏感载荷暂存器（SET EX + GETDEL/Lua 原子消费，无客户端时自动退回内存存储）。"""

    def __init__(
        self,
        *,
        redis_client: Any = None,
        key_prefix: str = "agent:dispatch_payload:",
        default_ttl_seconds: int = 300,
    ) -> None:
        self._client = redis_client
        self._prefix = key_prefix
        self._default_ttl_seconds = max(1, int(default_ttl_seconds))
        self._fallback = InMemoryDispatchPayloadStore(default_ttl_seconds=self._default_ttl_seconds)

    def _key(self, task_uid: str) -> str:
        return f"{self._prefix}{task_uid}"

    async def stash(
        self,
        task_uid: str,
        payload: dict[str, Any],
        *,
        ttl_seconds: int | None = None,
    ) -> None:
        if not task_uid:
            return
        if self._client is None:
            await self._fallback.stash(task_uid, payload, ttl_seconds=ttl_seconds)
            return
        ttl = max(1, int(ttl_seconds if ttl_seconds is not None else self._default_ttl_seconds))
        encoded = json.dumps(dict(payload), ensure_ascii=False, default=str)
        await self._client.set(self._key(task_uid), encoded, ex=ttl)

    async def pop(self, task_uid: str) -> dict[str, Any] | None:
        if not task_uid:
            return None
        if self._client is None:
            return await self._fallback.pop(task_uid)
        key = self._key(task_uid)
        eval_fn = getattr(self._client, "eval", None)
        getdel_fn = getattr(self._client, "getdel", None)
        if callable(getdel_fn):
            try:
                raw = await getdel_fn(key)
            except Exception as exc:
                # 兼容 Redis < 6.2 服务端不支持 GETDEL 命令自动降级为原子 Lua
                if callable(eval_fn) and "GETDEL" in str(exc).upper():
                    raw = await eval_fn(_LUA_GETDEL, 1, key)
                else:
                    raise
        elif callable(eval_fn):
            raw = await eval_fn(_LUA_GETDEL, 1, key)
        else:
            raw = None
        if raw is None:
            return None
        text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
        try:
            loaded = json.loads(text)
        except (ValueError, TypeError):
            return None
        return dict(loaded) if isinstance(loaded, dict) else None
