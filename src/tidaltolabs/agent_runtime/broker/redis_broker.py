"""基于 Redis Streams + Pub/Sub + EVALSHA 的跨 Worker SSE 断点续流经纪人。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
import weakref
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any, cast

from tidaltolabs.agent_protocol import (
    DonePayload,
    RunStartedPayload,
    SseEventFrame,
)

from tidaltolabs.agent_runtime.broker.memory import InMemoryRunBroker
from tidaltolabs.agent_runtime.broker.redis_codec import (
    build_new_run_meta,
    cancel_and_await_task,
    decode_meta_hash,
    encode_meta_mapping,
    finalize_redis_run,
    lru_put,
    make_terminal_done_frame,
    make_terminal_error_frame,
    publish_frame_to_redis,
    resolve_broker_client,
    resolve_broker_sub_client,
    resolve_conv_from_redis,
    resolve_redis_key,
    stream_redis_events,
    wait_or_cancel_task,
    watch_remote_cancel,
)
from tidaltolabs.agent_runtime.broker.redis_lua import (
    LUA_CLEAR_ACTIVE_RUN,
    RedisHGetAllClient,
    RedisPublishClient,
    RedisPubSubClient,
    RedisXReadClient,
    WeakClientCache,
    close_redis_resource,
    decode_redis_text,
    eval_lua_cached,
    maybe_await,
)
from tidaltolabs.agent_runtime.broker.types import (
    TERMINAL_EVENTS,
    RunMeta,
    RunnerFactory,
    RunStatus,
    closing_async_iter,
    frames_to_sse_with_heartbeat,
    utc_now,
)
from tidaltolabs.agent_runtime.errors import (
    RunAccessError,
    RunBusyError,
    RunConflictError,
    RunNotFoundError,
)

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class _LocalRedisRunState:
    """本机托管的 Redis 运行任务元状态（防止未启动即取消/停机漏写终态或双写重复终态）。"""

    meta: RunMeta
    task: asyncio.Task[None] | None = None
    started: bool = False
    terminal_handled: bool = False


class RedisStreamBroker:
    """基于 Redis Streams 的跨 Worker SSE 断点续流经纪人。

    特性：运行期懒解析与自动降级回切、EVALSHA/NOSCRIPT 缓存、Pub/Sub 跨 Worker 取消、
    `xread` 指数退避、分段 `xrange` 回放、LRU 会话缓存及 `shutdown` 内部连接回收。
    """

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
        xrange_batch_size: int = 200,
    ) -> None:
        if isinstance(xrange_batch_size, bool) or not isinstance(xrange_batch_size, int) or xrange_batch_size < 1:
            raise ValueError(f"xrange_batch_size 必须为 >= 1 的整数: {xrange_batch_size!r}")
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
        self._poll_interval = float(poll_interval_seconds)
        self._xread_block_ms = max(50, int(xread_block_ms))
        self._heartbeat_interval = float(heartbeat_interval_seconds)
        self._auto_fallback = auto_fallback
        self._stream_maxlen = max(100, int(stream_maxlen))
        self._cancel_check_interval = max(0.0, float(cancel_check_interval_seconds))
        self._cancel_grace_seconds = max(0.0, float(cancel_grace_seconds))
        self._xrange_batch_size = xrange_batch_size
        self._fallback = InMemoryRunBroker(
            retention_seconds=self._stream_ttl,
            cancel_grace_seconds=self._cancel_grace_seconds,
        )
        self._fallback_run_ids: set[str] = set()
        self._static_fallback = False
        self._last_fallback_state = False
        self._shutting_down = False
        self._local_tasks: dict[str, asyncio.Task[None]] = {}
        self._local_runs: dict[str, _LocalRedisRunState] = {}
        self._conv_by_run: OrderedDict[str, str] = OrderedDict()
        self._conv_by_run_maxlen = 4096
        self._local_wake: dict[str, set[asyncio.Event]] = {}
        self._publish_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()
        self._cancel_cache: OrderedDict[str, tuple[float, bool]] = OrderedDict()
        self._cancel_cache_maxlen = 2048
        self._xadd_kwargs_cache = WeakClientCache(maxlen=32)
        self._xrange_count_cache = WeakClientCache(maxlen=32)

        if self._static_client is None and self._redis_url:
            try:
                import redis.asyncio as aioredis

                self._url_client = aioredis.from_url(self._redis_url, decode_responses=True)
            except Exception:
                if self._redis_provider is None:
                    if not self._auto_fallback:
                        raise
                    self._static_fallback = self._last_fallback_state = True
        elif self._static_client is None and self._redis_provider is None:
            if not self._auto_fallback:
                raise ValueError("未提供 redis_client、redis_provider 或 redis_url，且禁用了 auto_fallback。")
            self._static_fallback = self._last_fallback_state = True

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

    async def _resolve_client(self) -> Any:
        """运行期按需解析主 Redis 客户端（支持延迟初始化、同步/异步 provider 与恢复自动切回）。"""
        client, using_fb = await resolve_broker_client(
            static_fallback=self._static_fallback,
            static_client=self._static_client,
            url_client=self._url_client,
            redis_provider=self._redis_provider,
            auto_fallback=self._auto_fallback,
        )
        self._last_fallback_state = using_fb
        return client

    async def _resolve_sub_client(self, main_client: Any) -> Any:
        """按需解析订阅专用 Redis 客户端，未配置或不可用时回退主客户端。"""
        return await resolve_broker_sub_client(
            main_client,
            static_sub_client=self._static_sub_client,
            sub_redis_provider=self._sub_redis_provider,
        )

    async def _release_active_lock(self, conversation_uid: str, run_id: str, *, client: Any = None) -> None:
        if not conversation_uid:
            return
        target = client if client is not None else await self._resolve_client()
        if target is None:
            return
        with contextlib.suppress(Exception):
            await eval_lua_cached(target, LUA_CLEAR_ACTIVE_RUN, 1, self._key("active", conversation_uid), run_id)

    async def _publish_terminal_with_retry(self, run_id: str, frame: SseEventFrame, *, client: Any = None) -> int:
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                return await self._publish_with_client(run_id, frame, client=client)
            except Exception as exc:
                last_exc = exc
                await asyncio.sleep(0.02 * (attempt + 1))
        assert last_exc is not None
        raise last_exc

    @property
    def is_using_fallback(self) -> bool:
        """当前或最近一次操作是否处于内存降级模式。"""
        return self._static_fallback or self._last_fallback_state

    def _key(self, kind: str, ident: str) -> str:
        return resolve_redis_key(self._prefix, kind, ident)

    def _wake_subscribers(self, run_id: str) -> None:
        for ev in list(self._local_wake.get(run_id, ())):
            ev.set()

    def _set_conv_cache(self, run_id: str, conversation_uid: str) -> None:
        lru_put(self._conv_by_run, run_id, conversation_uid, self._conv_by_run_maxlen)

    def _set_cancel_cache(self, run_id: str, ts: float, cancelled: bool) -> None:
        lru_put(self._cancel_cache, run_id, (ts, cancelled), self._cancel_cache_maxlen)

    def _cleanup_local_run(self, run_id: str) -> None:
        self._local_tasks.pop(run_id, None)
        self._local_runs.pop(run_id, None)
        self._conv_by_run.pop(run_id, None)
        self._cancel_cache.pop(run_id, None)
        self._wake_subscribers(run_id)

    async def _abort_unstarted_run(
        self,
        local_state: _LocalRedisRunState,
        *,
        status: RunStatus,
        error_code: str,
        message: str,
        retryable: bool,
        client: Any,
    ) -> bool:
        """原子收口尚未进入驱动协程即被取消或停机中断的运行记录。"""
        if local_state.terminal_handled or local_state.meta.status != "running":
            return False
        local_state.terminal_handled = True
        await self._finalize_redis_run(
            local_state.meta,
            status=status,
            terminal_frame=make_terminal_error_frame(
                local_state.meta.last_seq + 1, error_code=error_code, message=message, retryable=retryable
            ),
            error_message=message if status == "interrupted" else None,
            client=client,
        )
        self._cleanup_local_run(local_state.meta.run_id)
        return True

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
        # 通过公开方法剔除已被 InMemoryRunBroker TTL 淘汰的历史记录，避免集合无界增长
        if self._fallback_run_ids:
            self._fallback_run_ids.intersection_update(self._fallback.active_run_ids())
        self._fallback_run_ids.add(rid)
        return rid

    async def _acquire_run_slot(self, client: Any, rid: str, conversation_uid: str, *, explicit_run_id: bool) -> None:
        if explicit_run_id and isinstance(client, RedisHGetAllClient):
            if await maybe_await(client.hgetall(self._key("meta", rid))):
                raise RunConflictError(rid)
        if conversation_uid:
            active_key = self._key("active", conversation_uid)
            acquired = await client.set(active_key, rid, nx=True, ex=self._resolve_active_ttl())
            if not acquired:
                current = await client.get(active_key)
                raise RunBusyError(conversation_uid, decode_redis_text(current) if current is not None else "unknown")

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
                conversation_uid=conversation_uid, user_id=user_id,
                runner_factory=runner_factory, run_id=run_id, metadata=metadata,
            )

        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        try:
            await self._acquire_run_slot(client, rid, conversation_uid, explicit_run_id=run_id is not None)
        except (RunConflictError, RunBusyError):
            raise
        except Exception:
            if not self._auto_fallback:
                raise
            self._last_fallback_state = True
            return await self._start_fallback_run(
                conversation_uid=conversation_uid, user_id=user_id,
                runner_factory=runner_factory, run_id=rid, metadata=metadata,
            )

        meta = build_new_run_meta(
            run_id=rid, conversation_uid=conversation_uid, user_id=user_id, metadata=metadata
        )
        try:
            await self._save_meta(meta, include_last_seq=True, client=client)
        except BaseException:
            with contextlib.suppress(Exception):
                await asyncio.shield(self._release_active_lock(conversation_uid, rid, client=client))
            raise
        if conversation_uid:
            self._set_conv_cache(rid, conversation_uid)
        local_state = _LocalRedisRunState(meta=meta)
        self._local_runs[rid] = local_state
        task = asyncio.create_task(
            self._drive_redis_run(meta, runner_factory, local_state=local_state, client=client),
            name=f"redis-run-{rid}",
        )
        local_state.task = task
        self._local_tasks[rid] = task
        return rid

    async def _save_meta(self, meta: RunMeta, *, include_last_seq: bool = False, client: Any = None) -> None:
        target = client if client is not None else await self._resolve_client()
        if target is None:
            return
        meta_key = self._key("meta", meta.run_id)
        await target.hset(meta_key, mapping=encode_meta_mapping(meta, include_last_seq=include_last_seq))
        await target.expire(meta_key, self._resolve_stream_ttl())

    async def _finalize_redis_run(
        self,
        meta: RunMeta,
        *,
        status: RunStatus,
        terminal_frame: SseEventFrame | None = None,
        error_message: str | None = None,
        client: Any = None,
        shield: bool = False,
    ) -> None:
        await finalize_redis_run(
            meta,
            status=status,
            terminal_frame=terminal_frame,
            error_message=error_message,
            release_lock=lambda: self._release_active_lock(meta.conversation_uid, meta.run_id, client=client),
            publish_with_retry=lambda rid, frm: self._publish_terminal_with_retry(rid, frm, client=client),
            save_meta=lambda m: self._save_meta(m, client=client),
            shield=shield,
        )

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
        watch_stop = asyncio.Event()
        watch_task: asyncio.Task[None] | None = None
        try:
            watch_task = await self._start_cancel_watcher(rid, client, watch_stop)
            async with closing_async_iter(runner_factory(rid)) as run_stream:
                async for raw_frame in run_stream:
                    if await self.is_cancelled(rid):
                        break
                    if not meta.conversation_uid and isinstance(raw_frame.payload, RunStartedPayload):
                        await self._bind_late_conv(meta, raw_frame.payload.conversation_uid, client=client)
                    if raw_frame.event in TERMINAL_EVENTS:
                        saw_terminal = True
                        finish = raw_frame.payload.finish_reason if isinstance(raw_frame.payload, DonePayload) else ""
                        status: RunStatus = (
                            "failed"
                            if raw_frame.event == "error"
                            else ("cancelled" if finish == "cancelled" else "completed")
                        )
                        await self._finalize_redis_run(
                            meta, status=status, terminal_frame=raw_frame, client=client, shield=True
                        )
                        break
                    meta.last_seq = await self._publish_with_client(rid, raw_frame, client=client)
            if not saw_terminal:
                cancelled = await self.is_cancelled(rid)
                saw_terminal = True
                finish = "cancelled" if cancelled else "stop"
                await self._finalize_redis_run(
                    meta,
                    status="cancelled" if cancelled else "completed",
                    terminal_frame=make_terminal_done_frame(meta.last_seq + 1, finish_reason=finish),
                    client=client,
                    shield=True,
                )
        except asyncio.CancelledError:
            # 仅在未写入终态前补写取消/中断，严禁覆写已落盘的 completed/failed 终态
            if not saw_terminal and meta.status == "running":
                is_down = self._shutting_down
                await self._finalize_redis_run(
                    meta,
                    status="interrupted" if is_down else "cancelled",
                    terminal_frame=make_terminal_error_frame(
                        meta.last_seq + 1,
                        error_code="RUN_INTERRUPTED" if is_down else "RUN_CANCELLED",
                        message="服务停机导致运行中断" if is_down else "运行已取消",
                        retryable=is_down,
                    ),
                    error_message="服务停机导致运行中断" if is_down else None,
                    client=client,
                    shield=True,
                )
        except Exception as exc:
            if not saw_terminal and meta.status == "running":
                await self._finalize_redis_run(
                    meta,
                    status="failed",
                    terminal_frame=make_terminal_error_frame(
                        meta.last_seq + 1, error_code="RUN_INTERNAL_ERROR", message=str(exc), retryable=False
                    ),
                    error_message=str(exc),
                    client=client,
                )
        finally:
            watch_stop.set()
            await cancel_and_await_task(watch_task)
            self._cleanup_local_run(rid)
            await asyncio.shield(self._release_active_lock(meta.conversation_uid, rid, client=client))

    async def _start_cancel_watcher(
        self, rid: str, client: Any, stop_event: asyncio.Event
    ) -> asyncio.Task[None] | None:
        cur_task = asyncio.current_task()
        main_client = client if client is not None else await self._resolve_client()
        if main_client is None or cur_task is None:
            return None
        sub_client = await self._resolve_sub_client(main_client)
        if not isinstance(sub_client, RedisPubSubClient):
            return None

        def _mark() -> None:
            self._set_cancel_cache(rid, time.monotonic(), True)
            self._wake_subscribers(rid)

        return asyncio.create_task(
            watch_remote_cancel(
                run_id=rid,
                channel=self._key("cancel_ch", rid),
                cancel_key=self._key("cancel", rid),
                main_client=main_client,
                sub_client=sub_client,
                driver_task=cur_task,
                stop_event=stop_event,
                grace_seconds=self._cancel_grace_seconds,
                on_cancelled=_mark,
            ),
            name=f"redis-cancel-watch-{rid}",
        )

    async def _bind_late_conv(self, meta: RunMeta, cid: str, *, client: Any) -> None:
        cur_client = client if client is not None else await self._resolve_client()
        if cid and cur_client is not None:
            meta.conversation_uid = cid
            self._set_conv_cache(meta.run_id, cid)
            await self._save_meta(meta, client=cur_client)
            with contextlib.suppress(Exception):
                await cur_client.set(self._key("active", cid), meta.run_id, nx=True, ex=self._resolve_active_ttl())

    async def _resolve_conv_for_publish(self, run_id: str, meta_key: str, *, client: Any) -> str:
        cached = self._conv_by_run.get(run_id)
        if cached:
            self._conv_by_run.move_to_end(run_id)
            return cached
        local = self._local_runs.get(run_id)
        if local is not None and local.meta.conversation_uid:
            self._set_conv_cache(run_id, local.meta.conversation_uid)
            return local.meta.conversation_uid
        conv_uid = await resolve_conv_from_redis(client, meta_key)
        if conv_uid:
            self._set_conv_cache(run_id, conv_uid)
        return conv_uid

    def _get_publish_lock(self, run_id: str) -> asyncio.Lock:
        lock = self._publish_locks.get(run_id)
        if lock is None:
            lock = asyncio.Lock()
            self._publish_locks[run_id] = lock
        return lock

    async def _publish_with_client(self, run_id: str, frame: SseEventFrame, *, client: Any = None) -> int:
        if run_id in self._fallback_run_ids:
            return await self._fallback.publish(run_id, frame)
        target = client if client is not None else await self._resolve_client()
        if target is None:
            return await self._fallback.publish(run_id, frame)

        async with self._get_publish_lock(run_id):
            meta_key = self._key("meta", run_id)
            conv_uid = (
                await self._resolve_conv_for_publish(run_id, meta_key, client=target)
                if frame.event not in TERMINAL_EVENTS
                else ""
            )
            seq = await publish_frame_to_redis(
                target,
                run_id=run_id,
                frame=frame,
                meta_key=meta_key,
                stream_key=self._key("events", run_id),
                active_key=self._key("active", conv_uid) if conv_uid else "",
                now_iso=utc_now().isoformat(),
                stream_ttl=self._resolve_stream_ttl(),
                active_ttl=self._resolve_active_ttl(),
                stream_maxlen=self._stream_maxlen,
                xadd_kwargs_cache=self._xadd_kwargs_cache,
            )

        self._wake_subscribers(run_id)
        return seq

    async def publish(self, run_id: str, frame: SseEventFrame) -> int:
        return await self._publish_with_client(run_id, frame)

    async def subscribe(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        if run_id in self._fallback_run_ids:
            async with contextlib.aclosing(cast(Any, self._fallback.subscribe(run_id, after_seq=after_seq))) as fb:
                async for frame in fb:
                    yield frame
            return
        client = await self._resolve_client()
        if client is None:
            async with contextlib.aclosing(cast(Any, self._fallback.subscribe(run_id, after_seq=after_seq))) as fb:
                async for frame in fb:
                    yield frame
            return

        if await self.get_meta(run_id) is None:
            raise RunNotFoundError(run_id)

        wake = asyncio.Event()
        self._local_wake.setdefault(run_id, set()).add(wake)
        sub_client = await self._resolve_sub_client(client)
        try:
            async with contextlib.aclosing(
                cast(
                    Any,
                    stream_redis_events(
                        run_id=run_id,
                        sub_client=sub_client,
                        stream_key=self._key("events", run_id),
                        after_seq=after_seq,
                        batch_size=self._xrange_batch_size,
                        xread_block_ms=self._xread_block_ms,
                        poll_interval=self._poll_interval,
                        has_xread=isinstance(sub_client, RedisXReadClient),
                        wake=wake,
                        count_cache=self._xrange_count_cache,
                        get_meta=self.get_meta,
                    ),
                )
            ) as stream:
                async for frame in stream:
                    yield frame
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
        self, run_id: str, *, after_seq: int = 0, heartbeat_interval_seconds: float | None = None
    ) -> AsyncIterator[str]:
        """订阅标准 SSE 文本帧并在空闲超时期间周期性输出 `: ping` 心跳保活注释。"""
        hb = self._heartbeat_interval if heartbeat_interval_seconds is None else heartbeat_interval_seconds
        async with contextlib.aclosing(cast(Any, self.subscribe(run_id, after_seq=after_seq))) as frame_stream:
            sse_iter = frames_to_sse_with_heartbeat(frame_stream, heartbeat_interval_seconds=hb)
            async with contextlib.aclosing(cast(Any, sse_iter)) as sse_stream:
                async for chunk in sse_stream:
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

        await client.set(self._key("cancel", run_id), "1", ex=self._resolve_stream_ttl())
        if isinstance(client, RedisPublishClient):
            with contextlib.suppress(Exception):
                await maybe_await(client.publish(self._key("cancel_ch", run_id), "1"))
        self._set_cancel_cache(run_id, time.monotonic(), True)
        self._wake_subscribers(run_id)

        local_state = self._local_runs.get(run_id)
        local_task = self._local_tasks.get(run_id)
        if local_task and not local_task.done():
            await wait_or_cancel_task(
                local_task,
                grace_seconds=self._cancel_grace_seconds,
                allow_grace=(local_state is None or local_state.started),
            )

        if local_state is not None and not local_state.started:
            return await self._abort_unstarted_run(
                local_state,
                status="cancelled",
                error_code="RUN_CANCELLED",
                message="运行已取消",
                retryable=False,
                client=client,
            )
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
        is_c = (await client.get(self._key("cancel", run_id))) is not None
        self._set_cancel_cache(run_id, now, is_c)
        return is_c

    async def get_meta(self, run_id: str) -> RunMeta | None:
        if run_id in self._fallback_run_ids:
            return await self._fallback.get_meta(run_id)
        client = await self._resolve_client()
        if client is None:
            return await self._fallback.get_meta(run_id)
        return decode_meta_hash(run_id, await client.hgetall(self._key("meta", run_id)))

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        client = await self._resolve_client()
        if client is None:
            return await self._fallback.get_active_run_id(conversation_uid)
        val = await client.get(self._key("active", conversation_uid))
        if val is not None:
            return decode_redis_text(val)
        if self._fallback_run_ids:
            return await self._fallback.get_active_run_id(conversation_uid)
        return None

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        try:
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

                for _rid, lst in snapshot:
                    if not lst.started:
                        await self._abort_unstarted_run(
                            lst,
                            status="interrupted",
                            error_code="RUN_INTERRUPTED",
                            message="服务停机导致运行中断",
                            retryable=True,
                            client=client,
                        )
            finally:
                self._shutting_down = False
        finally:
            # 仅关闭本实例根据 redis_url 内部创建的连接池，绝不关闭外部注入的客户端
            url_client = self._url_client
            if url_client is not None:
                self._url_client = None
                with contextlib.suppress(Exception):
                    await close_redis_resource(url_client)


__all__ = ["RedisStreamBroker"]
