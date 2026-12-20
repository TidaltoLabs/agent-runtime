"""基于 Redis Streams + Pub/Sub + EVALSHA 的跨 Worker SSE 断点续流经纪人。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
import weakref
from collections import OrderedDict
from collections.abc import AsyncIterator
from typing import Any, cast

from tidaltolabs.agent_protocol import SseEventFrame

from tidaltolabs.agent_runtime.broker._redis_driver import (
    LocalRedisRunState,
    abort_unstarted_run,
    acquire_run_slot,
    drive_redis_run,
    publish_frame_locked,
    shutdown_redis_runs,
    start_fallback_run,
)
from tidaltolabs.agent_runtime.broker._redis_helpers import (
    build_new_run_meta,
    build_redis_url_client,
    finalize_redis_run,
    lru_put,
    publish_terminal_frame_with_retry,
    release_active_run_lock,
    resolve_broker_client,
    resolve_broker_sub_client,
    resolve_redis_key,
    wait_or_cancel_task,
)
from tidaltolabs.agent_runtime.broker.memory import InMemoryRunBroker
from tidaltolabs.agent_runtime.broker.redis_codec import (
    decode_meta_hash,
    encode_meta_mapping,
    stream_redis_events,
)
from tidaltolabs.agent_runtime.broker.redis_config import (
    RedisBrokerConfig,
    RedisBrokerConnection,
)
from tidaltolabs.agent_runtime.broker.redis_lua import (
    RedisPublishClient,
    RedisXReadClient,
    WeakClientCache,
    close_redis_resource,
    decode_redis_text,
    maybe_await,
)
from tidaltolabs.agent_runtime.broker.types import (
    RunMeta,
    RunnerFactory,
    RunStatus,
    frames_to_sse_with_heartbeat,
)
from tidaltolabs.agent_runtime.errors import (
    RunAccessError,
    RunBusyError,
    RunConflictError,
    RunNotFoundError,
)

logger = logging.getLogger(__name__)

_LocalRedisRunState = LocalRedisRunState


class RedisStreamBroker:
    """基于 Redis Streams 的跨 Worker SSE 断点续流经纪人。

    特性：默认 Fail-Closed（`auto_fallback=False` 防多 Pod 脑裂；仅单机开发可显式开启）、
    运行期懒解析、EVALSHA/NOSCRIPT 缓存、Pub/Sub 跨 Worker 取消、
    `xread` 指数退避、MAXLEN 裁剪缺口检测、分段 `xrange` 回放、LRU 会话缓存及 `shutdown` 内部连接回收。
    """

    def __init__(
        self,
        connection: RedisBrokerConnection | None = None,
        *,
        config: RedisBrokerConfig | None = None,
    ) -> None:
        conn = connection or RedisBrokerConnection()
        cfg = config or RedisBrokerConfig()
        if (
            isinstance(cfg.xrange_batch_size, bool)
            or not isinstance(cfg.xrange_batch_size, int)
            or cfg.xrange_batch_size < 1
        ):
            raise ValueError(f"xrange_batch_size 必须为 >= 1 的整数: {cfg.xrange_batch_size!r}")
        self._static_client = conn.redis_client
        self._static_sub_client = conn.sub_redis_client
        self._redis_provider = conn.redis_provider
        self._sub_redis_provider = conn.sub_redis_provider
        self._url_client: Any = None
        self._redis_url = conn.redis_url
        self._prefix = cfg.key_prefix
        self._stream_ttl = max(1, int(cfg.stream_ttl_seconds))
        self._active_ttl = max(1, int(cfg.active_lock_ttl_seconds))
        self._ttl_provider = cfg.ttl_provider
        self._active_ttl_provider = cfg.active_ttl_provider
        self._poll_interval = float(cfg.poll_interval_seconds)
        self._xread_block_ms = max(50, int(cfg.xread_block_ms))
        self._heartbeat_interval = float(cfg.heartbeat_interval_seconds)
        self._auto_fallback = cfg.auto_fallback
        self._stream_maxlen = max(100, int(cfg.stream_maxlen))
        self._cancel_check_interval = max(0.0, float(cfg.cancel_check_interval_seconds))
        self._cancel_grace_seconds = max(0.0, float(cfg.cancel_grace_seconds))
        self._xrange_batch_size = cfg.xrange_batch_size
        self._use_hash_tag = bool(cfg.use_hash_tag)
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
                self._url_client = build_redis_url_client(self._redis_url)
            except Exception:
                if self._redis_provider is None:
                    if not self._auto_fallback:
                        raise
                    self._static_fallback = self._last_fallback_state = True
        if self._static_client is None and self._redis_provider is None and self._redis_url is None:
            if not self._auto_fallback:
                raise ValueError("未提供 redis_client、redis_provider 或 redis_url，且默认禁用了 auto_fallback。")
            self._static_fallback = self._last_fallback_state = True

    @classmethod
    def from_url(
        cls,
        redis_url: str,
        *,
        config: RedisBrokerConfig | None = None,
    ) -> RedisStreamBroker:
        """通过 Redis 连接 URL 创建经纪人实例。"""
        return cls(RedisBrokerConnection(redis_url=redis_url), config=config)

    @classmethod
    def from_client(
        cls,
        redis_client: Any,
        *,
        sub_redis_client: Any = None,
        config: RedisBrokerConfig | None = None,
    ) -> RedisStreamBroker:
        """通过已有 Redis 客户端实例创建经纪人实例。"""
        return cls(
            RedisBrokerConnection(redis_client=redis_client, sub_redis_client=sub_redis_client),
            config=config,
        )

    def _resolve_stream_ttl(self) -> int:
        return max(1, int(self._ttl_provider())) if self._ttl_provider is not None else self._stream_ttl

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
        return await resolve_broker_sub_client(
            main_client, static_sub_client=self._static_sub_client, sub_redis_provider=self._sub_redis_provider
        )

    async def _release_active_lock(self, conversation_uid: str, run_id: str, *, client: Any = None) -> None:
        if not conversation_uid:
            return
        target = client if client is not None else await self._resolve_client()
        await release_active_run_lock(target, self._key("active", conversation_uid), run_id)

    async def _publish_terminal_with_retry(self, run_id: str, frame: SseEventFrame, *, client: Any = None) -> int:
        return await publish_terminal_frame_with_retry(
            lambda: self._publish_with_client(run_id, frame, client=client)
        )

    @property
    def is_using_fallback(self) -> bool:
        """当前或最近一次操作是否处于内存降级模式。"""
        return self._static_fallback or self._last_fallback_state

    def _key(self, kind: str, ident: str) -> str:
        return resolve_redis_key(self._prefix, kind, ident, use_hash_tag=self._use_hash_tag)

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

    def _get_publish_lock(self, run_id: str) -> asyncio.Lock:
        lock = self._publish_locks.get(run_id)
        if lock is None:
            lock = asyncio.Lock()
            self._publish_locks[run_id] = lock
        return lock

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
            return await start_fallback_run(
                self._fallback, self._fallback_run_ids,
                conversation_uid=conversation_uid, user_id=user_id,
                runner_factory=runner_factory, run_id=run_id, metadata=metadata,
            )

        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        meta = build_new_run_meta(
            run_id=rid, conversation_uid=conversation_uid, user_id=user_id, metadata=metadata
        )
        initial_mapping = encode_meta_mapping(meta, include_last_seq=True)
        try:
            meta_claimed = await acquire_run_slot(
                client,
                rid,
                conversation_uid,
                explicit_run_id=run_id is not None,
                meta_key=self._key("meta", rid),
                active_key=self._key("active", conversation_uid),
                active_ttl=self._resolve_active_ttl(),
                initial_meta_mapping=initial_mapping,
                stream_ttl=self._resolve_stream_ttl(),
            )
        except (RunConflictError, RunBusyError):
            raise
        except Exception:
            if not self._auto_fallback:
                raise
            self._last_fallback_state = True
            return await start_fallback_run(
                self._fallback, self._fallback_run_ids,
                conversation_uid=conversation_uid, user_id=user_id,
                runner_factory=runner_factory, run_id=rid, metadata=metadata,
            )

        if not meta_claimed:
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
        await drive_redis_run(
            meta,
            runner_factory,
            local_state=local_state,
            client=client,
            resolve_client=self._resolve_client,
            resolve_sub_client=self._resolve_sub_client,
            key_fn=self._key,
            grace_seconds=self._cancel_grace_seconds,
            set_cancel_cache=self._set_cancel_cache,
            wake_subscribers=self._wake_subscribers,
            set_conv_cache=self._set_conv_cache,
            save_meta=self._save_meta,
            resolve_active_ttl=self._resolve_active_ttl,
            is_cancelled=self.is_cancelled,
            publish_frame=self._publish_with_client,
            finalize_run=self._finalize_redis_run,
            is_shutting_down=lambda: self._shutting_down,
            cleanup_local_run=self._cleanup_local_run,
            release_active_lock=self._release_active_lock,
        )

    async def _publish_with_client(self, run_id: str, frame: SseEventFrame, *, client: Any = None) -> int:
        if run_id in self._fallback_run_ids:
            return await self._fallback.publish(run_id, frame)
        target = client if client is not None else await self._resolve_client()
        if target is None:
            return await self._fallback.publish(run_id, frame)
        return await publish_frame_locked(
            run_id,
            frame,
            target=target,
            publish_lock=self._get_publish_lock(run_id),
            key_fn=self._key,
            conv_by_run=self._conv_by_run,
            local_runs=self._local_runs,
            set_conv_cache=self._set_conv_cache,
            stream_ttl=self._resolve_stream_ttl(),
            active_ttl=self._resolve_active_ttl(),
            stream_maxlen=self._stream_maxlen,
            xadd_kwargs_cache=self._xadd_kwargs_cache,
            wake_subscribers=self._wake_subscribers,
        )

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
            event_stream = stream_redis_events(
                run_id=run_id, sub_client=sub_client, stream_key=self._key("events", run_id),
                after_seq=after_seq, batch_size=self._xrange_batch_size,
                xread_block_ms=self._xread_block_ms, poll_interval=self._poll_interval,
                has_xread=isinstance(sub_client, RedisXReadClient), wake=wake,
                count_cache=self._xrange_count_cache, get_meta=self.get_meta,
            )
            async with contextlib.aclosing(cast(Any, event_stream)) as stream:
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
            return await abort_unstarted_run(
                local_state, status="cancelled", error_code="RUN_CANCELLED",
                message="运行已取消", retryable=False, client=client,
                finalize_run=self._finalize_redis_run,
                cleanup_local_run=self._cleanup_local_run,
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
                await shutdown_redis_runs(
                    local_runs=self._local_runs,
                    local_tasks=self._local_tasks,
                    grace_seconds=grace_seconds,
                    client=client,
                    finalize_run=self._finalize_redis_run,
                    cleanup_local_run=self._cleanup_local_run,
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
