"""Redis Stream 运行驱动、帧发布、取消监听与停机收口辅助模块。"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol

from tidaltolabs.agent_protocol import DonePayload, RunStartedPayload, SseEventFrame

from tidaltolabs.agent_runtime.broker._redis_helpers import (
    cancel_and_await_task,
    claim_explicit_run_meta,
    make_terminal_done_frame,
    make_terminal_error_frame,
    start_remote_cancel_watcher_task,
)
from tidaltolabs.agent_runtime.broker.memory import InMemoryRunBroker
from tidaltolabs.agent_runtime.broker.redis_codec import (
    publish_frame_to_redis,
    resolve_conv_from_redis,
    watch_remote_cancel,
)
from tidaltolabs.agent_runtime.broker.redis_lua import (
    RedisHGetAllClient,
    WeakClientCache,
    decode_redis_text,
    maybe_await,
)
from tidaltolabs.agent_runtime.broker.types import (
    TERMINAL_EVENTS,
    RunMeta,
    RunnerFactory,
    RunStatus,
    closing_async_iter,
    utc_now,
)
from tidaltolabs.agent_runtime.errors import RunBusyError, RunConflictError


@dataclass(slots=True)
class LocalRedisRunState:
    """本机托管的 Redis 运行任务元状态（防止未启动即取消/停机漏写终态或双写重复终态）。"""

    meta: RunMeta
    task: asyncio.Task[None] | None = None
    started: bool = False
    terminal_handled: bool = False


class _FinalizeRunFn(Protocol):
    """终态收口回调函数签名协议。"""

    def __call__(
        self,
        meta: RunMeta,
        *,
        status: RunStatus,
        terminal_frame: SseEventFrame | None = None,
        error_message: str | None = None,
        client: Any = None,
        shield: bool = False,
    ) -> Awaitable[None]: ...


async def abort_unstarted_run(
    local_state: LocalRedisRunState,
    *,
    status: RunStatus,
    error_code: str,
    message: str,
    retryable: bool,
    client: Any,
    finalize_run: _FinalizeRunFn,
    cleanup_local_run: Callable[[str], None],
) -> bool:
    """原子收口尚未进入驱动协程即被取消或停机中断的运行记录。"""
    if local_state.terminal_handled or local_state.meta.status != "running":
        return False
    local_state.terminal_handled = True
    await finalize_run(
        local_state.meta,
        status=status,
        terminal_frame=make_terminal_error_frame(
            local_state.meta.last_seq + 1,
            error_code=error_code,
            message=message,
            retryable=retryable,
        ),
        error_message=message if status == "interrupted" else None,
        client=client,
    )
    cleanup_local_run(local_state.meta.run_id)
    return True


async def start_fallback_run(
    fallback: InMemoryRunBroker,
    fallback_run_ids: set[str],
    *,
    conversation_uid: str,
    user_id: str | int,
    runner_factory: RunnerFactory,
    run_id: str | None,
    metadata: dict[str, Any] | None,
) -> str:
    """在内存降级经纪人上启动运行，并同步淘汰已过期 run_id 避免集合无界增长。"""
    rid = await fallback.start_run(
        conversation_uid=conversation_uid,
        user_id=user_id,
        runner_factory=runner_factory,
        run_id=run_id,
        metadata=metadata,
    )
    if fallback_run_ids:
        fallback_run_ids.intersection_update(fallback.active_run_ids())
    fallback_run_ids.add(rid)
    return rid


async def acquire_run_slot(
    client: Any,
    rid: str,
    conversation_uid: str,
    *,
    explicit_run_id: bool,
    meta_key: str,
    active_key: str,
    active_ttl: int,
    initial_meta_mapping: dict[str, str] | None = None,
    stream_ttl: int = 3600,
) -> bool:
    """校验显式 run_id（Lua 原子 CAS 抢占 meta）并尝试抢占会话级防重入活跃锁。

    返回 `True` 表示已原子写入初始 meta，调用方无需再重复 `save_meta`。
    """
    meta_claimed = False
    if explicit_run_id:
        if initial_meta_mapping is not None:
            claimed = await claim_explicit_run_meta(client, meta_key, initial_meta_mapping, stream_ttl)
            if claimed is False:
                raise RunConflictError(rid)
            meta_claimed = claimed is True
        elif isinstance(client, RedisHGetAllClient):
            if await maybe_await(client.hgetall(meta_key)):
                raise RunConflictError(rid)
    if conversation_uid:
        try:
            acquired = await client.set(active_key, rid, nx=True, ex=active_ttl)
            if not acquired:
                current = await client.get(active_key)
                raise RunBusyError(
                    conversation_uid,
                    decode_redis_text(current) if current is not None else "unknown",
                )
        except BaseException:
            if meta_claimed:
                with contextlib.suppress(Exception):
                    await asyncio.shield(maybe_await(client.delete(meta_key)))
            raise
    return meta_claimed


async def bind_late_conv(
    meta: RunMeta,
    cid: str,
    *,
    client: Any,
    resolve_client: Callable[[], Awaitable[Any]],
    set_conv_cache: Callable[[str, str], None],
    save_meta: Callable[..., Awaitable[None]],
    active_key_fn: Callable[[str], str],
    resolve_active_ttl: Callable[[], int],
) -> None:
    """在运行期首次收到 `run_started` 时补绑会话 ID 与会话活跃锁。"""
    cur_client = client if client is not None else await resolve_client()
    if cid and cur_client is not None:
        meta.conversation_uid = cid
        set_conv_cache(meta.run_id, cid)
        await save_meta(meta, client=cur_client)
        with contextlib.suppress(Exception):
            await cur_client.set(active_key_fn(cid), meta.run_id, nx=True, ex=resolve_active_ttl())


async def resolve_conv_for_publish(
    run_id: str,
    meta_key: str,
    *,
    client: Any,
    conv_by_run: OrderedDict[str, str],
    local_runs: dict[str, LocalRedisRunState],
    set_conv_cache: Callable[[str, str], None],
) -> str:
    """按 LRU 缓存 -> 本地运行态 -> Redis Hash 的顺序解析发布帧所属会话 ID。"""
    cached = conv_by_run.get(run_id)
    if cached:
        conv_by_run.move_to_end(run_id)
        return cached
    local = local_runs.get(run_id)
    if local is not None and local.meta.conversation_uid:
        set_conv_cache(run_id, local.meta.conversation_uid)
        return local.meta.conversation_uid
    conv_uid = await resolve_conv_from_redis(client, meta_key)
    if conv_uid:
        set_conv_cache(run_id, conv_uid)
    return conv_uid


async def publish_frame_locked(
    run_id: str,
    frame: SseEventFrame,
    *,
    target: Any,
    publish_lock: asyncio.Lock,
    key_fn: Callable[[str, str], str],
    conv_by_run: OrderedDict[str, str],
    local_runs: dict[str, LocalRedisRunState],
    set_conv_cache: Callable[[str, str], None],
    stream_ttl: int,
    active_ttl: int,
    stream_maxlen: int,
    xadd_kwargs_cache: WeakClientCache,
    wake_subscribers: Callable[[str], None],
) -> int:
    """在单 run 异步互斥锁内将事件帧写入 Redis Stream 并唤醒本机订阅者。"""
    async with publish_lock:
        meta_key = key_fn("meta", run_id)
        conv_uid = (
            await resolve_conv_for_publish(
                run_id,
                meta_key,
                client=target,
                conv_by_run=conv_by_run,
                local_runs=local_runs,
                set_conv_cache=set_conv_cache,
            )
            if frame.event not in TERMINAL_EVENTS
            else ""
        )
        seq = await publish_frame_to_redis(
            target,
            run_id=run_id,
            frame=frame,
            meta_key=meta_key,
            stream_key=key_fn("events", run_id),
            active_key=key_fn("active", conv_uid) if conv_uid else "",
            now_iso=utc_now().isoformat(),
            stream_ttl=stream_ttl,
            active_ttl=active_ttl,
            stream_maxlen=stream_maxlen,
            xadd_kwargs_cache=xadd_kwargs_cache,
        )
    wake_subscribers(run_id)
    return seq


async def start_cancel_watcher(
    rid: str,
    client: Any,
    stop_event: asyncio.Event,
    *,
    resolve_client: Callable[[], Awaitable[Any]],
    resolve_sub_client: Callable[[Any], Awaitable[Any]],
    key_fn: Callable[[str, str], str],
    grace_seconds: float,
    set_cancel_cache: Callable[[str, float, bool], None],
    wake_subscribers: Callable[[str], None],
) -> asyncio.Task[None] | None:
    """解析主/订阅客户端并启动跨 Worker Pub/Sub 取消监听任务。"""
    main_client = client if client is not None else await resolve_client()
    if main_client is None:
        return None
    sub_client = await resolve_sub_client(main_client)

    def _mark() -> None:
        set_cancel_cache(rid, time.monotonic(), True)
        wake_subscribers(rid)

    return start_remote_cancel_watcher_task(
        rid=rid,
        channel=key_fn("cancel_ch", rid),
        cancel_key=key_fn("cancel", rid),
        main_client=main_client,
        sub_client=sub_client,
        driver_task=asyncio.current_task(),
        stop_event=stop_event,
        grace_seconds=grace_seconds,
        on_cancelled=_mark,
        watch_coro_factory=watch_remote_cancel,
    )


async def drive_redis_run(
    meta: RunMeta,
    runner_factory: RunnerFactory,
    *,
    local_state: LocalRedisRunState | None,
    client: Any,
    resolve_client: Callable[[], Awaitable[Any]],
    resolve_sub_client: Callable[[Any], Awaitable[Any]],
    key_fn: Callable[[str, str], str],
    grace_seconds: float,
    set_cancel_cache: Callable[[str, float, bool], None],
    wake_subscribers: Callable[[str], None],
    set_conv_cache: Callable[[str, str], None],
    save_meta: Callable[..., Awaitable[None]],
    resolve_active_ttl: Callable[[], int],
    is_cancelled: Callable[[str], Awaitable[bool]],
    publish_frame: Callable[..., Awaitable[int]],
    finalize_run: _FinalizeRunFn,
    is_shutting_down: Callable[[], bool],
    cleanup_local_run: Callable[[str], None],
    release_active_lock: Callable[..., Awaitable[None]],
) -> None:
    """驱动单次 Redis 运行协程的主循环、终态收口、取消/停机中断处理与资源清理。"""
    if local_state is not None:
        if local_state.terminal_handled:
            return
        local_state.started = True
    rid = meta.run_id
    saw_terminal = False
    watch_stop = asyncio.Event()
    watch_task: asyncio.Task[None] | None = None
    try:
        watch_task = await start_cancel_watcher(
            rid,
            client,
            watch_stop,
            resolve_client=resolve_client,
            resolve_sub_client=resolve_sub_client,
            key_fn=key_fn,
            grace_seconds=grace_seconds,
            set_cancel_cache=set_cancel_cache,
            wake_subscribers=wake_subscribers,
        )
        async with closing_async_iter(runner_factory(rid)) as run_stream:
            async for raw_frame in run_stream:
                if await is_cancelled(rid):
                    break
                if not meta.conversation_uid and isinstance(raw_frame.payload, RunStartedPayload):
                    await bind_late_conv(
                        meta,
                        raw_frame.payload.conversation_uid,
                        client=client,
                        resolve_client=resolve_client,
                        set_conv_cache=set_conv_cache,
                        save_meta=save_meta,
                        active_key_fn=lambda c: key_fn("active", c),
                        resolve_active_ttl=resolve_active_ttl,
                    )
                if raw_frame.event in TERMINAL_EVENTS:
                    saw_terminal = True
                    finish = raw_frame.payload.finish_reason if isinstance(raw_frame.payload, DonePayload) else ""
                    status: RunStatus = (
                        "failed"
                        if raw_frame.event == "error"
                        else ("cancelled" if finish == "cancelled" else "completed")
                    )
                    await finalize_run(
                        meta, status=status, terminal_frame=raw_frame, client=client, shield=True
                    )
                    break
                meta.last_seq = await publish_frame(rid, raw_frame, client=client)
        if not saw_terminal:
            cancelled = await is_cancelled(rid)
            saw_terminal = True
            finish = "cancelled" if cancelled else "stop"
            await finalize_run(
                meta,
                status="cancelled" if cancelled else "completed",
                terminal_frame=make_terminal_done_frame(meta.last_seq + 1, finish_reason=finish),
                client=client,
                shield=True,
            )
    except asyncio.CancelledError:
        # 仅在未写入终态前补写取消/中断，严禁覆写已落盘的 completed/failed 终态
        if not saw_terminal and meta.status == "running":
            is_down = is_shutting_down()
            await finalize_run(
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
            await finalize_run(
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
        cleanup_local_run(rid)
        await asyncio.shield(release_active_lock(meta.conversation_uid, rid, client=client))


async def shutdown_redis_runs(
    *,
    local_runs: dict[str, LocalRedisRunState],
    local_tasks: dict[str, asyncio.Task[None]],
    grace_seconds: float,
    client: Any,
    finalize_run: _FinalizeRunFn,
    cleanup_local_run: Callable[[str], None],
) -> None:
    """优雅等待或取消全部本机运行任务，并补收口尚未启动的运行记录。"""
    snapshot = list(local_runs.items())
    tasks = [t for t in local_tasks.values() if not t.done()]
    if tasks:
        _, pending = await asyncio.wait(tasks, timeout=max(0.1, grace_seconds))
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    for _rid, lst in snapshot:
        if not lst.started:
            await abort_unstarted_run(
                lst,
                status="interrupted",
                error_code="RUN_INTERRUPTED",
                message="服务停机导致运行中断",
                retryable=True,
                client=client,
                finalize_run=finalize_run,
                cleanup_local_run=cleanup_local_run,
            )


__all__ = [
    "LocalRedisRunState",
    "abort_unstarted_run",
    "acquire_run_slot",
    "bind_late_conv",
    "drive_redis_run",
    "publish_frame_locked",
    "resolve_conv_for_publish",
    "shutdown_redis_runs",
    "start_cancel_watcher",
    "start_fallback_run",
]
