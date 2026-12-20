"""Redis Broker 无状态客户端解析、终态帧与辅助原语（从 redis_codec.py 拆出）。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from tidaltolabs.agent_protocol import DonePayload, ErrorPayload, SseEventFrame

from tidaltolabs.agent_runtime.broker.redis_lua import (
    LUA_CLAIM_EXPLICIT_RUN_META,
    LUA_CLEAR_ACTIVE_RUN,
    LUA_RENEW_ACTIVE_RUN,
    RedisHGetClient,
    RedisPubSubClient,
    decode_redis_text,
    eval_lua_cached,
    maybe_await,
)
from tidaltolabs.agent_runtime.broker.types import RunMeta, RunStatus, utc_now

logger = logging.getLogger(__name__)


async def finalize_redis_run(
    meta: RunMeta,
    *,
    status: RunStatus,
    terminal_frame: SseEventFrame | None,
    error_message: str | None,
    release_lock: Callable[[], Any],
    publish_with_retry: Callable[[str, SseEventFrame], Any],
    save_meta: Callable[[RunMeta], Any],
    shield: bool = False,
) -> None:
    """统一终态收口：先发布终态帧并更新 meta 状态，最后在 finally 中释放活跃锁。"""

    async def _do_finalize() -> None:
        try:
            if terminal_frame is not None:
                try:
                    meta.last_seq = int(await publish_with_retry(meta.run_id, terminal_frame))
                except Exception:
                    logger.warning(
                        "Redis 终态事件帧重试 3 次后仍发布失败，仍更新 meta 状态 run_id=%s status=%s",
                        meta.run_id,
                        status,
                        exc_info=True,
                    )
            meta.status = status
            if error_message is not None:
                meta.error_message = error_message
            meta.updated_at = utc_now()
            with contextlib.suppress(Exception):
                await save_meta(meta)
        finally:
            await release_lock()

    await asyncio.shield(_do_finalize()) if shield else await _do_finalize()


async def resolve_broker_client(
    *,
    static_fallback: bool,
    static_client: Any,
    url_client: Any,
    redis_provider: Callable[[], Any] | None,
    auto_fallback: bool,
) -> tuple[Any, bool]:
    """解析主 Redis 客户端，返回 `(client_or_none, is_using_fallback)`。"""
    if static_fallback:
        return None, True
    if static_client is not None:
        return static_client, False
    if url_client is not None:
        return url_client, False
    if redis_provider is not None:
        try:
            client = await maybe_await(redis_provider())
        except Exception:
            if not auto_fallback:
                raise
            return None, True
        if client is None:
            if not auto_fallback:
                raise RuntimeError("redis_provider 返回 None，且禁用了 auto_fallback。")
            return None, True
        return client, False
    if not auto_fallback:
        raise RuntimeError("Redis 客户端不可用，且禁用了 auto_fallback。")
    return None, True


async def resolve_broker_sub_client(
    main_client: Any,
    *,
    static_sub_client: Any,
    sub_redis_provider: Callable[[], Any] | None,
) -> Any:
    """解析订阅专用 Redis 客户端，未配置或异常时回退主客户端。"""
    if static_sub_client is not None:
        return static_sub_client
    if sub_redis_provider is not None:
        try:
            sub = await maybe_await(sub_redis_provider())
            if sub is not None:
                return sub
        except Exception:
            return main_client
    return main_client


def make_terminal_done_frame(seq: int, *, finish_reason: str) -> SseEventFrame:
    """构造标准终态 `done` 事件帧。"""
    return SseEventFrame(
        event="done",
        seq=seq,
        payload=DonePayload(
            seq=seq,
            finish_reason="cancelled" if finish_reason == "cancelled" else "stop",
        ),
    )


def make_terminal_error_frame(seq: int, *, error_code: str, message: str, retryable: bool) -> SseEventFrame:
    """构造标准终态 `error` 事件帧（复用 cancel_run / shutdown / _drive_redis_run）。"""
    return SseEventFrame(
        event="error",
        seq=seq,
        payload=ErrorPayload(seq=seq, error_code=error_code, message=message, retryable=retryable),
    )


def build_new_run_meta(
    *,
    run_id: str,
    conversation_uid: str,
    user_id: str | int,
    metadata: dict[str, Any] | None,
) -> RunMeta:
    """构造新启动运行态的初始 RunMeta。"""
    now = utc_now()
    return RunMeta(
        run_id=run_id,
        conversation_uid=conversation_uid,
        user_id=str(user_id),
        status="running",
        last_seq=0,
        metadata=dict(metadata or {}),
        created_at=now,
        updated_at=now,
    )


def lru_put(mapping: OrderedDict[str, Any], key: str, value: Any, maxlen: int) -> None:
    """向有界 OrderedDict 写入键值对并按 LRU 淘汰超限旧项。"""
    mapping[key] = value
    mapping.move_to_end(key)
    while len(mapping) > maxlen:
        mapping.popitem(last=False)


async def cancel_and_await_task(task: asyncio.Task[Any] | None) -> None:
    """安全取消后台辅助任务并等待其收敛退出。"""
    if task is None:
        return
    if not task.done():
        task.cancel()
    with contextlib.suppress(BaseException):
        await task


def resolve_redis_key(prefix: str, kind: str, ident: str, *, use_hash_tag: bool = False) -> str:
    """统一构造 Redis Streams 运行态与 Pub/Sub 取消频道键名（Cluster 模式可选 `{id}` hash-tag 同槽）。"""
    if use_hash_tag and ("{" in ident or "}" in ident):
        raise ValueError(f"use_hash_tag=True 时键标识不得包含 '{{' 或 '}}': {ident!r}")
    tag_ident = f"{{{ident}}}" if use_hash_tag else ident
    if kind == "events":
        return f"{prefix}{tag_ident}:events"
    if kind == "meta":
        return f"{prefix}{tag_ident}:meta"
    if kind == "cancel":
        return f"{prefix}{tag_ident}:cancel"
    if kind == "cancel_ch":
        return f"{prefix.rstrip(':')}:cancel_ch:{tag_ident}"
    return f"{prefix}conv:{tag_ident}:active_run"


async def resolve_conv_from_redis(client: Any, meta_key: str) -> str:
    """通过 `hget` 窄协议从 Redis 元信息哈希查询会话 ID。"""
    if not isinstance(client, RedisHGetClient):
        return ""
    with contextlib.suppress(Exception):
        raw_conv = await maybe_await(client.hget(meta_key, "conversation_uid"))
        if raw_conv:
            return decode_redis_text(raw_conv)
    return ""


async def wait_or_cancel_task(
    task: asyncio.Task[Any],
    *,
    grace_seconds: float,
    allow_grace: bool = True,
) -> None:
    """协作式取消协程：宽限期内等待自然退出，超时再强杀并等待收敛。"""
    if task.done():
        return
    if allow_grace and grace_seconds > 0:
        _, pending = await asyncio.wait({task}, timeout=grace_seconds)
        if pending and not task.done():
            task.cancel()
    else:
        task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def build_redis_url_client(redis_url: str) -> Any:
    """按 URL 同步构造 `redis.asyncio` 客户端。"""
    import redis.asyncio as aioredis

    return aioredis.from_url(redis_url, decode_responses=True)


async def release_active_run_lock(
    target: Any,
    active_key: str,
    run_id: str,
) -> None:
    """使用 EVALSHA/NOSCRIPT 原子 Lua 释放会话活跃运行锁。"""
    if target is None:
        return
    with contextlib.suppress(Exception):
        await eval_lua_cached(target, LUA_CLEAR_ACTIVE_RUN, 1, active_key, run_id)


async def renew_active_run_lock(
    target: Any,
    active_key: str,
    run_id: str,
    active_ttl: int,
) -> bool:
    """独立校验 `GET active_key == run_id` 后续期锁 TTL（避免与事件发布跨槽 CROSSSLOT 及误续期新锁）。"""
    if target is None or not active_key or active_ttl <= 0:
        return False
    # P1-5：直接走 eval_lua_cached，不前置拦截 register_script，兼容仅暴露 eval/evalsha 的代理客户端
    try:
        res = await eval_lua_cached(target, LUA_RENEW_ACTIVE_RUN, 1, active_key, run_id, str(active_ttl))
        return bool(res)
    except (NotImplementedError, AttributeError):
        pass
    with contextlib.suppress(Exception):
        current = await maybe_await(target.get(active_key))
        if current is not None and decode_redis_text(current) == run_id:
            await maybe_await(target.expire(active_key, active_ttl))
            return True
    return False


async def claim_explicit_run_meta(
    target: Any,
    meta_key: str,
    mapping: dict[str, str],
    stream_ttl: int,
) -> bool | None:
    """使用 Lua 原子 CAS 抢占显式 `run_id` 的 meta 键，防止多 Pod 并发覆盖元信息与事件流。

    返回 `True` 表示已完成原子写入，`False` 表示 `run_id` 冲突；
    仅在客户端抛出 `NotImplementedError`/`AttributeError` 时退回 `hgetall` 预检并返回 `None`。
    """
    if isinstance(stream_ttl, bool) or not isinstance(stream_ttl, int) or stream_ttl < 1:
        raise ValueError(f"stream_ttl 必须为 >= 1 的整数: {stream_ttl!r}")
    flat_args: list[str] = [str(stream_ttl)]
    for k, v in mapping.items():
        flat_args.append(k)
        flat_args.append(v)
    try:
        res = await eval_lua_cached(target, LUA_CLAIM_EXPLICIT_RUN_META, 1, meta_key, *flat_args)
        return int(res) == 1
    except (NotImplementedError, AttributeError):
        pass
    with contextlib.suppress(AttributeError, NotImplementedError):
        existing = await maybe_await(target.hgetall(meta_key))
        if existing:
            return False
    return None


async def publish_terminal_frame_with_retry(
    publish_fn: Callable[[], Any],
    *,
    retries: int = 3,
) -> int:
    """带线性退避重试的终态帧发布辅助。"""
    last_exc: Exception | None = None
    for attempt in range(retries):
        try:
            return int(await publish_fn())
        except Exception as exc:
            last_exc = exc
            await asyncio.sleep(0.02 * (attempt + 1))
    assert last_exc is not None
    raise last_exc


def start_remote_cancel_watcher_task(
    *,
    rid: str,
    channel: str,
    cancel_key: str,
    main_client: Any,
    sub_client: Any,
    driver_task: asyncio.Task[Any] | None,
    stop_event: asyncio.Event,
    grace_seconds: float,
    on_cancelled: Callable[[], None],
    watch_coro_factory: Callable[..., Any],
) -> asyncio.Task[None] | None:
    """若订阅端支持 Pub/Sub 则拉起跨 Worker 取消监听任务。"""
    if main_client is None or driver_task is None or not isinstance(sub_client, RedisPubSubClient):
        return None
    return asyncio.create_task(
        watch_coro_factory(
            run_id=rid,
            channel=channel,
            cancel_key=cancel_key,
            main_client=main_client,
            sub_client=sub_client,
            driver_task=driver_task,
            stop_event=stop_event,
            grace_seconds=grace_seconds,
            on_cancelled=on_cancelled,
        ),
        name=f"redis-cancel-watch-{rid}",
    )


__all__ = [
    "build_new_run_meta",
    "build_redis_url_client",
    "cancel_and_await_task",
    "claim_explicit_run_meta",
    "finalize_redis_run",
    "lru_put",
    "make_terminal_done_frame",
    "make_terminal_error_frame",
    "publish_terminal_frame_with_retry",
    "release_active_run_lock",
    "renew_active_run_lock",
    "resolve_broker_client",
    "resolve_broker_sub_client",
    "resolve_conv_from_redis",
    "resolve_redis_key",
    "start_remote_cancel_watcher_task",
    "wait_or_cancel_task",
]
