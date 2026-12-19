"""Redis Stream/Hash 编解码、方法签名探测与无状态 Pub/Sub、流读写原语。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable
from datetime import datetime
from typing import Any

from tidaltolabs.agent_protocol import DonePayload, ErrorPayload, SseEventFrame, parse_sse_frame

from tidaltolabs.agent_runtime.broker.redis_lua import (
    LUA_PUBLISH_EVENT,
    RedisHGetClient,
    RedisPipelineClient,
    RedisRegisterScriptClient,
    RedisXAddClient,
    WeakClientCache,
    close_redis_resource,
    decode_redis_text,
    eval_lua_cached,
    maybe_await,
)
from tidaltolabs.agent_runtime.broker.types import TERMINAL_EVENTS, RunMeta, RunStatus, utc_now

logger = logging.getLogger(__name__)

_VALID_RUN_STATUSES = frozenset({"running", "completed", "failed", "cancelled", "interrupted"})


def encode_meta_mapping(meta: RunMeta, *, include_last_seq: bool = False) -> dict[str, str]:
    """将 RunMeta 编码为 Redis Hash 字符串映射。"""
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
    return mapping


def decode_meta_hash(run_id: str, raw: dict[Any, Any]) -> RunMeta | None:
    """将 Redis Hash 反序列化为强类型 RunMeta；缺少必需字段时返回 None。"""
    if not raw:
        return None
    decoded: dict[str, str] = {decode_redis_text(k): decode_redis_text(v) for k, v in raw.items()}
    if "user_id" not in decoded or "status" not in decoded:
        return None
    now = utc_now()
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
        if raw_status in _VALID_RUN_STATUSES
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


def decode_stream_entry(
    entry_id: Any,
    fields: dict[Any, Any],
    *,
    sent_max_seq: int,
) -> tuple[str, int, SseEventFrame | None, bool]:
    """解码单条 Redis Stream 记录，返回 `(entry_id_str, new_sent_max_seq, frame_or_none, is_terminal)`。"""
    eid_str = decode_redis_text(entry_id)
    seq_raw = fields.get("seq") if "seq" in fields else fields.get(b"seq")
    ev_raw = fields.get("event") if "event" in fields else fields.get(b"event")
    pl_raw = fields.get("payload") if "payload" in fields else fields.get(b"payload")
    seq = int(decode_redis_text(seq_raw) if seq_raw is not None else 0)
    ev = decode_redis_text(ev_raw)
    pl_str = decode_redis_text(pl_raw)
    is_term = ev in TERMINAL_EVENTS
    if seq <= sent_max_seq:
        return eid_str, sent_max_seq, None, is_term
    return eid_str, seq, parse_sse_frame(f"event: {ev}\ndata: {pl_str}\n\n"), is_term


def compute_xadd_kwargs(client: Any, stream_maxlen: int, cache: WeakClientCache) -> dict[str, Any]:
    """探测并缓存客户端 `xadd` 是否支持 `maxlen`/`approximate` 参数（WeakKey 防 id 碰撞）。"""
    if not isinstance(client, RedisXAddClient):
        return {}
    cached = cache.get(client)
    if cached is not None:
        return dict(cached)
    try:
        sig = inspect.signature(client.xadd)
    except (TypeError, ValueError):
        cache.set(client, {})
        return {}
    kwargs: dict[str, Any] = {}
    if "maxlen" in sig.parameters:
        kwargs["maxlen"] = stream_maxlen
    if "approximate" in sig.parameters:
        kwargs["approximate"] = True
    cache.set(client, kwargs)
    return kwargs


def supports_xrange_count(client: Any, cache: WeakClientCache) -> bool:
    """探测并缓存客户端 `xrange` 是否支持 `count` 分段读取参数（WeakKey 防 id 碰撞）。"""
    cached = cache.get(client)
    if cached is not None:
        return bool(cached)
    try:
        sig = inspect.signature(client.xrange)
    except (TypeError, ValueError):
        supported = False
    else:
        supported = "count" in sig.parameters or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        )
    cache.set(client, supported)
    return supported


async def xrange_batch(
    sub_client: Any,
    stream_key: str,
    start_id: str,
    batch_size: int,
    count_cache: WeakClientCache,
) -> list[tuple[Any, Any]]:
    """按 `batch_size` 执行单批分段 `xrange` 读取（兼容不支持 `count` 参数的 FakeRedis）。"""
    if supports_xrange_count(sub_client, count_cache):
        return list(await sub_client.xrange(stream_key, min=start_id, max="+", count=batch_size))
    return list(await sub_client.xrange(stream_key, min=start_id, max="+"))


async def publish_frame_to_redis(
    client: Any,
    *,
    run_id: str,
    frame: SseEventFrame,
    meta_key: str,
    stream_key: str,
    active_key: str,
    now_iso: str,
    stream_ttl: int,
    active_ttl: int,
    stream_maxlen: int,
    xadd_kwargs_cache: WeakClientCache,
) -> int:
    """向 Redis Stream 发布单帧（真实 redis-py 走 EVALSHA/NOSCRIPT 原子 Lua，替身走 Pipeline/直调）。"""
    if isinstance(client, RedisRegisterScriptClient):
        raw_dumped = frame.payload.model_dump(by_alias=True, exclude_none=True)
        rest = {k: v for k, v in raw_dumped.items() if k != "seq"}
        rest_json = json.dumps(rest, ensure_ascii=False, default=str)
        payload_suffix = "}" if rest_json == "{}" else ("," + rest_json[1:])
        xadd_kwargs = compute_xadd_kwargs(client, stream_maxlen, xadd_kwargs_cache)
        maxlen_val = int(xadd_kwargs.get("maxlen") or 0)
        keys = [meta_key, stream_key]
        if active_key:
            keys.append(active_key)
        return int(
            await eval_lua_cached(
                client,
                LUA_PUBLISH_EVENT,
                len(keys),
                *keys,
                frame.event,
                '{"seq":',
                payload_suffix,
                run_id,
                now_iso,
                str(stream_ttl),
                str(active_ttl if active_key else 0),
                str(maxlen_val),
            )
        )

    seq = int(await client.hincrby(meta_key, "last_seq", 1))
    dumped = frame.payload.model_copy(update={"seq": seq}).model_dump(by_alias=True, exclude_none=True)
    xadd_fields = {
        "event": frame.event,
        "seq": str(seq),
        "payload": json.dumps(dumped, ensure_ascii=False, default=str),
    }
    xadd_kwargs = compute_xadd_kwargs(client, stream_maxlen, xadd_kwargs_cache)
    if isinstance(client, RedisPipelineClient):
        pipe = client.pipeline(transaction=False)
        pipe.xadd(stream_key, xadd_fields, **xadd_kwargs)
        pipe.expire(stream_key, stream_ttl)
        pipe.hset(meta_key, mapping={"run_id": run_id, "updated_at": now_iso})
        pipe.expire(meta_key, stream_ttl)
        if active_key:
            pipe.expire(active_key, active_ttl)
        await pipe.execute()
    else:
        await client.xadd(stream_key, xadd_fields, **xadd_kwargs)
        await client.expire(stream_key, stream_ttl)
        await client.hset(meta_key, mapping={"run_id": run_id, "updated_at": now_iso})
        await client.expire(meta_key, stream_ttl)
        if active_key:
            await client.expire(active_key, active_ttl)
    return seq


async def watch_remote_cancel(
    *,
    run_id: str,
    channel: str,
    cancel_key: str,
    main_client: Any,
    sub_client: Any,
    driver_task: asyncio.Task[Any],
    stop_event: asyncio.Event,
    grace_seconds: float,
    on_cancelled: Callable[[], None],
) -> None:
    """通过 Redis Pub/Sub 监听跨 Worker 取消信号；订阅后立即二次 GET 消除竞态空窗。"""
    pubsub: Any = None
    try:
        pubsub = sub_client.pubsub()
        await maybe_await(pubsub.subscribe(channel))

        async def _trigger_cancel() -> None:
            on_cancelled()
            if grace_seconds > 0:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=grace_seconds)
            if not stop_event.is_set() and not driver_task.done():
                driver_task.cancel()

        # 订阅完成后立即回查 cancel 键，消除发布与订阅建连间的竞态窗口
        with contextlib.suppress(Exception):
            if await main_client.get(cancel_key) is not None:
                await _trigger_cancel()
                return

        while not stop_event.is_set() and not driver_task.done():
            msg = await maybe_await(pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1))
            if msg is not None:
                await _trigger_cancel()
                return
            await asyncio.sleep(0.01)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.debug("Pub/Sub 远端取消监听异常退出 run_id=%s", run_id, exc_info=True)
    finally:
        if pubsub is not None:
            async def _unsub() -> None:
                await maybe_await(pubsub.unsubscribe(channel))

            # 嵌套 try...finally + shield，确保即便 unsubscribe 被取消也确定性关闭 pubsub 资源
            try:
                with contextlib.suppress(BaseException):
                    await asyncio.shield(_unsub())
            finally:
                with contextlib.suppress(BaseException):
                    await asyncio.shield(close_redis_resource(pubsub))


async def drain_stream_tail(
    sub_client: Any,
    stream_key: str,
    *,
    batch_size: int,
    count_cache: WeakClientCache,
    get_last_id: Callable[[], str],
    decode_one: Callable[[Any, dict[Any, Any]], tuple[SseEventFrame | None, bool]],
) -> AsyncIterator[SseEventFrame]:
    """终态后按批次分段排空全部剩余 Redis Stream 记录。"""
    use_count = supports_xrange_count(sub_client, count_cache)
    while True:
        last_id = get_last_id()
        tail_start = "-" if last_id == "-" else f"({last_id}"
        batch = await xrange_batch(sub_client, stream_key, tail_start, batch_size, count_cache)
        if not batch:
            break
        for entry_id, fields in batch:
            decoded, _ = decode_one(entry_id, fields)
            if decoded is not None:
                yield decoded
        if not use_count or len(batch) < batch_size:
            break


async def stream_redis_events(
    *,
    run_id: str,
    sub_client: Any,
    stream_key: str,
    after_seq: int,
    batch_size: int,
    xread_block_ms: int,
    poll_interval: float,
    has_xread: bool,
    wake: asyncio.Event,
    count_cache: WeakClientCache,
    get_meta: Callable[[str], Any],
) -> AsyncIterator[SseEventFrame]:
    """驱动 Redis Stream 分段回放、统一指数退避（覆盖 xrange/xread/get_meta）与终态尾排空。"""
    last_redis_id = "-"
    sent_max_seq = max(0, after_seq)
    err_count = 0

    def _decode_one(entry_id: Any, fields: dict[Any, Any]) -> tuple[SseEventFrame | None, bool]:
        nonlocal last_redis_id, sent_max_seq
        last_redis_id, sent_max_seq, frame, is_term = decode_stream_entry(
            entry_id, fields, sent_max_seq=sent_max_seq
        )
        return frame, is_term

    def _drain() -> AsyncIterator[SseEventFrame]:
        return drain_stream_tail(
            sub_client,
            stream_key,
            batch_size=batch_size,
            count_cache=count_cache,
            get_last_id=lambda: last_redis_id,
            decode_one=_decode_one,
        )

    async def _backoff_sleep() -> None:
        nonlocal err_count
        base = max(0.05, poll_interval)
        delay = min(5.0, base * (2 ** min(err_count, 10)))
        err_count += 1
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(wake.wait(), timeout=delay)

    saw_terminal = False
    while not saw_terminal:
        wake.clear()
        start_id = "-" if last_redis_id == "-" else f"({last_redis_id}"
        try:
            entries = await xrange_batch(sub_client, stream_key, start_id, batch_size, count_cache)
            if not entries:
                cur_meta = await get_meta(run_id)
                if cur_meta is None or cur_meta.status != "running":
                    async for frame in _drain():
                        yield frame
                    break
            if not entries and has_xread and not wake.is_set():
                xread_cursor = "0-0" if last_redis_id == "-" else last_redis_id
                xread_res = await maybe_await(
                    sub_client.xread(
                        {stream_key: xread_cursor},
                        count=batch_size,
                        block=xread_block_ms,
                    )
                )
                if xread_res:
                    entries = list(xread_res[0][1])
            err_count = 0
        except asyncio.CancelledError:
            raise
        except Exception:
            # xrange / xread / get_meta 任意环节断连均先尝试探查终态，失败则统一指数退避不崩流
            with contextlib.suppress(Exception):
                cur_meta = await get_meta(run_id)
                if cur_meta is None or cur_meta.status != "running":
                    async for frame in _drain():
                        yield frame
                    break
            await _backoff_sleep()
            continue

        for entry_id, fields in entries:
            decoded, is_term = _decode_one(entry_id, fields)
            if is_term:
                saw_terminal = True
            if decoded is not None:
                yield decoded

        if saw_terminal:
            break

        if not entries:
            try:
                cur_meta = await get_meta(run_id)
                if cur_meta is None or cur_meta.status != "running":
                    async for frame in _drain():
                        yield frame
                    break
            except asyncio.CancelledError:
                raise
            except Exception:
                await _backoff_sleep()
                continue
            if not has_xread and not wake.is_set():
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(wake.wait(), timeout=poll_interval)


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


def resolve_redis_key(prefix: str, kind: str, ident: str) -> str:
    """统一构造 Redis Streams 运行态与 Pub/Sub 取消频道键名。"""
    if kind == "events":
        return f"{prefix}{ident}:events"
    if kind == "meta":
        return f"{prefix}{ident}:meta"
    if kind == "cancel":
        return f"{prefix}{ident}:cancel"
    if kind == "cancel_ch":
        return f"{prefix.rstrip(':')}:cancel_ch:{ident}"
    return f"{prefix}conv:{ident}:active_run"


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


__all__ = [
    "build_new_run_meta",
    "cancel_and_await_task",
    "compute_xadd_kwargs",
    "decode_meta_hash",
    "decode_stream_entry",
    "drain_stream_tail",
    "encode_meta_mapping",
    "finalize_redis_run",
    "lru_put",
    "make_terminal_done_frame",
    "make_terminal_error_frame",
    "publish_frame_to_redis",
    "resolve_broker_client",
    "resolve_broker_sub_client",
    "resolve_conv_from_redis",
    "resolve_redis_key",
    "stream_redis_events",
    "supports_xrange_count",
    "wait_or_cancel_task",
    "watch_remote_cancel",
    "xrange_batch",
]
