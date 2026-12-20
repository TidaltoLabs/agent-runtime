"""Redis Stream/Hash 编解码、方法签名探测与无状态 Pub/Sub、流读写原语。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
from collections.abc import AsyncIterator, Callable
from datetime import datetime
from typing import Any

from tidaltolabs.agent_protocol import SseEventFrame, parse_sse_frame

from tidaltolabs.agent_runtime.broker._redis_helpers import (
    build_new_run_meta,
    cancel_and_await_task,
    finalize_redis_run,
    lru_put,
    make_terminal_done_frame,
    make_terminal_error_frame,
    renew_active_run_lock,
    resolve_broker_client,
    resolve_broker_sub_client,
    resolve_conv_from_redis,
    resolve_redis_key,
    wait_or_cancel_task,
)
from tidaltolabs.agent_runtime.broker.redis_lua import (
    LUA_PUBLISH_EVENT,
    RedisPipelineClient,
    RedisXAddClient,
    WeakClientCache,
    close_redis_resource,
    decode_redis_text,
    eval_lua_cached,
    maybe_await,
)
from tidaltolabs.agent_runtime.broker.types import TERMINAL_EVENTS, RunMeta, RunStatus, utc_now
from tidaltolabs.agent_runtime.errors import RunStreamGapError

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
    has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
    kwargs: dict[str, Any] = {}
    if "maxlen" in sig.parameters or has_var_kw:
        kwargs["maxlen"] = stream_maxlen
    if "approximate" in sig.parameters or has_var_kw:
        kwargs["approximate"] = True
    cache.set(client, kwargs)
    return dict(kwargs)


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
    """向 Redis Stream 发布单帧（优先走 EVALSHA/EVAL 原子 Lua，仅在不支持时回退 Pipeline/直调）。"""
    raw_dumped = frame.payload.model_dump(by_alias=True, exclude_none=True)
    rest = {k: v for k, v in raw_dumped.items() if k != "seq"}
    rest_json = json.dumps(rest, ensure_ascii=False, default=str)
    payload_suffix = "}" if rest_json == "{}" else ("," + rest_json[1:])
    xadd_kwargs = compute_xadd_kwargs(client, stream_maxlen, xadd_kwargs_cache)
    # Lua 路径直接传入 stream_maxlen（不依赖 Python xadd 签名探测）
    maxlen_val = max(0, int(stream_maxlen))
    lua_seq: int | None = None
    try:
        # 仅操作同槽的 meta_key 与 stream_key，消除 Cluster CROSSSLOT；无 register_script 的代理亦走真 Lua
        lua_seq = int(
            await eval_lua_cached(
                client,
                LUA_PUBLISH_EVENT,
                2,
                meta_key,
                stream_key,
                frame.event,
                '{"seq":',
                payload_suffix,
                run_id,
                now_iso,
                str(stream_ttl),
                str(maxlen_val),
            )
        )
    except (NotImplementedError, AttributeError):
        lua_seq = None

    if lua_seq is not None:
        # active_key 独立续期且严格校验 GET active_key == run_id（置于 Lua try 外防异常导致双写）
        if active_key and active_ttl > 0:
            await renew_active_run_lock(client, active_key, run_id, active_ttl)
        return lua_seq

    seq = int(await client.hincrby(meta_key, "last_seq", 1))
    dumped = frame.payload.model_copy(update={"seq": seq}).model_dump(by_alias=True, exclude_none=True)
    xadd_fields = {
        "event": frame.event,
        "seq": str(seq),
        "payload": json.dumps(dumped, ensure_ascii=False, default=str),
    }
    if isinstance(client, RedisPipelineClient):
        pipe = client.pipeline(transaction=False)
        pipe.xadd(stream_key, xadd_fields, **xadd_kwargs)
        pipe.expire(stream_key, stream_ttl)
        pipe.hset(meta_key, mapping={"run_id": run_id, "updated_at": now_iso})
        pipe.expire(meta_key, stream_ttl)
        await pipe.execute()
    else:
        await client.xadd(stream_key, xadd_fields, **xadd_kwargs)
        await client.expire(stream_key, stream_ttl)
        await client.hset(meta_key, mapping={"run_id": run_id, "updated_at": now_iso})
        await client.expire(meta_key, stream_ttl)
    if active_key and active_ttl > 0:
        await renew_active_run_lock(client, active_key, run_id, active_ttl)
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

    def _raise_if_empty_stream_gap(cur_meta: RunMeta | None) -> None:
        if (
            not checked_gap
            and last_redis_id == "-"
            and after_seq > 0
            and cur_meta is not None
            and cur_meta.last_seq > after_seq
        ):
            raise RunStreamGapError(
                run_id,
                requested_after_seq=after_seq,
                earliest_seq=cur_meta.last_seq + 1,
            )

    saw_terminal = False
    checked_gap = False
    while not saw_terminal:
        wake.clear()
        start_id = "-" if last_redis_id == "-" else f"({last_redis_id}"
        try:
            entries = await xrange_batch(sub_client, stream_key, start_id, batch_size, count_cache)
            if not entries:
                cur_meta = await get_meta(run_id)
                _raise_if_empty_stream_gap(cur_meta)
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
        except (asyncio.CancelledError, RunStreamGapError):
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

        # MAXLEN 裁剪缺口检测：首次读取若最早保留 seq > after_seq + 1，则显式抛出缺口错误避免静默漏帧
        if not checked_gap and entries:
            checked_gap = True
            if after_seq > 0:
                first_fields = entries[0][1]
                first_seq_raw = (
                    first_fields.get("seq") if "seq" in first_fields else first_fields.get(b"seq")
                )
                if first_seq_raw is not None:
                    first_seq = int(decode_redis_text(first_seq_raw))
                    if first_seq > after_seq + 1:
                        raise RunStreamGapError(
                            run_id,
                            requested_after_seq=after_seq,
                            earliest_seq=first_seq,
                        )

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
            except asyncio.CancelledError:
                raise
            except Exception:
                await _backoff_sleep()
                continue
            _raise_if_empty_stream_gap(cur_meta)
            if cur_meta is None or cur_meta.status != "running":
                async for frame in _drain():
                    yield frame
                break
            if not has_xread and not wake.is_set():
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(wake.wait(), timeout=poll_interval)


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
