"""协议无关的生产级跨 Worker SSE 断点续流经纪人（Redis Streams + 内存降级）。"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from tidaltolabs.agent_runtime.errors import RunBusyError, RunNotFoundError

logger = logging.getLogger(__name__)

_LUA_CLEAR_ACTIVE_RUN = """
local val = redis.call('GET', KEYS[1])
if not val then
  return 0
end
local ok, parsed = pcall(cjson.decode, val)
if ok and parsed and parsed['runId'] == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""

_LUA_ACQUIRE_ACTIVE_RUN = """
local cur = redis.call('GET', KEYS[1])
if cur then
  local ok, parsed = pcall(cjson.decode, cur)
  if ok and parsed and parsed['runId'] ~= ARGV[2] and (parsed['status'] == nil or parsed['status'] == 'running') then
    return cur
  end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[3]))
return 'OK'
"""

_TERMINAL_EVENTS = frozenset({"done", "error"})


def _extract_conversation_uid(event_name: str, data: dict[str, Any]) -> str:
    """从首帧 run_started / run_start 中提取会话唯一标识（兼容 camelCase 与 snake_case）。"""
    if event_name not in ("run_started", "run_start"):
        return ""
    return str(
        data.get("conversationUid")
        or data.get("conversation_id")
        or data.get("conversation_uid")
        or ""
    )


def parse_raw_sse_frame(raw: str) -> tuple[str, dict[str, Any]] | None:
    """将标准 `event: ...\\ndata: ...\\n\\n` SSE 字符串解析为 `(event_name, json_dict)`。"""
    if not raw or not isinstance(raw, str):
        return None
    event_name = ""
    data_lines: list[str] = []
    for line in raw.replace("\r\n", "\n").split("\n"):
        if line.startswith("event:"):
            event_name = line[6:].strip()
        elif line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
    if not data_lines:
        return None
    payload_str = "\n".join(data_lines).strip()
    try:
        parsed = json.loads(payload_str)
        data = parsed if isinstance(parsed, dict) else {"value": parsed}
    except json.JSONDecodeError:
        data = {"raw": payload_str}
    return (event_name or "message", data)


def format_raw_sse_frame(event_name: str, data: dict[str, Any]) -> str:
    """序列化标准 SSE 帧（附带 `id:` 以兼容浏览器 `Last-Event-ID` 断点续传）。"""
    seq = data.get("seq")
    prefix = f"id: {seq}\n" if seq is not None else ""
    return f"{prefix}event: {event_name}\ndata: {json.dumps(data, ensure_ascii=False, default=str)}\n\n"


def _decode_str(val: Any) -> str:
    """将 Redis 返回的 bytes 或标量统一解码为 UTF-8 字符串。"""
    if val is None:
        return ""
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    return str(val)


def _decode_mapping(raw: Any) -> dict[str, str]:
    """将 Redis 返回的 dict[bytes|str, bytes|str] 统一解码为 str 键值映射。"""
    if not isinstance(raw, dict):
        return {}
    return {_decode_str(k): _decode_str(v) for k, v in raw.items()}


@dataclass
class _MemRawRunState:
    meta: dict[str, Any]
    events: list[tuple[int, str, dict[str, Any]]] = field(default_factory=list)
    notify: asyncio.Condition = field(default_factory=asyncio.Condition)
    cancelled: bool = False
    created_at: float = field(default_factory=time.monotonic)


RawRunnerFactory = Callable[[Callable[[], Awaitable[bool]]], AsyncIterator[str]]


class RedisRawStreamBroker:
    """支持任意 JSON SSE 事件、Redis `XREAD BLOCK` 与内存降级的跨 Worker 续流经纪人。"""

    def __init__(
        self,
        *,
        redis_provider: Callable[[], Any] | None = None,
        sub_redis_provider: Callable[[], Any] | None = None,
        ttl_provider: Callable[[], int] | None = None,
        wait_for_fn: Callable[..., Awaitable[Any]] | None = None,
        key_prefix: str = "ai:",
        stream_maxlen: int = 5000,
        xread_block_ms: int = 1500,
        memory_ping_interval_sec: float = 5.0,
    ) -> None:
        self._redis_provider = redis_provider
        self._sub_redis_provider = sub_redis_provider
        self._ttl_provider = ttl_provider
        self._wait_for_fn = wait_for_fn
        self._prefix = key_prefix
        self._stream_maxlen = max(100, int(stream_maxlen))
        self._xread_block_ms = max(100, int(xread_block_ms))
        self._memory_ping_interval = max(0.05, float(memory_ping_interval_sec))

        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._mem_runs: dict[str, _MemRawRunState] = {}
        self._mem_conv_active: dict[str, dict[str, Any]] = {}
        self._conv_lock = asyncio.Lock()

    def _ttl(self) -> int:
        if self._ttl_provider is not None:
            return max(120, int(self._ttl_provider()))
        return 1200

    def _get_redis(self) -> Any | None:
        return self._redis_provider() if self._redis_provider is not None else None

    def _get_sub_redis(self) -> Any | None:
        if self._sub_redis_provider is not None:
            sub = self._sub_redis_provider()
            if sub is not None:
                return sub
        return self._get_redis()

    def _k_events(self, run_id: str) -> str:
        return f"{self._prefix}run:{run_id}:events"

    def _k_meta(self, run_id: str) -> str:
        return f"{self._prefix}run:{run_id}:meta"

    def _k_cancel(self, run_id: str) -> str:
        return f"{self._prefix}run:{run_id}:cancel"

    def _k_active(self, conversation_uid: str) -> str:
        return f"{self._prefix}conv:{conversation_uid}:active_run"

    def _prune_memory(self) -> None:
        cutoff = time.monotonic() - self._ttl()
        stale_ids = [rid for rid, st in self._mem_runs.items() if st.created_at < cutoff and rid not in self._tasks]
        for rid in stale_ids:
            self._mem_runs.pop(rid, None)
        now_epoch = time.time()
        stale_convs = [
            cid
            for cid, info in self._mem_conv_active.items()
            if (now_epoch - float(info.get("startedAt") or 0)) > self._ttl()
            and info.get("runId") not in self._tasks
        ]
        for cid in stale_convs:
            self._mem_conv_active.pop(cid, None)

    async def shutdown(self) -> None:
        """取消全部存活后台运行协程并清理活跃会话锁。"""
        tasks = list(self._tasks.items())
        for _, task in tasks:
            if not task.done():
                task.cancel()
        for rid, task in tasks:
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
            try:
                await self.finish_run(rid, status="cancelled")
            except Exception:
                pass
        self._tasks.clear()

    async def register_run(
        self,
        *,
        run_id: str,
        user_id: str | int,
        mode: str,
        user_message: str,
        conversation_uid: str | None = None,
    ) -> None:
        """登记新运行元数据（优先写入 Redis，不可用或失败时降级本地内存）。"""
        self._prune_memory()
        ttl = self._ttl()
        meta: dict[str, Any] = {
            "run_id": run_id,
            "user_id": str(user_id),
            "mode": str(mode),
            "conversation_uid": conversation_uid or "",
            "user_message": str(user_message or "")[:2000],
            "status": "running",
            "latest_seq": 0,
            "started_at": int(time.time()),
        }
        redis = self._get_redis()
        if redis is not None:
            try:
                await redis.hset(
                    self._k_meta(run_id),
                    mapping={k: str(v) for k, v in meta.items()},
                )
                await redis.expire(self._k_meta(run_id), ttl)
                if conversation_uid:
                    await self.set_conversation_active_run(conversation_uid, meta)
                return
            except Exception as exc:
                logger.warning("Redis 注册 run 失败，降级本地内存缓冲 run_id=%s: %s", run_id, type(exc).__name__)

        self._mem_runs[run_id] = _MemRawRunState(meta=meta)
        if conversation_uid:
            await self.set_conversation_active_run(conversation_uid, meta)

    def _build_active_payload(self, conversation_uid: str, meta: dict[str, Any]) -> dict[str, Any] | None:
        raw_rid = meta.get("run_id")
        raw_uid = meta.get("user_id")
        if not raw_rid or raw_uid is None or raw_uid == "":
            return None
        user_val: int | str = int(raw_uid) if str(raw_uid).lstrip("-").isdigit() else str(raw_uid)
        return {
            "runId": str(raw_rid),
            "userId": user_val,
            "mode": str(meta.get("mode") or "default"),
            "conversationUid": conversation_uid,
            "userMessage": meta.get("user_message", ""),
            "status": meta.get("status", "running"),
            "latestSeq": int(meta.get("latest_seq", 0)),
            "startedAt": int(meta.get("started_at", 0)),
        }

    async def _acquire_conversation_active_run(
        self,
        conversation_uid: str,
        meta: dict[str, Any],
    ) -> None:
        """原子抢占会话活跃 Run 锁（Redis 优先使用原子 Lua 脚本，冲突立即抛 RunBusyError）。"""
        if not conversation_uid:
            return
        payload = self._build_active_payload(conversation_uid, meta)
        if payload is None:
            return
        run_id = str(payload["runId"])
        serialized = json.dumps(payload, ensure_ascii=False)
        ttl = self._ttl()
        redis = self._get_redis()

        if redis is not None:
            key = self._k_active(conversation_uid)
            try:
                if hasattr(redis, "eval"):
                    lua_res = await redis.eval(_LUA_ACQUIRE_ACTIVE_RUN, 1, key, serialized, run_id, str(ttl))
                    res_str = _decode_str(lua_res)
                    if res_str != "OK":
                        try:
                            cur_obj = json.loads(res_str) if res_str else {}
                        except json.JSONDecodeError:
                            cur_obj = {}
                        raise RunBusyError(conversation_uid, str(cur_obj.get("runId") or "unknown"))
                    return
                async with self._conv_lock:
                    raw = await redis.get(key)
                    if raw:
                        cur = json.loads(_decode_str(raw))
                        if cur and cur.get("runId") != run_id and cur.get("status", "running") == "running":
                            raise RunBusyError(conversation_uid, str(cur.get("runId") or "unknown"))
                    await redis.set(key, serialized, ex=ttl)
                    return
            except RunBusyError:
                raise
            except Exception as exc:
                logger.warning("Redis 抢占会话活跃锁失败，降级本地内存锁: %s", type(exc).__name__)

        async with self._conv_lock:
            existing = self._mem_conv_active.get(conversation_uid)
            if existing and existing.get("runId") != run_id and existing.get("status") == "running":
                raise RunBusyError(conversation_uid, str(existing["runId"]))
            self._mem_conv_active[conversation_uid] = payload

    async def set_conversation_active_run(self, conversation_uid: str, meta: dict[str, Any]) -> None:
        """写入或刷新会话当前活跃 Run 元信息。"""
        if not conversation_uid:
            return
        payload = self._build_active_payload(conversation_uid, meta)
        if payload is None:
            return
        redis = self._get_redis()
        if redis is not None:
            try:
                key = self._k_active(conversation_uid)
                await redis.set(key, json.dumps(payload, ensure_ascii=False), ex=self._ttl())
                return
            except Exception:
                pass
        async with self._conv_lock:
            self._mem_conv_active[conversation_uid] = payload

    async def clear_conversation_active_run(self, conversation_uid: str, run_id: str) -> None:
        """仅当会话锁仍属于 `run_id` 时原子删除活跃锁（带 3 次重试）。"""
        if not conversation_uid:
            return
        redis = self._get_redis()
        if redis is not None:
            for attempt in range(3):
                try:
                    key = self._k_active(conversation_uid)
                    if hasattr(redis, "eval"):
                        await redis.eval(_LUA_CLEAR_ACTIVE_RUN, 1, key, run_id)
                    else:
                        raw = await redis.get(key)
                        if raw:
                            cur = json.loads(_decode_str(raw))
                            if cur.get("runId") == run_id:
                                await redis.delete(key)
                    break
                except Exception:
                    if attempt < 2:
                        await asyncio.sleep(0.05 * (attempt + 1))
        # 无论 Redis 清理是否命中，总是按 runId 清理本地降级锁，防止 Redis 闪断恢复后残留僵尸锁
        async with self._conv_lock:
            cur_mem = self._mem_conv_active.get(conversation_uid)
            if cur_mem and cur_mem.get("runId") == run_id:
                self._mem_conv_active.pop(conversation_uid, None)

    async def get_conversation_active_run(self, conversation_uid: str, user_id: str | int) -> dict[str, Any] | None:
        """按用户归属查询指定会话当前运行中的活跃 Run。"""
        if not conversation_uid:
            return None
        info: dict[str, Any] | None = None
        redis = self._get_redis()
        if redis is not None:
            try:
                raw = await redis.get(self._k_active(conversation_uid))
                if raw:
                    info = json.loads(_decode_str(raw))
            except Exception:
                info = None
        if info is None:
            info = self._mem_conv_active.get(conversation_uid)
        if not info or str(info.get("userId", "")) != str(user_id):
            return None
        if info.get("status") != "running":
            return None
        return {
            "runId": info["runId"],
            "mode": info["mode"],
            "userMessage": info.get("userMessage", ""),
            "status": info["status"],
            "latestSeq": int(info.get("latestSeq", 0)),
            "startedAt": int(info.get("startedAt", 0)),
        }

    async def publish_frame(self, run_id: str, event_name: str, data: dict[str, Any]) -> None:
        """写入单帧 SSE 事件至 Redis Stream（终态重试 3 次）或内存缓冲。"""
        ttl = self._ttl()
        seq = int(data.get("seq") or 0)
        conv_uid = _extract_conversation_uid(event_name, data)
        redis = self._get_redis()
        if redis is not None and run_id not in self._mem_runs:
            max_attempts = 3 if event_name in _TERMINAL_EVENTS else 1
            for attempt in range(max_attempts):
                try:
                    skey = self._k_events(run_id)
                    mkey = self._k_meta(run_id)
                    await redis.xadd(
                        skey,
                        {
                            "seq": str(seq),
                            "event": event_name,
                            "data": json.dumps(data, ensure_ascii=False, default=str),
                        },
                        maxlen=self._stream_maxlen,
                        approximate=True,
                    )
                    await redis.expire(skey, ttl)
                    updates: dict[str, str] = {"latest_seq": str(seq)}
                    if conv_uid:
                        updates["conversation_uid"] = conv_uid
                    await redis.hset(mkey, mapping=updates)
                    await redis.expire(mkey, ttl)
                    if conv_uid:
                        raw_meta = _decode_mapping(await redis.hgetall(mkey))
                        if raw_meta and raw_meta.get("run_id") and raw_meta.get("user_id"):
                            await self.set_conversation_active_run(conv_uid, raw_meta)
                    return
                except Exception as exc:
                    if attempt < max_attempts - 1:
                        await asyncio.sleep(0.05 * (attempt + 1))
                        continue
                    logger.warning("Redis 写入 SSE 帧失败 run_id=%s: %s", run_id, type(exc).__name__)
                    return

        st = self._mem_runs.get(run_id)
        if st is None:
            return
        if seq <= 0:
            prev_seq = int(st.meta.get("latest_seq") or 0)
            seq = prev_seq + 1
            data["seq"] = seq
        st.meta["latest_seq"] = max(int(st.meta.get("latest_seq") or 0), seq)
        if conv_uid:
            st.meta["conversation_uid"] = conv_uid
            await self.set_conversation_active_run(conv_uid, st.meta)
        async with st.notify:
            st.events.append((seq, event_name, data))
            if self._stream_maxlen > 0 and len(st.events) > self._stream_maxlen:
                del st.events[: len(st.events) - self._stream_maxlen]
            st.notify.notify_all()

    async def finish_run(self, run_id: str, *, status: str = "done") -> None:
        """更新运行终态并清理关联会话活跃锁。"""
        redis = self._get_redis()
        if redis is not None and run_id not in self._mem_runs:
            for attempt in range(3):
                try:
                    mkey = self._k_meta(run_id)
                    raw_meta = _decode_mapping(await redis.hgetall(mkey))
                    conv_uid = str(raw_meta.get("conversation_uid") or "") if raw_meta else ""
                    await redis.hset(mkey, mapping={"status": status})
                    await redis.expire(mkey, self._ttl())
                    if conv_uid:
                        await self.clear_conversation_active_run(conv_uid, run_id)
                    return
                except Exception:
                    if attempt < 2:
                        await asyncio.sleep(0.05 * (attempt + 1))
            return

        st = self._mem_runs.get(run_id)
        if st is not None:
            conv_uid = str(st.meta.get("conversation_uid") or "")
            async with st.notify:
                st.meta["status"] = status
                st.notify.notify_all()
            if conv_uid:
                await self.clear_conversation_active_run(conv_uid, run_id)

    async def get_run_meta(self, run_id: str) -> dict[str, Any] | None:
        """读取运行元信息（优先 Redis，未命中再回退本地内存）。"""
        redis = self._get_redis()
        if redis is not None:
            try:
                raw = _decode_mapping(await redis.hgetall(self._k_meta(run_id)))
                if raw:
                    return raw
            except Exception:
                pass
        st = self._mem_runs.get(run_id)
        return dict(st.meta) if st is not None else None

    async def request_cancel(self, run_id: str, user_id: str | int) -> dict[str, Any]:
        """校验用户归属后设置取消标志；无权限或不存在时抛出 `RunNotFoundError`。"""
        meta = await self.get_run_meta(run_id)
        if not meta or str(meta.get("user_id", "")) != str(user_id):
            raise RunNotFoundError(run_id)
        redis = self._get_redis()
        if redis is not None:
            try:
                await redis.set(self._k_cancel(run_id), "1", ex=self._ttl())
            except Exception:
                pass
        st = self._mem_runs.get(run_id)
        if st is not None:
            st.cancelled = True
        return {"runId": run_id, "cancelled": True}

    async def is_cancelled(self, run_id: str) -> bool:
        """检查当前运行是否已收到取消指令。"""
        st = self._mem_runs.get(run_id)
        if st is not None and st.cancelled:
            return True
        redis = self._get_redis()
        if redis is not None:
            try:
                val = await redis.get(self._k_cancel(run_id))
                return bool(val)
            except Exception:
                pass
        return False

    async def start_background_run(
        self,
        *,
        run_id: str,
        user_id: str | int,
        mode: str,
        user_message: str,
        conversation_uid: str | None,
        runner_factory: RawRunnerFactory,
    ) -> str:
        """拉起后台托管协程消费 SSE 事件帧并持久化缓冲，与客户端连接完全解耦。"""
        if conversation_uid:
            await self._acquire_conversation_active_run(
                conversation_uid,
                {
                    "run_id": run_id,
                    "user_id": str(user_id),
                    "mode": str(mode),
                    "conversation_uid": conversation_uid,
                    "user_message": str(user_message or "")[:2000],
                    "status": "running",
                    "latest_seq": 0,
                    "started_at": int(time.time()),
                },
            )

        try:
            await self.register_run(
                run_id=run_id,
                user_id=user_id,
                mode=mode,
                user_message=user_message,
                conversation_uid=conversation_uid,
            )
        except BaseException:
            if conversation_uid:
                with contextlib.suppress(Exception):
                    await asyncio.shield(self.clear_conversation_active_run(conversation_uid, run_id))
            raise

        async def _runner() -> None:
            final_status = "done"
            saw_done = False
            saw_error = False
            seq_fallback = 0
            resolved_conv_uid = conversation_uid or ""

            async def _cancel_check() -> bool:
                return await self.is_cancelled(run_id)

            async def _clear_all_active_locks() -> None:
                cids = {cid for cid in (resolved_conv_uid, conversation_uid or "") if cid}
                for cid in cids:
                    with contextlib.suppress(Exception):
                        await self.clear_conversation_active_run(cid, run_id)

            try:
                async for raw_frame in runner_factory(_cancel_check):
                    parsed = parse_raw_sse_frame(raw_frame)
                    if not parsed:
                        continue
                    ev_name, data = parsed
                    conv_from_ev = _extract_conversation_uid(ev_name, data)
                    if conv_from_ev:
                        resolved_conv_uid = conv_from_ev
                    if "seq" not in data or not data["seq"]:
                        seq_fallback += 1
                        data["seq"] = seq_fallback
                    else:
                        seq_fallback = max(seq_fallback, int(data["seq"]))
                    if ev_name == "done":
                        saw_done = True
                        finish_val = data.get("finishReason") or data.get("finish_reason")
                        if finish_val == "cancelled":
                            final_status = "cancelled"
                        # 发布终态帧前抢先释放全部关联会话活跃锁，消除紧邻追问的毫秒级 409 竞态
                        await _clear_all_active_locks()
                    elif ev_name == "error":
                        saw_error = True
                        final_status = "error"
                        await _clear_all_active_locks()
                    await self.publish_frame(run_id, ev_name, data)
            except asyncio.CancelledError:
                final_status = "cancelled"
                raise
            except Exception as exc:
                logger.exception("后台运行任务异常 run_id=%s", run_id)
                final_status = "error"
                saw_error = True
                # 异常路径发终态帧前先释放活跃锁，消除紧邻追问的 409 竞态
                await _clear_all_active_locks()
                seq_fallback += 1
                await self.publish_frame(
                    run_id,
                    "error",
                    {
                        "seq": seq_fallback,
                        "runId": run_id,
                        "errorCode": "RUN_CRASHED",
                        "message": f"后台推理异常中断: {type(exc).__name__}",
                        "retryable": True,
                    },
                )
            finally:
                try:
                    async def _cleanup() -> None:
                        nonlocal seq_fallback
                        if not saw_done and not saw_error:
                            await _clear_all_active_locks()
                            seq_fallback += 1
                            fallback_reason = "cancelled" if final_status == "cancelled" else "stop"
                            await self.publish_frame(
                                run_id,
                                "done",
                                {
                                    "seq": seq_fallback,
                                    "runId": run_id,
                                    "finishReason": fallback_reason,
                                    "conversationUid": resolved_conv_uid,
                                    "usage": {},
                                },
                            )
                        await self.finish_run(run_id, status=final_status)
                        if conversation_uid and conversation_uid != resolved_conv_uid:
                            await self.clear_conversation_active_run(conversation_uid, run_id)

                    with contextlib.suppress(Exception):
                        await asyncio.shield(_cleanup())
                finally:
                    self._tasks.pop(run_id, None)

        task = asyncio.create_task(_runner(), name=f"ai-run-{run_id[:8]}")
        self._tasks[run_id] = task
        return run_id

    async def subscribe_raw(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
    ) -> AsyncGenerator[str, None]:
        """按 `after_seq` 历史回放并实时接续 SSE 原始字符串帧（Redis `XREAD BLOCK` + 内存降级）。"""
        sub_redis = self._get_sub_redis()
        if sub_redis is not None and run_id not in self._mem_runs:
            skey = self._k_events(run_id)
            last_stream_id = "0-0"
            last_seq = int(after_seq)
            terminal_seen = False
            deadline = time.monotonic() + float(self._ttl())

            try:
                history_entries = await sub_redis.xrange(skey, "-", "+")
            except Exception as exc:
                logger.warning("Redis 读取初始历史帧失败 run_id=%s: %s", run_id, type(exc).__name__)
                # Redis 通信异常不可误判为 404 RunNotFoundError，安全结束以便上层触发可重试续流
                return

            if not history_entries:
                # 仅在 Redis 明确返回空元数据（而非网络异常）时才判定为 RunNotFoundError
                try:
                    raw_meta = _decode_mapping(await sub_redis.hgetall(self._k_meta(run_id)))
                except Exception as exc:
                    logger.warning("Redis 查询运行元信息失败 run_id=%s: %s", run_id, type(exc).__name__)
                    return
                if not raw_meta:
                    raise RunNotFoundError(run_id)
            for entry_id, raw_fields in history_entries:
                last_stream_id = _decode_str(entry_id)
                fields = _decode_mapping(raw_fields)
                seq = int(fields.get("seq") or 0)
                ev_name = str(fields.get("event") or "message")
                try:
                    data = json.loads(str(fields.get("data") or "{}"))
                except json.JSONDecodeError:
                    data = {}
                if seq > last_seq:
                    last_seq = seq
                    yield format_raw_sse_frame(ev_name, data)
                if ev_name in _TERMINAL_EVENTS:
                    terminal_seen = True

            while not terminal_seen and time.monotonic() < deadline:
                cur_meta: dict[str, Any] | None = None
                meta_checked = False
                try:
                    resp = await sub_redis.xread({skey: last_stream_id}, count=100, block=self._xread_block_ms)
                except (TimeoutError, ConnectionError, OSError):
                    resp = None
                except Exception as exc:
                    if "TimeoutError" in type(exc).__name__:
                        resp = None
                    else:
                        logger.warning("Redis 订阅异常中断 run_id=%s: %s", run_id, type(exc).__name__)
                        break
                if resp:
                    for _, items in resp:
                        for entry_id, raw_fields in items:
                            last_stream_id = _decode_str(entry_id)
                            fields = _decode_mapping(raw_fields)
                            seq = int(fields.get("seq") or 0)
                            ev_name = str(fields.get("event") or "message")
                            try:
                                data = json.loads(str(fields.get("data") or "{}"))
                            except json.JSONDecodeError:
                                data = {}
                            if seq > last_seq:
                                last_seq = seq
                                yield format_raw_sse_frame(ev_name, data)
                            if ev_name in _TERMINAL_EVENTS:
                                terminal_seen = True
                    continue

                try:
                    cur_meta = await self.get_run_meta(run_id)
                    meta_checked = True
                except Exception:
                    meta_checked = False

                if meta_checked and (cur_meta is None or cur_meta.get("status") != "running"):
                    # Run 已结束或元数据过期：排空剩余尾帧并安全退出订阅
                    try:
                        tail_entries = await sub_redis.xrange(skey, f"({last_stream_id}", "+")
                    except Exception:
                        tail_entries = []
                    for entry_id, raw_fields in tail_entries:
                        last_stream_id = _decode_str(entry_id)
                        fields = _decode_mapping(raw_fields)
                        seq = int(fields.get("seq") or 0)
                        ev_name = str(fields.get("event") or "message")
                        try:
                            data = json.loads(str(fields.get("data") or "{}"))
                        except json.JSONDecodeError:
                            data = {}
                        if seq > last_seq:
                            last_seq = seq
                            yield format_raw_sse_frame(ev_name, data)
                    break
                yield ": ping\n\n"
            return

        # 进程内内存降级订阅
        st = self._mem_runs.get(run_id)
        if st is None:
            raise RunNotFoundError(run_id)

        last_seq = int(after_seq)
        eff_wait = self._wait_for_fn or asyncio.wait_for
        deadline = time.monotonic() + float(self._ttl())
        while time.monotonic() < deadline:
            batch: list[tuple[int, str, dict[str, Any]]] = []
            is_running = True
            timed_out = False
            async with st.notify:
                batch = [item for item in st.events if item[0] > last_seq]
                is_running = st.meta.get("status") == "running"
                if not batch and is_running:
                    try:
                        await eff_wait(st.notify.wait(), timeout=self._memory_ping_interval)
                    except TimeoutError:
                        timed_out = True
                    if not timed_out:
                        batch = [item for item in st.events if item[0] > last_seq]
                        is_running = st.meta.get("status") == "running"

            if timed_out:
                yield ": ping\n\n"
                continue

            terminal_seen = False
            for seq, ev_name, data in batch:
                if seq > last_seq:
                    last_seq = seq
                    yield format_raw_sse_frame(ev_name, data)
                if ev_name in _TERMINAL_EVENTS:
                    terminal_seen = True
            if terminal_seen or (not is_running and not any(item[0] > last_seq for item in st.events)):
                break
