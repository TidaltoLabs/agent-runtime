"""协议无关 RedisRawStreamBroker、BackgroundTaskPool 与安全对象路径工具单元测试。"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from datetime import datetime, timezone
from typing import Any

import pytest

from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    BackgroundTaskPool,
    RedisRawStreamBroker,
    RunBusyError,
    RunNotFoundError,
    build_scoped_object_key,
    format_raw_sse_frame,
    parse_raw_sse_frame,
    validate_object_key,
)


class _StatefulFakeRedis:
    """完整的内存假 Redis 客户端，用于模拟生产 Redis Streams + Lua 原子锁。"""

    def __init__(self, *, use_eval: bool = True) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self._use_eval = use_eval
        self._id_seq = 0
        self.xread_calls = 0

    def __getattr__(self, name: str) -> Any:
        if name == "eval" and not self._use_eval:
            raise AttributeError(name)
        raise AttributeError(name)

    async def hset(self, key: str, mapping: dict[str, str]) -> int:
        bucket = self.hashes.setdefault(key, {})
        bucket.update({str(k): str(v) for k, v in mapping.items()})
        return len(mapping)

    async def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    async def expire(self, _key: str, _ttl: int) -> bool:
        return True

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        _ = ex
        self.kv[key] = str(value)
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def delete(self, key: str) -> int:
        return 1 if self.kv.pop(key, None) is not None else 0

    async def eval(self, _script: str, _numkeys: int, key: str, run_id: str) -> int:
        raw = self.kv.get(key)
        if not raw:
            return 0
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and parsed.get("runId") == run_id:
            self.kv.pop(key, None)
            return 1
        return 0

    async def xadd(
        self,
        key: str,
        fields: dict[str, str],
        *,
        maxlen: int = 5000,
        approximate: bool = True,
    ) -> str:
        _ = (maxlen, approximate)
        self._id_seq += 1
        eid = f"{self._id_seq}-0"
        self.streams.setdefault(key, []).append((eid, {str(k): str(v) for k, v in fields.items()}))
        return eid

    async def xrange(self, key: str, start: str, _end: str) -> list[tuple[str, dict[str, str]]]:
        entries = self.streams.get(key, [])
        if start == "-":
            return list(entries)
        after = start.lstrip("(")
        out: list[tuple[str, dict[str, str]]] = []
        seen = after == "0-0"
        for eid, f in entries:
            if seen:
                out.append((eid, f))
            elif eid == after:
                seen = True
        return out

    async def xread(
        self,
        streams: dict[str, str],
        *,
        count: int = 100,
        block: int = 1500,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        _ = (count, block)
        self.xread_calls += 1
        out: list[tuple[str, list[tuple[str, dict[str, str]]]]] = []
        for skey, last_id in streams.items():
            items = await self.xrange(skey, f"({last_id}", "+")
            if items:
                out.append((skey, items))
        if not out:
            await asyncio.sleep(0.01)
        return out


async def test_raw_sse_frame_roundtrip_and_invalid_inputs() -> None:
    assert parse_raw_sse_frame("") is None
    assert parse_raw_sse_frame("event: only_event\n\n") is None
    parsed_bad = parse_raw_sse_frame("event: custom\ndata: {bad-json\n\n")
    assert parsed_bad == ("custom", {"raw": "{bad-json"})
    raw = format_raw_sse_frame("answer_delta", {"seq": 3, "delta": "你好"})
    assert "id: 3\n" in raw
    assert parse_raw_sse_frame(raw) == ("answer_delta", {"seq": 3, "delta": "你好"})


async def test_raw_broker_memory_replay_crash_cancel_and_ping_no_deadlock() -> None:
    broker = RedisRawStreamBroker(key_prefix="ai:", ttl_provider=lambda: 120)
    gate = asyncio.Event()

    async def _stream(_cancel_check: Callable[[], Awaitable[bool]]) -> AsyncIterator[str]:
        yield 'event: run_start\ndata: {"seq":1,"run_id":"r-1","conversation_id":"c-1","mode":"data"}\n\n'
        yield 'event: thinking_delta\ndata: {"seq":2,"delta":"思考"}\n\n'
        await gate.wait()
        yield 'event: answer_delta\ndata: {"seq":3,"delta":"结果"}\n\n'
        yield 'event: done\ndata: {"seq":4,"finish_reason":"stop"}\n\n'

    await broker.start_background_run(
        run_id="r-1",
        user_id=10,
        mode="data",
        user_message="测试",
        conversation_uid="c-1",
        runner_factory=_stream,
    )
    await asyncio.sleep(0.05)

    active = await broker.get_conversation_active_run("c-1", 10)
    assert active is not None and active["runId"] == "r-1"
    assert await broker.get_conversation_active_run("c-1", 99) is None

    with pytest.raises(RunBusyError):
        await broker.start_background_run(
            run_id="r-2",
            user_id=10,
            mode="data",
            user_message="冲突",
            conversation_uid="c-1",
            runner_factory=_stream,
        )

    collected: list[tuple[str, dict[str, Any]]] = []

    async def _reader() -> None:
        async for raw in broker.subscribe_raw("r-1", after_seq=1):
            parsed = parse_raw_sse_frame(raw)
            if parsed is not None:
                collected.append(parsed)

    rtask = asyncio.create_task(_reader())
    await asyncio.sleep(0.05)
    assert [d["seq"] for _, d in collected] == [2]
    gate.set()
    await rtask
    assert [ev for ev, _ in collected] == ["thinking_delta", "answer_delta", "done"]
    assert [d["seq"] for _, d in collected] == [2, 3, 4]
    assert await broker.get_conversation_active_run("c-1", 10) is None

    # 覆盖后台异常崩溃自动补充 error 终态（符合 agent-protocol 规范）
    async def _crashing_stream(_cancel_check: Callable[[], Awaitable[bool]]) -> AsyncIterator[str]:
        yield 'event: run_started\ndata: {"seq":1,"runId":"r-err","conversationUid":"c-err","mode":"data"}\n\n'
        raise RuntimeError("boom")

    await broker.start_background_run(
        run_id="r-err",
        user_id=10,
        mode="data",
        user_message="异常",
        conversation_uid="c-err",
        runner_factory=_crashing_stream,
    )
    await asyncio.sleep(0.05)
    err_frames = [
        p
        async for raw in broker.subscribe_raw("r-err")
        if (p := parse_raw_sse_frame(raw)) is not None
    ]
    assert [ev for ev, _ in err_frames] == ["run_started", "error"]
    assert err_frames[1][1]["errorCode"] == "RUN_CRASHED"
    assert await broker.get_conversation_active_run("c-err", 10) is None

    # 覆盖未知 run 报错与取消隔离校验
    with pytest.raises(RunNotFoundError):
        async for _ in broker.subscribe_raw("missing-run"):
            pass
    await broker.register_run(
        run_id="r-sec",
        user_id=101,
        mode="data",
        user_message="隐私",
        conversation_uid="c-sec",
    )
    with pytest.raises(RunNotFoundError):
        await broker.request_cancel("r-sec", 202)
    res = await broker.request_cancel("r-sec", 101)
    assert res == {"runId": "r-sec", "cancelled": True}
    assert await broker.is_cancelled("r-sec") is True

    # 模拟 wait_for 超时发出 : ping 时未持有 Condition 锁，生产者 publish_frame 不会死锁
    async def _fake_wait_for(coro: Coroutine[Any, Any, Any], **_kwargs: Any) -> Any:
        coro.close()
        raise TimeoutError()

    ping_broker = RedisRawStreamBroker(wait_for_fn=_fake_wait_for)
    await ping_broker.register_run(
        run_id="r-ping",
        user_id=10,
        mode="data",
        user_message="ping",
        conversation_uid="c-ping",
    )
    async with contextlib.aclosing(ping_broker.subscribe_raw("r-ping")) as sub:
        ping_frame = await anext(sub)
        assert ping_frame == ": ping\n\n"
        await ping_broker.publish_frame("r-ping", "done", {"seq": 1, "finish_reason": "stop"})
        await ping_broker.finish_run("r-ping", status="done")
        done_frame = await anext(sub)
        assert '"seq": 1' in done_frame.replace('"seq":1', '"seq": 1')

    # 触发内存过期淘汰分支与 shutdown 取消存活运行协程
    broker._mem_runs["r-sec"].created_at = 0.0
    broker._mem_conv_active["c-sec"]["startedAt"] = 0
    await broker.start_background_run(
        run_id="r-live",
        user_id=10,
        mode="data",
        user_message="live",
        conversation_uid="c-live",
        runner_factory=_stream,
    )
    await asyncio.sleep(0.02)
    await broker.shutdown()
    assert await broker.get_conversation_active_run("c-live", 10) is None


async def test_raw_broker_full_redis_lifecycle_and_xread_resilience() -> None:
    fake_redis = _StatefulFakeRedis(use_eval=True)
    broker = RedisRawStreamBroker(
        redis_provider=lambda: fake_redis,
        sub_redis_provider=lambda: fake_redis,
        key_prefix="ai:",
    )
    gate = asyncio.Event()

    async def _redis_stream(cancel_check: Callable[[], Awaitable[bool]]) -> AsyncIterator[str]:
        assert await cancel_check() is False
        yield 'event: run_started\ndata: {"seq":1,"runId":"r-red-1","conversationUid":"c-red-1","mode":"ops"}\n\n'
        await gate.wait()
        yield 'event: content_delta\ndata: {"seq":2,"delta":"线上就绪"}\n\n'
        yield 'event: done\ndata: {"seq":3,"finishReason":"stop"}\n\n'

    await broker.start_background_run(
        run_id="r-red-1",
        user_id=20,
        mode="ops",
        user_message="巡检",
        conversation_uid="",
        runner_factory=_redis_stream,
    )
    await asyncio.sleep(0.05)

    # 通过 run_started 动态绑定的 conversationUid 应能被查到活跃锁
    active = await broker.get_conversation_active_run("c-red-1", 20)
    assert active is not None and active["runId"] == "r-red-1"

    collected: list[tuple[str, dict[str, Any]]] = []

    async def _sub() -> None:
        async for raw in broker.subscribe_raw("r-red-1", after_seq=0):
            parsed = parse_raw_sse_frame(raw)
            if parsed is not None:
                collected.append(parsed)

    sub_task = asyncio.create_task(_sub())
    await asyncio.sleep(0.05)
    gate.set()
    await sub_task

    assert [ev for ev, _ in collected] == ["run_started", "content_delta", "done"]
    assert await broker.get_conversation_active_run("c-red-1", 20) is None

    # 覆盖 run_started + finishReason="cancelled" + 历史 run_start 兼容场景
    gate_cancel = asyncio.Event()

    async def _cancelled_stream(_cancel_check: Callable[[], Awaitable[bool]]) -> AsyncIterator[str]:
        yield 'event: run_started\ndata: {"seq":1,"runId":"r-red-c","conversationUid":"c-red-c","mode":"data"}\n\n'
        await gate_cancel.wait()
        yield 'event: done\ndata: {"seq":2,"finishReason":"cancelled"}\n\n'

    await broker.start_background_run(
        run_id="r-red-c",
        user_id=21,
        mode="data",
        user_message="取消",
        conversation_uid="",
        runner_factory=_cancelled_stream,
    )
    await asyncio.sleep(0.03)
    assert (await broker.get_conversation_active_run("c-red-c", 21)) is not None
    gate_cancel.set()
    await asyncio.sleep(0.05)
    meta_c = await broker.get_run_meta("r-red-c")
    assert meta_c is not None and meta_c.get("status") == "cancelled"
    assert await broker.get_conversation_active_run("c-red-c", 21) is None

    # 模拟不带 eval 的简单 Redis 客户端 + request_cancel + 非 Lua clear
    simple_redis = _StatefulFakeRedis(use_eval=False)
    simple_broker = RedisRawStreamBroker(redis_provider=lambda: simple_redis, key_prefix="ai:")
    await simple_broker.register_run(
        run_id="r-simple",
        user_id=30,
        mode="data",
        user_message="simple",
        conversation_uid="c-simple",
    )
    await simple_broker.request_cancel("r-simple", 30)
    assert await simple_broker.is_cancelled("r-simple") is True
    await simple_broker.finish_run("r-simple", status="cancelled")
    assert await simple_broker.get_conversation_active_run("c-simple", 30) is None

    # 验证 Redis XREAD 超时与 TTL 过期安全退出（含坏 JSON 容错）
    xread_calls = 0

    class _ExpiringRedis:
        def __init__(self) -> None:
            self.meta_calls = 0

        async def hgetall(self, _key: str) -> dict[str, str]:
            self.meta_calls += 1
            if self.meta_calls == 1:
                return {"run_id": "r-ttl", "user_id": "10", "mode": "data", "status": "running"}
            return {}

        async def xrange(self, _key: str, start: str, _end: str) -> list[tuple[str, dict[str, str]]]:
            if start == "-":
                return [("1-0", {"seq": "1", "event": "run_start", "data": '{"seq":1}'})]
            return [("2-0", {"seq": "2", "event": "done", "data": "{bad-json"})]

        async def xread(self, *_args: Any, **_kwargs: Any) -> list[Any]:
            nonlocal xread_calls
            xread_calls += 1
            if xread_calls == 1:
                raise TimeoutError("socket timeout")
            return []

    expiring_redis = _ExpiringRedis()
    expiring_broker = RedisRawStreamBroker(redis_provider=lambda: expiring_redis)
    frames = [raw async for raw in expiring_broker.subscribe_raw("r-ttl")]
    assert ": ping\n\n" in frames
    parsed = [p for raw in frames if (p := parse_raw_sse_frame(raw)) is not None]
    assert parsed == [("run_start", {"seq": 1}), ("done", {})]


async def test_background_task_pool_and_scoped_object_key() -> None:
    pool = BackgroundTaskPool(max_concurrency=2, name_prefix="unit")
    running_now = 0
    max_seen = 0
    shut_flags: list[bool] = []
    started = asyncio.Event()

    async def _worker(hold: bool = False) -> None:
        nonlocal running_now, max_seen
        async with pool.semaphore:
            running_now += 1
            max_seen = max(max_seen, running_now)
            try:
                if hold:
                    started.set()
                    await asyncio.sleep(10)
                else:
                    await asyncio.sleep(0.02)
            except asyncio.CancelledError:
                shut_flags.append(pool.is_shutting_down)
                raise
            finally:
                running_now -= 1

    t1 = pool.spawn("t1", _worker())
    t2 = pool.spawn("t2", _worker())
    t3 = pool.spawn("t3", _worker())
    await asyncio.gather(t1, t2, t3)
    assert max_seen <= 2
    assert pool.active_count == 0

    pool.spawn("t-hold", _worker(hold=True))
    await started.wait()
    assert pool.has_task("t-hold") is True
    assert pool.abort("missing") is False
    await pool.shutdown()
    assert shut_flags == [True]
    assert pool.has_task("t-hold") is False
    assert pool.is_shutting_down is False

    # 覆盖主动 abort() 不设置 is_shutting_down
    started.clear()
    pool.spawn("t-abort", _worker(hold=True))
    await started.wait()
    assert pool.abort("t-abort") is True
    await asyncio.sleep(0.02)
    assert shut_flags[-1] is False

    ts = datetime(2026, 12, 11, tzinfo=timezone.utc)
    key = build_scoped_object_key(owner_id=42, artifact_uid="tsk_abc123", ext="xlsx", prefix="ai-exports", now=ts)
    assert key == "ai-exports/2026/12/42/tsk_abc123.xlsx"
    assert validate_object_key(f"/{key}") == key

    with pytest.raises(ArtifactSecurityError):
        validate_object_key("ai-exports/../secret.xlsx")
    with pytest.raises(ArtifactSecurityError):
        build_scoped_object_key(owner_id="..", artifact_uid="tsk_1", ext="xlsx")
    with pytest.raises(ArtifactSecurityError):
        build_scoped_object_key(owner_id=1, artifact_uid="tsk_1", ext="exe!")
