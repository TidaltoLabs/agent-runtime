"""RunStreamBroker（InMemoryRunBroker & RedisStreamBroker）离线单测。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest
from tidaltolabs.agent_protocol import (
    ContentDeltaPayload,
    DonePayload,
    RunStartedPayload,
    SseEventFrame,
)

from tidaltolabs.agent_runtime import (
    InMemoryRunBroker,
    RedisStreamBroker,
    RunBusyError,
    RunNotFoundError,
)


class _FakeAsyncRedis:
    """轻量异步 Redis 客户端替身，覆盖 Streams/Hash/String/Lua 核心命令。"""

    def __init__(self) -> None:
        self.strings: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.ttls: dict[str, int] = {}
        self._seq_counter = 0

    async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
        if nx and key in self.strings:
            return False
        self.strings[key] = value
        if ex is not None:
            self.ttls[key] = ex
        return True

    async def get(self, key: str) -> str | None:
        return self.strings.get(key)

    async def hset(self, key: str, *, mapping: dict[str, str]) -> int:
        bucket = self.hashes.setdefault(key, {})
        bucket.update(mapping)
        return len(mapping)

    async def hincrby(self, key: str, field: str, increment: int = 1) -> int:
        bucket = self.hashes.setdefault(key, {})
        cur = int(bucket.get(field, "0")) + increment
        bucket[field] = str(cur)
        return cur

    async def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    async def xadd(self, key: str, fields: dict[str, str]) -> str:
        self._seq_counter += 1
        entry_id = f"{self._seq_counter}-0"
        self.streams.setdefault(key, []).append((entry_id, dict(fields)))
        return entry_id

    async def xrange(self, key: str, *, min: str = "-", max: str = "+") -> list[tuple[str, dict[str, str]]]:
        items = self.streams.get(key, [])
        if min == "-":
            return list(items)
        exclusive = min.startswith("(")
        anchor = min[1:] if exclusive else min
        anchor_num = int(anchor.split("-")[0])
        res: list[tuple[str, dict[str, str]]] = []
        for eid, fields in items:
            cur_num = int(eid.split("-")[0])
            if (cur_num > anchor_num) if exclusive else (cur_num >= anchor_num):
                res.append((eid, fields))
        return res

    async def expire(self, key: str, ttl: int) -> bool:
        self.ttls[key] = ttl
        return True

    async def eval(self, script: str, numkeys: int, *args: Any) -> int:
        _ = (script, numkeys)
        key, expected = str(args[0]), str(args[1])
        if self.strings.get(key) == expected:
            self.strings.pop(key, None)
            return 1
        return 0


async def test_inmemory_broker_stream_resumption_and_busy_lock() -> None:
    """验证 InMemoryRunBroker 实时订阅、afterSeq 断线重连回放、防并发锁及异常处理。"""
    broker = InMemoryRunBroker()
    gate = asyncio.Event()

    async def runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=run_id, conversation_uid="c1", mode="default"),
        )
        yield SseEventFrame(event="content_delta", seq=2, payload=ContentDeltaPayload(seq=2, delta="part1 "))
        await gate.wait()
        yield SseEventFrame(event="content_delta", seq=3, payload=ContentDeltaPayload(seq=3, delta="part2"))
        yield SseEventFrame(event="done", seq=4, payload=DonePayload(seq=4, finish_reason="stop"))

    run_id = await broker.start_run(conversation_uid="c1", user_id=101, runner_factory=runner)
    assert await broker.get_active_run_id("c1") == run_id

    # 同一会话并发启动必须抛 RunBusyError
    with pytest.raises(RunBusyError):
        await broker.start_run(conversation_uid="c1", user_id=101, runner_factory=runner)

    first_two: list[SseEventFrame] = []

    async def _collect_all() -> list[SseEventFrame]:
        out: list[SseEventFrame] = []
        async for f in broker.subscribe(run_id, after_seq=0):
            out.append(f)
            if f.seq == 2:
                first_two.append(f)
                gate.set()
        return out

    all_frames = await _collect_all()
    assert [f.seq for f in all_frames] == [1, 2, 3, 4]
    assert len(first_two) == 1

    # 模拟前端页面刷新，携带 after_seq=2 断点续流回放剩余帧
    resumed = [f async for f in broker.subscribe(run_id, after_seq=2)]
    assert [(f.event, f.seq) for f in resumed] == [("content_delta", 3), ("done", 4)]

    meta = await broker.get_meta(run_id)
    assert meta is not None and meta.status == "completed"
    assert await broker.get_active_run_id("c1") is None

    with pytest.raises(RunNotFoundError):
        async for _ in broker.subscribe("missing_run"):
            pass


async def test_inmemory_broker_cancel_and_shutdown() -> None:
    """验证 InMemoryRunBroker 显式取消与优雅停机中断标记。"""
    broker = InMemoryRunBroker()
    started = asyncio.Event()

    async def hanging(run_id: str) -> AsyncIterator[SseEventFrame]:
        _ = run_id
        started.set()
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="working"))
        await asyncio.sleep(10)

    rid = await broker.start_run(conversation_uid="c_cancel", user_id="u1", runner_factory=hanging)
    await started.wait()
    await asyncio.sleep(0.01)
    assert await broker.cancel_run(rid) is True
    frames = [f async for f in broker.subscribe(rid, after_seq=0)]
    assert frames[-1].event in {"error", "done"}
    meta = await broker.get_meta(rid)
    assert meta is not None and meta.status == "cancelled"

    started2 = asyncio.Event()

    async def hanging2(run_id: str) -> AsyncIterator[SseEventFrame]:
        _ = run_id
        started2.set()
        await asyncio.sleep(10)
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid2 = await broker.start_run(conversation_uid="c_shut", user_id="u2", runner_factory=hanging2)
    await started2.wait()
    await broker.shutdown(grace_seconds=0.1)
    meta2 = await broker.get_meta(rid2)
    assert meta2 is not None and meta2.status in {"cancelled", "interrupted"}


async def test_redis_stream_broker_resumption_cancel_and_fallback() -> None:
    """验证 RedisStreamBroker（Mock Redis 客户端）跨订阅者续流、Lua 解锁与无 Redis 自动降级。"""
    fake = _FakeAsyncRedis()
    broker = RedisStreamBroker(redis_client=fake, poll_interval_seconds=0.01)
    assert broker.is_using_fallback is False

    gate = asyncio.Event()

    async def runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=run_id, conversation_uid="rc1", mode="default"),
        )
        yield SseEventFrame(event="content_delta", seq=2, payload=ContentDeltaPayload(seq=2, delta="alpha "))
        await gate.wait()
        yield SseEventFrame(event="content_delta", seq=3, payload=ContentDeltaPayload(seq=3, delta="beta"))
        yield SseEventFrame(event="done", seq=4, payload=DonePayload(seq=4, finish_reason="stop"))

    rid = await broker.start_run(conversation_uid="rc1", user_id="42", runner_factory=runner)
    assert await broker.get_active_run_id("rc1") == rid

    with pytest.raises(RunBusyError):
        await broker.start_run(conversation_uid="rc1", user_id="42", runner_factory=runner)

    async def _sub_with_gate() -> list[SseEventFrame]:
        res: list[SseEventFrame] = []
        async for f in broker.subscribe(rid, after_seq=0):
            res.append(f)
            if f.seq == 2:
                gate.set()
        return res

    collected = await _sub_with_gate()
    assert [f.seq for f in collected] == [1, 2, 3, 4]
    assert await broker.get_active_run_id("rc1") is None

    # 模拟第二个 Worker 使用 afterSeq=1 断点回放
    replay = [f async for f in broker.subscribe(rid, after_seq=1)]
    assert [f.seq for f in replay] == [2, 3, 4]

    started_c = asyncio.Event()

    async def slow_runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        _ = run_id
        started_c.set()
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="x"))
        await asyncio.sleep(5)

    rid_c = await broker.start_run(conversation_uid="rc2", user_id="42", runner_factory=slow_runner)
    await started_c.wait()
    await asyncio.sleep(0.01)
    assert await broker.cancel_run(rid_c) is True
    assert await broker.is_cancelled(rid_c) is True

    # 测试无 Redis 凭据时自动降级到 InMemoryRunBroker
    fallback_broker = RedisStreamBroker(auto_fallback=True)
    assert fallback_broker.is_using_fallback is True

    async def ok_runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        _ = run_id
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="mem-ok"))

    fb_rid = await fallback_broker.start_run(conversation_uid="fb1", user_id="u", runner_factory=ok_runner)
    fb_frames = [f async for f in fallback_broker.subscribe(fb_rid, after_seq=0)]
    assert [f.event for f in fb_frames] == ["content_delta", "done"]


async def test_v03_subscribe_sse_heartbeat_xread_and_deferred_conv_uid() -> None:
    """验证 subscribe_sse 心跳保活、XREAD BLOCK 独立订阅客户端与延迟 conversation_uid 绑定。"""

    class _XreadFakeRedis(_FakeAsyncRedis):
        def __init__(self) -> None:
            super().__init__()
            self.xread_calls = 0

        async def xread(
            self,
            streams: dict[str, str],
            *,
            count: int = 100,
            block: int = 5000,
        ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
            _ = (count, block)
            self.xread_calls += 1
            key, min_id = next(iter(streams.items()))
            items = self.streams.get(key, [])
            cur_num = 0 if min_id == "0-0" else int(min_id.split("-")[0])
            matched = [(eid, fds) for eid, fds in items if int(eid.split("-")[0]) > cur_num]
            if not matched:
                await asyncio.sleep(0.01)
                return []
            return [(key, matched)]

    pub_redis = _XreadFakeRedis()
    sub_redis = pub_redis
    broker = RedisStreamBroker(
        redis_provider=lambda: pub_redis,
        sub_redis_provider=lambda: sub_redis,
        xread_block_ms=50,
        heartbeat_interval_seconds=0.02,
    )

    gate = asyncio.Event()

    async def deferred_runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=run_id, conversation_uid="conv_lazy", mode="default"),
        )
        await gate.wait()
        # 校验在活跃期间锁确实已按 run_started 绑定
        assert await broker.get_active_run_id("conv_lazy") == run_id
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    rid = await broker.start_run(conversation_uid="", user_id="u9", runner_factory=deferred_runner)

    async def _unlock_later() -> None:
        await asyncio.sleep(0.05)
        gate.set()

    unlocker = asyncio.create_task(_unlock_later())
    chunks = [c async for c in broker.subscribe_sse(rid, after_seq=0, heartbeat_interval_seconds=0.015)]
    await unlocker
    assert any(c == ": ping\n\n" for c in chunks)
    assert any("event: done" in c for c in chunks)
    assert pub_redis.xread_calls >= 1
    assert await broker.get_active_run_id("conv_lazy") is None
