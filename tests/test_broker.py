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
    RedisBrokerConfig,
    RedisBrokerConnection,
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
        if "HINCRBY" in script:
            raise NotImplementedError("模拟不支持发布 Lua 的极简 FakeRedis")
        if "EXISTS" in script and "HSET" in script:
            meta_key = str(args[0])
            if meta_key in self.hashes:
                return 0
            argv = args[numkeys:]
            self.hashes[meta_key] = {str(argv[i]): str(argv[i + 1]) for i in range(1, len(argv), 2)}
            return 1
        if "EXPIRE" in script and "GET" in script:
            key, expected, ttl = str(args[0]), str(args[1]), int(args[2])
            if self.strings.get(key) == expected:
                self.ttls[key] = ttl
                return 1
            return 0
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
        await asyncio.wait_for(gate.wait(), timeout=5.0)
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
    await asyncio.wait_for(started.wait(), timeout=5.0)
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
    await asyncio.wait_for(started2.wait(), timeout=5.0)
    await broker.shutdown(grace_seconds=0.1)
    meta2 = await broker.get_meta(rid2)
    assert meta2 is not None and meta2.status in {"cancelled", "interrupted"}


async def test_redis_stream_broker_resumption_cancel_and_fallback() -> None:
    """验证 RedisStreamBroker（Mock Redis 客户端）跨订阅者续流、Lua 解锁与无 Redis 自动降级。"""
    fake = _FakeAsyncRedis()
    broker = RedisStreamBroker(
        RedisBrokerConnection(redis_client=fake), config=RedisBrokerConfig(poll_interval_seconds=0.01)
    )
    assert broker.is_using_fallback is False

    gate = asyncio.Event()

    async def runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=run_id, conversation_uid="rc1", mode="default"),
        )
        yield SseEventFrame(event="content_delta", seq=2, payload=ContentDeltaPayload(seq=2, delta="alpha "))
        await asyncio.wait_for(gate.wait(), timeout=5.0)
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
    await asyncio.wait_for(started_c.wait(), timeout=5.0)
    await asyncio.sleep(0.01)
    assert await broker.cancel_run(rid_c) is True
    assert await broker.is_cancelled(rid_c) is True

    # 测试无 Redis 凭据时自动降级到 InMemoryRunBroker
    fallback_broker = RedisStreamBroker(config=RedisBrokerConfig(auto_fallback=True))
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
        RedisBrokerConnection(redis_provider=lambda: pub_redis, sub_redis_provider=lambda: sub_redis),
        config=RedisBrokerConfig(xread_block_ms=50, heartbeat_interval_seconds=0.02),
    )

    gate = asyncio.Event()

    async def deferred_runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=run_id, conversation_uid="conv_lazy", mode="default"),
        )
        await asyncio.wait_for(gate.wait(), timeout=5.0)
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


async def test_m21_lazy_provider_no_lockin_metadata_ttl_and_owner_cancel() -> None:
    """验证 M21：延迟生效不锁死、瞬态恢复、metadata/ttl_provider 与 RunAccessError(403)。"""
    from tidaltolabs.agent_runtime import InMemoryRunBroker, RunAccessError

    class _TrackedFakeRedis(_FakeAsyncRedis):
        def __init__(self) -> None:
            super().__init__()
            self.ttls: dict[str, int] = {}
            self.fail_next_set = False

        async def expire(self, key: str, ttl: int) -> bool:
            self.ttls[key] = ttl
            return await super().expire(key, ttl)

        async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
            if self.fail_next_set:
                self.fail_next_set = False
                raise ConnectionError("transient redis drop")
            return await super().set(key, value, nx=nx, ex=ex)

    state_box: dict[str, Any] = {"redis": None, "ttl": 777}
    fake_redis = _TrackedFakeRedis()

    async def async_provider() -> Any:
        return state_box["redis"]

    broker = RedisStreamBroker(
        RedisBrokerConnection(redis_provider=async_provider, sub_redis_provider=async_provider),
        config=RedisBrokerConfig(ttl_provider=lambda: int(state_box["ttl"]), auto_fallback=True),
    )
    # 构造期绝不急切求值锁死降级态
    assert broker.is_using_fallback is False

    # 1. 导入期暂未初始化 Redis -> 临时降级内存；随后 Redis 就绪，已起飞 run 不断流，新 run 自动切回 Redis
    async def runner_mem(run_id: str) -> AsyncIterator[SseEventFrame]:
        _ = run_id
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="mem"))

    rid_mem = await broker.start_run(
        conversation_uid="conv_fb_1",
        user_id="u1",
        runner_factory=runner_mem,
        metadata={"mode": "data", "origin": "import-time"},
    )
    assert broker.is_using_fallback is True
    mem_meta = await broker.get_meta(rid_mem)
    assert mem_meta is not None and mem_meta.metadata == {"mode": "data", "origin": "import-time"}

    # Redis 初始化上线
    state_box["redis"] = fake_redis
    # 旧半途降级 run 依然能正常订阅完结（不丢失）
    mem_frames = [f async for f in broker.subscribe(rid_mem)]
    assert [f.event for f in mem_frames] == ["content_delta", "done"]

    # 新 run 自动切回 Redis，不再永久锁死在 fallback
    slow_gate = asyncio.Event()

    async def runner_redis(run_id: str) -> AsyncIterator[SseEventFrame]:
        _ = run_id
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="redis-ok"))
        await asyncio.wait_for(slow_gate.wait(), timeout=5.0)
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    rid_rd = await broker.start_run(
        conversation_uid="conv_rd_1",
        user_id="1001",
        runner_factory=runner_redis,
        metadata={"mode": "ops", "user_message": "巡检"},
    )
    assert broker.is_using_fallback is False
    rd_meta = await broker.get_meta(rid_rd)
    assert rd_meta is not None
    assert rd_meta.metadata == {"mode": "ops", "user_message": "巡检"}
    assert fake_redis.ttls.get(f"agent:run:{rid_rd}:meta") == 777

    # 损坏旧 Hash JSON 也应兼容回退 {}
    await fake_redis.hset(f"agent:run:{rid_rd}:meta", mapping={"metadata": "{broken-json"})
    corrupt_meta = await broker.get_meta(rid_rd)
    assert corrupt_meta is not None and corrupt_meta.metadata == {}

    # 跨用户取消抛出 RunAccessError(403)，本人取消成功，不存在返回 False
    with pytest.raises(RunAccessError) as exc_info:
        await broker.cancel_run(rid_rd, user_id="9999")
    assert exc_info.value.status_code == 403 and exc_info.value.code == "RUN_FORBIDDEN"

    assert await broker.cancel_run(rid_rd, user_id="1001") is True
    assert await broker.cancel_run("non_existent_run", user_id="1001") is False
    slow_gate.set()

    # 瞬时 set() 异常后降级单次，下一次 Redis 恢复即可重新切回 Redis
    fake_redis.fail_next_set = True
    rid_drop = await broker.start_run(conversation_uid="conv_drop", user_id="u2", runner_factory=runner_mem)
    assert broker.is_using_fallback is True
    drop_frames = [f async for f in broker.subscribe(rid_drop)]
    assert [f.event for f in drop_frames] == ["content_delta", "done"]

    rid_back = await broker.start_run(conversation_uid="conv_back", user_id="u2", runner_factory=runner_mem)
    assert broker.is_using_fallback is False
    back_frames = [f async for f in broker.subscribe(rid_back)]
    assert [f.event for f in back_frames] == ["content_delta", "done"]
    await broker.shutdown()

    # 验证 InMemoryRunBroker 同样遵守 RunAccessError 属主校验与 metadata 透传
    mem_broker = InMemoryRunBroker()
    gate_m = asyncio.Event()

    async def runner_only(run_id: str) -> AsyncIterator[SseEventFrame]:
        _ = run_id
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="h"))
        await asyncio.wait_for(gate_m.wait(), timeout=5.0)

    m_rid = await mem_broker.start_run(
        conversation_uid="mc1",
        user_id="owner_a",
        runner_factory=runner_only,
        metadata={"tag": "demo"},
    )
    m_meta = await mem_broker.get_meta(m_rid)
    assert m_meta is not None and m_meta.metadata == {"tag": "demo"}
    with pytest.raises(RunAccessError):
        await mem_broker.cancel_run(m_rid, user_id="other_b")
    assert await mem_broker.cancel_run(m_rid, user_id="owner_a") is True
    gate_m.set()
    await mem_broker.shutdown()
