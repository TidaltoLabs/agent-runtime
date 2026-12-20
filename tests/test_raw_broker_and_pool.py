"""BackgroundTaskPool、安全对象路径、RedisDispatchPayloadStore 与任务取消感知测试。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Any

import pytest
from tidaltolabs.agent_core import AgentContext, ArtifactResult
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter
from tidaltolabs.agent_protocol import DonePayload, SseEventFrame

from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    AsyncJobConfig,
    AsyncJobManager,
    BackgroundTaskPool,
    InMemoryArtifactStore,
    InMemoryConversationStore,
    InMemoryTaskLedgerStore,
    RedisDispatchPayloadStore,
    build_scoped_object_key,
    frames_to_sse_with_heartbeat,
    validate_object_key,
)


async def test_background_task_pool_and_scoped_object_key() -> None:
    """验证 BackgroundTaskPool 并发限制、abort/shutdown 状态区分与作用域对象键防御。"""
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
    await asyncio.wait_for(started.wait(), timeout=5.0)
    assert pool.has_task("t-hold") is True
    assert pool.abort("missing") is False
    await pool.shutdown()
    assert shut_flags == [True]
    assert pool.has_task("t-hold") is False
    assert pool.is_shutting_down is False

    # 覆盖主动 abort() 不设置 is_shutting_down
    started.clear()
    pool.spawn("t-abort", _worker(hold=True))
    await asyncio.wait_for(started.wait(), timeout=5.0)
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


async def test_redis_dispatch_payload_store_heartbeat_and_job_cancellation() -> None:
    """验证 RedisDispatchPayloadStore（内存降级 / GETDEL / Lua 原子消费）、公开 SSE 心跳与异步任务取消探测。"""

    # 1. 内存降级模式
    mem_store = RedisDispatchPayloadStore(default_ttl_seconds=60)
    await mem_store.stash("tsk_mem_1", {"sql": "SELECT 1"})
    assert await mem_store.pop("tsk_mem_1") == {"sql": "SELECT 1"}
    assert await mem_store.pop("tsk_mem_1") is None

    # 2. 原生 GETDEL 客户端模式
    class _GetDelRedis:
        def __init__(self) -> None:
            self.kv: dict[str, bytes] = {}
            self.last_ex: int | None = None

        async def set(self, k: str, v: str, *, ex: int | None = None) -> None:
            self.kv[k] = v.encode("utf-8")
            self.last_ex = ex

        async def getdel(self, k: str) -> bytes | None:
            return self.kv.pop(k, None)

    gd_client = _GetDelRedis()
    gd_store = RedisDispatchPayloadStore(redis_client=gd_client, key_prefix="dp:", default_ttl_seconds=45)
    await gd_store.stash("t_gd", {"ticket": "sec_123"})
    assert gd_client.last_ex == 45
    assert await gd_store.pop("t_gd") == {"ticket": "sec_123"}
    assert await gd_store.pop("t_gd") is None

    # 3. Lua 脚本 GETDEL 回退模式
    class _LuaRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        async def set(self, k: str, v: str, *, ex: int | None = None) -> None:
            _ = ex
            self.kv[k] = v

        async def eval(self, _script: str, _nkeys: int, k: str) -> str | None:
            return self.kv.pop(k, None)

    lua_store = RedisDispatchPayloadStore(redis_client=_LuaRedis(), key_prefix="dp:")
    await lua_store.stash("t_lua", {"k": "v"})
    assert await lua_store.pop("t_lua") == {"k": "v"}
    assert await lua_store.pop("t_lua") is None

    # 4. 公开 frames_to_sse_with_heartbeat 产生空闲心跳注释
    async def _slow_frames() -> AsyncIterator[SseEventFrame]:
        await asyncio.sleep(0.05)
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    sse_chunks = [
        chunk async for chunk in frames_to_sse_with_heartbeat(_slow_frames(), heartbeat_interval_seconds=0.015)
    ]
    assert ": ping\n\n" in sse_chunks
    assert any("event: done" in c for c in sse_chunks)

    # 5. AsyncJobManager.submit 自动注入 is_cancelled_fn 至 AgentContext
    cancelled_observed: list[bool] = []
    job_started = asyncio.Event()

    class _ProbeCancelHandler:
        task_kind = "probe_cancel"

        async def run(
            self,
            task_uid: str,
            payload: dict[str, Any],
            ctx: AgentContext,
            progress: Any,
        ) -> ArtifactResult:
            _ = (task_uid, payload, progress)
            cancelled_observed.append(await ctx.is_cancelled())
            job_started.set()
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                cancelled_observed.append(await ctx.is_cancelled())
                raise
            return ArtifactResult(filename="x.txt", mime_type="text/plain", content=b"x")

    ledger = InMemoryTaskLedgerStore()
    convs = InMemoryConversationStore()
    await convs.create_conversation("c_job_cancel", user_id="u1")
    mgr = AsyncJobManager(
        task_ledger=ledger,
        artifacts=InMemoryArtifactStore(),
        conversations=convs,
        config=AsyncJobConfig(max_concurrency=2),
    )
    ctx = AgentContext(
        user_id="u1",
        username="u1",
        mode="default",
        principal=None,
        conversation_uid="c_job_cancel",
        run_id="r_jc",
        llm=LlmRouter(LlmKitConfig()),
    )
    rec = await mgr.submit(
        handler=_ProbeCancelHandler(),
        task_type="probe_cancel",
        title="探测取消",
        payload={},
        ctx=ctx,
    )
    await asyncio.wait_for(job_started.wait(), timeout=2.0)
    assert await mgr.cancel(rec.task_uid) is True
    assert cancelled_observed == [False, True]
