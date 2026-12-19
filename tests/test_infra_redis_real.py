"""真实 Redis 容器基础设施集成测试（需显式设置 TEST_REDIS_URL）。"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator

import pytest
from tidaltolabs.agent_protocol import ContentDeltaPayload, DonePayload, SseEventFrame

from tidaltolabs.agent_runtime import (
    HitlDraft,
    RedisDispatchPayloadStore,
    RedisHitlDraftStore,
    RedisStreamBroker,
    RunConflictError,
)
from tidaltolabs.agent_runtime.testing import verify_hitl_draft_store_contract

TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "").strip()

pytestmark = [
    pytest.mark.infra,
    pytest.mark.skipif(not TEST_REDIS_URL, reason="未设置 TEST_REDIS_URL，跳过真实 Redis 集成测试"),
]


async def test_real_redis_streams_pubsub_cancel_and_evalsha() -> None:
    """基于真实 Redis 验证 Streams/EVALSHA、Pub/Sub 跨 Worker 取消、重复 run_id 冲突与 HitlDraftStore。"""
    import redis.asyncio as aioredis

    client = aioredis.from_url(TEST_REDIS_URL, decode_responses=True)
    prefix = f"agent:it:{uuid.uuid4().hex[:8]}:"
    worker_a = RedisStreamBroker(redis_client=client, key_prefix=prefix, cancel_grace_seconds=0.05)
    worker_b = RedisStreamBroker(redis_client=client, key_prefix=prefix, cancel_grace_seconds=0.05)
    started = asyncio.Event()

    async def _runner(rid: str) -> AsyncIterator[SseEventFrame]:
        started.set()
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta=f"hi-{rid}"))
        await asyncio.sleep(5)
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    try:
        rid = await worker_a.start_run(
            conversation_uid=f"c_{uuid.uuid4().hex[:8]}",
            user_id="u1",
            runner_factory=_runner,
            run_id=f"r_{uuid.uuid4().hex[:8]}",
        )
        await asyncio.wait_for(started.wait(), timeout=5.0)
        with pytest.raises(RunConflictError):
            await worker_b.start_run(
                conversation_uid="c_dup",
                user_id="u1",
                runner_factory=_runner,
                run_id=rid,
            )
        assert await worker_b.cancel_run(rid, user_id="u1") is True
        await asyncio.sleep(0.2)
        meta = await worker_a.get_meta(rid)
        assert meta is not None and meta.status == "cancelled"

        hitl_store = RedisHitlDraftStore(redis_client=client, key_prefix=f"{prefix}hitl:")
        await verify_hitl_draft_store_contract(hitl_store)
        d0 = HitlDraft(
            draft_id=f"d0_{uuid.uuid4().hex[:6]}",
            task_kind="excel",
            tool_name="export",
            user_id="u1",
            conversation_uid="c1",
            max_revisions=0,
        )
        saved = await hitl_store.save(d0, ttl_seconds=30)
        assert saved.max_revisions == 0

        dp = RedisDispatchPayloadStore(redis_client=client, key_prefix=f"{prefix}dp:")
        await dp.stash("t1", {"sql": "SELECT 1"}, ttl_seconds=30)
        assert await dp.pop("t1") == {"sql": "SELECT 1"}
        assert await dp.pop("t1") is None
    finally:
        await worker_a.shutdown()
        await worker_b.shutdown()
        keys = [k async for k in client.scan_iter(f"{prefix}*")]
        if keys:
            await client.delete(*keys)
        await client.aclose()
