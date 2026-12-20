"""M03 可靠持久化、多租户隔离、Schema v2 迁移与 Broker/I/O 加固四层测试套件。"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    ArtifactResult,
    CoreError,
    FailurePolicy,
    GuardRefuse,
    ModeSpec,
    ToolResult,
    TurnInput,
    local_tool,
)
from tidaltolabs.agent_core.hooks import GuardVerdict
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, RouterOptions, SlotBinding
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    CanonicalMessage,
    ContentDeltaPayload,
    DonePayload,
    ImageBlock,
    RunStartedPayload,
    SseEventFrame,
    TextBlock,
    ThinkingBlock,
    ToolCallBlock,
    ToolResultBlock,
    TurnAuditRecord,
)

from tidaltolabs.agent_runtime import (
    AsyncJobConfig,
    AsyncJobManager,
    ConversationAccessError,
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryScheduleStore,
    InMemoryTaskLedgerStore,
    LocalFsArtifactStore,
    RedisBrokerConfig,
    RedisBrokerConnection,
    RedisStreamBroker,
    ScheduledJobRecord,
    ScheduleRunner,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunnerConfig,
    compute_next_cron_run,
    validate_cron_expr,
)
from tidaltolabs.agent_runtime.coordinator import (
    canonical_to_history_dicts as _canonical_to_history_dicts,
)


def _sse_response(chunks: list[dict[str, object]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


def _make_llm(handler: Callable[[httpx.Request], httpx.Response]) -> LlmRouter:
    cfg = LlmKitConfig(
        providers={"mock": ProviderConfig(id="mock", base_url="http://mock.local/v1")},
        models={
            "mock/chat-m": ModelSpec(
                id="mock/chat-m",
                provider="mock",
                model_name="mock-m",
                kind="chat",
                api="openai-completions",
            )
        },
        slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="mock/chat-m")},
    )
    return LlmRouter(cfg, options=RouterOptions(http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))))


# =====================================================================
# 1. 单元测试：近 N 条加载、无损历史、全终态审计、Cron 5-7 与 Broker TTL
# =====================================================================


async def test_recent_messages_and_owner_override_protection() -> None:
    """验证 100 条消息拉取近 40 条正序返回、向前翻页，以及禁止覆盖他人会话属主。"""
    mem = InMemoryConversationStore()
    await mem.create_conversation("c_long", user_id="u1")
    msgs = [
        CanonicalMessage(id=f"m_{i}", role="user" if i % 2 == 1 else "assistant", blocks=[TextBlock(text=f"msg-{i}")])
        for i in range(1, 101)
    ]
    await mem.append_messages("c_long", msgs)

    recent_40 = await mem.get_recent_messages("c_long", limit=40)
    assert [m.id for m in recent_40] == [f"m_{i}" for i in range(61, 101)]

    older_20 = await mem.get_recent_messages("c_long", limit=20, before_seq=61)
    assert [m.id for m in older_20] == [f"m_{i}" for i in range(41, 61)]

    with pytest.raises(ConversationAccessError):
        await mem.create_conversation("c_long", user_id="u2")


def test_canonical_to_history_dicts_preserves_structured_tool_blocks() -> None:
    """验证 _canonical_to_history_dicts 无损保留 thinking/tool_call/tool_result/image 块。"""
    items = [
        CanonicalMessage(id="u1", role="user", blocks=[TextBlock(text="查天气")]),
        CanonicalMessage(
            id="a1",
            role="assistant",
            blocks=[
                ThinkingBlock(thinking="先调用天气工具"),
                ToolCallBlock(call_id="c1", name="weather", arguments={"city": "杭州"}),
            ],
        ),
        CanonicalMessage(
            id="t1",
            role="tool",
            blocks=[ToolResultBlock(call_id="c1", name="weather", content="晴 25C", is_error=False)],
        ),
        CanonicalMessage(
            id="u2",
            role="user",
            blocks=[TextBlock(text="看图"), ImageBlock(url="https://example.com/a.png")],
        ),
    ]
    out = _canonical_to_history_dicts(items)
    assert out[0] == {"role": "user", "content": "查天气"}
    assert out[1]["role"] == "assistant"
    assert [b["type"] for b in out[1]["blocks"]] == ["thinking", "tool_call"]
    assert out[2]["role"] == "tool"
    assert out[2]["blocks"][0]["callId"] == "c1"
    assert out[3]["blocks"][1]["type"] == "image"


async def test_service_intermediate_steps_and_turn_audit_terminal_states() -> None:
    """验证默认步级持久化、护栏 refused 审计与首步未捕获异常绝不误报 succeeded。"""

    # 1. 带工具调用轮次：验证中间步与最终快照落库，且 phase/transition_count 入审计表
    call_round = 0

    def _tool_handler(_req: httpx.Request) -> httpx.Response:
        nonlocal call_round
        call_round += 1
        if call_round == 1:
            return _sse_response(
                [
                    {
                        "choices": [
                            {
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": "call_ping",
                                            "type": "function",
                                            "function": {"name": "ping", "arguments": "{}"},
                                        }
                                    ]
                                },
                                "finish_reason": "tool_calls",
                            }
                        ]
                    }
                ]
            )
        return _sse_response([{"choices": [{"delta": {"content": "工具返回 pong"}, "finish_reason": "stop"}]}])

    @local_tool(name="ping", description="ping", parameters_schema={"type": "object", "properties": {}})
    async def _ping(_args: dict[str, Any], _ctx: AgentContext) -> ToolResult:
        return ToolResult(ok=True, text="pong")

    llm1 = _make_llm(_tool_handler)
    app1 = AgentRuntimeApp(llm=llm1)
    app1.register_mode(ModeSpec(name="default", system_prompt="sys"))
    app1.register_tool(_ping)

    audits = InMemoryAuditStore()
    convs = InMemoryConversationStore()
    coord1 = TurnLifecycleCoordinator(
        app=app1,
        broker=InMemoryRunBroker(),
        ports=TurnPorts(history=convs, audits=audits),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    cid1, rid1 = await coord1.start_turn(conversation_uid="c_m03_1", message="执行 ping", user_id="u1")
    frames1 = [f async for f in coord1.stream_frames(rid1)]
    assert any(f.event == "phase_changed" for f in frames1)

    saved1 = await convs.get_messages(cid1)
    assert any(m.role == "tool" and m.metadata.get("intermediateStep") for m in saved1)
    turn_audits = await audits.list_turn_audits(user_id="u1")
    assert len(turn_audits) == 1
    assert turn_audits[0].status == "succeeded"
    assert turn_audits[0].phase == "done"
    assert turn_audits[0].transition_count >= 4

    # 2. 护栏拒绝：验证审计 status="refused"
    class _BlockHook:
        order = 1
        failure_policy: FailurePolicy = "fail_closed"

        async def evaluate(self, _turn: TurnInput, _mode: ModeSpec, _ctx: AgentContext) -> GuardVerdict:
            return GuardRefuse("BLOCKED", "禁止访问敏感内容")

    app1.register_hook(_BlockHook())
    _, rid_ref = await coord1.start_turn(message="越权请求", user_id="u1", conversation_uid=cid1)
    _ = [f async for f in coord1.stream_frames(rid_ref)]
    ref_audit = [a for a in await audits.list_turn_audits(user_id="u1") if a.run_id == rid_ref][0]
    assert ref_audit.status == "refused"

    # 3. 回合首步未出字即抛出未捕获异常：绝不落为 succeeded，必须为 failed
    def _broken_handler(_req: httpx.Request) -> httpx.Response:
        raise RuntimeError("boom_before_first_token")

    llm2 = _make_llm(_broken_handler)
    app2 = AgentRuntimeApp(llm=llm2)
    app2.register_mode(ModeSpec(name="default", system_prompt="sys"))

    async def _raise_hook(_step: int, _ctx: AgentContext) -> list[Any]:
        raise RuntimeError("pre_step_crash")

    coord2 = TurnLifecycleCoordinator(
        app=app2,
        broker=InMemoryRunBroker(),
        ports=TurnPorts(history=InMemoryConversationStore(), audits=audits),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    _, rid_err = await coord2.start_turn(
        conversation_uid="c_m03_err", message="触发崩溃", user_id="u2", before_step=_raise_hook
    )
    err_frames = [f async for f in coord2.stream_frames(rid_err)]
    assert err_frames[-1].event == "error"
    err_audit = [a for a in await audits.list_turn_audits(user_id="u2") if a.run_id == rid_err][0]
    assert err_audit.status == "failed"

    await coord1.shutdown()
    await coord2.shutdown()
    await llm1.aclose()
    await llm2.aclose()


async def test_scheduler_cron_sunday_seven_fast_validation_and_lease_renewal() -> None:
    """验证 Cron 5-7 周日、反序列化 O(1) 校验、多租户隔离开关与长任务续租。"""
    now = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)  # 周五
    next_sun = compute_next_cron_run("0 9 * * 5-7", datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc))
    assert next_sun == datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)  # 周日

    t0 = time.perf_counter()
    validate_cron_expr("0 0 29 2 *", "UTC")
    rec = ScheduledJobRecord(
        job_uid="leap_job",
        name="闰年校验",
        cron_expr="0 0 29 2 *",
        next_run_at=now,
        prompt="check",
        owner_id="alice",
    )
    assert (time.perf_counter() - t0) < 0.2
    assert rec.owner_id == "alice"

    with pytest.raises(ValueError):
        ScheduledJobRecord(
            job_uid="bad_cal",
            name="非法日期",
            cron_expr="0 0 31 2 *",
            next_run_at=now,
            prompt="bad",
        )

    store = InMemoryScheduleStore()
    await store.upsert_job(rec)
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="bob_job",
            name="Bob 任务",
            interval_seconds=10,
            next_run_at=now - timedelta(seconds=1),
            prompt="hi",
            owner_id="bob",
        )
    )
    assert [j.job_uid for j in await store.list_jobs(owner_id="alice")] == ["leap_job"]
    with pytest.raises(PermissionError):
        await store.toggle_job("leap_job", enabled=False, owner_id="bob")
    toggled = await store.toggle_job("leap_job", enabled=False, owner_id="alice")
    assert toggled is not None and toggled.enabled is False

    # 测试长耗时执行期间续租防止第二 Worker 抢占
    renew_calls: list[str] = []
    orig_renew = store.renew_due_lock

    async def _spy_renew(job_uid: str, worker_id: str, *, ttl_seconds: int = 60, now: datetime | None = None) -> bool:
        renew_calls.append(worker_id)
        return await orig_renew(job_uid, worker_id, ttl_seconds=ttl_seconds, now=now)

    store.renew_due_lock = _spy_renew  # type: ignore[method-assign]

    async def _slow_trigger(_job: ScheduledJobRecord) -> None:
        await asyncio.sleep(0.16)

    runner = ScheduleRunner(store=store, trigger_fn=_slow_trigger, worker_id="w_renew", lock_ttl_seconds=1)
    # ScheduleRunner 最小续期间隔为 max(0.05, lock_ttl/2)，设 0.1 使 _slow_trigger(0.16) 触发续租
    runner._lock_ttl = 0  # 仅测内部间隔下限 max(0.05, 0)
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="renew_job",
            name="续租测试",
            interval_seconds=60,
            next_run_at=now - timedelta(seconds=1),
            prompt="slow",
            owner_id="alice",
        )
    )
    await runner.tick_once(now=now)
    assert len(renew_calls) >= 2


async def test_inmemory_broker_ttl_eviction() -> None:
    """验证 InMemoryRunBroker 按 retention_seconds 自动清理已过期终态 Run。"""
    broker = InMemoryRunBroker(retention_seconds=0.05)

    async def _fast(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid = await broker.start_run(conversation_uid="c_ttl", user_id="u1", runner_factory=_fast)
    _ = [f async for f in broker.subscribe(rid)]
    assert await broker.get_meta(rid) is not None
    await asyncio.sleep(0.07)
    assert await broker.get_meta(rid) is None


# =====================================================================
# 3. 故障注入：并发写库、双 Pod 隔离、AsyncJobManager 队列、Broker 边界
# =====================================================================


async def test_async_job_manager_semaphore_queued_and_dual_pod_recovery() -> None:
    """验证排队中任务保持 queued 状态及双 Pod 场景下仅回收当前节点任务。"""
    ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    convs = InMemoryConversationStore()

    pod_a = AsyncJobManager(
        task_ledger=ledger,
        artifacts=artifacts,
        conversations=convs,
        config=AsyncJobConfig(max_concurrency=1, worker_id="pod-a"),
    )
    pod_b = AsyncJobManager(
        task_ledger=ledger,
        artifacts=artifacts,
        conversations=convs,
        config=AsyncJobConfig(max_concurrency=1, worker_id="pod-b"),
    )

    gate_a1 = asyncio.Event()
    entered_a1 = asyncio.Event()
    gate_b1 = asyncio.Event()
    entered_b1 = asyncio.Event()

    class _GateExec:
        def __init__(self, entered: asyncio.Event, gate: asyncio.Event) -> None:
            self._entered = entered
            self._gate = gate

        @property
        def task_kind(self) -> str:
            return "gate_job"

        async def run(
            self,
            _task_uid: str,
            _payload: dict[str, Any],
            _ctx: AgentContext,
            _progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            self._entered.set()
            await asyncio.wait_for(self._gate.wait(), timeout=5.0)
            return ArtifactResult(filename="ok.txt", mime_type="text/plain", content=b"ok")

    dummy_llm = _make_llm(lambda _req: httpx.Response(200))
    ctx_a = AgentContext(
        user_id="alice",
        username="alice",
        principal=None,
        mode="default",
        llm=dummy_llm,
        conversation_uid="c_a",
        run_id="r_a",
    )
    ctx_b = AgentContext(
        user_id="bob",
        username="bob",
        principal=None,
        mode="default",
        llm=dummy_llm,
        conversation_uid="c_b",
        run_id="r_b",
    )

    t_a1 = await pod_a.submit(handler=_GateExec(entered_a1, gate_a1), task_type="g", title="A1", payload={}, ctx=ctx_a)
    await asyncio.wait_for(entered_a1.wait(), timeout=5.0)
    t_a2 = await pod_a.submit(
        handler=_GateExec(asyncio.Event(), asyncio.Event()),
        task_type="g",
        title="A2",
        payload={},
        ctx=ctx_a,
    )
    await asyncio.sleep(0.02)

    # A2 在等待信号量期间必须保持 queued 且带 owner_id/worker_id
    a2_rec = await ledger.get_task(t_a2.task_uid)
    assert a2_rec is not None and a2_rec.status == "queued"
    assert a2_rec.owner_id == "alice" and a2_rec.worker_id == "pod-a"

    t_b1 = await pod_b.submit(handler=_GateExec(entered_b1, gate_b1), task_type="g", title="B1", payload={}, ctx=ctx_b)
    await asyncio.wait_for(entered_b1.wait(), timeout=5.0)

    # Pod-A 停机仅回收 pod-a 任务为 interrupted，Pod-B 的运行中任务不受影响
    await pod_a.shutdown(grace_seconds=0.05)
    a1_after = await ledger.get_task(t_a1.task_uid)
    a2_after = await ledger.get_task(t_a2.task_uid)
    b1_after = await ledger.get_task(t_b1.task_uid)
    assert a1_after is not None and a1_after.status == "interrupted"
    assert a2_after is not None and a2_after.status == "interrupted"
    assert b1_after is not None and b1_after.status == "running"

    gate_b1.set()
    await pod_b.wait_for(t_b1.task_uid)
    await pod_b.shutdown(grace_seconds=0.1)
    await dummy_llm.aclose()


async def test_redis_brokers_fault_injection_hash_expiry_throttle_and_bytes() -> None:
    """验证 RedisStreamBroker 过期容错/节流/Pipeline/停机中断/bytes 与 NX 原子锁。"""

    class _PipelineFakeRedis:
        def __init__(self, *, return_bytes: bool = False) -> None:
            self.kv: dict[str, bytes | str] = {}
            self.hashes: dict[str, dict[str, str]] = {}
            self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
            self.get_cancel_calls = 0
            self.last_xadd_kwargs: dict[str, Any] = {}
            self._seq = 0
            self._return_bytes = return_bytes

        async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
            _ = ex
            if nx and key in self.kv:
                return False
            self.kv[key] = value.encode("utf-8") if self._return_bytes else value
            return True

        async def get(self, key: str) -> Any:
            if ":cancel" in key:
                self.get_cancel_calls += 1
            return self.kv.get(key)

        async def delete(self, key: str) -> int:
            return 1 if self.kv.pop(key, None) is not None else 0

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
                key, expected = str(args[0]), str(args[1])
                raw_e = self.kv.get(key)
                if raw_e is None:
                    return 0
                tv_e = raw_e.decode("utf-8") if isinstance(raw_e, bytes) else raw_e
                return 1 if tv_e == expected else 0
            key, expected = str(args[0]), str(args[1])
            raw = self.kv.get(key)
            if raw is None:
                return 0
            text_val = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            if text_val == expected or (text_val.startswith("{") and json.loads(text_val).get("runId") == expected):
                self.kv.pop(key, None)
                return 1
            return 0

        async def hincrby(self, key: str, field: str, inc: int = 1) -> int:
            b = self.hashes.setdefault(key, {})
            cur = int(b.get(field, "0")) + inc
            b[field] = str(cur)
            return cur

        async def hset(self, key: str, *, mapping: dict[str, str]) -> int:
            b = self.hashes.setdefault(key, {})
            b.update({str(k): str(v) for k, v in mapping.items()})
            return len(mapping)

        async def hgetall(self, key: str) -> dict[Any, Any]:
            raw = self.hashes.get(key, {})
            if self._return_bytes:
                return {k.encode("utf-8"): v.encode("utf-8") for k, v in raw.items()}
            return dict(raw)

        async def expire(self, _key: str, _ttl: int) -> bool:
            return True

        async def xadd(
            self, key: str, fields: dict[str, str], *, maxlen: int | None = None, approximate: bool = True
        ) -> str:
            self.last_xadd_kwargs = {"maxlen": maxlen, "approximate": approximate}
            self._seq += 1
            eid = f"{self._seq}-0"
            self.streams.setdefault(key, []).append((eid, dict(fields)))
            return eid

        async def xrange(self, key: str, min: str = "-", max: str = "+") -> list[tuple[Any, Any]]:
            _ = max
            entries = self.streams.get(key, [])
            if min != "-":
                anchor = min.lstrip("(")
                if anchor != "0-0":
                    anum = int(anchor.split("-")[0])
                    entries = [(e, f) for e, f in entries if int(e.split("-")[0]) > anum]
            if self._return_bytes:
                return [
                    (e.encode("utf-8"), {k.encode("utf-8"): v.encode("utf-8") for k, v in f.items()})
                    for e, f in entries
                ]
            return list(entries)

        async def xread(
            self,
            streams: dict[str, str],
            *,
            count: int = 100,
            block: int = 1500,
        ) -> list[tuple[Any, list[tuple[Any, Any]]]]:
            _ = (count, block)
            out: list[tuple[Any, list[tuple[Any, Any]]]] = []
            for skey, last_id in streams.items():
                items = await self.xrange(skey, min=f"({last_id}", max="+")
                if items:
                    out.append((skey.encode("utf-8") if self._return_bytes else skey, items))
            if not out:
                await asyncio.sleep(0.01)
            return out

        def pipeline(self, *, transaction: bool = False) -> Any:
            _ = transaction
            parent = self

            class _Pipe:
                def __init__(self) -> None:
                    self._ops: list[Any] = []

                def xadd(self, *args: Any, **kwargs: Any) -> None:
                    self._ops.append(("xadd", args, kwargs))

                def expire(self, *args: Any, **kwargs: Any) -> None:
                    self._ops.append(("expire", args, kwargs))

                def hset(self, *args: Any, **kwargs: Any) -> None:
                    self._ops.append(("hset", args, kwargs))

                async def execute(self) -> list[Any]:
                    out = []
                    for op, args, kwargs in self._ops:
                        out.append(await getattr(parent, op)(*args, **kwargs))
                    return out

            return _Pipe()

    fake = _PipelineFakeRedis()
    broker = RedisStreamBroker(
        RedisBrokerConnection(redis_client=fake),
        config=RedisBrokerConfig(cancel_check_interval_seconds=0.2, cancel_grace_seconds=0.05, stream_maxlen=1234),
    )

    started = asyncio.Event()

    async def _slow_runner(run_id: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=run_id, conversation_uid="c_r", mode="default"),
        )
        started.set()
        await asyncio.sleep(5)
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    rid = await broker.start_run(conversation_uid="c_r", user_id="u1", runner_factory=_slow_runner)
    await asyncio.wait_for(started.wait(), timeout=5.0)
    assert fake.last_xadd_kwargs["maxlen"] == 1234

    # 200ms 本地节流：连续 5 次 is_cancelled 只访问一次 Redis
    for _ in range(5):
        assert await broker.is_cancelled(rid) is False
    assert fake.get_cancel_calls == 1

    # Hash TTL 过期（缺失 user_id/status）后再 publish，get_meta 对残缺 hash 安全返回 None（P0-5 fail-closed）
    orig_meta = await broker.get_meta(rid)
    assert orig_meta is not None
    fake.hashes.pop(broker._key("meta", rid), None)
    new_seq = await broker.publish(
        rid, SseEventFrame(event="content_delta", seq=2, payload=ContentDeltaPayload(seq=2, delta="hi"))
    )
    assert new_seq == 1
    assert await broker.get_meta(rid) is None

    # _save_meta 补回完整 meta 时绝不覆写并发 hincrby 产生的新 last_seq
    await broker._save_meta(orig_meta.model_copy(update={"last_seq": 0}))
    assert fake.hashes[broker._key("meta", rid)]["last_seq"] == "1"
    meta_recovered = await broker.get_meta(rid)
    assert meta_recovered is not None and meta_recovered.run_id == rid

    # shutdown 发射 RUN_INTERRUPTED(retryable=True) 并将 status 置为 interrupted
    await broker.shutdown(grace_seconds=0.05)
    meta_shut = await broker.get_meta(rid)
    assert meta_shut is not None and meta_shut.status == "interrupted"
    shut_frames = [f async for f in broker.subscribe(rid)]
    assert shut_frames[-1].event == "error"
    assert shut_frames[-1].payload.retryable is True  # type: ignore[union-attr]


async def test_m03_review_fixes_ownership_concurrency_and_incomplete_audit(tmp_path: Path) -> None:
    """复审回归：InMemoryRunBroker 停机中断、ScheduleRunner 时间推进、终态防倒退与取消竞态。"""
    router = LlmRouter(LlmKitConfig())
    app = AgentRuntimeApp(llm=router)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    ledger = InMemoryTaskLedgerStore()
    broker = InMemoryRunBroker()
    # 3. InMemoryRunBroker shutdown 置 interrupted + multi-subscriber wake 互不干扰
    gate = asyncio.Event()

    async def _hang(_rid: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(
            event="run_started",
            seq=1,
            payload=RunStartedPayload(seq=1, run_id=_rid, conversation_uid="c_mem", mode="default"),
        )
        await asyncio.wait_for(gate.wait(), timeout=5.0)

    m_rid = await broker.start_run(conversation_uid="c_mem", user_id="u1", runner_factory=_hang)
    await asyncio.sleep(0.02)
    await broker.shutdown(grace_seconds=0.02)
    m_meta = await broker.get_meta(m_rid)
    assert m_meta is not None and m_meta.status == "interrupted"

    # 4. ScheduleRunner now=None 使用实时时间基准推进 next_run_at
    s_store = InMemoryScheduleStore()
    now_dt = datetime.now(timezone.utc)
    await s_store.upsert_job(
        ScheduledJobRecord(
            job_uid="j1",
            name="n",
            interval_seconds=60,
            next_run_at=now_dt - timedelta(seconds=10),
            prompt="hi",
            owner_id="u1",
        )
    )

    async def _slow_job(_rec: ScheduledJobRecord) -> None:
        await asyncio.sleep(0.05)

    runner_s = ScheduleRunner(store=s_store, trigger_fn=_slow_job)
    ran = await runner_s.tick_once()
    assert ran == ["j1"]
    updated_j = await s_store.get_job("j1")
    assert updated_j is not None and updated_j.next_run_at >= now_dt + timedelta(seconds=59)

    # 5. InMemoryTaskLedgerStore 禁止终态任务回退为 running & RedisStreamBroker._save_meta 取消释放活跃锁
    await ledger.create_task(
        AsyncTaskRecord(task_uid="tsk_term", task_type="job", title="term", status="cancelled", owner_id="u1")
    )
    prog_res = await ledger.update_task_progress("tsk_term", status="running", progress_pct=50)
    assert prog_res.status == "cancelled"

    class _CancelLockRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
            _ = ex
            if nx and key in self.kv:
                return False
            self.kv[key] = value
            return True

        async def get(self, key: str) -> str | None:
            return self.kv.get(key)

        async def eval(self, script: str, _n: int, *args: Any) -> int:
            if "HINCRBY" in script or ("EXISTS" in script and "HSET" in script):
                raise NotImplementedError("模拟不支持抢占/发布脚本以验证回退与取消释锁路径")
            key, expected = str(args[0]), str(args[1])
            if self.kv.get(key) == expected:
                self.kv.pop(key, None)
                return 1
            return 0

        async def hset(self, _key: str, *, mapping: dict[str, str]) -> int:
            _ = mapping
            await asyncio.sleep(5)
            return 1

    fake_redis = _CancelLockRedis()
    r_broker = RedisStreamBroker(RedisBrokerConnection(redis_url="redis://fake", redis_client=fake_redis))

    async def _dummy_runner(_rid: str) -> AsyncIterator[SseEventFrame]:
        if False:
            yield  # pragma: no cover

    t_cancel = asyncio.create_task(
        r_broker.start_run(conversation_uid="c_cancel_lock", user_id="u1", runner_factory=_dummy_runner, run_id="r_c1")
    )
    await asyncio.sleep(0.01)
    assert any("c_cancel_lock" in k for k in fake_redis.kv)
    t_cancel.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t_cancel
    assert fake_redis.kv == {}

    await app.aclose()
    await router.aclose()


async def test_b6_runtime_rc_fixes(tmp_path: Path) -> None:
    """验证 b6 RC 运行时修补：脱敏、孤儿清理与取消竞态。"""
    from tidaltolabs.agent_protocol import DonePayload, ToolAuditRecord

    from tidaltolabs.agent_runtime.audit import sanitize_tool_audit
    from tidaltolabs.agent_runtime.broker import RedisDispatchPayloadStore

    cleaned_audit = sanitize_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_1",
            run_id="r1",
            conversation_uid="c1",
            user_id="u1",
            mode="default",
            step_id="s1",
            phase="tool",
            tool_name="sql",
            pack="core",
            risk_level="read",
            status="error",
            ok=False,
            error_code="Bearer sk-secret-token-1234567890",
        )
    )
    assert "sk-secret-token-1234567890" not in (cleaned_audit.error_code or "")

    # 3. RedisDispatchPayloadStore.stash 支持 datetime（default=str）与 Redis 未启动即 cancel_run 清理锁
    saved_kv: dict[str, tuple[str, int | None]] = {}

    class _MiniRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}
            self.hashes: dict[str, dict[str, str]] = {}
            self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
            self._seq = 0

        async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
            if nx and key in self.kv:
                return False
            self.kv[key] = value
            saved_kv[key] = (value, ex)
            return True

        async def get(self, key: str) -> str | None:
            return self.kv.get(key)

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
                key, expected = str(args[0]), str(args[1])
                return 1 if self.kv.get(key) == expected else 0
            key, expected = str(args[0]), str(args[1])
            if self.kv.get(key) == expected:
                self.kv.pop(key, None)
                return 1
            return 0

        async def hincrby(self, key: str, field: str, inc: int = 1) -> int:
            b = self.hashes.setdefault(key, {})
            cur = int(b.get(field, "0")) + inc
            b[field] = str(cur)
            return cur

        async def hset(self, key: str, *, mapping: dict[str, str]) -> int:
            self.hashes.setdefault(key, {}).update(mapping)
            return len(mapping)

        async def hgetall(self, key: str) -> dict[str, str]:
            return dict(self.hashes.get(key, {}))

        async def expire(self, _key: str, _ttl: int) -> bool:
            return True

        async def xadd(self, key: str, fields: dict[str, str], **_kwargs: Any) -> str:
            self._seq += 1
            eid = f"{self._seq}-0"
            self.streams.setdefault(key, []).append((eid, dict(fields)))
            return eid

    mini_r = _MiniRedis()
    p_store = RedisDispatchPayloadStore(redis_client=mini_r)
    await p_store.stash("tsk_dt", {"ts": datetime(2026, 1, 1, tzinfo=timezone.utc)})
    assert "2026-01-01" in saved_kv["agent:dispatch_payload:tsk_dt"][0]

    rb = RedisStreamBroker(RedisBrokerConnection(redis_client=mini_r))

    async def _never_started(_rid: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid_early = await rb.start_run(conversation_uid="c_early", user_id="u1", runner_factory=_never_started)
    # 立即在事件循环让 _drive_redis_run 运行前取消
    cancelled_early = await rb.cancel_run(rid_early)
    assert cancelled_early is True
    early_meta = await rb.get_meta(rid_early)
    assert early_meta is not None and early_meta.status == "cancelled"
    assert not any(k.endswith(":active_run") for k in mini_r.kv)

    # 4. AsyncJobManager 并发完成 CAS 未命中时删除孤儿产物
    ledger = InMemoryTaskLedgerStore()
    art_store = LocalFsArtifactStore(tmp_path / "orphan_art")
    convs = InMemoryConversationStore()
    mgr = AsyncJobManager(
        task_ledger=ledger, artifacts=art_store, conversations=convs, config=AsyncJobConfig(worker_id="w_cas")
    )
    cancelled_externally = asyncio.Event()

    class _RaceHandler:
        task_kind = "race"

        async def run(
            self,
            t_uid: str,
            _payload: dict[str, Any],
            job_ctx: AgentContext,
            _progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            # 模拟外部通过账本先把任务标为 cancelled
            await ledger.fail_task(t_uid, error_message="external cancel", status="cancelled")
            assert await job_ctx.is_cancelled() is True
            cancelled_externally.set()
            return ArtifactResult(filename="orphan.txt", mime_type="text/plain", content=b"orphan")

    dummy_llm = _make_llm(lambda _req: httpx.Response(200))
    ctx_job = AgentContext(
        user_id="u1",
        username="u1",
        principal=None,
        mode="default",
        llm=dummy_llm,
        conversation_uid="c_race",
        run_id="r_race",
    )
    created_t = await mgr.submit(handler=_RaceHandler(), task_type="race", title="r", payload={}, ctx=ctx_job)
    await mgr.wait_for(created_t.task_uid)
    assert cancelled_externally.is_set()
    # 孤儿产物不可遗留在目录中，也不会发送交付卡片
    assert list((tmp_path / "orphan_art").rglob("orphan.txt")) == []
    assert await convs.get_messages("c_race") == []
    await mgr.shutdown(grace_seconds=0.05)
    await dummy_llm.aclose()


async def test_b6_r2_redis_legacy_pop_atomic_lua_and_cancel_race() -> None:
    """验证 b6-r2：Redis<6.2 GETDEL 降级、Lua 原子发布不丢 done 与未启动并发取消单终态。"""
    import asyncio

    from tidaltolabs.agent_protocol import (
        ContentDeltaPayload,
        DonePayload,
        SseEventFrame,
    )

    from tidaltolabs.agent_runtime import (
        InMemoryRunBroker,
        RedisDispatchPayloadStore,
        RedisStreamBroker,
    )

    # RedisDispatchPayloadStore.pop 兼容 Redis<6.2 GETDEL 报错自动降级 Lua 与坏 JSON 容错
    class _LegacyRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        async def set(self, k: str, v: str, *, ex: int | None = None) -> None:
            _ = ex
            self.kv[k] = v

        async def getdel(self, _k: str) -> Any:
            raise RuntimeError("ERR unknown command 'GETDEL'")

        async def eval(self, _script: str, _n: int, k: str) -> str | None:
            return self.kv.pop(k, None)

    leg_cli = _LegacyRedis()
    dp_store = RedisDispatchPayloadStore(redis_client=leg_cli)
    await dp_store.stash("t_leg", {"sql": "SELECT 1"})
    assert await dp_store.pop("t_leg") == {"sql": "SELECT 1"}
    await leg_cli.set("agent:dispatch_payload:t_bad", "{broken-json")
    assert await dp_store.pop("t_bad") is None

    # RedisStreamBroker 原子 Lua 发布（register_script 路径）并发不丢 done
    class _AtomicLuaFakeRedis:
        def __init__(self) -> None:
            self.strings: dict[str, str] = {}
            self.hashes: dict[str, dict[str, str]] = {}
            self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
            self._next_id = 0

        def register_script(self, _script: str) -> Any:
            return lambda keys=(), args=(): None

        async def set(self, k: str, v: Any, *, nx: bool = False, ex: int | None = None) -> bool:
            _ = ex
            if nx and k in self.strings:
                return False
            self.strings[k] = str(v)
            return True

        async def get(self, k: str) -> str | None:
            return self.strings.get(k)

        async def hset(self, k: str, mapping: dict[str, str] | None = None) -> int:
            if mapping:
                self.hashes.setdefault(k, {}).update(mapping)
            return 1

        async def hget(self, k: str, field: str) -> str | None:
            return self.hashes.get(k, {}).get(field)

        async def hgetall(self, k: str) -> dict[str, str]:
            return dict(self.hashes.get(k, {}))

        async def expire(self, _k: str, _ttl: int) -> bool:
            return True

        async def xrange(self, k: str, *, min: str = "-", max: str = "+") -> list[tuple[str, dict[str, str]]]:
            _ = max
            items = self.streams.get(k, [])
            if min == "-":
                return list(items)
            anchor = int(min[1:].split("-")[0]) if min.startswith("(") else int(min.split("-")[0])
            return [(eid, f) for eid, f in items if int(eid.split("-")[0]) > anchor]

        async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
            if "HINCRBY" in script:
                keys = args[:numkeys]
                argv = args[numkeys:]
                meta_k, stream_k = str(keys[0]), str(keys[1])
                ev, prefix, suffix, rid, now_iso = (
                    str(argv[0]),
                    str(argv[1]),
                    str(argv[2]),
                    str(argv[3]),
                    str(argv[4]),
                )
                h = self.hashes.setdefault(meta_k, {})
                seq = int(h.get("last_seq", "0")) + 1
                h["last_seq"] = str(seq)
                h["run_id"] = rid
                h["updated_at"] = now_iso
                self._next_id += 1
                eid = f"{self._next_id}-0"
                self.streams.setdefault(stream_k, []).append(
                    (eid, {"event": ev, "seq": str(seq), "payload": f"{prefix}{seq}{suffix}"})
                )
                return seq
            key, expected = str(args[0]), str(args[1])
            if self.strings.get(key) == expected:
                self.strings.pop(key, None)
                return 1
            return 0

    atomic_redis = _AtomicLuaFakeRedis()
    r_broker = RedisStreamBroker(RedisBrokerConnection(redis_client=atomic_redis))
    gate = asyncio.Event()

    async def _holding_runner(rid: str) -> Any:
        await asyncio.wait_for(gate.wait(), timeout=5.0)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="ok"))
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    rid_a = await r_broker.start_run(conversation_uid="c_lua", user_id="u1", runner_factory=_holding_runner)
    await asyncio.sleep(0.01)
    await r_broker.publish(
        rid_a, SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="pre"))
    )
    gate.set()
    sub_frames = [f async for f in r_broker.subscribe(rid_a)]
    assert sub_frames[-1].event == "done"

    # InMemoryRunBroker 未启动并发 cancel_run + shutdown 只写入唯一终态 error 帧
    mem_broker = InMemoryRunBroker()

    async def _never_started_runner(_rid: str) -> Any:
        await asyncio.sleep(5)
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid_m = await mem_broker.start_run(
        conversation_uid="c_mem_race", user_id="u1", runner_factory=_never_started_runner
    )
    await asyncio.gather(mem_broker.cancel_run(rid_m), mem_broker.shutdown(grace_seconds=0.05))
    frames_m = [f async for f in mem_broker.subscribe(rid_m)]
    assert sum(1 for f in frames_m if f.event == "error") == 1


async def test_b6_r2_mode_precheck_orphan_cleanup_schedule_owner_and_audit_widths(tmp_path: Any) -> None:
    """验证 b6-r2：模式前检不写脏会话、孤儿产物清理、定时任务跨属主拒写与审计列宽截断。"""
    from datetime import datetime, timezone

    from tidaltolabs.agent_core import (
        AgentRuntimeApp,
        ArtifactResult,
        ModeSpec,
    )
    from tidaltolabs.agent_llm import LlmRouter

    from tidaltolabs.agent_runtime import (
        AsyncJobManager,
        InMemoryConversationStore,
        InMemoryRunBroker,
        InMemoryScheduleStore,
        InMemoryTaskLedgerStore,
        LocalFsArtifactStore,
        ScheduledJobRecord,
        TurnLifecycleCoordinator,
        sanitize_turn_audit,
    )

    dummy_llm = LlmRouter.from_dict(
        {
            "providers": {"p": {"base_url": "http://mock/v1"}},
            "models": {"m": {"provider": "p", "model_name": "m", "kind": "chat", "api": "openai-completions"}},
            "slots": {"chat.main": {"kind": "chat", "primary": "m"}},
        }
    )
    app = AgentRuntimeApp(llm=dummy_llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    convs = InMemoryConversationStore()
    art_store = LocalFsArtifactStore(tmp_path / "r2_arts")
    coord = TurnLifecycleCoordinator(app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=convs))

    try:
        try:
            await coord.start_turn(
                message="bad mode",
                user_id="u1",
                mode="nonexistent_mode",
                conversation_uid="c_bad_mode",
            )
            raise AssertionError("expected CoreError")
        except CoreError as exc:
            assert exc.error_code == "MODE_NOT_FOUND"
        assert await convs.get_conversation("c_bad_mode") is None

        # AsyncJobManager complete_task 抛错时 finally 清理孤儿产物
        class _ErrLedger(InMemoryTaskLedgerStore):
            async def complete_task(self, task_uid: str, **kwargs: Any) -> Any:
                raise RuntimeError("db failure")

        class _TxtHandler:
            task_kind = "txt_job"

            async def run(self, task_uid: str, payload: dict[str, Any], ctx: Any, progress: Any) -> ArtifactResult:
                return ArtifactResult(filename="should_delete.txt", mime_type="text/plain", content=b"leak")

        err_ledger = _ErrLedger()
        job_mgr = AsyncJobManager(
            task_ledger=err_ledger,
            artifacts=art_store,
            conversations=convs,
            broker=coord.broker,
        )
        ctx_j = app.create_context(user_id="u1", username="u1")
        t_rec = await job_mgr.submit(handler=_TxtHandler(), task_type="txt_job", title="x", payload={}, ctx=ctx_j)
        await job_mgr.wait_for(t_rec.task_uid)
        assert list((tmp_path / "r2_arts").rglob("should_delete.txt")) == []
        await job_mgr.shutdown(grace_seconds=0.05)

        # ScheduleStore.upsert_job 禁止跨属主覆写 & audit 截断严格不超 PG 列宽
        sched = InMemoryScheduleStore()
        job1 = ScheduledJobRecord(
            job_uid="j_owner",
            name="job",
            interval_seconds=60,
            next_run_at=datetime.now(timezone.utc),
            mode="default",
            prompt="hi",
            owner_id="u1",
        )
        await sched.upsert_job(job1)
        try:
            await sched.upsert_job(job1.model_copy(update={"owner_id": "u2"}))
            raise AssertionError("expected PermissionError")
        except PermissionError:
            pass

        ta = sanitize_turn_audit(
            TurnAuditRecord(
                run_id="r_a",
                conversation_uid="c_a",
                user_id="u1",
                mode="default",
                status="failed",
                guard_verdict="X" * 200,
                fast_lane_route="Y" * 300,
                error_code="E" * 300,
            )
        )
        assert len(ta.guard_verdict or "") <= 64
        assert len(ta.fast_lane_route or "") <= 128
        assert len(ta.error_code or "") <= 128
    finally:
        await coord.shutdown()
        await app.aclose()
        await dummy_llm.aclose()
