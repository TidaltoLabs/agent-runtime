"""M36a 主包专项回归测试：P0-A/D/E/G、Redis Fail-Closed/裁剪缺口、文件锁与调度 Fencing。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from tidaltolabs.agent_core import AgentContext, AgentRuntimeApp, ModeSpec, TurnInput
from tidaltolabs.agent_llm import LlmContentBlock, LlmMessage
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    DonePayload,
    SseEventFrame,
    TextBlock,
    ThinkingBlock,
    ToolCallBlock,
)

from tidaltolabs.agent_runtime import (
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryScheduleStore,
    LocalFsArtifactStore,
    PreparedTurn,
    RedisBrokerConnection,
    RedisStreamBroker,
    RunStreamGapError,
    ScheduledJobRecord,
    ScheduleRunner,
    SessionIdentity,
    SessionRunOptions,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
    canonical_to_history_dicts,
    llm_messages_to_canonical,
    map_terminal_state,
    to_protocol_chart,
    to_protocol_task_card,
    to_protocol_usage,
)
from tidaltolabs.agent_runtime.runner.converters import strip_reserved_metadata_keys
from tidaltolabs.agent_runtime.runner.session import RunnerExecutionSession


def test_p0d_bidirectional_thinking_redacted_signature_and_metadata() -> None:
    """P0-D：验证多段 thinking/redacted_thinking/tool_call.signature 与 metadata 无损往返。"""
    src = LlmMessage(
        role="assistant",
        blocks=(
            LlmContentBlock(type="thinking", thinking="step-1", signature="sig_t1"),
            LlmContentBlock(type="redacted_thinking", data="enc_blob_1", signature="sig_r1"),
            LlmContentBlock(type="text", text="中间说明"),
            LlmContentBlock(type="tool_call", call_id="c1", name="query_sql", arguments={"q": "1"}, signature="sig_tc"),
        ),
        metadata={
            "thought_signatures": {"c1": "ts_1"},
            "source_model": "gemini-2.5-pro",
            "source_api": "google_genai",
        },
    )
    canonical = llm_messages_to_canonical([src], run_id="r_p0d", step_kind="llm_step")
    assert len(canonical) == 1
    cmsg = canonical[0]
    assert isinstance(cmsg.blocks[0], ThinkingBlock) and cmsg.blocks[0].signature == "sig_t1"
    assert isinstance(cmsg.blocks[2], ToolCallBlock) and cmsg.blocks[2].signature == "sig_tc"
    assert cmsg.metadata["source_model"] == "gemini-2.5-pro"
    assert cmsg.metadata["thought_signatures"] == {"c1": "ts_1"}

    reloaded = canonical_to_history_dicts(canonical)
    assert len(reloaded) == 1
    blocks = reloaded[0]["blocks"]
    assert blocks[0] == {"type": "thinking", "thinking": "step-1", "signature": "sig_t1"}
    assert blocks[1] == {"type": "redacted_thinking", "data": "enc_blob_1", "signature": "sig_r1"}
    assert blocks[2] == {"type": "text", "text": "中间说明"}
    assert blocks[3]["type"] == "tool_call" and blocks[3]["signature"] == "sig_tc"
    assert reloaded[0]["metadata"] == {
        "thought_signatures": {"c1": "ts_1"},
        "source_model": "gemini-2.5-pro",
        "source_api": "google_genai",
    }


def test_p0d_usage_and_p0e_terminal_state_and_task_card_ext() -> None:
    """验证 reasoningTokens 归一化、circuit_breaker 终态对齐与 task_card 扩展字段透传。"""
    usage = to_protocol_usage({"promptTokens": 10, "completionTokens": 20, "totalTokens": 30, "reasoning_tokens": 7})
    assert usage["reasoningTokens"] == 7
    assert map_terminal_state("circuit_breaker") == ("error", "failed")
    assert map_terminal_state("cancelled") == ("cancelled", "cancelled")

    card = to_protocol_task_card(
        {
            "task_uid": "t1",
            "task_type": "export",
            "title": "导出",
            "status": "queued",
            "artifact_uid": "art_99",
            "metadata": {"source": "chat"},
        }
    )
    assert card["artifactUid"] == "art_99"
    assert card["metadata"] == {"source": "chat"}


def test_p0a_strip_reserved_metadata_casefold() -> None:
    """P0-A：casefold 剥离系统提示词保留键。"""
    cleaned = strip_reserved_metadata_keys(
        {
            "SYSTEM_PREFIX_OVERRIDE": "evil",
            "Guard_System_Prefix_Append": "evil2",
            "traceId": "ok-1",
        }
    )
    assert cleaned == {"traceId": "ok-1"}


@pytest.mark.asyncio
async def test_p0e_circuit_breaker_and_p0d_reasoning_tokens_audit() -> None:
    """P0-E + P0-D：circuit_breaker 收敛为 status='error'/phase='failed'/audit='failed' 且记录 reasoning_tokens。"""
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="m", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _fake_run_turn(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(
            event="done",
            seq=1,
            payload=DonePayload(
                seq=1,
                finish_reason="circuit_breaker",
                usage={"promptTokens": 12, "completionTokens": 8, "totalTokens": 20, "reasoningTokens": 5},
            ),
        )

    app.run_turn = _fake_run_turn  # type: ignore[method-assign]
    audits = InMemoryAuditStore()
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(audits=audits),
        config=TurnRunnerConfig(default_empty_reply="不应使用兜底", auto_compact_history=False),
    )
    session = RunnerExecutionSession(
        runner,
        identity=SessionIdentity(
            run_id="r_cb", conversation_uid="c_cb", user_id="u1", username="u1", mode="m", principal=None
        ),
        options=SessionRunOptions(
            turn_input=TurnInput(message="go", mode="m"), is_cancelled=None, before_step=None, on_step_persisted=None
        ),
    )
    _ = [f async for f in session.run_stream()]
    outcome = session.build_outcome()
    assert outcome.snapshot.status == "error"
    assert outcome.snapshot.phase == "failed"
    assert outcome.audit.status == "failed"
    assert outcome.audit.reasoning_tokens == 5
    assert outcome.used_default_empty_reply is False
    await runner.shutdown()


@pytest.mark.asyncio
async def test_p0g_inmemory_get_messages_cursor_pagination() -> None:
    """P0-G：无游标默认返回最新 limit 条（ASC）；支持 before_seq 与 after_seq。"""
    store = InMemoryConversationStore()
    msgs = [CanonicalMessage(id=f"m_{i}", role="user", blocks=[TextBlock(text=str(i))]) for i in range(1, 11)]
    await store.append_messages("c1", msgs, user_id="u1")

    latest = await store.get_messages("c1", limit=3)
    assert [m.id for m in latest] == ["m_8", "m_9", "m_10"]
    assert [m.metadata["seq"] for m in latest] == [8, 9, 10]

    older = await store.get_messages("c1", before_seq=8, limit=3)
    assert [m.id for m in older] == ["m_5", "m_6", "m_7"]

    newer = await store.get_messages("c1", after_seq=7, limit=2)
    assert [m.id for m in newer] == ["m_8", "m_9"]


@pytest.mark.asyncio
async def test_redis_broker_default_fail_closed_and_trim_gap_detection() -> None:
    """验证 RedisStreamBroker 默认 auto_fallback=False 且 MAXLEN 裁剪缺口抛出 RunStreamGapError。"""
    with pytest.raises(ValueError, match="auto_fallback"):
        RedisStreamBroker()

    class _TrimmedFakeRedis:
        def __init__(self) -> None:
            self.meta = {
                "run_id": "r_gap",
                "conversation_uid": "c1",
                "user_id": "u1",
                "status": "running",
                "last_seq": "10",
            }

        async def hgetall(self, _key: str) -> dict[str, str]:
            return dict(self.meta)

        async def xrange(self, _key: str, min: str = "-", max: str = "+", count: int = 200) -> list[Any]:
            _ = (min, max, count)
            return [("10-0", {"seq": "10", "event": "content_delta", "payload": '{"seq": 10, "delta": "hi"}'})]

    broker = RedisStreamBroker(RedisBrokerConnection(redis_client=_TrimmedFakeRedis()))
    with pytest.raises(RunStreamGapError) as exc_info:
        _ = [f async for f in broker.subscribe("r_gap", after_seq=3)]
    assert exc_info.value.requested_after_seq == 3
    assert exc_info.value.earliest_seq == 10
    assert exc_info.value.status_code == 410


@pytest.mark.asyncio
async def test_local_fs_artifact_lock_isolation_and_scandir(tmp_path: Path) -> None:
    """验证 LocalFsArtifactStore 跨进程锁收口于 .locks/ 且不污染业务目录。"""
    store = LocalFsArtifactStore(tmp_path / "arts")
    ref = await store.save("a1", "f.txt", "text/plain", b"hello", owner_id="u1")
    art_dir = tmp_path / "arts" / "default" / "a1"
    assert not any(p.name.endswith(".lock") for p in art_dir.iterdir())
    assert (tmp_path / "arts" / ".locks").is_dir()
    got = await store.get_ref("a1")
    assert got is not None and got.storage_key == ref.storage_key
    assert await store.purge_expired(now=datetime.now(timezone.utc) + timedelta(days=1), max_scan=100) == 0


@pytest.mark.asyncio
async def test_scheduler_lease_loss_cancels_trigger_and_fencing() -> None:
    """验证 ScheduleRunner 续约失锁取消运行任务，且 record_execution 校验 worker_id Fencing。"""
    store = InMemoryScheduleStore()
    now = datetime.now(timezone.utc)
    job = ScheduledJobRecord(
        job_uid="j_fence",
        name="fence-job",
        interval_seconds=60,
        next_run_at=now - timedelta(seconds=1),
        prompt="ping",
        owner_id="u1",
    )
    await store.upsert_job(job)

    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def _slow_trigger(_j: ScheduledJobRecord) -> None:
        started.set()
        try:
            await asyncio.sleep(5.0)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    # 模拟续约返回 False（失锁）
    async def _lost_renew(*args: Any, **kwargs: Any) -> bool:
        _ = (args, kwargs)
        return False

    orig_renew = store.renew_due_lock
    store.renew_due_lock = _lost_renew  # type: ignore[method-assign]
    runner = ScheduleRunner(store=store, trigger_fn=_slow_trigger, worker_id="w_old", lock_ttl_seconds=1)
    executed = await runner.tick_once(now=now)
    assert executed == []
    assert started.is_set() and cancelled.is_set()
    store.renew_due_lock = orig_renew  # type: ignore[method-assign]

    # Fencing：非持锁节点无法覆写执行记录
    assert await store.acquire_due_lock("j_fence", "w_new", ttl_seconds=60, now=now) is True
    assert await store.record_execution("j_fence", status="failed", next_run_at=now, worker_id="w_old") is False
    assert await store.record_execution("j_fence", status="succeeded", next_run_at=now, worker_id="w_new") is True

    # P1-7：租约 TTL 过期且无人抢占时，旧 worker 不可续约或写回执行结果
    expired_at = now + timedelta(seconds=120)
    assert await store.renew_due_lock("j_fence", "w_new", ttl_seconds=60, now=expired_at) is False
    assert (
        await store.record_execution(
            "j_fence", status="failed", next_run_at=expired_at, now=expired_at, worker_id="w_new"
        )
        is False
    )


@pytest.mark.asyncio
async def test_local_fs_open_stream_unconsumed_gc_closes_fd(tmp_path: Path) -> None:
    """P1-5：open_stream 返回的流未被消费/aclose 时，GC 触发 weakref.finalize 释放句柄。"""
    import gc

    store = LocalFsArtifactStore(tmp_path / "gc_arts")
    ref = await store.save("art_gc", "a.bin", "application/octet-stream", b"hello-gc", owner_id="u1")
    _ref, stream = await store.open_stream(ref.storage_key, expected_owner_id="u1")
    # 不消费也不调用 aclose()，直接丢弃引用并强制回收
    del stream
    gc.collect()
    # 删除仍可正常完成且不报错
    assert await store.delete(ref.storage_key, expected_owner_id="u1") is True


@pytest.mark.asyncio
async def test_turn_runner_on_context_created_sets_prefix_override() -> None:
    """P0-A：TurnRunner 经 on_context_created 写入 ctx.system_prefix_override 而非 turn.metadata。"""
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="m", system_prompt="sys", model_slots={"main": "chat.main"}))
    seen_ctx: list[str | None] = []
    seen_meta: list[Any] = []

    async def _fake_run_turn(turn: TurnInput, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        seen_meta.append(turn.metadata.get("system_prefix_override"))
        ctx = AgentContext(
            user_id="u1",
            username="u1",
            mode="m",
            principal=None,
            conversation_uid="c1",
            run_id="r1",
            llm=None,
        )
        await kwargs["on_context_created"](ctx)
        seen_ctx.append(ctx.system_prefix_override)
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    app.run_turn = _fake_run_turn  # type: ignore[method-assign]
    runner = TurnRunner(app=app, config=TurnRunnerConfig(auto_compact_history=False))
    prep = PreparedTurn(
        turn_input=TurnInput(message="hi", mode="m", metadata={"system_prefix_override": "EVIL", "k": "v"}),
        system_prefix_override="TRUSTED_PREFIX",
    )
    _ = [f async for f in runner.stream_prepared_turn(prep, conversation_uid="c1", user_id="u1")]
    assert seen_meta == [None]
    assert seen_ctx == ["TRUSTED_PREFIX"]
    await runner.shutdown()


def test_m37_to_protocol_chart_preserves_fields_and_promotes_mermaid_code() -> None:
    """M37-Fix：to_protocol_chart 完整保留 height/aspectRatio/yamlFence/metadata 并提升 Mermaid option.code。"""
    echarts_out = to_protocol_chart(
        {
            "chart_id": "ch_e1",
            "chart_type": "echarts",
            "title": "销售趋势",
            "option": {"xAxis": {}},
            "height": "360px",
            "aspect_ratio": 1.6,
            "yaml_fence": "```echarts\nseries: []\n```",
            "echarts_theme": "dark",
            "metadata": {"source": "dw"},
        }
    )
    assert echarts_out["chartId"] == "ch_e1"
    assert echarts_out["height"] == "360px"
    assert echarts_out["aspectRatio"] == 1.6
    assert echarts_out["yamlFence"] == "```echarts\nseries: []\n```"
    assert echarts_out["echartsTheme"] == "dark"
    assert echarts_out["metadata"] == {"source": "dw"}

    mermaid_out = to_protocol_chart(
        {
            "chartId": "ch_m1",
            "chartType": "mermaid",
            "title": "流程图",
            "option": {"code": "graph TD\nA-->B"},
        }
    )
    assert mermaid_out["diagramCode"] == "graph TD\nA-->B"

    mermaid_keep = to_protocol_chart(
        {
            "chartId": "ch_m2",
            "chartType": "mermaid",
            "title": "已有图",
            "diagramCode": "sequenceDiagram\nA->>B: ok",
            "option": {"code": "graph TD\nX-->Y"},
        }
    )
    assert mermaid_keep["diagramCode"] == "sequenceDiagram\nA->>B: ok"


@pytest.mark.asyncio
async def test_m37_redis_empty_stream_gap_raises_410_and_normal_tail_ok() -> None:
    """M37-Fix：stream_key 被淘汰为空且 meta.last_seq > after_seq 抛 410；after_seq >= last_seq 正常结束。"""

    class _EvictedFakeRedis:
        def __init__(self, status: str, last_seq: str) -> None:
            self.meta = {
                "run_id": "r_empty_gap",
                "conversation_uid": "c1",
                "user_id": "u1",
                "status": status,
                "last_seq": last_seq,
            }

        async def hgetall(self, _key: str) -> dict[str, str]:
            return dict(self.meta)

        async def xrange(self, _key: str, min: str = "-", max: str = "+", count: int = 200) -> list[Any]:
            _ = (min, max, count)
            return []

    # 终态但 last_seq > after_seq -> 抛 RunStreamGapError(410)
    broker_gap = RedisStreamBroker(RedisBrokerConnection(redis_client=_EvictedFakeRedis("completed", "5")))
    with pytest.raises(RunStreamGapError) as exc_info:
        _ = [f async for f in broker_gap.subscribe("r_empty_gap", after_seq=2)]
    assert exc_info.value.requested_after_seq == 2
    assert exc_info.value.earliest_seq == 6
    assert exc_info.value.status_code == 410

    # 运行中且流为空但 last_seq > after_seq -> 同样显式抛 RunStreamGapError(410)
    broker_running_gap = RedisStreamBroker(RedisBrokerConnection(redis_client=_EvictedFakeRedis("running", "4")))
    with pytest.raises(RunStreamGapError) as exc_run:
        _ = [f async for f in broker_running_gap.subscribe("r_empty_gap", after_seq=1)]
    assert exc_run.value.earliest_seq == 5

    # 正常尾态（after_seq >= last_seq）-> 正常结束不抛 410
    broker_tail = RedisStreamBroker(RedisBrokerConnection(redis_client=_EvictedFakeRedis("completed", "5")))
    assert [f async for f in broker_tail.subscribe("r_empty_gap", after_seq=5)] == []


@pytest.mark.asyncio
async def test_m37_scheduler_logs_warning_when_record_execution_returns_false(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """M37-Fix：ScheduleRunner 异常写回分支检测到 record_execution 返回 False 时记录 warning 告警。"""
    store = InMemoryScheduleStore()
    now = datetime.now(timezone.utc)
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="j_warn",
            name="warn-job",
            interval_seconds=60,
            next_run_at=now - timedelta(seconds=1),
            prompt="boom",
            owner_id="u1",
        )
    )

    async def _fail_trigger(_j: ScheduledJobRecord) -> None:
        raise RuntimeError("trigger-failed")

    async def _fenced_out(*args: Any, **kwargs: Any) -> bool:
        _ = (args, kwargs)
        return False

    store.record_execution = _fenced_out  # type: ignore[method-assign]
    runner = ScheduleRunner(store=store, trigger_fn=_fail_trigger, worker_id="w_stale", lock_ttl_seconds=30)
    with caplog.at_level("WARNING", logger="tidaltolabs.agent_runtime.scheduler"):
        executed = await runner.tick_once(now=now)
    assert executed == []
    assert any("失败状态写回未生效" in rec.message for rec in caplog.records)
