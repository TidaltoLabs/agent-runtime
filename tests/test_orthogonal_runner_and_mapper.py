"""维度 1 纯执行微内核 TurnRunner、正交窄端口、EventToFrameMapper 与 subscribe_frames 测试。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    FailurePolicy,
    GuardAllow,
    ModeSpec,
    RiskApprovalBeforeToolHook,
    ToolResult,
    ToolRiskLevel,
    ToolSpec,
    TurnInput,
)
from tidaltolabs.agent_llm import (
    LlmContentBlock,
    LlmKitConfig,
    LlmMessage,
    LlmRouter,
    ModelSpec,
    ProviderConfig,
    RouterOptions,
    SlotBinding,
)
from tidaltolabs.agent_protocol import (
    ALLOWED_EVENTS,
    CanonicalMessage,
    HitlRequestEventPayload,
    PhaseChangedPayload,
    SseEventFrame,
    StepEndPayload,
    StepStartPayload,
    ToolAuditRecord,
    ToolCallBlock,
    ToolResultBlock,
)

from tidaltolabs.agent_runtime import (
    EventToFrameMapper,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    PreparedTurn,
    TurnLifecycleCoordinator,
    TurnLoadRequest,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
    map_finish_reason,
    record_tool_audits_batch,
    to_protocol_chart,
    to_protocol_table,
    to_protocol_task_card,
    to_protocol_usage,
)
from tidaltolabs.agent_runtime.ports import ToolResultUpsertItem, default_upsert_tool_results
from tidaltolabs.agent_runtime.runner.converters import (
    extract_paused_call_id as _extract_paused_call_id,
)
from tidaltolabs.agent_runtime.testing import verify_tool_result_pairing_contract


def _sse_response(chunks: list[dict[str, object]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


def _build_llm(scripted_steps: list[list[dict[str, object]]]) -> LlmRouter:
    idx = {"n": 0}

    async def handler(_request: httpx.Request) -> httpx.Response:
        cur = min(idx["n"], len(scripted_steps) - 1)
        idx["n"] += 1
        return _sse_response(scripted_steps[cur])

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    cfg = LlmKitConfig(
        providers={"p": ProviderConfig(id="p", base_url="http://llm.local/v1")},
        models={
            "p/chat": ModelSpec(
                id="p/chat",
                provider="p",
                model_name="qwen",
                kind="chat",
                api="openai-completions",
            )
        },
        slots={
            "chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/chat"),
            "chat.compactor": SlotBinding(slot="chat.compactor", kind="chat", primary="p/chat"),
        },
    )
    return LlmRouter(cfg, options=RouterOptions(http_client=http))


class _InMemoryPairingStore:
    """面向测试的内存版 C7 ToolResultPairingPort + EmptyReplyFallbackPort + TurnHistoryPort。"""

    def __init__(self) -> None:
        self.messages: dict[str, list[CanonicalMessage]] = {}
        self.repaired_calls: list[tuple[str, str | None]] = []
        self.upserted_calls: list[tuple[str, str]] = []
        self.fallback_reply_to_return: str | None = None
        self.last_fallback_since: datetime | None = None

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
        user_id: str | int | None = None,
    ) -> list[CanonicalMessage]:
        _ = (before_seq, user_id)
        return list(self.messages.get(conversation_uid, []))[-limit:]

    async def append_messages(
        self,
        conversation_uid: str,
        messages: list[CanonicalMessage],
        *,
        user_id: str | int | None = None,
    ) -> int:
        _ = user_id
        bucket = self.messages.setdefault(conversation_uid, [])
        bucket.extend(messages)
        return len(bucket)

    async def repair_paused_siblings(
        self,
        conversation_uid: str,
        *,
        paused_call_id: str | None = None,
        placeholder_content: str = "（该工具调用因人工确认暂停暂未执行。）",
    ) -> int:
        self.repaired_calls.append((conversation_uid, paused_call_id))
        bucket = self.messages.get(conversation_uid, [])
        existing_res_ids = {blk.call_id for m in bucket for blk in m.blocks if isinstance(blk, ToolResultBlock)}
        added = 0
        for m in reversed(bucket):
            tcalls = [b for b in m.blocks if isinstance(b, ToolCallBlock)]
            if tcalls:
                for tc in tcalls:
                    if tc.call_id != paused_call_id and tc.call_id not in existing_res_ids:
                        bucket.append(
                            CanonicalMessage(
                                id=f"ph_{tc.call_id}",
                                role="tool",
                                blocks=[
                                    ToolResultBlock(
                                        call_id=tc.call_id,
                                        name=tc.name,
                                        content=placeholder_content,
                                        is_error=False,
                                    )
                                ],
                            )
                        )
                        added += 1
                break
        return added

    async def upsert_tool_result(
        self,
        conversation_uid: str,
        *,
        call_id: str,
        name: str,
        content: str,
        is_error: bool = False,
    ) -> bool | None:
        self.upserted_calls.append((conversation_uid, call_id))
        bucket = self.messages.setdefault(conversation_uid, [])
        for msg in bucket:
            for idx, blk in enumerate(msg.blocks):
                if isinstance(blk, ToolResultBlock) and blk.call_id == call_id:
                    msg.blocks[idx] = ToolResultBlock(
                        call_id=call_id,
                        name=name,
                        content=content,
                        is_error=is_error,
                    )
                    return True
        bucket.append(
            CanonicalMessage(
                id=f"tr_{call_id}",
                role="tool",
                blocks=[ToolResultBlock(call_id=call_id, name=name, content=content, is_error=is_error)],
            )
        )
        return True

    async def upsert_tool_results(
        self,
        conversation_uid: str,
        items: Sequence[ToolResultUpsertItem],
    ) -> Sequence[bool] | bool | None:
        return await default_upsert_tool_results(self, conversation_uid, items)

    async def find_last_plain_assistant_reply(
        self,
        conversation_uid: str,
        *,
        since: datetime | None = None,
        exclude_texts: Sequence[str] = (),
    ) -> str | None:
        _ = conversation_uid
        self.last_fallback_since = since
        if self.fallback_reply_to_return and self.fallback_reply_to_return not in exclude_texts:
            return self.fallback_reply_to_return
        return None


async def test_turn_runner_inband_execution_without_broker() -> None:
    """验证 TurnRunner 脱离 RunStreamBroker 直驱一轮（IM 网关形态），并校验 TurnRunOutcome 与帧回调。"""
    llm = _build_llm(
        [
            [
                {"choices": [{"index": 0, "delta": {"content": "你好，"}, "finish_reason": None}]},
                {"choices": [{"index": 0, "delta": {"content": "直驱完成。"}, "finish_reason": "stop"}]},
                {
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 6, "total_tokens": 16},
                },
            ]
        ]
    )
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="im", system_prompt="你是IM助手", model_slots={"main": "chat.main"}))

    history = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    runner = TurnRunner(
        app=app, ports=TurnPorts(history=history, audits=audits), config=TurnRunnerConfig(auto_compact_history=False)
    )

    async_consumed: list[SseEventFrame] = []

    async def _consumer(frame: SseEventFrame) -> None:
        async_consumed.append(frame)

    outcome = await runner.run_turn(
        TurnLoadRequest(
            conversation_uid="feishu_chat_1",
            message="hi",
            user_id="ou_123",
            mode="im",
        ),
        frame_consumer=_consumer,
    )
    assert outcome.final_text == "你好，直驱完成。"
    assert outcome.finish_reason == "stop"
    assert outcome.cancelled is False
    assert outcome.audit.status == "succeeded"
    assert any(f.event == "done" for f in async_consumed)

    msgs = await history.get_recent_messages("feishu_chat_1", limit=10)
    assert [m.role for m in msgs] == ["user", "assistant"]
    await runner.shutdown()
    await app.aclose()


async def test_turn_runner_pairing_and_empty_reply_fallback() -> None:
    """验证 ToolResultPairingPort C7 暂停补齐/恢复原地覆写，及 EmptyReplyFallbackPort 空正文兜底复用。"""
    store = _InMemoryPairingStore()
    await verify_tool_result_pairing_contract(
        store, store, conversation_uid="c_contract", check_placeholder_protection=False
    )

    # 模拟 HITL 暂停：一轮产出两枚 tool_call（其中危险操作需审批）
    llm = _build_llm(
        [
            [
                {
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "tool_calls": [
                                    {
                                        "index": 0,
                                        "id": "call_danger",
                                        "type": "function",
                                        "function": {"name": "danger_op", "arguments": "{}"},
                                    },
                                    {
                                        "index": 1,
                                        "id": "call_safe",
                                        "type": "function",
                                        "function": {"name": "safe_op", "arguments": "{}"},
                                    },
                                ]
                            },
                            "finish_reason": None,
                        }
                    ]
                },
                {"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]},
            ]
        ]
    )

    async def _safe_handler(_args: dict[str, Any], _ctx: Any) -> ToolResult:
        return ToolResult(ok=True, text="safe-done")

    async def _danger_handler(_args: dict[str, Any], _ctx: Any) -> ToolResult:
        return ToolResult(ok=True, text="executed")

    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="im_hitl", system_prompt="test", model_slots={"main": "chat.main"}))
    app.register_tool(
        ToolSpec(
            name="danger_op",
            description="needs hitl",
            parameters_schema={"type": "object", "properties": {}},
            handler=_danger_handler,
            risk_level=ToolRiskLevel.APPROVAL_REQUIRED,
        )
    )
    app.register_tool(
        ToolSpec(
            name="safe_op",
            description="safe read",
            parameters_schema={"type": "object", "properties": {}},
            handler=_safe_handler,
            risk_level=ToolRiskLevel.READ,
        )
    )
    app.register_hook(RiskApprovalBeforeToolHook())

    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=store, pairing_port=store, empty_reply_fallback=store),
        config=TurnRunnerConfig(auto_compact_history=False, default_empty_reply="兜底提示文案"),
    )
    pause_outcome = await runner.run_turn(
        TurnLoadRequest(conversation_uid="conv_hitl", message="run both", user_id="u1", mode="im_hitl")
    )
    assert pause_outcome.finish_reason == "hitl_paused"
    assert ("conv_hitl", "call_danger") in store.repaired_calls

    # 测试 EmptyReplyFallbackPort：模拟内核提前中断且未产出任何正文文本帧时，复用最后一条纯正文助手消息
    app2 = AgentRuntimeApp(llm=llm)
    app2.register_mode(ModeSpec(name="m2", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _empty_stream_turn(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        mapper = EventToFrameMapper()
        yield mapper.done(finish_reason="max_steps")

    app2.run_turn = _empty_stream_turn  # type: ignore[method-assign]
    store.fallback_reply_to_return = "历史最后一段纯正文"
    runner2 = TurnRunner(
        app=app2,
        ports=TurnPorts(history=store, empty_reply_fallback=store),
        config=TurnRunnerConfig(auto_compact_history=False, default_empty_reply="固定兜底"),
    )
    fb_outcome = await runner2.run_turn(
        TurnLoadRequest(conversation_uid="conv_fb", message="go", user_id="u1", mode="m2")
    )
    assert fb_outcome.final_text == "历史最后一段纯正文"
    assert fb_outcome.reused_fallback_reply is True
    assert store.last_fallback_since is not None
    # 因为复用既有纯正文，history 中只有 user，没有重复插入 assistant
    assert [m.role for m in await store.get_recent_messages("conv_fb")] == ["user"]

    # 若既无纯正文又无正文输出，则落回 default_empty_reply 且持久写入历史
    store.fallback_reply_to_return = None
    def_outcome = await runner2.run_turn(
        TurnLoadRequest(conversation_uid="conv_fb_default", message="go", user_id="u1", mode="m2")
    )
    assert def_outcome.final_text == "固定兜底"
    assert def_outcome.reused_fallback_reply is False
    assert [m.role for m in await store.get_recent_messages("conv_fb_default")] == ["user", "assistant"]

    await runner.shutdown()
    await runner2.shutdown()
    await app.aclose()
    await app2.aclose()


async def test_event_to_frame_mapper_and_subscribe_frames() -> None:
    """验证 EventToFrameMapper 标准帧构建与 RunStreamBroker.subscribe_frames 强类型消费。"""
    mapper = EventToFrameMapper(run_id="run_abc")
    f1 = mapper.content_delta("hello")
    f2 = mapper.chart(
        {
            "chart_id": "c1",
            "chart_type": "echarts",
            "title": "趋势",
            "option": {"series": []},
        }
    )
    f3 = mapper.table(
        {
            "table_id": "t1",
            "title": "明细",
            "columns": ["部门", "人数"],
            "rows": [["甲", 10]],
        }
    )
    f4 = mapper.task_created(
        {
            "task_uid": "tsk_1",
            "task_type": "excel",
            "title": "导出",
            "status": "pending",
            "summary_payload": {"rows": 10},
        }
    )
    f5 = mapper.done(finish_reason="max_iterations", usage={"prompt_tokens": 5, "completion_tokens": 3})
    f6 = mapper.error("ERR_CODE", "boom", retryable=True)
    f_arr = mapper.map_tables([{"columns": ["A"], "rows": [[1]]}])

    assert [f1.seq, f2.seq, f3.seq, f4.seq, f5.seq, f6.seq, f_arr[0].seq] == [1, 2, 3, 4, 5, 6, 7]
    assert f4.payload.status == "queued"  # type: ignore[union-attr]
    assert f5.payload.finish_reason == "max_steps"  # type: ignore[union-attr]
    assert map_finish_reason("out_of_scope") == "refused"
    assert to_protocol_usage({"promptTokens": 2})["promptTokens"] == 2
    assert to_protocol_chart({"chart_id": "x"})["chartId"] == "x"
    assert to_protocol_table({"columns": ["a"], "rows": []}, "tbl_x")["tableId"] == "tbl_x"
    assert to_protocol_task_card({"task_uid": "u1"})["taskUid"] == "u1"

    broker = InMemoryRunBroker()

    async def _factory(_rid: str) -> AsyncIterator[SseEventFrame]:
        yield f1
        yield f5

    rid = await broker.start_run(conversation_uid="conv_sub", user_id="u1", runner_factory=_factory)
    frames: list[SseEventFrame] = []
    async for frm in broker.subscribe_frames(rid, after_seq=0):
        frames.append(frm)
    assert [f.event for f in frames] == ["content_delta", "done"]
    assert to_protocol_task_card({"task_uid": "u2", "status": "interrupted"})["status"] == "interrupted"
    assert to_protocol_chart({"chart_id": "x2", "echarts_theme": "dark"})["echartsTheme"] == "dark"
    await broker.shutdown()


async def test_cooperative_cancellation_skips_empty_fallback_and_compaction() -> None:
    """验证协同取消（is_cancelled 返回 True）不触发空正文兜底查询、default_empty_reply 与后台摘要压缩。"""
    llm = _build_llm(
        [
            [
                {"choices": [{"index": 0, "delta": {"content": ""}, "finish_reason": None}]},
                {"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]},
            ]
        ]
    )
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))

    history = InMemoryConversationStore()
    audits = InMemoryAuditStore()

    class _TrackerFallback:
        queried = False

        async def find_last_plain_assistant_reply(
            self,
            _conversation_uid: str,
            *,
            since: datetime | None = None,
            exclude_texts: Sequence[str] = (),
        ) -> str | None:
            _ = (since, exclude_texts)
            self.queried = True
            return "历史兜底正文"

    class _CompactionTracker:
        called = 0

        async def get_rolling_summary(self, _conversation_uid: str) -> str | None:
            return None

        async def save_rolling_summary(self, _conversation_uid: str, _rolling_summary: str) -> None:
            self.called += 1

    fallback = _TrackerFallback()
    tracker = _CompactionTracker()
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=history, audits=audits, summary_port=tracker, empty_reply_fallback=fallback),
        config=TurnRunnerConfig(default_empty_reply="默认兜底文案", auto_compact_history=True),
    )
    scheduled_runs: list[str] = []
    runner.schedule_compaction = lambda **kw: scheduled_runs.append(str(kw.get("run_id")))  # type: ignore[method-assign]

    async def _always_cancelled() -> bool:
        return True

    outcome = await runner.run_turn(
        TurnLoadRequest(conversation_uid="conv_cancel_coop", message="hello", user_id="u1", mode="im"),
        is_cancelled=_always_cancelled,
    )
    assert outcome.cancelled is True
    assert outcome.final_text == ""
    assert outcome.reused_fallback_reply is False
    assert fallback.queried is False
    await runner.wait_background_tasks()
    assert tracker.called == 0
    assert scheduled_runs == []

    msgs = await history.get_recent_messages("conv_cancel_coop", limit=10)
    assert [m.role for m in msgs] == ["user"]
    await runner.shutdown()
    await app.aclose()


async def test_frame_consumer_exception_early_exit_flushes_audit_via_aclosing() -> None:
    """验证 frame_consumer 抛异常导致流提前退出时，_aclosing_iter 确定性触发 session 收口与审计落库。"""
    llm = _build_llm(
        [
            [
                {"choices": [{"index": 0, "delta": {"content": "chunk1"}, "finish_reason": None}]},
                {"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]},
            ]
        ]
    )
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))

    history = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    runner = TurnRunner(
        app=app, ports=TurnPorts(history=history, audits=audits), config=TurnRunnerConfig(auto_compact_history=False)
    )

    def _boom_consumer(frame: SseEventFrame) -> None:
        if frame.event == "content_delta":
            raise RuntimeError("consumer aborted")

    with pytest.raises(RuntimeError, match="consumer aborted"):
        await runner.run_turn(
            TurnLoadRequest(conversation_uid="conv_abort", message="hi", user_id="u1", mode="im"),
            frame_consumer=_boom_consumer,
        )

    recorded = await audits.list_turn_audits(conversation_uid="conv_abort")
    assert len(recorded) == 1
    assert recorded[0].status == "failed"
    await runner.shutdown()
    await app.aclose()


async def test_extract_paused_call_id_reused_fallback_snapshot_and_coordinator_proxies() -> None:
    """验证 approval_ request_id 提取、reused_fallback_reply 非正文快照、直调 system_prefix_override 与属性同步。"""
    req = HitlRequestEventPayload(seq=1, request_id="approval_call_hitl_99", kind="approval", prompt="确认?")
    assert _extract_paused_call_id(req, "call_wrong_brother") == "call_hitl_99"
    assert _extract_paused_call_id({"requestId": "approval_call_map"}, "fallback") == "call_map"
    assert _extract_paused_call_id({"requestId": "other"}, "fallback") == "fallback"

    llm = _build_llm(
        [
            [
                {
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "tool_calls": [
                                    {
                                        "index": 0,
                                        "id": "call_step1",
                                        "type": "function",
                                        "function": {"name": "ping_tool", "arguments": "{}"},
                                    }
                                ]
                            },
                            "finish_reason": None,
                        }
                    ]
                },
                {"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]},
            ],
            [
                {"choices": [{"index": 0, "delta": {"content": ""}, "finish_reason": None}]},
                {"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]},
            ],
        ]
    )

    async def _ping_handler(_args: dict[str, Any], _ctx: Any) -> ToolResult:
        return ToolResult(ok=True, text="pong")

    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    app.register_tool(
        ToolSpec(
            name="ping_tool",
            description="ping",
            parameters_schema={"type": "object", "properties": {}},
            handler=_ping_handler,
        )
    )

    history = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    broker = InMemoryRunBroker()
    coord = TurnLifecycleCoordinator(
        app=app,
        broker=broker,
        ports=TurnPorts(history=history),
        config=TurnRunnerConfig(paused_sibling_placeholder="custom-placeholder"),
    )
    assert coord.runner.paused_sibling_placeholder == "custom-placeholder"
    coord.auto_compact_history = False
    coord.history_limit = 12
    assert coord.runner.auto_compact_history is False
    assert coord.runner.history_limit == 12

    class _SimpleFallback:
        async def find_last_plain_assistant_reply(
            self,
            _conversation_uid: str,
            *,
            since: datetime | None = None,
            exclude_texts: Sequence[str] = (),
        ) -> str | None:
            _ = (since, exclude_texts)
            return "先前的回复"

    async def _step_then_max_steps_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        m = EventToFrameMapper()
        yield SseEventFrame(
            event="step_start",
            seq=1,
            payload=StepStartPayload(
                seq=1, step_id="s1", title="执行查询", tool_name="ping_tool", tool_call_id="call_step1"
            ),
        )
        yield SseEventFrame(
            event="step_end",
            seq=2,
            payload=StepEndPayload(seq=2, step_id="s1", status="ok", latency_ms=12, tool_call_id="call_step1"),
        )
        yield m.done(finish_reason="max_steps")

    app.run_turn = _step_then_max_steps_stream  # type: ignore[method-assign]
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=history, audits=audits, empty_reply_fallback=_SimpleFallback()),
        config=TurnRunnerConfig(auto_compact_history=False, persist_empty_deliverable_assistant=True),
    )
    outcome = await runner.run_turn(
        TurnLoadRequest(conversation_uid="conv_reused_steps", message="go", user_id="u1", mode="im")
    )
    assert outcome.reused_fallback_reply is True
    assert outcome.snapshot.steps
    msgs = await history.get_recent_messages("conv_reused_steps", limit=10)
    snap_msgs = [m for m in msgs if m.role == "assistant" and m.metadata.get("reusedFallbackReply") is True]
    assert len(snap_msgs) == 1
    assert snap_msgs[0].blocks == [] and snap_msgs[0].metadata["turnSnapshot"]["steps"]

    # 默认 persist_empty_deliverable_assistant=False 下（IM/C7 宿主）不应追加空 blocks=[] assistant 行
    runner_c7 = TurnRunner(
        app=app,
        ports=TurnPorts(history=history, audits=audits, empty_reply_fallback=_SimpleFallback()),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    outcome_c7 = await runner_c7.run_turn(
        TurnLoadRequest(conversation_uid="conv_reused_c7_no_empty", message="go", user_id="u1", mode="im")
    )
    assert outcome_c7.reused_fallback_reply is True
    msgs_c7 = await history.get_recent_messages("conv_reused_c7_no_empty", limit=10)
    assert not any(m.role == "assistant" and m.blocks == [] for m in msgs_c7)

    # 直接构造 PreparedTurn 调用 stream_prepared_turn 也应注入 system_prefix_override
    from tidaltolabs.agent_core import TurnInput

    llm2 = _build_llm([[{"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}]}]])
    app2 = AgentRuntimeApp(llm=llm2)
    app2.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    runner2 = TurnRunner(
        app=app2, ports=TurnPorts(history=history, audits=audits), config=TurnRunnerConfig(auto_compact_history=False)
    )

    captured_meta_prefix: list[Any] = []
    captured_ctx_prefix: list[Any] = []
    orig_run_turn = app2.run_turn

    def _spy_run_turn(turn: TurnInput, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        captured_meta_prefix.append(turn.metadata.get("system_prefix_override"))
        return orig_run_turn(turn, **kwargs)

    app2.run_turn = _spy_run_turn  # type: ignore[method-assign]
    prep = PreparedTurn(turn_input=TurnInput(message="m", mode="im"), system_prefix_override="CUSTOM_PREFIX")
    _ = [
        frm
        async for frm in runner2.stream_prepared_turn(
            prep,
            conversation_uid="conv_prep",
            user_id="u1",
            on_context_created=lambda ctx: captured_ctx_prefix.append(ctx.system_prefix_override),
        )
    ]
    assert captured_meta_prefix == [None]
    assert captured_ctx_prefix == ["CUSTOM_PREFIX"]

    await runner2.shutdown()
    await app2.aclose()
    await broker.shutdown()
    await runner.shutdown()
    await app.aclose()


@pytest.mark.asyncio
async def test_turn_runner_clears_paused_call_id_on_call_llm_phase() -> None:
    """验证主 Agent 进入 call_llm 阶段时清空残留 blocked tool_call_id，避免误关联后续无 call_id 的暂停。"""
    llm = _build_llm([[{"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}]}]])
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))

    recorded_paused_call_ids: list[str | None] = []

    class _RecordingPairingPort:
        async def repair_paused_siblings(
            self,
            _conversation_uid: str,
            *,
            paused_call_id: str | None = None,
            placeholder_content: str = "",
        ) -> int:
            _ = placeholder_content
            recorded_paused_call_ids.append(paused_call_id)
            return 0

        async def upsert_tool_result(
            self,
            _conversation_uid: str,
            *,
            call_id: str,
            name: str,
            content: str,
            is_error: bool = False,
        ) -> bool:
            _ = (call_id, name, content, is_error)
            return False

        async def upsert_tool_results(
            self,
            conversation_uid: str,
            items: Sequence[ToolResultUpsertItem],
        ) -> list[bool]:
            return await default_upsert_tool_results(self, conversation_uid, items)

    async def _scripted_frames(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        m = EventToFrameMapper()
        yield SseEventFrame(
            event="step_end",
            seq=1,
            payload=StepEndPayload(seq=1, step_id="s1", status="blocked", latency_ms=5, tool_call_id="stale_call_1"),
        )
        yield SseEventFrame(
            event="phase_changed",
            seq=2,
            payload=PhaseChangedPayload(seq=2, from_phase="act_tools", to_phase="call_llm", is_subagent=False),
        )
        yield SseEventFrame(
            event="hitl_request",
            seq=3,
            payload=HitlRequestEventPayload(seq=3, request_id="ap_without_call_id", kind="approval", prompt="确认"),
        )
        yield m.done(finish_reason="hitl_paused")

    app.run_turn = _scripted_frames  # type: ignore[method-assign]
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=InMemoryConversationStore(), pairing_port=_RecordingPairingPort()),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    outcome = await runner.run_turn(
        TurnLoadRequest(conversation_uid="conv_call_llm_reset", message="go", user_id="u1", mode="im")
    )
    assert outcome.pending_hitl is not None
    assert recorded_paused_call_ids == [None]

    await runner.shutdown()
    await app.aclose()


@pytest.mark.asyncio
async def test_turn_runner_b11_per_turn_llm_budget_metadata_refused_and_fallback_since() -> None:
    """验证 b11：per-turn llm、动态预算、system_prefix_override、metadata 回传、refused 排除与 fallback_since。"""
    from tidaltolabs.agent_core import GuardRefuse, TurnInput

    seen_prompts: list[str] = []
    seen_models: list[str] = []

    def _override_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        seen_models.append(str(body.get("model")))
        sys_msgs = [m.get("content") for m in body.get("messages", []) if m.get("role") == "system"]
        seen_prompts.append(str(sys_msgs[0] if sys_msgs else ""))
        sse = (
            'data: {"choices":[{"index":0,"delta":{"content":"b11-ok"}}]}\n\n'
            'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
            "data: [DONE]\n\n"
        )
        return httpx.Response(200, text=sse, headers={"content-type": "text/event-stream"})

    default_llm = _build_llm(
        [[{"choices": [{"index": 0, "delta": {"content": "should-not-run"}, "finish_reason": "stop"}]}]]
    )
    override_cfg = LlmKitConfig(
        providers={"p": ProviderConfig(id="p", base_url="https://api.local/v1")},
        models={
            "p/m": ModelSpec(id="p/m", provider="p", model_name="per-turn-model", kind="chat", api="openai-completions")
        },
        slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/m")},
    )
    override_hc = httpx.AsyncClient(transport=httpx.MockTransport(_override_handler))
    override_llm = LlmRouter(override_cfg, options=RouterOptions(http_client=override_hc))

    app = AgentRuntimeApp(llm=default_llm)
    app.register_mode(ModeSpec(name="im", system_prompt="DEFAULT_SYS", model_slots={"main": "chat.main"}))

    class _DynamicLoader:
        async def load_turn(self, request: TurnLoadRequest) -> PreparedTurn:
            _ = request
            return PreparedTurn(
                turn_input=TurnInput(message="你好", mode="im"),
                system_prefix_override="DYNAMIC_SYSTEM_PREFIX",
                context_window=64000,
                micro_compact_trigger_tokens=12000,
                overflow_hard_limit_tokens=48000,
            )

    history = InMemoryConversationStore()
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=history, context_loader=_DynamicLoader()),
        config=TurnRunnerConfig(auto_compact_history=False, persist_final_assistant=False),
    )

    seen_created_ctx: list[Any] = []
    seen_budget_kwargs: list[dict[str, Any]] = []
    orig_app_run_turn = app.run_turn

    def _spy_budget_run_turn(turn: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        seen_budget_kwargs.append(
            {
                "context_window": kwargs.get("context_window"),
                "micro_compact_trigger_tokens": kwargs.get("micro_compact_trigger_tokens"),
                "overflow_hard_limit_tokens": kwargs.get("overflow_hard_limit_tokens"),
            }
        )
        return orig_app_run_turn(turn, **kwargs)

    app.run_turn = _spy_budget_run_turn  # type: ignore[method-assign]

    def _on_ctx(ctx: Any) -> None:
        seen_created_ctx.append(ctx)
        ctx.metadata["card_message_id"] = "om_card_123"

    outcome = await runner.run_turn(
        TurnLoadRequest(conversation_uid="conv_b11_1", message="你好", user_id="u1", mode="im"),
        llm=override_llm,
        on_context_created=_on_ctx,
    )
    assert outcome.final_text == "b11-ok"
    assert outcome.metadata.get("card_message_id") == "om_card_123"
    assert seen_budget_kwargs == [
        {
            "context_window": 64000,
            "micro_compact_trigger_tokens": 12000,
            "overflow_hard_limit_tokens": 48000,
        }
    ]
    assert seen_models == ["per-turn-model"]
    assert seen_prompts == ["DYNAMIC_SYSTEM_PREFIX"]

    # 验证 _filter_optional_kwargs 正确跳过 POSITIONAL_ONLY 参数而不抛 TypeError
    from tidaltolabs.agent_runtime.runner.converters import (
        filter_optional_kwargs as _filter_optional_kwargs,
    )

    def _pos_only_stub(llm: Any, /, context_window: int | None = None) -> None:
        _ = (llm, context_window)

    assert _filter_optional_kwargs(_pos_only_stub, {"llm": "x", "context_window": 100}) == {"context_window": 100}
    # persist_final_assistant=False 时不再向 CanonicalHistory 追加终版 assistant 消息
    assert not any(m.role == "assistant" for m in await history.get_recent_messages("conv_b11_1", limit=10))

    # 验证 refused 终态不误触发空正文兜底 / default_empty_reply 且不写空 blocks=[] 行
    class _RefuseGuard:
        order = 1
        failure_policy: FailurePolicy = "fail_closed"

        async def evaluate(self, _turn: Any, _mode: Any, _ctx: Any) -> GuardRefuse:
            return GuardRefuse(error_code="POLICY_BLOCK", message="")

    refuse_app = AgentRuntimeApp(llm=default_llm)
    refuse_app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    refuse_app.pipeline.register(_RefuseGuard())

    seen_since: list[datetime | None] = []

    class _FallbackRecorder:
        async def find_last_plain_assistant_reply(
            self,
            _conversation_uid: str,
            *,
            since: datetime | None = None,
            exclude_texts: Sequence[str] = (),
        ) -> str | None:
            _ = exclude_texts
            seen_since.append(since)
            return "不应被拒答复用的兜底"

    refuse_runner = TurnRunner(
        app=refuse_app,
        ports=TurnPorts(history=history, empty_reply_fallback=_FallbackRecorder()),
        config=TurnRunnerConfig(default_empty_reply="通用兜底", auto_compact_history=False),
    )
    refuse_outcome = await refuse_runner.run_turn(
        TurnLoadRequest(conversation_uid="conv_b11_refuse", message="禁止内容", user_id="u1", mode="im")
    )
    assert refuse_outcome.audit.status == "refused"
    assert refuse_outcome.final_text == ""
    assert seen_since == []
    assert not any(m.role == "assistant" for m in await history.get_recent_messages("conv_b11_refuse", limit=10))

    # 验证 fallback_since 显式透传给 EmptyReplyFallbackPort
    custom_since = datetime.now(timezone.utc) - timedelta(minutes=5)

    async def _empty_done(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield EventToFrameMapper().done(finish_reason="stop")

    refuse_app2 = AgentRuntimeApp(llm=default_llm)
    refuse_app2.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    refuse_app2.run_turn = _empty_done  # type: ignore[method-assign]
    fb_runner = TurnRunner(
        app=refuse_app2,
        ports=TurnPorts(history=history, empty_reply_fallback=_FallbackRecorder()),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    fb_outcome = await fb_runner.run_turn(
        TurnLoadRequest(
            conversation_uid="conv_b11_fb_since",
            message="hi",
            user_id="u1",
            mode="im",
            fallback_since=custom_since,
        )
    )
    assert fb_outcome.final_text == "不应被拒答复用的兜底"
    assert seen_since == [custom_since]

    await override_hc.aclose()
    await runner.shutdown()
    await app.aclose()
    await refuse_runner.shutdown()
    await refuse_app.aclose()
    await fb_runner.shutdown()
    await refuse_app2.aclose()


@pytest.mark.asyncio
async def test_b12_runner_guard_prefix_and_async_context_hook() -> None:
    """校验 b12 守卫 system_prefix_append 拼接与异步 on_context_created 钩子。"""
    seen_systems: list[str] = []

    def _per_turn_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        for msg in body.get("messages", []):
            if msg.get("role") == "system":
                seen_systems.append(str(msg.get("content", "")))
        sse = (
            'data: {"choices":[{"index":0,"delta":{"content":"OK_B12"}}]}\n\n'
            'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'
            "data: [DONE]\n\n"
        )
        return httpx.Response(200, text=sse, headers={"content-type": "text/event-stream"})

    per_turn_hc = httpx.AsyncClient(transport=httpx.MockTransport(_per_turn_handler))
    per_turn_llm = LlmRouter(
        LlmKitConfig(
            providers={"p": ProviderConfig(id="p", base_url="https://api.local/v1")},
            models={
                "p/m": ModelSpec(
                    id="p/m", provider="p", model_name="per-turn-model", kind="chat", api="openai-completions"
                )
            },
            slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/m")},
        ),
        options=RouterOptions(http_client=per_turn_hc),
    )

    class _AppendGuardHook:
        order = 1
        failure_policy: FailurePolicy = "fail_open"

        async def evaluate(self, _turn: Any, _mode: Any, _ctx: Any) -> GuardAllow:
            return GuardAllow(system_prefix_append="[群历史] 小明问了Q1")

    class _HostPrefixLoader:
        async def load_turn(self, _request: TurnLoadRequest) -> PreparedTurn:
            return PreparedTurn(
                turn_input=TurnInput(message="hello", mode="im"),
                system_prefix_override="HOST_PREFIX",
            )

    app_no_llm = AgentRuntimeApp(llm=None)
    app_no_llm.register_mode(ModeSpec(name="im", system_prompt="DEFAULT_SYS", model_slots={"main": "chat.main"}))
    app_no_llm.pipeline.register(_AppendGuardHook())

    ctx_hooks_seen: list[str] = []

    async def _async_ctx_hook(ctx: AgentContext) -> None:
        await asyncio.sleep(0)
        ctx_hooks_seen.append(ctx.run_id)

    runner = TurnRunner(
        app=app_no_llm,
        ports=TurnPorts(context_loader=_HostPrefixLoader()),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    try:
        outcome = await runner.run_turn(
            TurnLoadRequest(conversation_uid="conv_b12_guard", message="hello", user_id="u1", mode="im"),
            llm=per_turn_llm,
            on_context_created=_async_ctx_hook,
        )
        assert outcome.final_text == "OK_B12"
        assert outcome.used_default_empty_reply is False
        assert outcome.reused_fallback_reply is False
        assert len(ctx_hooks_seen) == 1
        assert seen_systems and "HOST_PREFIX" in seen_systems[-1] and "[群历史] 小明问了Q1" in seen_systems[-1]
    finally:
        await per_turn_hc.aclose()
        await runner.shutdown()
        await app_no_llm.aclose()


@pytest.mark.asyncio
async def test_b12_runner_pairing_dedupe_and_default_empty_reply() -> None:
    """校验 pairing_port 去重不双写 tool_results 与 used_default_empty_reply 标志。"""
    upserted: list[str] = []
    forwarded_steps: list[tuple[str, int]] = []

    class _PairingPort:
        async def repair_paused_siblings(
            self,
            _conversation_uid: str,
            *,
            paused_call_id: str | None = None,
            placeholder_content: str = "（该工具调用因人工确认暂停暂未执行。）",
        ) -> int:
            _ = (paused_call_id, placeholder_content)
            return 0

        async def upsert_tool_result(
            self,
            _conversation_uid: str,
            *,
            call_id: str,
            name: str,
            content: str,
            is_error: bool = False,
        ) -> bool | None:
            _ = (name, content, is_error)
            upserted.append(call_id)
            return True

        async def upsert_tool_results(
            self,
            conversation_uid: str,
            items: Sequence[ToolResultUpsertItem],
        ) -> list[bool]:
            return await default_upsert_tool_results(self, conversation_uid, items)

    async def _fake_tool_stream(*_args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        cb = kwargs.get("on_step_persisted")
        assert cb is not None
        res = cb(
            [
                LlmMessage(
                    role="tool",
                    blocks=(LlmContentBlock(type="tool_result", call_id="call_1", name="sql", content="result_1"),),
                )
            ],
            "tool_results",
        )
        if asyncio.iscoroutine(res):
            await res
        yield EventToFrameMapper().content_delta("done")
        yield EventToFrameMapper().done(finish_reason="stop")

    fake_app = AgentRuntimeApp(llm=None)
    fake_app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    fake_app.run_turn = _fake_tool_stream  # type: ignore[method-assign]
    dedupe_history = InMemoryConversationStore()
    dedupe_runner = TurnRunner(
        app=fake_app,
        ports=TurnPorts(history=dedupe_history, pairing_port=_PairingPort()),
        config=TurnRunnerConfig(dedupe_paired_tool_results=True, auto_compact_history=False),
    )

    async def _on_step(msgs: Sequence[LlmMessage], kind: str) -> None:
        forwarded_steps.append((kind, len(msgs)))

    # 验证 used_default_empty_reply 在 default_empty_reply 兜底时为 True
    async def _empty_stream(*_args: Any, **_kwargs: Any) -> AsyncIterator[SseEventFrame]:
        yield EventToFrameMapper().done(finish_reason="stop")

    empty_app = AgentRuntimeApp(llm=None)
    empty_app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    empty_app.run_turn = _empty_stream  # type: ignore[method-assign]
    empty_runner = TurnRunner(
        app=empty_app,
        ports=TurnPorts(history=dedupe_history),
        config=TurnRunnerConfig(default_empty_reply="默认兜底", auto_compact_history=False),
    )

    try:
        await dedupe_runner.run_turn(
            TurnLoadRequest(conversation_uid="conv_dedupe", message="q", user_id="u1", mode="im"),
            on_step_persisted=_on_step,
        )
        assert upserted == ["call_1"]
        assert forwarded_steps == []

        empty_outcome = await empty_runner.run_turn(
            TurnLoadRequest(conversation_uid="conv_default_empty", message="q", user_id="u1", mode="im"),
        )
        assert empty_outcome.final_text == "默认兜底"
        assert empty_outcome.used_default_empty_reply is True
        assert empty_outcome.reused_fallback_reply is False
    finally:
        await dedupe_runner.shutdown()
        await fake_app.aclose()
        await empty_runner.shutdown()
        await empty_app.aclose()


@pytest.mark.asyncio
async def test_b12_runner_timeout_deadline_and_user_cancel() -> None:
    """校验 timeout_seconds 墙钟超时（流/消费者/prepare_turn）、非法 NaN 与用户主动取消。"""
    history = InMemoryConversationStore()

    async def _slow_stream(*_args: Any, **_kwargs: Any) -> AsyncIterator[SseEventFrame]:
        await asyncio.sleep(0.5)
        yield EventToFrameMapper().done(finish_reason="stop")

    slow_app = AgentRuntimeApp(llm=None)
    slow_app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    slow_app.run_turn = _slow_stream  # type: ignore[method-assign]
    timeout_runner = TurnRunner(
        app=slow_app, ports=TurnPorts(history=history), config=TurnRunnerConfig(auto_compact_history=False)
    )

    async def _fast_delta_stream(*_args: Any, **_kwargs: Any) -> AsyncIterator[SseEventFrame]:
        yield EventToFrameMapper().content_delta("partial")
        await asyncio.sleep(0.5)
        yield EventToFrameMapper().done(finish_reason="stop")

    hang_app = AgentRuntimeApp(llm=None)
    hang_app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    hang_app.run_turn = _fast_delta_stream  # type: ignore[method-assign]
    hang_runner = TurnRunner(
        app=hang_app, ports=TurnPorts(history=history), config=TurnRunnerConfig(auto_compact_history=False)
    )

    async def _slow_consumer(_frame: SseEventFrame) -> None:
        await asyncio.sleep(0.5)

    # 验证 prepare_turn 阶段超时同样受 timeout_seconds 总 deadline 覆盖
    class _SlowLoader:
        async def load_turn(self, request: TurnLoadRequest) -> PreparedTurn:
            _ = request
            await asyncio.sleep(0.3)
            return PreparedTurn(turn_input=TurnInput(message="x", mode="im"))

    prep_audits = InMemoryAuditStore()
    prep_timeout_runner = TurnRunner(
        app=slow_app,
        ports=TurnPorts(context_loader=_SlowLoader(), audits=prep_audits),
        config=TurnRunnerConfig(auto_compact_history=False),
    )

    # 对比验证：用户主动取消时 cancelled=True 但 timed_out=False
    async def _cancellable_stream(*_args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        is_c = kwargs.get("is_cancelled")
        if is_c is not None and await is_c():
            yield EventToFrameMapper().done(finish_reason="cancelled")
            return
        yield EventToFrameMapper().done(finish_reason="stop")

    cancel_app = AgentRuntimeApp(llm=None)
    cancel_app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    cancel_app.run_turn = _cancellable_stream  # type: ignore[method-assign]
    cancel_runner = TurnRunner(
        app=cancel_app, ports=TurnPorts(history=history), config=TurnRunnerConfig(auto_compact_history=False)
    )

    try:
        to_outcome = await timeout_runner.run_turn(
            TurnLoadRequest(conversation_uid="conv_timeout", message="q", user_id="u1", mode="im"),
            timeout_seconds=0.05,
        )
        assert to_outcome.cancelled is True
        assert to_outcome.timed_out is True
        assert to_outcome.finish_reason == "cancelled"
        assert to_outcome.audit.status == "cancelled"
        assert to_outcome.audit.error_code == "TURN_TIMEOUT"
        assert to_outcome.audit.reason_detail == "TURN_TIMEOUT"
        assert to_outcome.snapshot.status == "cancelled"

        hang_outcome = await hang_runner.run_turn(
            TurnLoadRequest(conversation_uid="conv_timeout_consumer", message="q", user_id="u1", mode="im"),
            frame_consumer=_slow_consumer,
            timeout_seconds=0.05,
        )
        assert hang_outcome.cancelled is True
        assert hang_outcome.timed_out is True
        assert hang_outcome.audit.status == "cancelled"
        assert hang_outcome.audit.error_code == "TURN_TIMEOUT"
        assert hang_outcome.snapshot.status == "cancelled"
        with pytest.raises(ValueError):
            await hang_runner.run_turn(
                TurnLoadRequest(conversation_uid="conv_timeout_nan", message="q", user_id="u1", mode="im"),
                timeout_seconds=float("nan"),
            )

        prep_outcome = await prep_timeout_runner.run_turn(
            TurnLoadRequest(conversation_uid="conv_prep_timeout", message="q", user_id="u1", mode="im"),
            timeout_seconds=0.05,
        )
        assert prep_outcome.cancelled is True
        assert prep_outcome.timed_out is True
        assert prep_outcome.finish_reason == "cancelled"
        assert prep_outcome.audit.error_code == "TURN_TIMEOUT"
        assert prep_outcome.audit.reason_detail == "TURN_TIMEOUT"
        assert prep_outcome.snapshot.status == "cancelled"
        recorded_prep = await prep_audits.list_turn_audits(conversation_uid="conv_prep_timeout")
        assert any(a.error_code == "TURN_TIMEOUT" and a.status == "cancelled" for a in recorded_prep)

        cancel_outcome = await cancel_runner.run_turn(
            TurnLoadRequest(conversation_uid="conv_user_cancel", message="q", user_id="u1", mode="im"),
            is_cancelled=lambda: asyncio.sleep(0, result=True),
            timeout_seconds=2.0,
        )
        assert cancel_outcome.cancelled is True
        assert cancel_outcome.timed_out is False
    finally:
        await cancel_runner.shutdown()
        await cancel_app.aclose()
        await prep_timeout_runner.shutdown()
        await timeout_runner.shutdown()
        await slow_app.aclose()
        await hang_runner.shutdown()
        await hang_app.aclose()


@pytest.mark.asyncio
async def test_b12_mapper_19_frames_and_batch_audit_fallback() -> None:
    """校验 EventToFrameMapper 全部 19 类 SSE 帧工厂、spaceCode 别名与批量审计降级契约。"""
    mapper = EventToFrameMapper(run_id="r_19")
    frames = [
        mapper.run_started(conversation_uid="c1", mode="data"),
        mapper.thinking_delta("think"),
        mapper.content_delta("hi"),
        mapper.content_reset(reason="rewrite"),
        mapper.context_compacted(before_tokens=100, after_tokens=40, kept_messages=2),
        mapper.step_start(step_id="s1", tool_name="sql", title="查询"),
        mapper.step_retry(step_id="s1", attempt=1, max_attempts=2, reason_code="SYNTAX"),
        mapper.step_end(step_id="s1", status="ok", latency_ms=10),
        mapper.subagent_step(
            parent_step_id="s1",
            subagent_id="sub1",
            subagent_title="分析",
            step_id="ss1",
            status="ok",
            title="完成",
        ),
        mapper.chart({"chartId": "c1", "chartType": "bar", "title": "柱图", "option": {}}),
        mapper.custom_artifact(artifact_id="a1", artifact_type="canvas", title="画布", data={"k": 1}),
        mapper.table({"columns": ["x"], "rows": [], "spaceCode": "org_1", "space_name": "部门"}, table_id="t1"),
        mapper.evidence_meta(citations=[{"title": "doc"}]),
        mapper.hitl_request(request_id="req1", kind="disambiguation", prompt="选一个"),
        mapper.task_created({"taskUid": "tsk1", "taskType": "excel", "title": "导出"}),
        mapper.async_task_updated(task_uid="tsk1", status="succeeded"),
        mapper.phase_changed(from_phase="call_llm", to_phase="done", step=1),
        mapper.done(finish_reason="custom_cb", reason_overrides={"custom_cb": "circuit_breaker"}),
        mapper.error("ERR", "msg"),
    ]
    assert {f.event for f in frames} == set(ALLOWED_EVENTS)
    assert [f.seq for f in frames] == list(range(1, 20))
    assert frames[-2].payload.finish_reason == "circuit_breaker"  # type: ignore[union-attr]
    tbl_norm = to_protocol_table({"columns": ["x"], "rows": [], "spaceCode": "sp1", "spaceName": "域1"}, "t2")
    assert "scopeCode" not in tbl_norm and "scopeName" not in tbl_norm and "exportTicket" not in tbl_norm
    assert tbl_norm["metadata"]["scopeCode"] == "sp1" and tbl_norm["metadata"]["scopeName"] == "域1"
    assert map_finish_reason("custom_x", reason_overrides={"custom_x": "refused"}) == "refused"

    # 验证 record_tool_audits_batch 对未实现批量接口的 AuditSink 自动回退
    class _SingleOnlySink(InMemoryAuditStore):
        record_tool_audits_batch = None  # type: ignore[assignment]

    single_sink = _SingleOnlySink()
    batch_res = await record_tool_audits_batch(
        single_sink,
        [
            ToolAuditRecord(
                audit_uid="aud_fb_1",
                run_id="r_fb",
                conversation_uid="c_fb",
                user_id="u1",
                mode="im",
                step_id="s1",
                phase="act_tools",
                tool_name="demo",
                status="ok",
                ok=True,
            ),
            ToolAuditRecord(
                audit_uid="aud_fb_2",
                run_id="r_fb",
                conversation_uid="c_fb",
                user_id="u1",
                mode="im",
                step_id="s2",
                phase="act_tools",
                tool_name="demo",
                status="ok",
                ok=True,
            ),
        ],
    )
    assert len(batch_res) == 2


async def test_testing_contract_helpers_for_microkernel_ports() -> None:
    """验证 testing.py 三大无表微内核窄端口契约校验套件（Pairing / Fallback / ContextLoader）。"""
    from tidaltolabs.agent_protocol import TextBlock, ToolCallBlock

    from tidaltolabs.agent_runtime.testing import (
        verify_empty_reply_fallback_contract,
        verify_turn_context_loader_contract,
    )

    store = _InMemoryPairingStore()
    await verify_tool_result_pairing_contract(
        store, store, conversation_uid="conv_pair_rc1", check_placeholder_protection=False
    )

    class _ContractFallbackStore(_InMemoryPairingStore):
        async def find_last_plain_assistant_reply(
            self,
            conversation_uid: str,
            *,
            since: datetime | None = None,
            exclude_texts: Sequence[str] = (),
        ) -> str | None:
            msgs = await self.get_recent_messages(conversation_uid, limit=100)
            excluded = set(exclude_texts)
            for msg in reversed(msgs):
                if msg.role != "assistant":
                    continue
                if since is not None and msg.created_at is not None and msg.created_at < since:
                    continue
                if any(isinstance(blk, ToolCallBlock) for blk in msg.blocks):
                    continue
                txt = "".join(blk.text for blk in msg.blocks if isinstance(blk, TextBlock)).strip()
                if txt and txt not in excluded:
                    return txt
            return None

    fb_store = _ContractFallbackStore()
    await verify_empty_reply_fallback_contract(fb_store, history=fb_store, conversation_uid="conv_fb_rc1")

    loader_app = AgentRuntimeApp(llm=None)
    loader_app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    runner = TurnRunner(
        app=loader_app, ports=TurnPorts(history=fb_store), config=TurnRunnerConfig(auto_compact_history=False)
    )
    assert runner.context_loader is not None
    req = TurnLoadRequest(
        conversation_uid="conv_loader_rc1",
        message="hello",
        user_id="u1",
        mode="im",
        persist_user_message=False,
    )
    prepared = await verify_turn_context_loader_contract(runner.context_loader, req)
    assert prepared.turn_input.message == "hello"
    await runner.shutdown()
    await loader_app.aclose()


async def test_turn_runner_batch_upsert_tool_results_and_contract() -> None:
    """验证 ToolResultPairingPort 可选批量 upsert_tool_results 与降级回退契约。"""
    from tidaltolabs.agent_llm import LlmContentBlock, LlmMessage

    from tidaltolabs.agent_runtime.testing import assert_tool_result_pairing_port_batch_contract

    class _BatchPairingStore(_InMemoryPairingStore):
        def __init__(self, mode: str = "seq") -> None:
            super().__init__()
            self.mode = mode
            self.batch_calls: list[list[ToolResultUpsertItem]] = []
            self.single_calls: list[str] = []

        async def upsert_tool_result(
            self,
            conversation_uid: str,
            *,
            call_id: str,
            name: str,
            content: str,
            is_error: bool = False,
        ) -> bool | None:
            self.single_calls.append(call_id)
            return await super().upsert_tool_result(
                conversation_uid,
                call_id=call_id,
                name=name,
                content=content,
                is_error=is_error,
            )

        async def upsert_tool_results(
            self,
            conversation_uid: str,
            items: Sequence[ToolResultUpsertItem],
        ) -> Sequence[bool] | bool | None:
            self.batch_calls.append(list(items))
            if self.mode == "raise":
                raise RuntimeError("boom")
            if self.mode == "all_false":
                return False
            results: list[bool] = []
            for it in items:
                ok = await super().upsert_tool_result(
                    conversation_uid,
                    call_id=it.call_id,
                    name=it.name,
                    content=it.content,
                    is_error=it.is_error,
                )
                results.append(bool(ok))
            return results

    contract_store = _BatchPairingStore(mode="seq")
    await assert_tool_result_pairing_port_batch_contract(
        contract_store,
        contract_store,
        conversation_uid="conv_batch_contract",
    )

    # 验证 TurnRunner 优先走批量路径且仅回退 False 条目
    batch_store = _BatchPairingStore(mode="seq")
    await batch_store.append_messages(
        "conv_batch_runner",
        [
            CanonicalMessage(
                id="asst_b1",
                role="assistant",
                blocks=[
                    ToolCallBlock(call_id="b1", name="t1", arguments={}),
                    ToolCallBlock(call_id="b2", name="t2", arguments={}),
                ],
            )
        ],
    )
    await batch_store.repair_paused_siblings("conv_batch_runner", paused_call_id="b1", placeholder_content="占位")

    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=batch_store, pairing_port=batch_store),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    from tidaltolabs.agent_core import TurnInput

    from tidaltolabs.agent_runtime.runner.config import SessionIdentity, SessionRunOptions
    from tidaltolabs.agent_runtime.runner.session import (
        RunnerExecutionSession as _RunnerExecutionSession,
    )

    sess = _RunnerExecutionSession(
        runner,
        identity=SessionIdentity(
            run_id="r_batch",
            conversation_uid="conv_batch_runner",
            user_id="u1",
            username="u1",
            mode="im",
            principal="u1",
        ),
        options=SessionRunOptions(
            turn_input=TurnInput(message="hi", mode="im"),
            is_cancelled=None,
            before_step=None,
            on_step_persisted=None,
        ),
    )
    await sess._combined_on_step_persisted(
        [
            LlmMessage(
                role="tool",
                blocks=(
                    LlmContentBlock(type="tool_result", call_id="b2", name="t2", content="已覆写"),
                    LlmContentBlock(type="tool_result", call_id="b_new", name="t3", content="需回退"),
                ),
            )
        ],
        "tool_results",
    )
    assert len(batch_store.batch_calls) == 1
    assert batch_store.single_calls == []
    await runner.shutdown()
    await app.aclose()


async def test_turn_runner_parallel_tools_batch_upsert_end_to_end() -> None:
    """端到端验证 TurnRunner.run_turn() 并行执行 2 个只读工具时单次批量调用 upsert_tool_results(len==2)。"""
    from tidaltolabs.agent_core import (
        AgentRuntimeApp,
        ModeSpec,
        ToolResult,
        ToolRiskLevel,
        local_tool,
    )
    from tidaltolabs.agent_llm import (
        ChatStreamChunk,
        LlmContentBlock,
        LlmMessage,
        ToolCall,
    )

    class _FakeParallelLlm:
        def __init__(self) -> None:
            self.calls = 0

        def chat(self, _slot: str) -> Any:
            return self

        def resolve_capability(self, _slot: str) -> dict[str, Any]:
            return {"context_window": 32000}

        async def stream(self, _messages: Any, **_kwargs: Any) -> AsyncIterator[ChatStreamChunk]:
            self.calls += 1
            if self.calls == 1:
                yield ChatStreamChunk(
                    kind="done",
                    tool_calls=(
                        ToolCall(id="c1", name="t_a", arguments={}),
                        ToolCall(id="c2", name="t_b", arguments={}),
                    ),
                    finish_reason="tool_calls",
                )
            else:
                yield ChatStreamChunk(kind="content_delta", delta="完成")
                yield ChatStreamChunk(kind="done", finish_reason="stop")

        async def aclose(self) -> None:
            return None

    class _SpyPairingStore(_InMemoryPairingStore):
        def __init__(self) -> None:
            super().__init__()
            self.batch_calls: list[list[ToolResultUpsertItem]] = []

        async def upsert_tool_results(
            self,
            conversation_uid: str,
            items: Sequence[ToolResultUpsertItem],
        ) -> list[bool]:
            self.batch_calls.append(list(items))
            out: list[bool] = []
            for it in items:
                ok = await super().upsert_tool_result(
                    conversation_uid,
                    call_id=it.call_id,
                    name=it.name,
                    content=it.content,
                    is_error=it.is_error,
                )
                out.append(bool(ok))
            return out

    store = _SpyPairingStore()
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))

    @local_tool(
        name="t_a",
        description="t_a",
        parameters_schema={"type": "object", "properties": {}},
        concurrency_safe=True,
        risk_level=ToolRiskLevel.READ,
    )
    async def _t_a(_args: dict[str, Any], _ctx: Any) -> ToolResult:
        return ToolResult(ok=True, text="ok")

    @local_tool(
        name="t_b",
        description="t_b",
        parameters_schema={"type": "object", "properties": {}},
        concurrency_safe=True,
        risk_level=ToolRiskLevel.READ,
    )
    async def _t_b(_args: dict[str, Any], _ctx: Any) -> ToolResult:
        return ToolResult(ok=True, text="ok")

    app.registry.register(_t_a)
    app.registry.register(_t_b)

    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=store, pairing_port=store),
        config=TurnRunnerConfig(
            persist_intermediate_steps=False,
            persist_final_assistant=False,
            dedupe_paired_tool_results=True,
            auto_compact_history=False,
        ),
    )
    from tidaltolabs.agent_runtime.ports import TurnLoadRequest

    outcome = await runner.run_turn(
        TurnLoadRequest(
            conversation_uid="conv_par_2",
            user_id="u1",
            username="u1",
            message="查两项",
            mode="im",
            principal="u1",
        ),
        llm=_FakeParallelLlm(),
    )
    assert outcome.final_text == "完成"
    assert len(store.batch_calls) == 1
    assert [it.call_id for it in store.batch_calls[0]] == ["c1", "c2"]
    # 断言内部 LlmMessage 辅助类型保持可用
    _ = LlmMessage(role="tool", blocks=(LlmContentBlock(type="tool_result", call_id="x", name="y", content="z"),))
    await runner.shutdown()
    await app.aclose()


async def test_turn_runner_hitl_pause_c1_c2_pairing_and_resume_writeback() -> None:
    """回归：[c1(pause_hitl), c2(unrun)] 搭配 TurnRunner + ToolResultPairingPort。

    断言：
    1) c1 绝未被写入 hitl_paused_skip_reason；
    2) TurnRunner 按 TurnRunnerConfig.paused_sibling_placeholder 向 pairing_port 传入占位（未预写时补齐 c2）；
    3) 模拟审批恢复后 c1 真实结果正确写回。
    """
    from tidaltolabs.agent_core.prompts import DEFAULT_PROMPT_CATALOG

    skip_reason = DEFAULT_PROMPT_CATALOG.hitl_paused_skip_reason
    custom_placeholder = "自定义暂停占位文本"

    class _RecordingPlaceholderStore(_InMemoryPairingStore):
        def __init__(self) -> None:
            super().__init__()
            self.repaired_placeholders: list[tuple[str, str | None, str]] = []

        async def repair_paused_siblings(
            self,
            conversation_uid: str,
            *,
            paused_call_id: str | None = None,
            placeholder_content: str = "（该工具调用因人工确认暂停暂未执行。）",
        ) -> int:
            self.repaired_placeholders.append((conversation_uid, paused_call_id, placeholder_content))
            return await super().repair_paused_siblings(
                conversation_uid,
                paused_call_id=paused_call_id,
                placeholder_content=placeholder_content,
            )

    # 场景 A：真实 AgentRuntimeApp + RiskApprovalBeforeToolHook 触发 [c1(pause_hitl), c2(unrun)]
    llm_a = _build_llm(
        [
            [
                {
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "tool_calls": [
                                    {
                                        "index": 0,
                                        "id": "c1",
                                        "type": "function",
                                        "function": {"name": "danger_op", "arguments": "{}"},
                                    },
                                    {
                                        "index": 1,
                                        "id": "c2",
                                        "type": "function",
                                        "function": {"name": "safe_op", "arguments": "{}"},
                                    },
                                ]
                            },
                            "finish_reason": None,
                        }
                    ]
                },
                {"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]},
            ]
        ]
    )
    app_a = AgentRuntimeApp(llm=llm_a)
    app_a.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _noop_handler(_args: dict[str, Any], _ctx: Any) -> ToolResult:
        return ToolResult(ok=True, text="real-c1-result")

    app_a.register_tool(
        ToolSpec(
            name="danger_op",
            description="danger",
            parameters_schema={"type": "object", "properties": {}},
            handler=_noop_handler,
            risk_level=ToolRiskLevel.APPROVAL_REQUIRED,
        )
    )
    app_a.register_tool(
        ToolSpec(
            name="safe_op",
            description="safe",
            parameters_schema={"type": "object", "properties": {}},
            handler=_noop_handler,
            risk_level=ToolRiskLevel.READ,
        )
    )
    app_a.register_hook(RiskApprovalBeforeToolHook())

    store_a = _RecordingPlaceholderStore()
    runner_a = TurnRunner(
        app=app_a,
        ports=TurnPorts(history=store_a, pairing_port=store_a),
        config=TurnRunnerConfig(
            auto_compact_history=False,
            paused_sibling_placeholder=custom_placeholder,
        ),
    )
    outcome_a = await runner_a.run_turn(
        TurnLoadRequest(conversation_uid="conv_c1_c2_real", message="run", user_id="u1", mode="im")
    )
    assert outcome_a.finish_reason == "hitl_paused"
    assert ("conv_c1_c2_real", "c1", custom_placeholder) in store_a.repaired_placeholders
    results_a = [
        blk
        for msg in store_a.messages["conv_c1_c2_real"]
        for blk in msg.blocks
        if isinstance(blk, ToolResultBlock)
    ]
    c1_results_a = [b for b in results_a if b.call_id == "c1"]
    c2_results_a = [b for b in results_a if b.call_id == "c2"]
    assert c1_results_a == [], "paused call c1 绝不能被写入 hitl_paused_skip_reason 或提前占位"
    assert len(c2_results_a) == 1 and c2_results_a[0].content == skip_reason

    # 模拟审批恢复后写回 c1 真实结果
    assert (
        await store_a.upsert_tool_result(
            "conv_c1_c2_real",
            call_id="c1",
            name="danger_op",
            content="approved-c1-ok",
            is_error=False,
        )
        is True
    )
    after_resume_a = [
        blk
        for msg in store_a.messages["conv_c1_c2_real"]
        for blk in msg.blocks
        if isinstance(blk, ToolResultBlock)
    ]
    assert {b.call_id: b.content for b in after_resume_a} == {
        "c1": "approved-c1-ok",
        "c2": skip_reason,
    }

    # 场景 B：未预先写入 c2 工具结果时，TurnRunner.repair_paused_siblings 必须按 paused_sibling_placeholder 补齐 c2
    llm_b = _build_llm([[{"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}]}]])
    app_b = AgentRuntimeApp(llm=llm_b)
    app_b.register_mode(ModeSpec(name="im", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _paused_without_sibling_result(*_args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        on_step_persisted = kwargs.get("on_step_persisted")
        if on_step_persisted is not None:
            await on_step_persisted(
                [
                    LlmMessage(
                        role="assistant",
                        blocks=(
                            LlmContentBlock(type="tool_call", call_id="c1", name="danger_op", arguments={}),
                            LlmContentBlock(type="tool_call", call_id="c2", name="safe_op", arguments={}),
                        ),
                    )
                ],
                "assistant_tool_calls",
            )
        from tidaltolabs.agent_protocol import DonePayload

        yield SseEventFrame(
            event="hitl_request",
            seq=1,
            payload=HitlRequestEventPayload(seq=1, request_id="approval_c1", kind="approval", prompt="确认"),
        )
        yield SseEventFrame(
            event="done",
            seq=2,
            payload=DonePayload(seq=2, finish_reason="hitl_paused"),
        )

    app_b.run_turn = _paused_without_sibling_result  # type: ignore[method-assign]
    store_b = _RecordingPlaceholderStore()
    runner_b = TurnRunner(
        app=app_b,
        ports=TurnPorts(history=store_b, pairing_port=store_b),
        config=TurnRunnerConfig(
            auto_compact_history=False,
            paused_sibling_placeholder=custom_placeholder,
        ),
    )
    outcome_b = await runner_b.run_turn(
        TurnLoadRequest(conversation_uid="conv_c1_c2_ph", message="run", user_id="u1", mode="im")
    )
    assert outcome_b.finish_reason == "hitl_paused"
    results_b = [
        blk
        for msg in store_b.messages["conv_c1_c2_ph"]
        for blk in msg.blocks
        if isinstance(blk, ToolResultBlock)
    ]
    assert [b for b in results_b if b.call_id == "c1"] == []
    c2_results_b = [b for b in results_b if b.call_id == "c2"]
    assert len(c2_results_b) == 1 and c2_results_b[0].content == custom_placeholder

    assert (
        await store_b.upsert_tool_result(
            "conv_c1_c2_ph",
            call_id="c1",
            name="danger_op",
            content="approved-c1-ok",
            is_error=False,
        )
        is True
    )
    after_resume_b = [
        blk
        for msg in store_b.messages["conv_c1_c2_ph"]
        for blk in msg.blocks
        if isinstance(blk, ToolResultBlock)
    ]
    assert {b.call_id: b.content for b in after_resume_b} == {
        "c1": "approved-c1-ok",
        "c2": custom_placeholder,
    }

    await runner_a.shutdown()
    await runner_b.shutdown()
    await app_a.aclose()
    await app_b.aclose()
