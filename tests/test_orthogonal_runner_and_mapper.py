"""维度 1 纯执行微内核 TurnRunner、正交窄端口、EventToFrameMapper 与 subscribe_frames 测试。"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import Any

import httpx
import pytest
from tidaltolabs.agent_core import (
    AgentRuntimeApp,
    ModeSpec,
    RiskApprovalBeforeToolHook,
    ToolResult,
    ToolRiskLevel,
    ToolSpec,
)
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, SlotBinding
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    HitlRequestEventPayload,
    PhaseChangedPayload,
    SseEventFrame,
    StepEndPayload,
    StepStartPayload,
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
    TurnRunner,
    map_finish_reason,
    to_protocol_chart,
    to_protocol_table,
    to_protocol_task_card,
    to_protocol_usage,
)
from tidaltolabs.agent_runtime.runner import _extract_paused_call_id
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
    return LlmRouter(cfg, http_client=http)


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
    ) -> list[CanonicalMessage]:
        _ = before_seq
        return list(self.messages.get(conversation_uid, []))[-limit:]

    async def append_messages(self, conversation_uid: str, messages: list[CanonicalMessage]) -> int:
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
    runner = TurnRunner(app=app, history=history, audits=audits, auto_compact_history=False)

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
    await verify_tool_result_pairing_contract(store, store, conversation_uid="c_contract")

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
        history=store,
        pairing_port=store,
        empty_reply_fallback=store,
        auto_compact_history=False,
        default_empty_reply="兜底提示文案",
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
        history=store,
        empty_reply_fallback=store,
        auto_compact_history=False,
        default_empty_reply="固定兜底",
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
        history=history,
        audits=audits,
        summary_port=tracker,
        empty_reply_fallback=fallback,
        default_empty_reply="默认兜底文案",
        auto_compact_history=True,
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
    runner = TurnRunner(app=app, history=history, audits=audits, auto_compact_history=False)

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
        history=history,
        paused_sibling_placeholder="custom-placeholder",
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
        history=history,
        audits=audits,
        empty_reply_fallback=_SimpleFallback(),
        auto_compact_history=False,
        persist_empty_deliverable_assistant=True,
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
        history=history,
        audits=audits,
        empty_reply_fallback=_SimpleFallback(),
        auto_compact_history=False,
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
    runner2 = TurnRunner(app=app2, history=history, audits=audits, auto_compact_history=False)

    captured_prefix: list[Any] = []
    orig_run_turn = app2.run_turn

    def _spy_run_turn(turn: TurnInput, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        captured_prefix.append(turn.metadata.get("system_prefix_override"))
        return orig_run_turn(turn, **kwargs)

    app2.run_turn = _spy_run_turn  # type: ignore[method-assign]
    prep = PreparedTurn(turn_input=TurnInput(message="m", mode="im"), system_prefix_override="CUSTOM_PREFIX")
    _ = [frm async for frm in runner2.stream_prepared_turn(prep, conversation_uid="conv_prep", user_id="u1")]
    assert captured_prefix == ["CUSTOM_PREFIX"]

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
        history=InMemoryConversationStore(),
        pairing_port=_RecordingPairingPort(),
        auto_compact_history=False,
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
    from datetime import datetime, timedelta, timezone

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
            "p/m": ModelSpec(
                id="p/m", provider="p", model_name="per-turn-model", kind="chat", api="openai-completions"
            )
        },
        slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/m")},
    )
    override_hc = httpx.AsyncClient(transport=httpx.MockTransport(_override_handler))
    override_llm = LlmRouter(override_cfg, http_client=override_hc)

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
        history=history,
        context_loader=_DynamicLoader(),
        auto_compact_history=False,
        persist_final_assistant=False,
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
    from tidaltolabs.agent_runtime.runner import _filter_optional_kwargs

    def _pos_only_stub(llm: Any, /, context_window: int | None = None) -> None:
        _ = (llm, context_window)

    assert _filter_optional_kwargs(_pos_only_stub, {"llm": "x", "context_window": 100}) == {
        "context_window": 100
    }
    # persist_final_assistant=False 时不再向 CanonicalHistory 追加终版 assistant 消息
    assert not any(m.role == "assistant" for m in await history.get_recent_messages("conv_b11_1", limit=10))

    # 验证 refused 终态不误触发空正文兜底 / default_empty_reply 且不写空 blocks=[] 行
    class _RefuseGuard:
        order = 1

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
        history=history,
        empty_reply_fallback=_FallbackRecorder(),
        default_empty_reply="通用兜底",
        auto_compact_history=False,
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
        history=history,
        empty_reply_fallback=_FallbackRecorder(),
        auto_compact_history=False,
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
