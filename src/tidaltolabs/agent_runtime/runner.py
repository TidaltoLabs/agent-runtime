"""零 Broker 纯执行微内核（TurnRunner）与标准历史上下文装载器（CanonicalHistoryLoader）。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import time
import uuid
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    BeforeStepCallback,
    OnStepPersistedCallback,
    ToolAuditEvent,
    TurnInput,
)
from tidaltolabs.agent_llm import LlmMessage
from tidaltolabs.agent_protocol import (
    ArtifactRefBlock,
    AsyncTaskCreatedPayload,
    CanonicalMessage,
    ContentBlock,
    ContentDeltaPayload,
    ImageBlock,
    PhaseChangedPayload,
    SseEventFrame,
    StepEndPayload,
    TextBlock,
    ThinkingBlock,
    ToolAuditRecord,
    ToolCallBlock,
    ToolResultBlock,
    TurnAuditRecord,
    TurnAuditStatus,
    TurnFrameAccumulator,
    TurnSnapshot,
    normalize_guard_source,
)

from tidaltolabs.agent_runtime.async_runner import AsyncJobManager
from tidaltolabs.agent_runtime.ports import (
    AuditSink,
    EmptyReplyFallbackPort,
    FrameConsumer,
    FrameTransform,
    PreparedTurn,
    SummaryPort,
    ToolResultPairingPort,
    ToolResultUpsertItem,
    TurnContextLoader,
    TurnHistoryPort,
    TurnLoadRequest,
    TurnRunOutcome,
)

logger = logging.getLogger(__name__)


def canonical_to_history_dicts(messages: list[CanonicalMessage]) -> list[dict[str, Any]]:
    """将持久化 CanonicalMessage 列表无损转换为 TurnInput 兼容的历史消息字典。"""
    history: list[dict[str, Any]] = []
    for msg in messages:
        if msg.role not in {"user", "assistant", "tool"}:
            continue
        has_structured_block = any(
            isinstance(blk, (ToolCallBlock, ToolResultBlock, ThinkingBlock, ImageBlock)) for blk in msg.blocks
        )
        if has_structured_block or msg.role == "tool":
            serialized_blocks: list[dict[str, Any]] = []
            for blk in msg.blocks:
                if isinstance(blk, ArtifactRefBlock):
                    serialized_blocks.append({"type": "text", "text": f"[异步产出: {blk.title} ({blk.status})]"})
                else:
                    serialized_blocks.append(blk.model_dump(by_alias=True, exclude_none=True))
            if serialized_blocks:
                history.append({"role": msg.role, "blocks": serialized_blocks})
            continue

        parts: list[str] = []
        for blk in msg.blocks:
            if isinstance(blk, TextBlock) and blk.text.strip():
                parts.append(blk.text)
            elif isinstance(blk, ArtifactRefBlock):
                parts.append(f"[异步产出: {blk.title} ({blk.status})]")
        content = "\n".join(parts).strip()
        if content:
            history.append({"role": msg.role, "content": content})
    return history


def llm_messages_to_canonical(
    messages: Sequence[LlmMessage],
    *,
    run_id: str,
    step_kind: str,
) -> list[CanonicalMessage]:
    """将内核步级产生的 LlmMessage（含 tool_call/tool_result）转为 CanonicalMessage。"""
    out: list[CanonicalMessage] = []
    for lm in messages:
        if lm.role not in {"user", "assistant", "tool"}:
            continue
        blocks: list[ContentBlock] = []
        for blk in lm.blocks:
            if blk.type == "text" and blk.text:
                blocks.append(TextBlock(text=blk.text))
            elif blk.type == "thinking" and blk.thinking:
                blocks.append(ThinkingBlock(thinking=blk.thinking, signature=blk.signature))
            elif blk.type == "tool_call":
                blocks.append(
                    ToolCallBlock(
                        call_id=blk.call_id,
                        name=blk.name,
                        arguments=dict(blk.arguments),
                    )
                )
            elif blk.type == "tool_result":
                blocks.append(
                    ToolResultBlock(
                        call_id=blk.call_id,
                        name=blk.name,
                        content=blk.content,
                        is_error=blk.is_error,
                    )
                )
            elif blk.type == "image":
                blocks.append(
                    ImageBlock(
                        url=blk.url,
                        base64=blk.base64,
                        mime_type=blk.mime_type or "image/png",
                    )
                )
        if not blocks:
            continue
        out.append(
            CanonicalMessage(
                id=f"msg_{uuid.uuid4().hex[:10]}",
                role=lm.role,
                blocks=blocks,
                metadata={
                    "runId": run_id,
                    "stepKind": step_kind,
                    "intermediateStep": True,
                },
            )
        )
    return out


def stringify_principal(principal: Any) -> str | None:
    """将任意主体对象安全归一化为用于存储或审计的字符串标识。"""
    if principal is None:
        return None
    return principal if isinstance(principal, str) else str(principal)


class CanonicalHistoryLoader:
    """默认上下文装载器：从 `TurnHistoryPort` 与可选 `SummaryPort` 加载规范历史与摘要。"""

    def __init__(
        self,
        history: TurnHistoryPort,
        *,
        summary_port: SummaryPort | None = None,
        history_limit: int = 40,
    ) -> None:
        self._history = history
        self._summary_port = summary_port
        self._history_limit = int(history_limit)

    async def _read_rolling_summary(self, conversation_uid: str) -> str | None:
        if self._summary_port is not None:
            return await self._summary_port.get_rolling_summary(conversation_uid)
        get_conv = getattr(self._history, "get_conversation", None)
        if callable(get_conv):
            conv = get_conv(conversation_uid)
            if inspect.isawaitable(conv):
                conv = await conv
            if conv is not None:
                return getattr(conv, "rolling_summary", None)
        return None

    async def load_turn(self, request: TurnLoadRequest) -> PreparedTurn:
        """装载近 N 条消息与滚动摘要，构造 `TurnInput` 与待写入用户消息。"""
        prior_msgs = await self._history.get_recent_messages(
            request.conversation_uid,
            limit=self._history_limit,
        )
        rolling_summary = (
            request.context_summary_override
            if request.context_summary_override is not None
            else await self._read_rolling_summary(request.conversation_uid)
        )
        user_msg = CanonicalMessage(
            id=f"msg_{uuid.uuid4().hex[:10]}",
            role="user",
            blocks=[TextBlock(text=request.message)],
            metadata=dict(request.metadata or {}),
        )
        turn_input = TurnInput(
            message=request.message,
            mode=request.mode,
            history=canonical_to_history_dicts(prior_msgs),
            context_summary=rolling_summary,
            hitl_resolution=request.hitl_resolution,
            metadata=dict(request.metadata or {}),
        )
        return PreparedTurn(
            turn_input=turn_input,
            user_message=user_msg,
            user_persisted=False,
            metadata=dict(request.metadata or {}),
            fallback_since=request.fallback_since,
        )


def _extract_paused_call_id(pending_hitl: Any, fallback_call_id: str | None) -> str | None:
    """从挂起 HITL 载荷元数据、`approval_<call_id>` 请求标识或阻塞步骤帧中提取触发暂停的 `call_id`。"""
    meta: Mapping[str, Any] | None = None
    request_id: str | None = None
    if isinstance(pending_hitl, Mapping):
        raw_meta = pending_hitl.get("metadata")
        if isinstance(raw_meta, Mapping):
            meta = raw_meta
        if not meta:
            meta = pending_hitl
        raw_req = pending_hitl.get("requestId") or pending_hitl.get("request_id")
        if isinstance(raw_req, str):
            request_id = raw_req
    elif pending_hitl is not None:
        raw_meta = getattr(pending_hitl, "metadata", None)
        if isinstance(raw_meta, Mapping):
            meta = raw_meta
        raw_req = getattr(pending_hitl, "request_id", None) or getattr(pending_hitl, "requestId", None)
        if isinstance(raw_req, str):
            request_id = raw_req
    if meta is not None:
        for key in ("toolCallId", "tool_call_id", "callId", "call_id"):
            val = meta.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    if request_id and request_id.startswith("approval_") and len(request_id) > len("approval_"):
        return request_id[len("approval_") :]
    return fallback_call_id


@contextlib.asynccontextmanager
async def _aclosing_iter(it: Any) -> AsyncIterator[Any]:
    """确保外层生成器早退或异常取消时确定性级联调用内层异步迭代器的 `aclose()`。"""
    try:
        yield it
    finally:
        aclose = getattr(it, "aclose", None)
        if callable(aclose):
            res = aclose()
            if inspect.isawaitable(res):
                await res


def _with_system_prefix_override(turn_input: TurnInput, system_prefix_override: str | None) -> TurnInput:
    """将 `PreparedTurn.system_prefix_override` 幂等注入 `TurnInput.metadata`。"""
    if not system_prefix_override or "system_prefix_override" in turn_input.metadata:
        return turn_input
    merged_meta = dict(turn_input.metadata)
    merged_meta["system_prefix_override"] = system_prefix_override
    return TurnInput(
        message=turn_input.message,
        mode=turn_input.mode,
        history=turn_input.history,
        context_summary=turn_input.context_summary,
        hitl_resolution=turn_input.hitl_resolution,
        metadata=merged_meta,
    )


def _filter_optional_kwargs(fn: Any, optional_kwargs: dict[str, Any]) -> dict[str, Any]:
    """按目标函数签名过滤可选透传关键字参数，兼容精简签名的自定义测试桩。"""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return optional_kwargs
    params = sig.parameters
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return optional_kwargs
    return {
        k: v
        for k, v in optional_kwargs.items()
        if k in params
        and params[k].kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }


class _RunnerExecutionSession:
    """单次无 Broker 轮次执行的状态收口器。"""

    def __init__(
        self,
        *,
        runner: TurnRunner,
        run_id: str,
        conversation_uid: str,
        user_id: str | int,
        username: str,
        mode: str,
        principal: Any,
        turn_input: TurnInput,
        is_cancelled: Callable[[], Awaitable[bool]] | None,
        before_step: BeforeStepCallback | None,
        on_step_persisted: OnStepPersistedCallback | None,
        llm: Any | None = None,
        system_prompt_override: str | None = None,
        context_window: int | None = None,
        micro_compact_trigger_tokens: int | None = None,
        overflow_hard_limit_tokens: int | None = None,
        fallback_since: datetime | None = None,
        on_context_created: Callable[[AgentContext], Awaitable[None] | None] | None = None,
    ) -> None:
        self._runner = runner
        self._run_id = run_id
        self._conversation_uid = conversation_uid
        self._user_id = user_id
        self._username = username
        self._mode = mode
        self._principal = principal
        self._turn_input = turn_input
        self._user_is_cancelled = is_cancelled
        self._before_step = before_step
        self._user_on_step_persisted = on_step_persisted
        self._llm = llm
        self._system_prompt_override = system_prompt_override
        self._context_window = context_window
        self._micro_compact_trigger_tokens = micro_compact_trigger_tokens
        self._overflow_hard_limit_tokens = overflow_hard_limit_tokens
        self._fallback_since = fallback_since
        self._user_on_context_created = on_context_created
        self._ctx: AgentContext | None = None

        self._assistant_chunks: list[str] = []
        self._saved_assistant = False
        self._saw_terminal_frame = False
        self._was_cancelled = False
        self._unhandled_exc: Exception | None = None
        self._ttft_ms: int | None = None
        self._started_at = time.perf_counter()
        self._started_wall_time = datetime.now(timezone.utc)
        self._paused_call_id: str | None = None
        self._reused_fallback_reply = False
        self._used_default_empty_reply = False
        self._timed_out = False
        self._final_text = ""
        self._final_snapshot: TurnSnapshot | None = None
        self._final_audit: TurnAuditRecord | None = None
        self._acc = TurnFrameAccumulator(
            run_id=run_id,
            conversation_uid=conversation_uid,
            mode=mode,
        )

    async def _combined_is_cancelled(self) -> bool:
        if self._timed_out or self._was_cancelled:
            return True
        if self._user_is_cancelled is not None:
            return bool(await self._user_is_cancelled())
        return False

    async def _combined_on_step_persisted(self, msgs: Sequence[LlmMessage], kind: str) -> None:
        remaining_msgs: list[LlmMessage] = []
        if kind == "tool_results" and self._runner.pairing_port is not None:
            pairing = self._runner.pairing_port
            batch_fn = getattr(pairing, "upsert_tool_results", None)
            if callable(batch_fn):
                # 若端口实现可选批量方法，则单次收集全部 tool_result 块并一次提交
                batch_items: list[ToolResultUpsertItem] = [
                    ToolResultUpsertItem(
                        call_id=blk.call_id,
                        name=blk.name,
                        content=blk.content,
                        is_error=blk.is_error,
                    )
                    for lm in msgs
                    if lm.role == "tool"
                    for blk in lm.blocks
                    if blk.type == "tool_result"
                ]
                outcomes: list[bool] = []
                if batch_items:
                    try:
                        res = await batch_fn(self._conversation_uid, batch_items)
                        if res is False:
                            outcomes = [False] * len(batch_items)
                        elif res is None or res is True:
                            outcomes = [True] * len(batch_items)
                        elif isinstance(res, Sequence) and not isinstance(res, (str, bytes)):
                            for idx in range(len(batch_items)):
                                outcomes.append(False if (idx >= len(res) or res[idx] is False) else True)
                        else:
                            outcomes = [True] * len(batch_items)
                    except Exception:
                        outcomes = [False] * len(batch_items)
                        logger.warning(
                            "upsert_tool_results 批量写入失败 conversation_uid=%s run_id=%s count=%d",
                            self._conversation_uid,
                            self._run_id,
                            len(batch_items),
                            exc_info=True,
                        )
                cursor = 0
                for lm in msgs:
                    if lm.role == "tool":
                        unhandled_blocks: list[Any] = []
                        for blk in lm.blocks:
                            if blk.type == "tool_result":
                                if not outcomes[cursor]:
                                    unhandled_blocks.append(blk)
                                cursor += 1
                            else:
                                unhandled_blocks.append(blk)
                        if unhandled_blocks:
                            remaining_msgs.append(
                                LlmMessage(
                                    role=lm.role,
                                    blocks=tuple(unhandled_blocks),
                                    metadata=dict(lm.metadata),
                                )
                            )
                    else:
                        remaining_msgs.append(lm)
            else:
                for lm in msgs:
                    if lm.role == "tool":
                        unhandled_blocks = []
                        for blk in lm.blocks:
                            if blk.type == "tool_result":
                                try:
                                    handled = await pairing.upsert_tool_result(
                                        self._conversation_uid,
                                        call_id=blk.call_id,
                                        name=blk.name,
                                        content=blk.content,
                                        is_error=blk.is_error,
                                    )
                                    if handled is False:
                                        unhandled_blocks.append(blk)
                                except Exception:
                                    unhandled_blocks.append(blk)
                                    logger.warning(
                                        "upsert_tool_result 失败 conversation_uid=%s run_id=%s call_id=%s",
                                        self._conversation_uid,
                                        self._run_id,
                                        blk.call_id,
                                        exc_info=True,
                                    )
                            else:
                                unhandled_blocks.append(blk)
                        if unhandled_blocks:
                            remaining_msgs.append(
                                LlmMessage(
                                    role=lm.role,
                                    blocks=tuple(unhandled_blocks),
                                    metadata=dict(lm.metadata),
                                )
                            )
                    else:
                        remaining_msgs.append(lm)
        else:
            remaining_msgs = list(msgs)

        if (
            self._runner.persist_intermediate_steps
            and self._runner.history is not None
            and kind != "final_answer"
            and remaining_msgs
        ):
            canonical_steps = llm_messages_to_canonical(
                remaining_msgs,
                run_id=self._run_id,
                step_kind=kind,
            )
            if canonical_steps:
                try:
                    await self._runner.history.append_messages(self._conversation_uid, canonical_steps)
                except Exception:
                    logger.warning(
                        "写入步级中间消息失败 conversation_uid=%s run_id=%s kind=%s",
                        self._conversation_uid,
                        self._run_id,
                        kind,
                        exc_info=True,
                    )
        if self._user_on_step_persisted is not None:
            forward_msgs: Sequence[LlmMessage] = (
                remaining_msgs
                if (
                    self._runner.dedupe_paired_tool_results
                    and kind == "tool_results"
                    and self._runner.pairing_port is not None
                )
                else msgs
            )
            if forward_msgs:
                await self._user_on_step_persisted(forward_msgs, kind)

    def _build_turn_audit(self, snap: TurnSnapshot, elapsed_ms: int) -> TurnAuditRecord:
        telem = snap.telemetry or {}
        usage = snap.usage or {}
        err = snap.error or {}
        guard_verdict = telem.get("guardVerdict")
        if self._was_cancelled or self._timed_out or snap.status == "cancelled" or snap.phase == "cancelled":
            audit_status: TurnAuditStatus = "cancelled"
        elif snap.status == "awaiting_hitl" or snap.phase == "parked_hitl":
            audit_status = "hitl_paused"
        elif (
            snap.status == "refused"
            or snap.finish_reason in {"guard_blocked", "refused", "policy_refused"}
            or str(guard_verdict or "").lower() in {"block", "refuse", "deny"}
        ):
            audit_status = "refused"
        elif (
            snap.finish_reason in {"circuit_breaker", "error"}
            or not self._saw_terminal_frame
            or snap.status in {"error", "streaming"}
            or snap.phase == "failed"
            or self._unhandled_exc is not None
        ):
            audit_status = "failed"
        else:
            audit_status = "succeeded"

        err_code = err.get("errorCode")
        err_msg = err.get("message")
        reason_detail = snap.reason_detail
        if self._timed_out and audit_status == "cancelled":
            if not reason_detail:
                reason_detail = "TURN_TIMEOUT"
            if not err_code:
                err_code = "TURN_TIMEOUT"
            if not err_msg:
                err_msg = "轮次执行超过墙钟超时上限"
        if audit_status == "failed" and self._unhandled_exc is not None:
            if not err_code:
                err_code = type(self._unhandled_exc).__name__
            if not err_msg:
                err_msg = str(self._unhandled_exc)

        subagent_ids = {sub.subagent_id for s in snap.steps for sub in s.subagent_steps if sub.subagent_id}
        tool_call_count = sum(1 for s in snap.steps if not s.is_meta)
        compacted = telem.get("compactedLayers") or []
        tripped = telem.get("breakerTrippedScopes") or []
        guard_lat = telem.get("guardLatencyMs") or 0
        raw_gs = telem.get("guardSource")
        norm_gs = normalize_guard_source(raw_gs) if raw_gs is not None else None
        raw_model_slot = telem.get("modelSlot")
        raw_provider_id = telem.get("providerId")
        raw_fast_lane = telem.get("fastLaneRoute")
        return TurnAuditRecord(
            run_id=self._run_id,
            conversation_uid=self._conversation_uid,
            user_id=str(self._user_id),
            principal=stringify_principal(self._principal),
            mode=self._mode,
            status=audit_status,
            finish_reason=snap.finish_reason,
            reason_detail=reason_detail,
            phase=snap.phase,
            transition_count=len(snap.transitions),
            total_steps=snap.total_steps if snap.total_steps is not None else len(snap.steps),
            tool_call_count=tool_call_count,
            subagent_count=len(subagent_ids),
            latency_ms=snap.total_ms if snap.total_ms is not None else elapsed_ms,
            ttft_ms=self._ttft_ms,
            prompt_tokens=int(usage.get("promptTokens") or 0),
            completion_tokens=int(usage.get("completionTokens") or 0),
            total_tokens=int(usage.get("totalTokens") or 0),
            cached_tokens=int(usage.get("cachedTokens") or 0),
            model_slot=str(raw_model_slot) if raw_model_slot is not None else None,
            provider_id=str(raw_provider_id) if raw_provider_id is not None else None,
            system1_ready=bool(telem.get("system1Ready") or False),
            guard_verdict=str(guard_verdict) if guard_verdict is not None else None,
            guard_source=norm_gs,
            guard_latency_ms=int(guard_lat),
            fast_lane_route=str(raw_fast_lane) if raw_fast_lane is not None else None,
            compacted_layers=[str(x) for x in compacted] if isinstance(compacted, list) else [],
            tripped_scopes=[str(x) for x in tripped] if isinstance(tripped, list) else [],
            error_code=str(err_code) if err_code is not None else None,
            error_message=str(err_msg) if err_msg is not None else None,
            telemetry=dict(telem),
        )

    def _normalize_incomplete_snapshot(self, snap: TurnSnapshot) -> TurnSnapshot:
        if self._saw_terminal_frame:
            return snap
        if self._was_cancelled or self._timed_out:
            return snap.model_copy(
                update={
                    "status": "cancelled",
                    "phase": "cancelled",
                    "finish_reason": snap.finish_reason or "cancelled",
                }
            )
        if self._unhandled_exc is not None:
            return snap.model_copy(
                update={
                    "status": "error",
                    "phase": "failed",
                    "finish_reason": snap.finish_reason or "error",
                    "error": snap.error
                    or {
                        "errorCode": type(self._unhandled_exc).__name__,
                        "message": str(self._unhandled_exc),
                    },
                }
            )
        return snap.model_copy(
            update={
                "status": "error",
                "phase": "failed",
                "finish_reason": snap.finish_reason or "error",
                "error": snap.error
                or {
                    "errorCode": "STREAM_INCOMPLETE",
                    "message": "流未产出终态帧即提前终止。",
                },
            }
        )

    async def _flush_assistant(self) -> str:
        if self._saved_assistant:
            return self._final_text
        self._saved_assistant = True
        elapsed_ms = max(0, int((time.perf_counter() - self._started_at) * 1000))
        snap = self._normalize_incomplete_snapshot(self._acc.to_snapshot())
        is_hitl_paused = (
            snap.status == "awaiting_hitl"
            or snap.phase == "parked_hitl"
            or snap.finish_reason in {"hitl_paused", "disambiguation_required"}
        )

        # C7 协议下沉：HITL 暂停时为同批兄弟未执行 tool_call 自动补齐占位 result
        if is_hitl_paused and self._runner.pairing_port is not None:
            paused_cid = _extract_paused_call_id(snap.pending_hitl, self._paused_call_id)
            try:
                await self._runner.pairing_port.repair_paused_siblings(
                    self._conversation_uid,
                    paused_call_id=paused_cid,
                    placeholder_content=self._runner.paused_sibling_placeholder,
                )
            except Exception:
                logger.warning(
                    "补齐 HITL 暂停兄弟工具占位失败 conversation_uid=%s run_id=%s",
                    self._conversation_uid,
                    self._run_id,
                    exc_info=True,
                )

        final_text = (snap.clean_content if snap.content else "".join(self._assistant_chunks)).strip()
        telem = snap.telemetry or {}
        guard_verdict = str(telem.get("guardVerdict") or "").lower()
        is_cancelled = (
            self._was_cancelled
            or self._timed_out
            or snap.status == "cancelled"
            or snap.phase == "cancelled"
            or snap.finish_reason == "cancelled"
        )
        is_refused = (
            snap.status == "refused"
            or snap.finish_reason in {"guard_blocked", "refused", "policy_refused"}
            or guard_verdict in {"block", "refuse", "deny"}
        )
        is_failed = snap.status == "error" or snap.phase == "failed" or snap.error is not None

        # 空正文规范化兜底：协同取消/拒答/失败/HITL 暂停时严禁触发空正文兜底与复用
        if not final_text and not is_cancelled and not is_refused and not is_hitl_paused and not is_failed:
            if self._runner.empty_reply_fallback is not None:
                excludes = (self._runner.default_empty_reply,) if self._runner.default_empty_reply else ()
                try:
                    recovered = await self._runner.empty_reply_fallback.find_last_plain_assistant_reply(
                        self._conversation_uid,
                        since=self._fallback_since or self._started_wall_time,
                        exclude_texts=excludes,
                    )
                    if recovered and recovered.strip():
                        final_text = recovered.strip()
                        self._reused_fallback_reply = True
                except Exception:
                    logger.warning(
                        "查询空正文兜底消息失败 conversation_uid=%s run_id=%s",
                        self._conversation_uid,
                        self._run_id,
                        exc_info=True,
                    )
            if not final_text and self._runner.default_empty_reply:
                final_text = self._runner.default_empty_reply
                self._used_default_empty_reply = True

        has_non_text_deliverable = bool(
            snap.steps
            or snap.charts
            or snap.custom_artifacts
            or snap.evidence_tables
            or snap.tasks
            or snap.pending_hitl is not None
            or snap.error is not None
        )
        has_new_text = bool(final_text and not self._reused_fallback_reply)
        should_persist_empty = bool(
            self._runner.persist_empty_deliverable_assistant
            and has_non_text_deliverable
            and not has_new_text
        )
        should_persist = bool(
            self._runner.persist_final_assistant
            and self._runner.history is not None
            and (has_new_text or should_persist_empty)
        )
        if should_persist and self._runner.history is not None:
            try:
                blocks: list[ContentBlock] = (
                    [TextBlock(text=final_text)] if final_text and not self._reused_fallback_reply else []
                )
                msg_meta: dict[str, Any] = {
                    "runId": self._run_id,
                    "turnSnapshot": snap.model_dump(by_alias=True, mode="json"),
                }
                if self._reused_fallback_reply:
                    msg_meta["reusedFallbackReply"] = True
                await self._runner.history.append_messages(
                    self._conversation_uid,
                    [
                        CanonicalMessage(
                            id=f"msg_{uuid.uuid4().hex[:10]}",
                            role="assistant",
                            blocks=blocks,
                            metadata=msg_meta,
                        )
                    ],
                )
            except Exception:
                logger.warning(
                    "写入助手终版消息失败 conversation_uid=%s run_id=%s",
                    self._conversation_uid,
                    self._run_id,
                    exc_info=True,
                )

        audit = self._build_turn_audit(snap, elapsed_ms)
        if self._runner.audits is not None:
            try:
                audit = await self._runner.audits.record_turn_audit(audit)
            except Exception:
                logger.warning(
                    "写入轮次审计记录失败 conversation_uid=%s run_id=%s",
                    self._conversation_uid,
                    self._run_id,
                    exc_info=True,
                )

        self._final_text = final_text
        self._final_snapshot = snap
        self._final_audit = audit
        return final_text

    async def _dispatch_async_task(self, payload: AsyncTaskCreatedPayload) -> None:
        if self._runner.jobs is None:
            return
        task_type = payload.task_type
        handler = self._runner.app.get_executor(task_type)
        stashed_payload = await self._runner.app.dispatch_payload_store.pop(payload.task_uid)
        public_summary = dict(payload.summary_payload)
        exec_payload = dict(stashed_payload) if stashed_payload is not None else dict(public_summary)
        if handler is None:
            return
        ctx_kwargs = _filter_optional_kwargs(
            self._runner.app.create_context,
            {"llm": self._llm} if self._llm is not None else {},
        )
        ctx = self._runner.app.create_context(
            user_id=self._user_id,
            username=self._username,
            mode=self._mode,
            principal=self._principal,
            conversation_uid=self._conversation_uid,
            run_id=self._run_id,
            turn=self._turn_input,
            is_cancelled=self._combined_is_cancelled,
            **ctx_kwargs,
        )
        await self._runner.jobs.submit(
            handler=handler,
            task_type=task_type,
            title=payload.title,
            payload=exec_payload,
            summary_payload=public_summary,
            ctx=ctx,
            task_uid=payload.task_uid,
            run_id=self._run_id,
            emit_created_event=False,
        )

    async def _apply_frame_transform(self, frame: SseEventFrame) -> SseEventFrame | None:
        transform = self._runner.frame_transform
        if transform is None:
            return frame
        transformed = transform(frame)
        if inspect.isawaitable(transformed):
            transformed = await transformed
        return transformed

    async def _capture_context(self, ctx: AgentContext) -> None:
        self._ctx = ctx
        if self._user_on_context_created is not None:
            res = self._user_on_context_created(ctx)
            if inspect.isawaitable(res):
                await res

    def build_outcome(self) -> TurnRunOutcome:
        snap = self._final_snapshot or self._normalize_incomplete_snapshot(self._acc.to_snapshot())
        elapsed_ms = max(0, int((time.perf_counter() - self._started_at) * 1000))
        audit = self._final_audit or self._build_turn_audit(snap, elapsed_ms)
        final_meta = dict(self._ctx.metadata) if self._ctx is not None else dict(self._turn_input.metadata)
        return TurnRunOutcome(
            run_id=self._run_id,
            conversation_uid=self._conversation_uid,
            snapshot=snap,
            audit=audit,
            final_text=self._final_text,
            finish_reason=snap.finish_reason,
            pending_hitl=snap.pending_hitl,
            reused_fallback_reply=self._reused_fallback_reply,
            used_default_empty_reply=self._used_default_empty_reply,
            cancelled=self._was_cancelled or self._timed_out or snap.status == "cancelled" or snap.phase == "cancelled",
            timed_out=self._timed_out,
            metadata=final_meta,
        )

    async def run_stream(self) -> AsyncIterator[SseEventFrame]:
        """执行单轮推演并流式产出强类型 SSE 事件帧。"""
        optional_kwargs: dict[str, Any] = {"on_context_created": self._capture_context}
        if self._llm is not None:
            optional_kwargs["llm"] = self._llm
        if self._system_prompt_override is not None:
            optional_kwargs["system_prompt_override"] = self._system_prompt_override
        if self._context_window is not None:
            optional_kwargs["context_window"] = self._context_window
        if self._micro_compact_trigger_tokens is not None:
            optional_kwargs["micro_compact_trigger_tokens"] = self._micro_compact_trigger_tokens
        if self._overflow_hard_limit_tokens is not None:
            optional_kwargs["overflow_hard_limit_tokens"] = self._overflow_hard_limit_tokens
        filtered_kwargs = _filter_optional_kwargs(self._runner.app.run_turn, optional_kwargs)
        try:
            async with _aclosing_iter(
                self._runner.app.run_turn(
                    self._turn_input,
                    user_id=self._user_id,
                    username=self._username,
                    principal=self._principal,
                    conversation_uid=self._conversation_uid,
                    run_id=self._run_id,
                    is_cancelled=self._combined_is_cancelled,
                    before_step=self._before_step,
                    on_step_persisted=self._combined_on_step_persisted,
                    **filtered_kwargs,
                )
            ) as raw_stream:
                async for raw_frame in raw_stream:
                    frame = await self._apply_frame_transform(raw_frame)
                    if frame is None:
                        continue
                    self._acc.apply(frame)
                    if isinstance(frame.payload, PhaseChangedPayload):
                        if not frame.payload.is_subagent and frame.payload.to_phase in {
                            "call_llm",
                            "reconcile",
                            "route",
                            "act_tools",
                        }:
                            # 进入新阶段时清空早先步骤残留的 blocked call_id，避免误关联后续暂停
                            self._paused_call_id = None
                    elif isinstance(frame.payload, StepEndPayload):
                        if (
                            frame.payload.status == "blocked"
                            and frame.payload.tool_call_id
                            and self._paused_call_id is None
                        ):
                            self._paused_call_id = frame.payload.tool_call_id
                    elif isinstance(frame.payload, ContentDeltaPayload):
                        if self._ttft_ms is None and frame.payload.delta:
                            self._ttft_ms = max(0, int((time.perf_counter() - self._started_at) * 1000))
                        self._assistant_chunks.append(frame.payload.delta)
                    elif frame.event == "content_reset":
                        self._assistant_chunks.clear()
                    elif isinstance(frame.payload, AsyncTaskCreatedPayload):
                        await self._dispatch_async_task(frame.payload)

                    flushed_text = ""
                    if frame.event in {"done", "error"}:
                        self._saw_terminal_frame = True
                        flushed_text = await self._flush_assistant() or ""
                    is_terminal_cancelled = self._was_cancelled or (
                        self._final_snapshot is not None
                        and (
                            self._final_snapshot.status == "cancelled"
                            or self._final_snapshot.phase == "cancelled"
                            or self._final_snapshot.finish_reason == "cancelled"
                        )
                    )
                    if (
                        frame.event == "done"
                        and self._runner.auto_compact_history
                        and flushed_text
                        and not is_terminal_cancelled
                    ):
                        self._runner.schedule_compaction(
                            conversation_uid=self._conversation_uid,
                            run_id=self._run_id,
                        )
                    yield frame
        except asyncio.CancelledError:
            self._was_cancelled = True
            raise
        except Exception as exc:
            self._unhandled_exc = exc
            raise
        finally:
            await asyncio.shield(self._flush_assistant())


class TurnRunner:
    """维度 1 · 纯执行微内核（零 RunStreamBroker / 零数据库 / 零 Web 依赖）。

    既可直接面向 IM 网关、CLI 与定时任务提供直驱执行（`run_turn` / `stream_turn`），
    也可被 `TurnLifecycleCoordinator` 组合以承载 SSE 断点续流。
    """

    def __init__(
        self,
        *,
        app: AgentRuntimeApp,
        history: TurnHistoryPort | None = None,
        summary_port: SummaryPort | None = None,
        context_loader: TurnContextLoader | None = None,
        pairing_port: ToolResultPairingPort | None = None,
        empty_reply_fallback: EmptyReplyFallbackPort | None = None,
        audits: AuditSink | None = None,
        jobs: AsyncJobManager | None = None,
        frame_transform: FrameTransform | None = None,
        history_limit: int = 40,
        auto_compact_history: bool = True,
        compactor_slot: str = "chat.compactor",
        persist_intermediate_steps: bool = True,
        persist_final_assistant: bool = True,
        persist_empty_deliverable_assistant: bool = False,
        dedupe_paired_tool_results: bool = True,
        default_empty_reply: str | None = None,
        paused_sibling_placeholder: str = "（该工具调用因人工确认暂停暂未执行。）",
    ) -> None:
        self.app = app
        self.history = history
        self.summary_port = summary_port
        self.context_loader: TurnContextLoader | None = context_loader or (
            CanonicalHistoryLoader(history, summary_port=summary_port, history_limit=history_limit)
            if history is not None
            else None
        )
        self.pairing_port = pairing_port
        self.empty_reply_fallback = empty_reply_fallback
        self.audits = audits
        self.jobs = jobs
        self.frame_transform = frame_transform
        self.history_limit = int(history_limit)
        self.auto_compact_history = auto_compact_history
        self.compactor_slot = compactor_slot
        self.persist_intermediate_steps = persist_intermediate_steps
        self.persist_final_assistant = persist_final_assistant
        self.persist_empty_deliverable_assistant = persist_empty_deliverable_assistant
        self.dedupe_paired_tool_results = dedupe_paired_tool_results
        self.default_empty_reply = default_empty_reply
        self.paused_sibling_placeholder = paused_sibling_placeholder
        self._audit_listener_key: str | None = f"audit_sink:{id(self.audits)}" if self.audits is not None else None
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._compact_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()

        if self._audit_listener_key is not None:
            self.app.registry.add_audit_listener(self._on_tool_audit_event, key=self._audit_listener_key)

    async def _on_tool_audit_event(self, event: ToolAuditEvent, ctx: AgentContext) -> None:
        """将控制平面发出的标准化工具审计事件异步持久化至 AuditSink。"""
        if self.audits is None:
            return
        try:
            rec = ToolAuditRecord(
                audit_uid=f"aud_{uuid.uuid4().hex[:12]}",
                run_id=ctx.run_id,
                conversation_uid=ctx.conversation_uid,
                user_id=str(ctx.user_id),
                mode=ctx.mode,
                step_id=event.step_id,
                parent_step_id=event.parent_step_id,
                subagent_id=event.subagent_id,
                phase=event.phase,
                tool_name=event.tool_name,
                pack=event.pack,
                risk_level=event.risk_level,
                status=event.status,
                ok=event.ok,
                masked=event.masked,
                guard_passed=event.guard_passed,
                retry_count=event.retry_count,
                latency_ms=event.latency_ms,
                error_code=event.error_code,
                reject_reason=event.reject_reason,
                args_summary=dict(event.args_summary),
                result_summary=dict(event.result_summary),
            )
            await self.audits.record_tool_audit(rec)
        except Exception:
            logger.warning(
                "写入工具审计日志失败 run_id=%s tool=%s",
                ctx.run_id,
                event.tool_name,
                exc_info=True,
            )

    async def _read_rolling_summary(self, conversation_uid: str) -> str | None:
        if self.summary_port is not None:
            return await self.summary_port.get_rolling_summary(conversation_uid)
        if self.history is not None:
            get_conv = getattr(self.history, "get_conversation", None)
            if callable(get_conv):
                conv = get_conv(conversation_uid)
                if inspect.isawaitable(conv):
                    conv = await conv
                if conv is not None:
                    return getattr(conv, "rolling_summary", None)
        return None

    async def _write_rolling_summary(self, conversation_uid: str, summary: str) -> None:
        if self.summary_port is not None:
            await self.summary_port.save_rolling_summary(conversation_uid, summary)
            return
        if self.history is not None:
            update_conv = getattr(self.history, "update_conversation", None)
            if callable(update_conv):
                res = update_conv(conversation_uid, rolling_summary=summary)
                if inspect.isawaitable(res):
                    await res

    def schedule_compaction(self, *, conversation_uid: str, run_id: str) -> None:
        """非阻塞调度后台历史滚动摘要任务（未注入 TurnHistoryPort 时自动跳过）。"""
        if self.history is None:
            return
        task = asyncio.create_task(self._compact_history_bg(conversation_uid=conversation_uid, run_id=run_id))
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _compact_history_bg(self, *, conversation_uid: str, run_id: str) -> None:
        compact_llm = self.app.llm
        if self.history is None or compact_llm is None:
            return
        lock = self._compact_locks.get(conversation_uid)
        if lock is None:
            lock = asyncio.Lock()
            self._compact_locks[conversation_uid] = lock
        async with lock:
            try:
                all_msgs = await self.history.get_recent_messages(
                    conversation_uid,
                    limit=max(self.history_limit * 2, 100),
                )
                all_history = canonical_to_history_dicts(all_msgs)
                existing_summary = await self._read_rolling_summary(conversation_uid)
                outcome = await self.app.compaction.maybe_compact_history(
                    llm=compact_llm,
                    compactor_slot=self.compactor_slot,
                    existing_summary=existing_summary,
                    history=all_history,
                )
                if outcome.compacted and outcome.summary:
                    await self._write_rolling_summary(conversation_uid, outcome.summary)
            except Exception:
                logger.warning(
                    "自动压缩历史摘要失败 conversation_uid=%s run_id=%s",
                    conversation_uid,
                    run_id,
                    exc_info=True,
                )

    async def prepare_turn(self, request: TurnLoadRequest) -> PreparedTurn:
        """校验模式权限、委托 `TurnContextLoader` 装载上下文，并按需落库 user 消息。"""
        mode_spec = self.app.get_mode(request.mode)
        mode_spec.access_policy.check_mode_access(mode_spec.name, request.principal)

        if self.context_loader is None:
            raise ValueError("TurnRunner.prepare_turn 需要提供 context_loader 或 history")

        prepared = await self.context_loader.load_turn(request)
        prepared.turn_input = _with_system_prefix_override(prepared.turn_input, prepared.system_prefix_override)
        if prepared.fallback_since is None and request.fallback_since is not None:
            prepared.fallback_since = request.fallback_since

        if request.persist_user_message and not prepared.user_persisted and self.history is not None:
            user_msg = prepared.user_message or CanonicalMessage(
                id=f"msg_{uuid.uuid4().hex[:10]}",
                role="user",
                blocks=[TextBlock(text=request.message)],
                metadata=dict(request.metadata or {}),
            )
            await self.history.append_messages(request.conversation_uid, [user_msg])
            prepared.user_persisted = True
        return prepared

    async def stream_prepared_turn(
        self,
        prepared: PreparedTurn,
        *,
        conversation_uid: str,
        user_id: str | int,
        username: str = "anonymous",
        principal: Any = None,
        run_id: str | None = None,
        is_cancelled: Callable[[], Awaitable[bool]] | None = None,
        before_step: BeforeStepCallback | None = None,
        on_step_persisted: OnStepPersistedCallback | None = None,
        llm: Any | None = None,
        on_context_created: Callable[[AgentContext], Awaitable[None] | None] | None = None,
        outcome_box: list[TurnRunOutcome] | None = None,
        _session_box: list[_RunnerExecutionSession] | None = None,
    ) -> AsyncIterator[SseEventFrame]:
        """基于已装载的 `PreparedTurn` 驱动内核执行并直接异步产出 `SseEventFrame`。"""
        eff_run_id = run_id or f"run_{uuid.uuid4().hex[:12]}"
        effective_turn_input = _with_system_prefix_override(prepared.turn_input, prepared.system_prefix_override)
        # 仅将 PreparedTurn.system_prefix_override 注入 metadata，避免 TurnSpec 静默遮蔽 PreTurnGuardHook 增量修订
        session = _RunnerExecutionSession(
            runner=self,
            run_id=eff_run_id,
            conversation_uid=conversation_uid,
            user_id=user_id,
            username=username,
            mode=effective_turn_input.mode,
            principal=principal,
            turn_input=effective_turn_input,
            is_cancelled=is_cancelled,
            before_step=before_step,
            on_step_persisted=on_step_persisted,
            llm=llm,
            system_prompt_override=None,
            context_window=prepared.context_window,
            micro_compact_trigger_tokens=prepared.micro_compact_trigger_tokens,
            overflow_hard_limit_tokens=prepared.overflow_hard_limit_tokens,
            fallback_since=prepared.fallback_since,
            on_context_created=on_context_created,
        )
        if _session_box is not None:
            _session_box.append(session)
        try:
            async with _aclosing_iter(session.run_stream()) as stream:
                async for frame in stream:
                    yield frame
        finally:
            if outcome_box is not None:
                outcome_box.append(session.build_outcome())

    async def stream_turn(
        self,
        request: TurnLoadRequest,
        *,
        is_cancelled: Callable[[], Awaitable[bool]] | None = None,
        before_step: BeforeStepCallback | None = None,
        on_step_persisted: OnStepPersistedCallback | None = None,
        llm: Any | None = None,
        on_context_created: Callable[[AgentContext], Awaitable[None] | None] | None = None,
    ) -> AsyncIterator[SseEventFrame]:
        """一步完成上下文装载并直接流式产出强类型 SSE 事件帧（零 Broker）。"""
        prepared = await self.prepare_turn(request)
        async with _aclosing_iter(
            self.stream_prepared_turn(
                prepared,
                conversation_uid=request.conversation_uid,
                user_id=request.user_id,
                username=request.username,
                principal=request.principal,
                run_id=request.run_id,
                is_cancelled=is_cancelled,
                before_step=before_step,
                on_step_persisted=on_step_persisted,
                llm=llm,
                on_context_created=on_context_created,
            )
        ) as stream:
            async for frame in stream:
                yield frame

    async def _build_timeout_outcome(
        self,
        request: TurnLoadRequest,
        *,
        started_perf: float,
        err_msg: str,
    ) -> TurnRunOutcome:
        """构造准备阶段或零剩余预算下的墙钟超时收口结果，并按需落库审计记录。"""
        eff_run_id = request.run_id or f"run_{uuid.uuid4().hex[:12]}"
        elapsed_ms = max(0, int((time.perf_counter() - started_perf) * 1000))
        snap = TurnSnapshot(
            run_id=eff_run_id,
            conversation_uid=request.conversation_uid,
            mode=request.mode,
            status="cancelled",
            phase="cancelled",
            finish_reason="cancelled",
            reason_detail="TURN_TIMEOUT",
            total_ms=elapsed_ms,
            error={"errorCode": "TURN_TIMEOUT", "message": err_msg},
        )
        audit = TurnAuditRecord(
            run_id=eff_run_id,
            conversation_uid=request.conversation_uid,
            user_id=str(request.user_id),
            principal=stringify_principal(request.principal),
            mode=request.mode,
            status="cancelled",
            finish_reason="cancelled",
            reason_detail="TURN_TIMEOUT",
            phase="cancelled",
            transition_count=0,
            total_steps=0,
            tool_call_count=0,
            subagent_count=0,
            latency_ms=elapsed_ms,
            error_code="TURN_TIMEOUT",
            error_message=err_msg,
        )
        if self.audits is not None:
            try:
                audit = await self.audits.record_turn_audit(audit)
            except Exception:
                logger.warning(
                    "写入超时轮次审计记录失败 conversation_uid=%s run_id=%s",
                    request.conversation_uid,
                    eff_run_id,
                    exc_info=True,
                )
        return TurnRunOutcome(
            run_id=eff_run_id,
            conversation_uid=request.conversation_uid,
            snapshot=snap,
            audit=audit,
            final_text="",
            finish_reason="cancelled",
            cancelled=True,
            timed_out=True,
            metadata=dict(request.metadata or {}),
        )

    async def run_turn(
        self,
        request: TurnLoadRequest,
        *,
        frame_consumer: FrameConsumer | None = None,
        is_cancelled: Callable[[], Awaitable[bool]] | None = None,
        before_step: BeforeStepCallback | None = None,
        on_step_persisted: OnStepPersistedCallback | None = None,
        llm: Any | None = None,
        on_context_created: Callable[[AgentContext], Awaitable[None] | None] | None = None,
        timeout_seconds: float | None = None,
    ) -> TurnRunOutcome:
        """IM / CLI / 定时任务直驱入口：完成单轮推演、回调 `frame_consumer` 并返回 `TurnRunOutcome`。"""
        if timeout_seconds is not None and (isinstance(timeout_seconds, bool) or not (timeout_seconds > 0)):
            raise ValueError(f"timeout_seconds 必须为正数: {timeout_seconds!r}")
        started_perf = time.perf_counter()
        deadline = (time.monotonic() + float(timeout_seconds)) if timeout_seconds is not None else None
        if deadline is None:
            prepared = await self.prepare_turn(request)
        else:
            prep_timeout = max(0.0, deadline - time.monotonic())
            try:
                prepared = await asyncio.wait_for(self.prepare_turn(request), timeout=prep_timeout)
            except (TimeoutError, asyncio.TimeoutError):
                return await self._build_timeout_outcome(
                    request,
                    started_perf=started_perf,
                    err_msg="轮次准备阶段超过墙钟超时上限",
                )
        outcome_box: list[TurnRunOutcome] = []
        session_box: list[_RunnerExecutionSession] = []

        async def _consume_stream() -> None:
            async with _aclosing_iter(
                self.stream_prepared_turn(
                    prepared,
                    conversation_uid=request.conversation_uid,
                    user_id=request.user_id,
                    username=request.username,
                    principal=request.principal,
                    run_id=request.run_id,
                    is_cancelled=is_cancelled,
                    before_step=before_step,
                    on_step_persisted=on_step_persisted,
                    llm=llm,
                    on_context_created=on_context_created,
                    outcome_box=outcome_box,
                    _session_box=session_box,
                )
            ) as stream:
                async for frame in stream:
                    if frame_consumer is not None:
                        res = frame_consumer(frame)
                        if inspect.isawaitable(res):
                            await res

        if deadline is None:
            await _consume_stream()
            return outcome_box[-1]

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return await self._build_timeout_outcome(
                request,
                started_perf=started_perf,
                err_msg="轮次执行超过墙钟超时上限",
            )

        driver_task = asyncio.create_task(_consume_stream())
        try:
            done, _ = await asyncio.wait({driver_task}, timeout=remaining)
            if not done:
                if session_box:
                    session_box[-1]._timed_out = True
                driver_task.cancel()
                try:
                    await driver_task
                except asyncio.CancelledError:
                    pass
                if not outcome_box:
                    return await self._build_timeout_outcome(
                        request,
                        started_perf=started_perf,
                        err_msg="轮次执行超过墙钟超时上限",
                    )
            else:
                await driver_task
        except asyncio.CancelledError:
            if not driver_task.done():
                driver_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await driver_task
            raise

        return outcome_box[-1]

    async def wait_background_tasks(self, *, timeout: float = 5.0) -> None:
        """等待所有已调度的后台异步任务（如滚动历史摘要）完成。"""
        pending_bg = [t for t in list(self._bg_tasks) if not t.done()]
        if not pending_bg:
            return
        done_bg, _ = await asyncio.wait(pending_bg, timeout=max(0.1, timeout))
        for task in done_bg:
            with contextlib.suppress(BaseException):
                task.result()

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        """优雅停机：收口后台摘要任务与异步作业池并注销审计监听器。"""
        if self.jobs is not None:
            await self.jobs.shutdown(grace_seconds=grace_seconds)
        pending_bg = [t for t in list(self._bg_tasks) if not t.done()]
        if pending_bg:
            done_bg, still_pending = await asyncio.wait(pending_bg, timeout=max(0.1, grace_seconds))
            for task in still_pending:
                task.cancel()
            if still_pending:
                await asyncio.gather(*still_pending, return_exceptions=True)
            for task in done_bg:
                with contextlib.suppress(BaseException):
                    task.result()
        if self._audit_listener_key is not None:
            self.app.registry.remove_audit_listener(key=self._audit_listener_key)
            self._audit_listener_key = None


__all__ = [
    "CanonicalHistoryLoader",
    "TurnRunner",
    "canonical_to_history_dicts",
    "llm_messages_to_canonical",
    "stringify_principal",
]
