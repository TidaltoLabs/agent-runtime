"""单次无 Broker 轮次执行状态收口器（_RunnerExecutionSession）。"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from tidaltolabs.agent_core import AgentContext, TurnInput
from tidaltolabs.agent_core.state import BeforeStepCallback, OnStepPersistedCallback
from tidaltolabs.agent_llm import LlmMessage
from tidaltolabs.agent_protocol import (
    AsyncTaskCreatedPayload,
    CanonicalMessage,
    ContentBlock,
    ContentDeltaPayload,
    PhaseChangedPayload,
    SseEventFrame,
    StepEndPayload,
    TextBlock,
    TurnAuditRecord,
    TurnAuditStatus,
    TurnFrameAccumulator,
    TurnSnapshot,
    normalize_guard_source,
)

from tidaltolabs.agent_runtime.ports import ToolResultUpsertItem, TurnRunOutcome
from tidaltolabs.agent_runtime.runner.converters import (
    aclosing_iter,
    extract_paused_call_id,
    filter_optional_kwargs,
    llm_messages_to_canonical,
    stringify_principal,
)

if TYPE_CHECKING:
    from tidaltolabs.agent_runtime.runner.turn_runner import TurnRunner

logger = logging.getLogger(__name__)


class RunnerExecutionSession:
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
                    # 统一强类型直调显式批量端口方法 upsert_tool_results
                    res = await pairing.upsert_tool_results(self._conversation_uid, batch_items)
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
                    await self._runner.history.append_messages(
                        self._conversation_uid,
                        canonical_steps,
                        user_id=self._user_id,
                    )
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
            paused_cid = extract_paused_call_id(snap.pending_hitl, self._paused_call_id)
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
                    user_id=self._user_id,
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
        # 先确认存在可用执行器再 pop 暂存敏感载荷，避免无执行器时误消费丢数据
        if handler is None:
            return
        stashed_payload = await self._runner.app.dispatch_payload_store.pop(payload.task_uid)
        public_summary = dict(payload.summary_payload)
        exec_payload = dict(stashed_payload) if stashed_payload is not None else dict(public_summary)
        ctx_kwargs = filter_optional_kwargs(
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
        filtered_kwargs = filter_optional_kwargs(self._runner.app.run_turn, optional_kwargs)
        try:
            async with aclosing_iter(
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


__all__ = ["RunnerExecutionSession"]
