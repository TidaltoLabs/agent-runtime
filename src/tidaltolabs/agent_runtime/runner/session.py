"""单次无 Broker 轮次执行状态收口器（_RunnerExecutionSession）。"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Literal

from tidaltolabs.agent_core import AgentContext
from tidaltolabs.agent_llm import LlmMessage
from tidaltolabs.agent_protocol import (
    AsyncTaskCreatedPayload,
    CanonicalMessage,
    ContentBlock,
    ContentDeltaPayload,
    HitlRequestEventPayload,
    PhaseChangedPayload,
    SseEventFrame,
    StepEndPayload,
    TextBlock,
    TurnAuditRecord,
    TurnFrameAccumulator,
    TurnSnapshot,
)

from tidaltolabs.agent_runtime.checkpoint_ports import PinnedCheckpointRef
from tidaltolabs.agent_runtime.ports import (
    TOOL_RESULT_KINDS,
    TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY,
    TOOL_RESULT_PLACEHOLDER_META_KEY,
    TOOL_RESULT_PLACEHOLDER_REASON_KEY,
    BatchToolResultPairingPort,
    ToolResultKind,
    ToolResultUpsertItem,
    TurnRunOutcome,
    default_upsert_tool_results,
)
from tidaltolabs.agent_runtime.runner._audit_helper import build_turn_audit_record
from tidaltolabs.agent_runtime.runner._checkpoint_helper import (
    acquire_checkpoint_lease,
    release_checkpoint_lease,
    remember_hitl_pin,
    stamp_frame_provenance,
    stamp_snapshot_provenance,
)
from tidaltolabs.agent_runtime.runner.config import SessionIdentity, SessionRunOptions
from tidaltolabs.agent_runtime.runner.converters import (
    aclosing_iter,
    extract_paused_call_id,
    filter_optional_kwargs,
    llm_messages_to_canonical,
)

if TYPE_CHECKING:
    from tidaltolabs.agent_runtime.runner.turn_runner import TurnRunner

logger = logging.getLogger(__name__)


class RunnerExecutionSession:
    """单次无 Broker 轮次执行的状态收口器。"""

    def __init__(
        self,
        runner: TurnRunner,
        *,
        identity: SessionIdentity,
        options: SessionRunOptions,
    ) -> None:
        self._runner = runner
        self._run_id = identity.run_id
        self._conversation_uid = identity.conversation_uid
        self._user_id = identity.user_id
        self._username = identity.username
        self._mode = identity.mode
        self._principal = identity.principal
        self._turn_input = options.turn_input
        self._user_is_cancelled = options.is_cancelled
        self._before_step = options.before_step
        self._user_on_step_persisted = options.on_step_persisted
        self._llm = options.llm
        self._system_prompt_override = options.system_prompt_override
        self._system_prefix_override = options.system_prefix_override
        self._context_window = options.context_window
        self._micro_compact_trigger_tokens = options.micro_compact_trigger_tokens
        self._overflow_hard_limit_tokens = options.overflow_hard_limit_tokens
        self._fallback_since = options.fallback_since
        self._user_on_context_created = options.on_context_created
        self._pinned_checkpoint: PinnedCheckpointRef | None = options.pinned_checkpoint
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
        # 三态审计栅栏：idle / writing / written（被取消时复位为 idle 防丢审计）
        self._timeout_audit_state: Literal["idle", "writing", "written"] = "idle"
        self._flush_task: asyncio.Task[str] | None = None
        self._final_text = ""
        self._final_snapshot: TurnSnapshot | None = None
        self._final_audit: TurnAuditRecord | None = None
        acc_kwargs: dict[str, Any] = {
            "run_id": identity.run_id,
            "conversation_uid": identity.conversation_uid,
            "mode": identity.mode,
        }
        if self._pinned_checkpoint is not None:
            acc_sig = inspect.signature(TurnFrameAccumulator.__init__)
            if "runtime_key" in acc_sig.parameters:
                acc_kwargs["runtime_key"] = self._pinned_checkpoint.runtime_key
            if "checkpoint_id" in acc_sig.parameters:
                acc_kwargs["checkpoint_id"] = self._pinned_checkpoint.checkpoint_id
            if "checkpoint_sha" in acc_sig.parameters:
                acc_kwargs["checkpoint_sha"] = self._pinned_checkpoint.checkpoint_sha
        self._acc = TurnFrameAccumulator(**acc_kwargs)

    async def _combined_is_cancelled(self) -> bool:
        if self._timed_out or self._was_cancelled:
            return True
        if self._user_is_cancelled is not None:
            return bool(await self._user_is_cancelled())
        return False

    def _try_claim_timeout_audit(self) -> bool:
        """三态审计栅栏：仅在 idle 时抢占 writing 权（非超时已落库时由 _saved_assistant 防重入）。"""
        if self._timeout_audit_state != "idle":
            return False
        self._timeout_audit_state = "writing"
        return True

    def _force_claim_fallback_timeout_audit(self) -> bool:
        """硬超时强杀后幂等抢占兜底审计写入权（仅在尚未真正 written 时允许补写）。"""
        if self._timeout_audit_state == "written":
            return False
        self._timeout_audit_state = "written"
        return True

    def _mark_timeout_audit_written(self) -> None:
        self._timeout_audit_state = "written"

    def _reset_timeout_audit_state(self) -> None:
        if self._timeout_audit_state == "writing":
            self._timeout_audit_state = "idle"

    def _ensure_flush_task(self) -> asyncio.Task[str]:
        """幂等创建收尾落库任务句柄，供外层在宽限期内等待或在硬超时取消。"""
        if self._flush_task is None:
            self._flush_task = asyncio.create_task(self._flush_assistant())
        return self._flush_task

    @staticmethod
    def _extract_tool_result_meta(
        lm: LlmMessage,
        blk: Any,
        *,
        is_hitl_resume: bool,
    ) -> tuple[ToolResultKind, bool, str | None, dict[str, Any]]:
        """从 LlmMessage.metadata 与工具结果块安全提取语义分类与占位保护参数（零 getattr）。"""
        src_meta: Mapping[str, Any] = lm.metadata if isinstance(lm.metadata, Mapping) else {}
        raw_ph_ids = src_meta.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
        if raw_ph_ids is None:
            raw_ph_ids = src_meta.get("placeholder_call_ids")
        ph_id_set: set[str] | None = None
        if (
            isinstance(raw_ph_ids, (Sequence, set, frozenset))
            and not isinstance(raw_ph_ids, (str, bytes))
            and len(raw_ph_ids) > 0
        ):
            ph_id_set = {str(x) for x in raw_ph_ids}
        # 若存在 placeholderCallIds 且当前 call_id 不在其中，严禁把行级占位属性广播给真实结果块
        row_meta_applies = ph_id_set is None or str(blk.call_id) in ph_id_set

        raw_kind: Any = None
        if row_meta_applies:
            raw_kind = src_meta.get("result_kind")
            if raw_kind is None:
                raw_kind = src_meta.get("resultKind")
        if raw_kind is None:
            try:
                raw_kind = blk.result_kind
            except AttributeError:
                raw_kind = None
        result_kind: ToolResultKind = (
            raw_kind if isinstance(raw_kind, str) and raw_kind in TOOL_RESULT_KINDS else "executed"
        )
        placeholder_reason: str | None = None
        is_ph_flag = False
        if row_meta_applies:
            raw_reason = src_meta.get(TOOL_RESULT_PLACEHOLDER_REASON_KEY)
            if raw_reason is None:
                raw_reason = src_meta.get("placeholder_reason")
            placeholder_reason = str(raw_reason) if isinstance(raw_reason, str) and raw_reason else None
            is_ph_flag = bool(src_meta.get(TOOL_RESULT_PLACEHOLDER_META_KEY) or src_meta.get("is_placeholder"))

        item_meta: dict[str, Any] = {}
        if is_ph_flag or result_kind != "executed":
            item_meta[TOOL_RESULT_PLACEHOLDER_META_KEY] = True
            item_meta["is_placeholder"] = True
            item_meta["result_kind"] = result_kind
        if placeholder_reason is not None:
            item_meta[TOOL_RESULT_PLACEHOLDER_REASON_KEY] = placeholder_reason

        raw_only_ph = src_meta.get("only_if_placeholder")
        only_if_placeholder = bool(raw_only_ph) if isinstance(raw_only_ph, bool) else is_hitl_resume
        return result_kind, only_if_placeholder, placeholder_reason, item_meta

    async def _combined_on_step_persisted(self, msgs: Sequence[LlmMessage], kind: str) -> None:
        remaining_msgs: list[LlmMessage] = []
        if kind == "tool_results" and self._runner.pairing_port is not None:
            pairing = self._runner.pairing_port
            is_hitl_resume = self._turn_input.hitl_resolution is not None
            batch_items: list[ToolResultUpsertItem] = []
            block_is_placeholder: list[bool] = []
            for lm in msgs:
                if lm.role != "tool":
                    continue
                for blk in lm.blocks:
                    if blk.type != "tool_result":
                        continue
                    rk, only_if_ph, ph_reason, item_meta = self._extract_tool_result_meta(
                        lm,
                        blk,
                        is_hitl_resume=is_hitl_resume,
                    )
                    block_is_placeholder.append(
                        bool(
                            item_meta.get(TOOL_RESULT_PLACEHOLDER_META_KEY)
                            or item_meta.get("is_placeholder")
                            or rk != "executed"
                        )
                    )
                    batch_items.append(
                        ToolResultUpsertItem(
                            call_id=blk.call_id,
                            name=blk.name,
                            content=blk.content,
                            is_error=blk.is_error,
                            result_kind=rk,
                            only_if_placeholder=only_if_ph,
                            placeholder_reason=ph_reason,
                            metadata=item_meta,
                        )
                    )
            outcomes: list[bool] = []
            if batch_items:
                try:
                    # 按初始化期缓存探测结果安全分发：支持批量直调批量接口，否则优雅委托单条助手
                    if self._runner._pairing_supports_batch and isinstance(pairing, BatchToolResultPairingPort):
                        res = await pairing.upsert_tool_results(self._conversation_uid, batch_items)
                    else:
                        res = await default_upsert_tool_results(pairing, self._conversation_uid, batch_items)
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
                    consumed_any = False
                    remaining_ph_call_ids: list[str] = []
                    for blk in lm.blocks:
                        if blk.type == "tool_result":
                            if not outcomes[cursor]:
                                unhandled_blocks.append(blk)
                                if block_is_placeholder[cursor]:
                                    remaining_ph_call_ids.append(str(blk.call_id))
                            else:
                                consumed_any = True
                            cursor += 1
                        else:
                            unhandled_blocks.append(blk)
                    if unhandled_blocks:
                        cleaned_meta = dict(lm.metadata)
                        if consumed_any:
                            if not remaining_ph_call_ids:
                                # 部分项已被消费且剩余项不含任何占位块，精确剥离全部行级脏占位标记
                                for dirty_key in (
                                    TOOL_RESULT_PLACEHOLDER_META_KEY,
                                    "is_placeholder",
                                    TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY,
                                    "placeholder_call_ids",
                                    TOOL_RESULT_PLACEHOLDER_REASON_KEY,
                                    "placeholder_reason",
                                    "result_kind",
                                    "resultKind",
                                ):
                                    cleaned_meta.pop(dirty_key, None)
                            else:
                                # 仍含占位块时同步收窄 placeholderCallIds 至剩余占位项，避免污染同消息真实项
                                cleaned_meta[TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY] = list(remaining_ph_call_ids)
                                if "placeholder_call_ids" in cleaned_meta:
                                    cleaned_meta["placeholder_call_ids"] = list(remaining_ph_call_ids)
                        remaining_msgs.append(
                            LlmMessage(
                                role=lm.role,
                                blocks=tuple(unhandled_blocks),
                                metadata=cleaned_meta,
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
        return build_turn_audit_record(
            run_id=self._run_id,
            conversation_uid=self._conversation_uid,
            user_id=self._user_id,
            principal=self._principal,
            mode=self._mode,
            snap=snap,
            elapsed_ms=elapsed_ms,
            ttft_ms=self._ttft_ms,
            was_cancelled=self._was_cancelled,
            timed_out=self._timed_out,
            saw_terminal_frame=self._saw_terminal_frame,
            unhandled_exc=self._unhandled_exc,
        )

    def _normalize_incomplete_snapshot(self, snap: TurnSnapshot) -> TurnSnapshot:
        if (
            self._saw_terminal_frame
            and snap.finish_reason == "circuit_breaker"
            and (snap.status != "error" or snap.phase != "failed")
        ):
            return snap.model_copy(update={"status": "error", "phase": "failed"})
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
        snap = stamp_snapshot_provenance(
            self._normalize_incomplete_snapshot(self._acc.to_snapshot()),
            self._pinned_checkpoint,
        )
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
        is_failed = (
            snap.status == "error"
            or snap.phase == "failed"
            or snap.finish_reason == "circuit_breaker"
            or snap.error is not None
        )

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
        has_hitl_pin = self._pinned_checkpoint is not None and (is_hitl_paused or snap.pending_hitl is not None)
        should_persist_empty = bool(
            ((self._runner.persist_empty_deliverable_assistant and has_non_text_deliverable) or has_hitl_pin)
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
                if self._pinned_checkpoint is not None:
                    msg_meta["pinnedCheckpoint"] = self._pinned_checkpoint.to_metadata_dict()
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
        claimed_timeout = False
        should_write_audit = self._runner.audits is not None
        if should_write_audit and self._timed_out:
            claimed_timeout = self._try_claim_timeout_audit()
            should_write_audit = claimed_timeout
        if should_write_audit and self._runner.audits is not None:
            try:
                audit = await self._runner.audits.record_turn_audit(audit)
                # 先写入 _final_audit 再标记 written，消除外层读取审计终态时的微秒竞态
                self._final_audit = audit
                # 无论是否由 timeout 栅栏抢占，正常落库成功后均置 written 防微秒窗被 TURN_TIMEOUT 覆盖
                self._mark_timeout_audit_written()
            except asyncio.CancelledError:
                if claimed_timeout:
                    # 写入期间被取消必须复位为 idle，允许外层兜底补写 TURN_TIMEOUT 审计
                    self._reset_timeout_audit_state()
                raise
            except Exception:
                if claimed_timeout:
                    self._reset_timeout_audit_state()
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
        # P0-A：经受信任回调直接写入 AgentContext.system_prefix_override，不再走外部 metadata
        if self._system_prefix_override and not ctx.system_prefix_override:
            ctx.system_prefix_override = self._system_prefix_override
        if self._pinned_checkpoint is not None:
            for k, v in self._pinned_checkpoint.to_metadata_dict().items():
                ctx.metadata[k] = v
        if self._user_on_context_created is not None:
            res = self._user_on_context_created(ctx)
            if inspect.isawaitable(res):
                await res

    def build_outcome(self) -> TurnRunOutcome:
        snap = self._final_snapshot or stamp_snapshot_provenance(
            self._normalize_incomplete_snapshot(self._acc.to_snapshot()),
            self._pinned_checkpoint,
        )
        elapsed_ms = max(0, int((time.perf_counter() - self._started_at) * 1000))
        audit = self._final_audit or self._build_turn_audit(snap, elapsed_ms)
        final_meta = dict(self._ctx.metadata) if self._ctx is not None else dict(self._turn_input.metadata)
        audit_is_turn_timeout = (
            self._final_audit is not None
            and self._final_audit.status == "cancelled"
            and self._final_audit.reason_detail == "TURN_TIMEOUT"
        )
        eff_timed_out = (
            False
            if (self._saw_terminal_frame and self._timeout_audit_state == "written" and not audit_is_turn_timeout)
            else self._timed_out
        )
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
            cancelled=self._was_cancelled or eff_timed_out or snap.status == "cancelled" or snap.phase == "cancelled",
            timed_out=eff_timed_out,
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
        lease = acquire_checkpoint_lease(self._runner.checkpoint_resolver, self._pinned_checkpoint)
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
                    frame = stamp_frame_provenance(frame, self._pinned_checkpoint)
                    self._acc.apply(frame)
                    if isinstance(frame.payload, HitlRequestEventPayload):
                        remember_hitl_pin(
                            self._runner._hitl_pins,
                            conversation_uid=self._conversation_uid,
                            request_id=frame.payload.request_id,
                            pinned=self._pinned_checkpoint,
                        )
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
                        # 统一收口至 _ensure_flush_task()，消除 done/error 路径直接调用导致双写竞争
                        flushed_text = await self._ensure_flush_task() or ""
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
            release_checkpoint_lease(lease)
            # 使用显式 _flush_task 由外层宽限期内等待/硬超时取消，消除裸 asyncio.shield 孤儿任务
            flush_task = self._ensure_flush_task()
            if not flush_task.done():
                await flush_task


__all__ = ["RunnerExecutionSession"]
