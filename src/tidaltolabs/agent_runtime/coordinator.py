"""无表微内核轮次生命周期协调器（TurnLifecycleCoordinator）。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import time
import uuid
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    BeforeStepCallback,
    HitlResolution,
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
    SseEventFrame,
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
from tidaltolabs.agent_runtime.broker import RunMeta, RunStreamBroker
from tidaltolabs.agent_runtime.ports import (
    AuditSink,
    FrameTransform,
    SummaryPort,
    TurnHistoryPort,
)

logger = logging.getLogger(__name__)


def canonical_to_history_dicts(messages: list[CanonicalMessage]) -> list[dict[str, Any]]:
    """将持久化 CanonicalMessage 列表无损转换为 TurnInput 兼容的历史消息字典。"""
    history: list[dict[str, Any]] = []
    for msg in messages:
        if msg.role not in {"user", "assistant", "tool"}:
            continue
        has_structured_block = any(
            isinstance(blk, (ToolCallBlock, ToolResultBlock, ThinkingBlock, ImageBlock))
            for blk in msg.blocks
        )
        if has_structured_block or msg.role == "tool":
            serialized_blocks: list[dict[str, Any]] = []
            for blk in msg.blocks:
                if isinstance(blk, ArtifactRefBlock):
                    serialized_blocks.append(
                        {"type": "text", "text": f"[异步产出: {blk.title} ({blk.status})]"}
                    )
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


@dataclass(slots=True)
class _PreparedTurnGate:
    """协调「抢占 Broker 会话锁 -> 持锁加载历史与落库 user 消息 -> 唤醒内核推演」的同步门控。"""

    ready: asyncio.Event = field(default_factory=asyncio.Event)
    aborted: bool = False
    turn_input: TurnInput | None = None

    def release(self, turn_input: TurnInput) -> None:
        self.turn_input = turn_input
        self.ready.set()

    def abort(self) -> None:
        self.aborted = True
        self.ready.set()

    async def wait_ready(self) -> TurnInput:
        await self.ready.wait()
        if self.aborted or self.turn_input is None:
            raise asyncio.CancelledError
        return self.turn_input


class _TurnRunSession:
    """单次后台轮次运行的独立状态执行器（消除多层嵌套闭包）。"""

    def __init__(
        self,
        *,
        coordinator: TurnLifecycleCoordinator,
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
    ) -> None:
        self._coord = coordinator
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

        self._assistant_chunks: list[str] = []
        self._saved_assistant = False
        self._saw_terminal_frame = False
        self._was_cancelled = False
        self._unhandled_exc: Exception | None = None
        self._ttft_ms: int | None = None
        self._started_at = time.perf_counter()
        self._acc = TurnFrameAccumulator(
            run_id=run_id,
            conversation_uid=conversation_uid,
            mode=mode,
        )

    async def _combined_is_cancelled(self) -> bool:
        if await self._coord.broker.is_cancelled(self._run_id):
            return True
        if self._user_is_cancelled is not None:
            return bool(await self._user_is_cancelled())
        return False

    async def _combined_on_step_persisted(self, msgs: Sequence[LlmMessage], kind: str) -> None:
        if self._coord.persist_intermediate_steps and kind != "final_answer":
            canonical_steps = llm_messages_to_canonical(
                msgs,
                run_id=self._run_id,
                step_kind=kind,
            )
            if canonical_steps:
                try:
                    await self._coord.history.append_messages(self._conversation_uid, canonical_steps)
                except Exception:
                    logger.warning(
                        "写入步级中间消息失败 conversation_uid=%s run_id=%s kind=%s",
                        self._conversation_uid,
                        self._run_id,
                        kind,
                        exc_info=True,
                    )
        if self._user_on_step_persisted is not None:
            await self._user_on_step_persisted(msgs, kind)

    def _build_turn_audit(self, snap: TurnSnapshot, elapsed_ms: int) -> TurnAuditRecord:
        telem = snap.telemetry or {}
        usage = snap.usage or {}
        err = snap.error or {}
        guard_verdict = telem.get("guardVerdict")
        if self._was_cancelled or snap.status == "cancelled" or snap.phase == "cancelled":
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
        if audit_status == "failed" and self._unhandled_exc is not None:
            if not err_code:
                err_code = type(self._unhandled_exc).__name__
            if not err_msg:
                err_msg = str(self._unhandled_exc)

        subagent_ids = {
            sub.subagent_id
            for s in snap.steps
            for sub in s.subagent_steps
            if sub.subagent_id
        }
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
            reason_detail=snap.reason_detail,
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
        if self._was_cancelled:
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
            return ""
        self._saved_assistant = True
        elapsed_ms = max(0, int((time.perf_counter() - self._started_at) * 1000))
        snap = self._normalize_incomplete_snapshot(self._acc.to_snapshot())
        final_text = (snap.clean_content if snap.content else "".join(self._assistant_chunks)).strip()
        has_deliverable = bool(
            final_text
            or snap.steps
            or snap.charts
            or snap.custom_artifacts
            or snap.evidence_tables
            or snap.tasks
            or snap.pending_hitl is not None
            or snap.error is not None
        )
        if has_deliverable:
            try:
                blocks: list[ContentBlock] = [TextBlock(text=final_text)] if final_text else []
                await self._coord.history.append_messages(
                    self._conversation_uid,
                    [
                        CanonicalMessage(
                            id=f"msg_{uuid.uuid4().hex[:10]}",
                            role="assistant",
                            blocks=blocks,
                            metadata={
                                "runId": self._run_id,
                                "turnSnapshot": snap.model_dump(by_alias=True, mode="json"),
                            },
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
        if self._coord.audits is not None:
            try:
                await self._coord.audits.record_turn_audit(self._build_turn_audit(snap, elapsed_ms))
            except Exception:
                logger.warning(
                    "写入轮次审计记录失败 conversation_uid=%s run_id=%s",
                    self._conversation_uid,
                    self._run_id,
                    exc_info=True,
                )
        return final_text

    async def _dispatch_async_task(self, payload: AsyncTaskCreatedPayload) -> None:
        if self._coord.jobs is None:
            return
        task_type = payload.task_type
        handler = self._coord.app.get_executor(task_type)
        stashed_payload = await self._coord.app.dispatch_payload_store.pop(payload.task_uid)
        public_summary = dict(payload.summary_payload)
        exec_payload = dict(stashed_payload) if stashed_payload is not None else dict(public_summary)
        if handler is None:
            return
        ctx = self._coord.app.create_context(
            user_id=self._user_id,
            username=self._username,
            mode=self._mode,
            principal=self._principal,
            conversation_uid=self._conversation_uid,
            run_id=self._run_id,
            turn=self._turn_input,
            is_cancelled=self._combined_is_cancelled,
        )
        await self._coord.jobs.submit(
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
        transform = self._coord.frame_transform
        if transform is None:
            return frame
        transformed = transform(frame)
        if inspect.isawaitable(transformed):
            transformed = await transformed
        return transformed

    async def run_stream(self) -> AsyncIterator[SseEventFrame]:
        """执行单轮推演并流式产出（可选经 FrameTransform 加工后的）SSE 帧。"""
        try:
            async for raw_frame in self._coord.app.run_turn(
                self._turn_input,
                user_id=self._user_id,
                username=self._username,
                principal=self._principal,
                conversation_uid=self._conversation_uid,
                run_id=self._run_id,
                is_cancelled=self._combined_is_cancelled,
                before_step=self._before_step,
                on_step_persisted=self._combined_on_step_persisted,
            ):
                frame = await self._apply_frame_transform(raw_frame)
                if frame is None:
                    continue
                self._acc.apply(frame)
                if isinstance(frame.payload, ContentDeltaPayload):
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
                if frame.event == "done" and self._coord.auto_compact_history and flushed_text:
                    self._coord.schedule_compaction(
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


class TurnLifecycleCoordinator:
    """无表运行态微内核轮次协调器（仅依赖 TurnHistoryPort + RunStreamBroker，可按需契合宿主自有表）。"""

    def __init__(
        self,
        *,
        app: AgentRuntimeApp,
        broker: RunStreamBroker,
        history: TurnHistoryPort,
        summary_port: SummaryPort | None = None,
        audits: AuditSink | None = None,
        jobs: AsyncJobManager | None = None,
        frame_transform: FrameTransform | None = None,
        history_limit: int = 40,
        auto_compact_history: bool = True,
        compactor_slot: str = "chat.compactor",
        persist_intermediate_steps: bool = True,
    ) -> None:
        self.app = app
        self.broker = broker
        self.history = history
        self.summary_port = summary_port
        self.audits = audits
        self.jobs = jobs
        self.frame_transform = frame_transform
        self.history_limit = history_limit
        self.auto_compact_history = auto_compact_history
        self.compactor_slot = compactor_slot
        self.persist_intermediate_steps = persist_intermediate_steps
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
        update_conv = getattr(self.history, "update_conversation", None)
        if callable(update_conv):
            res = update_conv(conversation_uid, rolling_summary=summary)
            if inspect.isawaitable(res):
                await res

    def schedule_compaction(self, *, conversation_uid: str, run_id: str) -> None:
        """非阻塞调度后台历史滚动摘要任务。"""
        task = asyncio.create_task(
            self._compact_history_bg(conversation_uid=conversation_uid, run_id=run_id)
        )
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _compact_history_bg(self, *, conversation_uid: str, run_id: str) -> None:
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
                    llm=self.app.llm,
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

    async def start_turn(
        self,
        *,
        conversation_uid: str,
        message: str,
        user_id: str | int,
        username: str = "anonymous",
        mode: str = "default",
        principal: Any = None,
        hitl_resolution: HitlResolution | None = None,
        metadata: dict[str, Any] | None = None,
        run_id: str | None = None,
        is_cancelled: Callable[[], Awaitable[bool]] | None = None,
        before_step: BeforeStepCallback | None = None,
        on_step_persisted: OnStepPersistedCallback | None = None,
        context_summary_override: str | None = None,
    ) -> tuple[str, str]:
        """校验模式权限、抢占 Broker 锁、加载历史、落库 user 消息并启动异步运行流。"""
        mode_spec = self.app.get_mode(mode)
        mode_spec.access_policy.check_mode_access(mode_spec.name, principal)

        user_msg = CanonicalMessage(
            id=f"msg_{uuid.uuid4().hex[:10]}",
            role="user",
            blocks=[TextBlock(text=message)],
            metadata=dict(metadata or {}),
        )
        gate = _PreparedTurnGate()

        async def _runner(assigned_run_id: str) -> AsyncIterator[SseEventFrame]:
            turn_input = await gate.wait_ready()
            session = _TurnRunSession(
                coordinator=self,
                run_id=assigned_run_id,
                conversation_uid=conversation_uid,
                user_id=user_id,
                username=username,
                mode=mode,
                principal=principal,
                turn_input=turn_input,
                is_cancelled=is_cancelled,
                before_step=before_step,
                on_step_persisted=on_step_persisted,
            )
            async for frame in session.run_stream():
                yield frame

        assigned = await self.broker.start_run(
            conversation_uid=conversation_uid,
            user_id=user_id,
            runner_factory=_runner,
            run_id=run_id,
            metadata=dict(metadata or {}),
        )
        try:
            prior_msgs = await self.history.get_recent_messages(
                conversation_uid,
                limit=self.history_limit,
            )
            rolling_summary = (
                context_summary_override
                if context_summary_override is not None
                else await self._read_rolling_summary(conversation_uid)
            )
            turn_input = TurnInput(
                message=message,
                mode=mode,
                history=canonical_to_history_dicts(prior_msgs),
                context_summary=rolling_summary,
                hitl_resolution=hitl_resolution,
                metadata=dict(metadata or {}),
            )
            await self.history.append_messages(conversation_uid, [user_msg])
        except BaseException:
            try:
                gate.abort()
            finally:
                with contextlib.suppress(Exception):
                    await asyncio.shield(self.broker.cancel_run(assigned))
            raise
        gate.release(turn_input)
        return conversation_uid, assigned

    async def stream_frames(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        """直接订阅强类型 SseEventFrame 流（供自研网关或自定义流式出口零重编码消费）。"""
        async for frame in self.broker.subscribe(run_id, after_seq=after_seq):
            yield frame

    async def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
        """订阅标准 SSE 文本流（含心跳保活）。"""
        async for chunk in self.broker.subscribe_sse(run_id, after_seq=after_seq):
            yield chunk

    async def cancel_run(self, run_id: str, *, user_id: str | int | None = None) -> bool:
        """取消运行中的流式执行（可选校验属主）。"""
        return await self.broker.cancel_run(run_id, user_id=user_id)

    async def get_run_meta(self, run_id: str) -> RunMeta | None:
        """查询运行元数据。"""
        return await self.broker.get_meta(run_id)

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        """查询会话当前活跃的 run_id。"""
        return await self.broker.get_active_run_id(conversation_uid)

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
        """优雅停机：先停止新流与异步任务，再收口后台摘要协程，最后注销审计监听器。"""
        await self.broker.shutdown(grace_seconds=grace_seconds)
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
    "TurnLifecycleCoordinator",
    "canonical_to_history_dicts",
    "llm_messages_to_canonical",
    "stringify_principal",
]
