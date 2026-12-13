"""高层会话运行时门面（AgentSessionService），串联控制平面、断点续流、存储与异步交付。"""

from __future__ import annotations

import contextlib
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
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
from tidaltolabs.agent_protocol import (
    ArtifactRefBlock,
    AsyncTaskCreatedPayload,
    CanonicalMessage,
    ContentBlock,
    ContentDeltaPayload,
    SseEventFrame,
    TextBlock,
    ToolAuditRecord,
    TransitionRecord,
    TurnAuditRecord,
    TurnAuditStatus,
    TurnFrameAccumulator,
    TurnPhase,
    TurnSnapshot,
    format_sse_frame,
)

from tidaltolabs.agent_runtime.artifacts import ArtifactStore
from tidaltolabs.agent_runtime.async_runner import AsyncJobManager
from tidaltolabs.agent_runtime.audit import AuditStore
from tidaltolabs.agent_runtime.broker import RunMeta, RunStreamBroker
from tidaltolabs.agent_runtime.stores import ConversationRecord, ConversationStore, TaskLedgerStore


def _canonical_to_history_dicts(messages: list[CanonicalMessage]) -> list[dict[str, Any]]:
    """将持久化 CanonicalMessage 列表转换为 TurnInput 兼容的纯对话历史字典。"""
    history: list[dict[str, Any]] = []
    for msg in messages:
        if msg.role not in {"user", "assistant"}:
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


class AgentSessionService:
    """一站式有状态会话运行门面，供 HTTP / WebSocket 服务薄层直接装配暴露端点。"""

    def __init__(
        self,
        *,
        app: AgentRuntimeApp,
        broker: RunStreamBroker,
        conversations: ConversationStore,
        task_ledger: TaskLedgerStore,
        artifacts: ArtifactStore,
        audits: AuditStore | None = None,
        history_limit: int = 40,
        artifact_ttl_seconds: int | None = None,
        auto_compact_history: bool = True,
        compactor_slot: str = "chat.compactor",
    ) -> None:
        self.app = app
        self.broker = broker
        self.conversations = conversations
        self.task_ledger = task_ledger
        self.artifacts = artifacts
        self.audits = audits
        self._history_limit = history_limit
        self._auto_compact_history = auto_compact_history
        self._compactor_slot = compactor_slot
        self.jobs = AsyncJobManager(
            task_ledger=task_ledger,
            artifacts=artifacts,
            conversations=conversations,
            broker=broker,
            artifact_ttl_seconds=artifact_ttl_seconds,
        )
        if self.audits is not None:
            self.app.registry.add_audit_listener(self._on_tool_audit_event)

    async def _on_tool_audit_event(self, event: ToolAuditEvent, ctx: AgentContext) -> None:
        """将控制平面发出的标准化工具审计事件异步持久化至 AuditStore。"""
        if self.audits is None:
            return
        with contextlib.suppress(Exception):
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

    async def ensure_conversation(
        self,
        *,
        conversation_uid: str | None,
        user_id: str | int,
        mode: str = "default",
        title: str = "新对话",
        principal: str | None = None,
    ) -> ConversationRecord:
        """若会话已存在则返回（校验 user_id），否则自动新建会话。"""
        if conversation_uid:
            existing = await self.conversations.get_conversation(conversation_uid, user_id=user_id)
            if existing is not None:
                return existing
        cid = conversation_uid or f"conv_{uuid.uuid4().hex[:12]}"
        return await self.conversations.create_conversation(
            cid,
            user_id=user_id,
            mode=mode,
            title=title,
            principal=principal,
        )

    async def start_turn(
        self,
        *,
        message: str,
        user_id: str | int,
        username: str = "anonymous",
        mode: str = "default",
        conversation_uid: str | None = None,
        principal: str | None = None,
        hitl_resolution: HitlResolution | None = None,
        metadata: dict[str, Any] | None = None,
        run_id: str | None = None,
        is_cancelled: Callable[[], Awaitable[bool]] | None = None,
        before_step: BeforeStepCallback | None = None,
        on_step_persisted: OnStepPersistedCallback | None = None,
    ) -> tuple[str, str]:
        """落库本轮 user 消息并在 Broker 启动异步流式运行，返回 (conversation_uid, run_id)。"""
        conv = await self.ensure_conversation(
            conversation_uid=conversation_uid,
            user_id=user_id,
            mode=mode,
            title=message[:30] if message else "新对话",
            principal=principal,
        )
        prior_msgs = await self.conversations.get_messages(conv.conversation_uid, limit=self._history_limit)
        history = _canonical_to_history_dicts(prior_msgs)

        user_msg = CanonicalMessage(
            id=f"msg_{uuid.uuid4().hex[:10]}",
            role="user",
            blocks=[TextBlock(text=message)],
            metadata=dict(metadata or {}),
        )
        await self.conversations.append_messages(conv.conversation_uid, [user_msg])

        turn = TurnInput(
            message=message,
            mode=mode,
            history=history,
            context_summary=conv.rolling_summary,
            hitl_resolution=hitl_resolution,
            metadata=dict(metadata or {}),
        )

        async def _runner(assigned_run_id: str) -> AsyncIterator[SseEventFrame]:
            assistant_chunks: list[str] = []
            saved_assistant = False
            acc = TurnFrameAccumulator(
                run_id=assigned_run_id,
                conversation_uid=conv.conversation_uid,
                mode=mode,
            )
            started_at = time.perf_counter()
            ttft_ms: int | None = None

            def _build_turn_audit(snap: TurnSnapshot, elapsed_ms: int) -> TurnAuditRecord:
                status_map: dict[str, TurnAuditStatus] = {
                    "cancelled": "cancelled",
                    "awaiting_hitl": "hitl_paused",
                    "error": "failed",
                }
                audit_status: TurnAuditStatus = status_map.get(snap.status, "succeeded")
                telem = snap.telemetry or {}
                usage = snap.usage or {}
                err = snap.error or {}
                subagent_count = sum(len(s.subagent_steps) for s in snap.steps)
                compacted = telem.get("compactedLayers") or telem.get("compacted_layers") or []
                tripped = telem.get("trippedScopes") or telem.get("tripped_scopes") or []
                guard_lat = telem.get("guardLatencyMs") or telem.get("guard_latency_ms") or 0
                return TurnAuditRecord(
                    run_id=assigned_run_id,
                    conversation_uid=conv.conversation_uid,
                    user_id=str(user_id),
                    principal=str(principal) if principal is not None else None,
                    mode=mode,
                    status=audit_status,
                    finish_reason=snap.finish_reason,
                    reason_detail=snap.reason_detail,
                    total_steps=snap.total_steps if snap.total_steps is not None else len(snap.steps),
                    tool_call_count=len(snap.steps),
                    subagent_count=subagent_count,
                    latency_ms=snap.total_ms if snap.total_ms is not None else elapsed_ms,
                    ttft_ms=ttft_ms,
                    prompt_tokens=int(usage.get("promptTokens") or usage.get("prompt_tokens") or 0),
                    completion_tokens=int(usage.get("completionTokens") or usage.get("completion_tokens") or 0),
                    total_tokens=int(usage.get("totalTokens") or usage.get("total_tokens") or 0),
                    cached_tokens=int(usage.get("cachedTokens") or usage.get("cached_tokens") or 0),
                    model_slot=str(telem.get("modelSlot") or telem.get("model_slot"))
                    if (telem.get("modelSlot") or telem.get("model_slot")) is not None
                    else None,
                    provider_id=str(telem.get("providerId") or telem.get("provider_id"))
                    if (telem.get("providerId") or telem.get("provider_id")) is not None
                    else None,
                    system1_ready=bool(telem.get("system1Ready") or telem.get("system1_ready") or False),
                    guard_verdict=str(telem.get("guardVerdict") or telem.get("guard_verdict"))
                    if (telem.get("guardVerdict") or telem.get("guard_verdict")) is not None
                    else None,
                    guard_source=str(telem.get("guardSource") or telem.get("guard_source"))
                    if (telem.get("guardSource") or telem.get("guard_source")) is not None
                    else None,
                    guard_latency_ms=int(guard_lat),
                    fast_lane_route=str(telem.get("fastLaneRoute") or telem.get("fast_lane_route"))
                    if (telem.get("fastLaneRoute") or telem.get("fast_lane_route")) is not None
                    else None,
                    compacted_layers=[str(x) for x in compacted] if isinstance(compacted, list) else [],
                    tripped_scopes=[str(x) for x in tripped] if isinstance(tripped, list) else [],
                    error_code=str(err.get("errorCode") or err.get("error_code"))
                    if (err.get("errorCode") or err.get("error_code")) is not None
                    else None,
                    error_message=str(err.get("message")) if err.get("message") is not None else None,
                    telemetry=dict(telem),
                )

            async def _flush_assistant() -> None:
                nonlocal saved_assistant
                if saved_assistant:
                    return
                saved_assistant = True
                elapsed_ms = max(0, int((time.perf_counter() - started_at) * 1000))
                snap = acc.to_snapshot()
                telem_raw = snap.telemetry or {}
                snap_updates: dict[str, Any] = {}
                raw_phase = telem_raw.get("phase")
                valid_phases = {
                    "ingress",
                    "route",
                    "reconcile",
                    "call_llm",
                    "act_tools",
                    "exit_gate",
                    "parked_hitl",
                    "finalize",
                    "done",
                    "failed",
                    "cancelled",
                }
                if isinstance(raw_phase, str) and raw_phase in valid_phases:
                    phase_val: TurnPhase = raw_phase  # type: ignore[assignment]
                    snap_updates["phase"] = phase_val
                raw_transitions = telem_raw.get("transitions")
                if isinstance(raw_transitions, list) and raw_transitions:
                    parsed_transitions: list[TransitionRecord] = []
                    for item in raw_transitions:
                        with contextlib.suppress(Exception):
                            parsed_transitions.append(TransitionRecord.model_validate(item))
                    if parsed_transitions:
                        snap_updates["transitions"] = parsed_transitions
                if snap_updates:
                    snap = snap.model_copy(update=snap_updates)
                final_text = (snap.clean_content or "".join(assistant_chunks)).strip()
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
                    blocks: list[ContentBlock] = [TextBlock(text=final_text)] if final_text else []
                    await self.conversations.append_messages(
                        conv.conversation_uid,
                        [
                            CanonicalMessage(
                                id=f"msg_{uuid.uuid4().hex[:10]}",
                                role="assistant",
                                blocks=blocks,
                                metadata={
                                    "runId": assigned_run_id,
                                    "turnSnapshot": snap.model_dump(by_alias=True, mode="json"),
                                },
                            )
                        ],
                    )
                if self.audits is not None:
                    with contextlib.suppress(Exception):
                        await self.audits.record_turn_audit(_build_turn_audit(snap, elapsed_ms))
                if self._auto_compact_history and final_text:
                    with contextlib.suppress(Exception):
                        all_msgs = await self.conversations.get_messages(
                            conv.conversation_uid,
                            limit=max(self._history_limit * 2, 100),
                        )
                        all_history = _canonical_to_history_dicts(all_msgs)
                        latest_conv = await self.conversations.get_conversation(conv.conversation_uid)
                        existing_summary = (
                            latest_conv.rolling_summary if latest_conv is not None else conv.rolling_summary
                        )
                        outcome = await self.app.compaction.maybe_compact_history(
                            llm=self.app.llm,
                            compactor_slot=self._compactor_slot,
                            existing_summary=existing_summary,
                            history=all_history,
                        )
                        if outcome.compacted and outcome.summary:
                            await self.conversations.update_conversation(
                                conv.conversation_uid,
                                rolling_summary=outcome.summary,
                            )

            async def _combined_is_cancelled() -> bool:
                if await self.broker.is_cancelled(assigned_run_id):
                    return True
                if is_cancelled is not None:
                    return bool(await is_cancelled())
                return False

            try:
                async for frame in self.app.run_turn(
                    turn,
                    user_id=user_id,
                    username=username,
                    principal=principal,
                    conversation_uid=conv.conversation_uid,
                    run_id=assigned_run_id,
                    is_cancelled=_combined_is_cancelled,
                    before_step=before_step,
                    on_step_persisted=on_step_persisted,
                ):
                    acc.apply(frame)
                    if isinstance(frame.payload, ContentDeltaPayload):
                        if ttft_ms is None and frame.payload.delta:
                            ttft_ms = max(0, int((time.perf_counter() - started_at) * 1000))
                        assistant_chunks.append(frame.payload.delta)
                    elif frame.event == "content_reset":
                        # 出口改写或独白重置前清理暂存分片，避免旧草稿污染落库消息
                        assistant_chunks.clear()
                    elif isinstance(frame.payload, AsyncTaskCreatedPayload):
                        task_type = frame.payload.task_type
                        handler = self.app.get_executor(task_type)
                        if handler is not None:
                            ctx = self.app.create_context(
                                user_id=user_id,
                                username=username,
                                mode=mode,
                                principal=principal,
                                conversation_uid=conv.conversation_uid,
                                run_id=assigned_run_id,
                                turn=turn,
                            )
                            await self.jobs.submit(
                                handler=handler,
                                task_type=task_type,
                                title=frame.payload.title,
                                payload=dict(frame.payload.summary_payload),
                                ctx=ctx,
                                task_uid=frame.payload.task_uid,
                                run_id=assigned_run_id,
                                emit_created_event=False,
                            )
                    if frame.event in {"done", "error"}:
                        await _flush_assistant()
                    yield frame
            finally:
                await _flush_assistant()

        assigned = await self.broker.start_run(
            conversation_uid=conv.conversation_uid,
            user_id=user_id,
            runner_factory=_runner,
            run_id=run_id,
        )
        return conv.conversation_uid, assigned

    async def stream_run(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        """订阅或断点续流回放指定 run 的全部事件帧。"""
        async for frame in self.broker.subscribe(run_id, after_seq=after_seq):
            yield frame

    async def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
        """按标准 SSE 文本帧格式订阅或断点续流回放指定 run 的事件流（含心跳注释保活）。"""
        subscribe_sse = getattr(self.broker, "subscribe_sse", None)
        if callable(subscribe_sse):
            async for chunk in subscribe_sse(run_id, after_seq=after_seq):
                yield chunk
            return
        async for frame in self.stream_run(run_id, after_seq=after_seq):
            yield format_sse_frame(frame.event, frame.payload)

    async def cancel_run(self, run_id: str) -> bool:
        """取消正在进行的流式运行。"""
        return await self.broker.cancel_run(run_id)

    async def get_run_meta(self, run_id: str) -> RunMeta | None:
        """查询运行元数据。"""
        return await self.broker.get_meta(run_id)

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        """查询会话当前活跃中的 run_id（用于前端刷新重连探测）。"""
        return await self.broker.get_active_run_id(conversation_uid)

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        """优雅停机，先收口异步后台任务，再关闭流式运行经纪人。"""
        await self.jobs.shutdown(grace_seconds=grace_seconds)
        await self.broker.shutdown(grace_seconds=grace_seconds)
