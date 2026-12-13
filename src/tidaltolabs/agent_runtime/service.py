"""高层会话运行时门面（AgentSessionService），串联控制平面、断点续流、存储与异步交付。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Any, cast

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
    format_sse_frame,
    normalize_guard_source,
)

from tidaltolabs.agent_runtime.artifacts import ArtifactStore
from tidaltolabs.agent_runtime.async_runner import AsyncJobManager
from tidaltolabs.agent_runtime.audit import AuditStore
from tidaltolabs.agent_runtime.broker import RunMeta, RunStreamBroker
from tidaltolabs.agent_runtime.errors import ConversationAccessError
from tidaltolabs.agent_runtime.stores import ConversationRecord, ConversationStore, TaskLedgerStore

logger = logging.getLogger(__name__)


def _canonical_to_history_dicts(messages: list[CanonicalMessage]) -> list[dict[str, Any]]:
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


def _llm_messages_to_canonical(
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
        persist_intermediate_steps: bool = True,
        worker_id: str | None = None,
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
        self._persist_intermediate_steps = persist_intermediate_steps
        self._audit_listener_registered = False
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._compact_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()
        self.jobs = AsyncJobManager(
            task_ledger=task_ledger,
            artifacts=artifacts,
            conversations=conversations,
            broker=broker,
            artifact_ttl_seconds=artifact_ttl_seconds,
            worker_id=worker_id,
        )
        if self.audits is not None:
            # 幂等去重：共享同一 AgentRuntimeApp 与同一 AuditStore 构造多实例时避免重复挂载工具审计监听
            existing_listeners = getattr(self.app.registry, "_audit_listeners", None)
            already_bound_same_store = isinstance(existing_listeners, list) and any(
                getattr(getattr(fn, "__self__", None), "audits", None) is self.audits
                and getattr(fn, "__name__", None) == "_on_tool_audit_event"
                for fn in existing_listeners
            )
            if not already_bound_same_store:
                self.app.registry.add_audit_listener(self._on_tool_audit_event)
                self._audit_listener_registered = True

    async def _on_tool_audit_event(self, event: ToolAuditEvent, ctx: AgentContext) -> None:
        """将控制平面发出的标准化工具审计事件异步持久化至 AuditStore。"""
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

    async def ensure_conversation(
        self,
        *,
        conversation_uid: str | None,
        user_id: str | int,
        mode: str = "default",
        title: str = "新对话",
        principal: str | None = None,
    ) -> ConversationRecord:
        """若会话已存在则返回（严格校验归属禁止覆写他人会话），否则自动新建会话。"""
        if conversation_uid:
            existing = await self.conversations.get_conversation(conversation_uid)
            if existing is not None:
                if str(existing.user_id) != str(user_id):
                    raise ConversationAccessError("无权复用或覆盖其他用户的会话资源。")
                return existing
        cid = conversation_uid or f"conv_{uuid.uuid4().hex[:12]}"
        return await self.conversations.create_conversation(
            cid,
            user_id=user_id,
            mode=mode,
            title=title,
            principal=principal,
        )

    async def _load_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int,
    ) -> list[CanonicalMessage]:
        """优先调用倒序近 N 条查询，向后兼容未实现 get_recent_messages 的自定义 Store。"""
        recent_fn = getattr(self.conversations, "get_recent_messages", None)
        if callable(recent_fn):
            res = await recent_fn(conversation_uid, limit=limit)
            return list(cast(Sequence[CanonicalMessage], res))
        return await self.conversations.get_messages(conversation_uid, limit=limit)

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
        """先抢占 Broker 会话锁再落库 user 消息并启动异步流式运行，返回 (conversation_uid, run_id)。"""
        conv = await self.ensure_conversation(
            conversation_uid=conversation_uid,
            user_id=user_id,
            mode=mode,
            title=message[:30] if message else "新对话",
            principal=principal,
        )
        prior_msgs = await self._load_recent_messages(conv.conversation_uid, limit=self._history_limit)
        history = _canonical_to_history_dicts(prior_msgs)

        user_msg = CanonicalMessage(
            id=f"msg_{uuid.uuid4().hex[:10]}",
            role="user",
            blocks=[TextBlock(text=message)],
            metadata=dict(metadata or {}),
        )
        turn = TurnInput(
            message=message,
            mode=mode,
            history=history,
            context_summary=conv.rolling_summary,
            hitl_resolution=hitl_resolution,
            metadata=dict(metadata or {}),
        )

        # 使用门控事件确保：只有抢到 Broker 锁并落库 user 消息后，后台协程才开始推演与写后续消息
        user_msg_ready = asyncio.Event()
        user_msg_aborted = False

        async def _runner(assigned_run_id: str) -> AsyncIterator[SseEventFrame]:
            await user_msg_ready.wait()
            if user_msg_aborted:
                raise asyncio.CancelledError

            assistant_chunks: list[str] = []
            saved_assistant = False
            saw_terminal_frame = False
            was_cancelled = False
            unhandled_exc: Exception | None = None
            acc = TurnFrameAccumulator(
                run_id=assigned_run_id,
                conversation_uid=conv.conversation_uid,
                mode=mode,
            )
            started_at = time.perf_counter()
            ttft_ms: int | None = None

            def _build_turn_audit(snap: TurnSnapshot, elapsed_ms: int) -> TurnAuditRecord:
                telem = snap.telemetry or {}
                usage = snap.usage or {}
                err = snap.error or {}
                guard_verdict = telem.get("guardVerdict") or telem.get("guard_verdict")
                if was_cancelled or snap.status == "cancelled" or snap.phase == "cancelled":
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
                    or not saw_terminal_frame
                    or snap.status in {"error", "streaming"}
                    or snap.phase == "failed"
                    or unhandled_exc is not None
                ):
                    audit_status = "failed"
                else:
                    audit_status = "succeeded"

                err_code = err.get("errorCode") or err.get("error_code")
                err_msg = err.get("message")
                if audit_status == "failed" and unhandled_exc is not None:
                    if not err_code:
                        err_code = type(unhandled_exc).__name__
                    if not err_msg:
                        err_msg = str(unhandled_exc)

                subagent_ids = {
                    sub.subagent_id
                    for s in snap.steps
                    for sub in s.subagent_steps
                    if getattr(sub, "subagent_id", None)
                }
                subagent_count = len(subagent_ids)
                tool_call_count = sum(1 for s in snap.steps if not getattr(s, "is_meta", False))
                compacted = telem.get("compactedLayers") or telem.get("compacted_layers") or []
                tripped = telem.get("trippedScopes") or telem.get("tripped_scopes") or []
                guard_lat = telem.get("guardLatencyMs") or telem.get("guard_latency_ms") or 0
                raw_gs = telem.get("guardSource") or telem.get("guard_source")
                norm_gs = normalize_guard_source(raw_gs) if raw_gs is not None else None
                return TurnAuditRecord(
                    run_id=assigned_run_id,
                    conversation_uid=conv.conversation_uid,
                    user_id=str(user_id),
                    principal=str(principal) if principal is not None else None,
                    mode=mode,
                    status=audit_status,
                    finish_reason=snap.finish_reason,
                    reason_detail=snap.reason_detail,
                    phase=snap.phase,
                    transition_count=len(snap.transitions),
                    total_steps=snap.total_steps if snap.total_steps is not None else len(snap.steps),
                    tool_call_count=tool_call_count,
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
                    guard_verdict=str(guard_verdict) if guard_verdict is not None else None,
                    guard_source=norm_gs,
                    guard_latency_ms=int(guard_lat),
                    fast_lane_route=str(telem.get("fastLaneRoute") or telem.get("fast_lane_route"))
                    if (telem.get("fastLaneRoute") or telem.get("fast_lane_route")) is not None
                    else None,
                    compacted_layers=[str(x) for x in compacted] if isinstance(compacted, list) else [],
                    tripped_scopes=[str(x) for x in tripped] if isinstance(tripped, list) else [],
                    error_code=str(err_code) if err_code is not None else None,
                    error_message=str(err_msg) if err_msg is not None else None,
                    telemetry=dict(telem),
                )

            async def _flush_assistant() -> str:
                nonlocal saved_assistant
                if saved_assistant:
                    return ""
                saved_assistant = True
                elapsed_ms = max(0, int((time.perf_counter() - started_at) * 1000))
                snap = acc.to_snapshot()
                if not saw_terminal_frame:
                    if was_cancelled:
                        snap = snap.model_copy(
                            update={
                                "status": "cancelled",
                                "phase": "cancelled",
                                "finish_reason": snap.finish_reason or "cancelled",
                            }
                        )
                    elif unhandled_exc is not None:
                        snap = snap.model_copy(
                            update={
                                "status": "error",
                                "phase": "failed",
                                "finish_reason": snap.finish_reason or "error",
                                "error": snap.error
                                or {
                                    "errorCode": type(unhandled_exc).__name__,
                                    "message": str(unhandled_exc),
                                },
                            }
                        )
                    else:
                        snap = snap.model_copy(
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
                    try:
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
                    except Exception:
                        logger.warning(
                            "写入助手终版消息失败 conversation_uid=%s run_id=%s",
                            conv.conversation_uid,
                            assigned_run_id,
                            exc_info=True,
                        )
                if self.audits is not None:
                    try:
                        await self.audits.record_turn_audit(_build_turn_audit(snap, elapsed_ms))
                    except Exception:
                        logger.warning(
                            "写入轮次审计记录失败 conversation_uid=%s run_id=%s",
                            conv.conversation_uid,
                            assigned_run_id,
                            exc_info=True,
                        )
                return final_text

            async def _compact_history_bg() -> None:
                """终态帧发出后按会话串行执行历史滚动摘要，避免阻塞 done 推送与旧摘要覆盖新摘要。"""
                lock = self._compact_locks.get(conv.conversation_uid)
                if lock is None:
                    lock = asyncio.Lock()
                    self._compact_locks[conv.conversation_uid] = lock
                async with lock:
                    try:
                        all_msgs = await self._load_recent_messages(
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
                    except Exception:
                        logger.warning(
                            "自动压缩历史摘要失败 conversation_uid=%s run_id=%s",
                            conv.conversation_uid,
                            assigned_run_id,
                            exc_info=True,
                        )

            async def _combined_on_step_persisted(msgs: Sequence[LlmMessage], kind: str) -> None:
                # 终版答复由 _flush_assistant 附带完整 TurnSnapshot 统一持久化，避免重复落库
                if self._persist_intermediate_steps and kind != "final_answer":
                    canonical_steps = _llm_messages_to_canonical(
                        msgs,
                        run_id=assigned_run_id,
                        step_kind=kind,
                    )
                    if canonical_steps:
                        try:
                            await self.conversations.append_messages(conv.conversation_uid, canonical_steps)
                        except Exception:
                            logger.warning(
                                "写入步级中间消息失败 conversation_uid=%s run_id=%s kind=%s",
                                conv.conversation_uid,
                                assigned_run_id,
                                kind,
                                exc_info=True,
                            )
                if on_step_persisted is not None:
                    await on_step_persisted(msgs, kind)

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
                    on_step_persisted=_combined_on_step_persisted,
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
                        # 优先消费服务端进程内暂存的完整执行载荷（含受保护字段），账本仅保存脱敏 summaryPayload
                        stashed_payload = (
                            self.app.pop_dispatch_payload(frame.payload.task_uid)
                            if hasattr(self.app, "pop_dispatch_payload")
                            else None
                        )
                        public_summary = dict(frame.payload.summary_payload)
                        exec_payload = dict(stashed_payload) if stashed_payload is not None else dict(public_summary)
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
                                payload=exec_payload,
                                summary_payload=public_summary,
                                ctx=ctx,
                                task_uid=frame.payload.task_uid,
                                run_id=assigned_run_id,
                                emit_created_event=False,
                            )
                    flushed_text = ""
                    if frame.event in {"done", "error"}:
                        saw_terminal_frame = True
                        flushed_text = await _flush_assistant() or ""
                    if frame.event == "done" and self._auto_compact_history and flushed_text:
                        # 在 yield done 前非阻塞调度后台摘要，避免调用方于终态即 break 漏调度
                        bg_task = asyncio.create_task(_compact_history_bg())
                        self._bg_tasks.add(bg_task)
                        bg_task.add_done_callback(self._bg_tasks.discard)
                    yield frame
            except asyncio.CancelledError:
                was_cancelled = True
                raise
            except Exception as exc:
                unhandled_exc = exc
                raise
            finally:
                await asyncio.shield(_flush_assistant())

        assigned = await self.broker.start_run(
            conversation_uid=conv.conversation_uid,
            user_id=user_id,
            runner_factory=_runner,
            run_id=run_id,
        )
        try:
            await self.conversations.append_messages(conv.conversation_uid, [user_msg])
        except BaseException:
            # 先唤醒已启动的后台运行器使其立即感知中止，再用 shield 通知 broker 释放活跃锁
            try:
                user_msg_aborted = True
                user_msg_ready.set()
            finally:
                with contextlib.suppress(Exception):
                    await asyncio.shield(self.broker.cancel_run(assigned))
            raise
        user_msg_ready.set()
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

    async def wait_background_tasks(self, *, timeout: float = 5.0) -> None:
        """等待当前所有已调度的非阻塞后台任务（如异步历史摘要）完成。"""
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
        if self._audit_listener_registered:
            remove_fn = getattr(self.app.registry, "remove_audit_listener", None)
            if callable(remove_fn):
                remove_fn(self._on_tool_audit_event)
            self._audit_listener_registered = False
