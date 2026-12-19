"""零 Broker 纯执行微内核（TurnRunner）。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import time
import uuid
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

from tidaltolabs.agent_core import AgentContext, AgentRuntimeApp, ToolAuditEvent, TurnInput
from tidaltolabs.agent_core.state import BeforeStepCallback, OnStepPersistedCallback
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    SseEventFrame,
    TextBlock,
    ToolAuditRecord,
    TurnAuditRecord,
    TurnSnapshot,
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
    TurnContextLoader,
    TurnHistoryPort,
    TurnLoadRequest,
    TurnRunOutcome,
)
from tidaltolabs.agent_runtime.runner.converters import (
    aclosing_iter,
    canonical_to_history_dicts,
    stringify_principal,
    strip_reserved_metadata_keys,
)
from tidaltolabs.agent_runtime.runner.loader import CanonicalHistoryLoader, validate_history_limit
from tidaltolabs.agent_runtime.runner.session import RunnerExecutionSession
from tidaltolabs.agent_runtime.stores import ConversationAdminPort

logger = logging.getLogger(__name__)

# TurnRunner 与 TurnLifecycleCoordinator 唯一共享默认值（默认不落库无正文交付空助手行，保护 C7 配对）
DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT: bool = False


def _make_weak_audit_listener(
    runner_ref: weakref.ReferenceType[TurnRunner],
    *,
    registry: Any,
    key: str,
) -> Callable[[ToolAuditEvent, AgentContext], Awaitable[None]]:
    """构造弱引用工具审计监听器，避免 registry 强引用阻碍 TurnRunner 垃圾回收。"""

    async def _listener(event: ToolAuditEvent, ctx: AgentContext) -> None:
        runner = runner_ref()
        if runner is None:
            with contextlib.suppress(Exception):
                registry.remove_audit_listener(key=key)
            return
        await runner._on_tool_audit_event(event, ctx)

    return _listener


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
        persist_empty_deliverable_assistant: bool = DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT,
        dedupe_paired_tool_results: bool = True,
        default_empty_reply: str | None = None,
        paused_sibling_placeholder: str = "（该工具调用因人工确认暂停暂未执行。）",
    ) -> None:
        eff_history_limit = validate_history_limit(history_limit)
        self.app = app
        self.history = history
        self.summary_port = summary_port
        self._default_loader: CanonicalHistoryLoader | None = None
        if context_loader is not None:
            self.context_loader: TurnContextLoader | None = context_loader
        elif history is not None:
            self._default_loader = CanonicalHistoryLoader(
                history, summary_port=summary_port, history_limit=eff_history_limit
            )
            self.context_loader = self._default_loader
        else:
            self.context_loader = None
        self.pairing_port = pairing_port
        self.empty_reply_fallback = empty_reply_fallback
        self.audits = audits
        self.jobs = jobs
        self.frame_transform = frame_transform
        self._history_limit = eff_history_limit
        self.auto_compact_history = auto_compact_history
        self.compactor_slot = compactor_slot
        self.persist_intermediate_steps = persist_intermediate_steps
        self.persist_final_assistant = persist_final_assistant
        self.persist_empty_deliverable_assistant = persist_empty_deliverable_assistant
        self.dedupe_paired_tool_results = dedupe_paired_tool_results
        self.default_empty_reply = default_empty_reply
        self.paused_sibling_placeholder = paused_sibling_placeholder
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._compact_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()

        # 实例唯一监听器键 + weakref.finalize 自动卸载：既防多实例互卸又防 GC 泄漏
        self._audit_listener_key: str | None = (
            f"turn_runner:{id(self)}:{uuid.uuid4().hex[:8]}" if self.audits is not None else None
        )
        self._audit_finalizer: weakref.finalize[Any, Any] | None = None
        if self._audit_listener_key is not None:
            listener = _make_weak_audit_listener(
                weakref.ref(self),
                registry=self.app.registry,
                key=self._audit_listener_key,
            )
            self.app.registry.add_audit_listener(listener, key=self._audit_listener_key)
            self._audit_finalizer = weakref.finalize(
                self,
                self.app.registry.remove_audit_listener,
                key=self._audit_listener_key,
            )

    @property
    def history_limit(self) -> int:
        """当前单轮历史消息装载条数上限。"""
        return self._history_limit

    @history_limit.setter
    def history_limit(self, value: int) -> None:
        validated = validate_history_limit(value)
        self._history_limit = validated
        if self._default_loader is not None:
            self._default_loader.history_limit = validated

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
        if isinstance(self.history, SummaryPort):
            return await self.history.get_rolling_summary(conversation_uid)
        if isinstance(self.history, ConversationAdminPort):
            conv = await self.history.get_conversation(conversation_uid)
            return conv.rolling_summary if conv is not None else None
        return None

    async def _write_rolling_summary(self, conversation_uid: str, summary: str) -> None:
        if self.summary_port is not None:
            await self.summary_port.save_rolling_summary(conversation_uid, summary)
            return
        if isinstance(self.history, SummaryPort):
            await self.history.save_rolling_summary(conversation_uid, summary)
            return
        if isinstance(self.history, ConversationAdminPort):
            await self.history.update_conversation(conversation_uid, rolling_summary=summary)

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
                # 后台滚动摘要为系统级任务，显式透传 user_id=None
                all_msgs = await self.history.get_recent_messages(
                    conversation_uid,
                    limit=max(self._history_limit * 2, 100),
                    user_id=None,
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
        # P0-A：外部 TurnInput.metadata 剥离保留前缀键；可信 system_prefix_override 改为经 on_context_created 注入 ctx
        if prepared.turn_input.metadata:
            cleaned_meta = strip_reserved_metadata_keys(prepared.turn_input.metadata)
            if len(cleaned_meta) != len(prepared.turn_input.metadata):
                prepared.turn_input = TurnInput(
                    message=prepared.turn_input.message,
                    mode=prepared.turn_input.mode,
                    history=prepared.turn_input.history,
                    context_summary=prepared.turn_input.context_summary,
                    hitl_resolution=prepared.turn_input.hitl_resolution,
                    metadata=cleaned_meta,
                )
        if prepared.fallback_since is None and request.fallback_since is not None:
            prepared.fallback_since = request.fallback_since

        if request.persist_user_message and not prepared.user_persisted and self.history is not None:
            user_msg = prepared.user_message or CanonicalMessage(
                id=f"msg_{uuid.uuid4().hex[:10]}",
                role="user",
                blocks=[TextBlock(text=request.message)],
                metadata=strip_reserved_metadata_keys(request.metadata),
            )
            await self.history.append_messages(
                request.conversation_uid,
                [user_msg],
                user_id=request.user_id,
            )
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
        _session_box: list[RunnerExecutionSession] | None = None,
    ) -> AsyncIterator[SseEventFrame]:
        """基于已装载的 `PreparedTurn` 驱动内核执行并直接异步产出 `SseEventFrame`。"""
        eff_run_id = run_id or f"run_{uuid.uuid4().hex[:12]}"
        effective_turn_input = prepared.turn_input
        if effective_turn_input.metadata:
            cleaned_meta = strip_reserved_metadata_keys(effective_turn_input.metadata)
            if len(cleaned_meta) != len(effective_turn_input.metadata):
                effective_turn_input = TurnInput(
                    message=effective_turn_input.message,
                    mode=effective_turn_input.mode,
                    history=effective_turn_input.history,
                    context_summary=effective_turn_input.context_summary,
                    hitl_resolution=effective_turn_input.hitl_resolution,
                    metadata=cleaned_meta,
                )
        # P0-A：仅经 on_context_created 写入受信任字段 ctx.system_prefix_override，绝不污染 metadata
        session = RunnerExecutionSession(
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
            system_prefix_override=prepared.system_prefix_override,
            context_window=prepared.context_window,
            micro_compact_trigger_tokens=prepared.micro_compact_trigger_tokens,
            overflow_hard_limit_tokens=prepared.overflow_hard_limit_tokens,
            fallback_since=prepared.fallback_since,
            on_context_created=on_context_created,
        )
        if _session_box is not None:
            _session_box.append(session)
        try:
            async with aclosing_iter(session.run_stream()) as stream:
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
        async with aclosing_iter(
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

    async def record_timeout_audit(
        self,
        *,
        run_id: str,
        conversation_uid: str,
        user_id: str | int,
        principal: Any,
        mode: str,
        elapsed_ms: int = 0,
        error_message: str = "轮次执行超过墙钟超时上限",
    ) -> TurnAuditRecord:
        """统一构造并按需持久化超时审计记录（供 TurnRunner 与 TurnLifecycleCoordinator 共用）。"""
        audit = TurnAuditRecord(
            run_id=run_id,
            conversation_uid=conversation_uid,
            user_id=str(user_id),
            principal=stringify_principal(principal),
            mode=mode,
            status="cancelled",
            finish_reason="cancelled",
            reason_detail="TURN_TIMEOUT",
            phase="cancelled",
            transition_count=0,
            total_steps=0,
            tool_call_count=0,
            subagent_count=0,
            latency_ms=max(0, int(elapsed_ms)),
            error_code="TURN_TIMEOUT",
            error_message=error_message,
        )
        if self.audits is not None:
            try:
                audit = await self.audits.record_turn_audit(audit)
            except Exception:
                logger.warning(
                    "写入超时轮次审计记录失败 conversation_uid=%s run_id=%s",
                    conversation_uid,
                    run_id,
                    exc_info=True,
                )
        return audit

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
        audit = await self.record_timeout_audit(
            run_id=eff_run_id,
            conversation_uid=request.conversation_uid,
            user_id=request.user_id,
            principal=request.principal,
            mode=request.mode,
            elapsed_ms=elapsed_ms,
            error_message=err_msg,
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
        session_box: list[RunnerExecutionSession] = []

        async def _consume_stream() -> None:
            async with aclosing_iter(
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
                if not session_box or session_box[-1]._final_audit is None:
                    return await self._build_timeout_outcome(
                        request,
                        started_perf=started_perf,
                        err_msg="轮次执行超过墙钟超时上限",
                    )
                if not outcome_box:
                    return session_box[-1].build_outcome()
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
        """优雅停机：收口后台摘要任务与异步作业池并幂等注销审计监听器。"""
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
        if self._audit_finalizer is not None:
            self._audit_finalizer()
            self._audit_finalizer = None
        self._audit_listener_key = None


__all__ = [
    "CanonicalHistoryLoader",
    "DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT",
    "TurnRunner",
]
