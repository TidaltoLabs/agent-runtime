"""零 Broker 纯执行微内核（TurnRunner）。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import time
import uuid
import weakref
from collections import OrderedDict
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

from tidaltolabs.agent_runtime.checkpoint_ports import (
    CheckpointResolver,
    PinnedCheckpointRef,
    validate_runtime_key,
)
from tidaltolabs.agent_runtime.ports import (
    FrameConsumer,
    PreparedTurn,
    SummaryPort,
    TurnContextLoader,
    TurnLoadRequest,
    TurnRunOutcome,
)
from tidaltolabs.agent_runtime.runner._audit_helper import _is_non_timeout_terminal_written
from tidaltolabs.agent_runtime.runner._checkpoint_helper import resolve_checkpoint_for_turn
from tidaltolabs.agent_runtime.runner._runner_init import (
    _make_weak_audit_listener,
    _resolve_paused_sibling_placeholder,
    _validate_pairing_port,
    _validate_positive_finite,
)
from tidaltolabs.agent_runtime.runner.config import (
    DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT,
    SessionIdentity,
    SessionRunOptions,
    TurnPorts,
    TurnRunnerConfig,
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


class TurnRunner:
    """维度 1 · 纯执行微内核（零 RunStreamBroker / 零数据库 / 零 Web 依赖）。

    既可直接面向 IM 网关、CLI 与定时任务提供直驱执行（`run_turn` / `stream_turn`），
    也可被 `TurnLifecycleCoordinator` 组合以承载 SSE 断点续流。
    """

    def __init__(
        self,
        *,
        app: AgentRuntimeApp,
        ports: TurnPorts | None = None,
        config: TurnRunnerConfig | None = None,
    ) -> None:
        p = ports or TurnPorts()
        c = config or TurnRunnerConfig()
        eff_history_limit = validate_history_limit(c.history_limit)
        eff_timeout_grace = _validate_positive_finite(c.timeout_grace_seconds, name="timeout_grace_seconds")
        eff_default_timeout = (
            _validate_positive_finite(c.default_timeout_seconds, name="default_timeout_seconds")
            if c.default_timeout_seconds is not None
            else None
        )
        pairing_supports_batch = _validate_pairing_port(p.pairing_port) if p.pairing_port is not None else False
        self.app = app
        self.history = p.history
        self.summary_port = p.summary_port
        self._default_loader: CanonicalHistoryLoader | None = None
        if p.context_loader is not None:
            self.context_loader: TurnContextLoader | None = p.context_loader
        elif p.history is not None:
            self._default_loader = CanonicalHistoryLoader(
                p.history, summary_port=p.summary_port, history_limit=eff_history_limit
            )
            self.context_loader = self._default_loader
        else:
            self.context_loader = None
        self.pairing_port = p.pairing_port
        self._pairing_supports_batch: bool = pairing_supports_batch
        self.empty_reply_fallback = p.empty_reply_fallback
        self.audits = p.audits
        self.jobs = p.jobs
        self.checkpoint_resolver: CheckpointResolver | None = p.checkpoint_resolver
        self.runtime_key: str | None = (
            validate_runtime_key(c.runtime_key) if c.runtime_key is not None else None
        )
        self.default_tenant_scope: str = c.default_tenant_scope
        self.frame_transform = c.frame_transform
        self._history_limit = eff_history_limit
        self.auto_compact_history = c.auto_compact_history
        self.compactor_slot = c.compactor_slot
        self.persist_intermediate_steps = c.persist_intermediate_steps
        self.persist_final_assistant = c.persist_final_assistant
        self.persist_empty_deliverable_assistant = c.persist_empty_deliverable_assistant
        self.dedupe_paired_tool_results = c.dedupe_paired_tool_results
        self.default_empty_reply = c.default_empty_reply
        self.paused_sibling_placeholder = _resolve_paused_sibling_placeholder(app, c.paused_sibling_placeholder)
        self.default_timeout_seconds = eff_default_timeout
        self.timeout_grace_seconds = eff_timeout_grace
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._stray_tasks: set[asyncio.Task[Any]] = set()
        self._compact_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()
        # 有界进程内 HITL 暂停 Checkpoint 锁定表（兼容 persist_empty_deliverable_assistant=False 空正文暂停卡）
        self._hitl_pins: OrderedDict[tuple[str, str], PinnedCheckpointRef] = OrderedDict()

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

    async def resolve_checkpoint_for_request(
        self,
        *,
        conversation_uid: str,
        user_id: str | int,
        username: str = "anonymous",
        mode: str = "default",
        principal: Any = None,
        hitl_resolution: Any = None,
        runtime_key: str | None = None,
        explicit_checkpoint_id: str | None = None,
        tenant_scope: str | None = None,
        pinned_checkpoint: PinnedCheckpointRef | None = None,
    ) -> PinnedCheckpointRef | None:
        """在入口处解析并校验 Checkpoint（未配置 `checkpoint_resolver` 时返回 `None` 保持 v1.2.0 行为）。"""
        return await resolve_checkpoint_for_turn(
            resolver=self.checkpoint_resolver,
            history=self.history,
            hitl_pins=self._hitl_pins,
            default_runtime_key=self.runtime_key,
            default_tenant_scope=self.default_tenant_scope,
            conversation_uid=conversation_uid,
            user_id=user_id,
            username=username,
            mode=mode,
            principal=principal,
            hitl_resolution=hitl_resolution,
            runtime_key=runtime_key,
            explicit_checkpoint_id=explicit_checkpoint_id,
            tenant_scope=tenant_scope,
            pinned_checkpoint=pinned_checkpoint,
        )

    async def prepare_turn(self, request: TurnLoadRequest) -> PreparedTurn:
        """校验模式权限、入口锁定 Checkpoint、委托 `TurnContextLoader` 装载上下文并落库 user 消息。"""
        mode_spec = self.app.get_mode(request.mode)
        mode_spec.access_policy.check_mode_access(mode_spec.name, request.principal)

        pinned = await self.resolve_checkpoint_for_request(
            conversation_uid=request.conversation_uid,
            user_id=request.user_id,
            username=request.username,
            mode=request.mode,
            principal=request.principal,
            hitl_resolution=request.hitl_resolution,
            runtime_key=request.runtime_key,
            explicit_checkpoint_id=request.explicit_checkpoint_id,
            tenant_scope=request.tenant_scope,
            pinned_checkpoint=request.pinned_checkpoint,
        )

        if self.context_loader is None:
            raise ValueError("TurnRunner.prepare_turn 需要提供 context_loader 或 history")

        prepared = await self.context_loader.load_turn(request)
        if pinned is not None and prepared.pinned_checkpoint is None:
            prepared.pinned_checkpoint = pinned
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
            self,
            identity=SessionIdentity(
                run_id=eff_run_id,
                conversation_uid=conversation_uid,
                user_id=user_id,
                username=username,
                mode=effective_turn_input.mode,
                principal=principal,
            ),
            options=SessionRunOptions(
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
                pinned_checkpoint=prepared.pinned_checkpoint,
            ),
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

    def _cancel_and_track_flush_task(self, session: Any, *, label: str) -> None:
        """取消未收敛的 `_flush_task` 并移交 `_stray_tasks` 追踪（防重复登记）。"""
        flush_task: asyncio.Task[Any] | None = session._flush_task if session is not None else None
        if flush_task is not None and not flush_task.done():
            flush_task.cancel()
            self._track_stray_task(flush_task, label=label)

    def _track_stray_task(self, task: asyncio.Task[Any], *, label: str) -> None:
        """接管硬超时后仍未收敛的孤儿任务，挂完成回调吞并异常并记录告警以防事件环报警。"""
        if task.done():
            with contextlib.suppress(BaseException):
                task.exception()
            return
        if task in self._stray_tasks:
            return
        self._stray_tasks.add(task)

        def _on_done(done_task: asyncio.Task[Any]) -> None:
            self._stray_tasks.discard(done_task)
            if done_task.cancelled():
                return
            exc = done_task.exception()
            if exc is not None:
                logger.warning("超时孤儿任务（%s）后台退出异常: %s", label, exc, exc_info=exc)

        task.add_done_callback(_on_done)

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
        eff_timeout = (
            _validate_positive_finite(timeout_seconds, name="timeout_seconds")
            if timeout_seconds is not None
            else self.default_timeout_seconds
        )
        started_perf = time.perf_counter()
        deadline = (time.monotonic() + eff_timeout) if eff_timeout is not None else None
        grace = self.timeout_grace_seconds
        if deadline is None:
            prepared = await self.prepare_turn(request)
        else:
            prep_timeout = max(0.0, deadline - time.monotonic())
            prep_task = asyncio.create_task(self.prepare_turn(request))
            prep_strayed = False
            try:
                done_prep, _ = await asyncio.wait({prep_task}, timeout=prep_timeout)
                if not done_prep:
                    prep_task.cancel()
                    try:
                        done_grace, _ = await asyncio.wait({prep_task}, timeout=grace)
                    except BaseException:
                        prep_strayed = True
                        self._track_stray_task(prep_task, label="prepare_turn")
                        raise
                    if not done_grace:
                        prep_task.cancel()
                        self._track_stray_task(prep_task, label="prepare_turn")
                    else:
                        with contextlib.suppress(BaseException):
                            prep_task.result()
                    return await self._build_timeout_outcome(
                        request,
                        started_perf=started_perf,
                        err_msg="轮次准备阶段超过墙钟超时上限",
                    )
                prepared = await prep_task
            except asyncio.CancelledError:
                if not prep_strayed and not prep_task.done():
                    prep_task.cancel()
                    try:
                        done_pc, _ = await asyncio.wait({prep_task}, timeout=grace)
                    except BaseException:
                        self._track_stray_task(prep_task, label="prepare_turn_cancel")
                        raise
                    if not done_pc:
                        prep_task.cancel()
                        self._track_stray_task(prep_task, label="prepare_turn_cancel")
                    else:
                        with contextlib.suppress(BaseException):
                            prep_task.result()
                raise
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
        driver_strayed = False
        try:
            done, _ = await asyncio.wait({driver_task}, timeout=remaining)
            if not done:
                # 阶段 1：仅在尚未见到终态帧时标记软超时并首次 cancel，避免打断正在落库的终态审计
                session = session_box[-1] if session_box else None
                if session is not None and not session._saw_terminal_frame:
                    session._timed_out = True
                    driver_task.cancel()
                # 阶段 2：宽限期内等待协作退出或终态自然落库（兼容 Python 3.10）
                try:
                    done_driver_grace, _ = await asyncio.wait({driver_task}, timeout=grace)
                except BaseException:
                    driver_strayed = True
                    self._cancel_and_track_flush_task(session, label="flush_assistant")
                    self._track_stray_task(driver_task, label="run_turn_driver")
                    raise
                if not done_driver_grace:
                    # 阶段 3：宽限期满强制 cancel 并移交 stray，绝不无限卡死
                    driver_task.cancel()
                    if session is not None and session._flush_task is not None and not session._flush_task.done():
                        session._flush_task.cancel()
                        try:
                            done_flush, _ = await asyncio.wait({session._flush_task}, timeout=min(grace, 0.05))
                        except BaseException:
                            driver_strayed = True
                            self._cancel_and_track_flush_task(session, label="flush_assistant")
                            self._track_stray_task(driver_task, label="run_turn_driver")
                            raise
                        if not done_flush:
                            self._cancel_and_track_flush_task(session, label="flush_assistant")
                        else:
                            with contextlib.suppress(BaseException):
                                session._flush_task.result()
                    self._track_stray_task(driver_task, label="run_turn_driver")
                else:
                    with contextlib.suppress(asyncio.CancelledError):
                        await driver_task
                if session is not None and _is_non_timeout_terminal_written(session):
                    session._timed_out = False
                    return outcome_box[-1] if outcome_box else session.build_outcome()
                if done_driver_grace and self.audits is None and session is not None:
                    return outcome_box[-1] if outcome_box else session.build_outcome()
                need_fallback_audit = session is None or (
                    session._force_claim_fallback_timeout_audit()
                    if not done_driver_grace
                    else session._try_claim_timeout_audit()
                )
                if need_fallback_audit or session is None:
                    return await self._build_timeout_outcome(
                        request, started_perf=started_perf, err_msg="轮次执行超过墙钟超时上限"
                    )
                if not outcome_box:
                    return session.build_outcome()
            else:
                await driver_task
        except asyncio.CancelledError:
            session = session_box[-1] if session_box else None
            if not driver_strayed and not driver_task.done():
                driver_task.cancel()
                try:
                    done_ext, _ = await asyncio.wait({driver_task}, timeout=grace)
                except BaseException:
                    self._cancel_and_track_flush_task(session, label="flush_assistant_cancel")
                    self._track_stray_task(driver_task, label="run_turn_external_cancel")
                    raise
                if not done_ext:
                    driver_task.cancel()
                self._cancel_and_track_flush_task(session, label="flush_assistant_cancel")
                if not done_ext:
                    self._track_stray_task(driver_task, label="run_turn_external_cancel")
                else:
                    with contextlib.suppress(BaseException):
                        driver_task.result()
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
        pending_stray = [t for t in list(self._stray_tasks) if not t.done()]
        all_pending = [*pending_bg, *pending_stray]
        if all_pending:
            eff_grace = max(0.1, grace_seconds)
            done_bg, still_pending = await asyncio.wait(all_pending, timeout=eff_grace)
            for task in still_pending:
                task.cancel()
            if still_pending:
                # P2-2：有界等待取消收敛，仍卡死者移交 stray 绝不让 shutdown() 永久挂死
                done_after, stubborn = await asyncio.wait(still_pending, timeout=min(eff_grace, 0.5))
                for task in done_after:
                    with contextlib.suppress(BaseException):
                        task.result()
                for task in stubborn:
                    logger.warning("shutdown 宽限期满仍有后台任务未退出，已移交 stray 追踪: %r", task)
                    self._track_stray_task(task, label="shutdown_stray")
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
    "TurnPorts",
    "TurnRunner",
    "TurnRunnerConfig",
]
