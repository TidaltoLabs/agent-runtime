"""Web/SSE 异步流传输协调器（TurnLifecycleCoordinator）：组合 TurnRunner + RunStreamBroker。"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    HitlResolution,
)
from tidaltolabs.agent_core.state import BeforeStepCallback, OnStepPersistedCallback
from tidaltolabs.agent_protocol import DonePayload, SseEventFrame

from tidaltolabs.agent_runtime.async_runner import AsyncJobManager
from tidaltolabs.agent_runtime.broker import RunMeta, RunStreamBroker
from tidaltolabs.agent_runtime.errors import TurnTimeoutError
from tidaltolabs.agent_runtime.ports import (
    AuditSink,
    EmptyReplyFallbackPort,
    FrameTransform,
    PreparedTurn,
    SummaryPort,
    ToolResultPairingPort,
    TurnContextLoader,
    TurnHistoryPort,
    TurnLoadRequest,
)
from tidaltolabs.agent_runtime.runner import (
    DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT,
    TurnRunner,
    canonical_to_history_dicts,
    llm_messages_to_canonical,
    stringify_principal,
)
from tidaltolabs.agent_runtime.runner.converters import aclosing_iter


@dataclass(slots=True)
class _PreparedTurnGate:
    """协调「抢占 Broker 会话锁 -> 持锁加载历史与落库 user 消息 -> 唤醒内核推演」的同步门控。"""

    ready: asyncio.Event = field(default_factory=asyncio.Event)
    aborted: bool = False
    prepared: PreparedTurn | None = None

    def release(self, prepared: PreparedTurn) -> None:
        self.prepared = prepared
        self.ready.set()

    def abort(self) -> None:
        self.aborted = True
        self.ready.set()

    async def wait_ready(self) -> PreparedTurn:
        await self.ready.wait()
        if self.aborted or self.prepared is None:
            raise asyncio.CancelledError
        return self.prepared


class TurnLifecycleCoordinator:
    """维度 2 · Web/SSE 协调壳层：组合零 Broker 执行核 `TurnRunner` 与 `RunStreamBroker`。

    负责会话防重入锁、后台流式执行、`afterSeq` 断点续流与 SSE 帧转换；
    若宿主无需 SSE 断点续流（如 IM / CLI 网关），可直接消费 `TurnRunner`。
    """

    def __init__(
        self,
        *,
        broker: RunStreamBroker,
        runner: TurnRunner | None = None,
        app: AgentRuntimeApp | None = None,
        history: TurnHistoryPort | None = None,
        summary_port: SummaryPort | None = None,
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
        context_loader: TurnContextLoader | None = None,
        pairing_port: ToolResultPairingPort | None = None,
        empty_reply_fallback: EmptyReplyFallbackPort | None = None,
        default_empty_reply: str | None = None,
        paused_sibling_placeholder: str = "（该工具调用因人工确认暂停暂未执行。）",
    ) -> None:
        self.broker = broker
        if runner is not None:
            self.runner = runner
            self.app = runner.app
            self.history = runner.history
            self.summary_port = runner.summary_port
            self.audits = runner.audits
            self.jobs = runner.jobs
        else:
            if app is None or history is None:
                raise ValueError("未注入 runner 时，必须同时提供 app 与 history。")
            self.app = app
            self.history = history
            self.summary_port = summary_port
            self.audits = audits
            self.jobs = jobs
            self.runner = TurnRunner(
                app=app,
                history=history,
                summary_port=summary_port,
                context_loader=context_loader,
                pairing_port=pairing_port,
                empty_reply_fallback=empty_reply_fallback,
                audits=audits,
                jobs=jobs,
                frame_transform=frame_transform,
                history_limit=history_limit,
                auto_compact_history=auto_compact_history,
                compactor_slot=compactor_slot,
                persist_intermediate_steps=persist_intermediate_steps,
                persist_final_assistant=persist_final_assistant,
                persist_empty_deliverable_assistant=persist_empty_deliverable_assistant,
                dedupe_paired_tool_results=dedupe_paired_tool_results,
                default_empty_reply=default_empty_reply,
                paused_sibling_placeholder=paused_sibling_placeholder,
            )

    @property
    def frame_transform(self) -> FrameTransform | None:
        """委托读写底层 `TurnRunner.frame_transform`。"""
        return self.runner.frame_transform

    @frame_transform.setter
    def frame_transform(self, value: FrameTransform | None) -> None:
        self.runner.frame_transform = value

    @property
    def history_limit(self) -> int:
        """委托读写底层 `TurnRunner.history_limit`。"""
        return self.runner.history_limit

    @history_limit.setter
    def history_limit(self, value: int) -> None:
        self.runner.history_limit = value

    @property
    def auto_compact_history(self) -> bool:
        """委托读写底层 `TurnRunner.auto_compact_history`。"""
        return self.runner.auto_compact_history

    @auto_compact_history.setter
    def auto_compact_history(self, value: bool) -> None:
        self.runner.auto_compact_history = value

    @property
    def compactor_slot(self) -> str:
        """委托读写底层 `TurnRunner.compactor_slot`。"""
        return self.runner.compactor_slot

    @compactor_slot.setter
    def compactor_slot(self, value: str) -> None:
        self.runner.compactor_slot = value

    @property
    def persist_intermediate_steps(self) -> bool:
        """委托读写底层 `TurnRunner.persist_intermediate_steps`。"""
        return self.runner.persist_intermediate_steps

    @persist_intermediate_steps.setter
    def persist_intermediate_steps(self, value: bool) -> None:
        self.runner.persist_intermediate_steps = value

    @property
    def persist_final_assistant(self) -> bool:
        """委托读写底层 `TurnRunner.persist_final_assistant`。"""
        return self.runner.persist_final_assistant

    @persist_final_assistant.setter
    def persist_final_assistant(self, value: bool) -> None:
        self.runner.persist_final_assistant = value

    @property
    def persist_empty_deliverable_assistant(self) -> bool:
        """委托读写底层 `TurnRunner.persist_empty_deliverable_assistant`。"""
        return self.runner.persist_empty_deliverable_assistant

    @persist_empty_deliverable_assistant.setter
    def persist_empty_deliverable_assistant(self, value: bool) -> None:
        self.runner.persist_empty_deliverable_assistant = value

    @property
    def dedupe_paired_tool_results(self) -> bool:
        """委托读写底层 `TurnRunner.dedupe_paired_tool_results`。"""
        return self.runner.dedupe_paired_tool_results

    @dedupe_paired_tool_results.setter
    def dedupe_paired_tool_results(self, value: bool) -> None:
        self.runner.dedupe_paired_tool_results = value

    def schedule_compaction(self, *, conversation_uid: str, run_id: str) -> None:
        """非阻塞调度后台历史滚动摘要任务。"""
        self.runner.schedule_compaction(conversation_uid=conversation_uid, run_id=run_id)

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
        llm: Any | None = None,
        fallback_since: datetime | None = None,
        on_context_created: Callable[[AgentContext], Awaitable[None] | None] | None = None,
        timeout_seconds: float | None = None,
    ) -> tuple[str, str]:
        """校验模式权限、抢占 Broker 锁、加载历史、落库 user 消息并启动异步运行流。"""
        if timeout_seconds is not None and (isinstance(timeout_seconds, bool) or not (timeout_seconds > 0)):
            raise ValueError(f"timeout_seconds 必须为正数: {timeout_seconds!r}")
        started_perf = time.perf_counter()
        deadline = (time.monotonic() + float(timeout_seconds)) if timeout_seconds is not None else None

        mode_spec = self.app.get_mode(mode)
        mode_spec.access_policy.check_mode_access(mode_spec.name, principal)

        gate = _PreparedTurnGate()

        async def _runner(assigned_run_id: str) -> AsyncIterator[SseEventFrame]:
            prepared = await gate.wait_ready()
            session_box: list[Any] = []

            async def _combined_cancel() -> bool:
                if deadline is not None and time.monotonic() >= deadline:
                    if session_box:
                        session_box[-1]._timed_out = True
                    return True
                if await self.broker.is_cancelled(assigned_run_id):
                    return True
                if is_cancelled is not None:
                    return bool(await is_cancelled())
                return False

            last_seq = 0
            saw_terminal = False
            timed_out_in_stream = False
            async with aclosing_iter(
                self.runner.stream_prepared_turn(
                    prepared,
                    conversation_uid=conversation_uid,
                    user_id=user_id,
                    username=username,
                    principal=principal,
                    run_id=assigned_run_id,
                    is_cancelled=_combined_cancel,
                    before_step=before_step,
                    on_step_persisted=on_step_persisted,
                    llm=llm,
                    on_context_created=on_context_created,
                    _session_box=session_box,
                )
            ) as stream:
                if deadline is None:
                    async for frame in stream:
                        last_seq = max(last_seq, frame.seq)
                        if frame.event in {"done", "error"}:
                            saw_terminal = True
                        yield frame
                else:
                    while True:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            if session_box:
                                session_box[-1]._timed_out = True
                            timed_out_in_stream = True
                            break
                        next_task = asyncio.create_task(stream.__anext__())
                        try:
                            done, _ = await asyncio.wait({next_task}, timeout=remaining)
                            if not done:
                                if session_box:
                                    session_box[-1]._timed_out = True
                                timed_out_in_stream = True
                                next_task.cancel()
                                with contextlib.suppress(BaseException):
                                    await next_task
                                break
                            try:
                                frame = await next_task
                            except StopAsyncIteration:
                                break
                        except BaseException:
                            if not next_task.done():
                                next_task.cancel()
                                with contextlib.suppress(BaseException):
                                    await next_task
                            raise
                        last_seq = max(last_seq, frame.seq)
                        if frame.event in {"done", "error"}:
                            saw_terminal = True
                        yield frame

            if timed_out_in_stream and not saw_terminal:
                if not session_box or session_box[-1]._final_audit is None:
                    elapsed_ms = max(0, int((time.perf_counter() - started_perf) * 1000))
                    await self.runner.record_timeout_audit(
                        run_id=assigned_run_id,
                        conversation_uid=conversation_uid,
                        user_id=user_id,
                        principal=principal,
                        mode=mode,
                        elapsed_ms=elapsed_ms,
                        error_message="轮次执行超过墙钟超时上限",
                    )
                term_seq = last_seq + 1
                yield SseEventFrame(
                    event="done",
                    seq=term_seq,
                    payload=DonePayload(
                        seq=term_seq,
                        finish_reason="cancelled",
                        reason_detail="TURN_TIMEOUT",
                    ),
                )

        assigned = await self.broker.start_run(
            conversation_uid=conversation_uid,
            user_id=user_id,
            runner_factory=_runner,
            run_id=run_id,
            metadata=dict(metadata or {}),
        )
        try:
            load_req = TurnLoadRequest(
                conversation_uid=conversation_uid,
                message=message,
                user_id=user_id,
                username=username,
                mode=mode,
                principal=principal,
                hitl_resolution=hitl_resolution,
                metadata=dict(metadata or {}),
                run_id=assigned,
                context_summary_override=context_summary_override,
                persist_user_message=True,
                fallback_since=fallback_since,
            )
            if deadline is None:
                prepared = await self.runner.prepare_turn(load_req)
            else:
                prep_remaining = max(0.0, deadline - time.monotonic())
                prepared = await asyncio.wait_for(self.runner.prepare_turn(load_req), timeout=prep_remaining)
        except BaseException as exc:
            is_timeout = isinstance(exc, (TimeoutError, asyncio.TimeoutError))
            try:
                gate.abort()
            finally:
                if is_timeout:
                    elapsed_ms = max(0, int((time.perf_counter() - started_perf) * 1000))
                    await self.runner.record_timeout_audit(
                        run_id=assigned,
                        conversation_uid=conversation_uid,
                        user_id=user_id,
                        principal=principal,
                        mode=mode,
                        elapsed_ms=elapsed_ms,
                        error_message="轮次准备阶段超过墙钟超时上限",
                    )
                with contextlib.suppress(Exception):
                    await asyncio.shield(self.broker.cancel_run(assigned))
            if is_timeout:
                raise TurnTimeoutError("轮次准备阶段超过墙钟超时上限。", run_id=assigned) from exc
            raise
        gate.release(prepared)
        return conversation_uid, assigned

    async def stream_frames(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        """直接订阅强类型 SseEventFrame 流（供自研网关或自定义流式出口零重编码消费）。"""
        async with aclosing_iter(self.broker.subscribe_frames(run_id, after_seq=after_seq)) as stream:
            async for frame in stream:
                yield frame

    async def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
        """订阅标准 SSE 文本流（含心跳保活）。"""
        async with aclosing_iter(self.broker.subscribe_sse(run_id, after_seq=after_seq)) as stream:
            async for chunk in stream:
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
        await self.runner.wait_background_tasks(timeout=timeout)

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        """优雅停机：先停止 Broker 活跃流，再委托 TurnRunner 收口后台任务与监听器。"""
        await self.broker.shutdown(grace_seconds=grace_seconds)
        await self.runner.shutdown(grace_seconds=grace_seconds)


__all__ = [
    "TurnLifecycleCoordinator",
    "canonical_to_history_dicts",
    "llm_messages_to_canonical",
    "stringify_principal",
]
