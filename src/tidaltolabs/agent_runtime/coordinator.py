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
from tidaltolabs.agent_protocol import DonePayload, ErrorPayload, SseEventFrame

from tidaltolabs.agent_runtime.broker import RunMeta, RunStreamBroker
from tidaltolabs.agent_runtime.errors import TurnTimeoutError
from tidaltolabs.agent_runtime.mapper import map_finish_reason
from tidaltolabs.agent_runtime.ports import (
    FrameTransform,
    PreparedTurn,
    TurnLoadRequest,
)
from tidaltolabs.agent_runtime.runner import (
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
    canonical_to_history_dicts,
    llm_messages_to_canonical,
    stringify_principal,
)
from tidaltolabs.agent_runtime.runner._audit_helper import _is_non_timeout_terminal_written
from tidaltolabs.agent_runtime.runner._runner_init import _validate_positive_finite
from tidaltolabs.agent_runtime.runner.converters import AsyncClosable, aclosing_iter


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
        ports: TurnPorts | None = None,
        config: TurnRunnerConfig | None = None,
    ) -> None:
        self.broker = broker
        if runner is not None:
            if app is not None or ports is not None or config is not None:
                raise ValueError("同时传入 runner 与 app/ports/config 会产生歧义，请二选一。")
            self.runner = runner
            self.app = runner.app
            self.history = runner.history
            self.summary_port = runner.summary_port
            self.audits = runner.audits
            self.jobs = runner.jobs
        else:
            if app is None or ports is None or ports.history is None:
                raise ValueError("未注入 runner 时，必须同时提供 app 与 ports（含 history）。")
            self.app = app
            self.history = ports.history
            self.summary_port = ports.summary_port
            self.audits = ports.audits
            self.jobs = ports.jobs
            self.runner = TurnRunner(
                app=app,
                ports=ports,
                config=config,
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
        runtime_key: str | None = None,
        explicit_checkpoint_id: str | None = None,
        tenant_scope: str | None = None,
    ) -> tuple[str, str]:
        """校验模式权限、Pin-on-Ingress 锁定 Checkpoint、抢占 Broker 锁并启动异步运行流。"""
        eff_timeout = (
            _validate_positive_finite(timeout_seconds, name="timeout_seconds")
            if timeout_seconds is not None
            else self.runner.default_timeout_seconds
        )
        started_perf = time.perf_counter()
        deadline = (time.monotonic() + eff_timeout) if eff_timeout is not None else None
        grace = self.runner.timeout_grace_seconds

        mode_spec = self.app.get_mode(mode)
        mode_spec.access_policy.check_mode_access(mode_spec.name, principal)

        # Pin-on-Ingress：在抢占 Broker 槽位前完成超管覆盖校验与版本解析，确保 403 零脏状态且 RunMeta 焊死溯源
        pinned = await self.runner.resolve_checkpoint_for_request(
            conversation_uid=conversation_uid,
            user_id=user_id,
            username=username,
            mode=mode,
            principal=principal,
            hitl_resolution=hitl_resolution,
            runtime_key=runtime_key,
            explicit_checkpoint_id=explicit_checkpoint_id,
            tenant_scope=tenant_scope,
        )
        run_metadata = dict(metadata or {})
        if pinned is not None:
            run_metadata.update(pinned.to_metadata_dict())

        gate = _PreparedTurnGate()

        async def _runner(assigned_run_id: str) -> AsyncIterator[SseEventFrame]:
            prepared = await gate.wait_ready()
            session_box: list[Any] = []

            async def _combined_cancel() -> bool:
                if deadline is not None and time.monotonic() >= deadline:
                    session = session_box[-1] if session_box else None
                    if not saw_terminal and (session is None or not session._saw_terminal_frame):
                        if session is not None:
                            session._timed_out = True
                        return True
                    return False
                if await self.broker.is_cancelled(assigned_run_id):
                    return True
                if is_cancelled is not None:
                    return bool(await is_cancelled())
                return False

            last_seq = 0
            saw_terminal = False
            timed_out_in_stream = False
            aclose_strayed = False
            salvaged_terminal: SseEventFrame | None = None
            active_next_task: asyncio.Task[SseEventFrame] | None = None
            stream = self.runner.stream_prepared_turn(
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
            try:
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
                            session = session_box[-1] if session_box else None
                            if not saw_terminal and (session is None or not session._saw_terminal_frame):
                                if session is not None:
                                    session._timed_out = True
                                timed_out_in_stream = True
                            break
                        async def _pull_next() -> SseEventFrame:
                            return await stream.__anext__()

                        next_task: asyncio.Task[SseEventFrame] = asyncio.create_task(_pull_next())
                        active_next_task = next_task
                        next_strayed = False
                        try:
                            done, _ = await asyncio.wait({next_task}, timeout=remaining)
                            if not done:
                                # 阶段 1：仅在尚未见到终态帧时标记软超时并首次 cancel，避免打断正在落库的终态审计
                                session = session_box[-1] if session_box else None
                                if not saw_terminal and (session is None or not session._saw_terminal_frame):
                                    if session is not None:
                                        session._timed_out = True
                                    timed_out_in_stream = True
                                    next_task.cancel()
                                # 阶段 2：宽限期内等待协作退出或终态自然落库
                                try:
                                    done_grace, _ = await asyncio.wait({next_task}, timeout=grace)
                                except BaseException:
                                    next_strayed = True
                                    self.runner._cancel_and_track_flush_task(session, label="coord_flush_assistant")
                                    self.runner._track_stray_task(next_task, label="coord_stream_next")
                                    raise
                                if not done_grace:
                                    # 阶段 3：硬超时再次 cancel 并移交 stray，严禁对运行中异步生成器调 aclose()
                                    if session is not None and session._saw_terminal_frame:
                                        timed_out_in_stream = True
                                    next_task.cancel()
                                    if (
                                        session is not None
                                        and session._flush_task is not None
                                        and not session._flush_task.done()
                                    ):
                                        session._flush_task.cancel()
                                        try:
                                            done_fl, _ = await asyncio.wait(
                                                {session._flush_task}, timeout=min(grace, 0.05)
                                            )
                                        except BaseException:
                                            next_strayed = True
                                            self.runner._cancel_and_track_flush_task(
                                                session, label="coord_flush_assistant"
                                            )
                                            self.runner._track_stray_task(next_task, label="coord_stream_next")
                                            raise
                                        if not done_fl:
                                            self.runner._cancel_and_track_flush_task(
                                                session, label="coord_flush_assistant"
                                            )
                                        else:
                                            with contextlib.suppress(BaseException):
                                                session._flush_task.result()
                                    self.runner._track_stray_task(next_task, label="coord_stream_next")
                                else:
                                    if not next_task.cancelled() and next_task.exception() is None:
                                        maybe_frame = next_task.result()
                                        if maybe_frame.event in {"done", "error"}:
                                            last_seq = max(last_seq, maybe_frame.seq)
                                            saw_terminal = True
                                            salvaged_terminal = maybe_frame
                                    else:
                                        with contextlib.suppress(BaseException):
                                            next_task.result()
                                break
                            try:
                                frame = await next_task
                            except StopAsyncIteration:
                                break
                        except BaseException:
                            session = session_box[-1] if session_box else None
                            if not next_strayed and not next_task.done():
                                next_task.cancel()
                                try:
                                    done_cancel, _ = await asyncio.wait({next_task}, timeout=grace)
                                except BaseException:
                                    # 二次取消也不得泄漏未追踪的 next_task 与 _flush_task
                                    self.runner._cancel_and_track_flush_task(session, label="coord_flush_cancel")
                                    self.runner._track_stray_task(next_task, label="coord_stream_cancel")
                                    raise
                                if not done_cancel:
                                    self.runner._cancel_and_track_flush_task(session, label="coord_flush_cancel")
                                    self.runner._track_stray_task(next_task, label="coord_stream_cancel")
                                else:
                                    self.runner._cancel_and_track_flush_task(session, label="coord_flush_cancel")
                                    with contextlib.suppress(BaseException):
                                        next_task.result()
                            raise
                        last_seq = max(last_seq, frame.seq)
                        if frame.event in {"done", "error"}:
                            saw_terminal = True
                        yield frame
            finally:
                session = session_box[-1] if session_box else None
                # 仅在 next_task 已结束（或未创建）时关闭异步生成器，并加有界宽限期防 aclose 挂死
                if (active_next_task is None or active_next_task.done()) and isinstance(stream, AsyncClosable):
                    aclose_task: asyncio.Task[Any] = asyncio.create_task(stream.aclose())
                    try:
                        done_cl, _ = await asyncio.wait({aclose_task}, timeout=grace)
                    except BaseException:
                        aclose_strayed = True
                        aclose_task.cancel()
                        self.runner._cancel_and_track_flush_task(session, label="coord_flush_aclose")
                        self.runner._track_stray_task(aclose_task, label="coord_stream_aclose")
                        raise
                    if not done_cl:
                        aclose_strayed = True
                        aclose_task.cancel()
                        self.runner._cancel_and_track_flush_task(session, label="coord_flush_aclose")
                        self.runner._track_stray_task(aclose_task, label="coord_stream_aclose")
                    else:
                        self.runner._cancel_and_track_flush_task(session, label="coord_flush_aclose")
                        with contextlib.suppress(BaseException):
                            aclose_task.result()

            if salvaged_terminal is not None:
                yield salvaged_terminal

            if timed_out_in_stream and not saw_terminal:
                session = session_box[-1] if session_box else None
                if _is_non_timeout_terminal_written(session):
                    # 真实终态帧已落库且非 TURN_TIMEOUT，保持 DB 审计与终态帧严格一致，严禁发出矛盾取消帧
                    if session is not None:
                        session._timed_out = False
                        snap = session._final_snapshot or session._acc.to_snapshot()
                        term_seq = last_seq + 1
                        if snap.status == "error" or snap.phase == "failed":
                            err = snap.error or {}
                            yield SseEventFrame(
                                event="error",
                                seq=term_seq,
                                payload=ErrorPayload(
                                    seq=term_seq,
                                    error_code=str(err.get("errorCode") or "STREAM_ERROR"),
                                    message=str(err.get("message") or "轮次执行失败"),
                                    retryable=False,
                                ),
                            )
                        else:
                            yield SseEventFrame(
                                event="done",
                                seq=term_seq,
                                payload=DonePayload(
                                    seq=term_seq,
                                    finish_reason=map_finish_reason(snap.finish_reason),
                                    reason_detail=snap.reason_detail,
                                ),
                            )
                else:
                    need_audit = (
                        session is None
                        or (
                            session._force_claim_fallback_timeout_audit()
                            if ((active_next_task is not None and not active_next_task.done()) or aclose_strayed)
                            else session._try_claim_timeout_audit()
                        )
                    )
                    if need_audit:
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
            metadata=run_metadata,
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
                runtime_key=runtime_key,
                explicit_checkpoint_id=explicit_checkpoint_id,
                tenant_scope=tenant_scope,
                pinned_checkpoint=pinned,
            )
            if deadline is None:
                prepared = await self.runner.prepare_turn(load_req)
            else:
                prep_remaining = max(0.0, deadline - time.monotonic())
                prep_task = asyncio.create_task(self.runner.prepare_turn(load_req))
                prep_strayed = False
                try:
                    done_prep, _ = await asyncio.wait({prep_task}, timeout=prep_remaining)
                    if not done_prep:
                        prep_task.cancel()
                        try:
                            done_pg, _ = await asyncio.wait({prep_task}, timeout=grace)
                        except BaseException:
                            prep_strayed = True
                            self.runner._track_stray_task(prep_task, label="coord_prepare_turn")
                            raise
                        if not done_pg:
                            prep_task.cancel()
                            self.runner._track_stray_task(prep_task, label="coord_prepare_turn")
                        else:
                            with contextlib.suppress(BaseException):
                                prep_task.result()
                        raise TimeoutError("轮次准备阶段超过墙钟超时上限")
                    prepared = await prep_task
                except asyncio.CancelledError:
                    if not prep_strayed and not prep_task.done():
                        prep_task.cancel()
                        try:
                            done_pc, _ = await asyncio.wait({prep_task}, timeout=grace)
                        except BaseException:
                            self.runner._track_stray_task(prep_task, label="coord_prepare_cancel")
                            raise
                        if not done_pc:
                            prep_task.cancel()
                            self.runner._track_stray_task(prep_task, label="coord_prepare_cancel")
                        else:
                            with contextlib.suppress(BaseException):
                                prep_task.result()
                    raise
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
