"""单进程内存 SSE 流经纪人（支持 deque 有界帧缓冲、sent_seq 安全游标与取消宽限期）。"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections import deque
from collections.abc import AsyncIterator
from typing import Any, cast

from tidaltolabs.agent_protocol import (
    DonePayload,
    ErrorPayload,
    RunStartedPayload,
    SseEventFrame,
)

from tidaltolabs.agent_runtime.broker.types import (
    TERMINAL_EVENTS,
    RunMeta,
    RunnerFactory,
    RunStatus,
    closing_async_iter,
    frames_to_sse_with_heartbeat,
    utc_now,
)
from tidaltolabs.agent_runtime.errors import (
    RunAccessError,
    RunBusyError,
    RunConflictError,
    RunNotFoundError,
)


class _MemRunState:
    """单次内存运行的帧缓冲区、条件变量与取消状态载体。"""

    def __init__(self, meta: RunMeta, *, max_frames: int) -> None:
        self.meta = meta
        self.frames: deque[SseEventFrame] = deque(maxlen=max_frames)
        self.cond = asyncio.Condition()
        self.task: asyncio.Task[None] | None = None
        self.cancel_requested = False
        self.started = False


class InMemoryRunBroker:
    """单进程内存 SSE 流经纪人，支持多消费者并发订阅、afterSeq 安全游标回放与 TTL 过期淘汰。"""

    def __init__(
        self,
        *,
        retention_seconds: float = 3600,
        max_frames_per_run: int = 5000,
        cancel_grace_seconds: float = 0.2,
    ) -> None:
        if isinstance(max_frames_per_run, bool) or not isinstance(max_frames_per_run, int) or max_frames_per_run < 1:
            raise ValueError(f"max_frames_per_run 必须为 >= 1 的整数: {max_frames_per_run!r}")
        self._retention_seconds = float(retention_seconds)
        self._max_frames_per_run = max_frames_per_run
        self._cancel_grace_seconds = max(0.0, float(cancel_grace_seconds))
        self._lock = asyncio.Lock()
        self._runs: dict[str, _MemRunState] = {}
        self._active_by_conv: dict[str, str] = {}
        self._shutting_down = False

    def active_run_ids(self) -> frozenset[str]:
        """返回当前仍驻留内存（未被 TTL 淘汰）的全部 run_id 快照集合。"""
        return frozenset(self._runs.keys())

    def _prune_expired_locked(self) -> int:
        """清理超过保留期且已进入终态的运行记录及残留锁映射（调用方需持有 self._lock）。"""
        if self._retention_seconds < 0:
            return 0
        now = utc_now()
        expired_ids = [
            rid
            for rid, st in self._runs.items()
            if st.meta.status != "running" and (now - st.meta.updated_at).total_seconds() >= self._retention_seconds
        ]
        for rid in expired_ids:
            st = self._runs.pop(rid, None)
            if st is not None and st.meta.conversation_uid:
                if self._active_by_conv.get(st.meta.conversation_uid) == rid:
                    self._active_by_conv.pop(st.meta.conversation_uid, None)
        return len(expired_ids)

    async def _release_active_lock(self, state: _MemRunState) -> None:
        if not state.meta.conversation_uid:
            return
        async with self._lock:
            if self._active_by_conv.get(state.meta.conversation_uid) == state.meta.run_id:
                self._active_by_conv.pop(state.meta.conversation_uid, None)

    async def start_run(
        self,
        *,
        conversation_uid: str,
        user_id: str | int,
        runner_factory: RunnerFactory,
        run_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        async with self._lock:
            self._prune_expired_locked()
            if rid in self._runs:
                raise RunConflictError(rid)
            if conversation_uid:
                existing = self._active_by_conv.get(conversation_uid)
                if existing and existing in self._runs and self._runs[existing].meta.status == "running":
                    raise RunBusyError(conversation_uid, existing)
            now = utc_now()
            meta = RunMeta(
                run_id=rid,
                conversation_uid=conversation_uid,
                user_id=str(user_id),
                status="running",
                last_seq=0,
                metadata=dict(metadata or {}),
                created_at=now,
                updated_at=now,
            )
            state = _MemRunState(meta=meta, max_frames=self._max_frames_per_run)
            self._runs[rid] = state
            if conversation_uid:
                self._active_by_conv[conversation_uid] = rid

        state.task = asyncio.create_task(self._drive_run(state, runner_factory), name=f"agent-run-{rid}")
        return rid

    async def _drive_run(self, state: _MemRunState, runner_factory: RunnerFactory) -> None:
        state.started = True
        rid = state.meta.run_id
        saw_terminal = False
        try:
            async with closing_async_iter(runner_factory(rid)) as run_stream:
                async for raw_frame in run_stream:
                    if state.cancel_requested:
                        break
                    if not state.meta.conversation_uid and isinstance(raw_frame.payload, RunStartedPayload):
                        cid = raw_frame.payload.conversation_uid
                        if cid:
                            async with self._lock:
                                state.meta.conversation_uid = cid
                                self._active_by_conv.setdefault(cid, rid)
                    if raw_frame.event in TERMINAL_EVENTS:
                        saw_terminal = True
                        finish = raw_frame.payload.finish_reason if isinstance(raw_frame.payload, DonePayload) else ""
                        final_status: RunStatus = (
                            "failed"
                            if raw_frame.event == "error"
                            else ("cancelled" if finish == "cancelled" else "completed")
                        )
                        await asyncio.shield(
                            self._publish_and_finish_atomic(state, raw_frame, status=final_status)
                        )
                        break
                    await self.publish(rid, raw_frame)

            if state.cancel_requested and not saw_terminal:
                saw_terminal = True
                await asyncio.shield(
                    self._publish_and_finish_atomic(
                        state,
                        SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="cancelled")),
                        status="cancelled",
                    )
                )
            elif not saw_terminal:
                saw_terminal = True
                await asyncio.shield(
                    self._publish_and_finish_atomic(
                        state,
                        SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop")),
                        status="completed",
                    )
                )
        except asyncio.CancelledError:
            # 仅在尚未进入终态时补写取消/中断，严禁覆写已落盘的 completed/failed 终态
            if not saw_terminal and state.meta.status == "running":
                is_shutting_down = self._shutting_down
                await asyncio.shield(
                    self._append_terminal_if_running(
                        state,
                        error_code="RUN_INTERRUPTED" if is_shutting_down else "RUN_CANCELLED",
                        message="服务停机导致运行中断" if is_shutting_down else "运行已取消",
                        retryable=is_shutting_down,
                        status="interrupted" if is_shutting_down else "cancelled",
                        error_message="服务停机导致运行中断" if is_shutting_down else None,
                    )
                )
        except Exception as exc:
            if not saw_terminal and state.meta.status == "running":
                await self._append_terminal_if_running(
                    state,
                    error_code="RUN_INTERNAL_ERROR",
                    message=str(exc),
                    retryable=False,
                    status="failed",
                    error_message=str(exc),
                )
        finally:
            await asyncio.shield(self._release_active_lock(state))

    async def _append_frame_direct(self, state: _MemRunState, frame: SseEventFrame) -> int:
        async with state.cond:
            seq = state.meta.last_seq + 1
            updated_payload = frame.payload.model_copy(update={"seq": seq})
            stored = SseEventFrame(event=frame.event, seq=seq, payload=updated_payload)
            state.frames.append(stored)
            state.meta.last_seq = seq
            state.meta.updated_at = utc_now()
            state.cond.notify_all()
            return seq

    async def _finish_run(
        self,
        state: _MemRunState,
        *,
        status: RunStatus,
        error_message: str | None = None,
    ) -> None:
        async with state.cond:
            state.meta.status = status
            state.meta.error_message = error_message
            state.meta.updated_at = utc_now()
            state.cond.notify_all()

    async def publish(self, run_id: str, frame: SseEventFrame) -> int:
        state = self._runs.get(run_id)
        if state is None:
            raise RunNotFoundError(run_id)
        return await self._append_frame_direct(state, frame)

    async def subscribe(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        state = self._runs.get(run_id)
        if state is None:
            raise RunNotFoundError(run_id)

        sent_seq = max(0, after_seq)
        while True:
            async with state.cond:
                while state.meta.last_seq <= sent_seq and state.meta.status == "running":
                    await state.cond.wait()
                batch = [f for f in state.frames if f.seq > sent_seq]
                done_after_batch = state.meta.status != "running"
                latest_seq = state.meta.last_seq

            for frame in batch:
                sent_seq = frame.seq
                yield frame

            # 若早期帧已被 deque 淘汰导致 batch 为空，推进游标至 latest_seq 防止死循环
            if not batch and latest_seq > sent_seq:
                sent_seq = latest_seq

            if done_after_batch and sent_seq >= latest_seq:
                break

    async def subscribe_frames(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        """订阅强类型 `SseEventFrame` 流（`subscribe` 的语义化对称别名）。"""
        async with contextlib.aclosing(cast(Any, self.subscribe(run_id, after_seq=after_seq))) as stream:
            async for frame in stream:
                yield frame

    async def subscribe_sse(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        heartbeat_interval_seconds: float | None = 15.0,
    ) -> AsyncIterator[str]:
        """订阅标准 SSE 文本帧，并在空闲超时周期内输出 `: ping` 心跳保活注释。"""
        async with contextlib.aclosing(cast(Any, self.subscribe(run_id, after_seq=after_seq))) as frame_stream:
            async with contextlib.aclosing(
                cast(
                    Any,
                    frames_to_sse_with_heartbeat(
                        frame_stream,
                        heartbeat_interval_seconds=heartbeat_interval_seconds,
                    ),
                )
            ) as sse_stream:
                async for chunk in sse_stream:
                    yield chunk

    async def _publish_and_finish_atomic(
        self,
        state: _MemRunState,
        frame: SseEventFrame,
        *,
        status: RunStatus,
        error_message: str | None = None,
    ) -> int:
        """固定锁序 state.cond -> self._lock：先写终态帧并置终态，再释锁并唤醒订阅者。"""
        async with state.cond:
            seq = state.meta.last_seq + 1
            updated_payload = frame.payload.model_copy(update={"seq": seq})
            stored = SseEventFrame(event=frame.event, seq=seq, payload=updated_payload)
            state.frames.append(stored)
            state.meta.last_seq = seq
            state.meta.status = status
            state.meta.error_message = error_message
            state.meta.updated_at = utc_now()
            if state.meta.conversation_uid:
                async with self._lock:
                    if self._active_by_conv.get(state.meta.conversation_uid) == state.meta.run_id:
                        self._active_by_conv.pop(state.meta.conversation_uid, None)
            state.cond.notify_all()
            return seq

    async def _append_terminal_if_running(
        self,
        state: _MemRunState,
        *,
        error_code: str,
        message: str,
        retryable: bool,
        status: RunStatus,
        error_message: str | None = None,
    ) -> bool:
        """固定锁序 state.cond -> self._lock 原子检查 running、写唯一终态并释锁，防并发双写与重入窗口。"""
        async with state.cond:
            if state.meta.status != "running":
                return False
            seq = state.meta.last_seq + 1
            frame = SseEventFrame(
                event="error",
                seq=seq,
                payload=ErrorPayload(
                    seq=seq,
                    error_code=error_code,
                    message=message,
                    retryable=retryable,
                ),
            )
            state.frames.append(frame)
            state.meta.last_seq = seq
            state.meta.status = status
            state.meta.error_message = error_message
            state.meta.updated_at = utc_now()
            if state.meta.conversation_uid:
                async with self._lock:
                    if self._active_by_conv.get(state.meta.conversation_uid) == state.meta.run_id:
                        self._active_by_conv.pop(state.meta.conversation_uid, None)
            state.cond.notify_all()
        return True

    async def cancel_run(self, run_id: str, *, user_id: str | int | None = None) -> bool:
        state = self._runs.get(run_id)
        if state is None:
            return False
        if user_id is not None and str(state.meta.user_id) != str(user_id):
            raise RunAccessError()
        if state.meta.status != "running":
            return False
        state.cancel_requested = True
        async with state.cond:
            state.cond.notify_all()
        # 协作式取消：宽限期内等待上游协作收口，超时再强制 cancel 并等待锁释放与终态落盘
        if state.task and not state.task.done():
            if self._cancel_grace_seconds > 0 and state.started:
                _, pending = await asyncio.wait({state.task}, timeout=self._cancel_grace_seconds)
                if pending and not state.task.done():
                    state.task.cancel()
            else:
                state.task.cancel()
            await asyncio.gather(state.task, return_exceptions=True)
        if state.meta.status == "running":
            await self._append_terminal_if_running(
                state,
                error_code="RUN_CANCELLED",
                message="运行已取消",
                retryable=False,
                status="cancelled",
            )
        return True

    async def is_cancelled(self, run_id: str) -> bool:
        state = self._runs.get(run_id)
        return bool(state and state.cancel_requested)

    async def get_meta(self, run_id: str) -> RunMeta | None:
        async with self._lock:
            self._prune_expired_locked()
            state = self._runs.get(run_id)
        return state.meta.model_copy(deep=True) if state else None

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        async with self._lock:
            rid = self._active_by_conv.get(conversation_uid)
            if rid and rid in self._runs and self._runs[rid].meta.status == "running":
                return rid
            return None

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        self._shutting_down = True
        try:
            running = [st for st in self._runs.values() if st.meta.status == "running"]
            tasks = [st.task for st in running if st.task and not st.task.done()]
            if tasks:
                _, pending = await asyncio.wait(tasks, timeout=max(0.1, grace_seconds))
                for t in pending:
                    t.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)

            for st in running:
                if st.meta.status == "running":
                    await self._append_terminal_if_running(
                        st,
                        error_code="RUN_INTERRUPTED",
                        message="服务停机导致运行中断",
                        retryable=True,
                        status="interrupted",
                        error_message="服务停机导致运行中断",
                    )
        finally:
            self._shutting_down = False


__all__ = ["InMemoryRunBroker"]
