"""异步长任务执行工作台管理器，衔接 AsyncExecutionHandler、产物库与会话交付卡片回写。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from tidaltolabs.agent_core import AgentContext, ArtifactResult, AsyncExecutionHandler
from tidaltolabs.agent_protocol import (
    ArtifactRef,
    ArtifactRefBlock,
    AsyncTaskCreatedPayload,
    AsyncTaskRecord,
    AsyncTaskUpdatedPayload,
    CanonicalMessage,
    SseEventFrame,
    SseEventPayload,
    SseEventType,
    TaskStatus,
    TextBlock,
)

from tidaltolabs.agent_runtime.artifacts import ArtifactStore
from tidaltolabs.agent_runtime.broker import RunStreamBroker
from tidaltolabs.agent_runtime.ports import (
    CredentialProvider,
    DeliveryMessagePort,
    TaskEventListener,
    TaskLedgerPort,
)

logger = logging.getLogger(__name__)


class BackgroundTaskPool:
    """通用异步后台任务托管池，支持并发信号量、按 ID 中止及区分停机状态。"""

    def __init__(self, *, max_concurrency: int | None = None, name_prefix: str = "bg-task") -> None:
        self._max_concurrency = max(1, int(max_concurrency)) if max_concurrency is not None else None
        self._sem: asyncio.Semaphore | None = (
            asyncio.Semaphore(self._max_concurrency) if self._max_concurrency is not None else None
        )
        self._name_prefix = name_prefix
        self._tasks: dict[str, asyncio.Task[Any]] = {}
        self._shutting_down = False

    @property
    def semaphore(self) -> asyncio.Semaphore:
        """获取并发限制信号量（未显式设置上限时默认创建无限制/单步兼容锁）。"""
        if self._sem is None:
            self._sem = asyncio.Semaphore(self._max_concurrency or 64)
        return self._sem

    @property
    def tasks(self) -> dict[str, asyncio.Task[Any]]:
        """返回当前活跃任务映射表。"""
        return self._tasks

    @property
    def is_shutting_down(self) -> bool:
        """当前是否正在执行优雅停机取消。"""
        return self._shutting_down

    @property
    def active_count(self) -> int:
        """返回当前仍在运行中的任务数。"""
        return sum(1 for t in self._tasks.values() if not t.done())

    def has_task(self, task_uid: str) -> bool:
        """判断指定任务当前是否仍由本池托管运行中。"""
        bg = self._tasks.get(task_uid)
        return bg is not None and not bg.done()

    def spawn(
        self,
        task_uid: str,
        coro: Coroutine[Any, Any, Any],
        *,
        name: str | None = None,
    ) -> asyncio.Task[Any]:
        """登记并调度一个后台协程任务，结束后自动从注册表清理。"""
        task = asyncio.create_task(coro, name=name or f"{self._name_prefix}-{task_uid[:8]}")
        self._tasks[task_uid] = task

        def _cleanup(finished: asyncio.Task[Any]) -> None:
            # 仅当注册表仍指向当前任务对象时清理，防止同 task_uid 重建后旧回调误删新任务
            if self._tasks.get(task_uid) is finished:
                self._tasks.pop(task_uid, None)

        task.add_done_callback(_cleanup)
        return task

    def abort(self, task_uid: str) -> bool:
        """向本池内仍在运行的指定任务发送取消信号。"""
        bg = self._tasks.get(task_uid)
        if bg is not None and not bg.done():
            bg.cancel()
            return True
        return False

    async def shutdown(self, *, grace_seconds: float = 0.0) -> None:
        """取消全部托管任务并等待收敛（保留停机中标记以区分主动取消）。"""
        self._shutting_down = True
        try:
            running = [t for t in self._tasks.values() if not t.done()]
            if running and grace_seconds > 0:
                _, pending = await asyncio.wait(running, timeout=grace_seconds)
            else:
                pending = set(running)
            for t in pending:
                if not t.done():
                    t.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            self._tasks.clear()
        finally:
            self._shutting_down = False


@dataclass(frozen=True, kw_only=True)
class AsyncJobConfig:
    """AsyncJobManager 的并发、产物 TTL、节点标识与交付消息定制配置。"""

    artifact_ttl_seconds: int | None = None
    max_concurrency: int | None = None
    worker_id: str | None = None
    credential_provider: CredentialProvider | None = None
    task_event_listener: TaskEventListener | None = None
    delivery_message_builder: Callable[[str, str, str, ArtifactRef], CanonicalMessage] | None = None
    failure_message_builder: Callable[[str, str, str, str, str], CanonicalMessage | None] | None = None
    error_formatter: Callable[[BaseException], str] | None = None


class AsyncJobManager:
    """异步后台任务执行协调器，支持并发限流、凭据续签、进度推送、产物归档、卡片幂等回写及优雅停机自愈。"""

    def __init__(
        self,
        task_ledger: TaskLedgerPort,
        artifacts: ArtifactStore,
        *,
        conversations: DeliveryMessagePort | None = None,
        broker: RunStreamBroker | None = None,
        config: AsyncJobConfig | None = None,
    ) -> None:
        cfg = config or AsyncJobConfig()
        self._ledger = task_ledger
        self._artifacts = artifacts
        self._conversations = conversations
        self._broker = broker
        self._artifact_ttl = cfg.artifact_ttl_seconds
        self._worker_id = cfg.worker_id or f"worker_{uuid.uuid4().hex[:8]}"
        self._max_concurrency = max(1, int(cfg.max_concurrency)) if cfg.max_concurrency is not None else None
        self._pool = BackgroundTaskPool(max_concurrency=self._max_concurrency, name_prefix="async-job")
        self._cancelled_uids: set[str] = set()
        self._credential_provider = cfg.credential_provider
        self._task_event_listener = cfg.task_event_listener
        self._delivery_message_builder = cfg.delivery_message_builder
        self._failure_message_builder = cfg.failure_message_builder
        self._error_formatter = cfg.error_formatter

    @property
    def _tasks(self) -> dict[str, asyncio.Task[Any]]:
        return self._pool.tasks

    async def _is_job_cancelled(self, task_uid: str, run_id: str | None) -> bool:
        if task_uid in self._cancelled_uids or not self._pool.has_task(task_uid):
            return True
        if run_id and self._broker is not None:
            with contextlib.suppress(Exception):
                if await self._broker.is_cancelled(run_id):
                    return True
        with contextlib.suppress(Exception):
            rec = await self._ledger.get_task(task_uid)
            if rec is not None and rec.status == "cancelled":
                return True
        return False

    @property
    def worker_id(self) -> str:
        """当前异步任务工作台所在的 Worker 节点标识。"""
        return self._worker_id

    async def submit(
        self,
        *,
        handler: AsyncExecutionHandler,
        task_type: str,
        title: str,
        payload: dict[str, Any],
        ctx: AgentContext,
        task_uid: str | None = None,
        run_id: str | None = None,
        emit_created_event: bool = True,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        """注册并后台拉起一个异步长任务，立即返回 queued 状态账本记录。

        若提供 `summary_payload`，仅将公开摘要写入账本与 SSE 事件，
        完整 `payload`（可含受保护内部字段）仅透传给服务端 `handler.run()`。
        """
        uid = task_uid or f"tsk_{uuid.uuid4().hex[:12]}"
        public_summary = dict(summary_payload) if summary_payload is not None else dict(payload)
        record = AsyncTaskRecord(
            task_uid=uid,
            task_type=task_type,
            title=title,
            status="queued",
            stage="queued",
            progress_pct=0,
            conversation_uid=ctx.conversation_uid,
            owner_id=str(ctx.user_id),
            worker_id=self._worker_id,
            summary_payload=public_summary,
        )
        created = await self._ledger.create_task(record)
        if emit_created_event and run_id and self._broker is not None:
            await self._try_publish(
                run_id,
                "async_task_created",
                AsyncTaskCreatedPayload(
                    seq=1,
                    task_uid=uid,
                    task_type=task_type,
                    title=title,
                    status="queued",
                    summary_payload=created.summary_payload,
                ),
            )

        orig_is_cancelled = ctx.is_cancelled_fn

        async def _check_job_cancelled() -> bool:
            if orig_is_cancelled is not None and await orig_is_cancelled():
                return True
            return await self._is_job_cancelled(uid, run_id)

        job_ctx = replace(ctx, is_cancelled_fn=_check_job_cancelled)
        self._pool.spawn(
            uid,
            self._run_job(uid, handler, title, payload, job_ctx, run_id=run_id),
            name=f"async-job-{uid}",
        )
        return created

    async def _try_publish(
        self,
        run_id: str | None,
        event: SseEventType,
        payload: SseEventPayload,
        *,
        conversation_uid: str | None = None,
    ) -> None:
        frame = SseEventFrame(event=event, seq=1, payload=payload)
        if self._task_event_listener is not None and conversation_uid:
            with contextlib.suppress(Exception):
                await self._task_event_listener(conversation_uid, frame)
        if not run_id or self._broker is None:
            return
        with contextlib.suppress(Exception):
            meta = await self._broker.get_meta(run_id)
            if meta is not None and meta.status == "running":
                await self._broker.publish(run_id, frame)

    async def _run_job(
        self,
        task_uid: str,
        handler: AsyncExecutionHandler,
        title: str,
        payload: dict[str, Any],
        ctx: AgentContext,
        *,
        run_id: str | None,
    ) -> None:
        saved_art_ref: ArtifactRef | None = None
        artifact_uid: str | None = None
        task_succeeded = False
        source_cleanup_path: Path | None = None
        try:
            async def progress_cb(stage: str, pct: int, message: str) -> None:
                clamped = max(0, min(99, int(pct)))
                summary_patch = {"progressMessage": message} if message else None
                updated = await self._ledger.update_task_progress(
                    task_uid,
                    status="running",
                    stage=stage,
                    progress_pct=clamped,
                    summary_payload=summary_patch,
                )
                if updated.status == "running":
                    await self._try_publish(
                        run_id,
                        "async_task_updated",
                        AsyncTaskUpdatedPayload(
                            seq=1,
                            task_uid=task_uid,
                            status="running",
                            stage=stage,
                            progress_pct=clamped,
                        ),
                        conversation_uid=ctx.conversation_uid,
                    )

            async def _mark_running_and_execute() -> ArtifactResult:
                updated = await self._ledger.update_task_progress(
                    task_uid, status="running", stage="starting", progress_pct=5
                )
                if updated.status != "running":
                    raise asyncio.CancelledError
                await self._try_publish(
                    run_id,
                    "async_task_updated",
                    AsyncTaskUpdatedPayload(
                        seq=1,
                        task_uid=task_uid,
                        status="running",
                        stage="starting",
                        progress_pct=5,
                    ),
                    conversation_uid=ctx.conversation_uid,
                )
                eff_ctx = ctx
                if self._credential_provider is not None:
                    creds = await self._credential_provider.get_credentials(
                        task_uid=task_uid,
                        user_id=ctx.user_id,
                        conversation_uid=ctx.conversation_uid or None,
                    )
                    if creds is not None:
                        eff_ctx = replace(ctx, extras={**ctx.extras, "credentials": dict(creds)})
                return await handler.run(task_uid, payload, eff_ctx, progress_cb)

            if self._max_concurrency is not None:
                async with self._pool.semaphore:
                    result: ArtifactResult = await _mark_running_and_execute()
            else:
                result = await _mark_running_and_execute()
            if result.file_path is not None and result.delete_source_after_save:
                source_cleanup_path = result.file_path
            artifact_uid = f"art_{uuid.uuid4().hex[:12]}"
            if result.file_path is not None:
                art_ref: ArtifactRef = await self._artifacts.save_file(
                    artifact_uid=artifact_uid,
                    filename=result.filename,
                    mime_type=result.mime_type,
                    source_path=result.file_path,
                    scope=handler.task_kind,
                    owner_id=str(ctx.user_id),
                    ttl_seconds=self._artifact_ttl,
                    move=result.delete_source_after_save,
                )
            else:
                art_ref = await self._artifacts.save(
                    artifact_uid=artifact_uid,
                    filename=result.filename,
                    mime_type=result.mime_type,
                    content=result.content or b"",
                    scope=handler.task_kind,
                    owner_id=str(ctx.user_id),
                    ttl_seconds=self._artifact_ttl,
                )
            saved_art_ref = art_ref
            completed = await self._ledger.complete_task(
                task_uid,
                artifact=art_ref,
                summary_payload=result.summary_payload,
            )
            if completed.status != "succeeded":
                return
            task_succeeded = True

            # 按 (conversation_uid, task_uid) 幂等向对话历史追加交付卡片；
            # 任务状态已持久化为 succeeded，交付卡片失败仅记告警，严禁回落至 fail_task / status="failed" 分支
            if ctx.conversation_uid and self._conversations is not None:
                try:
                    if self._delivery_message_builder is not None:
                        delivery_msg = self._delivery_message_builder(task_uid, handler.task_kind, title, art_ref)
                    else:
                        delivery_msg = CanonicalMessage(
                            id=f"msg_{uuid.uuid4().hex[:10]}",
                            role="assistant",
                            blocks=[
                                TextBlock(text=f"异步任务「{title}」已完成，可查看或下载产出文件：{art_ref.filename}。"),
                                ArtifactRefBlock(
                                    task_uid=task_uid,
                                    task_type=handler.task_kind,
                                    title=title,
                                    status="succeeded",
                                ),
                            ],
                            metadata={
                                "taskUid": task_uid,
                                "artifactUid": art_ref.artifact_uid,
                                "storageKey": art_ref.storage_key,
                            },
                        )
                    await self._conversations.append_delivery_message_atomic(
                        ctx.conversation_uid, delivery_msg, task_uid
                    )
                except Exception:
                    logger.warning(
                        "写入异步任务成功交付消息失败 task_uid=%s",
                        task_uid,
                        exc_info=True,
                    )

            await self._try_publish(
                run_id,
                "async_task_updated",
                AsyncTaskUpdatedPayload(
                    seq=1,
                    task_uid=task_uid,
                    status="succeeded",
                    stage="done",
                    progress_pct=100,
                    artifact=completed.artifact,
                ),
                conversation_uid=ctx.conversation_uid,
            )
        except asyncio.CancelledError:
            if task_succeeded:
                # 已完成 complete_task 持久化后若遇停机取消，禁止回退覆盖 succeeded 终态
                logger.warning("异步任务已成功但收尾交付被取消 task_uid=%s", task_uid)
                return
            terminal_status: TaskStatus = "interrupted" if self._pool.is_shutting_down else "cancelled"
            term_msg = "服务停机导致任务中断" if self._pool.is_shutting_down else "任务已取消"
            await asyncio.shield(
                self._ledger.fail_task(task_uid, error_message=term_msg, status=terminal_status)
            )
            if ctx.conversation_uid and self._conversations is not None and self._failure_message_builder is not None:
                try:
                    fail_msg = self._failure_message_builder(
                        task_uid, handler.task_kind, title, terminal_status, term_msg
                    )
                    if fail_msg is not None:
                        await self._conversations.append_delivery_message_atomic(
                            ctx.conversation_uid, fail_msg, task_uid
                        )
                except Exception:
                    logger.warning(
                        "写入异步任务取消/中断交付消息失败 task_uid=%s status=%s",
                        task_uid,
                        terminal_status,
                        exc_info=True,
                    )
            await self._try_publish(
                run_id,
                "async_task_updated",
                AsyncTaskUpdatedPayload(
                    seq=1,
                    task_uid=task_uid,
                    status=terminal_status,
                    error_message=term_msg,
                ),
                conversation_uid=ctx.conversation_uid,
            )
        except Exception as exc:
            if task_succeeded:
                logger.warning("异步任务已成功但收尾阶段异常 task_uid=%s", task_uid, exc_info=True)
                return
            if self._error_formatter is not None:
                try:
                    err_msg = self._error_formatter(exc)
                except Exception:
                    logger.warning(
                        "error_formatter 执行失败，回退原始异常文本 task_uid=%s",
                        task_uid,
                        exc_info=True,
                    )
                    err_msg = str(exc)
            else:
                err_msg = str(exc)
            await self._ledger.fail_task(task_uid, error_message=err_msg, status="failed")
            if ctx.conversation_uid and self._conversations is not None and self._failure_message_builder is not None:
                try:
                    fail_msg = self._failure_message_builder(
                        task_uid, handler.task_kind, title, "failed", err_msg
                    )
                    if fail_msg is not None:
                        await self._conversations.append_delivery_message_atomic(
                            ctx.conversation_uid, fail_msg, task_uid
                        )
                except Exception:
                    logger.warning(
                        "写入异步任务失败交付消息失败 task_uid=%s",
                        task_uid,
                        exc_info=True,
                    )
            await self._try_publish(
                run_id,
                "async_task_updated",
                AsyncTaskUpdatedPayload(
                    seq=1,
                    task_uid=task_uid,
                    status="failed",
                    error_message=err_msg,
                ),
                conversation_uid=ctx.conversation_uid,
            )
        finally:
            if not task_succeeded:
                cleanup_ref = saved_art_ref
                if cleanup_ref is None and artifact_uid is not None:
                    with contextlib.suppress(Exception):
                        cleanup_ref = await asyncio.shield(self._artifacts.get_ref(artifact_uid))
                if cleanup_ref is not None:
                    with contextlib.suppress(Exception):
                        await asyncio.shield(self._artifacts.delete(cleanup_ref.storage_key))
            # 仅在阶段 1 产物归档提交成功后才兜底清理临时源文件，避免未提交失败时误删源
            if source_cleanup_path is not None and (saved_art_ref is not None or task_succeeded):
                with contextlib.suppress(OSError):
                    await asyncio.shield(asyncio.to_thread(source_cleanup_path.unlink, True))
            self._cancelled_uids.discard(task_uid)

    async def wait_for(self, task_uid: str) -> AsyncTaskRecord | None:
        """等待指定任务后台协程结束（常用于测试或同步收口），返回最终账本记录。"""
        task = self._tasks.get(task_uid)
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        return await self._ledger.get_task(task_uid)

    async def cancel(self, task_uid: str) -> bool:
        """取消正在执行的异步后台任务。"""
        task = self._tasks.get(task_uid)
        if task is not None and not task.done():
            self._cancelled_uids.add(task_uid)
            self._pool.abort(task_uid)
            await asyncio.gather(task, return_exceptions=True)
            rec_after = await self._ledger.get_task(task_uid)
            return bool(rec_after and rec_after.status == "cancelled")
        rec = await self._ledger.get_task(task_uid)
        if rec and rec.status in {"queued", "running"}:
            failed_rec = await self._ledger.fail_task(task_uid, error_message="任务已取消", status="cancelled")
            return failed_rec.status == "cancelled"
        return False

    async def _mark_interrupted(self, worker_id: str | None) -> int:
        return await self._ledger.mark_interrupted_running_tasks(worker_id=worker_id)

    async def recover_interrupted_on_startup(self, *, worker_id: str | None = None) -> int:
        """启动自愈：将残留的运行态/排队态任务标记为 interrupted，默认支持按 worker_id 隔离。"""
        target_worker = self._worker_id if worker_id is None else worker_id
        return await self._mark_interrupted(target_worker)

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        """优雅停机：等待宽限期后取消未完成任务并将其标为 interrupted。"""
        await self._pool.shutdown(grace_seconds=grace_seconds)
        await self._mark_interrupted(self._worker_id)
