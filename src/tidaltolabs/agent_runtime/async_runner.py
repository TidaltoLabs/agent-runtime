"""异步长任务执行工作台管理器，衔接 AsyncExecutionHandler、产物库与会话交付卡片回写。"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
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
    TextBlock,
)

from tidaltolabs.agent_runtime.artifacts import ArtifactStore
from tidaltolabs.agent_runtime.broker import RunStreamBroker
from tidaltolabs.agent_runtime.stores import ConversationStore, TaskLedgerStore


class AsyncJobManager:
    """异步后台任务执行协调器，支持进度推送、产物归档、卡片幂等回写及优雅停机自愈。"""

    def __init__(
        self,
        *,
        task_ledger: TaskLedgerStore,
        artifacts: ArtifactStore,
        conversations: ConversationStore,
        broker: RunStreamBroker | None = None,
        artifact_ttl_seconds: int | None = None,
    ) -> None:
        self._ledger = task_ledger
        self._artifacts = artifacts
        self._conversations = conversations
        self._broker = broker
        self._artifact_ttl = artifact_ttl_seconds
        self._tasks: dict[str, asyncio.Task[None]] = {}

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
    ) -> AsyncTaskRecord:
        """注册并后台拉起一个异步长任务，立即返回 queued 状态账本记录。"""
        uid = task_uid or f"tsk_{uuid.uuid4().hex[:12]}"
        record = AsyncTaskRecord(
            task_uid=uid,
            task_type=task_type,
            title=title,
            status="queued",
            stage="queued",
            progress_pct=0,
            conversation_uid=ctx.conversation_uid,
            summary_payload=dict(payload),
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

        bg = asyncio.create_task(
            self._run_job(uid, handler, title, payload, ctx, run_id=run_id),
            name=f"async-job-{uid}",
        )
        self._tasks[uid] = bg
        return created

    async def _try_publish(self, run_id: str, event: SseEventType, payload: SseEventPayload) -> None:
        if self._broker is None:
            return
        with contextlib.suppress(Exception):
            meta = await self._broker.get_meta(run_id)
            if meta is not None and meta.status == "running":
                await self._broker.publish(run_id, SseEventFrame(event=event, seq=1, payload=payload))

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
        try:
            await self._ledger.update_task_progress(task_uid, status="running", stage="starting", progress_pct=5)
            if run_id:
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
                )

            async def progress_cb(stage: str, pct: int, message: str) -> None:
                clamped = max(0, min(99, int(pct)))
                await self._ledger.update_task_progress(
                    task_uid,
                    status="running",
                    stage=stage,
                    progress_pct=clamped,
                    summary_payload={"progressMessage": message},
                )
                if run_id:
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
                    )

            result: ArtifactResult = await handler.run(task_uid, payload, ctx, progress_cb)
            artifact_uid = f"art_{uuid.uuid4().hex[:12]}"
            art_ref: ArtifactRef = await self._artifacts.save(
                artifact_uid=artifact_uid,
                filename=result.filename,
                mime_type=result.mime_type,
                content=result.content,
                scope=handler.task_kind,
                owner_id=str(ctx.user_id),
                ttl_seconds=self._artifact_ttl,
            )
            completed = await self._ledger.complete_task(
                task_uid,
                artifact=art_ref,
                summary_payload=result.summary_payload,
            )

            # 按 (conversation_uid, task_uid) 幂等向对话历史追加交付卡片
            if ctx.conversation_uid:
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
                await self._conversations.append_delivery_message_atomic(ctx.conversation_uid, delivery_msg, task_uid)

            if run_id:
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
                )
        except asyncio.CancelledError:
            await self._ledger.fail_task(task_uid, error_message="任务已取消", status="cancelled")
            if run_id:
                await self._try_publish(
                    run_id,
                    "async_task_updated",
                    AsyncTaskUpdatedPayload(
                        seq=1,
                        task_uid=task_uid,
                        status="cancelled",
                        error_message="任务已取消",
                    ),
                )
        except Exception as exc:
            await self._ledger.fail_task(task_uid, error_message=str(exc), status="failed")
            if run_id:
                await self._try_publish(
                    run_id,
                    "async_task_updated",
                    AsyncTaskUpdatedPayload(
                        seq=1,
                        task_uid=task_uid,
                        status="failed",
                        error_message=str(exc),
                    ),
                )
        finally:
            self._tasks.pop(task_uid, None)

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
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            return True
        rec = await self._ledger.get_task(task_uid)
        if rec and rec.status in {"queued", "running"}:
            await self._ledger.fail_task(task_uid, error_message="任务已取消", status="cancelled")
            return True
        return False

    async def recover_interrupted_on_startup(self) -> int:
        """启动自愈：将残留的运行态/排队态任务标记为 interrupted，防止死卡界面。"""
        return await self._ledger.mark_interrupted_running_tasks()

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        """优雅停机：等待宽限期后取消未完成任务并将其标为 interrupted。"""
        tasks = [t for t in self._tasks.values() if not t.done()]
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=max(0.1, grace_seconds))
            for t in pending:
                t.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        await self._ledger.mark_interrupted_running_tasks()
