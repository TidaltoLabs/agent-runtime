"""高层会话运行时门面（AgentSessionService），串联控制平面、断点续流、存储与异步交付。"""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import AsyncIterator
from typing import Any

from tidaltolabs.agent_core import AgentRuntimeApp, HitlResolution, TurnInput
from tidaltolabs.agent_protocol import (
    ArtifactRefBlock,
    AsyncTaskCreatedPayload,
    CanonicalMessage,
    ContentDeltaPayload,
    SseEventFrame,
    TextBlock,
    format_sse_frame,
)

from tidaltolabs.agent_runtime.artifacts import ArtifactStore
from tidaltolabs.agent_runtime.async_runner import AsyncJobManager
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

            async def _flush_assistant() -> None:
                nonlocal saved_assistant
                if saved_assistant:
                    return
                saved_assistant = True
                final_text = "".join(assistant_chunks).strip()
                if final_text:
                    await self.conversations.append_messages(
                        conv.conversation_uid,
                        [
                            CanonicalMessage(
                                id=f"msg_{uuid.uuid4().hex[:10]}",
                                role="assistant",
                                blocks=[TextBlock(text=final_text)],
                            )
                        ],
                    )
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

            try:
                async for frame in self.app.run_turn(
                    turn,
                    user_id=user_id,
                    username=username,
                    principal=principal,
                    conversation_uid=conv.conversation_uid,
                    run_id=assigned_run_id,
                ):
                    if isinstance(frame.payload, ContentDeltaPayload):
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
