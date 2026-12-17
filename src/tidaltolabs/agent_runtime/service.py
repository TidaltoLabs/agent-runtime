"""高层会话运行时门面（AgentSessionService），委托 TurnLifecycleCoordinator 串联控制平面与完整端口。"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

from tidaltolabs.agent_core import (
    AgentRuntimeApp,
    BeforeStepCallback,
    HitlResolution,
    OnStepPersistedCallback,
)
from tidaltolabs.agent_protocol import SseEventFrame

from tidaltolabs.agent_runtime.artifacts import ArtifactStore
from tidaltolabs.agent_runtime.async_runner import AsyncJobManager
from tidaltolabs.agent_runtime.audit import AuditStore
from tidaltolabs.agent_runtime.broker import RunMeta, RunStreamBroker
from tidaltolabs.agent_runtime.coordinator import (
    TurnLifecycleCoordinator,
    canonical_to_history_dicts,
    llm_messages_to_canonical,
    stringify_principal,
)
from tidaltolabs.agent_runtime.errors import ConversationAccessError
from tidaltolabs.agent_runtime.ports import CredentialProvider, FrameTransform, TaskEventListener
from tidaltolabs.agent_runtime.stores import ConversationRecord, ConversationStore, TaskLedgerStore

_canonical_to_history_dicts = canonical_to_history_dicts
_llm_messages_to_canonical = llm_messages_to_canonical
_stringify_principal = stringify_principal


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
        frame_transform: FrameTransform | None = None,
        credential_provider: CredentialProvider | None = None,
        task_event_listener: TaskEventListener | None = None,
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
        self.jobs = AsyncJobManager(
            task_ledger=task_ledger,
            artifacts=artifacts,
            conversations=conversations,
            broker=broker,
            artifact_ttl_seconds=artifact_ttl_seconds,
            worker_id=worker_id,
            credential_provider=credential_provider,
            task_event_listener=task_event_listener,
        )
        self.coordinator = TurnLifecycleCoordinator(
            app=app,
            broker=broker,
            history=conversations,
            audits=audits,
            jobs=self.jobs,
            frame_transform=frame_transform,
            history_limit=history_limit,
            auto_compact_history=auto_compact_history,
            compactor_slot=compactor_slot,
            persist_intermediate_steps=persist_intermediate_steps,
        )

    async def ensure_conversation(
        self,
        *,
        conversation_uid: str | None,
        user_id: str | int,
        mode: str = "default",
        title: str = "新对话",
        principal: Any = None,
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
            principal=stringify_principal(principal),
        )

    async def start_turn(
        self,
        *,
        message: str,
        user_id: str | int,
        username: str = "anonymous",
        mode: str = "default",
        conversation_uid: str | None = None,
        principal: Any = None,
        hitl_resolution: HitlResolution | None = None,
        metadata: dict[str, Any] | None = None,
        run_id: str | None = None,
        is_cancelled: Callable[[], Awaitable[bool]] | None = None,
        before_step: BeforeStepCallback | None = None,
        on_step_persisted: OnStepPersistedCallback | None = None,
    ) -> tuple[str, str]:
        """先校验模式权限与确保会话存在，再委托 TurnLifecycleCoordinator 持锁启动推演。"""
        mode_spec = self.app.get_mode(mode)
        mode_spec.access_policy.check_mode_access(mode_spec.name, principal)

        conv = await self.ensure_conversation(
            conversation_uid=conversation_uid,
            user_id=user_id,
            mode=mode,
            title=message[:30] if message else "新对话",
            principal=principal,
        )
        return await self.coordinator.start_turn(
            conversation_uid=conv.conversation_uid,
            message=message,
            user_id=user_id,
            username=username,
            mode=mode,
            principal=principal,
            hitl_resolution=hitl_resolution,
            metadata=metadata,
            run_id=run_id,
            is_cancelled=is_cancelled,
            before_step=before_step,
            on_step_persisted=on_step_persisted,
            context_summary_override=conv.rolling_summary,
        )

    async def stream_run(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]:
        """订阅或断点续流回放指定 run 的全部事件帧。"""
        async for frame in self.coordinator.stream_frames(run_id, after_seq=after_seq):
            yield frame

    async def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
        """按标准 SSE 文本帧格式订阅或断点续流回放指定 run 的事件流（含心跳注释保活）。"""
        async for chunk in self.coordinator.stream_sse(run_id, after_seq=after_seq):
            yield chunk

    async def cancel_run(self, run_id: str, *, user_id: str | int | None = None) -> bool:
        """取消正在进行的流式运行（可选校验属主，归属不匹配时抛出 RunAccessError）。"""
        return await self.coordinator.cancel_run(run_id, user_id=user_id)

    async def get_run_meta(self, run_id: str) -> RunMeta | None:
        """查询运行元数据。"""
        return await self.coordinator.get_run_meta(run_id)

    async def get_active_run_id(self, conversation_uid: str) -> str | None:
        """查询会话当前活跃中的 run_id（用于前端刷新重连探测）。"""
        return await self.coordinator.get_active_run_id(conversation_uid)

    async def wait_background_tasks(self, *, timeout: float = 5.0) -> None:
        """等待当前所有已调度的非阻塞后台任务（如异步历史摘要）完成。"""
        await self.coordinator.wait_background_tasks(timeout=timeout)

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        """优雅停机：委托 TurnLifecycleCoordinator 收口流、任务池、后台摘要与审计监听。"""
        await self.coordinator.shutdown(grace_seconds=grace_seconds)


__all__ = [
    "AgentSessionService",
]
