"""Agent Runtime 无表微内核细粒度端口协议（支持任意自有表/存储契合接入）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, Protocol, runtime_checkable

from tidaltolabs.agent_protocol import (
    ArtifactRef,
    AsyncTaskRecord,
    CanonicalMessage,
    SseEventFrame,
    TaskStatus,
    ToolAuditRecord,
    ToolAuditStatus,
    TurnAuditRecord,
    TurnAuditStatus,
)


@runtime_checkable
class TurnHistoryPort(Protocol):
    """轮次执行必需的最小消息历史端口（仅读写当前上下文与本轮增量消息）。"""

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
    ) -> list[CanonicalMessage]: ...

    async def append_messages(
        self,
        conversation_uid: str,
        messages: list[CanonicalMessage],
    ) -> int: ...


@runtime_checkable
class SummaryPort(Protocol):
    """可选的跨轮滚动摘要读写端口（若宿主直接由 ConversationStore 承载可省略）。"""

    async def get_rolling_summary(self, conversation_uid: str) -> str | None: ...

    async def save_rolling_summary(self, conversation_uid: str, rolling_summary: str) -> None: ...


@runtime_checkable
class DeliveryMessagePort(Protocol):
    """可选的异步交付卡片幂等回写端口。"""

    async def append_delivery_message_atomic(
        self,
        conversation_uid: str,
        message: CanonicalMessage,
        task_uid: str,
    ) -> bool: ...


@runtime_checkable
class AuditSink(Protocol):
    """只写审计下沉端口（用于仅落库不查库或与自有查询分离的宿主）。"""

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord: ...

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord: ...


@runtime_checkable
class AuditQueryPort(Protocol):
    """只读审计分页查询端口。"""

    async def list_turn_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: TurnAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]: ...

    async def list_tool_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        run_id: str | None = None,
        mode: str | None = None,
        status: ToolAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ToolAuditRecord]: ...


@runtime_checkable
class TaskLedgerPort(Protocol):
    """异步长任务状态机与进度账本端口协议。"""

    async def create_task(self, record: AsyncTaskRecord) -> AsyncTaskRecord: ...

    async def get_task(self, task_uid: str) -> AsyncTaskRecord | None: ...

    async def list_tasks(
        self,
        *,
        conversation_uid: str | None = None,
        owner_id: str | int | None = None,
        status: TaskStatus | None = None,
        limit: int = 50,
    ) -> list[AsyncTaskRecord]: ...

    async def update_task_progress(
        self,
        task_uid: str,
        *,
        status: TaskStatus | None = None,
        stage: str | None = None,
        progress_pct: int | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord: ...

    async def complete_task(
        self,
        task_uid: str,
        *,
        artifact: ArtifactRef | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord: ...

    async def fail_task(
        self,
        task_uid: str,
        *,
        error_message: str,
        status: TaskStatus = "failed",
    ) -> AsyncTaskRecord: ...

    async def mark_interrupted_running_tasks(self, *, worker_id: str | None = None) -> int: ...


@runtime_checkable
class CredentialProvider(Protocol):
    """长耗时后台任务执行前的凭据/令牌动态续签端口。"""

    async def get_credentials(
        self,
        *,
        task_uid: str,
        user_id: str | int,
        conversation_uid: str | None = None,
    ) -> dict[str, Any] | None: ...


FrameTransform = Callable[
    [SseEventFrame],
    SseEventFrame | None | Awaitable[SseEventFrame | None],
]

TaskEventListener = Callable[
    [str, SseEventFrame],
    Awaitable[None],
]


__all__ = [
    "AuditQueryPort",
    "AuditSink",
    "CredentialProvider",
    "DeliveryMessagePort",
    "FrameTransform",
    "SummaryPort",
    "TaskEventListener",
    "TaskLedgerPort",
    "TurnHistoryPort",
]
