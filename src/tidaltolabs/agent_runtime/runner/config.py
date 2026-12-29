"""TurnRunner、TurnLifecycleCoordinator 与 RunnerExecutionSession 的端口与配置对象定义。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from tidaltolabs.agent_core import AgentContext, TurnInput
from tidaltolabs.agent_core.state import BeforeStepCallback, OnStepPersistedCallback

from tidaltolabs.agent_runtime.checkpoint_ports import CheckpointResolver, PinnedCheckpointRef
from tidaltolabs.agent_runtime.ports import (
    AuditSink,
    EmptyReplyFallbackPort,
    FrameTransform,
    SummaryPort,
    ToolResultPairingPort,
    TurnContextLoader,
    TurnHistoryPort,
)

if TYPE_CHECKING:
    from tidaltolabs.agent_runtime.async_runner import AsyncJobManager

# TurnRunner 与 TurnLifecycleCoordinator 唯一共享默认值（默认不落库无正文交付空助手行，保护 C7 配对）
DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT: bool = False


@dataclass(frozen=True, kw_only=True)
class TurnPorts:
    """TurnRunner / TurnLifecycleCoordinator 的外部能力端口集合。"""

    history: TurnHistoryPort | None = None
    summary_port: SummaryPort | None = None
    context_loader: TurnContextLoader | None = None
    pairing_port: ToolResultPairingPort | None = None
    empty_reply_fallback: EmptyReplyFallbackPort | None = None
    audits: AuditSink | None = None
    jobs: AsyncJobManager | None = None
    checkpoint_resolver: CheckpointResolver | None = None


@dataclass(frozen=True, kw_only=True)
class TurnRunnerConfig:
    """TurnRunner 执行与持久化策略配置对象。"""

    frame_transform: FrameTransform | None = None
    history_limit: int = 40
    auto_compact_history: bool = True
    compactor_slot: str = "chat.compactor"
    persist_intermediate_steps: bool = True
    persist_final_assistant: bool = True
    persist_empty_deliverable_assistant: bool = DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT
    dedupe_paired_tool_results: bool = True
    default_empty_reply: str | None = None
    paused_sibling_placeholder: str | None = None
    default_timeout_seconds: float | None = None
    timeout_grace_seconds: float = 15.0
    runtime_key: str | None = None
    default_tenant_scope: str = "global"


@dataclass(frozen=True, kw_only=True)
class SessionIdentity:
    """单次执行会话的身份与上下文标识。"""

    run_id: str
    conversation_uid: str
    user_id: str | int
    username: str = ""
    mode: str = "default"
    principal: Any = None


@dataclass(frozen=True, kw_only=True)
class SessionRunOptions:
    """单次执行会话的输入与控制回调参数。"""

    turn_input: TurnInput
    is_cancelled: Callable[[], Awaitable[bool]] | None = None
    before_step: BeforeStepCallback | None = None
    on_step_persisted: OnStepPersistedCallback | None = None
    llm: Any | None = None
    system_prompt_override: str | None = None
    system_prefix_override: str | None = None
    context_window: int | None = None
    micro_compact_trigger_tokens: int | None = None
    overflow_hard_limit_tokens: int | None = None
    fallback_since: datetime | None = None
    on_context_created: Callable[[AgentContext], Awaitable[None] | None] | None = None
    pinned_checkpoint: PinnedCheckpointRef | None = None


__all__ = [
    "DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT",
    "SessionIdentity",
    "SessionRunOptions",
    "TurnPorts",
    "TurnRunnerConfig",
]
