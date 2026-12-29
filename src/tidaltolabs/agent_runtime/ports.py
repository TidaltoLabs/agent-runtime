"""Agent Runtime 无表微内核细粒度端口协议与正交执行数据契约（支持任意自有表与非 HTTP 宿主）。"""

from __future__ import annotations

import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol, runtime_checkable

from tidaltolabs.agent_core import HitlResolution, TurnInput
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
    TurnSnapshot,
)

from tidaltolabs.agent_runtime.checkpoint_ports import PinnedCheckpointRef

logger = logging.getLogger(__name__)


@runtime_checkable
class TurnHistoryPort(Protocol):
    """轮次执行必需的最小消息历史端口（仅读写当前上下文与本轮增量消息）。"""

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
        user_id: str | int | None = None,
    ) -> list[CanonicalMessage]: ...

    async def append_messages(
        self,
        conversation_uid: str,
        messages: list[CanonicalMessage],
        *,
        user_id: str | int | None = None,
    ) -> int: ...


@dataclass(slots=True)
class TurnLoadRequest:
    """正交上下文装载请求（供 TurnContextLoader 构建单轮执行上下文）。"""

    conversation_uid: str
    message: str
    user_id: str | int
    username: str = "anonymous"
    mode: str = "default"
    principal: Any = None
    hitl_resolution: HitlResolution | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    run_id: str | None = None
    context_summary_override: str | None = None
    persist_user_message: bool = True
    fallback_since: datetime | None = None
    runtime_key: str | None = None
    explicit_checkpoint_id: str | None = None
    tenant_scope: str | None = None
    pinned_checkpoint: PinnedCheckpointRef | None = None


@dataclass(slots=True)
class PreparedTurn:
    """上下文装载完成后的单轮执行输入与元数据载体。"""

    turn_input: TurnInput
    user_message: CanonicalMessage | None = None
    system_prefix_override: str | None = None
    user_persisted: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)
    context_window: int | None = None
    micro_compact_trigger_tokens: int | None = None
    overflow_hard_limit_tokens: int | None = None
    fallback_since: datetime | None = None
    pinned_checkpoint: PinnedCheckpointRef | None = None


@dataclass(slots=True)
class TurnRunOutcome:
    """直驱执行入口（`TurnRunner.run_turn`）产出的强类型轮次汇总结果。"""

    run_id: str
    conversation_uid: str
    snapshot: TurnSnapshot
    audit: TurnAuditRecord
    final_text: str
    finish_reason: str | None = None
    pending_hitl: Any = None
    reused_fallback_reply: bool = False
    used_default_empty_reply: bool = False
    cancelled: bool = False
    timed_out: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class TurnContextLoader(Protocol):
    """可插拔上下文装载端口（支持自定义会话断点、裁剪规则与动态预算计算）。"""

    async def load_turn(self, request: TurnLoadRequest) -> PreparedTurn: ...


# 本地定义与 agent-protocol 1.2+ 同构的工具结果语义分类（兼容 >=1.1.0,<2.0 运行环境）
ToolResultKind = Literal[
    "executed",
    "hitl_waiting",
    "hitl_sibling_skipped",
    "cancelled",
    "aborted",
    "pairing_repaired",
]
TOOL_RESULT_KINDS: tuple[ToolResultKind, ...] = (
    "executed",
    "hitl_waiting",
    "hitl_sibling_skipped",
    "cancelled",
    "aborted",
    "pairing_repaired",
)

# 跨包统一 HITL 占位文案与结构化元数据键名
DEFAULT_PAUSED_SIBLING_PLACEHOLDER_ZH: str = "（该工具调用因人工确认暂停暂未执行。）"
DEFAULT_PAUSED_SIBLING_PLACEHOLDER_EN: str = (
    "(This tool call was paused awaiting human confirmation and has not run yet.)"
)
DEFAULT_PAUSED_SIBLING_PLACEHOLDER: str = DEFAULT_PAUSED_SIBLING_PLACEHOLDER_ZH
TOOL_RESULT_PLACEHOLDER_META_KEY: str = "placeholder"
TOOL_RESULT_PLACEHOLDER_REASON_KEY: str = "placeholderReason"
TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY: str = "placeholderCallIds"


@dataclass(frozen=True, slots=True)
class ToolResultUpsertItem:
    """批量工具结果原地覆写/落库条目（配合 `ToolResultPairingPort.upsert_tool_results` 使用）。"""

    call_id: str
    name: str
    content: str
    is_error: bool = False
    result_kind: ToolResultKind = "executed"
    only_if_placeholder: bool = False
    placeholder_reason: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @property
    def is_placeholder(self) -> bool:
        """只读派生属性：语义类型非 `executed` 或元数据显式标示占位（兼容双键）时返回 `True`。"""
        return (
            self.result_kind != "executed"
            or bool(self.metadata.get(TOOL_RESULT_PLACEHOLDER_META_KEY))
            or bool(self.metadata.get("is_placeholder"))
        )


@runtime_checkable
class ToolResultPairingPort(Protocol):
    """HITL 暂停/恢复场景下的 C7 `assistant(tool_calls)` <-> `role='tool'` 配对维护端口。"""

    async def repair_paused_siblings(
        self,
        conversation_uid: str,
        *,
        paused_call_id: str | None = None,
        placeholder_content: str = DEFAULT_PAUSED_SIBLING_PLACEHOLDER,
    ) -> int:
        """为同批尚未落库结果的兄弟 `tool_call_id` 补齐占位 `role='tool'` 行，返回补齐行数。"""
        ...

    async def upsert_tool_result(
        self,
        conversation_uid: str,
        *,
        call_id: str,
        name: str,
        content: str,
        is_error: bool = False,
    ) -> bool | None:
        """在 HITL 恢复或工具完成时原地覆写占位（或幂等落库）。

        返回 `False` 时微内核会回退调用 `TurnHistoryPort.append_messages` 追加写入；
        返回 `True` 或 `None` 表示已完成持久化解耦，不再重复追加。
        """
        ...


@runtime_checkable
class BatchToolResultPairingPort(Protocol):
    """可选扩展协议：支持单事务或单锁批量覆写工具结果的配对端口。"""

    async def upsert_tool_results(
        self,
        conversation_uid: str,
        items: Sequence[ToolResultUpsertItem],
    ) -> Sequence[bool] | bool | None:
        """批量原地覆写占位（或幂等落库）工具结果。

        返回与 `items` 等长的布尔序列（逐项指示是否已处理），或 `True`/`None`（全部已处理），
        或 `False`（全部未处理并回退 `append_messages`）。
        """
        ...


def _extract_supported_upsert_kwargs(fn: Any, item: ToolResultUpsertItem) -> dict[str, Any]:
    """安全探测单条 `upsert_tool_result` 可选扩展关键字参数，兼容旧 4 参签名。"""
    kwargs: dict[str, Any] = {
        "call_id": item.call_id,
        "name": item.name,
        "content": item.content,
        "is_error": item.is_error,
    }
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return kwargs
    params = sig.parameters
    has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    optional_pairs = (
        ("result_kind", item.result_kind),
        ("only_if_placeholder", item.only_if_placeholder),
        ("placeholder_reason", item.placeholder_reason),
        ("metadata", dict(item.metadata) if item.metadata else None),
    )
    for key, val in optional_pairs:
        param = params.get(key)
        if has_var_kw or (param is not None and param.kind is not inspect.Parameter.POSITIONAL_ONLY):
            kwargs[key] = val
    return kwargs


async def default_upsert_tool_results(
    pairing: ToolResultPairingPort,
    conversation_uid: str,
    items: Sequence[ToolResultUpsertItem],
) -> list[bool]:
    """默认批量工具结果覆写辅助函数（通过安全签名探测兼容旧 4 参及新扩展 `upsert_tool_result`）。"""
    results: list[bool] = []
    fn = pairing.upsert_tool_result
    for item in items:
        kwargs = _extract_supported_upsert_kwargs(fn, item)
        try:
            results.append(await fn(conversation_uid, **kwargs) is not False)
        except Exception:
            # 单项失败仅将当前项记为未处理，保留前面已独立提交成功的布尔结果以防重复追加
            logger.warning(
                "default_upsert_tool_results 单项覆写失败 conversation_uid=%s call_id=%s",
                conversation_uid,
                item.call_id,
                exc_info=True,
            )
            results.append(False)
    return results


@runtime_checkable
class EmptyReplyFallbackPort(Protocol):
    """空正文收敛兜底查询端口（必须过滤带 `tool_calls` 的中间独白行）。"""

    async def find_last_plain_assistant_reply(
        self,
        conversation_uid: str,
        *,
        since: datetime | None = None,
        exclude_texts: Sequence[str] = (),
    ) -> str | None:
        """查找本轮最近一条无 `tool_calls` 的纯正文助手消息；未命中返回 `None`。"""
        ...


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
class BatchToolAuditWritePort(Protocol):
    """支持单事务或单锁批量写入工具调用审计记录的窄扩展端口。"""

    async def record_tool_audits_batch(
        self,
        records: Sequence[ToolAuditRecord],
    ) -> Sequence[ToolAuditRecord]: ...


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

FrameConsumer = Callable[
    [SseEventFrame],
    Awaitable[None] | None,
]

TaskEventListener = Callable[
    [str, SseEventFrame],
    Awaitable[None],
]


__all__ = [
    "AuditQueryPort",
    "AuditSink",
    "BatchToolAuditWritePort",
    "BatchToolResultPairingPort",
    "CredentialProvider",
    "DEFAULT_PAUSED_SIBLING_PLACEHOLDER",
    "DEFAULT_PAUSED_SIBLING_PLACEHOLDER_EN",
    "DEFAULT_PAUSED_SIBLING_PLACEHOLDER_ZH",
    "DeliveryMessagePort",
    "EmptyReplyFallbackPort",
    "FrameConsumer",
    "FrameTransform",
    "PreparedTurn",
    "SummaryPort",
    "TOOL_RESULT_KINDS",
    "TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY",
    "TOOL_RESULT_PLACEHOLDER_META_KEY",
    "TOOL_RESULT_PLACEHOLDER_REASON_KEY",
    "TaskEventListener",
    "TaskLedgerPort",
    "ToolResultKind",
    "ToolResultPairingPort",
    "ToolResultUpsertItem",
    "TurnContextLoader",
    "TurnHistoryPort",
    "TurnLoadRequest",
    "TurnRunOutcome",
    "default_upsert_tool_results",
]
