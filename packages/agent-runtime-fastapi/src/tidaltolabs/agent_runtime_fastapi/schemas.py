"""FastAPI 请求与 OpenAPI 强类型响应模型（CamelCase 线格式）。"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    CanonicalMessage,
    ToolAuditRecord,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime import CanaryRoutingRule, ConversationRecord

RESERVED_METADATA_KEYS_FOLDED: frozenset[str] = frozenset(
    {
        "system_prefix_override",
        "guard_system_prefix_append",
        "systemprefixoverride",
        "guardsystemprefixappend",
        "runtimekey",
        "runtime_key",
        "checkpointid",
        "checkpoint_id",
        "checkpointsha",
        "checkpoint_sha",
        "pinnedcheckpoint",
        "pinned_checkpoint",
    }
)


def is_reserved_metadata_key(key: Any) -> bool:
    """判断 metadata 键是否命中保留系统/溯源键（casefold 及去下划线归一化）。"""
    if not isinstance(key, str):
        return False
    folded = key.casefold()
    return folded in RESERVED_METADATA_KEYS_FOLDED or folded.replace("_", "") in RESERVED_METADATA_KEYS_FOLDED


def _check_reserved_metadata_keys(value: dict[str, Any]) -> dict[str, Any]:
    """在 HTTP 入口拒绝保留系统提示词与溯源键（casefold 及去下划线归一化）。"""
    bad = [k for k in value if is_reserved_metadata_key(k)]
    if bad:
        raise ValueError(f"metadata 不允许包含保留系统键: {bad}")
    return value


class _CamelModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class HitlResolutionBody(_CamelModel):
    """前端提交 HITL 确认回执的 CamelCase 请求载荷（支持多轮修订与自定义自由输入）。"""

    request_id: str = Field(min_length=1)
    selected_option_id: str | None = None
    selected_option_ids: list[str] = Field(default_factory=list)
    approved: bool | None = None
    action: Literal["confirm", "revise", "cancel"] | None = None
    custom_input: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_action_and_approved(self) -> HitlResolutionBody:
        """拦截相互矛盾的 action 与 approved 组合，避免下游误判审批意图。"""
        if self.action in ("cancel", "revise") and self.approved is True:
            raise ValueError(f"HITL 载荷矛盾：action='{self.action}' 时 approved 不能为 true。")
        if self.action == "confirm" and self.approved is False:
            raise ValueError("HITL 载荷矛盾：action='confirm' 时 approved 不能为 false。")
        return self


class StartTurnBody(_CamelModel):
    """前端 `@tidaltolabs/agent-client` 发起对话轮次的标准 CamelCase 请求体。"""

    message: str
    mode: str = "default"
    conversation_uid: str | None = None
    hitl_resolution: HitlResolutionBody | None = None
    explicit_checkpoint_id: str | None = None
    runtime_key: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("metadata")
    @classmethod
    def _reject_reserved_metadata_keys(cls, value: dict[str, Any]) -> dict[str, Any]:
        """P0-A：在 HTTP 入口拒绝保留系统提示词覆盖键（casefold 比较），防止远程提示词劫持。"""
        return _check_reserved_metadata_keys(value)


class CreateConversationBody(_CamelModel):
    """前端创建会话的标准 CamelCase 请求体。"""

    conversation_uid: str | None = None
    mode: str = "default"
    title: str = "新对话"
    group_name: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("metadata")
    @classmethod
    def _reject_reserved_metadata_keys(cls, value: dict[str, Any]) -> dict[str, Any]:
        """拒绝保留系统提示词覆盖键（casefold 比较），防止远程提示词劫持。"""
        return _check_reserved_metadata_keys(value)


class UpdateConversationBody(_CamelModel):
    """前端更新会话元信息的标准 CamelCase 请求体。"""

    title: str | None = None
    group_name: str | None = None
    rolling_summary: str | None = None
    metadata: dict[str, Any] | None = None

    @field_validator("metadata")
    @classmethod
    def _reject_reserved_metadata_keys(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        """拒绝保留系统提示词覆盖键（casefold 比较），防止远程提示词劫持。"""
        return None if value is None else _check_reserved_metadata_keys(value)


class StartTurnResponse(_CamelModel):
    conversation_uid: str
    run_id: str


class ConversationDetailResponse(_CamelModel):
    conversation: ConversationRecord
    messages: list[CanonicalMessage]
    active_run_id: str | None = None


class DeleteResponse(_CamelModel):
    deleted: bool


class CancelResponse(_CamelModel):
    cancelled: bool


class ActiveRunResponse(_CamelModel):
    active_run_id: str | None = None
    last_seq: int = 0


class CapabilityModeItem(_CamelModel):
    name: str
    description: str
    max_steps: int


class CapabilityPluginItem(_CamelModel):
    name: str
    version: str


class CapabilityFeatures(_CamelModel):
    audit_enabled: bool
    stream_direct: bool
    hitl: bool
    async_jobs: bool
    conversations: bool = False


class CapabilitiesResponse(_CamelModel):
    modes: list[CapabilityModeItem]
    capabilities: list[CapabilityPluginItem]
    features: CapabilityFeatures


class CheckpointReviewBody(_CamelModel):
    """Checkpoint 人工审阅请求体（对齐 `@tidaltolabs/agent-client`）。"""

    decision: Literal["approve", "reject"]
    reason: str | None = None
    runtime_key: str | None = None
    tenant_scope: str = "global"
    reviewed_by: str | None = None


class CheckpointReviewResponse(_CamelModel):
    """Checkpoint 人工审阅响应体。"""

    checkpoint_id: str
    status: str
    decision: Literal["approve", "reject"]
    review_note: str | None = None
    reviewed_by: str | None = None
    reviewed_at: str | None = None


class UpdateRoutingBody(_CamelModel):
    """切换运行时 Checkpoint 路由与灰度指针请求体。"""

    runtime_key: str | None = None
    tenant_scope: str = "global"
    active_checkpoint_id: str = Field(min_length=1)
    canary_rules: list[CanaryRoutingRule] = Field(default_factory=list)
    updated_by: str | None = None


__all__ = [
    "ActiveRunResponse",
    "AsyncTaskRecord",
    "CanaryRoutingRule",
    "CancelResponse",
    "CapabilitiesResponse",
    "CapabilityFeatures",
    "CapabilityModeItem",
    "CapabilityPluginItem",
    "CheckpointReviewBody",
    "CheckpointReviewResponse",
    "ConversationDetailResponse",
    "ConversationRecord",
    "CreateConversationBody",
    "DeleteResponse",
    "HitlResolutionBody",
    "RESERVED_METADATA_KEYS_FOLDED",
    "StartTurnBody",
    "StartTurnResponse",
    "ToolAuditRecord",
    "TurnAuditRecord",
    "UpdateConversationBody",
    "UpdateRoutingBody",
    "is_reserved_metadata_key",
]
