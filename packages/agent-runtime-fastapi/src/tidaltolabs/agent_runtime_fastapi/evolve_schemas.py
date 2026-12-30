"""Harness² Evolve 与 Checkpoint 管理端 / Worker 内部端强类型线格式模型。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel
from tidaltolabs.agent_runtime import (
    CanaryRoutingRule,
    CheckpointOrigin,
    CheckpointRecord,
    CheckpointStatus,
    EvolveStage,
    compute_bundle_sha256,
)


class _CamelModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class CheckpointReviewBody(_CamelModel):
    """Checkpoint 人工审阅请求体（对齐 `@tidaltolabs/agent-client`）。"""

    decision: Literal["approve", "reject"]
    reason: str | None = None
    runtime_key: str | None = None
    tenant_scope: str = "global"
    reviewed_by: str | None = None
    reviewed_by_name: str | None = None
    target_status: Literal["approved", "canary", "active"] | None = None
    force_override: bool = False

    @model_validator(mode="after")
    def _validate_reject_reason(self) -> CheckpointReviewBody:
        """拒绝（reject）决策必须填写非空理由，避免无依据驳回。"""
        if self.decision == "reject" and not (self.reason or "").strip():
            raise ValueError("decision 为 'reject' 时必须提供非空 reason。")
        return self


class CheckpointReviewResponse(_CamelModel):
    """Checkpoint 人工审阅响应体。"""

    checkpoint_id: str
    status: str
    decision: Literal["approve", "reject"]
    review_note: str | None = None
    reviewed_by: str | None = None
    reviewed_by_name: str | None = None
    reviewed_at: str | None = None


class UpdateRoutingBody(_CamelModel):
    """切换运行时 Checkpoint 路由与灰度指针请求体。"""

    runtime_key: str | None = None
    tenant_scope: str = "global"
    active_checkpoint_id: str = Field(min_length=1)
    canary_rules: list[CanaryRoutingRule] = Field(default_factory=list)
    updated_by: str | None = None
    force_override: bool = False
    reason: str | None = None

    @model_validator(mode="after")
    def _validate_force_override_reason(self) -> UpdateRoutingBody:
        """跨世代强制覆写（forceOverride=true）时必须填写非空 reason。"""
        if self.force_override and not (self.reason or "").strip():
            raise ValueError("forceOverride 为 true 时必须提供非空 reason。")
        return self


class CheckpointDetailResponse(_CamelModel):
    """单个 Checkpoint 详情响应体（附带归档可用性、资产统计与世代兼容摘要）。"""

    record: CheckpointRecord
    archive_available: bool = False
    archive_sha256: str | None = None
    surface_file_count: int = 0
    patch_count: int = 0
    epoch_compatible: bool | None = None
    stale_epoch: bool | None = None


class CheckpointInspectionResponse(_CamelModel):
    """Checkpoint 安全只读检视响应体（供管理台审阅，严格限制文本白名单与体积上限）。"""

    checkpoint_id: str
    runtime_key: str
    manifest: dict[str, Any] = Field(default_factory=dict)
    eval_report: dict[str, Any] | None = None
    evidence_markdown: str | None = None
    patches: list[dict[str, str]] = Field(default_factory=list)
    surface_files: list[dict[str, Any]] = Field(default_factory=list)
    surface_diff: dict[str, Any] | None = None
    truncated: bool = False
    truncation_reasons: list[str] = Field(default_factory=list)
    integrity_sha256: str | None = None


class WorkerRunEventBody(_CamelModel):
    """Worker 上报的 Harness² 演进运行阶段事件载荷（按 `evolveRunId` 幂等 Upsert）。"""

    evolve_run_id: str = Field(min_length=1)
    runtime_key: str = Field(min_length=1)
    tenant_scope: str = "global"
    app_version: str = "0.0.0"
    app_base_commit: str = ""
    trigger_source: str = "worker"
    stage: EvolveStage
    base_checkpoint_id: str | None = None
    result_checkpoint_id: str | None = None
    dataset_sha256: str | None = None
    diag_score: float | None = None
    regression_score: float | None = None
    holdout_score: float | None = None
    tool_error_rate: float | None = None
    avg_steps: float | None = None
    prompt_chars: int | None = None
    overfit_suspected: bool | None = None
    eval_summary: dict[str, Any] | None = None
    tokens_used: int = Field(default=0, ge=0)
    prompt_tokens: int | None = Field(default=None, ge=0)
    completion_tokens: int | None = Field(default=None, ge=0)
    cached_tokens: int | None = Field(default=None, ge=0)
    reasoning_tokens: int | None = Field(default=None, ge=0)
    cost_usd: float = Field(default=0.0, ge=0.0)
    error_message: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    event_timestamp: datetime | None = Field(
        default=None,
        validation_alias=AliasChoices("eventTimestamp", "event_timestamp", "timestamp"),
    )

    @field_validator(
        "prompt_tokens",
        "completion_tokens",
        "cached_tokens",
        "reasoning_tokens",
        mode="before",
    )
    @classmethod
    def _reject_bool_token_counts(cls, value: Any) -> Any:
        """显式拒绝布尔值作为 Token 细项计数，防止被静默强转为 0 或 1。"""
        if isinstance(value, bool):
            raise ValueError("Token 细项计数不得为布尔值。")
        return value


class WorkerCheckpointRegisterBody(_CamelModel):
    """Worker 注册候选 Checkpoint 的请求体（严禁直接注册 `approved`/`active`）。"""

    runtime_key: str = Field(min_length=1)
    checkpoint_id: str = Field(min_length=1)
    tenant_scope: str = "global"
    app_version: str = "0.0.0"
    app_base_commit: str = ""
    min_code_version: str = "0.0.0"
    parent_id: str | None = None
    origin: CheckpointOrigin = "harness2_evolve"
    evolve_run_id: str | None = None
    bundle: dict[str, Any] = Field(default_factory=dict)
    content_sha256: str = Field(min_length=64, max_length=64)
    eval_summary: dict[str, Any] | None = None
    archive_uri: str | None = None
    archive_sha256: str | None = None
    archive_base64: str | None = None
    status: Literal["draft", "eval_passed"] = "eval_passed"

    @model_validator(mode="after")
    def _verify_content_sha(self) -> WorkerCheckpointRegisterBody:
        expected = compute_bundle_sha256(self.bundle)
        actual = self.content_sha256.strip().lower()
        if actual != expected:
            raise ValueError("content_sha256 与 bundle 规范化 SHA-256 摘要不一致。")
        self.content_sha256 = actual
        return self


class CheckpointReviewFeedbackItem(_CamelModel):
    """供 Worker 轮询拉取的人工审阅回执条目。"""

    runtime_key: str
    tenant_scope: str
    checkpoint_id: str
    status: CheckpointStatus
    review_note: str | None = None
    reviewed_by: str | None = None
    reviewed_by_name: str | None = None
    reviewed_at: str


class TriggerEvolveRunBody(_CamelModel):
    """管理端手动触发一次演进任务的请求体。"""

    runtime_key: str | None = None
    tenant_scope: str = "global"
    app_version: str = "0.0.0"
    base_checkpoint_id: str | None = None
    trigger_source: str = "manual"
    reason: str | None = None
    options: dict[str, Any] = Field(default_factory=dict)


class CancelEvolveRunResponse(_CamelModel):
    """管理端取消演进任务的响应体。"""

    evolve_run_id: str
    cancelled: bool
    stage: str | None = None
    message: str | None = None


__all__ = [
    "CancelEvolveRunResponse",
    "CheckpointDetailResponse",
    "CheckpointInspectionResponse",
    "CheckpointReviewBody",
    "CheckpointReviewFeedbackItem",
    "CheckpointReviewResponse",
    "TriggerEvolveRunBody",
    "UpdateRoutingBody",
    "WorkerCheckpointRegisterBody",
    "WorkerRunEventBody",
]
