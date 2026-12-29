"""无表微内核 Checkpoint 与 Evolve 窄端口协议与数据契约（默认实现见 `checkpoint_stores`）。

严守 C55 / C88：本模块零 sqlalchemy / fastapi / git / agent_eval / agent_evolve 依赖，
且严守零 `getattr` 静态架构门禁。
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel

from tidaltolabs.agent_runtime._time import utc_now
from tidaltolabs.agent_runtime.errors import (
    CheckpointAccessError,
    CheckpointConflictError,
    CheckpointNotFoundError,
)

CheckpointStatus = Literal["draft", "eval_passed", "canary", "active", "rejected", "archived"]
CheckpointOrigin = Literal["manual", "harness2_evolve"]
EvolveStage = Literal[
    "collecting",
    "diagnosing",
    "probing",
    "composing",
    "eval_gating",
    "awaiting_review",
    "promoted",
    "rejected",
    "budget_exceeded",
    "failed",
]

VALID_CHECKPOINT_STATUSES: frozenset[str] = frozenset(
    {"draft", "eval_passed", "canary", "active", "rejected", "archived"}
)
VALID_EVOLVE_STAGES: frozenset[str] = frozenset(
    {
        "collecting",
        "diagnosing",
        "probing",
        "composing",
        "eval_gating",
        "awaiting_review",
        "promoted",
        "rejected",
        "budget_exceeded",
        "failed",
    }
)

BUILTIN_FALLBACK_CHECKPOINT_ID: str = "builtin_fallback"
BUILTIN_FALLBACK_SHA256: str = hashlib.sha256(b"tidaltolabs:builtin_fallback:v1").hexdigest()

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def validate_safe_identifier(value: str, *, field_name: str) -> str:
    """校验标识符（runtime_key / checkpoint_id / tenant_scope / evolve_run_id）防路径穿越与注入。"""
    if not isinstance(value, str):
        raise ValueError(f"{field_name} 必须为字符串。")
    if not value or value != value.strip():
        raise ValueError(f"{field_name} 不能为空且不得包含首尾空白。")
    if ".." in value or "/" in value or "\\" in value or "\x00" in value:
        raise ValueError(f"{field_name} 包含非法路径字符: {value!r}")
    if not _SAFE_ID_RE.fullmatch(value):
        raise ValueError(f"{field_name} 格式非法（仅允许字母、数字、点、下划线与连字符，最长 128 字符）: {value!r}")
    return value


def validate_runtime_key(runtime_key: str) -> str:
    """校验运行时标识 `runtime_key`。"""
    return validate_safe_identifier(runtime_key, field_name="runtime_key")


def validate_checkpoint_id(checkpoint_id: str) -> str:
    """校验 Checkpoint 版本标识 `checkpoint_id`（防路径穿越）。"""
    return validate_safe_identifier(checkpoint_id, field_name="checkpoint_id")


def validate_tenant_scope(tenant_scope: str) -> str:
    """校验租户域标识 `tenant_scope`（默认 `global`）。"""
    return validate_safe_identifier(tenant_scope, field_name="tenant_scope")


def _ensure_json_safe(value: Any, *, path: str = "$") -> Any:
    """递归校验值为可规范化 JSON 的纯数据（拒绝 NaN/Infinity 与非字符串键）。"""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            raise ValueError(f"{path}: 规范化 JSON 禁止包含 NaN/Infinity。")
        return value
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise ValueError(f"{path}: JSON 对象键必须为字符串，实际为 {type(k).__name__}。")
            out[k] = _ensure_json_safe(v, path=f"{path}.{k}")
        return out
    if isinstance(value, (list, tuple)):
        return [_ensure_json_safe(item, path=f"{path}[{idx}]") for idx, item in enumerate(value)]
    raise ValueError(f"{path}: 不支持的非 JSON 类型 {type(value).__name__}。")


def canonical_bundle_json(bundle: Mapping[str, Any]) -> str:
    """生成键序无关、紧凑且与 agent-core 一致的规范化 JSON 字符串。"""
    safe = _ensure_json_safe(bundle)
    return json.dumps(safe, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def compute_bundle_sha256(bundle: Mapping[str, Any]) -> str:
    """计算声明式 `bundle` 的规范化 SHA-256 摘要（与 `agent-core` 同构）。"""
    return hashlib.sha256(canonical_bundle_json(bundle).encode("utf-8")).hexdigest()


class CheckpointRecord(BaseModel):
    """不可变 Checkpoint 版本记录（对齐 A12 §四 `agent_harness_checkpoint` 契约）。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, frozen=True)

    runtime_key: str
    tenant_scope: str = "global"
    checkpoint_id: str
    parent_id: str | None = None
    app_version: str = "0.0.0"
    app_base_commit: str = ""
    min_code_version: str = "0.0.0"
    content_sha256: str = ""
    status: CheckpointStatus = "draft"
    origin: CheckpointOrigin = "manual"
    evolve_run_id: str | None = None
    bundle: dict[str, Any] = Field(default_factory=dict)
    eval_summary: dict[str, Any] | None = None
    archive_uri: str | None = None
    review_note: str | None = None
    reviewed_by: str | None = None
    reviewed_at: datetime | None = None
    created_at: datetime = Field(default_factory=utc_now)

    @field_validator("runtime_key")
    @classmethod
    def _check_runtime_key(cls, value: str) -> str:
        return validate_runtime_key(value)

    @field_validator("tenant_scope")
    @classmethod
    def _check_tenant_scope(cls, value: str) -> str:
        return validate_tenant_scope(value)

    @field_validator("checkpoint_id")
    @classmethod
    def _check_checkpoint_id(cls, value: str) -> str:
        return validate_checkpoint_id(value)

    @field_validator("parent_id")
    @classmethod
    def _check_parent_id(cls, value: str | None) -> str | None:
        return None if value is None else validate_checkpoint_id(value)

    @model_validator(mode="after")
    def _finalize_sha(self) -> CheckpointRecord:
        expected = compute_bundle_sha256(self.bundle)
        if not self.content_sha256:
            object.__setattr__(self, "content_sha256", expected)
        else:
            norm = self.content_sha256.strip().lower()
            if not _SHA256_RE.fullmatch(norm):
                raise ValueError(f"content_sha256 必须为 64 位小写十六进制字符串: {self.content_sha256!r}")
            if norm != expected:
                raise ValueError("content_sha256 与 bundle 规范化摘要不一致，拒绝加载被篡改记录。")
            object.__setattr__(self, "content_sha256", norm)
        return self


class RuntimeRoutingPolicy(BaseModel):
    """运行时路由与灰度策略（对齐 A12 §四 `agent_runtime_routing_policy` 契约）。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, frozen=True)

    runtime_key: str
    tenant_scope: str = "global"
    active_checkpoint_id: str
    canary_rules: list[dict[str, Any]] = Field(default_factory=list)
    updated_by: str | None = None
    updated_at: datetime = Field(default_factory=utc_now)

    @field_validator("runtime_key")
    @classmethod
    def _check_runtime_key(cls, value: str) -> str:
        return validate_runtime_key(value)

    @field_validator("tenant_scope")
    @classmethod
    def _check_tenant_scope(cls, value: str) -> str:
        return validate_tenant_scope(value)

    @field_validator("active_checkpoint_id")
    @classmethod
    def _check_active_checkpoint_id(cls, value: str) -> str:
        return validate_checkpoint_id(value)


class EvolveRunRecord(BaseModel):
    """Harness² 演进任务可观测账本记录（对齐 A12 §四 `agent_evolve_run` 契约）。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, frozen=True)

    evolve_run_id: str
    runtime_key: str
    tenant_scope: str = "global"
    app_version: str = "0.0.0"
    app_base_commit: str = ""
    trigger_source: str = "manual"
    stage: EvolveStage = "collecting"
    base_checkpoint_id: str | None = None
    result_checkpoint_id: str | None = None
    dataset_sha256: str | None = None
    diag_score: float | None = None
    regression_score: float | None = None
    holdout_score: float | None = None
    tool_error_rate: float | None = None
    avg_steps: float | None = None
    prompt_chars: int | None = None
    tokens_used: int = Field(default=0, ge=0)
    cost_usd: float = Field(default=0.0, ge=0.0)
    error_message: str | None = None
    started_at: datetime = Field(default_factory=utc_now)
    finished_at: datetime | None = None

    @field_validator("evolve_run_id")
    @classmethod
    def _check_run_id(cls, value: str) -> str:
        return validate_safe_identifier(value, field_name="evolve_run_id")

    @field_validator("runtime_key")
    @classmethod
    def _check_runtime_key(cls, value: str) -> str:
        return validate_runtime_key(value)

    @field_validator("tenant_scope")
    @classmethod
    def _check_tenant_scope(cls, value: str) -> str:
        return validate_tenant_scope(value)


@dataclass(frozen=True, slots=True)
class PinnedCheckpointRef:
    """单轮入口解析并焊死（Pin-on-Ingress）的 Checkpoint 溯源引用。"""

    runtime_key: str
    checkpoint_id: str
    checkpoint_sha: str
    tenant_scope: str = "global"
    source: Literal["explicit", "canary", "active", "pinned_resume", "builtin_fallback"] = "active"
    record: CheckpointRecord | None = None
    is_fallback: bool = False

    def to_metadata_dict(self) -> dict[str, str]:
        """导出协议统一的 camelCase 三元组溯源字段。"""
        return {
            "runtimeKey": self.runtime_key,
            "checkpointId": self.checkpoint_id,
            "checkpointSha": self.checkpoint_sha,
        }


@runtime_checkable
class CheckpointStore(Protocol):
    """无表 Checkpoint 版本与路由策略存储窄端口。"""

    async def get(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None: ...

    async def put(self, record: CheckpointRecord) -> CheckpointRecord: ...

    async def list_checkpoints(
        self,
        runtime_key: str,
        *,
        tenant_scope: str = "global",
        status: CheckpointStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CheckpointRecord]: ...

    async def update_review(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        status: CheckpointStatus,
        review_note: str | None = None,
        reviewed_by: str | None = None,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None: ...

    async def get_routing(
        self,
        runtime_key: str,
        *,
        tenant_scope: str = "global",
    ) -> RuntimeRoutingPolicy | None: ...

    async def set_routing(self, policy: RuntimeRoutingPolicy) -> RuntimeRoutingPolicy: ...


@runtime_checkable
class CheckpointResolver(Protocol):
    """无表 Checkpoint 入口解析与超管覆盖鉴权窄端口。"""

    async def resolve(
        self,
        runtime_key: str,
        ctx: Any,
        *,
        explicit_id: str | None = None,
        tenant_scope: str = "global",
    ) -> PinnedCheckpointRef: ...


@runtime_checkable
class EvolveRunStore(Protocol):
    """无表演进运行可观测账本存储窄端口。"""

    async def create_run(self, record: EvolveRunRecord) -> EvolveRunRecord: ...

    async def get_run(self, evolve_run_id: str) -> EvolveRunRecord | None: ...

    async def update_run(self, record: EvolveRunRecord) -> EvolveRunRecord: ...

    async def list_runs(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[EvolveRunRecord]: ...


# 避免循环导入：在核心协议定义完成后重导出默认零 DB 实现
from tidaltolabs.agent_runtime.checkpoint_stores import (  # noqa: E402
    CheckpointLeaseCache,
    DefaultCheckpointResolver,
    InMemoryCheckpointStore,
    InMemoryEvolveRunStore,
    StaticDirectoryCheckpointStore,
    default_is_superadmin,
)

__all__ = [
    "BUILTIN_FALLBACK_CHECKPOINT_ID",
    "BUILTIN_FALLBACK_SHA256",
    "CheckpointAccessError",
    "CheckpointConflictError",
    "CheckpointLeaseCache",
    "CheckpointNotFoundError",
    "CheckpointOrigin",
    "CheckpointRecord",
    "CheckpointResolver",
    "CheckpointStatus",
    "CheckpointStore",
    "DefaultCheckpointResolver",
    "EvolveRunRecord",
    "EvolveRunStore",
    "EvolveStage",
    "InMemoryCheckpointStore",
    "InMemoryEvolveRunStore",
    "PinnedCheckpointRef",
    "RuntimeRoutingPolicy",
    "StaticDirectoryCheckpointStore",
    "VALID_CHECKPOINT_STATUSES",
    "VALID_EVOLVE_STAGES",
    "canonical_bundle_json",
    "compute_bundle_sha256",
    "default_is_superadmin",
    "validate_checkpoint_id",
    "validate_runtime_key",
    "validate_safe_identifier",
    "validate_tenant_scope",
]
