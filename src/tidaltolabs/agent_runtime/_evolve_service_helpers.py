"""Evolve 领域服务纯辅助函数与 Web 无关输入/输出 DTO（严守零 pydantic / 零动态反射）。"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any, Literal
from urllib.parse import unquote, urlsplit

from tidaltolabs.agent_runtime.checkpoint_archive_storage import validate_archive_key
from tidaltolabs.agent_runtime.checkpoint_ports import (
    CheckpointOrigin,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    EvolveStage,
    RuntimeRoutingPolicy,
    is_checkpoint_epoch_compatible,
)
from tidaltolabs.agent_runtime.errors import CheckpointAccessError

ROUTABLE_CHECKPOINT_STATUSES: frozenset[str] = frozenset({"approved", "canary", "active"})
TERMINAL_EVOLVE_STAGES: frozenset[str] = frozenset(
    {"promoted", "rejected", "budget_exceeded", "failed", "cancelled"}
)
WORKER_COMPLETION_EVOLVE_STAGES: frozenset[str] = TERMINAL_EVOLVE_STAGES | {"awaiting_review"}
EVOLVE_STAGE_ORDER: dict[str, int] = {
    "collecting": 1,
    "diagnosing": 2,
    "probing": 3,
    "composing": 4,
    "eval_gating": 5,
    "awaiting_review": 6,
    "promoted": 100,
    "rejected": 100,
    "budget_exceeded": 100,
    "failed": 100,
    "cancelled": 100,
}
REVIEWED_CHECKPOINT_STATUSES: frozenset[str] = frozenset({"approved", "rejected", "canary", "active"})
ALLOWED_ARCHIVE_SCHEMES: frozenset[str] = frozenset({"file", "s3", "oss", "gs", "cos", "abs", "minio"})
ALLOWED_WORKER_CHECKPOINT_STATUSES: frozenset[str] = frozenset({"draft", "eval_passed"})

_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e%2e|2f|5c|00)", re.IGNORECASE)
_TOKEN_BREAKDOWN_KEYS: frozenset[str] = frozenset(
    {"prompt_tokens", "completion_tokens", "cached_tokens", "reasoning_tokens"}
)
_TOKEN_BREAKDOWN_FIELD_KEYS: tuple[str, str] = ("tokenBreakdown", "token_breakdown")


def _as_non_neg_int(value: Any) -> int | None:
    """仅接受非 bool 的非负整数，防止布尔值污染单调统计。"""
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


def _merge_breakdown_mapping(target: dict[str, Any], source: Mapping[str, Any]) -> None:
    """将来源映射并入目标 `token_breakdown`，四个规范细项按单调 `max` 合并。"""
    for key, raw_val in source.items():
        if key not in _TOKEN_BREAKDOWN_KEYS:
            target[key] = raw_val
            continue
        val_int = _as_non_neg_int(raw_val)
        if val_int is None:
            continue
        prev_int = _as_non_neg_int(target.get(key))
        target[key] = max(prev_int, val_int) if prev_int is not None else val_int


def _extract_and_merge_breakdown(breakdown: dict[str, Any], summary: Mapping[str, Any]) -> None:
    """将摘要中的 `tokenBreakdown` 与 `token_breakdown` 按单调 `max` 合入目标映射。"""
    for tb_key in _TOKEN_BREAKDOWN_FIELD_KEYS:
        tb_val = summary.get(tb_key)
        if isinstance(tb_val, Mapping):
            _merge_breakdown_mapping(breakdown, tb_val)


def merge_evolve_eval_summary(
    existing_summary: Mapping[str, Any] | None,
    incoming_summary: Mapping[str, Any] | None,
    *,
    prompt_tokens: int | None = None,
    completion_tokens: int | None = None,
    cached_tokens: int | None = None,
    reasoning_tokens: int | None = None,
) -> dict[str, Any] | None:
    """零 DDL 合并演进运行摘要与 Token 细项至规范键 `eval_summary["token_breakdown"]`。"""
    incoming_fields = (
        ("prompt_tokens", prompt_tokens),
        ("completion_tokens", completion_tokens),
        ("cached_tokens", cached_tokens),
        ("reasoning_tokens", reasoning_tokens),
    )
    has_top_level_tokens = any(val is not None for _, val in incoming_fields)
    has_existing = isinstance(existing_summary, Mapping)
    has_incoming = isinstance(incoming_summary, Mapping)
    if not has_existing and not has_incoming and not has_top_level_tokens:
        return None

    merged: dict[str, Any] = {}
    if isinstance(existing_summary, Mapping):
        merged.update(existing_summary)
    if isinstance(incoming_summary, Mapping):
        merged.update(incoming_summary)

    breakdown: dict[str, Any] = {}
    if isinstance(existing_summary, Mapping):
        _extract_and_merge_breakdown(breakdown, existing_summary)
    if isinstance(incoming_summary, Mapping):
        _extract_and_merge_breakdown(breakdown, incoming_summary)
    for key, val in incoming_fields:
        if val is None:
            continue
        val_int = _as_non_neg_int(val)
        if val_int is None:
            continue
        prev_int = _as_non_neg_int(breakdown.get(key))
        breakdown[key] = max(prev_int, val_int) if prev_int is not None else val_int

    if breakdown:
        merged.pop("tokenBreakdown", None)
        merged["token_breakdown"] = breakdown
    elif isinstance(merged.get("tokenBreakdown"), Mapping):
        merged.pop("tokenBreakdown", None)
    return merged


def validate_external_archive_uri(raw_uri: str) -> str:
    """校验 Worker 未上传载荷时直接提交的 `archive_uri`（防路径穿越与非法 scheme）。"""
    if not isinstance(raw_uri, str) or not raw_uri or raw_uri != raw_uri.strip():
        raise CheckpointAccessError(f"非法归档 URI: {raw_uri!r}")
    if "\x00" in raw_uri or "\\" in raw_uri:
        raise CheckpointAccessError(f"归档 URI 包含非法字符: {raw_uri!r}")
    if _ENCODED_TRAVERSAL_RE.search(raw_uri):
        raise CheckpointAccessError(f"归档 URI 包含编码路径穿越片段: {raw_uri!r}")
    parsed = urlsplit(raw_uri)
    if parsed.scheme:
        if parsed.scheme.lower() not in ALLOWED_ARCHIVE_SCHEMES:
            raise CheckpointAccessError(f"不支持的归档 URI scheme: {parsed.scheme!r}")
        if parsed.scheme.lower() == "file" and parsed.netloc and parsed.netloc.lower() != "localhost":
            raise CheckpointAccessError("禁止使用远程主机 file:// 归档 URI。")
        decoded_path = unquote(parsed.path)
        if "\x00" in decoded_path or "\\" in decoded_path:
            raise CheckpointAccessError(f"归档 URI 路径包含非法字符: {raw_uri!r}")
        for part in PurePosixPath(decoded_path).parts:
            if part == "..":
                raise CheckpointAccessError(f"归档 URI 禁止路径穿越段 '..': {raw_uri!r}")
        return raw_uri
    return validate_archive_key(raw_uri)


def as_utc(dt: datetime | None) -> datetime | None:
    """将可选时间统一归一化为 UTC 时区。"""
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def has_epoch_config(
    *,
    current_app_base_commit: str | None = None,
    current_app_version: str | None = None,
) -> bool:
    """判定是否已启用代码世代守卫（任一非空白 commit/version 即视为启用）。"""
    return bool((current_app_base_commit or "").strip() or (current_app_version or "").strip())


def annotate_checkpoint_epoch(
    record: CheckpointRecord,
    *,
    current_app_base_commit: str | None = None,
    current_app_version: str | None = None,
) -> CheckpointRecord:
    """在配置了 `current_app_*` 时计算并回填 Checkpoint 的非持久化世代兼容字段。"""
    compat = is_checkpoint_epoch_compatible(
        record,
        current_app_base_commit=current_app_base_commit,
        current_app_version=current_app_version,
    )
    if compat is None:
        return record
    return record.model_copy(update={"epoch_compatible": compat, "stale_epoch": not compat})


async def evaluate_routing_epoch(
    store: CheckpointStore,
    policy: RuntimeRoutingPolicy,
    *,
    current_app_base_commit: str | None = None,
    current_app_version: str | None = None,
) -> RuntimeRoutingPolicy:
    """综合校验路由策略主指针与全部灰度目标的世代兼容状态（任一跨世代或缺失均判不兼容）。"""
    if not has_epoch_config(
        current_app_base_commit=current_app_base_commit,
        current_app_version=current_app_version,
    ):
        return policy
    target_ids = [policy.active_checkpoint_id, *(r.checkpoint_id for r in policy.canary_rules)]
    seen: set[str] = set()
    compatible = True
    for cid in target_ids:
        if cid in seen:
            continue
        seen.add(cid)
        rec = await store.get(policy.runtime_key, cid, tenant_scope=policy.tenant_scope)
        if rec is None or is_checkpoint_epoch_compatible(
            rec,
            current_app_base_commit=current_app_base_commit,
            current_app_version=current_app_version,
        ) is False:
            compatible = False
            break
    return policy.model_copy(update={"epoch_compatible": compatible, "stale_epoch": not compatible})


def find_stale_epoch_checkpoint_ids(
    records: Sequence[CheckpointRecord],
    *,
    current_app_base_commit: str | None = None,
    current_app_version: str | None = None,
) -> list[str]:
    """返回候选记录集合中与当前应用世代不兼容的 checkpoint_id（去重保序）。"""
    if not has_epoch_config(
        current_app_base_commit=current_app_base_commit,
        current_app_version=current_app_version,
    ):
        return []
    stale: list[str] = []
    seen: set[str] = set()
    for rec in records:
        if rec.checkpoint_id in seen:
            continue
        compat = is_checkpoint_epoch_compatible(
            rec,
            current_app_base_commit=current_app_base_commit,
            current_app_version=current_app_version,
        )
        if compat is False:
            seen.add(rec.checkpoint_id)
            stale.append(rec.checkpoint_id)
    return stale


async def collect_review_feedback(
    checkpoint_store: CheckpointStore,
    *,
    runtime_key: str | None = None,
    tenant_scope: str | None = "global",
    since: str | None = None,
    limit: int = 50,
) -> list[ReviewFeedbackRecord]:
    """翻页扫描并返回已产生人工审阅回执的 Checkpoint 列表（防大量 draft 淹没）。"""
    since_dt = parse_iso_since(since)
    safe_limit = max(1, min(int(limit), 200))
    page_size = 200
    offset = 0
    feedback: list[tuple[datetime, ReviewFeedbackRecord]] = []
    while True:
        batch = await checkpoint_store.list_checkpoints(
            runtime_key,
            tenant_scope=tenant_scope,
            limit=page_size,
            offset=offset,
        )
        if not batch:
            break
        for rec in batch:
            if rec.status not in REVIEWED_CHECKPOINT_STATUSES or rec.reviewed_at is None:
                continue
            rev_dt = as_utc(rec.reviewed_at)
            if rev_dt is None:
                continue
            if since_dt is not None and rev_dt < since_dt:
                continue
            feedback.append(
                (
                    rev_dt,
                    ReviewFeedbackRecord(
                        runtime_key=rec.runtime_key,
                        tenant_scope=rec.tenant_scope,
                        checkpoint_id=rec.checkpoint_id,
                        status=rec.status,
                        review_note=rec.review_note,
                        reviewed_by=rec.reviewed_by,
                        reviewed_by_name=rec.reviewed_by_name,
                        reviewed_at=rev_dt.isoformat(),
                    ),
                )
            )
        if len(batch) < page_size:
            break
        offset += len(batch)
    feedback.sort(key=lambda pair: (pair[0], pair[1].checkpoint_id))
    return [item for _, item in feedback[:safe_limit]]


def parse_iso_since(raw: str | None) -> datetime | None:
    """将 ISO-8601 时间戳（支持 `Z` 与时区偏移）解析为 UTC `datetime`。"""
    if not raw or not raw.strip():
        return None
    cleaned = raw.strip()
    if cleaned.endswith(("Z", "z")):
        cleaned = f"{cleaned[:-1]}+00:00"
    return as_utc(datetime.fromisoformat(cleaned))


@dataclass(frozen=True, slots=True)
class CheckpointReviewResult:
    """Checkpoint 人工审阅领域结果。"""

    checkpoint_id: str
    status: str
    decision: Literal["approve", "reject"]
    review_note: str | None = None
    reviewed_by: str | None = None
    reviewed_by_name: str | None = None
    reviewed_at: str | None = None


@dataclass(frozen=True, slots=True)
class WorkerRunEventInput:
    """Web 无关的 Worker 演进运行阶段上报输入。"""

    evolve_run_id: str
    runtime_key: str
    stage: EvolveStage
    tenant_scope: str = "global"
    app_version: str = "0.0.0"
    app_base_commit: str = ""
    trigger_source: str = "worker"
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
    eval_summary: Mapping[str, Any] | None = None
    tokens_used: int = 0
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    cached_tokens: int | None = None
    reasoning_tokens: int | None = None
    cost_usd: float = 0.0
    error_message: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    event_timestamp: datetime | None = None


@dataclass(frozen=True, slots=True)
class WorkerCheckpointRegisterInput:
    """Web 无关的 Worker 候选 Checkpoint 注册输入。"""

    runtime_key: str
    checkpoint_id: str
    content_sha256: str
    tenant_scope: str = "global"
    app_version: str = "0.0.0"
    app_base_commit: str = ""
    min_code_version: str = "0.0.0"
    parent_id: str | None = None
    origin: CheckpointOrigin = "harness2_evolve"
    evolve_run_id: str | None = None
    bundle: Mapping[str, Any] = field(default_factory=dict)
    eval_summary: Mapping[str, Any] | None = None
    archive_uri: str | None = None
    archive_sha256: str | None = None
    archive_base64: str | None = None
    status: Literal["draft", "eval_passed"] = "eval_passed"


@dataclass(frozen=True, slots=True)
class ReviewFeedbackRecord:
    """供 Worker 轮询同步的人工审阅回执领域记录。"""

    runtime_key: str
    tenant_scope: str
    checkpoint_id: str
    status: CheckpointStatus
    review_note: str | None
    reviewed_by: str | None
    reviewed_by_name: str | None
    reviewed_at: str


__all__ = [
    "ALLOWED_ARCHIVE_SCHEMES",
    "ALLOWED_WORKER_CHECKPOINT_STATUSES",
    "CheckpointReviewResult",
    "EVOLVE_STAGE_ORDER",
    "REVIEWED_CHECKPOINT_STATUSES",
    "ROUTABLE_CHECKPOINT_STATUSES",
    "ReviewFeedbackRecord",
    "TERMINAL_EVOLVE_STAGES",
    "WORKER_COMPLETION_EVOLVE_STAGES",
    "WorkerCheckpointRegisterInput",
    "WorkerRunEventInput",
    "annotate_checkpoint_epoch",
    "as_utc",
    "collect_review_feedback",
    "evaluate_routing_epoch",
    "find_stale_epoch_checkpoint_ids",
    "has_epoch_config",
    "merge_evolve_eval_summary",
    "parse_iso_since",
    "validate_external_archive_uri",
]
