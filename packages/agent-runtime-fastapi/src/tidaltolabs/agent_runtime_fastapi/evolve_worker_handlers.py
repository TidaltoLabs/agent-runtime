"""Harness² Worker 内部上报与回执拉取处理器（强制独立 Worker 鉴权挂载）。"""

from __future__ import annotations

import asyncio
import base64
import binascii
import re
import tempfile
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import unquote, urlsplit

from tidaltolabs.agent_runtime import (
    CheckpointAccessError,
    CheckpointArchiver,
    CheckpointArchiveStorage,
    CheckpointConflictError,
    CheckpointRecord,
    CheckpointStore,
    EvolveRunRecord,
    EvolveRunStore,
    validate_archive_key,
    validate_checkpoint_id,
    validate_runtime_key,
    validate_safe_identifier,
    validate_tenant_scope,
    verify_archive_sha256,
)

from tidaltolabs.agent_runtime_fastapi._helpers import domain_error_boundary, http_error
from tidaltolabs.agent_runtime_fastapi.evolve_schemas import (
    CheckpointReviewFeedbackItem,
    WorkerCheckpointRegisterBody,
    WorkerRunEventBody,
)

TERMINAL_EVOLVE_STAGES: frozenset[str] = frozenset(
    {"promoted", "rejected", "budget_exceeded", "failed", "cancelled"}
)
_STAGE_ORDER: dict[str, int] = {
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
_REVIEWED_STATUSES: frozenset[str] = frozenset({"approved", "rejected", "canary", "active"})
_ALLOWED_ARCHIVE_SCHEMES: frozenset[str] = frozenset({"file", "s3", "oss", "gs", "cos", "abs", "minio"})
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e%2e|2f|5c|00)", re.IGNORECASE)
_TOKEN_BREAKDOWN_KEYS: frozenset[str] = frozenset(
    {"prompt_tokens", "completion_tokens", "cached_tokens", "reasoning_tokens"}
)


def _as_non_neg_int(value: Any) -> int | None:
    """仅接受非 bool 的非负整数，避免布尔值污染单调统计。"""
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


_TOKEN_BREAKDOWN_FIELD_KEYS: tuple[str, str] = ("tokenBreakdown", "token_breakdown")


def _extract_and_merge_breakdown(breakdown: dict[str, Any], summary: Mapping[str, Any]) -> None:
    """将摘要中的 `tokenBreakdown` 与 `token_breakdown` 按单调 `max` 合入目标映射（规范键优先保留额外元数据）。"""
    for tb_key in _TOKEN_BREAKDOWN_FIELD_KEYS:
        tb_val = summary.get(tb_key)
        if isinstance(tb_val, Mapping):
            _merge_breakdown_mapping(breakdown, tb_val)


def _merge_token_breakdown(
    existing_summary: dict[str, Any] | None,
    incoming_summary: Mapping[str, Any] | None,
    body: WorkerRunEventBody,
) -> dict[str, Any] | None:
    """零 DDL 合并演进运行摘要与 Token 细项至 `eval_summary["token_breakdown"]`。

    - 只要 `existing_summary`、`incoming_summary` 任一为 `Mapping` 或 `body` 含顶层 Token 细项，
      均以既有摘要为基底叠加新摘要，避免局部更新抹除 `baseline` 或已有 `token_breakdown`；
    - 统一识别并单调 `max` 合并 `token_breakdown` / `tokenBreakdown` 与 `body` 顶层四个非 `None` 细项，
      收口写入规范键 `token_breakdown` 并移除双键别名 `tokenBreakdown`；
    - 仅当三者均无任何 token 细项时，不强加 `token_breakdown` 键。
    """
    incoming_fields = (
        ("prompt_tokens", body.prompt_tokens),
        ("completion_tokens", body.completion_tokens),
        ("cached_tokens", body.cached_tokens),
        ("reasoning_tokens", body.reasoning_tokens),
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
        prev_int = _as_non_neg_int(breakdown.get(key))
        breakdown[key] = max(prev_int, val) if prev_int is not None else val

    if breakdown:
        merged.pop("tokenBreakdown", None)
        merged["token_breakdown"] = breakdown
    elif isinstance(merged.get("tokenBreakdown"), Mapping):
        # 移除空的或仅含无效值的驼峰别名键，避免双键共存漂移
        merged.pop("tokenBreakdown", None)
    return merged


def _validate_external_archive_uri(raw_uri: str) -> str:
    """校验 Worker 未上传载荷时直接提交的 `archive_uri`（防路径穿越与非法 scheme）。"""
    if not isinstance(raw_uri, str) or not raw_uri or raw_uri != raw_uri.strip():
        raise CheckpointAccessError(f"非法归档 URI: {raw_uri!r}")
    if "\x00" in raw_uri or "\\" in raw_uri:
        raise CheckpointAccessError(f"归档 URI 包含非法字符: {raw_uri!r}")
    if _ENCODED_TRAVERSAL_RE.search(raw_uri):
        raise CheckpointAccessError(f"归档 URI 包含编码路径穿越片段: {raw_uri!r}")
    parsed = urlsplit(raw_uri)
    if parsed.scheme:
        if parsed.scheme.lower() not in _ALLOWED_ARCHIVE_SCHEMES:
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
    # 无 scheme 时必须为合法相对对象键
    return validate_archive_key(raw_uri)


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _parse_iso_since(raw: str | None) -> datetime | None:
    if not raw or not raw.strip():
        return None
    cleaned = raw.strip()
    if cleaned.endswith(("Z", "z")):
        cleaned = f"{cleaned[:-1]}+00:00"
    parsed = datetime.fromisoformat(cleaned)
    return _as_utc(parsed)


class EvolveWorkerHandlers:
    """封装 Worker 内部上报与回执拉取端点业务逻辑。"""

    def __init__(
        self,
        *,
        checkpoint_store: CheckpointStore,
        evolve_run_store: EvolveRunStore,
        archive_storage: CheckpointArchiveStorage | None = None,
        checkpoint_archiver: CheckpointArchiver | None = None,
        max_upload_bytes: int = 52_428_800,
    ) -> None:
        self.checkpoint_store = checkpoint_store
        self.evolve_run_store = evolve_run_store
        self.archive_storage = archive_storage
        self.checkpoint_archiver = checkpoint_archiver or CheckpointArchiver()
        self.max_upload_bytes = max(1024, int(max_upload_bytes))

    async def ingest_run_event(self, body: WorkerRunEventBody) -> EvolveRunRecord:
        """幂等 Upsert 演进运行阶段事件，并执行终态与单调阶段保护。"""
        async with domain_error_boundary():
            eid = validate_safe_identifier(body.evolve_run_id, field_name="evolve_run_id")
            rk = validate_runtime_key(body.runtime_key)
            ts = validate_tenant_scope(body.tenant_scope)
            now = datetime.now(timezone.utc)
            event_ts = _as_utc(body.event_timestamp) or now
            is_terminal = body.stage in TERMINAL_EVOLVE_STAGES

            existing = await self.evolve_run_store.get_run(eid)
            if existing is None:
                rec = EvolveRunRecord(
                    evolve_run_id=eid,
                    runtime_key=rk,
                    tenant_scope=ts,
                    app_version=body.app_version,
                    app_base_commit=body.app_base_commit,
                    trigger_source=body.trigger_source,
                    stage=body.stage,
                    base_checkpoint_id=body.base_checkpoint_id,
                    result_checkpoint_id=body.result_checkpoint_id,
                    dataset_sha256=body.dataset_sha256,
                    diag_score=body.diag_score,
                    regression_score=body.regression_score,
                    holdout_score=body.holdout_score,
                    tool_error_rate=body.tool_error_rate,
                    avg_steps=body.avg_steps,
                    prompt_chars=body.prompt_chars,
                    overfit_suspected=body.overfit_suspected,
                    eval_summary=_merge_token_breakdown(None, body.eval_summary, body),
                    tokens_used=body.tokens_used,
                    cost_usd=body.cost_usd,
                    error_message=body.error_message,
                    started_at=_as_utc(body.started_at) or event_ts,
                    finished_at=(_as_utc(body.finished_at) or event_ts) if is_terminal else None,
                )
                return await self.evolve_run_store.create_run(rec)

            # 归属校验：禁止跨运行时或跨租户覆盖同一 evolve_run_id
            if existing.runtime_key != rk or existing.tenant_scope != ts:
                raise CheckpointConflictError(
                    f"演进运行 {eid} 归属不匹配，拒绝跨运行时/租户覆盖。",
                    runtime_key=rk,
                )

            # 终态不可变保护：已进入终态后任何后到事件（含其他终态）均幂等返回已有记录
            if existing.stage in TERMINAL_EVOLVE_STAGES:
                return existing

            existing_order = _STAGE_ORDER.get(existing.stage, 0)
            incoming_order = _STAGE_ORDER.get(body.stage, 0)
            next_stage = existing.stage if incoming_order < existing_order else body.stage
            next_finished = existing.finished_at
            if next_stage in TERMINAL_EVOLVE_STAGES:
                next_finished = _as_utc(body.finished_at) or existing.finished_at or event_ts

            updated = existing.model_copy(
                update={
                    "stage": next_stage,
                    "app_version": body.app_version or existing.app_version,
                    "app_base_commit": body.app_base_commit or existing.app_base_commit,
                    "base_checkpoint_id": body.base_checkpoint_id or existing.base_checkpoint_id,
                    "result_checkpoint_id": body.result_checkpoint_id or existing.result_checkpoint_id,
                    "dataset_sha256": body.dataset_sha256 or existing.dataset_sha256,
                    "diag_score": body.diag_score if body.diag_score is not None else existing.diag_score,
                    "regression_score": (
                        body.regression_score if body.regression_score is not None else existing.regression_score
                    ),
                    "holdout_score": body.holdout_score if body.holdout_score is not None else existing.holdout_score,
                    "tool_error_rate": (
                        body.tool_error_rate if body.tool_error_rate is not None else existing.tool_error_rate
                    ),
                    "avg_steps": body.avg_steps if body.avg_steps is not None else existing.avg_steps,
                    "prompt_chars": body.prompt_chars if body.prompt_chars is not None else existing.prompt_chars,
                    "overfit_suspected": (
                        body.overfit_suspected
                        if body.overfit_suspected is not None
                        else existing.overfit_suspected
                    ),
                    "eval_summary": _merge_token_breakdown(
                        existing.eval_summary,
                        body.eval_summary,
                        body,
                    ),
                    "tokens_used": max(existing.tokens_used, body.tokens_used),
                    "cost_usd": max(existing.cost_usd, body.cost_usd),
                    "error_message": body.error_message if body.error_message is not None else existing.error_message,
                    "finished_at": next_finished,
                }
            )
            return await self.evolve_run_store.update_run(updated)

    async def _verify_upload_bytes(self, archive_bytes: bytes, *, expected_sha256: str | None) -> str:
        if len(archive_bytes) > self.max_upload_bytes:
            raise http_error(
                413,
                "ARCHIVE_TOO_LARGE",
                f"归档包体积 {len(archive_bytes)} 字节超过上限 {self.max_upload_bytes} 字节。",
            )

        def _do_verify() -> str:
            with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=True) as tmp:
                tmp.write(archive_bytes)
                tmp.flush()
                res = self.checkpoint_archiver.verify(tmp.name)
                verify_archive_sha256(res.sha256, expected_sha256)
                return res.sha256

        return await asyncio.to_thread(_do_verify)

    async def register_checkpoint(
        self,
        body: WorkerCheckpointRegisterBody,
        *,
        archive_bytes: bytes | None = None,
    ) -> tuple[CheckpointRecord, bool]:
        """校验并幂等注册 Worker 候选 Checkpoint（含可选归档包验包落盘与 409 冲突拦截）。"""
        async with domain_error_boundary():
            rk = validate_runtime_key(body.runtime_key)
            cid = validate_checkpoint_id(body.checkpoint_id)
            ts = validate_tenant_scope(body.tenant_scope)
            if body.parent_id is not None:
                validate_checkpoint_id(body.parent_id)
            if body.evolve_run_id is not None:
                validate_safe_identifier(body.evolve_run_id, field_name="evolve_run_id")

            existing = await self.checkpoint_store.get(rk, cid, tenant_scope=ts)
            if existing is not None:
                if existing.content_sha256 != body.content_sha256:
                    raise CheckpointConflictError(
                        f"Checkpoint {cid} 已存在且 content_sha256 不一致。",
                        runtime_key=rk,
                        checkpoint_id=cid,
                    )
                return existing, False

            upload_payload: bytes | None = archive_bytes
            if upload_payload is None and body.archive_base64:
                # 提前估算 base64 长度防止巨型字符串 DoS
                max_b64_len = ((self.max_upload_bytes + 2) // 3) * 4 + 16
                if len(body.archive_base64) > max_b64_len:
                    raise http_error(413, "ARCHIVE_TOO_LARGE", "archiveBase64 载荷超过允许上限。")
                try:
                    upload_payload = base64.b64decode(body.archive_base64, validate=True)
                except (binascii.Error, ValueError) as exc:
                    raise http_error(400, "INVALID_ARCHIVE_BASE64", "archiveBase64 不是合法 Base64 编码。") from exc

            final_archive_uri = body.archive_uri
            final_archive_sha = body.archive_sha256
            if upload_payload is not None:
                if self.archive_storage is None:
                    raise http_error(
                        501,
                        "ARCHIVE_STORAGE_NOT_CONFIGURED",
                        "当前实例未配置 archive_storage，无法接收上传归档包。",
                    )
                verified_sha = await self._verify_upload_bytes(
                    upload_payload,
                    expected_sha256=body.archive_sha256,
                )
                stored_uri, stored_sha = await self.archive_storage.put_archive(
                    f"{rk}/{cid}.tar.gz",
                    upload_payload,
                    content_type="application/gzip",
                )
                final_archive_uri = stored_uri
                final_archive_sha = verified_sha or stored_sha
            elif final_archive_uri is not None:
                final_archive_uri = _validate_external_archive_uri(final_archive_uri)

            record = CheckpointRecord(
                runtime_key=rk,
                tenant_scope=ts,
                checkpoint_id=cid,
                parent_id=body.parent_id,
                app_version=body.app_version,
                app_base_commit=body.app_base_commit,
                min_code_version=body.min_code_version,
                content_sha256=body.content_sha256,
                status=body.status,
                origin=body.origin,
                evolve_run_id=body.evolve_run_id,
                bundle=dict(body.bundle),
                eval_summary=dict(body.eval_summary) if body.eval_summary is not None else None,
                archive_uri=final_archive_uri,
                archive_sha256=final_archive_sha,
            )
            stored = await self.checkpoint_store.put(record)
            return stored, True

    async def list_reviews(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        since: str | None = None,
        limit: int = 50,
    ) -> list[CheckpointReviewFeedbackItem]:
        """返回已产生人工审阅回执的 Checkpoint 列表供 Worker 轮询同步。"""
        async with domain_error_boundary():
            rk = validate_runtime_key(runtime_key) if runtime_key else None
            ts = validate_tenant_scope(tenant_scope) if tenant_scope else None
            since_dt = _parse_iso_since(since)
            safe_limit = max(1, min(int(limit), 200))
            page_size = 200
            offset = 0
            feedback: list[tuple[datetime, CheckpointReviewFeedbackItem]] = []
            while True:
                batch = await self.checkpoint_store.list_checkpoints(
                    rk,
                    tenant_scope=ts,
                    limit=page_size,
                    offset=offset,
                )
                if not batch:
                    break
                for rec in batch:
                    if rec.status not in _REVIEWED_STATUSES or rec.reviewed_at is None:
                        continue
                    rev_dt = _as_utc(rec.reviewed_at)
                    if rev_dt is None:
                        continue
                    if since_dt is not None and rev_dt < since_dt:
                        continue
                    feedback.append(
                        (
                            rev_dt,
                            CheckpointReviewFeedbackItem(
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


__all__ = ["EvolveWorkerHandlers", "TERMINAL_EVOLVE_STAGES"]
