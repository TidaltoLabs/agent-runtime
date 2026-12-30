"""Harness² Worker 内部上报与回执拉取薄委托处理器（核心逻辑已下沉至主包 `EvolveWorkerService`）。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from tidaltolabs.agent_runtime import (
    TERMINAL_EVOLVE_STAGES,
    CheckpointArchiver,
    CheckpointArchiveStorage,
    CheckpointRecord,
    CheckpointStore,
    EvolveRunRecord,
    EvolveRunStore,
    EvolveWorkerService,
    WorkerCheckpointRegisterInput,
    WorkerRunEventInput,
    merge_evolve_eval_summary,
)
from tidaltolabs.agent_runtime import (
    parse_iso_since as _parse_iso_since,
)
from tidaltolabs.agent_runtime import (
    validate_external_archive_uri as _validate_external_archive_uri,
)

from tidaltolabs.agent_runtime_fastapi._helpers import domain_error_boundary
from tidaltolabs.agent_runtime_fastapi.evolve_schemas import (
    CheckpointReviewFeedbackItem,
    WorkerCheckpointRegisterBody,
    WorkerRunEventBody,
)


def _merge_token_breakdown(
    existing_summary: dict[str, Any] | None,
    incoming_summary: Mapping[str, Any] | None,
    body: WorkerRunEventBody,
) -> dict[str, Any] | None:
    """兼容旧单测与外部直接引用的 Token 细项合并薄封装（委托主包 `merge_evolve_eval_summary`）。"""
    return merge_evolve_eval_summary(
        existing_summary,
        incoming_summary,
        prompt_tokens=body.prompt_tokens,
        completion_tokens=body.completion_tokens,
        cached_tokens=body.cached_tokens,
        reasoning_tokens=body.reasoning_tokens,
    )


class EvolveWorkerHandlers:
    """封装 Worker 内部上报与回执拉取端点业务逻辑（薄委托主包 `EvolveWorkerService`）。"""

    def __init__(
        self,
        *,
        checkpoint_store: CheckpointStore,
        evolve_run_store: EvolveRunStore,
        archive_storage: CheckpointArchiveStorage | None = None,
        checkpoint_archiver: CheckpointArchiver | None = None,
        max_upload_bytes: int = 52_428_800,
        service: EvolveWorkerService | None = None,
    ) -> None:
        self.service = service or EvolveWorkerService(
            checkpoint_store=checkpoint_store,
            evolve_run_store=evolve_run_store,
            archive_storage=archive_storage,
            checkpoint_archiver=checkpoint_archiver,
            max_upload_bytes=max_upload_bytes,
        )
        self.checkpoint_store = self.service.checkpoint_store
        self.evolve_run_store = self.service.evolve_run_store
        self.archive_storage = self.service.archive_storage
        self.checkpoint_archiver = self.service.checkpoint_archiver
        self.max_upload_bytes = self.service.max_upload_bytes

    async def ingest_run_event(self, body: WorkerRunEventBody) -> EvolveRunRecord:
        """幂等 Upsert 演进运行阶段事件，并执行终态与单调阶段保护。"""
        async with domain_error_boundary():
            return await self.service.ingest_run_event(
                WorkerRunEventInput(
                    evolve_run_id=body.evolve_run_id,
                    runtime_key=body.runtime_key,
                    tenant_scope=body.tenant_scope,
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
                    eval_summary=body.eval_summary,
                    tokens_used=body.tokens_used,
                    prompt_tokens=body.prompt_tokens,
                    completion_tokens=body.completion_tokens,
                    cached_tokens=body.cached_tokens,
                    reasoning_tokens=body.reasoning_tokens,
                    cost_usd=body.cost_usd,
                    error_message=body.error_message,
                    started_at=body.started_at,
                    finished_at=body.finished_at,
                    event_timestamp=body.event_timestamp,
                )
            )

    async def register_checkpoint(
        self,
        body: WorkerCheckpointRegisterBody,
        *,
        archive_bytes: bytes | None = None,
    ) -> tuple[CheckpointRecord, bool]:
        """校验并幂等注册 Worker 候选 Checkpoint（纯内存验包，零 `/tmp` 落盘）。"""
        async with domain_error_boundary():
            return await self.service.register_checkpoint(
                WorkerCheckpointRegisterInput(
                    runtime_key=body.runtime_key,
                    checkpoint_id=body.checkpoint_id,
                    tenant_scope=body.tenant_scope,
                    app_version=body.app_version,
                    app_base_commit=body.app_base_commit,
                    min_code_version=body.min_code_version,
                    parent_id=body.parent_id,
                    origin=body.origin,
                    evolve_run_id=body.evolve_run_id,
                    bundle=body.bundle,
                    content_sha256=body.content_sha256,
                    eval_summary=body.eval_summary,
                    archive_uri=body.archive_uri,
                    archive_sha256=body.archive_sha256,
                    archive_base64=body.archive_base64,
                    status=body.status,
                ),
                archive_bytes=archive_bytes,
            )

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
            items = await self.service.list_reviews(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                since=since,
                limit=limit,
            )
            return [
                CheckpointReviewFeedbackItem(
                    runtime_key=item.runtime_key,
                    tenant_scope=item.tenant_scope,
                    checkpoint_id=item.checkpoint_id,
                    status=item.status,
                    review_note=item.review_note,
                    reviewed_by=item.reviewed_by,
                    reviewed_by_name=item.reviewed_by_name,
                    reviewed_at=item.reviewed_at,
                )
                for item in items
            ]


__all__ = [
    "EvolveWorkerHandlers",
    "TERMINAL_EVOLVE_STAGES",
    "_merge_token_breakdown",
    "_parse_iso_since",
    "_validate_external_archive_uri",
]
