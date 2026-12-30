"""独立于 `TurnLifecycleCoordinator` 的 Checkpoint 与 Evolve 管理端薄委托适配器。

核心门禁、归档纯内存验真、检视差异与路由激活校验已统一收口至主包 `CheckpointAdminService`。
"""

from __future__ import annotations

import inspect
from collections.abc import AsyncIterator, Callable, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi.responses import StreamingResponse
from tidaltolabs.agent_runtime import (
    ROUTABLE_CHECKPOINT_STATUSES,
    CheckpointAdminService,
    CheckpointArchiver,
    CheckpointArchiveStorage,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    EvolveRunRecord,
    EvolveRunStore,
    EvolveStage,
    JobDispatcherPort,
    JobDispatchSpec,
    RuntimeRoutingPolicy,
    validate_tenant_scope,
)

from tidaltolabs.agent_runtime_fastapi._evolve_inspection_helpers import (
    _ALL_SECTIONS,
    _SECTION_ALIASES,
    DEFAULT_INSPECTION_MAX_BYTES,
    HARD_INSPECTION_MAX_BYTES,
    _build_surface_diff,
    _consume_json_budget,
    _count_bundle_assets,
    _extract_bundle_surface_map,
    _gate_failed,
    _parse_sections,
    _scan_leak_markers,
    _truncate_text,
)
from tidaltolabs.agent_runtime_fastapi._helpers import domain_error_boundary, http_error
from tidaltolabs.agent_runtime_fastapi.evolve_schemas import (
    CancelEvolveRunResponse,
    CheckpointDetailResponse,
    CheckpointInspectionResponse,
    CheckpointReviewBody,
    CheckpointReviewResponse,
    TriggerEvolveRunBody,
    UpdateRoutingBody,
)

_ROUTABLE_CHECKPOINT_STATUSES = ROUTABLE_CHECKPOINT_STATUSES


class EvolveAdminHandlers:
    """独立可挂载的 Checkpoint / 路由 / 演进任务管理处理器（薄委托主包 `CheckpointAdminService`）。"""

    def __init__(
        self,
        *,
        checkpoint_store: CheckpointStore | None = None,
        evolve_run_store: EvolveRunStore | None = None,
        default_runtime_key: str | None = None,
        archive_storage: CheckpointArchiveStorage | None = None,
        archive_base_dir: str | Path | None = None,
        checkpoint_archiver: CheckpointArchiver | None = None,
        trigger_evolve_run: Callable[..., Any] | None = None,
        cancel_evolve_run: Callable[..., Any] | None = None,
        job_dispatcher: JobDispatcherPort | None = None,
        current_app_base_commit: str | None = None,
        current_app_version: str | None = None,
        leak_markers: tuple[str, ...] = (),
        service: CheckpointAdminService | None = None,
    ) -> None:
        self.service = service or CheckpointAdminService(
            checkpoint_store=checkpoint_store,
            evolve_run_store=evolve_run_store,
            default_runtime_key=default_runtime_key,
            archive_storage=archive_storage,
            archive_base_dir=archive_base_dir,
            checkpoint_archiver=checkpoint_archiver,
            leak_markers=leak_markers,
            current_app_base_commit=current_app_base_commit,
            current_app_version=current_app_version,
        )
        self.checkpoint_store = self.service.checkpoint_store
        self.evolve_run_store = self.service.evolve_run_store
        self.default_runtime_key = self.service.default_runtime_key
        self.archive_storage = self.service.archive_storage
        self.checkpoint_archiver = self.service.checkpoint_archiver
        self._trigger_evolve_run = trigger_evolve_run
        self._cancel_evolve_run = cancel_evolve_run
        self._job_dispatcher = job_dispatcher
        self._leak_markers = self.service.inspector.leak_markers

    async def list_checkpoints_page(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[CheckpointRecord], int, bool]:
        """分页列出 Checkpoint 版本并下推过滤至存储层，返回 `(items, total, has_more)`。"""
        async with domain_error_boundary():
            return await self.service.list_checkpoints_page(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                status=status,
                app_version=app_version,
                limit=limit,
                offset=offset,
            )

    async def list_checkpoints(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CheckpointRecord]:
        items, _, _ = await self.list_checkpoints_page(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            status=status,
            app_version=app_version,
            limit=limit,
            offset=offset,
        )
        return items

    async def get_checkpoint(
        self,
        checkpoint_id: str,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> CheckpointDetailResponse:
        """获取单个 Checkpoint 详情及归档可用性摘要。"""
        async with domain_error_boundary():
            res = await self.service.get_checkpoint(
                checkpoint_id,
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
            )
            return CheckpointDetailResponse(
                record=res.record,
                archive_available=res.archive_available,
                archive_sha256=res.archive_sha256,
                surface_file_count=res.surface_file_count,
                patch_count=res.patch_count,
                epoch_compatible=res.record.epoch_compatible,
                stale_epoch=res.record.stale_epoch,
            )

    async def get_checkpoint_inspection(
        self,
        checkpoint_id: str,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
        sections: str | None = None,
        max_bytes: int = DEFAULT_INSPECTION_MAX_BYTES,
    ) -> CheckpointInspectionResponse:
        """只读安全检视 Checkpoint 归档与声明式差异（零 `/tmp` 落盘）。"""
        async with domain_error_boundary():
            res = await self.service.inspect_checkpoint(
                checkpoint_id,
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                sections=sections,
                max_bytes=max_bytes,
            )
            return CheckpointInspectionResponse(
                checkpoint_id=res.checkpoint_id,
                runtime_key=res.runtime_key,
                manifest=res.manifest,
                eval_report=res.eval_report,
                evidence_markdown=res.evidence_markdown,
                patches=res.patches,
                surface_files=res.surface_files,
                surface_diff=res.surface_diff,
                truncated=res.truncated,
                truncation_reasons=res.truncation_reasons,
                integrity_sha256=res.integrity_sha256,
            )

    async def download_checkpoint_archive(
        self,
        checkpoint_id: str,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> StreamingResponse:
        """校验防穿越、TarSlip 与 SHA-256 后流式下载确定性 `.tar.gz` 归档包（零 `/tmp` 落盘）。"""
        async with domain_error_boundary():
            payload = await self.service.prepare_archive_download(
                checkpoint_id,
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
            )
            encoded_name = quote(payload.filename, safe="")

            async def _iter_archive() -> AsyncIterator[bytes]:
                for start in range(0, len(payload.data), 65536):
                    yield payload.data[start : start + 65536]

            return StreamingResponse(
                _iter_archive(),
                media_type="application/gzip",
                headers={
                    "Content-Disposition": f"attachment; filename*=UTF-8''{encoded_name}",
                    "X-Content-Type-Options": "nosniff",
                    "X-Checkpoint-Sha256": payload.sha256,
                    "Content-Length": str(payload.size_bytes),
                },
            )

    async def review_checkpoint(
        self,
        checkpoint_id: str,
        body: CheckpointReviewBody,
        *,
        admin_actor: str | None = None,
        admin_display_name: str | None = None,
    ) -> CheckpointReviewResponse:
        """提交 Checkpoint 人工审阅结论（默认 `approve -> approved`，门禁失败需 `forceOverride + reason`）。"""
        async with domain_error_boundary():
            res = await self.service.review_checkpoint(
                checkpoint_id,
                decision=body.decision,
                reason=body.reason,
                runtime_key=body.runtime_key,
                tenant_scope=body.tenant_scope,
                reviewed_by=body.reviewed_by,
                reviewed_by_name=body.reviewed_by_name,
                target_status=body.target_status,
                force_override=body.force_override,
                admin_actor=admin_actor,
                admin_display_name=admin_display_name,
            )
            return CheckpointReviewResponse(
                checkpoint_id=res.checkpoint_id,
                status=res.status,
                decision=res.decision,
                review_note=res.review_note,
                reviewed_by=res.reviewed_by,
                reviewed_by_name=res.reviewed_by_name,
                reviewed_at=res.reviewed_at,
            )

    async def get_routing(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> RuntimeRoutingPolicy:
        """读取当前运行时路由与灰度策略。"""
        async with domain_error_boundary():
            return await self.service.get_routing(runtime_key=runtime_key, tenant_scope=tenant_scope)

    async def update_routing(
        self,
        body: UpdateRoutingBody,
        *,
        admin_actor: str | None = None,
    ) -> RuntimeRoutingPolicy:
        """更新运行时 `active_checkpoint_id` 与灰度规则。"""
        async with domain_error_boundary():
            return await self.service.update_routing(
                active_checkpoint_id=body.active_checkpoint_id,
                runtime_key=body.runtime_key,
                tenant_scope=body.tenant_scope,
                canary_rules=body.canary_rules,
                updated_by=body.updated_by,
                admin_actor=admin_actor,
                force_override=body.force_override,
                reason=body.reason,
            )

    async def list_evolve_runs_page(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[EvolveRunRecord], int, bool]:
        """分页查询 Harness² 演进运行账本并返回 `(items, total, has_more)`。"""
        async with domain_error_boundary():
            return await self.service.list_evolve_runs_page(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                app_version=app_version,
                stage=stage,
                limit=limit,
                offset=offset,
            )

    async def list_evolve_runs(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[EvolveRunRecord]:
        items, _, _ = await self.list_evolve_runs_page(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            app_version=app_version,
            stage=stage,
            limit=limit,
            offset=offset,
        )
        return items

    async def trigger_evolve_run(
        self,
        body: TriggerEvolveRunBody,
        *,
        admin_actor: str | None = None,
    ) -> Any:
        """触发一次 Harness² 演进任务（优先显式回调，其次委托 `job_dispatcher`，均未注入返 501）。"""
        async with domain_error_boundary():
            if self._trigger_evolve_run is None and self._job_dispatcher is None:
                raise http_error(501, "EVOLVE_TRIGGER_NOT_CONFIGURED", "当前实例未注入 trigger_evolve_run 回调。")
            rk = self.service.resolve_runtime_key(body.runtime_key, required=True)
            assert rk is not None
            ts = validate_tenant_scope(body.tenant_scope)
            if self._trigger_evolve_run is not None:
                norm_body = body.model_copy(update={"runtime_key": rk, "tenant_scope": ts})
                res = self._trigger_evolve_run(norm_body, admin_actor=admin_actor)
                return await res if inspect.isawaitable(res) else res
            assert self._job_dispatcher is not None
            ref = await self._job_dispatcher.dispatch(
                JobDispatchSpec(
                    runtime_key=rk,
                    tenant_scope=ts,
                    app_version=body.app_version,
                    base_checkpoint_id=body.base_checkpoint_id,
                    trigger_source=body.trigger_source,
                    reason=body.reason,
                    requested_by=admin_actor,
                    options=dict(body.options),
                )
            )
            return ref.to_payload()

    async def cancel_evolve_run(
        self,
        evolve_run_id: str,
        *,
        admin_actor: str | None = None,
        reason: str | None = None,
    ) -> CancelEvolveRunResponse:
        """取消一次正在运行的演进任务（优先显式回调，其次委托 `job_dispatcher`，均未注入返 501）。"""
        async with domain_error_boundary():
            if self._cancel_evolve_run is None and self._job_dispatcher is None:
                raise http_error(501, "EVOLVE_CANCEL_NOT_CONFIGURED", "当前实例未注入 cancel_evolve_run 回调。")
            if self._cancel_evolve_run is not None:
                res = self._cancel_evolve_run(evolve_run_id, admin_actor=admin_actor)
                out = await res if inspect.isawaitable(res) else res
                if isinstance(out, CancelEvolveRunResponse):
                    return out
                if isinstance(out, bool):
                    return CancelEvolveRunResponse(evolve_run_id=evolve_run_id, cancelled=out)
                if isinstance(out, Mapping):
                    return CancelEvolveRunResponse.model_validate(dict(out))
                return CancelEvolveRunResponse(evolve_run_id=evolve_run_id, cancelled=bool(out))
            assert self._job_dispatcher is not None
            cancelled = await self._job_dispatcher.cancel(evolve_run_id, reason=reason)
            return CancelEvolveRunResponse(evolve_run_id=evolve_run_id, cancelled=bool(cancelled))


__all__ = [
    "DEFAULT_INSPECTION_MAX_BYTES",
    "EvolveAdminHandlers",
    "HARD_INSPECTION_MAX_BYTES",
    "_ALL_SECTIONS",
    "_SECTION_ALIASES",
    "_build_surface_diff",
    "_consume_json_budget",
    "_count_bundle_assets",
    "_extract_bundle_surface_map",
    "_gate_failed",
    "_parse_sections",
    "_scan_leak_markers",
    "_truncate_text",
]
