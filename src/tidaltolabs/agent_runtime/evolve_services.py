"""Web 框架无关的 Checkpoint 管理与 Evolve Worker 领域控制服务（方案 1 A 刀 #3）。

严守 C95：
- 零 pydantic / sqlalchemy / fastapi / agent_evolve 依赖；
- 严守零动态反射；
- 归档验包统一走 `CheckpointArchiver.verify_bytes`（零 `/tmp` 临时文件落盘）；
- 统一收口审批门禁、路由激活状态集合、单调阶段状态机、Token 细项单调合并与审阅回执轮询。
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from tidaltolabs.agent_runtime._evolve_service_helpers import (
    ALLOWED_ARCHIVE_SCHEMES,
    ALLOWED_WORKER_CHECKPOINT_STATUSES,
    EVOLVE_STAGE_ORDER,
    REVIEWED_CHECKPOINT_STATUSES,
    ROUTABLE_CHECKPOINT_STATUSES,
    TERMINAL_EVOLVE_STAGES,
    WORKER_COMPLETION_EVOLVE_STAGES,
    CheckpointReviewResult,
    ReviewFeedbackRecord,
    WorkerCheckpointRegisterInput,
    WorkerRunEventInput,
    annotate_checkpoint_epoch,
    as_utc,
    collect_review_feedback,
    evaluate_routing_epoch,
    find_stale_epoch_checkpoint_ids,
    has_epoch_config,
    merge_evolve_eval_summary,
    parse_iso_since,
    validate_external_archive_uri,
)
from tidaltolabs.agent_runtime.checkpoint_archive import CheckpointArchiver
from tidaltolabs.agent_runtime.checkpoint_archive_storage import (
    CheckpointArchiveStorage,
    LocalFsCheckpointArchiveStorage,
    resolve_archive_bytes_and_verify,
    validate_archive_key,
    verify_archive_sha256,
)
from tidaltolabs.agent_runtime.checkpoint_inspector import (
    DEFAULT_INSPECTION_MAX_BYTES,
    CheckpointDetailResult,
    CheckpointInspectionResult,
    CheckpointInspector,
    VerifiedArchivePayload,
    count_bundle_assets,
    is_checkpoint_gate_failed,
)
from tidaltolabs.agent_runtime.checkpoint_ports import (
    CanaryRoutingRule,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    EvolveRunRecord,
    EvolveRunStore,
    EvolveStage,
    RuntimeRoutingPolicy,
    compute_bundle_sha256,
    validate_checkpoint_id,
    validate_runtime_key,
    validate_safe_identifier,
    validate_tenant_scope,
)
from tidaltolabs.agent_runtime.errors import (
    CheckpointAccessError,
    CheckpointConflictError,
    CheckpointNotFoundError,
    RuntimeErrorBase,
)

logger = logging.getLogger(__name__)


class CheckpointAdminService:
    """存储与 Web 无关的 Checkpoint 管理、审批门禁、路由激活与检视领域服务。"""

    def __init__(
        self,
        *,
        checkpoint_store: CheckpointStore | None = None,
        evolve_run_store: EvolveRunStore | None = None,
        default_runtime_key: str | None = None,
        archive_storage: CheckpointArchiveStorage | None = None,
        archive_base_dir: str | Path | None = None,
        checkpoint_archiver: CheckpointArchiver | None = None,
        leak_markers: Sequence[str] = (),
        inspector: CheckpointInspector | None = None,
        current_app_base_commit: str | None = None,
        current_app_version: str | None = None,
    ) -> None:
        self.checkpoint_store = checkpoint_store
        self.evolve_run_store = evolve_run_store
        self.current_app_base_commit = current_app_base_commit
        self.current_app_version = current_app_version
        self.default_runtime_key = (
            validate_runtime_key(default_runtime_key) if default_runtime_key else None
        )
        if archive_storage is not None:
            self.archive_storage: CheckpointArchiveStorage | None = archive_storage
        elif archive_base_dir is not None:
            self.archive_storage = LocalFsCheckpointArchiveStorage(archive_base_dir)
        else:
            self.archive_storage = None
        self._leak_markers: tuple[str, ...] = tuple(m for m in leak_markers if m)
        self.checkpoint_archiver = checkpoint_archiver or CheckpointArchiver(verdict_markers=self._leak_markers)
        self.inspector = inspector or CheckpointInspector(
            checkpoint_archiver=self.checkpoint_archiver,
            leak_markers=self._leak_markers,
        )

    def _require_checkpoint_store(self) -> CheckpointStore:
        if self.checkpoint_store is None:
            raise RuntimeErrorBase("CHECKPOINTS_DISABLED", "当前实例未挂载 CheckpointStore 端口。", status_code=404)
        return self.checkpoint_store

    def _require_evolve_run_store(self) -> EvolveRunStore:
        if self.evolve_run_store is None:
            raise RuntimeErrorBase("EVOLVE_RUNS_DISABLED", "当前实例未挂载 EvolveRunStore 端口。", status_code=404)
        return self.evolve_run_store

    def resolve_runtime_key(self, runtime_key: str | None, *, required: bool = True) -> str | None:
        """解析并校验运行时标识；缺失时回落 `default_runtime_key` 或抛出 400。"""
        if runtime_key:
            return validate_runtime_key(runtime_key)
        if self.default_runtime_key:
            return self.default_runtime_key
        if required:
            raise RuntimeErrorBase(
                "RUNTIME_KEY_REQUIRED",
                "未配置 default_runtime_key，请显式传入 runtimeKey 参数。",
                status_code=400,
            )
        return None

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
        store = self._require_checkpoint_store()
        rk = validate_runtime_key(runtime_key) if runtime_key else None
        ts = validate_tenant_scope(tenant_scope) if tenant_scope else None
        items = await store.list_checkpoints(
            rk,
            tenant_scope=ts,
            status=status,
            app_version=app_version,
            limit=limit,
            offset=offset,
        )
        try:
            count_fn = store.count_checkpoints
        except AttributeError:
            total = offset + len(items)
            has_more = len(items) >= limit
        else:
            total = await count_fn(
                runtime_key=rk,
                tenant_scope=ts,
                status=status,
                app_version=app_version,
            )
            has_more = (offset + len(items)) < total
        if has_epoch_config(
            current_app_base_commit=self.current_app_base_commit,
            current_app_version=self.current_app_version,
        ):
            items = [
                annotate_checkpoint_epoch(
                    rec,
                    current_app_base_commit=self.current_app_base_commit,
                    current_app_version=self.current_app_version,
                )
                for rec in items
            ]
        return items, total, has_more

    async def get_checkpoint(
        self,
        checkpoint_id: str,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> CheckpointDetailResult:
        """获取单个 Checkpoint 详情及归档可用性摘要。"""
        store = self._require_checkpoint_store()
        cid = validate_checkpoint_id(checkpoint_id)
        rk = self.resolve_runtime_key(runtime_key, required=True)
        assert rk is not None
        ts = validate_tenant_scope(tenant_scope)
        rec = await store.get(rk, cid, tenant_scope=ts)
        if rec is None:
            raise CheckpointNotFoundError(f"Checkpoint {cid} 不存在。", runtime_key=rk, checkpoint_id=cid)
        rec = annotate_checkpoint_epoch(
            rec,
            current_app_base_commit=self.current_app_base_commit,
            current_app_version=self.current_app_version,
        )
        archive_available = False
        if rec.archive_uri and self.archive_storage is not None:
            archive_available = await self.archive_storage.exists(rec.archive_uri)
        surface_count, patch_count = count_bundle_assets(rec.bundle)
        return CheckpointDetailResult(
            record=rec,
            archive_available=archive_available,
            archive_sha256=rec.archive_sha256,
            surface_file_count=surface_count,
            patch_count=patch_count,
        )

    async def inspect_checkpoint(
        self,
        checkpoint_id: str,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
        sections: str | None = None,
        max_bytes: int = DEFAULT_INSPECTION_MAX_BYTES,
    ) -> CheckpointInspectionResult:
        """只读安全检视 Checkpoint 归档与父子声明式差异（纯内存验真，零 `/tmp` 落盘）。"""
        store = self._require_checkpoint_store()
        cid = validate_checkpoint_id(checkpoint_id)
        rk = self.resolve_runtime_key(runtime_key, required=True)
        assert rk is not None
        ts = validate_tenant_scope(tenant_scope)
        rec = await store.get(rk, cid, tenant_scope=ts)
        if rec is None:
            raise CheckpointNotFoundError(f"Checkpoint {cid} 不存在。", runtime_key=rk, checkpoint_id=cid)

        parent_bundle: Mapping[str, Any] | None = None
        if rec.parent_id:
            parent_rec = await store.get(rk, rec.parent_id, tenant_scope=ts)
            if parent_rec is not None:
                parent_bundle = parent_rec.bundle

        return await self.inspector.inspect_record(
            rec,
            parent_bundle=parent_bundle,
            archive_storage=self.archive_storage,
            sections=sections,
            max_bytes=max_bytes,
        )

    async def prepare_archive_download(
        self,
        checkpoint_id: str,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> VerifiedArchivePayload:
        """校验防穿越、TarSlip 与 SHA-256 后返回内存归档下载载荷（零 `/tmp` 落盘）。"""
        store = self._require_checkpoint_store()
        cid = validate_checkpoint_id(checkpoint_id)
        rk = self.resolve_runtime_key(runtime_key, required=True)
        assert rk is not None
        ts = validate_tenant_scope(tenant_scope)
        rec = await store.get(rk, cid, tenant_scope=ts)
        if rec is None:
            raise CheckpointNotFoundError(f"Checkpoint {cid} 不存在。", runtime_key=rk, checkpoint_id=cid)
        if not rec.archive_uri:
            raise RuntimeErrorBase("ARCHIVE_NOT_FOUND", f"Checkpoint {cid} 未关联可下载归档包。", status_code=404)
        if self.archive_storage is None:
            raise RuntimeErrorBase(
                "ARCHIVE_STORAGE_DISABLED",
                "当前实例未配置 archive_storage。",
                status_code=404,
            )

        archive_bytes, _ = await resolve_archive_bytes_and_verify(
            self.archive_storage,
            rec.archive_uri,
            expected_sha256=rec.archive_sha256,
        )
        verified_sha = await self.inspector.verify_archive_bytes(
            archive_bytes,
            expected_sha256=rec.archive_sha256,
        )
        return VerifiedArchivePayload(
            checkpoint_id=cid,
            runtime_key=rk,
            data=archive_bytes,
            sha256=verified_sha,
            size_bytes=len(archive_bytes),
            filename=f"ckpt_{rk}_{cid}.tar.gz",
        )

    async def review_checkpoint(
        self,
        checkpoint_id: str,
        *,
        decision: Literal["approve", "reject"],
        reason: str | None = None,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
        reviewed_by: str | None = None,
        reviewed_by_name: str | None = None,
        target_status: Literal["approved", "canary", "active"] | None = None,
        force_override: bool = False,
        admin_actor: str | None = None,
        admin_display_name: str | None = None,
    ) -> CheckpointReviewResult:
        """提交人工审阅结论（默认 `approve -> approved`；门禁失败强制检查 `force_override + reason`）。"""
        store = self._require_checkpoint_store()
        cid = validate_checkpoint_id(checkpoint_id)
        rk = self.resolve_runtime_key(runtime_key, required=True)
        assert rk is not None
        ts = validate_tenant_scope(tenant_scope)
        if decision == "reject" and not (reason or "").strip():
            raise ValueError("decision 为 'reject' 时必须提供非空 reason。")
        existing = await store.get(rk, cid, tenant_scope=ts)
        if existing is None:
            raise CheckpointNotFoundError(f"Checkpoint {cid} 不存在。", runtime_key=rk, checkpoint_id=cid)

        if decision == "approve":
            if is_checkpoint_gate_failed(existing.eval_summary) and not (
                force_override is True and bool((reason or "").strip())
            ):
                raise RuntimeErrorBase(
                    "CHECKPOINT_GATE_FAILED",
                    "该 Checkpoint 评测门禁未通过（gatePassed=false），禁止直接批准；"
                    "如确需放行请显式设置 forceOverride=true 并填写 reason。",
                    status_code=409,
                )
            next_status: CheckpointStatus = target_status or "approved"
            if next_status not in ROUTABLE_CHECKPOINT_STATUSES:
                raise ValueError(f"非法的目标批准状态: {next_status!r}")
        else:
            next_status = "rejected"

        reviewer = admin_actor.strip() if (admin_actor and admin_actor.strip()) else reviewed_by
        reviewer_name = (
            admin_display_name.strip()
            if (isinstance(admin_display_name, str) and admin_display_name.strip())
            else reviewed_by_name
        )
        updated = await store.update_review(
            rk,
            cid,
            status=next_status,
            review_note=reason,
            reviewed_by=reviewer,
            reviewed_by_name=reviewer_name,
            tenant_scope=ts,
        )
        if updated is None:
            raise CheckpointNotFoundError(f"Checkpoint {cid} 不存在。", runtime_key=rk, checkpoint_id=cid)
        return CheckpointReviewResult(
            checkpoint_id=updated.checkpoint_id,
            status=updated.status,
            decision=decision,
            review_note=updated.review_note,
            reviewed_by=updated.reviewed_by,
            reviewed_by_name=updated.reviewed_by_name,
            reviewed_at=updated.reviewed_at.isoformat() if updated.reviewed_at is not None else None,
        )

    async def get_routing(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> RuntimeRoutingPolicy:
        """读取当前运行时路由与灰度策略（配置世代基准时综合标注 `active` 与全部 `canary`）。"""
        store = self._require_checkpoint_store()
        rk = self.resolve_runtime_key(runtime_key, required=True)
        assert rk is not None
        ts = validate_tenant_scope(tenant_scope)
        policy = await store.get_routing(rk, tenant_scope=ts)
        if policy is None:
            raise RuntimeErrorBase("ROUTING_NOT_FOUND", f"运行时 {rk} 尚未配置路由策略。", status_code=404)
        return await evaluate_routing_epoch(
            store,
            policy,
            current_app_base_commit=self.current_app_base_commit,
            current_app_version=self.current_app_version,
        )

    async def update_routing(
        self,
        *,
        active_checkpoint_id: str,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
        canary_rules: Sequence[CanaryRoutingRule] = (),
        updated_by: str | None = None,
        admin_actor: str | None = None,
        force_override: bool = False,
        reason: str | None = None,
    ) -> RuntimeRoutingPolicy:
        """更新运行时路由与灰度规则（强校验状态与世代兼容；跨世代需 `force_override + reason`）。"""
        if force_override and not (reason or "").strip():
            raise RuntimeErrorBase("REASON_REQUIRED", "forceOverride=true 时必须填写非空 reason。", status_code=422)
        store = self._require_checkpoint_store()
        rk = self.resolve_runtime_key(runtime_key, required=True)
        assert rk is not None
        ts = validate_tenant_scope(tenant_scope)
        cid = validate_checkpoint_id(active_checkpoint_id)
        rec = await store.get(rk, cid, tenant_scope=ts)
        if rec is None:
            raise CheckpointNotFoundError(f"目标 Checkpoint {cid} 不存在。", runtime_key=rk, checkpoint_id=cid)
        if rec.status not in ROUTABLE_CHECKPOINT_STATUSES:
            raise RuntimeErrorBase(
                "CHECKPOINT_NOT_ROUTABLE",
                f"目标 Checkpoint {cid} 当前状态为 {rec.status!r}，仅允许激活 approved/canary/active 状态。",
                status_code=409,
            )
        checked_records: list[CheckpointRecord] = [rec]
        for rule in canary_rules:
            rule_cid = validate_checkpoint_id(rule.checkpoint_id)
            rule_rec = rec if rule_cid == cid else await store.get(rk, rule_cid, tenant_scope=ts)
            if rule_rec is None:
                raise CheckpointNotFoundError(
                    f"灰度目标 Checkpoint {rule_cid} 不存在。",
                    runtime_key=rk,
                    checkpoint_id=rule_cid,
                )
            if rule_rec.status not in ROUTABLE_CHECKPOINT_STATUSES:
                raise RuntimeErrorBase(
                    "CHECKPOINT_NOT_ROUTABLE",
                    f"灰度目标 Checkpoint {rule_cid} 当前状态为 {rule_rec.status!r}，"
                    "仅允许激活 approved/canary/active 状态。",
                    status_code=409,
                )
            checked_records.append(rule_rec)
        stale_ids = find_stale_epoch_checkpoint_ids(
            checked_records,
            current_app_base_commit=self.current_app_base_commit,
            current_app_version=self.current_app_version,
        )
        if stale_ids and not force_override:
            raise CheckpointConflictError(
                f"路由目标 Checkpoint {', '.join(stale_ids)} 与当前应用世代不兼容；"
                "如确需放行请显式设置 forceOverride=true 并填写 reason。",
                runtime_key=rk,
                checkpoint_id=stale_ids[0],
                code="CHECKPOINT_STALE_EPOCH",
                status_code=409,
            )
        actor = admin_actor.strip() if (admin_actor and admin_actor.strip()) else updated_by
        if stale_ids and force_override:
            clean_reason = " ".join((reason or "").split())[:512]
            logger.warning(
                "跨世代强制覆写路由已放行 runtime_key=%s tenant_scope=%s actor=%s stale_ids=%s reason=%r",
                rk,
                ts,
                actor or "unknown",
                ",".join(stale_ids),
                clean_reason,
            )
        policy = RuntimeRoutingPolicy(
            runtime_key=rk,
            tenant_scope=ts,
            active_checkpoint_id=cid,
            canary_rules=list(canary_rules),
            updated_by=actor,
        )
        saved = await store.set_routing(policy)
        if has_epoch_config(
            current_app_base_commit=self.current_app_base_commit,
            current_app_version=self.current_app_version,
        ):
            compatible = not stale_ids
            return saved.model_copy(update={"epoch_compatible": compatible, "stale_epoch": not compatible})
        return saved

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
        store = self._require_evolve_run_store()
        rk = validate_runtime_key(runtime_key) if runtime_key else None
        ts = validate_tenant_scope(tenant_scope) if tenant_scope else None
        items = await store.list_runs(
            runtime_key=rk,
            tenant_scope=ts,
            app_version=app_version,
            stage=stage,
            limit=limit,
            offset=offset,
        )
        try:
            count_fn = store.count_runs
        except AttributeError:
            total = offset + len(items)
            has_more = len(items) >= limit
        else:
            total = await count_fn(
                runtime_key=rk,
                tenant_scope=ts,
                app_version=app_version,
                stage=stage,
            )
            has_more = (offset + len(items)) < total
        return items, total, has_more


class EvolveWorkerService:
    """存储与 Web 无关的 Worker 演进上报、候选注册与审阅回执轮询服务。"""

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

    async def ingest_run_event(self, event: WorkerRunEventInput) -> EvolveRunRecord:
        """幂等 Upsert 演进运行阶段事件（归属隔离、终态不可变、阶段单调、Token 单调 `max`）。"""
        eid = validate_safe_identifier(event.evolve_run_id, field_name="evolve_run_id")
        rk = validate_runtime_key(event.runtime_key)
        ts = validate_tenant_scope(event.tenant_scope)
        now = datetime.now(timezone.utc)
        event_ts = as_utc(event.event_timestamp) or now
        is_worker_completed = event.stage in WORKER_COMPLETION_EVOLVE_STAGES

        existing = await self.evolve_run_store.get_run(eid)
        if existing is None:
            rec = EvolveRunRecord(
                evolve_run_id=eid,
                runtime_key=rk,
                tenant_scope=ts,
                app_version=event.app_version,
                app_base_commit=event.app_base_commit,
                trigger_source=event.trigger_source,
                stage=event.stage,
                base_checkpoint_id=event.base_checkpoint_id,
                result_checkpoint_id=event.result_checkpoint_id,
                dataset_sha256=event.dataset_sha256,
                diag_score=event.diag_score,
                regression_score=event.regression_score,
                holdout_score=event.holdout_score,
                tool_error_rate=event.tool_error_rate,
                avg_steps=event.avg_steps,
                prompt_chars=event.prompt_chars,
                overfit_suspected=event.overfit_suspected,
                eval_summary=merge_evolve_eval_summary(
                    None,
                    event.eval_summary,
                    prompt_tokens=event.prompt_tokens,
                    completion_tokens=event.completion_tokens,
                    cached_tokens=event.cached_tokens,
                    reasoning_tokens=event.reasoning_tokens,
                ),
                tokens_used=event.tokens_used,
                cost_usd=event.cost_usd,
                error_message=event.error_message,
                started_at=as_utc(event.started_at) or event_ts,
                finished_at=(as_utc(event.finished_at) or event_ts) if is_worker_completed else None,
            )
            return await self.evolve_run_store.create_run(rec)

        if existing.runtime_key != rk or existing.tenant_scope != ts:
            raise CheckpointConflictError(
                f"演进运行 {eid} 归属不匹配，拒绝跨运行时/租户覆盖。",
                runtime_key=rk,
            )

        if existing.stage in TERMINAL_EVOLVE_STAGES:
            return existing

        existing_order = EVOLVE_STAGE_ORDER.get(existing.stage, 0)
        incoming_order = EVOLVE_STAGE_ORDER.get(event.stage, 0)
        next_stage = existing.stage if incoming_order < existing_order else event.stage
        next_finished = existing.finished_at
        if (
            next_stage in WORKER_COMPLETION_EVOLVE_STAGES
            and existing.finished_at is None
            and event.stage in WORKER_COMPLETION_EVOLVE_STAGES
        ):
            # 仅在入站事件本身为完成阶段且原记录尚无 finished_at 时补齐，防止乱序旧阶段回填早于 started_at 的时间戳
            next_finished = as_utc(event.finished_at) or event_ts

        updated = existing.model_copy(
            update={
                "stage": next_stage,
                "app_version": event.app_version or existing.app_version,
                "app_base_commit": event.app_base_commit or existing.app_base_commit,
                "base_checkpoint_id": event.base_checkpoint_id or existing.base_checkpoint_id,
                "result_checkpoint_id": event.result_checkpoint_id or existing.result_checkpoint_id,
                "dataset_sha256": event.dataset_sha256 or existing.dataset_sha256,
                "diag_score": event.diag_score if event.diag_score is not None else existing.diag_score,
                "regression_score": (
                    event.regression_score if event.regression_score is not None else existing.regression_score
                ),
                "holdout_score": event.holdout_score if event.holdout_score is not None else existing.holdout_score,
                "tool_error_rate": (
                    event.tool_error_rate if event.tool_error_rate is not None else existing.tool_error_rate
                ),
                "avg_steps": event.avg_steps if event.avg_steps is not None else existing.avg_steps,
                "prompt_chars": event.prompt_chars if event.prompt_chars is not None else existing.prompt_chars,
                "overfit_suspected": (
                    event.overfit_suspected if event.overfit_suspected is not None else existing.overfit_suspected
                ),
                "eval_summary": merge_evolve_eval_summary(
                    existing.eval_summary,
                    event.eval_summary,
                    prompt_tokens=event.prompt_tokens,
                    completion_tokens=event.completion_tokens,
                    cached_tokens=event.cached_tokens,
                    reasoning_tokens=event.reasoning_tokens,
                ),
                "tokens_used": max(existing.tokens_used, event.tokens_used),
                "cost_usd": max(existing.cost_usd, event.cost_usd),
                "error_message": event.error_message if event.error_message is not None else existing.error_message,
                "finished_at": next_finished,
            }
        )
        return await self.evolve_run_store.update_run(updated)

    def _verify_upload_bytes_sync(self, archive_bytes: bytes, *, expected_sha256: str | None) -> str:
        res = self.checkpoint_archiver.verify_bytes(archive_bytes)
        verify_archive_sha256(res.sha256, expected_sha256)
        return res.sha256

    async def verify_upload_bytes(self, archive_bytes: bytes, *, expected_sha256: str | None = None) -> str:
        """在纯内存中校验 Worker 上传归档包的体积上限、安全规则与 SHA-256（零 `/tmp` 落盘）。"""
        if len(archive_bytes) > self.max_upload_bytes:
            raise RuntimeErrorBase(
                "ARCHIVE_TOO_LARGE",
                f"归档包体积 {len(archive_bytes)} 字节超过上限 {self.max_upload_bytes} 字节。",
                status_code=413,
            )
        return await asyncio.to_thread(
            self._verify_upload_bytes_sync,
            archive_bytes,
            expected_sha256=expected_sha256,
        )

    async def register_checkpoint(
        self,
        req: WorkerCheckpointRegisterInput,
        *,
        archive_bytes: bytes | None = None,
    ) -> tuple[CheckpointRecord, bool]:
        """校验并幂等注册 Worker 候选 Checkpoint（禁直写 approved/active，零 `/tmp` 落盘）。"""
        rk = validate_runtime_key(req.runtime_key)
        cid = validate_checkpoint_id(req.checkpoint_id)
        ts = validate_tenant_scope(req.tenant_scope)
        if req.status not in ALLOWED_WORKER_CHECKPOINT_STATUSES:
            raise CheckpointAccessError(
                f"Worker 仅允许注册 draft / eval_passed 状态，禁止直接写入 {req.status!r}。",
                runtime_key=rk,
                checkpoint_id=cid,
            )
        if req.parent_id is not None:
            validate_checkpoint_id(req.parent_id)
        if req.evolve_run_id is not None:
            validate_safe_identifier(req.evolve_run_id, field_name="evolve_run_id")

        expected_sha = compute_bundle_sha256(req.bundle)
        norm_sha = req.content_sha256.strip().lower()
        if norm_sha != expected_sha:
            raise ValueError("content_sha256 与 bundle 规范化 SHA-256 摘要不一致。")

        existing = await self.checkpoint_store.get(rk, cid, tenant_scope=ts)
        if existing is not None:
            if existing.content_sha256 != norm_sha:
                raise CheckpointConflictError(
                    f"Checkpoint {cid} 已存在且 content_sha256 不一致。",
                    runtime_key=rk,
                    checkpoint_id=cid,
                )
            return existing, False

        upload_payload: bytes | None = archive_bytes
        if upload_payload is None and req.archive_base64:
            max_b64_len = ((self.max_upload_bytes + 2) // 3) * 4 + 16
            if len(req.archive_base64) > max_b64_len:
                raise RuntimeErrorBase("ARCHIVE_TOO_LARGE", "archiveBase64 载荷超过允许上限。", status_code=413)
            try:
                upload_payload = base64.b64decode(req.archive_base64, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise RuntimeErrorBase(
                    "INVALID_ARCHIVE_BASE64",
                    "archiveBase64 不是合法 Base64 编码。",
                    status_code=400,
                ) from exc

        final_archive_uri = req.archive_uri
        final_archive_sha = req.archive_sha256
        if upload_payload is not None:
            if self.archive_storage is None:
                raise RuntimeErrorBase(
                    "ARCHIVE_STORAGE_NOT_CONFIGURED",
                    "当前实例未配置 archive_storage，无法接收上传归档包。",
                    status_code=501,
                )
            verified_sha = await self.verify_upload_bytes(
                upload_payload,
                expected_sha256=req.archive_sha256,
            )
            # 归档键强制纳入 tenant_scope，隔离不同租户（存量记录仍按已保存 archive_uri 读取）
            for seg_name, seg_val in (("runtime_key", rk), ("tenant_scope", ts), ("checkpoint_id", cid)):
                if "/" in seg_val or "\\" in seg_val or ".." in seg_val or "\x00" in seg_val or seg_val in (".", ".."):
                    raise CheckpointAccessError(f"{seg_name} 包含非法归档路径字符: {seg_val!r}")
            archive_key = validate_archive_key(f"{rk}/{ts}/{cid}.tar.gz")
            stored_uri, stored_sha = await self.archive_storage.put_archive(
                archive_key,
                upload_payload,
                content_type="application/gzip",
            )
            final_archive_uri = stored_uri
            final_archive_sha = verified_sha or stored_sha
        elif final_archive_uri is not None:
            final_archive_uri = validate_external_archive_uri(final_archive_uri)

        record = CheckpointRecord(
            runtime_key=rk,
            tenant_scope=ts,
            checkpoint_id=cid,
            parent_id=req.parent_id,
            app_version=req.app_version,
            app_base_commit=req.app_base_commit,
            min_code_version=req.min_code_version,
            content_sha256=norm_sha,
            status=req.status,
            origin=req.origin,
            evolve_run_id=req.evolve_run_id,
            bundle=dict(req.bundle),
            eval_summary=dict(req.eval_summary) if req.eval_summary is not None else None,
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
    ) -> list[ReviewFeedbackRecord]:
        """翻页扫描并返回已产生人工审阅回执的 Checkpoint 列表（防大量 draft 淹没）。"""
        rk = validate_runtime_key(runtime_key) if runtime_key else None
        ts = validate_tenant_scope(tenant_scope) if tenant_scope else None
        return await collect_review_feedback(
            self.checkpoint_store,
            runtime_key=rk,
            tenant_scope=ts,
            since=since,
            limit=limit,
        )


__all__ = [
    "ALLOWED_ARCHIVE_SCHEMES",
    "CheckpointAdminService",
    "CheckpointReviewResult",
    "EVOLVE_STAGE_ORDER",
    "EvolveWorkerService",
    "REVIEWED_CHECKPOINT_STATUSES",
    "ROUTABLE_CHECKPOINT_STATUSES",
    "ReviewFeedbackRecord",
    "TERMINAL_EVOLVE_STAGES",
    "WORKER_COMPLETION_EVOLVE_STAGES",
    "WorkerCheckpointRegisterInput",
    "WorkerRunEventInput",
    "merge_evolve_eval_summary",
    "parse_iso_since",
    "validate_external_archive_uri",
]
