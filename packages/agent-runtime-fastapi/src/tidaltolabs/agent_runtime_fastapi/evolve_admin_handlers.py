"""独立于 `TurnLifecycleCoordinator` 的 Checkpoint 与 Evolve 管理端业务处理器。"""

from __future__ import annotations

import asyncio
import difflib
import gzip
import inspect
import io
import json
import tarfile
import tempfile
from collections.abc import AsyncIterator, Callable, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi.responses import StreamingResponse
from tidaltolabs.agent_runtime import (
    CheckpointArchiveError,
    CheckpointArchiver,
    CheckpointArchiveStorage,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    EvolveRunRecord,
    EvolveRunStore,
    EvolveStage,
    LocalFsCheckpointArchiveStorage,
    RuntimeRoutingPolicy,
    resolve_archive_bytes_and_verify,
    validate_checkpoint_id,
    validate_runtime_key,
    validate_tenant_scope,
    verify_archive_sha256,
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

DEFAULT_INSPECTION_MAX_BYTES = 524_288
HARD_INSPECTION_MAX_BYTES = 2_097_152
_ALL_SECTIONS = frozenset({"manifest", "evidence", "eval_report", "patches", "surface_diff"})
_SECTION_ALIASES: dict[str, str] = {
    "manifest": "manifest",
    "evidence": "evidence",
    "eval_report": "eval_report",
    "evalreport": "eval_report",
    "patches": "patches",
    "surface_diff": "surface_diff",
    "surfacediff": "surface_diff",
    "surface": "surface_diff",
}


def _parse_sections(raw: str | None) -> set[str]:
    if not raw or not raw.strip():
        return set(_ALL_SECTIONS)
    selected: set[str] = set()
    for part in raw.split(","):
        norm = _SECTION_ALIASES.get(part.strip().lower())
        if norm is not None:
            selected.add(norm)
    return selected or set(_ALL_SECTIONS)


def _extract_bundle_surface_map(bundle: Mapping[str, Any]) -> dict[str, str]:
    """从声明式 bundle 提取纯文本表面文件映射用于差异预览。"""
    out: dict[str, str] = {}
    for key in ("system_prompts", "systemPrompts", "prompts", "surface"):
        raw = bundle.get(key)
        if isinstance(raw, Mapping):
            for k, v in sorted(raw.items()):
                if isinstance(v, str):
                    out[f"{key}/{k}"] = v
                elif isinstance(v, (dict, list, int, float, bool)):
                    out[f"{key}/{k}"] = json.dumps(v, ensure_ascii=False, sort_keys=True, indent=2)
    return out


def _count_bundle_assets(bundle: Mapping[str, Any]) -> tuple[int, int]:
    surface_count = len(_extract_bundle_surface_map(bundle))
    raw_patches = bundle.get("patches")
    patch_count = len(raw_patches) if isinstance(raw_patches, (list, dict)) else 0
    return surface_count, patch_count


def _build_surface_diff(
    cur_bundle: Mapping[str, Any],
    parent_bundle: Mapping[str, Any] | None,
) -> dict[str, Any]:
    cur_map = _extract_bundle_surface_map(cur_bundle)
    if parent_bundle is None:
        return {
            "hasParent": False,
            "added": sorted(cur_map.keys()),
            "removed": [],
            "changed": [],
            "unifiedDiff": "",
        }
    par_map = _extract_bundle_surface_map(parent_bundle)
    added = sorted(set(cur_map) - set(par_map))
    removed = sorted(set(par_map) - set(cur_map))
    changed = sorted(k for k in set(cur_map) & set(par_map) if cur_map[k] != par_map[k])
    diff_chunks: list[str] = []
    for k in added + removed + changed:
        old_lines = par_map.get(k, "").splitlines()
        new_lines = cur_map.get(k, "").splitlines()
        diff_lines = list(
            difflib.unified_diff(
                old_lines,
                new_lines,
                fromfile=f"parent/{k}",
                tofile=f"current/{k}",
                lineterm="",
            )
        )
        if diff_lines:
            diff_chunks.append("\n".join(diff_lines))
    return {
        "hasParent": True,
        "added": added,
        "removed": removed,
        "changed": changed,
        "unifiedDiff": "\n\n".join(diff_chunks),
    }


def _gate_failed(eval_summary: Mapping[str, Any] | None) -> bool:
    if not isinstance(eval_summary, Mapping):
        return False
    if eval_summary.get("gatePassed") is False or eval_summary.get("gate_passed") is False:
        return True
    for key in ("gate_verdict", "gateVerdict"):
        verdict = eval_summary.get(key)
        if isinstance(verdict, Mapping) and verdict.get("passed") is False:
            return True
    return False


_ROUTABLE_CHECKPOINT_STATUSES: frozenset[str] = frozenset({"approved", "canary", "active"})


def _scan_leak_markers(text: str, markers: tuple[str, ...], *, label: str) -> None:
    if not markers:
        return
    lower_text = text.lower()
    for marker in markers:
        if marker and marker.lower() in lower_text:
            raise CheckpointArchiveError(f"检视内容 {label!r} 命中敏感防泄密标记词，已拦截。")


def _consume_json_budget(
    payload: dict[str, Any],
    *,
    budget: int,
    label: str,
    reasons: list[str],
) -> tuple[bool, int, bool]:
    """将 JSON 对象的 UTF-8 序列化字节数计入 maxBytes 预算，超限时标记省略。"""
    encoded_len = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    if encoded_len <= budget:
        return True, budget - encoded_len, False
    reasons.append(f"{label} 超出 maxBytes 预算已省略")
    return False, 0, True


def _truncate_text(
    text: str,
    *,
    budget: int,
    label: str,
    reasons: list[str],
) -> tuple[str, int, bool]:
    encoded = text.encode("utf-8")
    if len(encoded) <= budget:
        return text, budget - len(encoded), False
    if budget <= 0:
        reasons.append(f"{label} 超出 maxBytes 预算已省略")
        return "", 0, True
    clipped = encoded[:budget].decode("utf-8", errors="ignore")
    reasons.append(f"{label} 超出 maxBytes 预算已截断")
    return clipped, 0, True


class EvolveAdminHandlers:
    """独立可挂载的 Checkpoint / 路由 / 演进任务管理处理器（零 `TurnLifecycleCoordinator` 依赖）。"""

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
        leak_markers: tuple[str, ...] = (),
    ) -> None:
        self.checkpoint_store = checkpoint_store
        self.evolve_run_store = evolve_run_store
        self.default_runtime_key = (
            validate_runtime_key(default_runtime_key) if default_runtime_key else None
        )
        if archive_storage is not None:
            self.archive_storage: CheckpointArchiveStorage | None = archive_storage
        elif archive_base_dir is not None:
            self.archive_storage = LocalFsCheckpointArchiveStorage(archive_base_dir)
        else:
            self.archive_storage = None
        self.checkpoint_archiver = checkpoint_archiver or CheckpointArchiver(verdict_markers=leak_markers)
        self._trigger_evolve_run = trigger_evolve_run
        self._cancel_evolve_run = cancel_evolve_run
        self._leak_markers = tuple(m for m in leak_markers if m)

    def _require_checkpoint_store(self) -> CheckpointStore:
        if self.checkpoint_store is None:
            raise http_error(404, "CHECKPOINTS_DISABLED", "当前实例未挂载 CheckpointStore 端口。")
        return self.checkpoint_store

    def _require_evolve_run_store(self) -> EvolveRunStore:
        if self.evolve_run_store is None:
            raise http_error(404, "EVOLVE_RUNS_DISABLED", "当前实例未挂载 EvolveRunStore 端口。")
        return self.evolve_run_store

    def _resolve_runtime_key(self, runtime_key: str | None, *, required: bool = True) -> str | None:
        if runtime_key:
            return validate_runtime_key(runtime_key)
        if self.default_runtime_key:
            return self.default_runtime_key
        if required:
            raise http_error(400, "RUNTIME_KEY_REQUIRED", "未配置 default_runtime_key，请显式传入 runtimeKey 参数。")
        return None

    async def _verify_archive_bytes(self, archive_bytes: bytes, *, expected_sha256: str | None) -> str:
        """写入临时文件调用 `CheckpointArchiver.verify` 并核验 SHA-256。"""

        def _do_verify() -> str:
            with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=True) as tmp:
                tmp.write(archive_bytes)
                tmp.flush()
                res = self.checkpoint_archiver.verify(tmp.name)
                verify_archive_sha256(res.sha256, expected_sha256)
                return res.sha256

        return await asyncio.to_thread(_do_verify)

    def _read_archive_text_entries(self, archive_bytes: bytes) -> dict[str, str]:
        """从已通过 `verify` 的归档字节安全解出白名单纯文本/JSON 条目。"""
        entries: dict[str, str] = {}
        with gzip.GzipFile(fileobj=io.BytesIO(archive_bytes), mode="rb") as gz_fh:
            with tarfile.open(fileobj=gz_fh, mode="r|") as tf:
                for member in tf:
                    if not member.isfile():
                        continue
                    extracted = tf.extractfile(member)
                    if extracted is None:
                        continue
                    raw = extracted.read()
                    if b"\x00" in raw:
                        raise CheckpointArchiveError(f"归档成员 {member.name!r} 疑似二进制文件，拒绝在线检视。")
                    try:
                        text = raw.decode("utf-8")
                    except UnicodeDecodeError as exc:
                        raise CheckpointArchiveError(f"归档成员 {member.name!r} 非 UTF-8 文本，拒绝在线检视。") from exc
                    _scan_leak_markers(text, self._leak_markers, label=member.name)
                    entries[member.name] = text
        return entries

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
            return items, total, has_more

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
            store = self._require_checkpoint_store()
            cid = validate_checkpoint_id(checkpoint_id)
            rk = self._resolve_runtime_key(runtime_key, required=True)
            assert rk is not None
            ts = validate_tenant_scope(tenant_scope)
            rec = await store.get(rk, cid, tenant_scope=ts)
            if rec is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"Checkpoint {cid} 不存在。")
            archive_available = False
            if rec.archive_uri and self.archive_storage is not None:
                archive_available = await self.archive_storage.exists(rec.archive_uri)
            surface_count, patch_count = _count_bundle_assets(rec.bundle)
            return CheckpointDetailResponse(
                record=rec,
                archive_available=archive_available,
                archive_sha256=rec.archive_sha256,
                surface_file_count=surface_count,
                patch_count=patch_count,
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
        """只读安全检视 Checkpoint 归档与声明式差异（防 TarSlip、防二进制、防泄密、超限截断）。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            cid = validate_checkpoint_id(checkpoint_id)
            rk = self._resolve_runtime_key(runtime_key, required=True)
            assert rk is not None
            ts = validate_tenant_scope(tenant_scope)
            rec = await store.get(rk, cid, tenant_scope=ts)
            if rec is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"Checkpoint {cid} 不存在。")

            selected = _parse_sections(sections)
            budget = max(1024, min(int(max_bytes), HARD_INSPECTION_MAX_BYTES))
            truncated = False
            reasons: list[str] = []

            manifest: dict[str, Any] = {}
            eval_report: dict[str, Any] | None = None
            evidence_md: str | None = None
            patches: list[dict[str, str]] = []
            surface_files: list[dict[str, Any]] = []
            surface_diff: dict[str, Any] | None = None
            integrity_sha: str | None = rec.archive_sha256

            if rec.archive_uri and self.archive_storage is not None:
                archive_bytes, computed_sha = await resolve_archive_bytes_and_verify(
                    self.archive_storage,
                    rec.archive_uri,
                    expected_sha256=rec.archive_sha256,
                )
                verified_sha = await self._verify_archive_bytes(archive_bytes, expected_sha256=rec.archive_sha256)
                integrity_sha = verified_sha or computed_sha
                entries = await asyncio.to_thread(self._read_archive_text_entries, archive_bytes)

                if "manifest" in selected and "manifest.json" in entries:
                    parsed_manifest = json.loads(entries["manifest.json"])
                    if isinstance(parsed_manifest, dict):
                        ok_m, budget, was_cut = _consume_json_budget(
                            parsed_manifest, budget=budget, label="manifest.json", reasons=reasons
                        )
                        truncated = truncated or was_cut
                        if ok_m:
                            manifest = parsed_manifest
                if "eval_report" in selected and "eval_report.json" in entries:
                    parsed_eval = json.loads(entries["eval_report.json"])
                    if isinstance(parsed_eval, dict):
                        ok_e, budget, was_cut = _consume_json_budget(
                            parsed_eval, budget=budget, label="eval_report.json", reasons=reasons
                        )
                        truncated = truncated or was_cut
                        if ok_e:
                            eval_report = parsed_eval
                if "evidence" in selected and "EVIDENCE.md" in entries:
                    evidence_md, budget, was_cut = _truncate_text(
                        entries["EVIDENCE.md"], budget=budget, label="EVIDENCE.md", reasons=reasons
                    )
                    truncated = truncated or was_cut
                if "patches" in selected:
                    for name in sorted(k for k in entries if k.startswith("patches/")):
                        body, budget, was_cut = _truncate_text(
                            entries[name], budget=budget, label=name, reasons=reasons
                        )
                        truncated = truncated or was_cut
                        patches.append({"path": name, "content": body})
                if "surface_diff" in selected:
                    for name in sorted(k for k in entries if k.startswith("surface/")):
                        body, budget, was_cut = _truncate_text(
                            entries[name], budget=budget, label=name, reasons=reasons
                        )
                        truncated = truncated or was_cut
                        surface_files.append(
                            {"path": name, "content": body, "size": len(entries[name].encode("utf-8"))}
                        )
            else:
                if "manifest" in selected:
                    fallback_manifest = {
                        "runtimeKey": rec.runtime_key,
                        "checkpointId": rec.checkpoint_id,
                        "tenantScope": rec.tenant_scope,
                        "appVersion": rec.app_version,
                        "contentSha256": rec.content_sha256,
                        "status": rec.status,
                    }
                    _scan_leak_markers(
                        json.dumps(fallback_manifest, ensure_ascii=False),
                        self._leak_markers,
                        label="manifest",
                    )
                    ok_m, budget, was_cut = _consume_json_budget(
                        fallback_manifest, budget=budget, label="manifest", reasons=reasons
                    )
                    truncated = truncated or was_cut
                    if ok_m:
                        manifest = fallback_manifest
                if "eval_report" in selected and rec.eval_summary is not None:
                    fallback_eval = dict(rec.eval_summary)
                    _scan_leak_markers(
                        json.dumps(fallback_eval, ensure_ascii=False),
                        self._leak_markers,
                        label="eval_report",
                    )
                    ok_e, budget, was_cut = _consume_json_budget(
                        fallback_eval, budget=budget, label="eval_report", reasons=reasons
                    )
                    truncated = truncated or was_cut
                    if ok_e:
                        eval_report = fallback_eval
                if "surface_diff" in selected:
                    for path_key, text_val in sorted(_extract_bundle_surface_map(rec.bundle).items()):
                        _scan_leak_markers(text_val, self._leak_markers, label=path_key)
                        body, budget, was_cut = _truncate_text(
                            text_val, budget=budget, label=path_key, reasons=reasons
                        )
                        truncated = truncated or was_cut
                        surface_files.append({"path": path_key, "content": body, "size": len(text_val.encode("utf-8"))})

            if "surface_diff" in selected:
                parent_bundle: Mapping[str, Any] | None = None
                if rec.parent_id:
                    parent_rec = await store.get(rk, rec.parent_id, tenant_scope=ts)
                    if parent_rec is not None:
                        parent_bundle = parent_rec.bundle
                diff_obj = _build_surface_diff(rec.bundle, parent_bundle)
                _scan_leak_markers(
                    json.dumps(diff_obj, ensure_ascii=False),
                    self._leak_markers,
                    label="surfaceDiff",
                )
                diff_text, budget, was_cut = _truncate_text(
                    str(diff_obj.get("unifiedDiff") or ""),
                    budget=budget,
                    label="surfaceDiff",
                    reasons=reasons,
                )
                truncated = truncated or was_cut
                diff_obj["unifiedDiff"] = diff_text
                surface_diff = diff_obj

            return CheckpointInspectionResponse(
                checkpoint_id=rec.checkpoint_id,
                runtime_key=rec.runtime_key,
                manifest=manifest,
                eval_report=eval_report,
                evidence_markdown=evidence_md,
                patches=patches,
                surface_files=surface_files,
                surface_diff=surface_diff,
                truncated=truncated,
                truncation_reasons=reasons,
                integrity_sha256=integrity_sha,
            )

    async def download_checkpoint_archive(
        self,
        checkpoint_id: str,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> StreamingResponse:
        """校验防穿越、TarSlip 与 SHA-256 后流式下载确定性 `.tar.gz` 归档包。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            cid = validate_checkpoint_id(checkpoint_id)
            rk = self._resolve_runtime_key(runtime_key, required=True)
            assert rk is not None
            ts = validate_tenant_scope(tenant_scope)
            rec = await store.get(rk, cid, tenant_scope=ts)
            if rec is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"Checkpoint {cid} 不存在。")
            if not rec.archive_uri:
                raise http_error(404, "ARCHIVE_NOT_FOUND", f"Checkpoint {cid} 未关联可下载归档包。")
            if self.archive_storage is None:
                raise http_error(404, "ARCHIVE_STORAGE_DISABLED", "当前实例未配置 archive_storage。")

            archive_bytes, _ = await resolve_archive_bytes_and_verify(
                self.archive_storage,
                rec.archive_uri,
                expected_sha256=rec.archive_sha256,
            )
            verified_sha = await self._verify_archive_bytes(archive_bytes, expected_sha256=rec.archive_sha256)
            filename = f"ckpt_{rk}_{cid}.tar.gz"
            encoded_name = quote(filename, safe="")

            async def _iter_archive() -> AsyncIterator[bytes]:
                for start in range(0, len(archive_bytes), 65536):
                    yield archive_bytes[start : start + 65536]

            return StreamingResponse(
                _iter_archive(),
                media_type="application/gzip",
                headers={
                    "Content-Disposition": f"attachment; filename*=UTF-8''{encoded_name}",
                    "X-Content-Type-Options": "nosniff",
                    "X-Checkpoint-Sha256": verified_sha,
                    "Content-Length": str(len(archive_bytes)),
                },
            )

    async def review_checkpoint(
        self,
        checkpoint_id: str,
        body: CheckpointReviewBody,
        *,
        admin_actor: str | None = None,
    ) -> CheckpointReviewResponse:
        """提交 Checkpoint 人工审阅结论（默认 `approve -> approved`，门禁失败需 `forceOverride + reason`）。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            cid = validate_checkpoint_id(checkpoint_id)
            rk = self._resolve_runtime_key(body.runtime_key, required=True)
            assert rk is not None
            ts = validate_tenant_scope(body.tenant_scope)
            existing = await store.get(rk, cid, tenant_scope=ts)
            if existing is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"Checkpoint {cid} 不存在。")

            if body.decision == "approve":
                if _gate_failed(existing.eval_summary) and not (
                    body.force_override is True and bool((body.reason or "").strip())
                ):
                    raise http_error(
                        409,
                        "CHECKPOINT_GATE_FAILED",
                        "该 Checkpoint 评测门禁未通过（gatePassed=false），禁止直接批准；"
                        "如确需放行请显式设置 forceOverride=true 并填写 reason。",
                    )
                next_status: CheckpointStatus = body.target_status or "approved"
            else:
                next_status = "rejected"

            reviewer = admin_actor.strip() if (admin_actor and admin_actor.strip()) else body.reviewed_by
            updated = await store.update_review(
                rk,
                cid,
                status=next_status,
                review_note=body.reason,
                reviewed_by=reviewer,
                reviewed_by_name=body.reviewed_by_name,
                tenant_scope=ts,
            )
            if updated is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"Checkpoint {cid} 不存在。")
            return CheckpointReviewResponse(
                checkpoint_id=updated.checkpoint_id,
                status=updated.status,
                decision=body.decision,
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
        """读取当前运行时路由与灰度策略。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            rk = self._resolve_runtime_key(runtime_key, required=True)
            assert rk is not None
            ts = validate_tenant_scope(tenant_scope)
            policy = await store.get_routing(rk, tenant_scope=ts)
            if policy is None:
                raise http_error(404, "ROUTING_NOT_FOUND", f"运行时 {rk} 尚未配置路由策略。")
            return policy

    async def update_routing(
        self,
        body: UpdateRoutingBody,
        *,
        admin_actor: str | None = None,
    ) -> RuntimeRoutingPolicy:
        """更新运行时 `active_checkpoint_id` 与灰度规则。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            rk = self._resolve_runtime_key(body.runtime_key, required=True)
            assert rk is not None
            ts = validate_tenant_scope(body.tenant_scope)
            cid = validate_checkpoint_id(body.active_checkpoint_id)
            rec = await store.get(rk, cid, tenant_scope=ts)
            if rec is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"目标 Checkpoint {cid} 不存在。")
            if rec.status not in _ROUTABLE_CHECKPOINT_STATUSES:
                raise http_error(
                    409,
                    "CHECKPOINT_NOT_ROUTABLE",
                    f"目标 Checkpoint {cid} 当前状态为 {rec.status!r}，仅允许激活 approved/canary/active 状态。",
                )
            for rule in body.canary_rules:
                rule_cid = validate_checkpoint_id(rule.checkpoint_id)
                rule_rec = rec if rule_cid == cid else await store.get(rk, rule_cid, tenant_scope=ts)
                if rule_rec is None:
                    raise http_error(404, "CHECKPOINT_NOT_FOUND", f"灰度目标 Checkpoint {rule_cid} 不存在。")
                if rule_rec.status not in _ROUTABLE_CHECKPOINT_STATUSES:
                    raise http_error(
                        409,
                        "CHECKPOINT_NOT_ROUTABLE",
                        f"灰度目标 Checkpoint {rule_cid} 当前状态为 {rule_rec.status!r}，"
                        "仅允许激活 approved/canary/active 状态。",
                    )
            policy = RuntimeRoutingPolicy(
                runtime_key=rk,
                tenant_scope=ts,
                active_checkpoint_id=cid,
                canary_rules=list(body.canary_rules),
                updated_by=admin_actor.strip() if (admin_actor and admin_actor.strip()) else body.updated_by,
            )
            return await store.set_routing(policy)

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
        """触发一次 Harness² 演进任务（未注入回调时返回 HTTP 501）。"""
        async with domain_error_boundary():
            if self._trigger_evolve_run is None:
                raise http_error(501, "EVOLVE_TRIGGER_NOT_CONFIGURED", "当前实例未注入 trigger_evolve_run 回调。")
            rk = self._resolve_runtime_key(body.runtime_key, required=True)
            assert rk is not None
            ts = validate_tenant_scope(body.tenant_scope)
            norm_body = body.model_copy(update={"runtime_key": rk, "tenant_scope": ts})
            res = self._trigger_evolve_run(norm_body, admin_actor=admin_actor)
            return await res if inspect.isawaitable(res) else res

    async def cancel_evolve_run(
        self,
        evolve_run_id: str,
        *,
        admin_actor: str | None = None,
    ) -> CancelEvolveRunResponse:
        """取消一次正在运行的演进任务（未注入回调时返回 HTTP 501）。"""
        async with domain_error_boundary():
            if self._cancel_evolve_run is None:
                raise http_error(501, "EVOLVE_CANCEL_NOT_CONFIGURED", "当前实例未注入 cancel_evolve_run 回调。")
            res = self._cancel_evolve_run(evolve_run_id, admin_actor=admin_actor)
            out = await res if inspect.isawaitable(res) else res
            if isinstance(out, CancelEvolveRunResponse):
                return out
            if isinstance(out, bool):
                return CancelEvolveRunResponse(evolve_run_id=evolve_run_id, cancelled=out)
            if isinstance(out, Mapping):
                return CancelEvolveRunResponse.model_validate(dict(out))
            return CancelEvolveRunResponse(evolve_run_id=evolve_run_id, cancelled=bool(out))


__all__ = [
    "DEFAULT_INSPECTION_MAX_BYTES",
    "EvolveAdminHandlers",
    "HARD_INSPECTION_MAX_BYTES",
]
