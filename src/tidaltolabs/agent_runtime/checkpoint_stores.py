"""无表微内核 Checkpoint 与 Evolve 默认实现：租约缓存、内存存储、只读目录存储与解析器。

严守 C55 / C88：本模块零 sqlalchemy / fastapi / git / agent_eval / agent_evolve 依赖，
且严守零 `getattr` 静态架构门禁。
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path, PurePosixPath
from typing import Any, Literal

from tidaltolabs.agent_runtime._checkpoint_lease_cache import CheckpointLeaseCache
from tidaltolabs.agent_runtime._checkpoint_store_helpers import (
    InMemoryEvolveRunStore,
    default_is_superadmin,
    extract_user_attributes,
    extract_user_id,
)
from tidaltolabs.agent_runtime._time import utc_now
from tidaltolabs.agent_runtime.checkpoint_ports import (
    BUILTIN_FALLBACK_CHECKPOINT_ID,
    BUILTIN_FALLBACK_SHA256,
    VALID_CHECKPOINT_STATUSES,
    CheckpointOrigin,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    PinnedCheckpointRef,
    RuntimeRoutingPolicy,
    extract_user_roles,
    is_checkpoint_epoch_compatible,
    match_canary_rule,
    validate_checkpoint_id,
    validate_runtime_key,
    validate_tenant_scope,
)
from tidaltolabs.agent_runtime.errors import (
    CheckpointAccessError,
    CheckpointConflictError,
    CheckpointIntegrityError,
    CheckpointNotFoundError,
)

logger = logging.getLogger(__name__)


class InMemoryCheckpointStore:
    """内置零 DB 内存 `CheckpointStore` 实现（线程/协程安全，严守不可变版本语义）。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._records: dict[tuple[str, str, str], CheckpointRecord] = {}
        self._routing: dict[tuple[str, str], RuntimeRoutingPolicy] = {}

    async def get(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None:
        rk = validate_runtime_key(runtime_key)
        cid = validate_checkpoint_id(checkpoint_id)
        ts = validate_tenant_scope(tenant_scope)
        async with self._lock:
            return self._records.get((rk, ts, cid))

    async def put(self, record: CheckpointRecord) -> CheckpointRecord:
        key = (record.runtime_key, record.tenant_scope, record.checkpoint_id)
        async with self._lock:
            existing = self._records.get(key)
            if existing is not None:
                if existing.content_sha256 != record.content_sha256:
                    raise CheckpointConflictError(
                        f"Checkpoint {record.checkpoint_id} 已存在且摘要不同，禁止原地覆写。",
                        runtime_key=record.runtime_key,
                        checkpoint_id=record.checkpoint_id,
                    )
                return existing
            self._records[key] = record
            return record

    def _filter_records_locked(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
    ) -> list[CheckpointRecord]:
        rk = validate_runtime_key(runtime_key) if runtime_key is not None else None
        ts = validate_tenant_scope(tenant_scope) if tenant_scope is not None else None
        return [
            rec
            for (r_k, t_s, _), rec in self._records.items()
            if (rk is None or r_k == rk)
            and (ts is None or t_s == ts)
            and (status is None or rec.status == status)
            and (app_version is None or rec.app_version == app_version)
        ]

    async def list_checkpoints(
        self,
        runtime_key: str | None = None,
        *,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CheckpointRecord]:
        async with self._lock:
            items = self._filter_records_locked(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                status=status,
                app_version=app_version,
            )
        items.sort(key=lambda r: (r.created_at, r.checkpoint_id), reverse=True)
        safe_offset = max(0, int(offset))
        safe_limit = max(0, int(limit))
        return items[safe_offset : safe_offset + safe_limit]

    async def count_checkpoints(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
    ) -> int:
        async with self._lock:
            return len(
                self._filter_records_locked(
                    runtime_key=runtime_key,
                    tenant_scope=tenant_scope,
                    status=status,
                    app_version=app_version,
                )
            )

    async def update_review(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        status: CheckpointStatus,
        review_note: str | None = None,
        reviewed_by: str | None = None,
        reviewed_by_name: str | None = None,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None:
        rk = validate_runtime_key(runtime_key)
        cid = validate_checkpoint_id(checkpoint_id)
        ts = validate_tenant_scope(tenant_scope)
        key = (rk, ts, cid)
        async with self._lock:
            existing = self._records.get(key)
            if existing is None:
                return None
            updated = existing.model_copy(
                update={
                    "status": status,
                    "review_note": review_note,
                    "reviewed_by": reviewed_by,
                    "reviewed_by_name": reviewed_by_name,
                    "reviewed_at": utc_now(),
                }
            )
            self._records[key] = updated
            return updated

    async def get_routing(
        self,
        runtime_key: str,
        *,
        tenant_scope: str = "global",
    ) -> RuntimeRoutingPolicy | None:
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        async with self._lock:
            return self._routing.get((rk, ts))

    async def set_routing(self, policy: RuntimeRoutingPolicy) -> RuntimeRoutingPolicy:
        key = (policy.runtime_key, policy.tenant_scope)
        async with self._lock:
            self._routing[key] = policy.model_copy(update={"updated_at": utc_now()})
            return self._routing[key]


class StaticDirectoryCheckpointStore:
    """内置只读本地目录 `CheckpointStore` 实现（零 DB，默认冷更新模式）。"""

    def __init__(
        self,
        root_dir: Path | str,
        *,
        default_active_id: str | None = None,
    ) -> None:
        self._root = Path(root_dir).resolve()
        self._default_active_id = (
            validate_checkpoint_id(default_active_id) if default_active_id is not None else None
        )

    @property
    def root_dir(self) -> Path:
        return self._root

    def _safe_child(self, *parts: str) -> Path:
        candidate = (self._root.joinpath(*parts)).resolve()
        try:
            candidate.relative_to(self._root)
        except ValueError as exc:
            raise CheckpointAccessError(f"Checkpoint 路径逃逸出受控根目录: {parts!r}") from exc
        return candidate

    def _load_bundle_from_dir(self, ckpt_dir: Path, manifest: Mapping[str, Any]) -> dict[str, Any]:
        bundle_file = ckpt_dir / "bundle.json"
        if bundle_file.is_file() and not bundle_file.is_symlink():
            raw = json.loads(bundle_file.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError(f"bundle.json 必须为 JSON 对象: {bundle_file}")
            return raw
        raw_manifest_bundle = manifest.get("bundle")
        if isinstance(raw_manifest_bundle, Mapping):
            return dict(raw_manifest_bundle)
        surface_dir = ckpt_dir / "surface"
        if surface_dir.is_dir() and not surface_dir.is_symlink():
            prompts: dict[str, str] = {}
            for item in sorted(surface_dir.rglob("*")):
                if item.is_symlink():
                    raise CheckpointAccessError(f"禁止加载符号链接资产文件: {item.name}")
                if item.is_file():
                    rel = PurePosixPath(item.relative_to(surface_dir).as_posix()).as_posix()
                    prompts[rel] = item.read_text(encoding="utf-8")
            return {"system_prompts": prompts}
        return {}

    def _read_record_dir(self, runtime_key: str, checkpoint_id: str, tenant_scope: str) -> CheckpointRecord | None:
        ckpt_dir = self._safe_child(runtime_key, checkpoint_id)
        if not ckpt_dir.exists() or not ckpt_dir.is_dir():
            return None
        manifest_path = ckpt_dir / "manifest.json"
        if not manifest_path.is_file() or manifest_path.is_symlink():
            return None
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(manifest, Mapping):
            raise ValueError(f"manifest.json 必须为 JSON 对象: {manifest_path}")
        bundle = self._load_bundle_from_dir(ckpt_dir, manifest)
        raw_status = str(manifest.get("status") or "active")
        status: CheckpointStatus = raw_status if raw_status in VALID_CHECKPOINT_STATUSES else "active"  # type: ignore[assignment]
        raw_origin = str(manifest.get("origin") or "manual")
        origin: CheckpointOrigin = (
            raw_origin if raw_origin in ("manual", "harness2_evolve") else "manual"  # type: ignore[assignment]
        )
        raw_eval = manifest.get("evalSummary")
        if raw_eval is None:
            raw_eval = manifest.get("eval_summary")
        return CheckpointRecord(
            runtime_key=runtime_key,
            tenant_scope=str(manifest.get("tenantScope") or manifest.get("tenant_scope") or tenant_scope),
            checkpoint_id=checkpoint_id,
            parent_id=manifest.get("parentId") or manifest.get("parent_id"),
            app_version=str(manifest.get("appVersion") or manifest.get("app_version") or "0.0.0"),
            app_base_commit=str(manifest.get("appBaseCommit") or manifest.get("app_base_commit") or ""),
            min_code_version=str(manifest.get("minCodeVersion") or manifest.get("min_code_version") or "0.0.0"),
            content_sha256=str(manifest.get("contentSha256") or manifest.get("content_sha256") or ""),
            status=status,
            origin=origin,
            evolve_run_id=manifest.get("evolveRunId") or manifest.get("evolve_run_id"),
            bundle=bundle,
            eval_summary=dict(raw_eval) if isinstance(raw_eval, Mapping) else None,
            archive_uri=manifest.get("archiveUri") or manifest.get("archive_uri"),
            archive_sha256=manifest.get("archiveSha256") or manifest.get("archive_sha256"),
            reviewed_by_name=manifest.get("reviewedByName") or manifest.get("reviewed_by_name"),
        )

    async def get(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None:
        rk = validate_runtime_key(runtime_key)
        cid = validate_checkpoint_id(checkpoint_id)
        ts = validate_tenant_scope(tenant_scope)
        rec = self._read_record_dir(rk, cid, ts)
        if rec is not None and rec.tenant_scope != ts:
            return None
        return rec

    async def put(self, record: CheckpointRecord) -> CheckpointRecord:
        raise CheckpointAccessError(
            "StaticDirectoryCheckpointStore 为只读存储，禁止在线写入 Checkpoint。",
            runtime_key=record.runtime_key,
            checkpoint_id=record.checkpoint_id,
        )

    def _collect_filtered_records(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
    ) -> list[CheckpointRecord]:
        ts = validate_tenant_scope(tenant_scope) if tenant_scope is not None else None
        if runtime_key is not None:
            rt_keys = [validate_runtime_key(runtime_key)]
        else:
            if not self._root.exists() or not self._root.is_dir():
                return []
            rt_keys = []
            for d in sorted(self._root.iterdir(), reverse=True):
                if not d.is_dir() or d.is_symlink():
                    continue
                try:
                    rt_keys.append(validate_runtime_key(d.name))
                except ValueError:
                    continue
        items: list[CheckpointRecord] = []
        for rk in rt_keys:
            rt_dir = self._safe_child(rk)
            if not rt_dir.exists() or not rt_dir.is_dir():
                continue
            for entry in sorted(rt_dir.iterdir(), reverse=True):
                if not entry.is_dir() or entry.is_symlink():
                    continue
                try:
                    cid = validate_checkpoint_id(entry.name)
                except ValueError:
                    continue
                rec = self._read_record_dir(rk, cid, ts or "global")
                if rec is None:
                    continue
                if ts is not None and rec.tenant_scope != ts:
                    continue
                if status is not None and rec.status != status:
                    continue
                if app_version is not None and rec.app_version != app_version:
                    continue
                items.append(rec)
        items.sort(key=lambda r: (r.runtime_key, r.checkpoint_id), reverse=True)
        return items

    async def list_checkpoints(
        self,
        runtime_key: str | None = None,
        *,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CheckpointRecord]:
        items = self._collect_filtered_records(
            runtime_key=runtime_key,
            tenant_scope=tenant_scope,
            status=status,
            app_version=app_version,
        )
        safe_offset = max(0, int(offset))
        safe_limit = max(0, int(limit))
        return items[safe_offset : safe_offset + safe_limit]

    async def count_checkpoints(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
    ) -> int:
        return len(
            self._collect_filtered_records(
                runtime_key=runtime_key,
                tenant_scope=tenant_scope,
                status=status,
                app_version=app_version,
            )
        )

    async def update_review(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        status: CheckpointStatus,
        review_note: str | None = None,
        reviewed_by: str | None = None,
        reviewed_by_name: str | None = None,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None:
        raise CheckpointAccessError(
            "StaticDirectoryCheckpointStore 为只读存储，禁止在线修改审阅状态。",
            runtime_key=runtime_key,
            checkpoint_id=checkpoint_id,
        )

    async def get_routing(
        self,
        runtime_key: str,
        *,
        tenant_scope: str = "global",
    ) -> RuntimeRoutingPolicy | None:
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        routing_file = self._safe_child(rk, "routing.json")
        if routing_file.is_file() and not routing_file.is_symlink():
            raw = json.loads(routing_file.read_text(encoding="utf-8"))
            if not isinstance(raw, Mapping):
                raise ValueError(f"routing.json 必须为 JSON 对象: {routing_file}")
            return RuntimeRoutingPolicy(
                runtime_key=rk,
                tenant_scope=str(raw.get("tenantScope") or raw.get("tenant_scope") or ts),
                active_checkpoint_id=str(
                    raw.get("activeCheckpointId") or raw.get("active_checkpoint_id") or ""
                ),
                canary_rules=list(raw.get("canaryRules") or raw.get("canary_rules") or []),
                updated_by=raw.get("updatedBy") or raw.get("updated_by"),
            )
        if self._default_active_id is not None:
            return RuntimeRoutingPolicy(
                runtime_key=rk,
                tenant_scope=ts,
                active_checkpoint_id=self._default_active_id,
            )
        return None

    async def set_routing(self, policy: RuntimeRoutingPolicy) -> RuntimeRoutingPolicy:
        raise CheckpointAccessError(
            "StaticDirectoryCheckpointStore 为只读存储，禁止在线切换路由策略。",
            runtime_key=policy.runtime_key,
            checkpoint_id=policy.active_checkpoint_id,
        )


_VALID_EPOCH_MISMATCH_POLICIES: frozenset[str] = frozenset({"fallback", "allow", "error"})


class DefaultCheckpointResolver:
    """默认 `CheckpointResolver` 实现：支持超管显式覆盖鉴权、灰度分流、世代守卫、租约缓存与故障回落。"""

    def __init__(
        self,
        store: CheckpointStore,
        *,
        is_superadmin: Callable[[Any], bool] | None = None,
        role_extractor: Callable[[Any], Iterable[str]] | None = None,
        cache: CheckpointLeaseCache[CheckpointRecord] | None = None,
        fallback_checkpoint_id: str = BUILTIN_FALLBACK_CHECKPOINT_ID,
        fallback_sha256: str = BUILTIN_FALLBACK_SHA256,
        current_app_base_commit: str | None = None,
        current_app_version: str | None = None,
        epoch_mismatch_policy: Literal["fallback", "allow", "error"] = "fallback",
        allow_cross_epoch_explicit: bool = False,
    ) -> None:
        if epoch_mismatch_policy not in _VALID_EPOCH_MISMATCH_POLICIES:
            raise ValueError(
                f"非法的 epoch_mismatch_policy: {epoch_mismatch_policy!r}，"
                "仅支持 'fallback' / 'allow' / 'error'。"
            )
        self.store = store
        self._is_superadmin = is_superadmin or default_is_superadmin
        self._role_extractor = role_extractor
        self.cache: CheckpointLeaseCache[CheckpointRecord] = cache or CheckpointLeaseCache()
        self.fallback_checkpoint_id = validate_checkpoint_id(fallback_checkpoint_id)
        self.fallback_sha256 = fallback_sha256
        self.current_app_base_commit = current_app_base_commit
        self.current_app_version = current_app_version
        self.epoch_mismatch_policy: Literal["fallback", "allow", "error"] = epoch_mismatch_policy
        self.allow_cross_epoch_explicit = bool(allow_cross_epoch_explicit)

    def is_superadmin(self, ctx: Any) -> bool:
        """判定请求上下文主体是否具备超管权限。"""
        return bool(self._is_superadmin(ctx))

    def lease(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        tenant_scope: str = "global",
    ) -> CheckpointRecord | None:
        """从本地租约缓存读取已缓存的 Checkpoint 记录（未命中返回 `None`）。"""
        rk = validate_runtime_key(runtime_key)
        cid = validate_checkpoint_id(checkpoint_id)
        ts = validate_tenant_scope(tenant_scope)
        return self.cache.peek(self._cache_key(rk, ts, cid))

    def build_fallback_ref(
        self,
        runtime_key: str,
        *,
        tenant_scope: str = "global",
        fallback_reason: str | None = None,
        stale_epoch_checkpoint_id: str | None = None,
    ) -> PinnedCheckpointRef:
        """构造存储故障、世代不兼容或未配置基线时的确定性 `builtin_fallback` 引用。"""
        return PinnedCheckpointRef(
            runtime_key=runtime_key,
            checkpoint_id=self.fallback_checkpoint_id,
            checkpoint_sha=self.fallback_sha256,
            tenant_scope=tenant_scope,
            source="builtin_fallback",
            record=None,
            is_fallback=True,
            fallback_reason=fallback_reason,
            stale_epoch_checkpoint_id=stale_epoch_checkpoint_id,
        )

    def _apply_epoch_guard(
        self,
        rec: CheckpointRecord,
        *,
        runtime_key: str,
        tenant_scope: str,
    ) -> PinnedCheckpointRef | None:
        """按配置的世代守卫策略核验候选 Checkpoint；返回非 `None` 表示熔断回落。"""
        compat = is_checkpoint_epoch_compatible(
            rec,
            current_app_base_commit=self.current_app_base_commit,
            current_app_version=self.current_app_version,
        )
        if compat is not False:
            return None
        if self.epoch_mismatch_policy == "allow":
            return None
        if self.epoch_mismatch_policy == "error":
            raise CheckpointConflictError(
                f"Checkpoint {rec.checkpoint_id} 与当前应用世代不兼容（app_version={rec.app_version!r}, "
                f"app_base_commit={rec.app_base_commit!r}）。",
                runtime_key=runtime_key,
                checkpoint_id=rec.checkpoint_id,
                code="CHECKPOINT_STALE_EPOCH",
                status_code=409,
            )
        logger.warning(
            "Checkpoint 世代不兼容，熔断回落 builtin_fallback runtime_key=%s checkpoint_id=%s",
            runtime_key,
            rec.checkpoint_id,
        )
        return self.build_fallback_ref(
            runtime_key,
            tenant_scope=tenant_scope,
            fallback_reason="epoch_mismatch",
            stale_epoch_checkpoint_id=rec.checkpoint_id,
        )

    @staticmethod
    def _cache_key(runtime_key: str, tenant_scope: str, checkpoint_id: str) -> str:
        return f"{runtime_key}:{tenant_scope}:{checkpoint_id}"

    async def resolve(
        self,
        runtime_key: str,
        ctx: Any,
        *,
        explicit_id: str | None = None,
        tenant_scope: str = "global",
    ) -> PinnedCheckpointRef:
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        is_admin = bool(self._is_superadmin(ctx))

        if explicit_id is not None:
            if not is_admin:
                raise CheckpointAccessError(
                    "普通用户禁止显式指定 checkpoint_id 覆盖运行时版本。",
                    runtime_key=rk,
                )
            norm_explicit = validate_checkpoint_id(explicit_id)
            try:
                rec = await self.store.get(rk, norm_explicit, tenant_scope=ts)
            except CheckpointAccessError:
                raise
            except Exception:
                logger.warning(
                    "解析超管显式 Checkpoint 失败，回落 builtin_fallback runtime_key=%s checkpoint_id=%s",
                    rk,
                    norm_explicit,
                    exc_info=True,
                )
                return self.build_fallback_ref(rk, tenant_scope=ts, fallback_reason="store_error")
            if rec is None:
                raise CheckpointNotFoundError(
                    f"显式指定的 Checkpoint {norm_explicit} 不存在。",
                    runtime_key=rk,
                    checkpoint_id=norm_explicit,
                )
            if not self.allow_cross_epoch_explicit:
                fallback_ref = self._apply_epoch_guard(rec, runtime_key=rk, tenant_scope=ts)
                if fallback_ref is not None:
                    return fallback_ref
            self.cache.put_if_changed(
                self._cache_key(rk, ts, rec.checkpoint_id),
                rec,
                equals=lambda a, b: a.content_sha256 == b.content_sha256,
            )
            return PinnedCheckpointRef(
                runtime_key=rk,
                checkpoint_id=rec.checkpoint_id,
                checkpoint_sha=rec.content_sha256,
                tenant_scope=ts,
                source="explicit",
                record=rec,
                is_fallback=False,
            )

        try:
            policy = await self.store.get_routing(rk, tenant_scope=ts)
            if policy is None:
                return self.build_fallback_ref(rk, tenant_scope=ts, fallback_reason="missing_policy")
            target_id = policy.active_checkpoint_id
            source: Literal["canary", "active"] = "active"
            user_id = extract_user_id(ctx)
            if self._role_extractor is not None:
                raw_roles = self._role_extractor(ctx)
                user_roles = (
                    frozenset(
                        str(r).strip().lower() for r in raw_roles if r is not None and str(r).strip()
                    )
                    if raw_roles is not None
                    else extract_user_roles(ctx)
                )
            else:
                user_roles = extract_user_roles(ctx)
            user_attrs = extract_user_attributes(ctx)
            for rule in policy.canary_rules:
                if match_canary_rule(
                    rule,
                    user_id=user_id,
                    is_superadmin=is_admin,
                    user_roles=user_roles,
                    user_attributes=user_attrs,
                ):
                    target_id = validate_checkpoint_id(rule.checkpoint_id)
                    source = "canary"
                    break
            rec = await self.store.get(rk, target_id, tenant_scope=ts)
            if rec is None:
                logger.warning(
                    "路由指向的 Checkpoint 不存在，回落 builtin_fallback runtime_key=%s checkpoint_id=%s",
                    rk,
                    target_id,
                )
                return self.build_fallback_ref(rk, tenant_scope=ts, fallback_reason="missing_record")
            fallback_ref = self._apply_epoch_guard(rec, runtime_key=rk, tenant_scope=ts)
            if fallback_ref is not None:
                return fallback_ref
            self.cache.put_if_changed(
                self._cache_key(rk, ts, rec.checkpoint_id),
                rec,
                equals=lambda a, b: a.content_sha256 == b.content_sha256,
            )
            return PinnedCheckpointRef(
                runtime_key=rk,
                checkpoint_id=rec.checkpoint_id,
                checkpoint_sha=rec.content_sha256,
                tenant_scope=ts,
                source=source,
                record=rec,
                is_fallback=False,
            )
        except CheckpointConflictError:
            raise
        except Exception:
            logger.warning(
                "读取 CheckpointStore 异常，自动回落 builtin_fallback runtime_key=%s",
                rk,
                exc_info=True,
            )
            return self.build_fallback_ref(rk, tenant_scope=ts, fallback_reason="store_error")

    async def verify_pinned_checkpoint(
        self,
        pinned: PinnedCheckpointRef,
        *,
        check_epoch: bool = False,
    ) -> CheckpointRecord:
        """校验已锁定（Pin-on-Ingress）引用在存储中仍存在、摘要未篡改（可选校验世代兼容）。"""
        if pinned.is_fallback or pinned.checkpoint_id == BUILTIN_FALLBACK_CHECKPOINT_ID:
            raise CheckpointNotFoundError(
                "builtin_fallback 占位引用无法校验存储中的实体 Checkpoint 记录。",
                runtime_key=pinned.runtime_key,
                checkpoint_id=pinned.checkpoint_id,
            )
        rec = await self.store.get(
            pinned.runtime_key,
            pinned.checkpoint_id,
            tenant_scope=pinned.tenant_scope,
        )
        if rec is None:
            raise CheckpointNotFoundError(
                f"锁定的 Checkpoint {pinned.checkpoint_id} 不存在。",
                runtime_key=pinned.runtime_key,
                checkpoint_id=pinned.checkpoint_id,
            )
        if rec.content_sha256 != pinned.checkpoint_sha:
            raise CheckpointIntegrityError(
                f"锁定的 Checkpoint {pinned.checkpoint_id} SHA-256 校验不一致。",
                runtime_key=pinned.runtime_key,
                checkpoint_id=pinned.checkpoint_id,
            )
        if check_epoch:
            compat = is_checkpoint_epoch_compatible(
                rec,
                current_app_base_commit=self.current_app_base_commit,
                current_app_version=self.current_app_version,
            )
            if compat is False:
                raise CheckpointConflictError(
                    f"锁定的 Checkpoint {pinned.checkpoint_id} 与当前应用世代不兼容。",
                    runtime_key=pinned.runtime_key,
                    checkpoint_id=pinned.checkpoint_id,
                    code="CHECKPOINT_STALE_EPOCH",
                    status_code=409,
                )
        return rec


__all__ = [
    "CheckpointLeaseCache",
    "DefaultCheckpointResolver",
    "InMemoryCheckpointStore",
    "InMemoryEvolveRunStore",
    "StaticDirectoryCheckpointStore",
    "default_is_superadmin",
]
