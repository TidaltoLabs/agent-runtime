"""无表微内核 Checkpoint 与 Evolve 默认实现：租约缓存、内存存储、只读目录存储与解析器。

严守 C55 / C88：本模块零 sqlalchemy / fastapi / git / agent_eval / agent_evolve 依赖，
且严守零 `getattr` 静态架构门禁。
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import threading
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Generic, Literal, TypeVar

from tidaltolabs.agent_runtime._time import utc_now
from tidaltolabs.agent_runtime.checkpoint_ports import (
    BUILTIN_FALLBACK_CHECKPOINT_ID,
    BUILTIN_FALLBACK_SHA256,
    VALID_CHECKPOINT_STATUSES,
    CheckpointOrigin,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    EvolveRunRecord,
    EvolveStage,
    PinnedCheckpointRef,
    RuntimeRoutingPolicy,
    validate_checkpoint_id,
    validate_runtime_key,
    validate_safe_identifier,
    validate_tenant_scope,
)
from tidaltolabs.agent_runtime.errors import (
    CheckpointAccessError,
    CheckpointConflictError,
    CheckpointNotFoundError,
)

logger = logging.getLogger(__name__)

_ValueT = TypeVar("_ValueT")


@dataclass(slots=True)
class _LeaseEntry(Generic[_ValueT]):
    """租约缓存内部条目：记录值、活跃租约计数与是否已退役。"""

    key: str
    value: _ValueT
    lease_count: int = 0
    retired: bool = False


class CheckpointLeaseCache(Generic[_ValueT]):
    """带 `RLock`、有界 LRU 与 `lease_count` 租约计数的无锁热切缓存池。

    语义保证：
    1. 每次 `acquire` 递增对应条目的 `lease_count`，在途任务持有期间即使发生热切或 LRU 淘汰，
       该条目仅被移入退役集合（`retired=True`），不会被破坏或丢弃；
    2. `release` 在 `try/finally` 内严格成对归还（含 `asyncio.CancelledError`），
       退役条目在最后一个租约归还（`lease_count == 0`）时立即释放引用，零内存泄漏。
    """

    def __init__(self, *, max_entries: int = 128) -> None:
        if isinstance(max_entries, bool) or not isinstance(max_entries, int) or max_entries < 1:
            raise ValueError(f"max_entries 必须为 >= 1 的整数: {max_entries!r}")
        self._max_entries = max_entries
        self._lock = threading.RLock()
        self._entries: OrderedDict[str, _LeaseEntry[_ValueT]] = OrderedDict()
        self._retired: dict[int, _LeaseEntry[_ValueT]] = {}

    @property
    def max_entries(self) -> int:
        return self._max_entries

    @property
    def size(self) -> int:
        """当前活跃槽位（未退役）条目数。"""
        with self._lock:
            return len(self._entries)

    @property
    def retired_count(self) -> int:
        """当前已被热切/淘汰但仍被在途任务租约钉住的退役条目数。"""
        with self._lock:
            return len(self._retired)

    @property
    def total_leases(self) -> int:
        """当前所有活跃与退役条目的活跃租约总数。"""
        with self._lock:
            active_total = sum(e.lease_count for e in self._entries.values())
            retired_total = sum(e.lease_count for e in self._retired.values())
            return active_total + retired_total

    def active_leases(self, key: str) -> int:
        """查询指定键（含退役在途实例）的当前租约计数。"""
        with self._lock:
            total = 0
            cur = self._entries.get(key)
            if cur is not None:
                total += cur.lease_count
            for entry in self._retired.values():
                if entry.key == key:
                    total += entry.lease_count
            return total

    def _retire_entry_locked(self, entry: _LeaseEntry[_ValueT]) -> None:
        if entry.retired:
            return
        entry.retired = True
        if entry.lease_count > 0:
            self._retired[id(entry)] = entry

    def _evict_lru_locked(self) -> None:
        """按 LRU 淘汰多余条目：优先淘汰无租约空闲项，极端全忙时退役最旧项等待归还释放。"""
        while len(self._entries) > self._max_entries:
            evicted_key: str | None = None
            for k, entry in self._entries.items():
                if entry.lease_count == 0:
                    evicted_key = k
                    break
            if evicted_key is not None:
                entry = self._entries.pop(evicted_key)
                entry.retired = True
            else:
                _, oldest = self._entries.popitem(last=False)
                self._retire_entry_locked(oldest)

    def put_or_replace(self, key: str, value: _ValueT) -> None:
        """原子热切/写入条目；若旧条目仍在途被租用则平滑退役而非原地修改。"""
        with self._lock:
            old = self._entries.pop(key, None)
            if old is not None:
                self._retire_entry_locked(old)
            self._entries[key] = _LeaseEntry(key=key, value=value, lease_count=0)
            self._entries.move_to_end(key)
            self._evict_lru_locked()

    def put_if_changed(self, key: str, value: _ValueT, *, equals: Callable[[_ValueT, _ValueT], bool]) -> None:
        """仅在键缺失或内容发生变化时热切替换，避免并发同版本请求无谓退役旧槽位。"""
        with self._lock:
            cur = self._entries.get(key)
            if cur is not None and equals(cur.value, value):
                self._entries.move_to_end(key)
                return
            if cur is not None:
                self._entries.pop(key)
                self._retire_entry_locked(cur)
            self._entries[key] = _LeaseEntry(key=key, value=value, lease_count=0)
            self._entries.move_to_end(key)
            self._evict_lru_locked()

    def invalidate(self, key: str) -> bool:
        """失效指定键（在途租约仍持有原实例直至归还）。"""
        with self._lock:
            old = self._entries.pop(key, None)
            if old is None:
                return False
            self._retire_entry_locked(old)
            return True

    def acquire_handle(self, key: str, factory: Callable[[], _ValueT] | None = None) -> _LeaseEntry[_ValueT]:
        """获取指定键的租约句柄（调用方必须在 `try/finally` 中配对调用 `release_handle`）。"""
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                self._entries.move_to_end(key)
                entry.lease_count += 1
                return entry
            if factory is None:
                raise KeyError(f"缓存中不存在键且未提供 factory: {key!r}")
        new_value = factory()
        with self._lock:
            existing = self._entries.get(key)
            if existing is not None:
                self._entries.move_to_end(key)
                existing.lease_count += 1
                return existing
            entry = _LeaseEntry(key=key, value=new_value, lease_count=1)
            self._entries[key] = entry
            self._entries.move_to_end(key)
            self._evict_lru_locked()
            return entry

    def release_handle(self, handle: _LeaseEntry[_ValueT]) -> None:
        """归还租约句柄；若条目已退役且计数归零则立即回收。"""
        with self._lock:
            if handle.lease_count <= 0:
                return
            handle.lease_count -= 1
            if handle.retired and handle.lease_count == 0:
                self._retired.pop(id(handle), None)

    @contextlib.contextmanager
    def lease(self, key: str, factory: Callable[[], _ValueT] | None = None) -> Iterator[_ValueT]:
        """同步上下文管理器：异常与取消安全地借用并归还条目租约。"""
        handle = self.acquire_handle(key, factory=factory)
        try:
            yield handle.value
        finally:
            self.release_handle(handle)

    @contextlib.asynccontextmanager
    async def async_lease(self, key: str, factory: Callable[[], _ValueT] | None = None) -> AsyncIterator[_ValueT]:
        """异步上下文管理器：在 `CancelledError` / 异常路径严格归还租约。"""
        handle = self.acquire_handle(key, factory=factory)
        try:
            yield handle.value
        finally:
            self.release_handle(handle)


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

    async def list_checkpoints(
        self,
        runtime_key: str,
        *,
        tenant_scope: str = "global",
        status: CheckpointStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CheckpointRecord]:
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        async with self._lock:
            items = [
                rec
                for (r_k, t_s, _), rec in self._records.items()
                if r_k == rk and t_s == ts and (status is None or rec.status == status)
            ]
        items.sort(key=lambda r: (r.created_at, r.checkpoint_id), reverse=True)
        safe_offset = max(0, int(offset))
        safe_limit = max(0, int(limit))
        return items[safe_offset : safe_offset + safe_limit]

    async def update_review(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        status: CheckpointStatus,
        review_note: str | None = None,
        reviewed_by: str | None = None,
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

    async def list_checkpoints(
        self,
        runtime_key: str,
        *,
        tenant_scope: str = "global",
        status: CheckpointStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CheckpointRecord]:
        rk = validate_runtime_key(runtime_key)
        ts = validate_tenant_scope(tenant_scope)
        rt_dir = self._safe_child(rk)
        if not rt_dir.exists() or not rt_dir.is_dir():
            return []
        items: list[CheckpointRecord] = []
        for entry in sorted(rt_dir.iterdir(), reverse=True):
            if not entry.is_dir() or entry.is_symlink():
                continue
            try:
                cid = validate_checkpoint_id(entry.name)
            except ValueError:
                continue
            rec = self._read_record_dir(rk, cid, ts)
            if rec is None or rec.tenant_scope != ts:
                continue
            if status is not None and rec.status != status:
                continue
            items.append(rec)
        safe_offset = max(0, int(offset))
        safe_limit = max(0, int(limit))
        return items[safe_offset : safe_offset + safe_limit]

    async def update_review(
        self,
        runtime_key: str,
        checkpoint_id: str,
        *,
        status: CheckpointStatus,
        review_note: str | None = None,
        reviewed_by: str | None = None,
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


class InMemoryEvolveRunStore:
    """内置零 DB 内存 `EvolveRunStore` 实现（线程/协程安全）。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._runs: dict[str, EvolveRunRecord] = {}

    async def create_run(self, record: EvolveRunRecord) -> EvolveRunRecord:
        async with self._lock:
            if record.evolve_run_id in self._runs:
                raise CheckpointConflictError(
                    f"演进运行 {record.evolve_run_id} 已存在。",
                    runtime_key=record.runtime_key,
                )
            self._runs[record.evolve_run_id] = record
            return record

    async def get_run(self, evolve_run_id: str) -> EvolveRunRecord | None:
        eid = validate_safe_identifier(evolve_run_id, field_name="evolve_run_id")
        async with self._lock:
            return self._runs.get(eid)

    async def update_run(self, record: EvolveRunRecord) -> EvolveRunRecord:
        async with self._lock:
            if record.evolve_run_id not in self._runs:
                raise CheckpointNotFoundError(
                    f"演进运行 {record.evolve_run_id} 不存在。",
                    runtime_key=record.runtime_key,
                )
            self._runs[record.evolve_run_id] = record
            return record

    async def list_runs(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[EvolveRunRecord]:
        async with self._lock:
            items = list(self._runs.values())
        if runtime_key is not None:
            items = [r for r in items if r.runtime_key == runtime_key]
        if tenant_scope is not None:
            items = [r for r in items if r.tenant_scope == tenant_scope]
        if app_version is not None:
            items = [r for r in items if r.app_version == app_version]
        if stage is not None:
            items = [r for r in items if r.stage == stage]
        items.sort(key=lambda r: (r.started_at, r.evolve_run_id), reverse=True)
        safe_offset = max(0, int(offset))
        safe_limit = max(0, int(limit))
        return items[safe_offset : safe_offset + safe_limit]


def _check_admin_principal_obj(principal: Any) -> bool:
    """检查非 Mapping 主体对象上的显式超管标记（零 getattr）。"""
    try:
        if principal.is_superadmin is True:
            return True
    except AttributeError:
        pass
    try:
        if str(principal.role or "").strip().lower() == "superadmin":
            return True
    except AttributeError:
        pass
    try:
        roles = principal.roles
    except AttributeError:
        roles = None
    if isinstance(roles, (list, tuple, set, frozenset)):
        return any(str(r).strip().lower() == "superadmin" for r in roles)
    return False


def default_is_superadmin(ctx: Any) -> bool:
    """默认超管判定（Fail-Closed）：仅显式标记 `is_superadmin=True` 或角色为 superadmin 时放行。"""
    if ctx is None:
        return False
    if isinstance(ctx, Mapping):
        if ctx.get("is_superadmin") is True:
            return True
        principal: Any = ctx.get("principal")
    else:
        try:
            if ctx.is_superadmin is True:
                return True
        except AttributeError:
            pass
        try:
            principal = ctx.principal
        except AttributeError:
            principal = ctx

    if isinstance(principal, Mapping):
        if principal.get("is_superadmin") is True or principal.get("isSuperadmin") is True:
            return True
        if str(principal.get("role") or "").strip().lower() == "superadmin":
            return True
        roles = principal.get("roles")
        if isinstance(roles, (list, tuple, set, frozenset)):
            return any(str(r).strip().lower() == "superadmin" for r in roles)
        return False
    if isinstance(principal, str):
        return principal.strip().lower() == "superadmin"
    if principal is not None:
        return _check_admin_principal_obj(principal)
    return False


def _extract_user_id(ctx: Any) -> str:
    if isinstance(ctx, Mapping):
        return str(ctx.get("user_id") or "")
    try:
        return str(ctx.user_id or "")
    except AttributeError:
        return ""


def _match_canary_rule(rule: Mapping[str, Any], *, user_id: str, is_superadmin: bool) -> bool:
    if bool(rule.get("superadminOnly") or rule.get("superadmin_only")) and is_superadmin:
        return True
    raw_users = rule.get("userIds") if "userIds" in rule else rule.get("user_ids")
    if isinstance(raw_users, (list, tuple, set, frozenset)) and user_id and user_id in {str(u) for u in raw_users}:
        return True
    raw_pct = rule.get("percent")
    if isinstance(raw_pct, int) and not isinstance(raw_pct, bool) and raw_pct > 0 and user_id:
        bucket = int(hashlib.sha256(user_id.encode("utf-8")).hexdigest()[:8], 16) % 100
        return bucket < min(100, raw_pct)
    return False


class DefaultCheckpointResolver:
    """默认 `CheckpointResolver` 实现：支持超管显式覆盖鉴权、灰度分流、租约缓存与故障回落。"""

    def __init__(
        self,
        store: CheckpointStore,
        *,
        is_superadmin: Callable[[Any], bool] | None = None,
        cache: CheckpointLeaseCache[CheckpointRecord] | None = None,
        fallback_checkpoint_id: str = BUILTIN_FALLBACK_CHECKPOINT_ID,
        fallback_sha256: str = BUILTIN_FALLBACK_SHA256,
    ) -> None:
        self.store = store
        self._is_superadmin = is_superadmin or default_is_superadmin
        self.cache: CheckpointLeaseCache[CheckpointRecord] = cache or CheckpointLeaseCache()
        self.fallback_checkpoint_id = validate_checkpoint_id(fallback_checkpoint_id)
        self.fallback_sha256 = fallback_sha256

    def build_fallback_ref(self, runtime_key: str, *, tenant_scope: str = "global") -> PinnedCheckpointRef:
        """构造存储故障或未配置基线时的确定性 `builtin_fallback` 引用。"""
        return PinnedCheckpointRef(
            runtime_key=runtime_key,
            checkpoint_id=self.fallback_checkpoint_id,
            checkpoint_sha=self.fallback_sha256,
            tenant_scope=tenant_scope,
            source="builtin_fallback",
            record=None,
            is_fallback=True,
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
            norm_explicit = validate_checkpoint_id(explicit_id)
            if not is_admin:
                raise CheckpointAccessError(
                    "普通用户禁止显式指定 checkpoint_id 覆盖运行时版本。",
                    runtime_key=rk,
                    checkpoint_id=norm_explicit,
                )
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
                return self.build_fallback_ref(rk, tenant_scope=ts)
            if rec is None:
                raise CheckpointNotFoundError(
                    f"显式指定的 Checkpoint {norm_explicit} 不存在。",
                    runtime_key=rk,
                    checkpoint_id=norm_explicit,
                )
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
                return self.build_fallback_ref(rk, tenant_scope=ts)
            target_id = policy.active_checkpoint_id
            source: Literal["canary", "active"] = "active"
            user_id = _extract_user_id(ctx)
            for rule in policy.canary_rules:
                if not isinstance(rule, Mapping):
                    continue
                cand_id = rule.get("checkpointId") or rule.get("checkpoint_id")
                if not isinstance(cand_id, str) or not cand_id:
                    continue
                if _match_canary_rule(rule, user_id=user_id, is_superadmin=is_admin):
                    target_id = validate_checkpoint_id(cand_id)
                    source = "canary"
                    break
            rec = await self.store.get(rk, target_id, tenant_scope=ts)
            if rec is None:
                logger.warning(
                    "路由指向的 Checkpoint 不存在，回落 builtin_fallback runtime_key=%s checkpoint_id=%s",
                    rk,
                    target_id,
                )
                return self.build_fallback_ref(rk, tenant_scope=ts)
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
        except Exception:
            logger.warning(
                "读取 CheckpointStore 异常，自动回落 builtin_fallback runtime_key=%s",
                rk,
                exc_info=True,
            )
            return self.build_fallback_ref(rk, tenant_scope=ts)


__all__ = [
    "CheckpointLeaseCache",
    "DefaultCheckpointResolver",
    "InMemoryCheckpointStore",
    "InMemoryEvolveRunStore",
    "StaticDirectoryCheckpointStore",
    "default_is_superadmin",
]
