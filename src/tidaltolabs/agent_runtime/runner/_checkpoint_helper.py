"""Pin-on-Ingress Checkpoint 解析、HITL 恢复锁定与帧/快照溯源打标辅助模块。

严守零 `getattr` 静态架构门禁，并保持与 v1.2.0 / v1.3.0 双版本 `agent-protocol` 兼容。
"""

from __future__ import annotations

import logging
from collections import OrderedDict
from collections.abc import Mapping
from typing import Any

from tidaltolabs.agent_protocol import (
    DonePayload,
    RunStartedPayload,
    SseEventFrame,
    TurnSnapshot,
)

from tidaltolabs.agent_runtime.checkpoint_ports import (
    BUILTIN_FALLBACK_CHECKPOINT_ID,
    CheckpointResolver,
    PinnedCheckpointRef,
    default_is_superadmin,
    validate_checkpoint_id,
    validate_runtime_key,
)
from tidaltolabs.agent_runtime.checkpoint_stores import CheckpointLeaseCache
from tidaltolabs.agent_runtime.errors import (
    CheckpointAccessError,
    CheckpointIntegrityError,
    CheckpointNotFoundError,
    RuntimeErrorBase,
)
from tidaltolabs.agent_runtime.ports import TurnHistoryPort

logger = logging.getLogger(__name__)


def extract_hitl_request_id(hitl_resolution: Any) -> str | None:
    """从 HITL 回执对象或字典安全提取 `request_id`（零 getattr）。"""
    if hitl_resolution is None:
        return None
    if isinstance(hitl_resolution, Mapping):
        val = hitl_resolution.get("request_id") or hitl_resolution.get("requestId")
        return str(val) if isinstance(val, str) and val else None
    try:
        val = hitl_resolution.request_id
    except AttributeError:
        return None
    return str(val) if isinstance(val, str) and val else None


def extract_resolver_store(resolver: CheckpointResolver | None) -> Any:
    """安全提取解析器上的 `store` 引用（零 getattr）。"""
    if resolver is None:
        return None
    try:
        return resolver.store  # type: ignore[attr-defined]
    except AttributeError:
        return None


def extract_resolver_cache(resolver: CheckpointResolver | None) -> Any:
    """安全提取解析器上的 `cache` 引用（零 getattr）。"""
    if resolver is None:
        return None
    try:
        return resolver.cache  # type: ignore[attr-defined]
    except AttributeError:
        return None


def _is_superadmin_for_resolver(resolver: CheckpointResolver, ctx: Any) -> bool:
    """优先调用公开 `CheckpointResolver.is_superadmin`，旧自定义实现回落 `_is_superadmin` 或默认判定。"""
    try:
        public_fn = resolver.is_superadmin
    except AttributeError:
        public_fn = None
    if callable(public_fn):
        return bool(public_fn(ctx))
    try:
        check_fn = resolver._is_superadmin  # type: ignore[attr-defined]
    except AttributeError:
        return default_is_superadmin(ctx)
    if callable(check_fn):
        return bool(check_fn(ctx))
    return default_is_superadmin(ctx)


async def _verify_pinned_ref(
    store: Any,
    ref: PinnedCheckpointRef,
    *,
    tenant_scope: str,
    resolver: CheckpointResolver | None = None,
) -> PinnedCheckpointRef:
    """校验非 `builtin_fallback` 锁定引用在存储中仍存在且 SHA-256 一致（严禁吞错或静默降级）。"""
    is_fb = ref.is_fallback or ref.checkpoint_id == BUILTIN_FALLBACK_CHECKPOINT_ID
    if is_fb or (store is None and resolver is None):
        if is_fb == ref.is_fallback and ref.tenant_scope == tenant_scope:
            return ref
        return PinnedCheckpointRef(
            runtime_key=ref.runtime_key,
            checkpoint_id=ref.checkpoint_id,
            checkpoint_sha=ref.checkpoint_sha,
            tenant_scope=tenant_scope,
            source=ref.source,
            record=ref.record,
            is_fallback=is_fb,
        )
    target_ref = (
        ref
        if ref.tenant_scope == tenant_scope and not ref.is_fallback
        else PinnedCheckpointRef(
            runtime_key=ref.runtime_key,
            checkpoint_id=ref.checkpoint_id,
            checkpoint_sha=ref.checkpoint_sha,
            tenant_scope=tenant_scope,
            source=ref.source,
            record=ref.record,
            is_fallback=False,
        )
    )
    verify_fn: Any = None
    if resolver is not None:
        try:
            verify_fn = resolver.verify_pinned_checkpoint
        except AttributeError:
            verify_fn = None
    if callable(verify_fn):
        rec = await verify_fn(target_ref)
        return PinnedCheckpointRef(
            runtime_key=target_ref.runtime_key,
            checkpoint_id=target_ref.checkpoint_id,
            checkpoint_sha=target_ref.checkpoint_sha,
            tenant_scope=tenant_scope,
            source=target_ref.source,
            record=rec,
            is_fallback=False,
        )
    if store is None:
        return target_ref
    rec = await store.get(target_ref.runtime_key, target_ref.checkpoint_id, tenant_scope=tenant_scope)
    if rec is None:
        raise CheckpointNotFoundError(
            f"HITL 暂停轮次锁定的 Checkpoint {target_ref.checkpoint_id} 不存在。",
            runtime_key=target_ref.runtime_key,
            checkpoint_id=target_ref.checkpoint_id,
        )
    if rec.content_sha256 != target_ref.checkpoint_sha:
        raise CheckpointIntegrityError(
            f"HITL 暂停轮次锁定的 Checkpoint {target_ref.checkpoint_id} SHA-256 校验不一致。",
            runtime_key=target_ref.runtime_key,
            checkpoint_id=target_ref.checkpoint_id,
        )
    return PinnedCheckpointRef(
        runtime_key=target_ref.runtime_key,
        checkpoint_id=target_ref.checkpoint_id,
        checkpoint_sha=target_ref.checkpoint_sha,
        tenant_scope=tenant_scope,
        source=target_ref.source,
        record=rec,
        is_fallback=False,
    )


async def find_paused_checkpoint_pin(
    *,
    history: TurnHistoryPort | None,
    resolver: CheckpointResolver | None,
    hitl_pins: OrderedDict[tuple[str, str], PinnedCheckpointRef],
    conversation_uid: str,
    user_id: str | int,
    request_id: str | None,
    fallback_runtime_key: str,
    tenant_scope: str,
) -> PinnedCheckpointRef | None:
    """HITL 恢复时先执行属主校验，再查 LRU 缓存与持久化暂停消息并严格核验存在性与 SHA-256。"""
    recent: list[Any] = []
    if history is not None:
        try:
            recent = list(await history.get_recent_messages(conversation_uid, limit=20, user_id=user_id))
        except (RuntimeErrorBase, PermissionError):
            raise
        except Exception:
            logger.warning(
                "HITL 恢复读取历史消息以锁定 Checkpoint 失败 conversation_uid=%s",
                conversation_uid,
                exc_info=True,
            )
            return None

    store = extract_resolver_store(resolver)
    if request_id:
        cached_pin = hitl_pins.get((conversation_uid, request_id))
        if cached_pin is not None:
            return await _verify_pinned_ref(
                store,
                cached_pin,
                tenant_scope=cached_pin.tenant_scope,
                resolver=resolver,
            )
    if not recent:
        return None

    for msg in reversed(recent):
        if msg.role != "assistant":
            continue
        meta = msg.metadata if isinstance(msg.metadata, dict) else {}
        raw_snap = meta.get("turnSnapshot")
        snap: dict[str, Any] = raw_snap if isinstance(raw_snap, dict) else {}
        raw_pending = snap.get("pendingHitl")
        pending: dict[str, Any] | None = raw_pending if isinstance(raw_pending, dict) else None
        matches_req = bool(
            request_id
            and pending is not None
            and str(pending.get("requestId") or pending.get("request_id") or "") == request_id
        )
        if request_id:
            is_paused = matches_req
        else:
            is_paused = (
                str(snap.get("status") or "") == "awaiting_hitl"
                or str(snap.get("phase") or "") == "parked_hitl"
                or pending is not None
            )
        if not is_paused:
            continue
        raw_pin = meta.get("pinnedCheckpoint")
        pin_meta: dict[str, Any] = raw_pin if isinstance(raw_pin, dict) else {}
        raw_telem = snap.get("telemetry")
        telem: dict[str, Any] = raw_telem if isinstance(raw_telem, dict) else {}
        rk = pin_meta.get("runtimeKey") or snap.get("runtimeKey") or telem.get("runtimeKey")
        cid = pin_meta.get("checkpointId") or snap.get("checkpointId") or telem.get("checkpointId")
        sha = pin_meta.get("checkpointSha") or snap.get("checkpointSha") or telem.get("checkpointSha")
        if isinstance(cid, str) and cid and isinstance(sha, str) and sha:
            try:
                eff_rk = (
                    validate_runtime_key(rk)
                    if isinstance(rk, str) and rk
                    else validate_runtime_key(fallback_runtime_key)
                )
                norm_cid = validate_checkpoint_id(cid)
            except ValueError as exc:
                raise CheckpointIntegrityError(
                    f"持久化 HITL Checkpoint 标识非法: {exc}",
                    runtime_key=fallback_runtime_key,
                ) from exc
            ref = PinnedCheckpointRef(
                runtime_key=eff_rk,
                checkpoint_id=norm_cid,
                checkpoint_sha=sha,
                tenant_scope=tenant_scope,
                source="pinned_resume",
                record=None,
                is_fallback=norm_cid == BUILTIN_FALLBACK_CHECKPOINT_ID,
            )
            return await _verify_pinned_ref(store, ref, tenant_scope=tenant_scope, resolver=resolver)
    return None


def remember_hitl_pin(
    hitl_pins: OrderedDict[tuple[str, str], PinnedCheckpointRef],
    *,
    conversation_uid: str,
    request_id: str | None,
    pinned: PinnedCheckpointRef | None,
    max_entries: int = 4096,
) -> None:
    """在 HITL 暂停时有界记录原轮次 Checkpoint 锁定引用（兼容空正文不落库场景）。"""
    if pinned is None or not request_id:
        return
    key = (conversation_uid, request_id)
    hitl_pins[key] = pinned
    hitl_pins.move_to_end(key)
    while len(hitl_pins) > max_entries:
        hitl_pins.popitem(last=False)


def _provenance_updates(payload: Any, pinned: PinnedCheckpointRef, fields: Mapping[str, Any]) -> dict[str, Any]:
    """按目标 Pydantic 模型可用字段补齐空缺的溯源三元组（防覆写，零 getattr）。"""
    updates: dict[str, Any] = {}
    if "runtime_key" in fields:
        try:
            cur_rk = payload.runtime_key
        except AttributeError:
            cur_rk = None
        if cur_rk is None:
            updates["runtime_key"] = pinned.runtime_key
    if "checkpoint_id" in fields:
        try:
            cur_cid = payload.checkpoint_id
        except AttributeError:
            cur_cid = None
        if cur_cid is None:
            updates["checkpoint_id"] = pinned.checkpoint_id
    if "checkpoint_sha" in fields:
        try:
            cur_sha = payload.checkpoint_sha
        except AttributeError:
            cur_sha = None
        if cur_sha is None:
            updates["checkpoint_sha"] = pinned.checkpoint_sha
    return updates


def stamp_frame_provenance(frame: SseEventFrame, pinned: PinnedCheckpointRef | None) -> SseEventFrame:
    """在启用 Pin-on-Ingress 时向 `run_started` 与 `done` 帧焊入不可变 Checkpoint 溯源信息。"""
    if pinned is None:
        return frame
    payload = frame.payload
    if isinstance(payload, RunStartedPayload):
        updates = _provenance_updates(payload, pinned, RunStartedPayload.model_fields)
        if updates:
            return frame.model_copy(update={"payload": payload.model_copy(update=updates)})
        return frame
    if isinstance(payload, DonePayload):
        telem = dict(payload.telemetry) if isinstance(payload.telemetry, Mapping) else {}
        telem.setdefault("runtimeKey", pinned.runtime_key)
        telem.setdefault("checkpointId", pinned.checkpoint_id)
        telem.setdefault("checkpointSha", pinned.checkpoint_sha)
        done_updates = _provenance_updates(payload, pinned, DonePayload.model_fields)
        done_updates["telemetry"] = telem
        return frame.model_copy(update={"payload": payload.model_copy(update=done_updates)})
    return frame


def stamp_snapshot_provenance(snap: TurnSnapshot, pinned: PinnedCheckpointRef | None) -> TurnSnapshot:
    """在启用 Pin-on-Ingress 时将三元组溯源信息焊死到持久化 TurnSnapshot。"""
    if pinned is None:
        return snap
    telem = dict(snap.telemetry) if isinstance(snap.telemetry, Mapping) else {}
    telem.setdefault("runtimeKey", pinned.runtime_key)
    telem.setdefault("checkpointId", pinned.checkpoint_id)
    telem.setdefault("checkpointSha", pinned.checkpoint_sha)
    snap_updates = _provenance_updates(snap, pinned, TurnSnapshot.model_fields)
    snap_updates["telemetry"] = telem
    return snap.model_copy(update=snap_updates)


def extract_snapshot_provenance(snap: TurnSnapshot, telem: Mapping[str, Any]) -> dict[str, str]:
    """从快照顶层字段（v1.3.0+）或 telemetry（v1.2.0 兼容）安全提取溯源三元组（零 getattr）。"""
    out: dict[str, str] = {}
    fields = TurnSnapshot.model_fields
    for attr_name, telem_key in (
        ("runtime_key", "runtimeKey"),
        ("checkpoint_id", "checkpointId"),
        ("checkpoint_sha", "checkpointSha"),
    ):
        val: Any = None
        if attr_name in fields:
            try:
                if attr_name == "runtime_key":
                    val = snap.runtime_key
                elif attr_name == "checkpoint_id":
                    val = snap.checkpoint_id
                else:
                    val = snap.checkpoint_sha
            except AttributeError:
                val = None
        if val is None:
            val = telem.get(telem_key)
        if val is not None:
            out[attr_name] = str(val)
    return out


async def resolve_checkpoint_for_turn(
    *,
    resolver: CheckpointResolver | None,
    history: TurnHistoryPort | None,
    hitl_pins: OrderedDict[tuple[str, str], PinnedCheckpointRef],
    default_runtime_key: str | None,
    default_tenant_scope: str,
    conversation_uid: str,
    user_id: str | int,
    username: str,
    mode: str,
    principal: Any,
    hitl_resolution: Any,
    runtime_key: str | None,
    explicit_checkpoint_id: str | None,
    tenant_scope: str | None,
    pinned_checkpoint: PinnedCheckpointRef | None,
) -> PinnedCheckpointRef | None:
    """在入口处解析并校验 Checkpoint（未配置 `checkpoint_resolver` 时返回 `None`）。"""
    if pinned_checkpoint is not None:
        return pinned_checkpoint
    if resolver is None:
        return None
    base_rk = validate_runtime_key(default_runtime_key or mode)
    eff_rk = validate_runtime_key(runtime_key) if runtime_key is not None else base_rk
    eff_ts = tenant_scope or default_tenant_scope
    ctx = {
        "user_id": user_id,
        "username": username,
        "mode": mode,
        "principal": principal,
        "conversation_uid": conversation_uid,
    }
    if runtime_key is not None and eff_rk != base_rk and not _is_superadmin_for_resolver(resolver, ctx):
        raise CheckpointAccessError(
            "普通用户禁止切换目标 runtime_key。",
            runtime_key=eff_rk,
        )
    resumed_pin: PinnedCheckpointRef | None = None
    if hitl_resolution is not None:
        resumed_pin = await find_paused_checkpoint_pin(
            history=history,
            resolver=resolver,
            hitl_pins=hitl_pins,
            conversation_uid=conversation_uid,
            user_id=user_id,
            request_id=extract_hitl_request_id(hitl_resolution),
            fallback_runtime_key=eff_rk,
            tenant_scope=eff_ts,
        )
    if explicit_checkpoint_id is not None:
        if resumed_pin is not None:
            if not _is_superadmin_for_resolver(resolver, ctx):
                raise CheckpointAccessError(
                    "普通用户禁止显式指定 checkpoint_id 覆盖运行时版本。",
                    runtime_key=eff_rk,
                )
            norm_explicit = validate_checkpoint_id(explicit_checkpoint_id)
            if norm_explicit != resumed_pin.checkpoint_id:
                raise CheckpointAccessError(
                    "HITL 恢复期间禁止切换 Checkpoint 版本。",
                    runtime_key=eff_rk,
                    checkpoint_id=norm_explicit,
                )
            return resumed_pin
        return await resolver.resolve(eff_rk, ctx, explicit_id=explicit_checkpoint_id, tenant_scope=eff_ts)
    if resumed_pin is not None:
        return resumed_pin
    return await resolver.resolve(eff_rk, ctx, explicit_id=None, tenant_scope=eff_ts)


def acquire_checkpoint_lease(
    resolver: CheckpointResolver | None,
    pinned: PinnedCheckpointRef | None,
) -> tuple[CheckpointLeaseCache[Any], Any] | None:
    """在 Turn 执行期间为已锁定的 Checkpoint 记录申请租约句柄（异常/取消路径配对归还）。"""
    if pinned is None or pinned.record is None:
        return None
    maybe_cache = extract_resolver_cache(resolver)
    if not isinstance(maybe_cache, CheckpointLeaseCache):
        return None
    cache_key = f"{pinned.runtime_key}:{pinned.tenant_scope}:{pinned.checkpoint_id}"
    pinned_record = pinned.record
    return maybe_cache, maybe_cache.acquire_handle(cache_key, factory=lambda: pinned_record)


def release_checkpoint_lease(lease: tuple[CheckpointLeaseCache[Any], Any] | None) -> None:
    """安全归还租约句柄。"""
    if lease is not None:
        lease[0].release_handle(lease[1])


__all__ = [
    "acquire_checkpoint_lease",
    "extract_hitl_request_id",
    "extract_resolver_cache",
    "extract_snapshot_provenance",
    "find_paused_checkpoint_pin",
    "release_checkpoint_lease",
    "remember_hitl_pin",
    "resolve_checkpoint_for_turn",
    "stamp_frame_provenance",
    "stamp_snapshot_provenance",
]
