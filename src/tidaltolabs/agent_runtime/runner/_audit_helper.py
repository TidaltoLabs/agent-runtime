"""单轮审计记录构造纯函数（从 RunnerExecutionSession 拆出以保持模块精简）。"""

from __future__ import annotations

from typing import Any

from tidaltolabs.agent_protocol import (
    TurnAuditRecord,
    TurnAuditStatus,
    TurnSnapshot,
    normalize_guard_source,
)

from tidaltolabs.agent_runtime.runner._checkpoint_helper import extract_snapshot_provenance
from tidaltolabs.agent_runtime.runner.converters import stringify_principal


def build_turn_audit_record(
    *,
    run_id: str,
    conversation_uid: str,
    user_id: str | int,
    principal: Any,
    mode: str,
    snap: TurnSnapshot,
    elapsed_ms: int,
    ttft_ms: int | None,
    was_cancelled: bool,
    timed_out: bool,
    saw_terminal_frame: bool,
    unhandled_exc: Exception | None,
) -> TurnAuditRecord:
    """将单轮快照与执行状态归一化构造为标准 TurnAuditRecord（含 reasoning_tokens 与 P0-E 熔断对齐）。"""
    telem = snap.telemetry or {}
    usage = snap.usage or {}
    err = snap.error or {}
    guard_verdict = telem.get("guardVerdict")
    if was_cancelled or timed_out or snap.status == "cancelled" or snap.phase == "cancelled":
        audit_status: TurnAuditStatus = "cancelled"
    elif snap.status == "awaiting_hitl" or snap.phase == "parked_hitl":
        audit_status = "hitl_paused"
    elif (
        snap.status == "refused"
        or snap.finish_reason in {"guard_blocked", "refused", "policy_refused"}
        or str(guard_verdict or "").lower() in {"block", "refuse", "deny"}
    ):
        audit_status = "refused"
    elif (
        snap.finish_reason in {"circuit_breaker", "error"}
        or not saw_terminal_frame
        or snap.status in {"error", "streaming"}
        or snap.phase == "failed"
        or unhandled_exc is not None
    ):
        # P0-E：circuit_breaker 与 error 在快照层统一为 status="error" / phase="failed"，审计层统一记为 "failed"
        audit_status = "failed"
    else:
        audit_status = "succeeded"

    err_code = err.get("errorCode")
    err_msg = err.get("message")
    reason_detail = snap.reason_detail
    if timed_out and audit_status == "cancelled":
        reason_detail = reason_detail or "TURN_TIMEOUT"
        err_code = err_code or "TURN_TIMEOUT"
        err_msg = err_msg or "轮次执行超过墙钟超时上限"
    if audit_status == "failed" and unhandled_exc is not None:
        err_code = err_code or type(unhandled_exc).__name__
        err_msg = err_msg or str(unhandled_exc)

    subagent_ids = {sub.subagent_id for s in snap.steps for sub in s.subagent_steps if sub.subagent_id}
    tool_call_count = sum(1 for s in snap.steps if not s.is_meta)
    compacted = telem.get("compactedLayers") or []
    tripped = telem.get("breakerTrippedScopes") or []
    guard_lat = telem.get("guardLatencyMs") or 0
    raw_gs = telem.get("guardSource")
    norm_gs = normalize_guard_source(raw_gs) if raw_gs is not None else None
    raw_model_slot = telem.get("modelSlot")
    raw_provider_id = telem.get("providerId")
    raw_fast_lane = telem.get("fastLaneRoute")
    audit_kwargs: dict[str, Any] = extract_snapshot_provenance(snap, telem)
    return TurnAuditRecord(
        run_id=run_id,
        conversation_uid=conversation_uid,
        user_id=str(user_id),
        principal=stringify_principal(principal),
        mode=mode,
        status=audit_status,
        finish_reason=snap.finish_reason,
        reason_detail=reason_detail,
        phase=snap.phase,
        transition_count=len(snap.transitions),
        total_steps=snap.total_steps if snap.total_steps is not None else len(snap.steps),
        tool_call_count=tool_call_count,
        subagent_count=len(subagent_ids),
        latency_ms=snap.total_ms if snap.total_ms is not None else elapsed_ms,
        ttft_ms=ttft_ms,
        prompt_tokens=int(usage.get("promptTokens") or 0),
        completion_tokens=int(usage.get("completionTokens") or 0),
        total_tokens=int(usage.get("totalTokens") or 0),
        cached_tokens=int(usage.get("cachedTokens") or 0),
        reasoning_tokens=int(usage.get("reasoningTokens") or usage.get("reasoning_tokens") or 0),
        model_slot=str(raw_model_slot) if raw_model_slot is not None else None,
        provider_id=str(raw_provider_id) if raw_provider_id is not None else None,
        system1_ready=bool(telem.get("system1Ready") or False),
        guard_verdict=str(guard_verdict) if guard_verdict is not None else None,
        guard_source=norm_gs,
        guard_latency_ms=int(guard_lat),
        fast_lane_route=str(raw_fast_lane) if raw_fast_lane is not None else None,
        compacted_layers=[str(x) for x in compacted] if isinstance(compacted, list) else [],
        tripped_scopes=[str(x) for x in tripped] if isinstance(tripped, list) else [],
        error_code=str(err_code) if err_code is not None else None,
        error_message=str(err_msg) if err_msg is not None else None,
        telemetry=dict(telem),
        **audit_kwargs,
    )


def _is_non_timeout_terminal_written(session: Any) -> bool:
    """判断会话是否已收到终态帧且非 TURN_TIMEOUT 审计已自然成功落库。"""
    if session is None or not session._saw_terminal_frame or session._timeout_audit_state != "written":
        return False
    final_audit = session._final_audit
    return not (
        final_audit is not None and final_audit.status == "cancelled" and final_audit.reason_detail == "TURN_TIMEOUT"
    )
