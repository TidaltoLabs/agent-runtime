"""agent-core 事件与通用产物载荷 -> agent-protocol 标准 SseEventFrame 映射器。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Literal

from tidaltolabs.agent_protocol import (
    ArtifactRef,
    AsyncTaskCreatedPayload,
    AsyncTaskUpdatedPayload,
    ChartArtifactPayload,
    ContentDeltaPayload,
    ContentResetPayload,
    ContextCompactedPayload,
    CustomArtifactPayload,
    DonePayload,
    ErrorPayload,
    EvidenceMetaPayload,
    EvidenceTablePayload,
    HitlFormField,
    HitlKind,
    HitlOption,
    HitlRequestEventPayload,
    PhaseChangedPayload,
    RunStartedPayload,
    SseEventFrame,
    SseEventPayload,
    SseEventType,
    StepEndPayload,
    StepRetryPayload,
    StepStartPayload,
    SubagentStepPayload,
    TaskStatus,
    ThinkingDeltaPayload,
    TurnPhase,
)

DoneFinishReason = Literal[
    "stop",
    "max_steps",
    "cancelled",
    "hitl_paused",
    "refused",
    "disambiguation_required",
    "circuit_breaker",
]

_VALID_DONE_REASONS = frozenset(
    {
        "stop",
        "max_steps",
        "cancelled",
        "hitl_paused",
        "refused",
        "disambiguation_required",
        "circuit_breaker",
    }
)
_VALID_TASK_STATUSES = frozenset({"queued", "running", "succeeded", "failed", "cancelled", "interrupted", "expired"})


def _as_int(val: Any) -> int:
    if isinstance(val, bool) or val is None:
        return 0
    return int(val)


def _first_present(mapping: Mapping[str, Any], *keys: str) -> Any:
    """按优先级提取首个非空或显式存在的字段值，兼容驼峰/蛇形与历史别名。"""
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    for key in keys:
        if key in mapping:
            return mapping[key]
    return None


def map_finish_reason(
    raw_reason: str | None,
    *,
    reason_overrides: Mapping[str, DoneFinishReason] | None = None,
) -> DoneFinishReason:
    """将内核或业务编排器结束原因归一映射为 `DonePayload.finish_reason` 合法枚举。"""
    norm = str(raw_reason or "stop").strip()
    if reason_overrides and norm in reason_overrides:
        override = reason_overrides[norm]
        if override in _VALID_DONE_REASONS:
            return override
    if norm == "out_of_scope":
        return "refused"
    if norm == "max_iterations":
        return "max_steps"
    if norm in _VALID_DONE_REASONS:
        return norm  # type: ignore[return-value]
    return "stop"


def to_protocol_usage(usage: Mapping[str, Any] | None) -> dict[str, int]:
    """将蛇形/驼峰混合的 Token usage 统计统一归一化为标准 camelCase 协议字典。"""
    u = usage or {}
    return {
        "promptTokens": _as_int(u.get("promptTokens") if "promptTokens" in u else u.get("prompt_tokens")),
        "completionTokens": _as_int(
            u.get("completionTokens") if "completionTokens" in u else u.get("completion_tokens")
        ),
        "totalTokens": _as_int(u.get("totalTokens") if "totalTokens" in u else u.get("total_tokens")),
        "cachedTokens": _as_int(u.get("cachedTokens") if "cachedTokens" in u else u.get("cached_tokens")),
    }


def to_protocol_task_card(card: Mapping[str, Any]) -> dict[str, Any]:
    """将内部异步任务卡片字典归一化为符合 `AsyncTaskCreatedPayload` 的 camelCase 载荷。"""
    raw_status = str(card.get("status") or "queued").strip().lower()
    norm_status = "queued" if raw_status == "pending" else raw_status
    if norm_status not in _VALID_TASK_STATUSES:
        norm_status = "queued"
    summary_raw = card.get("summaryPayload") if "summaryPayload" in card else card.get("summary_payload")
    out: dict[str, Any] = {
        "taskUid": str(card.get("taskUid") or card.get("task_uid") or ""),
        "taskType": str(card.get("taskType") or card.get("task_type") or "data_export_excel"),
        "title": str(card.get("title") or "异步任务"),
        "status": norm_status,
        "summaryPayload": dict(summary_raw or {}),
    }
    passthrough_pairs = (
        ("progressStage", "progress_stage"),
        ("progressPct", "progress_pct"),
        ("fileName", "file_name"),
        ("fileMime", "file_mime"),
        ("fileSizeBytes", "file_size_bytes"),
        ("rowCount", "row_count"),
        ("truncated", "truncated"),
        ("conversationUid", "conversation_uid"),
        ("errorMessage", "error_message"),
        ("expiresAt", "expires_at"),
        ("triggerSource", "trigger_source"),
    )
    for camel_k, snake_k in passthrough_pairs:
        if camel_k in card and card[camel_k] is not None:
            out[camel_k] = card[camel_k]
        elif snake_k in card and card[snake_k] is not None:
            out[camel_k] = card[snake_k]
    return out


def to_protocol_chart(chart: Mapping[str, Any]) -> dict[str, Any]:
    """将内部图表载荷转换为符合 `ChartArtifactPayload` 契约的规范 camelCase 字典。"""
    out: dict[str, Any] = {
        "chartId": str(chart.get("chartId") or chart.get("chart_id") or "ch_1"),
        "chartType": str(chart.get("chartType") or chart.get("chart_type") or "echarts"),
        "title": str(chart.get("title") or "数据图表"),
        "option": dict(chart.get("option") or {}),
    }
    diag = chart.get("diagramCode") if "diagramCode" in chart else chart.get("diagram_code")
    if diag is not None:
        out["diagramCode"] = diag
    for opt_k in ("caption", "theme", "echartsTheme"):
        if opt_k in chart and chart[opt_k] is not None:
            out[opt_k] = chart[opt_k]
    if "echartsTheme" not in out and chart.get("echarts_theme") is not None:
        out["echartsTheme"] = chart["echarts_theme"]
    return out


def to_protocol_table(tbl: Mapping[str, Any], table_id: str) -> dict[str, Any]:
    """将内部结果表载荷转换为符合 `EvidenceTablePayload` 契约的单帧单表规范字典。

    按 M29/M30 协议收口规则，顶层仅保留规范字段；`exportTicket`/`scopeCode`/`scopeName`
    （兼容入参 `export_ticket`/`scope_code`/`scope_name`/`spaceCode`/`space_code`/`spaceName`/`space_name`）
    仅在非 `None` 时合并写入 `metadata`。
    """
    raw_rows = list(tbl.get("rows") or [])
    raw_total = tbl.get("totalRows") if "totalRows" in tbl else tbl.get("total_rows")
    raw_masked = tbl.get("maskedColumns") if "maskedColumns" in tbl else tbl.get("masked_columns")
    raw_meta = tbl.get("metadata")
    metadata: dict[str, Any] = dict(raw_meta) if isinstance(raw_meta, Mapping) else {}

    export_ticket = _first_present(tbl, "exportTicket", "export_ticket")
    scope_code = _first_present(tbl, "scopeCode", "scope_code", "spaceCode", "space_code")
    scope_name = _first_present(tbl, "scopeName", "scope_name", "spaceName", "space_name")
    if export_ticket is not None:
        metadata["exportTicket"] = export_ticket
    if scope_code is not None:
        metadata["scopeCode"] = scope_code
    if scope_name is not None:
        metadata["scopeName"] = scope_name

    return {
        "tableId": str(tbl.get("tableId") or tbl.get("table_id") or table_id),
        "title": str(tbl.get("title") or "数据明细表"),
        "columns": [str(c) for c in (tbl.get("columns") or [])],
        "rows": raw_rows,
        "totalRows": int(raw_total if raw_total is not None else len(raw_rows)),
        "truncated": bool(tbl.get("truncated", False)),
        "maskedColumns": [str(c) for c in (raw_masked or [])],
        "metadata": metadata,
    }


class EventToFrameMapper:
    """有状态的单轮强类型 `SseEventFrame` 映射与序号生成器，供宿主网关零样板代码发射标准事件帧。"""

    def __init__(self, run_id: str = "", *, initial_seq: int = 0) -> None:
        self.run_id = run_id
        self._seq = max(0, int(initial_seq))

    @property
    def current_seq(self) -> int:
        return self._seq

    def next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def frame(self, event: SseEventType, payload: SseEventPayload) -> SseEventFrame:
        """包装并递增单轮连续序号构造强类型 `SseEventFrame`，自动对齐 `payload.seq`。"""
        seq = self.next_seq()
        synced_payload = payload.model_copy(update={"seq": seq})
        return SseEventFrame(
            event=event,
            seq=seq,
            payload=synced_payload,
        )

    def run_started(
        self,
        *,
        run_id: str | None = None,
        conversation_uid: str,
        mode: str,
        resumed_from_seq: int | None = None,
    ) -> SseEventFrame:
        """构建 `run_started` 运行开始帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="run_started",
            seq=seq,
            payload=RunStartedPayload(
                seq=seq,
                run_id=run_id or self.run_id,
                conversation_uid=conversation_uid,
                mode=mode,
                resumed_from_seq=resumed_from_seq,
            ),
        )

    def thinking_delta(
        self,
        delta: str,
        *,
        step_id: str | None = None,
        elapsed_ms: int | None = None,
        done: bool = False,
    ) -> SseEventFrame:
        """构建 `thinking_delta` 深度思考增量帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="thinking_delta",
            seq=seq,
            payload=ThinkingDeltaPayload(
                seq=seq,
                delta=delta,
                step_id=step_id,
                elapsed_ms=elapsed_ms,
                done=done,
            ),
        )

    def content_delta(self, delta: str) -> SseEventFrame:
        """构建 `content_delta` 增量文本帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="content_delta",
            seq=seq,
            payload=ContentDeltaPayload(seq=seq, delta=delta),
        )

    def content_reset(self, *, reason: str | None = None) -> SseEventFrame:
        """构建 `content_reset` 正文缓冲重置帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="content_reset",
            seq=seq,
            payload=ContentResetPayload(seq=seq, reason=reason),
        )

    def context_compacted(
        self,
        *,
        before_tokens: int,
        after_tokens: int,
        kept_messages: int = 0,
    ) -> SseEventFrame:
        """构建 `context_compacted` 上下文微压缩通知帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="context_compacted",
            seq=seq,
            payload=ContextCompactedPayload(
                seq=seq,
                before_tokens=before_tokens,
                after_tokens=after_tokens,
                kept_messages=kept_messages,
            ),
        )

    def step_start(
        self,
        *,
        step_id: str,
        tool_name: str,
        title: str,
        stage: str | None = None,
        step_index: int | None = None,
        phase: str | None = None,
        category: str | None = None,
        tool_call_id: str | None = None,
        args_summary: Mapping[str, Any] | None = None,
        parent_step_id: str | None = None,
        subagent_id: str | None = None,
        subagent_title: str | None = None,
        hidden: bool = False,
        is_meta: bool = False,
    ) -> SseEventFrame:
        """构建 `step_start` 步骤开始帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="step_start",
            seq=seq,
            payload=StepStartPayload(
                seq=seq,
                step_id=step_id,
                tool_name=tool_name,
                title=title,
                stage=stage,
                step_index=step_index,
                phase=phase,
                category=category,
                tool_call_id=tool_call_id,
                args_summary=dict(args_summary) if args_summary is not None else None,
                parent_step_id=parent_step_id,
                subagent_id=subagent_id,
                subagent_title=subagent_title,
                hidden=hidden,
                is_meta=is_meta,
            ),
        )

    def step_retry(
        self,
        *,
        step_id: str,
        attempt: int,
        max_attempts: int,
        reason_code: str,
        reason_text: str = "",
        fix_hint: str = "",
    ) -> SseEventFrame:
        """构建 `step_retry` 步骤自愈重试通知帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="step_retry",
            seq=seq,
            payload=StepRetryPayload(
                seq=seq,
                step_id=step_id,
                attempt=attempt,
                max_attempts=max_attempts,
                reason_code=reason_code,
                reason_text=reason_text,
                fix_hint=fix_hint,
            ),
        )

    def step_end(
        self,
        *,
        step_id: str,
        status: Literal["ok", "error", "cached", "blocked", "warn"],
        latency_ms: int,
        summary: str | None = None,
        error_code: str | None = None,
        ok: bool | None = None,
        tool_call_id: str | None = None,
        result_summary: Mapping[str, Any] | None = None,
        masked: bool = False,
        parent_step_id: str | None = None,
        subagent_id: str | None = None,
        subagent_title: str | None = None,
    ) -> SseEventFrame:
        """构建 `step_end` 步骤结束帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="step_end",
            seq=seq,
            payload=StepEndPayload(
                seq=seq,
                step_id=step_id,
                status=status,
                latency_ms=latency_ms,
                summary=summary,
                error_code=error_code,
                ok=ok,
                tool_call_id=tool_call_id,
                result_summary=dict(result_summary) if result_summary is not None else None,
                masked=masked,
                parent_step_id=parent_step_id,
                subagent_id=subagent_id,
                subagent_title=subagent_title,
            ),
        )

    def subagent_step(
        self,
        *,
        parent_step_id: str,
        subagent_id: str,
        subagent_title: str,
        step_id: str,
        status: Literal["running", "ok", "error", "cached", "blocked", "warn"],
        title: str,
        step_index: int | None = None,
        phase: str | None = None,
        category: str | None = None,
        summary: str | None = None,
        tool_name: str | None = None,
        latency_ms: int | None = None,
        ok: bool | None = None,
        error_code: str | None = None,
        args_summary: Mapping[str, Any] | None = None,
        result_summary: Mapping[str, Any] | None = None,
    ) -> SseEventFrame:
        """构建 `subagent_step` 子代理嵌套步骤透传帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="subagent_step",
            seq=seq,
            payload=SubagentStepPayload(
                seq=seq,
                parent_step_id=parent_step_id,
                subagent_id=subagent_id,
                subagent_title=subagent_title,
                step_id=step_id,
                status=status,
                title=title,
                step_index=step_index,
                phase=phase,
                category=category,
                summary=summary,
                tool_name=tool_name,
                latency_ms=latency_ms,
                ok=ok,
                error_code=error_code,
                args_summary=dict(args_summary) if args_summary is not None else None,
                result_summary=dict(result_summary) if result_summary is not None else None,
            ),
        )

    def custom_artifact(
        self,
        *,
        artifact_id: str,
        artifact_type: str,
        title: str = "",
        mode: Literal["replace", "merge", "append"] = "replace",
        data: Mapping[str, Any] | None = None,
        schema_version: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> SseEventFrame:
        """构建 `custom_artifact` 开放自定义交付物帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="custom_artifact",
            seq=seq,
            payload=CustomArtifactPayload(
                seq=seq,
                artifact_id=artifact_id,
                artifact_type=artifact_type,
                title=title,
                mode=mode,
                data=dict(data) if data is not None else {},
                schema_version=schema_version,
                metadata=dict(metadata) if metadata is not None else {},
            ),
        )

    def evidence_meta(
        self,
        *,
        citations: Sequence[Mapping[str, Any]] = (),
        metadata: Mapping[str, Any] | None = None,
    ) -> SseEventFrame:
        """构建 `evidence_meta` 引用溯源元数据帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="evidence_meta",
            seq=seq,
            payload=EvidenceMetaPayload(
                seq=seq,
                citations=[dict(item) for item in citations],
                metadata=dict(metadata) if metadata is not None else {},
            ),
        )

    def hitl_request(
        self,
        *,
        request_id: str,
        kind: HitlKind,
        prompt: str,
        entity_type: str | None = None,
        options: Sequence[HitlOption | Mapping[str, Any]] = (),
        multi_select: bool = False,
        fields: Sequence[HitlFormField | Mapping[str, Any]] = (),
        initial_values: Mapping[str, Any] | None = None,
        submit_label: str | None = None,
        allow_custom_input: bool = True,
        custom_input_label: str | None = None,
        custom_input_placeholder: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> SseEventFrame:
        """构建 `hitl_request` 人机协同暂停卡帧。"""
        seq = self.next_seq()
        norm_options = [
            opt if isinstance(opt, HitlOption) else HitlOption.model_validate(dict(opt)) for opt in options
        ]
        norm_fields = [
            fld if isinstance(fld, HitlFormField) else HitlFormField.model_validate(dict(fld)) for fld in fields
        ]
        return SseEventFrame(
            event="hitl_request",
            seq=seq,
            payload=HitlRequestEventPayload(
                seq=seq,
                request_id=request_id,
                kind=kind,
                prompt=prompt,
                entity_type=entity_type,
                options=norm_options,
                multi_select=multi_select,
                fields=norm_fields,
                initial_values=dict(initial_values) if initial_values is not None else {},
                submit_label=submit_label,
                allow_custom_input=allow_custom_input,
                custom_input_label=custom_input_label,
                custom_input_placeholder=custom_input_placeholder,
                metadata=dict(metadata) if metadata is not None else {},
            ),
        )

    def async_task_updated(
        self,
        *,
        task_uid: str,
        status: TaskStatus,
        stage: str | None = None,
        progress_pct: int | None = None,
        artifact: ArtifactRef | Mapping[str, Any] | None = None,
        error_message: str | None = None,
    ) -> SseEventFrame:
        """构建 `async_task_updated` 异步任务进度/终态更新帧。"""
        seq = self.next_seq()
        norm_artifact: ArtifactRef | None
        if artifact is None or isinstance(artifact, ArtifactRef):
            norm_artifact = artifact
        else:
            norm_artifact = ArtifactRef.model_validate(dict(artifact))
        return SseEventFrame(
            event="async_task_updated",
            seq=seq,
            payload=AsyncTaskUpdatedPayload(
                seq=seq,
                task_uid=task_uid,
                status=status,
                stage=stage,
                progress_pct=progress_pct,
                artifact=norm_artifact,
                error_message=error_message,
            ),
        )

    def phase_changed(
        self,
        *,
        from_phase: TurnPhase,
        to_phase: TurnPhase,
        step: int = 0,
        reason: str = "",
        is_subagent: bool = False,
        subagent_id: str | None = None,
        timestamp_ms: int | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> SseEventFrame:
        """构建 `phase_changed` 状态机阶段跃迁帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="phase_changed",
            seq=seq,
            payload=PhaseChangedPayload(
                seq=seq,
                from_phase=from_phase,
                to_phase=to_phase,
                step=step,
                reason=reason,
                is_subagent=is_subagent,
                subagent_id=subagent_id,
                timestamp_ms=timestamp_ms,
                metadata=dict(metadata) if metadata is not None else {},
            ),
        )

    def chart(self, chart_data: Mapping[str, Any]) -> SseEventFrame:
        """从蛇形或驼峰图表字典构建标准 `chart` 帧。"""
        seq = self.next_seq()
        norm = to_protocol_chart(chart_data)
        return SseEventFrame(
            event="chart",
            seq=seq,
            payload=ChartArtifactPayload.model_validate({"seq": seq, **norm}),
        )

    def table(self, table_data: Mapping[str, Any], *, table_id: str = "tbl_1") -> SseEventFrame:
        """从蛇形或驼峰表格字典构建标准 `evidence_table` 帧。"""
        seq = self.next_seq()
        norm = to_protocol_table(table_data, table_id)
        return SseEventFrame(
            event="evidence_table",
            seq=seq,
            payload=EvidenceTablePayload.model_validate({"seq": seq, **norm}),
        )

    def task_created(
        self,
        task_card: Mapping[str, Any],
        *,
        default_status: TaskStatus = "queued",
    ) -> SseEventFrame:
        """从内部异步任务卡片构建标准 `async_task_created` 帧。"""
        seq = self.next_seq()
        norm = to_protocol_task_card(task_card)
        if not task_card.get("status"):
            norm["status"] = default_status
        return SseEventFrame(
            event="async_task_created",
            seq=seq,
            payload=AsyncTaskCreatedPayload.model_validate({"seq": seq, **norm}),
        )

    def done(
        self,
        *,
        finish_reason: str | None = "stop",
        reason_overrides: Mapping[str, DoneFinishReason] | None = None,
        reason_detail: str | None = None,
        usage: Mapping[str, Any] | None = None,
        telemetry: Mapping[str, Any] | None = None,
        total_ms: int | None = None,
        total_steps: int | None = None,
        audit_id: int | None = None,
    ) -> SseEventFrame:
        """构建标准化 `done` 终态帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="done",
            seq=seq,
            payload=DonePayload(
                seq=seq,
                finish_reason=map_finish_reason(finish_reason, reason_overrides=reason_overrides),
                reason_detail=reason_detail,
                usage=to_protocol_usage(usage),
                telemetry=dict(telemetry) if telemetry is not None else None,
                total_ms=total_ms,
                total_steps=total_steps,
                audit_id=audit_id,
            ),
        )

    def error(
        self,
        error_code: str,
        message: str,
        *,
        retryable: bool = False,
    ) -> SseEventFrame:
        """构建标准化 `error` 异常终态帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="error",
            seq=seq,
            payload=ErrorPayload(
                seq=seq,
                error_code=error_code,
                message=message,
                retryable=retryable,
            ),
        )

    def map_tables(self, tables: Sequence[Mapping[str, Any]]) -> list[SseEventFrame]:
        """批量生成多张明细表帧，按 1-based 序号兜底分配 `table_id`。"""
        return [self.table(tbl, table_id=f"tbl_{idx + 1}") for idx, tbl in enumerate(tables)]


__all__ = [
    "DoneFinishReason",
    "EventToFrameMapper",
    "map_finish_reason",
    "to_protocol_chart",
    "to_protocol_table",
    "to_protocol_task_card",
    "to_protocol_usage",
]
