"""agent-core 事件与通用产物载荷 -> agent-protocol 标准 SseEventFrame 映射器。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Literal

from tidaltolabs.agent_protocol import (
    AsyncTaskCreatedPayload,
    ChartArtifactPayload,
    ContentDeltaPayload,
    DonePayload,
    ErrorPayload,
    EvidenceTablePayload,
    SseEventFrame,
    SseEventPayload,
    SseEventType,
    TaskStatus,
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


def map_finish_reason(raw_reason: str | None) -> DoneFinishReason:
    """将内核或业务编排器结束原因归一映射为 `DonePayload.finish_reason` 合法枚举。"""
    norm = str(raw_reason or "stop").strip()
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
    """将内部结果表载荷转换为符合 `EvidenceTablePayload` 契约的单帧单表规范字典。"""
    raw_rows = list(tbl.get("rows") or [])
    raw_total = tbl.get("totalRows") if "totalRows" in tbl else tbl.get("total_rows")
    raw_masked = tbl.get("maskedColumns") if "maskedColumns" in tbl else tbl.get("masked_columns")
    return {
        "tableId": str(tbl.get("tableId") or tbl.get("table_id") or table_id),
        "title": str(tbl.get("title") or "数据明细表"),
        "columns": [str(c) for c in (tbl.get("columns") or [])],
        "rows": raw_rows,
        "totalRows": int(raw_total if raw_total is not None else len(raw_rows)),
        "truncated": bool(tbl.get("truncated", False)),
        "exportTicket": tbl.get("exportTicket") if "exportTicket" in tbl else tbl.get("export_ticket"),
        "scopeCode": tbl.get("scopeCode") if "scopeCode" in tbl else tbl.get("scope_code"),
        "scopeName": tbl.get("scopeName") if "scopeName" in tbl else tbl.get("scope_name"),
        "maskedColumns": [str(c) for c in (raw_masked or [])],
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

    def content_delta(self, delta: str) -> SseEventFrame:
        """构建 `content_delta` 增量文本帧。"""
        seq = self.next_seq()
        return SseEventFrame(
            event="content_delta",
            seq=seq,
            payload=ContentDeltaPayload(seq=seq, delta=delta),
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
                finish_reason=map_finish_reason(finish_reason),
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
