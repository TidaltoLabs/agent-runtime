"""标准化可观测审计日志端口（AuditStore）与内置脱敏内存实现。"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from typing import Any, Protocol, runtime_checkable

from tidaltolabs.agent_core import TextSanitizer
from tidaltolabs.agent_protocol import ToolAuditRecord, ToolAuditStatus, TurnAuditRecord, TurnAuditStatus

from tidaltolabs.agent_runtime._time import utc_now as _utc_now
from tidaltolabs.agent_runtime.ports import AuditQueryPort, AuditSink, BatchToolAuditWritePort

_DEFAULT_SANITIZER = TextSanitizer()


def sanitize_turn_audit(
    record: TurnAuditRecord,
    sanitizer: TextSanitizer | None = None,
    post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
) -> TurnAuditRecord:
    """对轮次审计记录的错误信息、原因明细、路由/熔断字段及遥测扩展字典执行通用敏感凭据脱敏。"""
    san = sanitizer or _DEFAULT_SANITIZER
    cleaned_telemetry: Any = san.sanitize_payload(dict(record.telemetry))
    cleaned_tripped = [san.sanitize_text(str(s), max_len=256) for s in record.tripped_scopes]
    cleaned = record.model_copy(
        update={
            "reason_detail": san.sanitize_text(record.reason_detail, max_len=2000)
            if record.reason_detail is not None
            else None,
            "error_message": san.sanitize_text(record.error_message, max_len=2000)
            if record.error_message is not None
            else None,
            "error_code": san.sanitize_text(record.error_code, max_len=128)
            if record.error_code is not None
            else None,
            "guard_verdict": san.sanitize_text(record.guard_verdict, max_len=64)
            if record.guard_verdict is not None
            else None,
            "fast_lane_route": san.sanitize_text(record.fast_lane_route, max_len=128)
            if record.fast_lane_route is not None
            else None,
            "tripped_scopes": cleaned_tripped,
            "telemetry": dict(cleaned_telemetry) if isinstance(cleaned_telemetry, dict) else {},
            "created_at": record.created_at or _utc_now(),
        },
        deep=True,
    )
    return post_sanitizer(cleaned) if post_sanitizer is not None else cleaned


def sanitize_tool_audit(
    record: ToolAuditRecord,
    sanitizer: TextSanitizer | None = None,
    post_sanitizer: Callable[[ToolAuditRecord], ToolAuditRecord] | None = None,
) -> ToolAuditRecord:
    """对工具调用审计记录的参数摘要、结果摘要、拒绝原因及扩展元数据执行通用脱敏。"""
    san = sanitizer or _DEFAULT_SANITIZER
    cleaned_args: Any = san.sanitize_payload(dict(record.args_summary))
    cleaned_result: Any = san.sanitize_payload(dict(record.result_summary))
    cleaned_meta: Any = san.sanitize_payload(dict(record.metadata))
    cleaned = record.model_copy(
        update={
            "error_code": san.sanitize_text(record.error_code, max_len=128)
            if record.error_code is not None
            else None,
            "reject_reason": san.sanitize_text(record.reject_reason, max_len=2000)
            if record.reject_reason is not None
            else None,
            "args_summary": dict(cleaned_args) if isinstance(cleaned_args, dict) else {},
            "result_summary": dict(cleaned_result) if isinstance(cleaned_result, dict) else {},
            "metadata": dict(cleaned_meta) if isinstance(cleaned_meta, dict) else {},
            "created_at": record.created_at or _utc_now(),
        },
        deep=True,
    )
    return post_sanitizer(cleaned) if post_sanitizer is not None else cleaned


@runtime_checkable
class AuditStore(AuditSink, AuditQueryPort, Protocol):
    """Agent Loop 单轮决策遥测与工具调用/越权拦截持久化审计组合端口。"""


class InMemoryAuditStore:
    """内存版可观测审计存储实现（自动执行敏感字段脱敏与按时间倒序过滤分页）。"""

    def __init__(
        self,
        *,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
        tool_post_sanitizer: Callable[[ToolAuditRecord], ToolAuditRecord] | None = None,
    ) -> None:
        self._lock = asyncio.Lock()
        self._sanitizer = sanitizer or _DEFAULT_SANITIZER
        self._post_sanitizer = post_sanitizer
        self._tool_post_sanitizer = tool_post_sanitizer
        self._turn_audits: dict[str, TurnAuditRecord] = {}
        self._tool_audits: dict[str, ToolAuditRecord] = {}

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord:
        """脱敏并幂等写入（或覆盖）单轮执行遥测审计记录。"""
        cleaned = sanitize_turn_audit(record, self._sanitizer, post_sanitizer=self._post_sanitizer)
        async with self._lock:
            self._turn_audits[cleaned.run_id] = cleaned
        return cleaned.model_copy(deep=True)

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord:
        """脱敏并幂等写入单次工具调用/拦截审计记录。"""
        cleaned = sanitize_tool_audit(record, self._sanitizer, post_sanitizer=self._tool_post_sanitizer)
        async with self._lock:
            self._tool_audits[cleaned.audit_uid] = cleaned
        return cleaned.model_copy(deep=True)

    async def record_tool_audits_batch(
        self,
        records: Sequence[ToolAuditRecord],
    ) -> list[ToolAuditRecord]:
        """在单次锁上下文中批量脱敏并写入工具调用审计记录。"""
        if not records:
            return []
        cleaned_list = [
            sanitize_tool_audit(rec, self._sanitizer, post_sanitizer=self._tool_post_sanitizer)
            for rec in records
        ]
        async with self._lock:
            for cleaned in cleaned_list:
                self._tool_audits[cleaned.audit_uid] = cleaned
        return [c.model_copy(deep=True) for c in cleaned_list]

    async def list_turn_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: TurnAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]:
        """按条件过滤并按创建时间倒序分页返回轮次审计记录。"""
        async with self._lock:
            items = list(self._turn_audits.values())
        if user_id is not None:
            items = [it for it in items if str(it.user_id) == str(user_id)]
        if conversation_uid is not None:
            items = [it for it in items if it.conversation_uid == conversation_uid]
        if mode is not None:
            items = [it for it in items if it.mode == mode]
        if status is not None:
            items = [it for it in items if it.status == status]
        items.sort(key=lambda it: it.created_at or _utc_now(), reverse=True)
        sliced = items[offset : offset + limit]
        return [it.model_copy(deep=True) for it in sliced]

    async def list_tool_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        run_id: str | None = None,
        mode: str | None = None,
        status: ToolAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ToolAuditRecord]:
        """按条件过滤并按创建时间倒序分页返回工具调用审计记录。"""
        async with self._lock:
            items = list(self._tool_audits.values())
        if user_id is not None:
            items = [it for it in items if str(it.user_id) == str(user_id)]
        if conversation_uid is not None:
            items = [it for it in items if it.conversation_uid == conversation_uid]
        if run_id is not None:
            items = [it for it in items if it.run_id == run_id]
        if mode is not None:
            items = [it for it in items if it.mode == mode]
        if status is not None:
            items = [it for it in items if it.status == status]
        items.sort(key=lambda it: it.created_at or _utc_now(), reverse=True)
        sliced = items[offset : offset + limit]
        return [it.model_copy(deep=True) for it in sliced]


@runtime_checkable
class ToolAuditWritePort(Protocol):
    """仅需单条工具审计写入能力的最小下沉端口（用于批量写入助手降级适配）。"""

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord: ...


async def record_tool_audits_batch(
    sink: AuditSink | ToolAuditWritePort,
    records: Sequence[ToolAuditRecord],
) -> list[ToolAuditRecord]:
    """优先走 `BatchToolAuditWritePort.record_tool_audits_batch` 批量写入；未实现时自动回退逐条写入。"""
    if not records:
        return []
    if isinstance(sink, BatchToolAuditWritePort):
        res = await sink.record_tool_audits_batch(records)
        return list(res)
    results: list[ToolAuditRecord] = []
    for rec in records:
        results.append(await sink.record_tool_audit(rec))
    return results


class _TurnAuditSubStore(Protocol):
    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord: ...

    async def list_turn_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: TurnAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]: ...


class _ToolAuditSubStore(Protocol):
    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord: ...

    async def list_tool_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        run_id: str | None = None,
        mode: str | None = None,
        status: ToolAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ToolAuditRecord]: ...


class CompositeAuditStore:
    """组合审计门面：将 TurnAudit（如 EmbeddedJsonAuditStore）与 ToolAudit 合成为标准 AuditStore。"""

    def __init__(
        self,
        *,
        turn_store: _TurnAuditSubStore,
        tool_store: _ToolAuditSubStore,
    ) -> None:
        self._turn_store = turn_store
        self._tool_store = tool_store

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord:
        """委托底层轮次审计适配器写入单条轮次审计记录。"""
        return await self._turn_store.record_turn_audit(record)

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord:
        """委托底层工具审计适配器写入单条工具审计记录。"""
        return await self._tool_store.record_tool_audit(record)

    async def record_tool_audits_batch(
        self,
        records: Sequence[ToolAuditRecord],
    ) -> list[ToolAuditRecord]:
        """委托底层工具审计适配器批量写入工具审计记录（未实现批量方法时自动回退）。"""
        return await record_tool_audits_batch(self._tool_store, records)

    async def list_turn_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: TurnAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]:
        """委托底层轮次审计适配器分页查询轮次审计列表。"""
        return await self._turn_store.list_turn_audits(
            user_id=user_id,
            conversation_uid=conversation_uid,
            mode=mode,
            status=status,
            limit=limit,
            offset=offset,
        )

    async def list_tool_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        run_id: str | None = None,
        mode: str | None = None,
        status: ToolAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ToolAuditRecord]:
        """委托底层工具审计适配器分页查询工具审计列表。"""
        return await self._tool_store.list_tool_audits(
            user_id=user_id,
            conversation_uid=conversation_uid,
            run_id=run_id,
            mode=mode,
            status=status,
            limit=limit,
            offset=offset,
        )


__all__ = [
    "AuditQueryPort",
    "AuditSink",
    "AuditStore",
    "BatchToolAuditWritePort",
    "CompositeAuditStore",
    "InMemoryAuditStore",
    "ToolAuditWritePort",
    "record_tool_audits_batch",
    "sanitize_tool_audit",
    "sanitize_turn_audit",
]
