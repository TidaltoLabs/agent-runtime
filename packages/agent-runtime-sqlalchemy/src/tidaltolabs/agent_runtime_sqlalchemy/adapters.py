"""存量自有表三模式同构适配器（模式 A 声明式单表映射 / 模式 B JSON 内嵌 / 模式 C 异构消息编解码）。"""

from __future__ import annotations

import asyncio
import uuid
import weakref
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, RowMapping, Table, and_, delete, func, select, update
from tidaltolabs.agent_core import TextSanitizer
from tidaltolabs.agent_protocol import (
    ArtifactRef,
    AsyncTaskRecord,
    CanonicalMessage,
    TaskStatus,
    ToolAuditRecord,
    ToolAuditStatus,
    TurnAuditRecord,
    TurnAuditStatus,
    is_turn_phase,
    normalize_guard_source,
)
from tidaltolabs.agent_runtime import (
    ConversationAccessError,
    ConversationRecord,
    sanitize_tool_audit,
    sanitize_turn_audit,
)

from tidaltolabs.agent_runtime_sqlalchemy.session import DbExecutor, SessionProvider, coerce_session_provider


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
    return None


def _as_utc_req(value: Any) -> datetime:
    return _as_utc(value) or _utc_now()


def _resolve_sa_table(table_or_model: Any) -> Table:
    if isinstance(table_or_model, Table):
        return table_or_model
    raw_tbl = getattr(table_or_model, "__table__", None)
    if isinstance(raw_tbl, Table):
        return raw_tbl
    raise TypeError(f"无法从 {table_or_model!r} 解析 SQLAlchemy Table 对象。")


@dataclass(frozen=True, slots=True)
class TableMappingSpec:
    """模式 A：存量业务表向 Agent Runtime 端口字段的声明式映射规格。"""

    table: Any
    columns: Mapping[str, str] = field(default_factory=dict)
    id_codec: Callable[[Any], Any] | None = None
    owner_codec: Callable[[Any], Any] | None = None
    status_to_db: Mapping[str, str] = field(default_factory=dict)
    db_to_status: Mapping[str, str] = field(default_factory=dict)
    base_where: Sequence[ColumnElement[bool]] = ()
    fixed_values: Mapping[str, Any] = field(default_factory=dict)
    legacy_guard_source_aliases: Mapping[str, str] = field(default_factory=dict)

    @property
    def sa_table(self) -> Table:
        return _resolve_sa_table(self.table)

    def col_name(self, logical: str) -> str:
        return self.columns.get(logical, logical)

    def has_col(self, logical: str) -> bool:
        return self.col_name(logical) in self.sa_table.c

    def col(self, logical: str) -> Any:
        name = self.col_name(logical)
        if name not in self.sa_table.c:
            raise KeyError(f"表 {self.sa_table.name!r} 不存在映射列 {name!r}（逻辑字段 {logical!r}）。")
        return self.sa_table.c[name]

    def get_val(self, row: RowMapping, logical: str, default: Any = None) -> Any:
        name = self.col_name(logical)
        if name in row:
            return row[name]
        return default

    def opt_str(self, row: RowMapping, logical: str) -> str | None:
        if not self.has_col(logical):
            return None
        val = self.get_val(row, logical)
        return str(val) if val is not None else None

    def encode_owner(self, value: Any) -> Any:
        if value is None:
            return None
        return self.owner_codec(value) if self.owner_codec is not None else value

    def encode_status(self, status: str) -> str:
        return self.status_to_db.get(status, status)

    def decode_status(self, db_status: str) -> str:
        return self.db_to_status.get(db_status, db_status)

    def normalize_guard_source(self, raw: Any) -> Any:
        norm = normalize_guard_source(raw)
        if norm is not None:
            return norm
        if raw is None:
            return None
        alias = self.legacy_guard_source_aliases.get(str(raw).strip().lower())
        return normalize_guard_source(alias) if alias is not None else None

    def put_optional(self, values: dict[str, Any], logical: str, value: Any) -> None:
        """按列可空性与 fixed_values 约束安全填充可选列，避免向非空默认列写入 NULL。"""
        if not self.has_col(logical):
            return
        col_name = self.col_name(logical)
        if col_name in self.fixed_values:
            return
        if value is None and self.col(logical).nullable is False:
            return
        values[col_name] = value


class MappedSqlConversationStore:
    """模式 A 会话元信息适配器（实现 ConversationAdminPort & SummaryPort，适配自有会话表）。"""

    def __init__(self, session_provider: SessionProvider | Any, mapping: TableMappingSpec) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._m = mapping

    def _row_to_record(self, row: RowMapping) -> ConversationRecord:
        m = self._m
        raw_meta = m.get_val(row, "metadata", {}) if m.has_col("metadata") else {}
        return ConversationRecord(
            conversation_uid=str(m.get_val(row, "conversation_uid")),
            user_id=m.get_val(row, "user_id"),
            principal=m.opt_str(row, "principal"),
            mode=str(m.get_val(row, "mode", "default") or "default"),
            title=str(m.get_val(row, "title", "新对话") or "新对话"),
            group_name=m.opt_str(row, "group_name"),
            rolling_summary=m.opt_str(row, "rolling_summary"),
            message_count=int(m.get_val(row, "message_count", 0) or 0) if m.has_col("message_count") else 0,
            metadata=dict(raw_meta or {}),
            created_at=_as_utc_req(m.get_val(row, "created_at")) if m.has_col("created_at") else _utc_now(),
            updated_at=_as_utc_req(m.get_val(row, "updated_at")) if m.has_col("updated_at") else _utc_now(),
        )

    def _where_with_base(self, *clauses: ColumnElement[bool]) -> ColumnElement[bool]:
        all_clauses = [*self._m.base_where, *clauses]
        return and_(*all_clauses) if len(all_clauses) > 1 else all_clauses[0]

    async def create_conversation(
        self,
        conversation_uid: str,
        *,
        user_id: str | int,
        mode: str = "default",
        title: str = "新对话",
        principal: str | None = None,
        group_name: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ConversationRecord:
        m = self._m
        tbl = m.sa_table
        now = _utc_now()
        encoded_owner = m.encode_owner(user_id)

        async def _op(db: DbExecutor) -> ConversationRecord:
            stmt = select(tbl).where(self._where_with_base(m.col("conversation_uid") == conversation_uid))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is not None:
                if str(m.get_val(existing, "user_id")) != str(user_id):
                    raise ConversationAccessError("会话已被其他用户占用，禁止覆盖属主。")
                upd_values: dict[str, Any] = {}
                if m.has_col("mode"):
                    upd_values[m.col_name("mode")] = mode
                if m.has_col("title"):
                    upd_values[m.col_name("title")] = title
                if m.has_col("principal") and principal is not None:
                    upd_values[m.col_name("principal")] = principal
                if m.has_col("group_name") and group_name is not None:
                    upd_values[m.col_name("group_name")] = group_name
                if m.has_col("metadata") and metadata is not None:
                    upd_values[m.col_name("metadata")] = dict(metadata)
                if m.has_col("updated_at"):
                    upd_values[m.col_name("updated_at")] = now
                if upd_values:
                    await db.execute(
                        update(tbl)
                        .where(self._where_with_base(m.col("conversation_uid") == conversation_uid))
                        .values(**upd_values)
                    )
            else:
                ins_values: dict[str, Any] = {
                    **m.fixed_values,
                    m.col_name("conversation_uid"): conversation_uid,
                    m.col_name("user_id"): encoded_owner,
                }
                m.put_optional(ins_values, "principal", principal)
                m.put_optional(ins_values, "mode", mode)
                m.put_optional(ins_values, "title", title)
                m.put_optional(ins_values, "group_name", group_name)
                m.put_optional(ins_values, "rolling_summary", None)
                m.put_optional(ins_values, "message_count", 0)
                m.put_optional(ins_values, "metadata", dict(metadata or {}))
                m.put_optional(ins_values, "created_at", now)
                m.put_optional(ins_values, "updated_at", now)
                await db.execute(tbl.insert().values(**ins_values))
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_record(fresh)

        return await self._sp.run_write(_op)

    async def get_conversation(
        self,
        conversation_uid: str,
        *,
        user_id: str | int | None = None,
    ) -> ConversationRecord | None:
        m = self._m
        tbl = m.sa_table
        conds: list[ColumnElement[bool]] = [m.col("conversation_uid") == conversation_uid]
        if user_id is not None:
            conds.append(m.col("user_id") == m.encode_owner(user_id))
        stmt = select(tbl).where(self._where_with_base(*conds))
        async with self._sp.read_session() as db:
            row = (await db.execute(stmt)).mappings().first()
        return self._row_to_record(row) if row is not None else None

    async def list_conversations(
        self,
        user_id: str | int,
        *,
        mode: str | None = None,
        group_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ConversationRecord]:
        m = self._m
        tbl = m.sa_table
        conds: list[ColumnElement[bool]] = [m.col("user_id") == m.encode_owner(user_id)]
        if mode is not None and m.has_col("mode"):
            conds.append(m.col("mode") == mode)
        if group_name is not None and m.has_col("group_name"):
            conds.append(m.col("group_name") == group_name)
        stmt = select(tbl).where(self._where_with_base(*conds))
        if m.has_col("updated_at"):
            stmt = stmt.order_by(m.col("updated_at").desc())
        stmt = stmt.offset(offset).limit(limit)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
        return [self._row_to_record(r) for r in rows]

    async def update_conversation(
        self,
        conversation_uid: str,
        *,
        title: str | None = None,
        group_name: str | None = None,
        rolling_summary: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ConversationRecord | None:
        m = self._m
        tbl = m.sa_table

        async def _op(db: DbExecutor) -> ConversationRecord | None:
            stmt = select(tbl).where(self._where_with_base(m.col("conversation_uid") == conversation_uid))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                return None
            values: dict[str, Any] = {}
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = _utc_now()
            if title is not None and m.has_col("title"):
                values[m.col_name("title")] = title
            if group_name is not None and m.has_col("group_name"):
                values[m.col_name("group_name")] = group_name
            if rolling_summary is not None and m.has_col("rolling_summary"):
                values[m.col_name("rolling_summary")] = rolling_summary
            if metadata is not None and m.has_col("metadata"):
                merged = dict(m.get_val(existing, "metadata", {}) or {})
                merged.update(metadata)
                values[m.col_name("metadata")] = merged
            if values:
                await db.execute(
                    update(tbl)
                    .where(self._where_with_base(m.col("conversation_uid") == conversation_uid))
                    .values(**values)
                )
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_record(fresh)

        return await self._sp.run_write(_op)

    async def delete_conversation(self, conversation_uid: str) -> bool:
        m = self._m
        tbl = m.sa_table

        async def _op(db: DbExecutor) -> bool:
            res = cast(
                CursorResult[Any],
                await db.execute(
                    delete(tbl).where(self._where_with_base(m.col("conversation_uid") == conversation_uid))
                ),
            )
            return int(res.rowcount or 0) > 0

        return await self._sp.run_write(_op)

    async def get_rolling_summary(self, conversation_uid: str) -> str | None:
        conv = await self.get_conversation(conversation_uid)
        return conv.rolling_summary if conv is not None else None

    async def save_rolling_summary(self, conversation_uid: str, rolling_summary: str) -> None:
        await self.update_conversation(conversation_uid, rolling_summary=rolling_summary)


class MappedSqlTaskLedgerStore:
    """模式 A 异步任务账本适配器（实现 TaskLedgerPort，支持扁平产物列或 JSON artifact 列）。"""

    _TERMINAL_LOGICAL: frozenset[str] = frozenset({"succeeded", "failed", "cancelled", "interrupted", "expired"})

    def __init__(self, session_provider: SessionProvider | Any, mapping: TableMappingSpec) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._m = mapping

    def _row_to_task(self, row: RowMapping) -> AsyncTaskRecord:
        m = self._m
        raw_db_status = str(m.get_val(row, "status"))
        stage_val = str(m.get_val(row, "stage") or "") if m.has_col("stage") else ""
        if raw_db_status == "failed" and stage_val == "interrupted" and "interrupted" not in m.db_to_status:
            logical_status = "interrupted"
        else:
            logical_status = m.decode_status(raw_db_status)

        artifact: ArtifactRef | None = None
        if m.has_col("artifact") and isinstance(m.get_val(row, "artifact"), Mapping):
            artifact = ArtifactRef.model_validate(m.get_val(row, "artifact"))
        elif m.has_col("storage_key") and m.get_val(row, "storage_key"):
            uid = str(m.get_val(row, "task_uid"))
            artifact = ArtifactRef(
                artifact_uid=uid,
                filename=str(m.get_val(row, "file_name") or f"{uid}.bin") if m.has_col("file_name") else f"{uid}.bin",
                mime_type=(
                    str(m.get_val(row, "file_mime") or "application/octet-stream")
                    if m.has_col("file_mime")
                    else "application/octet-stream"
                ),
                size_bytes=int(m.get_val(row, "file_size_bytes") or 0) if m.has_col("file_size_bytes") else 0,
                storage_key=str(m.get_val(row, "storage_key")),
            )

        owner_raw = m.get_val(row, "owner_id") if m.has_col("owner_id") else None
        return AsyncTaskRecord(
            task_uid=str(m.get_val(row, "task_uid")),
            task_type=str(m.get_val(row, "task_type")),
            title=str(m.get_val(row, "title") or ""),
            status=cast(TaskStatus, logical_status),
            conversation_uid=(
                str(m.get_val(row, "conversation_uid"))
                if m.has_col("conversation_uid") and m.get_val(row, "conversation_uid") is not None
                else None
            ),
            owner_id=str(owner_raw) if owner_raw is not None and str(owner_raw) != "" else None,
            worker_id=(
                str(m.get_val(row, "worker_id"))
                if m.has_col("worker_id") and m.get_val(row, "worker_id") is not None
                else None
            ),
            stage=stage_val or None,
            progress_pct=int(m.get_val(row, "progress_pct") or 0) if m.has_col("progress_pct") else 0,
            artifact=artifact,
            summary_payload=dict(m.get_val(row, "summary_payload") or {}) if m.has_col("summary_payload") else {},
            error_message=(
                str(m.get_val(row, "error_message"))
                if m.has_col("error_message") and m.get_val(row, "error_message") is not None
                else None
            ),
            created_at=_as_utc_req(m.get_val(row, "created_at")) if m.has_col("created_at") else _utc_now(),
            updated_at=_as_utc_req(m.get_val(row, "updated_at")) if m.has_col("updated_at") else _utc_now(),
        )

    def _active_db_statuses(self) -> list[str]:
        return list(dict.fromkeys([self._m.encode_status("queued"), self._m.encode_status("running")]))

    def _where_with_base(self, *clauses: ColumnElement[bool]) -> ColumnElement[bool]:
        all_clauses = [*self._m.base_where, *clauses]
        return and_(*all_clauses) if len(all_clauses) > 1 else all_clauses[0]

    async def create_task(self, record: AsyncTaskRecord) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table
        now = _utc_now()
        values: dict[str, Any] = {
            **m.fixed_values,
            m.col_name("task_uid"): record.task_uid,
            m.col_name("task_type"): record.task_type,
            m.col_name("title"): record.title,
            m.col_name("status"): m.encode_status(record.status),
        }
        m.put_optional(values, "conversation_uid", record.conversation_uid)
        m.put_optional(values, "owner_id", m.encode_owner(record.owner_id))
        m.put_optional(values, "worker_id", record.worker_id)
        m.put_optional(values, "stage", record.stage or "queued")
        m.put_optional(values, "progress_pct", record.progress_pct)
        m.put_optional(values, "summary_payload", dict(record.summary_payload))
        m.put_optional(values, "error_message", record.error_message)
        m.put_optional(
            values,
            "artifact",
            record.artifact.model_dump(by_alias=True, mode="json") if record.artifact else None,
        )
        m.put_optional(values, "created_at", _as_utc(record.created_at) or now)
        m.put_optional(values, "updated_at", _as_utc(record.updated_at) or now)

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            await db.execute(tbl.insert().values(**values))
            fresh = (
                await db.execute(select(tbl).where(self._where_with_base(m.col("task_uid") == record.task_uid)))
            ).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def get_task(self, task_uid: str) -> AsyncTaskRecord | None:
        m = self._m
        tbl = m.sa_table
        async with self._sp.read_session() as db:
            row = (
                await db.execute(select(tbl).where(self._where_with_base(m.col("task_uid") == task_uid)))
            ).mappings().first()
        return self._row_to_task(row) if row is not None else None

    async def list_tasks(
        self,
        *,
        conversation_uid: str | None = None,
        owner_id: str | int | None = None,
        status: TaskStatus | None = None,
        limit: int = 50,
    ) -> list[AsyncTaskRecord]:
        m = self._m
        tbl = m.sa_table
        conds: list[ColumnElement[bool]] = []
        if conversation_uid is not None and m.has_col("conversation_uid"):
            conds.append(m.col("conversation_uid") == conversation_uid)
        if owner_id is not None and m.has_col("owner_id"):
            conds.append(m.col("owner_id") == m.encode_owner(owner_id))
        if status is not None:
            conds.append(m.col("status") == m.encode_status(status))
        stmt = select(tbl)
        all_conds = [*m.base_where, *conds]
        if all_conds:
            stmt = stmt.where(and_(*all_conds))
        if m.has_col("created_at"):
            stmt = stmt.order_by(m.col("created_at").desc())
        stmt = stmt.limit(limit)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
        return [self._row_to_task(r) for r in rows]

    async def update_task_progress(
        self,
        task_uid: str,
        *,
        status: TaskStatus | None = None,
        stage: str | None = None,
        progress_pct: int | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = select(tbl).where(self._where_with_base(m.col("task_uid") == task_uid))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            values: dict[str, Any] = {}
            if status is not None:
                values[m.col_name("status")] = m.encode_status(status)
            if stage is not None and m.has_col("stage"):
                values[m.col_name("stage")] = stage
            if progress_pct is not None and m.has_col("progress_pct"):
                values[m.col_name("progress_pct")] = progress_pct
            if summary_payload and m.has_col("summary_payload"):
                merged = dict(current.summary_payload)
                merged.update(summary_payload)
                values[m.col_name("summary_payload")] = merged
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = _utc_now()
            if values:
                await db.execute(
                    update(tbl)
                    .where(
                        self._where_with_base(
                            m.col("task_uid") == task_uid,
                            m.col("status").in_(self._active_db_statuses()),
                        )
                    )
                    .values(**values)
                )
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def complete_task(
        self,
        task_uid: str,
        *,
        artifact: ArtifactRef | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = select(tbl).where(self._where_with_base(m.col("task_uid") == task_uid))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            values: dict[str, Any] = {m.col_name("status"): m.encode_status("succeeded")}
            if m.has_col("progress_pct"):
                values[m.col_name("progress_pct")] = 100
            if m.has_col("stage"):
                values[m.col_name("stage")] = "done"
            if m.has_col("artifact"):
                values[m.col_name("artifact")] = artifact.model_dump(by_alias=True, mode="json") if artifact else None
            if artifact is not None:
                if m.has_col("storage_key"):
                    values[m.col_name("storage_key")] = artifact.storage_key
                if m.has_col("file_name"):
                    values[m.col_name("file_name")] = artifact.filename
                if m.has_col("file_mime"):
                    values[m.col_name("file_mime")] = artifact.mime_type
                if m.has_col("file_size_bytes"):
                    values[m.col_name("file_size_bytes")] = artifact.size_bytes
            if summary_payload and m.has_col("summary_payload"):
                merged = dict(current.summary_payload)
                merged.update(summary_payload)
                values[m.col_name("summary_payload")] = merged
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = _utc_now()
            await db.execute(
                update(tbl)
                .where(
                    self._where_with_base(
                        m.col("task_uid") == task_uid,
                        m.col("status").in_(self._active_db_statuses()),
                    )
                )
                .values(**values)
            )
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def fail_task(
        self,
        task_uid: str,
        *,
        error_message: str,
        status: TaskStatus = "failed",
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = select(tbl).where(self._where_with_base(m.col("task_uid") == task_uid))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            values: dict[str, Any] = {m.col_name("status"): m.encode_status(status)}
            if status == "interrupted" and m.has_col("stage") and m.encode_status("interrupted") == "failed":
                values[m.col_name("stage")] = "interrupted"
            if m.has_col("error_message"):
                values[m.col_name("error_message")] = error_message
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = _utc_now()
            await db.execute(
                update(tbl)
                .where(
                    self._where_with_base(
                        m.col("task_uid") == task_uid,
                        m.col("status").in_(self._active_db_statuses()),
                    )
                )
                .values(**values)
            )
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def mark_interrupted_running_tasks(self, *, worker_id: str | None = None) -> int:
        m = self._m
        tbl = m.sa_table
        conds: list[ColumnElement[bool]] = [m.col("status").in_(self._active_db_statuses())]
        if worker_id is not None and m.has_col("worker_id"):
            conds.append(m.col("worker_id") == worker_id)
        values: dict[str, Any] = {m.col_name("status"): m.encode_status("interrupted")}
        if m.has_col("error_message"):
            values[m.col_name("error_message")] = func.coalesce(
                m.col("error_message"), "服务重启或主动停止导致任务中断"
            )
        if m.has_col("updated_at"):
            values[m.col_name("updated_at")] = _utc_now()

        async def _op(db: DbExecutor) -> int:
            res = cast(
                CursorResult[Any],
                await db.execute(update(tbl).where(self._where_with_base(*conds)).values(**values)),
            )
            return int(res.rowcount or 0)

        return await self._sp.run_write(_op)


class MappedSqlToolAuditStore:
    """模式 A 工具调用审计适配器（面向已有工具审计表的宿主）。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        mapping: TableMappingSpec,
        *,
        sanitizer: TextSanitizer | None = None,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._m = mapping
        self._sanitizer = sanitizer or TextSanitizer()

    def _row_to_tool(self, row: RowMapping) -> ToolAuditRecord:
        m = self._m
        raw_status = m.get_val(row, "status") or ("ok" if m.get_val(row, "ok", True) else "error")
        return ToolAuditRecord(
            audit_uid=str(m.get_val(row, "audit_uid") or f"aud_{uuid.uuid4().hex[:10]}"),
            run_id=str(m.get_val(row, "run_id")),
            conversation_uid=str(m.get_val(row, "conversation_uid") or ""),
            message_uid=m.opt_str(row, "message_uid"),
            user_id=str(m.get_val(row, "user_id")),
            mode=str(m.get_val(row, "mode") or "default"),
            step_id=str(m.get_val(row, "step_id") or "") if m.has_col("step_id") else "",
            parent_step_id=m.opt_str(row, "parent_step_id"),
            subagent_id=m.opt_str(row, "subagent_id"),
            phase=str(m.get_val(row, "phase") or ""),
            tool_name=str(m.get_val(row, "tool_name")),
            pack=str(m.get_val(row, "pack") or "core"),
            risk_level=str(m.get_val(row, "risk_level") or "read") if m.has_col("risk_level") else "read",
            status=cast(ToolAuditStatus, str(raw_status)),
            ok=bool(m.get_val(row, "ok", True)),
            masked=bool(m.get_val(row, "masked", False)) if m.has_col("masked") else False,
            guard_passed=m.get_val(row, "guard_passed") if m.has_col("guard_passed") else None,
            retry_count=int(m.get_val(row, "retry_count") or 0) if m.has_col("retry_count") else 0,
            latency_ms=int(m.get_val(row, "latency_ms") or 0) if m.has_col("latency_ms") else 0,
            error_code=m.opt_str(row, "error_code"),
            reject_reason=m.opt_str(row, "reject_reason"),
            args_summary=dict(m.get_val(row, "args_summary") or {}) if m.has_col("args_summary") else {},
            result_summary=dict(m.get_val(row, "result_summary") or {}) if m.has_col("result_summary") else {},
            metadata=dict(m.get_val(row, "metadata") or {}) if m.has_col("metadata") else {},
            created_at=_as_utc_req(m.get_val(row, "created_at")) if m.has_col("created_at") else _utc_now(),
        )

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord:
        cleaned = sanitize_tool_audit(record, self._sanitizer)
        m = self._m
        tbl = m.sa_table
        values: dict[str, Any] = {
            **m.fixed_values,
            m.col_name("run_id"): cleaned.run_id,
            m.col_name("user_id"): m.encode_owner(cleaned.user_id),
            m.col_name("mode"): cleaned.mode,
            m.col_name("tool_name"): cleaned.tool_name,
        }
        optional_fields: dict[str, Any] = {
            "audit_uid": cleaned.audit_uid,
            "conversation_uid": cleaned.conversation_uid,
            "message_uid": cleaned.message_uid,
            "step_id": cleaned.step_id,
            "parent_step_id": cleaned.parent_step_id,
            "subagent_id": cleaned.subagent_id,
            "phase": cleaned.phase,
            "pack": cleaned.pack,
            "risk_level": cleaned.risk_level,
            "status": cleaned.status,
            "ok": cleaned.ok,
            "masked": cleaned.masked,
            "guard_passed": cleaned.guard_passed,
            "retry_count": cleaned.retry_count,
            "latency_ms": cleaned.latency_ms,
            "error_code": cleaned.error_code,
            "reject_reason": cleaned.reject_reason,
            "args_summary": dict(cleaned.args_summary),
            "result_summary": dict(cleaned.result_summary),
            "metadata": dict(cleaned.metadata),
            "created_at": _as_utc_req(cleaned.created_at),
        }
        for logical, val in optional_fields.items():
            m.put_optional(values, logical, val)

        async def _op(db: DbExecutor) -> ToolAuditRecord:
            await db.execute(tbl.insert().values(**values))
            return cleaned

        return await self._sp.run_write(_op)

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
        m = self._m
        tbl = m.sa_table
        conds: list[ColumnElement[bool]] = [*m.base_where]
        if user_id is not None and m.has_col("user_id"):
            conds.append(m.col("user_id") == m.encode_owner(user_id))
        if conversation_uid is not None and m.has_col("conversation_uid"):
            conds.append(m.col("conversation_uid") == conversation_uid)
        if run_id is not None and m.has_col("run_id"):
            conds.append(m.col("run_id") == run_id)
        if mode is not None and m.has_col("mode"):
            conds.append(m.col("mode") == mode)
        if status is not None and m.has_col("status"):
            conds.append(m.col("status") == str(status))
        stmt = select(tbl)
        if conds:
            stmt = stmt.where(and_(*conds))
        if m.has_col("created_at"):
            stmt = stmt.order_by(m.col("created_at").desc())
        stmt = stmt.offset(offset).limit(limit)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
        return [self._row_to_tool(r) for r in rows]


class EmbeddedJsonAuditStore:
    """模式 B：将 TurnAuditRecord 内嵌写入/读出宿主既有表的 JSONB 列（如 message.evidence['turn_audit']）。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        *,
        table: Any,
        json_column: str = "evidence",
        nested_key: str | None = "turn_audit",
        run_id_column: str = "run_id",
        conversation_uid_column: str | None = "conversation_uid",
        user_id_column: str | None = None,
        mode_column: str | None = "mode",
        created_at_column: str | None = "created_at",
        owner_codec: Callable[[Any], Any] | None = None,
        legacy_guard_source_aliases: Mapping[str, str] | None = None,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._tbl = _resolve_sa_table(table)
        self._json_col = json_column
        self._nested_key = nested_key
        self._run_id_col = run_id_column
        self._conv_col = conversation_uid_column
        self._user_col = user_id_column
        self._mode_col = mode_column
        self._created_col = created_at_column
        self._owner_codec = owner_codec
        self._legacy_aliases = dict(legacy_guard_source_aliases or {})
        self._sanitizer = sanitizer or TextSanitizer()
        self._post_sanitizer = post_sanitizer

    def _coerce_guard_source(self, raw: Any) -> Any:
        norm = normalize_guard_source(raw)
        if norm is not None:
            return norm
        if raw is None:
            return None
        alias = self._legacy_aliases.get(str(raw).strip().lower())
        return normalize_guard_source(alias) if alias is not None else None

    def _decode_payload(self, row: RowMapping) -> TurnAuditRecord | None:
        raw_bag = row[self._json_col]
        if not isinstance(raw_bag, Mapping):
            return None
        payload = raw_bag.get(self._nested_key) if self._nested_key else raw_bag
        if not isinstance(payload, Mapping) or not ("runId" in payload or "run_id" in payload):
            return None
        data = dict(payload)
        if "guardSource" in data:
            data["guardSource"] = self._coerce_guard_source(data.get("guardSource"))
        elif "guard_source" in data:
            data["guard_source"] = self._coerce_guard_source(data.get("guard_source"))
        raw_phase = data.get("phase")
        if raw_phase is not None and not (isinstance(raw_phase, str) and is_turn_phase(raw_phase)):
            data["phase"] = None
        return TurnAuditRecord.model_validate(data)

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord:
        cleaned = sanitize_turn_audit(record, self._sanitizer, post_sanitizer=self._post_sanitizer)
        dumped = cleaned.model_dump(by_alias=True, mode="json")
        tbl = self._tbl

        async def _op(db: DbExecutor) -> TurnAuditRecord:
            row = (
                await db.execute(select(tbl).where(tbl.c[self._run_id_col] == cleaned.run_id))
            ).mappings().first()
            if row is not None:
                bag = dict(row[self._json_col] or {})
                if self._nested_key:
                    bag[self._nested_key] = dumped
                else:
                    bag.update(dumped)
                await db.execute(
                    update(tbl)
                    .where(tbl.c[self._run_id_col] == cleaned.run_id)
                    .values(**{self._json_col: bag})
                )
            return cleaned

        return await self._sp.run_write(_op)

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
        tbl = self._tbl
        conds: list[ColumnElement[bool]] = []
        if user_id is not None and self._user_col and self._user_col in tbl.c:
            val = self._owner_codec(user_id) if self._owner_codec else user_id
            conds.append(tbl.c[self._user_col] == val)
        if conversation_uid is not None and self._conv_col and self._conv_col in tbl.c:
            conds.append(tbl.c[self._conv_col] == conversation_uid)
        if mode is not None and self._mode_col and self._mode_col in tbl.c:
            conds.append(tbl.c[self._mode_col] == mode)
        stmt = select(tbl)
        if conds:
            stmt = stmt.where(and_(*conds))
        if self._created_col and self._created_col in tbl.c:
            stmt = stmt.order_by(tbl.c[self._created_col].desc())
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt.limit(max(limit + offset, 500)))).mappings().all()

        results: list[TurnAuditRecord] = []
        for row in rows:
            rec = self._decode_payload(row)
            if rec is None:
                continue
            if user_id is not None and str(rec.user_id) != str(user_id):
                continue
            if conversation_uid is not None and rec.conversation_uid != conversation_uid:
                continue
            if mode is not None and rec.mode != mode:
                continue
            if status is not None and str(rec.status) != str(status):
                continue
            results.append(rec)
        return results[offset : offset + limit]


class MessageCodecAdapter:
    """模式 C：面向异构消息表（软翻转/独立 tool 行/多模态延迟）的 TurnHistoryPort 投影编解码适配器。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        *,
        table: Any,
        row_to_message: Callable[[RowMapping], CanonicalMessage | None],
        message_to_row_values: Callable[[str, CanonicalMessage, int], dict[str, Any]],
        conversation_id_column: str = "conversation_uid",
        seq_column: str = "seq",
        active_where: Sequence[ColumnElement[bool]] = (),
        conversation_key_codec: Callable[[str], Any] | None = None,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._tbl = _resolve_sa_table(table)
        self._row_to_message = row_to_message
        self._message_to_row_values = message_to_row_values
        self._conv_col = conversation_id_column
        self._seq_col = seq_column
        self._active_where = tuple(active_where)
        self._conv_key_codec = conversation_key_codec
        self._locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()

    def _conv_lock(self, conversation_uid: str) -> asyncio.Lock:
        lock = self._locks.get(conversation_uid)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[conversation_uid] = lock
        return lock

    def _encode_conv_key(self, conversation_uid: str) -> Any:
        return self._conv_key_codec(conversation_uid) if self._conv_key_codec else conversation_uid

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
    ) -> list[CanonicalMessage]:
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        tbl = self._tbl
        conds: list[ColumnElement[bool]] = [
            tbl.c[self._conv_col] == self._encode_conv_key(conversation_uid),
            *self._active_where,
        ]
        if before_seq is not None:
            conds.append(tbl.c[self._seq_col] < int(before_seq))
        stmt = select(tbl).where(and_(*conds)).order_by(tbl.c[self._seq_col].desc()).limit(eff_limit)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
        out: list[CanonicalMessage] = []
        for row in reversed(rows):
            msg = self._row_to_message(row)
            if msg is not None:
                out.append(msg)
        return out

    async def get_messages(
        self,
        conversation_uid: str,
        *,
        after_seq: int = 0,
        limit: int = 100,
    ) -> list[CanonicalMessage]:
        tbl = self._tbl
        conds: list[ColumnElement[bool]] = [
            tbl.c[self._conv_col] == self._encode_conv_key(conversation_uid),
            tbl.c[self._seq_col] > max(0, after_seq),
            *self._active_where,
        ]
        stmt = select(tbl).where(and_(*conds)).order_by(tbl.c[self._seq_col].asc()).limit(limit)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
        out: list[CanonicalMessage] = []
        for row in rows:
            msg = self._row_to_message(row)
            if msg is not None:
                out.append(msg)
        return out

    async def append_messages(
        self,
        conversation_uid: str,
        messages: list[CanonicalMessage],
    ) -> int:
        if not messages:
            return 0
        tbl = self._tbl
        conv_key = self._encode_conv_key(conversation_uid)
        async with self._conv_lock(conversation_uid):
            async def _op(db: DbExecutor) -> int:
                max_seq = (
                    await db.execute(
                        select(func.coalesce(func.max(tbl.c[self._seq_col]), 0)).where(
                            tbl.c[self._conv_col] == conv_key
                        )
                    )
                ).scalar_one()
                seq = int(max_seq or 0)
                rows_to_insert: list[dict[str, Any]] = []
                for msg in messages:
                    seq += 1
                    rows_to_insert.append(self._message_to_row_values(conversation_uid, msg, seq))
                await db.execute(tbl.insert(), rows_to_insert)
                total = (
                    await db.execute(
                        select(func.count()).select_from(tbl).where(tbl.c[self._conv_col] == conv_key)
                    )
                ).scalar_one()
                return int(total or 0)

            return await self._sp.run_write(_op)


__all__ = [
    "EmbeddedJsonAuditStore",
    "MappedSqlConversationStore",
    "MappedSqlTaskLedgerStore",
    "MappedSqlToolAuditStore",
    "MessageCodecAdapter",
    "TableMappingSpec",
]
