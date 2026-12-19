"""存量自有表三模式同构适配器（模式 A 声明式单表映射 / 模式 B JSON 内嵌 / 模式 C 异构消息编解码）。"""

from __future__ import annotations

import asyncio
import logging
import uuid
import weakref
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol, cast

from sqlalchemy import Boolean as SaBoolean
from sqlalchemy import ColumnElement, CursorResult, RowMapping, Table, and_, delete, func, select, update
from sqlalchemy import String as SaString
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
    record_tool_audits_batch,
    sanitize_tool_audit,
    sanitize_turn_audit,
)

from tidaltolabs.agent_runtime_sqlalchemy.session import DbExecutor, SessionProvider, coerce_session_provider

logger = logging.getLogger(__name__)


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


def _adapt_dt_for_column(
    col: Any,
    dt: datetime | None,
    *,
    naive_utc: bool | None = None,
) -> datetime | None:
    """按目标 SQLAlchemy 列的 `timezone` 声明自动适配 naive / aware UTC 时间。"""
    if dt is None:
        return None
    aware = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    has_tz = bool(getattr(getattr(col, "type", None), "timezone", False))
    use_naive = (not has_tz) if naive_utc is None else bool(naive_utc)
    return aware.replace(tzinfo=None) if use_naive else aware


def _resolve_sa_table(table_or_model: Any) -> Table:
    if isinstance(table_or_model, Table):
        return table_or_model
    raw_tbl = getattr(table_or_model, "__table__", None)
    if isinstance(raw_tbl, Table):
        return raw_tbl
    raise TypeError(f"无法从 {table_or_model!r} 解析 SQLAlchemy Table 对象。")


@dataclass(frozen=True, slots=True)
class ParentJoinSpec:
    """声明式父子外键关联规格（支持仅存 `conversation_id` FK 而无冗余字符串键的存量表）。"""

    parent_table: Any
    fk_column: str
    parent_pk_column: str = "id"
    conversation_uid_column: str = "conversation_uid"
    user_id_column: str | None = None
    owner_codec: Callable[[Any], Any] | None = None

    @property
    def sa_table(self) -> Table:
        """解析并返回父表的 SQLAlchemy Table 对象。"""
        return _resolve_sa_table(self.parent_table)

    def encode_owner(self, value: Any) -> Any:
        """使用属主编码器转换 `user_id` / `owner_id` 值；未配置时原样返回。"""
        if value is None:
            return None
        return self.owner_codec(value) if self.owner_codec is not None else value

    def try_encode_owner(self, value: Any) -> tuple[bool, Any]:
        """安全尝试编码查询属主（仅查询/过滤路径使用，编码失败返回 `(False, None)` 以 Fail-Closed）。"""
        if value is None:
            return True, None
        try:
            return True, self.encode_owner(value)
        except (ValueError, TypeError):
            return False, None


async def _resolve_parent_pk(
    db: DbExecutor,
    pj: ParentJoinSpec,
    conversation_uid: str,
    *,
    user_id: str | int | None = None,
) -> Any | None:
    """根据外部业务会话 UID（可选叠加属主校验）查询父表主键，用于子表插入自动回填外键。"""
    ptbl = pj.sa_table
    conds: list[ColumnElement[bool]] = [ptbl.c[pj.conversation_uid_column] == conversation_uid]
    if user_id is not None and pj.user_id_column and pj.user_id_column in ptbl.c:
        conds.append(ptbl.c[pj.user_id_column] == pj.encode_owner(user_id))
    stmt = select(ptbl.c[pj.parent_pk_column]).where(and_(*conds)).limit(1)
    return (await db.execute(stmt)).scalar_one_or_none()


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
    naive_utc: bool | None = None
    parent_join: ParentJoinSpec | None = None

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

    def try_encode_owner(self, value: Any) -> tuple[bool, Any]:
        """安全尝试编码查询属主（仅查询/过滤路径使用，编码失败返回 `(False, None)` 以 Fail-Closed）。"""
        if value is None:
            return True, None
        try:
            return True, self.encode_owner(value)
        except (ValueError, TypeError):
            return False, None

    def encode_id(self, value: Any) -> Any:
        """使用 `id_codec` 转换主键或外键 ID；值为 `None` 或未配置编解码器时原样返回。"""
        if value is None:
            return None
        return self.id_codec(value) if self.id_codec is not None else value

    def encode_datetime(self, logical: str, dt: datetime | None) -> datetime | None:
        """按映射目标列的 `timezone` 声明编码 datetime（无列时默认返回 aware UTC）。"""
        if dt is None:
            return None
        if not self.has_col(logical):
            return _adapt_dt_for_column(None, dt, naive_utc=False if self.naive_utc is None else self.naive_utc)
        return _adapt_dt_for_column(self.col(logical), dt, naive_utc=self.naive_utc)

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
                    upd_values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)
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
                m.put_optional(ins_values, "created_at", m.encode_datetime("created_at", now))
                m.put_optional(ins_values, "updated_at", m.encode_datetime("updated_at", now))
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
            ok, encoded = m.try_encode_owner(user_id)
            if not ok:
                return None
            conds.append(m.col("user_id") == encoded)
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
        ok, encoded = m.try_encode_owner(user_id)
        if not ok:
            return []
        conds: list[ColumnElement[bool]] = [m.col("user_id") == encoded]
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
                values[m.col_name("updated_at")] = m.encode_datetime("updated_at", _utc_now())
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
    """模式 A 异步任务账本适配器（实现 TaskLedgerPort，支持扁平产物列、外键 JOIN、时间戳与属主校验）。"""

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
            flat_exp = _as_utc(m.get_val(row, "expires_at")) if m.has_col("expires_at") else None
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
                expires_at=flat_exp,
            )

        conv_raw = m.get_val(row, "conversation_uid") if m.has_col("conversation_uid") else None
        if conv_raw is None and "_parent_conv_uid" in row:
            conv_raw = row["_parent_conv_uid"]
        owner_raw = m.get_val(row, "owner_id") if m.has_col("owner_id") else None
        if owner_raw is None and "_parent_user_id" in row:
            owner_raw = row["_parent_user_id"]
        return AsyncTaskRecord(
            task_uid=str(m.get_val(row, "task_uid")),
            task_type=str(m.get_val(row, "task_type")),
            title=str(m.get_val(row, "title") or ""),
            status=cast(TaskStatus, logical_status),
            conversation_uid=str(conv_raw) if conv_raw is not None else None,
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

    def _has_parent_owner_col(self) -> bool:
        pj = self._m.parent_join
        return (
            pj is not None
            and pj.fk_column in self._m.sa_table.c
            and pj.user_id_column is not None
            and bool(pj.user_id_column)
            and pj.user_id_column in pj.sa_table.c
        )

    def _owner_unverifiable(self, owner_id: str | int | None) -> bool:
        return owner_id is not None and not self._m.has_col("owner_id") and not self._has_parent_owner_col()

    def _owner_filter_clauses(
        self,
        owner_id: str | int | None,
        *,
        for_update: bool = False,
    ) -> tuple[bool, list[ColumnElement[bool]]]:
        m = self._m
        if owner_id is None:
            return True, []
        if m.has_col("owner_id"):
            ok, encoded = m.try_encode_owner(owner_id)
            if not ok:
                return False, []
            return True, [m.col("owner_id") == encoded]
        if self._has_parent_owner_col():
            pj = m.parent_join
            assert pj is not None and pj.user_id_column is not None
            ptbl = pj.sa_table
            ok, encoded_owner = pj.try_encode_owner(owner_id)
            if not ok:
                return False, []
            if for_update:
                subq = select(ptbl.c[pj.parent_pk_column]).where(ptbl.c[pj.user_id_column] == encoded_owner)
                return True, [m.sa_table.c[pj.fk_column].in_(subq)]
            return True, [ptbl.c[pj.user_id_column] == encoded_owner]
        return True, []

    def _select_stmt(self) -> Any:
        m = self._m
        tbl = m.sa_table
        pj = m.parent_join
        if pj is not None and pj.fk_column in tbl.c:
            ptbl = pj.sa_table
            cols: list[Any] = [tbl, ptbl.c[pj.conversation_uid_column].label("_parent_conv_uid")]
            if pj.user_id_column and pj.user_id_column in ptbl.c:
                cols.append(ptbl.c[pj.user_id_column].label("_parent_user_id"))
            return select(*cols).select_from(
                tbl.outerjoin(ptbl, tbl.c[pj.fk_column] == ptbl.c[pj.parent_pk_column])
            )
        return select(tbl)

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
        m.put_optional(values, "created_at", m.encode_datetime("created_at", _as_utc(record.created_at) or now))
        m.put_optional(values, "updated_at", m.encode_datetime("updated_at", _as_utc(record.updated_at) or now))
        if record.status == "running":
            m.put_optional(values, "started_at", m.encode_datetime("started_at", now))
        if record.artifact is not None and record.artifact.expires_at is not None:
            m.put_optional(values, "expires_at", m.encode_datetime("expires_at", record.artifact.expires_at))

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            pj = m.parent_join
            if pj is not None and pj.fk_column in tbl.c and pj.fk_column not in values:
                if record.conversation_uid:
                    fk_val = await _resolve_parent_pk(
                        db,
                        pj,
                        record.conversation_uid,
                        user_id=record.owner_id if record.owner_id not in (None, "") else None,
                    )
                    if fk_val is not None:
                        values[pj.fk_column] = fk_val
                    elif tbl.c[pj.fk_column].nullable is False:
                        raise KeyError(f"无法为任务解析父会话外键 {record.conversation_uid!r}")
                elif tbl.c[pj.fk_column].nullable is False:
                    raise KeyError("任务缺少 conversation_uid，无法解析非空父会话外键")
            await db.execute(tbl.insert().values(**values))
            fresh = (
                await db.execute(self._select_stmt().where(self._where_with_base(m.col("task_uid") == record.task_uid)))
            ).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def get_task(
        self,
        task_uid: str,
        *,
        owner_id: str | int | None = None,
    ) -> AsyncTaskRecord | None:
        m = self._m
        if self._owner_unverifiable(owner_id):
            return None
        owner_ok, owner_conds = self._owner_filter_clauses(owner_id, for_update=False)
        if not owner_ok:
            return None
        conds: list[ColumnElement[bool]] = [
            m.col("task_uid") == task_uid,
            *owner_conds,
        ]
        async with self._sp.read_session() as db:
            row = (
                await db.execute(self._select_stmt().where(self._where_with_base(*conds)))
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
        pj = m.parent_join
        if self._owner_unverifiable(owner_id):
            return []
        conds: list[ColumnElement[bool]] = []
        if conversation_uid is not None:
            if m.has_col("conversation_uid"):
                conds.append(m.col("conversation_uid") == conversation_uid)
            elif pj is not None and pj.fk_column in tbl.c:
                conds.append(pj.sa_table.c[pj.conversation_uid_column] == conversation_uid)
        owner_ok, owner_conds = self._owner_filter_clauses(owner_id, for_update=False)
        if not owner_ok:
            return []
        conds.extend(owner_conds)
        if status is not None:
            conds.append(m.col("status") == m.encode_status(status))
        stmt = self._select_stmt()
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
        owner_id: str | int | None = None,
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table
        if self._owner_unverifiable(owner_id):
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_sel, owner_select_conds = self._owner_filter_clauses(owner_id, for_update=False)
        ok_upd, owner_update_conds = self._owner_filter_clauses(owner_id, for_update=True)
        if not ok_sel or not ok_upd:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = self._select_stmt().where(self._where_with_base(m.col("task_uid") == task_uid, *owner_select_conds))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在或无权操作: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            now = _utc_now()
            values: dict[str, Any] = {}
            if status is not None:
                values[m.col_name("status")] = m.encode_status(status)
                if status == "running" and m.has_col("started_at"):
                    values[m.col_name("started_at")] = func.coalesce(
                        m.col("started_at"),
                        m.encode_datetime("started_at", now),
                    )
            if stage is not None and m.has_col("stage"):
                values[m.col_name("stage")] = stage
            if progress_pct is not None and m.has_col("progress_pct"):
                values[m.col_name("progress_pct")] = progress_pct
            if summary_payload and m.has_col("summary_payload"):
                merged = dict(current.summary_payload)
                merged.update(summary_payload)
                values[m.col_name("summary_payload")] = merged
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)
            if values:
                await db.execute(
                    update(tbl)
                    .where(
                        self._where_with_base(
                            m.col("task_uid") == task_uid,
                            m.col("status").in_(self._active_db_statuses()),
                            *owner_update_conds,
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
        owner_id: str | int | None = None,
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table
        if self._owner_unverifiable(owner_id):
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_sel, owner_select_conds = self._owner_filter_clauses(owner_id, for_update=False)
        ok_upd, owner_update_conds = self._owner_filter_clauses(owner_id, for_update=True)
        if not ok_sel or not ok_upd:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = self._select_stmt().where(self._where_with_base(m.col("task_uid") == task_uid, *owner_select_conds))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在或无权操作: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            now = _utc_now()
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
                if m.has_col("expires_at") and artifact.expires_at is not None:
                    values[m.col_name("expires_at")] = m.encode_datetime("expires_at", artifact.expires_at)
            if summary_payload and m.has_col("summary_payload"):
                merged = dict(current.summary_payload)
                merged.update(summary_payload)
                values[m.col_name("summary_payload")] = merged
            if m.has_col("finished_at"):
                values[m.col_name("finished_at")] = m.encode_datetime("finished_at", now)
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)
            await db.execute(
                update(tbl)
                .where(
                    self._where_with_base(
                        m.col("task_uid") == task_uid,
                        m.col("status").in_(self._active_db_statuses()),
                        *owner_update_conds,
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
        owner_id: str | int | None = None,
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table
        if self._owner_unverifiable(owner_id):
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_sel, owner_select_conds = self._owner_filter_clauses(owner_id, for_update=False)
        ok_upd, owner_update_conds = self._owner_filter_clauses(owner_id, for_update=True)
        if not ok_sel or not ok_upd:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = self._select_stmt().where(self._where_with_base(m.col("task_uid") == task_uid, *owner_select_conds))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在或无权操作: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            now = _utc_now()
            values: dict[str, Any] = {m.col_name("status"): m.encode_status(status)}
            if status == "interrupted" and m.has_col("stage") and m.encode_status("interrupted") == "failed":
                values[m.col_name("stage")] = "interrupted"
            if m.has_col("error_message"):
                values[m.col_name("error_message")] = error_message
            if m.has_col("finished_at"):
                values[m.col_name("finished_at")] = m.encode_datetime("finished_at", now)
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)
            await db.execute(
                update(tbl)
                .where(
                    self._where_with_base(
                        m.col("task_uid") == task_uid,
                        m.col("status").in_(self._active_db_statuses()),
                        *owner_update_conds,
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
        now = _utc_now()
        conds: list[ColumnElement[bool]] = [m.col("status").in_(self._active_db_statuses())]
        if worker_id is not None and m.has_col("worker_id"):
            conds.append(m.col("worker_id") == worker_id)
        values: dict[str, Any] = {m.col_name("status"): m.encode_status("interrupted")}
        if m.has_col("stage") and m.encode_status("interrupted") == "failed":
            values[m.col_name("stage")] = "interrupted"
        if m.has_col("error_message"):
            values[m.col_name("error_message")] = func.coalesce(
                m.col("error_message"), "服务重启或主动停止导致任务中断"
            )
        if m.has_col("finished_at"):
            values[m.col_name("finished_at")] = m.encode_datetime("finished_at", now)
        if m.has_col("updated_at"):
            values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)

        async def _op(db: DbExecutor) -> int:
            res = cast(
                CursorResult[Any],
                await db.execute(update(tbl).where(self._where_with_base(*conds)).values(**values)),
            )
            return int(res.rowcount or 0)

        return await self._sp.run_write(_op)


class MappedSqlToolAuditStore:
    """模式 A 工具调用审计适配器（支持单表直存与 ParentJoinSpec 父表外键关联）。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        mapping: TableMappingSpec,
        *,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[ToolAuditRecord], ToolAuditRecord] | None = None,
        status_resolver: Callable[[RowMapping], ToolAuditStatus] | None = None,
        row_enricher: Callable[[ToolAuditRecord, RowMapping], ToolAuditRecord] | None = None,
        max_scan_rows: int = 5000,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._m = mapping
        self._sanitizer = sanitizer or TextSanitizer()
        self._post_sanitizer = post_sanitizer
        self._status_resolver = status_resolver
        self._row_enricher = row_enricher
        self._max_scan_rows = max(1, int(max_scan_rows))

    def _derive_status(self, row: RowMapping) -> ToolAuditStatus:
        """从独立状态列、自定义解析器或 `ok/error_code` 推导标准化工具调用状态。"""
        m = self._m
        if m.has_col("status"):
            raw = m.get_val(row, "status")
            if raw is not None and str(raw).strip():
                return cast(ToolAuditStatus, str(raw))
        if self._status_resolver is not None:
            return self._status_resolver(row)
        ok_val = bool(m.get_val(row, "ok", True))
        if ok_val:
            return "ok"
        err_code = str(m.get_val(row, "error_code") or "").upper()
        if any(tok in err_code for tok in ("FORBIDDEN", "DENIED", "BLOCKED")):
            return "blocked"
        return "error"

    def _row_to_tool(self, row: RowMapping) -> ToolAuditRecord:
        m = self._m
        status_val = self._derive_status(row)
        conv_uid = m.get_val(row, "conversation_uid") if m.has_col("conversation_uid") else None
        if conv_uid is None and "_parent_conv_uid" in row:
            conv_uid = row["_parent_conv_uid"]
        user_val = m.get_val(row, "user_id") if m.has_col("user_id") else row.get("_parent_user_id", "")
        rec = ToolAuditRecord(
            audit_uid=str(m.get_val(row, "audit_uid") or f"aud_{uuid.uuid4().hex[:10]}"),
            run_id=str(m.get_val(row, "run_id")),
            conversation_uid=str(conv_uid or ""),
            message_uid=m.opt_str(row, "message_uid"),
            user_id=str(user_val or ""),
            mode=str(m.get_val(row, "mode") or "default"),
            step_id=str(m.get_val(row, "step_id") or "") if m.has_col("step_id") else "",
            parent_step_id=m.opt_str(row, "parent_step_id"),
            subagent_id=m.opt_str(row, "subagent_id"),
            phase=str(m.get_val(row, "phase") or ""),
            tool_name=str(m.get_val(row, "tool_name")),
            pack=str(m.get_val(row, "pack") or "core"),
            risk_level=str(m.get_val(row, "risk_level") or "read") if m.has_col("risk_level") else "read",
            status=status_val,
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
        return self._row_enricher(rec, row) if self._row_enricher is not None else rec

    def _build_insert_values(self, cleaned: ToolAuditRecord) -> dict[str, Any]:
        """构建单条工具审计写入列映射字典。"""
        m = self._m
        values: dict[str, Any] = {
            **m.fixed_values,
            m.col_name("run_id"): cleaned.run_id,
            m.col_name("mode"): cleaned.mode,
            m.col_name("tool_name"): cleaned.tool_name,
        }
        m.put_optional(values, "user_id", m.encode_owner(cleaned.user_id))
        audit_uid_val: Any = cleaned.audit_uid
        if m.has_col("audit_uid") and not isinstance(m.col("audit_uid").type, SaString):
            audit_col = m.col("audit_uid")
            autoinc = getattr(audit_col, "autoincrement", True)
            is_autoinc = (autoinc is True) or (
                autoinc == "auto"
                and len(m.sa_table.primary_key.columns) == 1
                and not audit_col.foreign_keys
            )
            if getattr(audit_col, "primary_key", False) and is_autoinc:
                # 映射至单列非外键整型自增主键时优先跳过写入（即便已为 message_uid 配置 id_codec），交由数据库自动生成
                audit_uid_val = None
            elif m.id_codec is not None:
                audit_uid_val = m.encode_id(cleaned.audit_uid)
            else:
                audit_uid_val = None
        message_uid_val: Any = cleaned.message_uid
        if m.has_col("message_uid") and not isinstance(m.col("message_uid").type, SaString):
            if isinstance(cleaned.message_uid, str) and not cleaned.message_uid.strip():
                message_uid_val = None
            else:
                message_uid_val = m.encode_id(cleaned.message_uid)
        ok_write_val: Any = cleaned.ok
        if m.has_col("ok") and not isinstance(m.col("ok").type, SaBoolean):
            ok_write_val = 1 if cleaned.ok else 0
        optional_fields: dict[str, Any] = {
            "audit_uid": audit_uid_val,
            "conversation_uid": cleaned.conversation_uid,
            "message_uid": message_uid_val,
            "step_id": cleaned.step_id,
            "parent_step_id": cleaned.parent_step_id,
            "subagent_id": cleaned.subagent_id,
            "phase": cleaned.phase,
            "pack": cleaned.pack,
            "risk_level": cleaned.risk_level,
            "status": cleaned.status,
            "ok": ok_write_val,
            "masked": cleaned.masked,
            "guard_passed": cleaned.guard_passed,
            "retry_count": cleaned.retry_count,
            "latency_ms": cleaned.latency_ms,
            "error_code": cleaned.error_code,
            "reject_reason": cleaned.reject_reason,
            "args_summary": dict(cleaned.args_summary),
            "result_summary": dict(cleaned.result_summary),
            "metadata": dict(cleaned.metadata),
            "created_at": m.encode_datetime("created_at", _as_utc_req(cleaned.created_at)),
        }
        for logical, val in optional_fields.items():
            m.put_optional(values, logical, val)
        return values

    async def _attach_parent_fk(
        self,
        db: DbExecutor,
        values: dict[str, Any],
        cleaned: ToolAuditRecord,
        fk_cache: dict[tuple[str, str], Any],
    ) -> None:
        """为工具审计行回填父会话外键；批量写入时复用会话级外键缓存避免重复查表。"""
        m = self._m
        tbl = m.sa_table
        pj = m.parent_join
        if pj is None or pj.fk_column not in tbl.c or pj.fk_column in values:
            return
        if not cleaned.conversation_uid:
            if tbl.c[pj.fk_column].nullable is False:
                raise KeyError("工具审计缺少 conversation_uid，无法解析非空父会话外键")
            return
        cache_key = (cleaned.conversation_uid, str(cleaned.user_id or ""))
        if cache_key not in fk_cache:
            fk_cache[cache_key] = await _resolve_parent_pk(
                db,
                pj,
                cleaned.conversation_uid,
                user_id=cleaned.user_id or None,
            )
        fk_val = fk_cache[cache_key]
        if fk_val is not None:
            values[pj.fk_column] = fk_val
        elif tbl.c[pj.fk_column].nullable is False:
            raise KeyError(f"无法为工具审计解析父会话外键: {cleaned.conversation_uid!r}")

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord:
        cleaned = sanitize_tool_audit(record, self._sanitizer, post_sanitizer=self._post_sanitizer)
        tbl = self._m.sa_table
        values = self._build_insert_values(cleaned)

        async def _op(db: DbExecutor) -> ToolAuditRecord:
            await self._attach_parent_fk(db, values, cleaned, {})
            await db.execute(tbl.insert().values(**values))
            return cleaned

        return await self._sp.run_write(_op)

    async def record_tool_audits_batch(
        self,
        records: Sequence[ToolAuditRecord],
    ) -> list[ToolAuditRecord]:
        """单事务批量写入工具审计记录，并按会话去重缓存父表外键查询。"""
        if not records:
            return []
        cleaned_list = [
            sanitize_tool_audit(rec, self._sanitizer, post_sanitizer=self._post_sanitizer)
            for rec in records
        ]
        tbl = self._m.sa_table

        async def _op(db: DbExecutor) -> list[ToolAuditRecord]:
            fk_cache: dict[tuple[str, str], Any] = {}
            pending_group: list[dict[str, Any]] = []
            pending_keys: tuple[str, ...] | None = None
            for cleaned in cleaned_list:
                values = self._build_insert_values(cleaned)
                await self._attach_parent_fk(db, values, cleaned, fk_cache)
                keys_sig = tuple(sorted(values.keys()))
                if pending_keys is None or keys_sig == pending_keys:
                    pending_group.append(values)
                    pending_keys = keys_sig
                else:
                    await db.execute(tbl.insert(), pending_group)
                    pending_group = [values]
                    pending_keys = keys_sig
            if pending_group:
                await db.execute(tbl.insert(), pending_group)
            return cleaned_list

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
        pj = m.parent_join
        use_join = pj is not None and pj.fk_column in tbl.c

        if use_join:
            assert pj is not None
            ptbl = pj.sa_table
            cols: list[Any] = [tbl, ptbl.c[pj.conversation_uid_column].label("_parent_conv_uid")]
            if pj.user_id_column and pj.user_id_column in ptbl.c:
                cols.append(ptbl.c[pj.user_id_column].label("_parent_user_id"))
            stmt = select(*cols).select_from(
                tbl.outerjoin(ptbl, tbl.c[pj.fk_column] == ptbl.c[pj.parent_pk_column])
            )
        else:
            ptbl = tbl
            stmt = select(tbl)

        conds: list[ColumnElement[bool]] = [*m.base_where]
        if user_id is not None:
            if m.has_col("user_id"):
                ok, encoded = m.try_encode_owner(user_id)
                if not ok:
                    return []
                conds.append(m.col("user_id") == encoded)
            elif use_join and pj is not None and pj.user_id_column and pj.user_id_column in ptbl.c:
                ok, encoded = pj.try_encode_owner(user_id)
                if not ok:
                    return []
                conds.append(ptbl.c[pj.user_id_column] == encoded)
            else:
                return []
        if conversation_uid is not None:
            if m.has_col("conversation_uid"):
                conds.append(m.col("conversation_uid") == conversation_uid)
            elif use_join and pj is not None:
                conds.append(ptbl.c[pj.conversation_uid_column] == conversation_uid)
        if run_id is not None and m.has_col("run_id"):
            conds.append(m.col("run_id") == run_id)
        if mode is not None and m.has_col("mode"):
            conds.append(m.col("mode") == mode)
        need_mem_status_filter = status is not None and not m.has_col("status")
        if status is not None:
            if m.has_col("status"):
                conds.append(m.col("status") == str(status))
            elif self._status_resolver is None and m.has_col("ok"):
                # 仅未注入自定义 status_resolver 时按 ok 列 SQL 粗筛，并兼容 Boolean / Integer 存量列类型
                ok_col = m.col("ok")
                is_ok_target = str(status) == "ok"
                if isinstance(ok_col.type, SaBoolean):
                    conds.append(ok_col.is_(is_ok_target))
                else:
                    conds.append(ok_col == (1 if is_ok_target else 0))
        if conds:
            stmt = stmt.where(and_(*conds))
        order_cols: list[Any] = []
        if m.has_col("created_at"):
            order_cols.append(m.col("created_at").desc())
        if m.has_col("audit_uid"):
            order_cols.append(m.col("audit_uid").desc())
        else:
            pk_cols = list(tbl.primary_key.columns)
            if pk_cols:
                order_cols.append(pk_cols[0].desc())
        if order_cols:
            stmt = stmt.order_by(*order_cols)
        if need_mem_status_filter:
            # 有界拉取窗口并受 max_scan_rows 硬上限约束，避免无 status 列存量表大表加载 OOM
            stmt = stmt.limit(min(self._max_scan_rows, max((limit + offset) * 4, 500)))
        else:
            stmt = stmt.offset(offset).limit(limit)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
        decoded = [self._row_to_tool(r) for r in rows]
        if need_mem_status_filter:
            if len(rows) >= self._max_scan_rows:
                logger.warning(
                    "MappedSqlToolAuditStore 内存状态过滤命中 max_scan_rows=%s 上限，结果可能被截断",
                    self._max_scan_rows,
                )
            target = str(status)
            filtered = [rec for rec in decoded if rec.status == target]
            return filtered[offset : offset + limit]
        return decoded


class EmbeddedJsonAuditStore:
    """模式 B：将 TurnAuditRecord 内嵌写入/读出宿主既有表的 JSONB 列（支持主键、`base_where` 与外键关联）。"""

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
        primary_key_column: str = "id",
        base_where: Sequence[ColumnElement[bool]] = (),
        by_alias: bool = True,
        before_write_json: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
        parent_join: ParentJoinSpec | None = None,
        naive_utc: bool | None = None,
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
        self._pk_col = primary_key_column
        self._base_where = tuple(base_where)
        self._by_alias = bool(by_alias)
        self._before_write_json = before_write_json
        self._parent_join = parent_join
        self._naive_utc = naive_utc
        self._owner_codec = owner_codec
        self._legacy_aliases = dict(legacy_guard_source_aliases or {})
        self._sanitizer = sanitizer or TextSanitizer()
        self._post_sanitizer = post_sanitizer

    def adapt_datetime(self, col_name: str, dt: datetime | None) -> datetime | None:
        """按目标列 `timezone` 属性适配 datetime（列不存在且未显式指定 `naive_utc` 时默认返回 aware UTC）。"""
        if col_name not in self._tbl.c:
            return _adapt_dt_for_column(None, dt, naive_utc=False if self._naive_utc is None else self._naive_utc)
        return _adapt_dt_for_column(self._tbl.c[col_name], dt, naive_utc=self._naive_utc)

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
        if "_parent_conv_uid" in row and row["_parent_conv_uid"] is not None:
            existing_conv = data.get("conversation_uid") or data.get("conversationUid") or data.get("conversationId")
            if not str(existing_conv or "").strip():
                data.pop("conversationId", None)
                data.pop("conversationUid", None)
                data["conversation_uid"] = str(row["_parent_conv_uid"])
        elif self._conv_col and self._conv_col in row and row[self._conv_col] is not None:
            existing_conv = data.get("conversation_uid") or data.get("conversationUid") or data.get("conversationId")
            if not str(existing_conv or "").strip():
                data.pop("conversationId", None)
                data.pop("conversationUid", None)
                data["conversation_uid"] = str(row[self._conv_col])
        if "_parent_user_id" in row and row["_parent_user_id"] is not None:
            raw_uid = data.get("user_id")
            if raw_uid is None or str(raw_uid).strip() == "":
                raw_uid = data.get("userId")
            if raw_uid is None or str(raw_uid).strip() == "":
                data.pop("userId", None)
                data["user_id"] = str(row["_parent_user_id"])
        elif self._user_col and self._user_col in row and row[self._user_col] is not None:
            raw_uid = data.get("user_id")
            if raw_uid is None or str(raw_uid).strip() == "":
                raw_uid = data.get("userId")
            if raw_uid is None or str(raw_uid).strip() == "":
                data.pop("userId", None)
                data["user_id"] = str(row[self._user_col])
        if self._mode_col and self._mode_col in row and row[self._mode_col] is not None:
            raw_mode = data.get("mode")
            if raw_mode is None or str(raw_mode).strip() == "":
                data["mode"] = str(row[self._mode_col])
        if data.get("created_at") is None and data.get("createdAt") is None:
            if self._created_col and self._created_col in row and row[self._created_col] is not None:
                row_dt = _as_utc(row[self._created_col])
                if row_dt is not None:
                    data.pop("createdAt", None)
                    data["created_at"] = row_dt
        return TurnAuditRecord.model_validate(data)

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord:
        cleaned = sanitize_turn_audit(record, self._sanitizer, post_sanitizer=self._post_sanitizer)
        dumped = cleaned.model_dump(by_alias=self._by_alias, mode="json")
        tbl = self._tbl

        async def _op(db: DbExecutor) -> TurnAuditRecord:
            conds: list[ColumnElement[bool]] = [tbl.c[self._run_id_col] == cleaned.run_id, *self._base_where]
            pj = self._parent_join
            if pj is not None and pj.fk_column in tbl.c:
                if not cleaned.conversation_uid or not cleaned.conversation_uid.strip():
                    # 配置了父子外键关联但缺少 conversation_uid 时 Fail-Closed 跳过，防止误改他人行
                    return cleaned
                parent_pk = await _resolve_parent_pk(
                    db,
                    pj,
                    cleaned.conversation_uid,
                    user_id=cleaned.user_id or None,
                )
                if parent_pk is None:
                    # 找不到归属当前会话/属主的父记录时 Fail-Closed 跳过，防止误改同 run_id 他人行
                    return cleaned
                conds.append(tbl.c[pj.fk_column] == parent_pk)
            sel = select(tbl).where(and_(*conds))
            order_cols: list[Any] = []
            if self._created_col and self._created_col in tbl.c:
                order_cols.append(tbl.c[self._created_col].desc())
            if self._pk_col in tbl.c:
                order_cols.append(tbl.c[self._pk_col].desc())
            if order_cols:
                sel = sel.order_by(*order_cols)
            row = (await db.execute(sel.limit(1))).mappings().first()
            if row is not None:
                bag = dict(row[self._json_col] or {})
                if self._nested_key:
                    bag[self._nested_key] = dumped
                else:
                    bag.update(dumped)
                if self._before_write_json is not None:
                    bag = dict(self._before_write_json(bag))
                if self._pk_col in tbl.c and self._pk_col in row:
                    upd_where: ColumnElement[bool] = tbl.c[self._pk_col] == row[self._pk_col]
                else:
                    upd_where = and_(*conds)
                await db.execute(
                    update(tbl)
                    .where(upd_where)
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
        pj = self._parent_join
        use_join = pj is not None and pj.fk_column in tbl.c

        if use_join:
            assert pj is not None
            ptbl = pj.sa_table
            cols: list[Any] = [tbl, ptbl.c[pj.conversation_uid_column].label("_parent_conv_uid")]
            if pj.user_id_column and pj.user_id_column in ptbl.c:
                cols.append(ptbl.c[pj.user_id_column].label("_parent_user_id"))
            stmt = select(*cols).select_from(
                tbl.outerjoin(ptbl, tbl.c[pj.fk_column] == ptbl.c[pj.parent_pk_column])
            )
        else:
            ptbl = tbl
            stmt = select(tbl)

        conds: list[ColumnElement[bool]] = [*self._base_where]
        sql_filtered_user = False
        sql_filtered_conv = False
        if user_id is not None:
            if self._user_col and self._user_col in tbl.c:
                try:
                    val = self._owner_codec(user_id) if self._owner_codec else user_id
                except (ValueError, TypeError):
                    return []
                conds.append(tbl.c[self._user_col] == val)
                sql_filtered_user = True
            elif use_join and pj is not None and pj.user_id_column and pj.user_id_column in ptbl.c:
                ok, encoded = pj.try_encode_owner(user_id)
                if not ok:
                    return []
                conds.append(ptbl.c[pj.user_id_column] == encoded)
                sql_filtered_user = True
        if conversation_uid is not None:
            if self._conv_col and self._conv_col in tbl.c:
                conds.append(tbl.c[self._conv_col] == conversation_uid)
                sql_filtered_conv = True
            elif use_join and pj is not None:
                conds.append(ptbl.c[pj.conversation_uid_column] == conversation_uid)
                sql_filtered_conv = True
        if mode is not None and self._mode_col and self._mode_col in tbl.c:
            conds.append(tbl.c[self._mode_col] == mode)
        if conds:
            stmt = stmt.where(and_(*conds))
        order_cols: list[Any] = []
        if self._created_col and self._created_col in tbl.c:
            order_cols.append(tbl.c[self._created_col].desc())
        if self._pk_col in tbl.c:
            order_cols.append(tbl.c[self._pk_col].desc())
        if order_cols:
            stmt = stmt.order_by(*order_cols)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt.limit(max(limit + offset, 500)))).mappings().all()

        results: list[TurnAuditRecord] = []
        for row in rows:
            rec = self._decode_payload(row)
            if rec is None:
                continue
            if user_id is not None and not sql_filtered_user and str(rec.user_id) != str(user_id):
                continue
            if conversation_uid is not None and not sql_filtered_conv and rec.conversation_uid != conversation_uid:
                continue
            if mode is not None and rec.mode != mode:
                continue
            if status is not None and str(rec.status) != str(status):
                continue
            results.append(rec)
        return results[offset : offset + limit]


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
        naive_utc: bool | None = None,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._tbl = _resolve_sa_table(table)
        self._row_to_message = row_to_message
        self._message_to_row_values = message_to_row_values
        self._conv_col = conversation_id_column
        self._seq_col = seq_column
        self._active_where = tuple(active_where)
        self._conv_key_codec = conversation_key_codec
        self._naive_utc = naive_utc
        self._locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()

    def adapt_datetime(self, col_name: str, dt: datetime | None) -> datetime | None:
        """按目标消息表列的 `timezone` 声明自动适配 naive / aware UTC 时间（缺省列按 aware UTC 处理）。"""
        if col_name not in self._tbl.c:
            return _adapt_dt_for_column(None, dt, naive_utc=False if self._naive_utc is None else self._naive_utc)
        return _adapt_dt_for_column(self._tbl.c[col_name], dt, naive_utc=self._naive_utc)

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
    "CompositeAuditStore",
    "EmbeddedJsonAuditStore",
    "MappedSqlConversationStore",
    "MappedSqlTaskLedgerStore",
    "MappedSqlToolAuditStore",
    "MessageCodecAdapter",
    "ParentJoinSpec",
    "TableMappingSpec",
]
