"""模式 A 会话元信息适配器（实现 ConversationAdminPort & SummaryPort）。"""

from __future__ import annotations

import logging
from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, RowMapping, and_, delete, select, update
from sqlalchemy.exc import IntegrityError
from tidaltolabs.agent_runtime import ConversationAccessError, ConversationRecord

from tidaltolabs.agent_runtime_sqlalchemy._utils import _as_utc_req, _utc_now
from tidaltolabs.agent_runtime_sqlalchemy.adapters.mapping import TableMappingSpec
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
)

logger = logging.getLogger(__name__)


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
        encoded_conv_uid = m.encode_id_for_col("conversation_uid", conversation_uid)

        async def _apply_update(db: DbExecutor) -> None:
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
                    .where(self._where_with_base(m.col("conversation_uid") == encoded_conv_uid))
                    .values(**upd_values)
                )

        async def _op(db: DbExecutor) -> ConversationRecord:
            stmt = select(tbl).where(self._where_with_base(m.col("conversation_uid") == encoded_conv_uid))
            existing = (await db.execute(stmt)).mappings().first()
            if existing is not None:
                if str(m.get_val(existing, "user_id")) != str(encoded_owner):
                    raise ConversationAccessError("会话已被其他用户占用，禁止覆盖属主。")
                await _apply_update(db)
            else:
                ins_values: dict[str, Any] = {
                    **m.fixed_values,
                    m.col_name("conversation_uid"): encoded_conv_uid,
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
                try:
                    # 使用 SAVEPOINT 包裹插入，唯一键冲突时原位回查校验属主后更新
                    async with db.begin_nested():
                        await db.execute(tbl.insert().values(**ins_values))
                except IntegrityError as exc:
                    existing2 = (await db.execute(stmt)).mappings().first()
                    if existing2 is None:
                        raise
                    if str(m.get_val(existing2, "user_id")) != str(encoded_owner):
                        raise ConversationAccessError("会话已被其他用户占用，禁止覆盖属主。") from exc
                    await _apply_update(db)
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_record(fresh)

        for attempt in range(2):
            try:
                return await self._sp.run_write(_op)
            except IntegrityError:
                if attempt == 1:
                    raise
        raise AssertionError("unreachable")

    async def get_conversation(
        self,
        conversation_uid: str,
        *,
        user_id: str | int | None = None,
    ) -> ConversationRecord | None:
        m = self._m
        tbl = m.sa_table
        ok_id, encoded_conv_uid = m.try_encode_id_for_col("conversation_uid", conversation_uid)
        if not ok_id:
            return None
        conds: list[ColumnElement[bool]] = [m.col("conversation_uid") == encoded_conv_uid]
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
        if mode is not None:
            if not m.has_col("mode"):
                logger.warning(
                    "MappedSqlConversationStore.list_conversations: 表 %s 缺少 mode 列，按 Fail-Closed 返回空列表",
                    tbl.name,
                )
                return []
            conds.append(m.col("mode") == mode)
        if group_name is not None:
            if not m.has_col("group_name"):
                logger.warning(
                    "MappedSqlConversationStore.list_conversations: 表 %s 缺少 group_name 列，"
                    "按 Fail-Closed 返回空列表",
                    tbl.name,
                )
                return []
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
        ok_id, encoded_conv_uid = m.try_encode_id_for_col("conversation_uid", conversation_uid)
        if not ok_id:
            return None

        async def _op(db: DbExecutor) -> ConversationRecord | None:
            stmt = select(tbl).where(self._where_with_base(m.col("conversation_uid") == encoded_conv_uid))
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
                    .where(self._where_with_base(m.col("conversation_uid") == encoded_conv_uid))
                    .values(**values)
                )
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_record(fresh)

        return await self._sp.run_write(_op)

    async def delete_conversation(self, conversation_uid: str) -> bool:
        m = self._m
        tbl = m.sa_table
        ok_id, encoded_conv_uid = m.try_encode_id_for_col("conversation_uid", conversation_uid)
        if not ok_id:
            return False

        async def _op(db: DbExecutor) -> bool:
            res = cast(
                CursorResult[Any],
                await db.execute(
                    delete(tbl).where(self._where_with_base(m.col("conversation_uid") == encoded_conv_uid))
                ),
            )
            return int(res.rowcount or 0) > 0

        return await self._sp.run_write(_op)

    async def get_rolling_summary(self, conversation_uid: str) -> str | None:
        conv = await self.get_conversation(conversation_uid)
        return conv.rolling_summary if conv is not None else None

    async def save_rolling_summary(self, conversation_uid: str, rolling_summary: str) -> None:
        await self.update_conversation(conversation_uid, rolling_summary=rolling_summary)


__all__ = ["MappedSqlConversationStore"]
