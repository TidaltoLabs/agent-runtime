"""模式 C 异构消息表投影编解码适配器（支持 user_id 属主隔离与 PG 咨询锁/SAVEPOINT 重试）。"""

from __future__ import annotations

import asyncio
import random
import weakref
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import ColumnElement, RowMapping, and_, func, or_, select, text
from sqlalchemy import String as SaString
from sqlalchemy.exc import IntegrityError, OperationalError
from tidaltolabs.agent_protocol import CanonicalMessage
from tidaltolabs.agent_runtime import ConversationAccessError

from tidaltolabs.agent_runtime_sqlalchemy._utils import _adapt_dt_for_column, _resolve_sa_table
from tidaltolabs.agent_runtime_sqlalchemy.adapters.mapping import ParentJoinSpec
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
    executor_dialect_name,
)


@dataclass(frozen=True, kw_only=True)
class MessageCodecTableSpec:
    """模式 C 异构消息表的表结构、列映射与属主校验配置。"""

    table: Any
    conversation_id_column: str = "conversation_uid"
    seq_column: str = "seq"
    active_where: Sequence[ColumnElement[bool]] = ()
    conversation_key_codec: Callable[[str], Any] | None = None
    naive_utc: bool | None = None
    user_id_column: str | None = None
    owner_codec: Callable[[Any], Any] | None = None
    parent_join: ParentJoinSpec | None = None
    owner_checker: Callable[[DbExecutor, str, str | int], Awaitable[bool]] | None = None
    dialect: str | None = None


@dataclass(frozen=True, kw_only=True)
class MessageRowCodec:
    """模式 C 异构消息表行与 CanonicalMessage 之间的双向编解码器。"""

    row_to_message: Callable[[RowMapping], CanonicalMessage | None]
    message_to_row_values: Callable[[str, CanonicalMessage, int], dict[str, Any]]


class MessageCodecAdapter:
    """模式 C：面向异构消息表（软翻转/独立 tool 行/多模态延迟）的 TurnHistoryPort 投影编解码适配器。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        spec: MessageCodecTableSpec,
        codec: MessageRowCodec,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._tbl = _resolve_sa_table(spec.table)
        self._row_to_message = codec.row_to_message
        self._message_to_row_values = codec.message_to_row_values
        self._conv_col = spec.conversation_id_column
        self._seq_col = spec.seq_column
        self._active_where = tuple(spec.active_where)
        self._conv_key_codec = spec.conversation_key_codec
        self._naive_utc = spec.naive_utc
        self._user_id_col = spec.user_id_column
        self._owner_codec = spec.owner_codec
        self._parent_join = spec.parent_join
        self._owner_checker = spec.owner_checker
        self._dialect = spec.dialect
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

    def _encode_owner_or_deny(self, user_id: str | int) -> Any:
        try:
            return self._owner_codec(user_id) if self._owner_codec is not None else user_id
        except (ValueError, TypeError) as exc:
            raise ConversationAccessError("会话属主标识无法编码，拒绝跨用户访问。") from exc

    def _uses_parent_fk(self) -> bool:
        """判定是否启用拓扑 A（外键子表：仅存外键列，无冗余字符串 conversation_uid 列）。"""
        pj = self._parent_join
        if pj is None:
            return False
        return (
            pj.fk_column in self._tbl.c
            and pj.fk_column != pj.conversation_uid_column
            and (self._conv_col == pj.fk_column or self._conv_col not in self._tbl.c)
        )

    def _filter_column(self) -> Any:
        """返回当前表拓扑对应的会话过滤列（拓扑 A 为外键列，拓扑 B 为会话键列）。"""
        if self._uses_parent_fk() and self._parent_join is not None:
            return self._tbl.c[self._parent_join.fk_column]
        return self._tbl.c[self._conv_col]

    async def _resolve_parent_context(
        self,
        db: DbExecutor,
        conversation_uid: str,
        user_id: str | int | None,
        *,
        for_write: bool,
    ) -> tuple[bool, Any]:
        """解析父会话上下文与子表过滤键；对父会话缺失与跨用户访问一律 Fail-Closed。"""
        if not self._uses_parent_fk():
            exists = await self._assert_owner(db, conversation_uid, user_id, for_write=for_write)
            if not exists:
                return False, None
            return True, self._encode_conv_key(conversation_uid)

        pj = self._parent_join
        assert pj is not None
        ptbl = pj.sa_table
        conv_col = ptbl.c[pj.conversation_uid_column]
        pk_col = ptbl.c[pj.parent_pk_column]
        lookup_conv: Any = conversation_uid
        if pj.id_codec is not None and not isinstance(conv_col.type, SaString):
            ok_id, encoded_id = pj.try_encode_id(conversation_uid)
            if not ok_id:
                if for_write:
                    raise ConversationAccessError("会话标识无法编码，拒绝写入。")
                return False, None
            lookup_conv = encoded_id

        has_parent_owner_col = pj.user_id_column is not None and pj.user_id_column in ptbl.c
        check_parent_owner = user_id is not None and self._owner_checker is None and has_parent_owner_col
        encoded_owner: Any = None
        if check_parent_owner:
            ok_owner, encoded_owner = pj.try_encode_owner(user_id)
            if not ok_owner:
                raise ConversationAccessError("会话属主标识无法编码，拒绝跨用户访问。")

        select_cols: list[Any] = [pk_col]
        if check_parent_owner and pj.user_id_column is not None:
            select_cols.append(ptbl.c[pj.user_id_column])
        row = (
            await db.execute(select(*select_cols).where(conv_col == lookup_conv).limit(1))
        ).first()
        if row is None:
            if for_write:
                raise ConversationAccessError("未找到目标父会话，拒绝写入。")
            return False, None

        parent_pk = row[0]
        if user_id is not None:
            if self._owner_checker is not None:
                if not await self._owner_checker(db, conversation_uid, user_id):
                    raise ConversationAccessError("会话属主校验未通过，禁止跨用户访问或写入。")
            elif check_parent_owner:
                parent_owner = row[1]
                if parent_owner is None or str(parent_owner) != str(encoded_owner):
                    raise ConversationAccessError("会话已被其他用户占用，禁止跨用户访问或写入。")
            elif self._user_id_col and self._user_id_col in self._tbl.c:
                encoded = self._encode_owner_or_deny(user_id)
                conflict = (
                    await db.execute(
                        select(self._tbl.c[self._user_id_col])
                        .where(
                            and_(
                                self._tbl.c[pj.fk_column] == parent_pk,
                                or_(
                                    self._tbl.c[self._user_id_col] != encoded,
                                    self._tbl.c[self._user_id_col].is_(None),
                                ),
                            )
                        )
                        .limit(1)
                    )
                ).first()
                if conflict is not None:
                    raise ConversationAccessError("会话已被其他用户占用，禁止跨用户访问或写入。")
            else:
                raise ConversationAccessError(
                    "MessageCodecAdapter 未配置可用的属主校验机制（user_id_column / parent_join / owner_checker），"
                    "已按 Fail-Closed 拒绝带 user_id 的访问。"
                )
        return True, parent_pk

    async def _assert_owner(
        self,
        db: DbExecutor,
        conversation_uid: str,
        user_id: str | int | None,
        *,
        for_write: bool = True,
    ) -> bool:
        """按 owner_checker -> parent_join -> user_id_column 顺序校验属主；均不可用时 Fail-Closed。

        父会话缺失时统一拓扑 A/B 语义：读路径返回 `False`（上层返回 `[]`），写路径抛 `ConversationAccessError`。
        """
        if user_id is None:
            return True
        if self._owner_checker is not None:
            if not await self._owner_checker(db, conversation_uid, user_id):
                raise ConversationAccessError("会话属主校验未通过，禁止跨用户访问或写入。")
            return True
        pj = self._parent_join
        if pj is not None and pj.user_id_column and pj.user_id_column in pj.sa_table.c:
            ptbl = pj.sa_table
            ok, encoded = pj.try_encode_owner(user_id)
            if not ok:
                raise ConversationAccessError("会话属主标识无法编码，拒绝跨用户访问。")
            conv_col = ptbl.c[pj.conversation_uid_column]
            lookup_conv: Any = conversation_uid
            if pj.id_codec is not None and not isinstance(conv_col.type, SaString):
                ok_id, encoded_id = pj.try_encode_id(conversation_uid)
                if not ok_id:
                    if for_write:
                        raise ConversationAccessError("会话标识无法编码，拒绝跨用户写入。")
                    return False
                lookup_conv = encoded_id
            row = (
                await db.execute(
                    select(ptbl.c[pj.user_id_column]).where(conv_col == lookup_conv).limit(1)
                )
            ).first()
            if row is None:
                if for_write:
                    raise ConversationAccessError("未找到目标父会话，拒绝跨用户访问或写入。")
                return False
            if row[0] is None or str(row[0]) != str(encoded):
                raise ConversationAccessError("会话已被其他用户占用，禁止跨用户访问或写入。")
            return True
        if self._user_id_col and self._user_id_col in self._tbl.c:
            encoded = self._encode_owner_or_deny(user_id)
            conv_key = self._encode_conv_key(conversation_uid)
            conflict = (
                await db.execute(
                    select(self._tbl.c[self._user_id_col])
                    .where(
                        and_(
                            self._tbl.c[self._conv_col] == conv_key,
                            or_(
                                self._tbl.c[self._user_id_col] != encoded,
                                self._tbl.c[self._user_id_col].is_(None),
                            ),
                        )
                    )
                    .limit(1)
                )
            ).first()
            if conflict is not None:
                raise ConversationAccessError("会话已被其他用户占用，禁止跨用户访问或写入。")
            return True
        raise ConversationAccessError(
            "MessageCodecAdapter 未配置可用的属主校验机制（user_id_column / parent_join / owner_checker），"
            "已按 Fail-Closed 拒绝带 user_id 的访问。"
        )

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
        user_id: str | int | None = None,
    ) -> list[CanonicalMessage]:
        eff_limit = max(0, int(limit))
        tbl = self._tbl
        filter_col = self._filter_column()
        async with self._sp.read_session() as db:
            found, filter_val = await self._resolve_parent_context(
                db,
                conversation_uid,
                user_id,
                for_write=False,
            )
            if not found or eff_limit == 0:
                return []
            conds: list[ColumnElement[bool]] = [
                filter_col == filter_val,
                *self._active_where,
            ]
            if before_seq is not None:
                conds.append(tbl.c[self._seq_col] < int(before_seq))
            stmt = select(tbl).where(and_(*conds)).order_by(tbl.c[self._seq_col].desc()).limit(eff_limit)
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
        user_id: str | int | None = None,
    ) -> list[CanonicalMessage]:
        tbl = self._tbl
        filter_col = self._filter_column()
        async with self._sp.read_session() as db:
            found, filter_val = await self._resolve_parent_context(
                db,
                conversation_uid,
                user_id,
                for_write=False,
            )
            if not found:
                return []
            conds: list[ColumnElement[bool]] = [
                filter_col == filter_val,
                tbl.c[self._seq_col] > max(0, after_seq),
                *self._active_where,
            ]
            stmt = select(tbl).where(and_(*conds)).order_by(tbl.c[self._seq_col].asc()).limit(limit)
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
        *,
        user_id: str | int | None = None,
    ) -> int:
        if not messages:
            if user_id is not None:
                async with self._sp.read_session() as db:
                    await self._resolve_parent_context(
                        db,
                        conversation_uid,
                        user_id,
                        for_write=True,
                    )
            return 0
        tbl = self._tbl
        use_parent_fk = self._uses_parent_fk()
        pj = self._parent_join
        filter_col = self._filter_column()
        max_attempts = 5
        async with self._conv_lock(conversation_uid):
            for attempt in range(max_attempts):

                async def _op(db: DbExecutor) -> int:
                    # PostgreSQL 下使用 64 位事务级咨询锁串行化同会话 seq 分配；SQLite/未知方言安全跳过
                    if (
                        executor_dialect_name(
                            db,
                            self._sp.dialect_name,
                            explicit_dialect=self._dialect,
                        )
                        == "postgresql"
                    ):
                        await db.execute(
                            text(
                                "SELECT pg_advisory_xact_lock("
                                "hashtextextended(CAST(:conversation_uid AS TEXT), 0))"
                            ),
                            {"conversation_uid": conversation_uid},
                        )
                    _, filter_val = await self._resolve_parent_context(
                        db,
                        conversation_uid,
                        user_id,
                        for_write=True,
                    )
                    async with db.begin_nested():
                        max_seq = (
                            await db.execute(
                                select(func.coalesce(func.max(tbl.c[self._seq_col]), 0)).where(
                                    filter_col == filter_val
                                )
                            )
                        ).scalar_one()
                        seq = int(max_seq or 0)
                        rows_to_insert: list[dict[str, Any]] = []
                        encoded_child_owner: Any = None
                        fill_child_owner = (
                            self._user_id_col is not None
                            and self._user_id_col in tbl.c
                            and user_id is not None
                        )
                        if fill_child_owner and user_id is not None:
                            encoded_child_owner = self._encode_owner_or_deny(user_id)
                        for msg in messages:
                            seq += 1
                            row_vals = self._message_to_row_values(conversation_uid, msg, seq)
                            if use_parent_fk and pj is not None and row_vals.get(pj.fk_column) is None:
                                row_vals[pj.fk_column] = filter_val
                            if fill_child_owner and self._user_id_col is not None:
                                if row_vals.get(self._user_id_col) is None:
                                    row_vals[self._user_id_col] = encoded_child_owner
                            rows_to_insert.append(row_vals)
                        await db.execute(tbl.insert(), rows_to_insert)
                        total = (
                            await db.execute(
                                select(func.count()).select_from(tbl).where(filter_col == filter_val)
                            )
                        ).scalar_one()
                        return int(total or 0)

                try:
                    return await self._sp.run_write(_op)
                except (IntegrityError, OperationalError):
                    if attempt >= max_attempts - 1:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt) + random.uniform(0.0, 0.01))
        return 0


__all__ = [
    "MessageCodecAdapter",
    "MessageCodecTableSpec",
    "MessageRowCodec",
]
