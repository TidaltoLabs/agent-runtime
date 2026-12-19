"""基于 SessionProvider 的标准化会话、游标消息、滚动摘要、交付回写与工具配对存储实现。"""

from __future__ import annotations

import asyncio
import hashlib
import random
import uuid
import weakref
from collections.abc import Sequence
from datetime import datetime
from typing import Any, cast

from sqlalchemy import CursorResult, RowMapping, and_, delete, func, select, text, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    ToolCallBlock,
    ToolResultBlock,
)
from tidaltolabs.agent_runtime import (
    ConversationAccessError,
    ConversationRecord,
    ToolResultUpsertItem,
)
from tidaltolabs.agent_runtime.ports import default_upsert_tool_results

from tidaltolabs.agent_runtime_sqlalchemy._utils import _as_utc, _as_utc_req, _utc_now
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
    executor_dialect_name,
)
from tidaltolabs.agent_runtime_sqlalchemy.tables import AgentTableBundle


class SqlAlchemyConversationStore:
    """基于 SessionProvider 的会话 CRUD、游标消息读取、滚动摘要、幂等交付回写与工具结果配对实现。"""

    def __init__(self, target: AsyncEngine | SessionProvider | Any, tables: AgentTableBundle) -> None:
        self._sp = coerce_session_provider(target)
        self._tables = tables
        self._conv_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()

    def _conv_lock(self, conversation_uid: str) -> asyncio.Lock:
        lock = self._conv_locks.get(conversation_uid)
        if lock is None:
            lock = asyncio.Lock()
            self._conv_locks[conversation_uid] = lock
        return lock

    def _row_to_conversation(self, row: RowMapping) -> ConversationRecord:
        return ConversationRecord(
            conversation_uid=str(row["conversation_uid"]),
            user_id=str(row["user_id"]),
            principal=str(row["principal"]) if row["principal"] is not None else None,
            mode=str(row["mode"]),
            title=str(row["title"]),
            group_name=str(row["group_name"]) if row["group_name"] is not None else None,
            rolling_summary=str(row["rolling_summary"]) if row["rolling_summary"] is not None else None,
            message_count=int(row["message_count"] or 0),
            metadata=dict(row["metadata"] or {}),
            created_at=_as_utc_req(row["created_at"]),
            updated_at=_as_utc_req(row["updated_at"]),
        )

    def _row_to_message(self, row: RowMapping) -> CanonicalMessage:
        meta = dict(row["metadata"] or {})
        if row["seq"] is not None:
            meta["seq"] = int(row["seq"])
        return CanonicalMessage.model_validate(
            {
                "id": str(row["message_uid"]),
                "role": str(row["role"]),
                "blocks": list(row["blocks"] or []),
                "metadata": meta,
                "createdAt": _as_utc(row["created_at"]),
            }
        )

    async def _assert_conversation_owner(
        self,
        conn: DbExecutor,
        conversation_uid: str,
        user_id: str | int | None,
    ) -> None:
        """若会话已存在且属主与传入 user_id 不符，则拒绝访问并抛出 ConversationAccessError。"""
        if user_id is None:
            return
        conv_tbl = self._tables.require("conversation")
        row = (
            await conn.execute(
                select(conv_tbl.c.user_id).where(conv_tbl.c.conversation_uid == conversation_uid).limit(1)
            )
        ).first()
        if row is not None and str(row[0]) != str(user_id):
            raise ConversationAccessError("会话已被其他用户占用，禁止跨用户访问或写入。")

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
        now = _utc_now()
        tbl = self._tables.require("conversation")
        meta_dict = dict(metadata or {})

        async def _apply_update(conn: DbExecutor, existing: RowMapping) -> None:
            await conn.execute(
                update(tbl)
                .where(tbl.c.conversation_uid == conversation_uid)
                .values(
                    principal=principal if principal is not None else existing["principal"],
                    mode=mode,
                    title=title,
                    group_name=group_name if group_name is not None else existing["group_name"],
                    metadata=meta_dict if metadata is not None else dict(existing["metadata"] or {}),
                    updated_at=now,
                )
            )

        async def _op(conn: DbExecutor) -> ConversationRecord:
            existing = (
                await conn.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
            ).mappings().first()
            if existing is not None:
                if str(existing["user_id"]) != str(user_id):
                    raise ConversationAccessError("会话已被其他用户占用，禁止覆盖属主。")
                await _apply_update(conn, existing)
            else:
                try:
                    # 使用 SAVEPOINT 包裹插入，避免唯一键冲突污染外层 PostgreSQL 事务
                    async with conn.begin_nested():
                        await conn.execute(
                            tbl.insert().values(
                                conversation_uid=conversation_uid,
                                user_id=str(user_id),
                                principal=principal,
                                mode=mode,
                                title=title,
                                group_name=group_name,
                                rolling_summary=None,
                                message_count=0,
                                metadata=meta_dict,
                                created_at=now,
                                updated_at=now,
                            )
                        )
                except IntegrityError as exc:
                    existing2 = (
                        await conn.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
                    ).mappings().first()
                    if existing2 is None:
                        raise
                    if str(existing2["user_id"]) != str(user_id):
                        raise ConversationAccessError("会话已被其他用户占用，禁止覆盖属主。") from exc
                    await _apply_update(conn, existing2)
            fresh = (
                await conn.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
            ).mappings().one()
            return self._row_to_conversation(fresh)

        async with self._conv_lock(conversation_uid):
            for attempt in range(4):
                try:
                    return await self._sp.run_write(_op)
                except (IntegrityError, OperationalError):
                    if attempt >= 3:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt) + random.uniform(0.0, 0.01))
        raise RuntimeError("create_conversation 重试耗尽")

    async def get_conversation(
        self,
        conversation_uid: str,
        *,
        user_id: str | int | None = None,
    ) -> ConversationRecord | None:
        tbl = self._tables.require("conversation")
        stmt = select(tbl).where(tbl.c.conversation_uid == conversation_uid)
        if user_id is not None:
            stmt = stmt.where(tbl.c.user_id == str(user_id))
        async with self._sp.read_session() as conn:
            row = (await conn.execute(stmt)).mappings().first()
        return self._row_to_conversation(row) if row is not None else None

    async def list_conversations(
        self,
        user_id: str | int,
        *,
        mode: str | None = None,
        group_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ConversationRecord]:
        tbl = self._tables.require("conversation")
        stmt = select(tbl).where(tbl.c.user_id == str(user_id))
        if mode is not None:
            stmt = stmt.where(tbl.c.mode == mode)
        if group_name is not None:
            stmt = stmt.where(tbl.c.group_name == group_name)
        stmt = stmt.order_by(tbl.c.updated_at.desc()).offset(offset).limit(limit)
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_conversation(row) for row in rows]

    async def update_conversation(
        self,
        conversation_uid: str,
        *,
        title: str | None = None,
        group_name: str | None = None,
        rolling_summary: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ConversationRecord | None:
        tbl = self._tables.require("conversation")

        async def _op(conn: DbExecutor) -> ConversationRecord | None:
            existing = (
                await conn.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
            ).mappings().first()
            if existing is None:
                return None
            values: dict[str, Any] = {"updated_at": _utc_now()}
            if title is not None:
                values["title"] = title
            if group_name is not None:
                values["group_name"] = group_name
            if rolling_summary is not None:
                values["rolling_summary"] = rolling_summary
            if metadata is not None:
                merged = dict(existing["metadata"] or {})
                merged.update(metadata)
                values["metadata"] = merged
            await conn.execute(update(tbl).where(tbl.c.conversation_uid == conversation_uid).values(**values))
            fresh = (
                await conn.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
            ).mappings().one()
            return self._row_to_conversation(fresh)

        async with self._conv_lock(conversation_uid):
            for attempt in range(4):
                try:
                    return await self._sp.run_write(_op)
                except OperationalError:
                    if attempt >= 3:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt) + random.uniform(0.0, 0.01))
        raise RuntimeError("update_conversation 重试耗尽")

    async def get_rolling_summary(self, conversation_uid: str) -> str | None:
        """读取指定会话的跨轮滚动摘要。"""
        conv = await self.get_conversation(conversation_uid)
        return conv.rolling_summary if conv is not None else None

    async def save_rolling_summary(self, conversation_uid: str, rolling_summary: str) -> None:
        """保存指定会话的跨轮滚动摘要。"""
        await self.update_conversation(conversation_uid, rolling_summary=rolling_summary)

    async def _lock_conversation_row(self, conn: DbExecutor, conversation_uid: str) -> None:
        if executor_dialect_name(conn, self._sp.dialect_name) == "postgresql":
            # 统一先获取事务级咨询锁，消除首建前后锁域分裂
            digest = hashlib.blake2b(f"conv:{conversation_uid}".encode(), digest_size=8).digest()
            lock_id = int.from_bytes(digest, byteorder="big", signed=False) & 0x7FFF_FFFF_FFFF_FFFF
            await conn.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": lock_id})
            conv_tbl = self._tables.require("conversation")
            await conn.execute(
                select(conv_tbl.c.conversation_uid)
                .where(conv_tbl.c.conversation_uid == conversation_uid)
                .with_for_update()
            )

    async def append_messages(
        self,
        conversation_uid: str,
        messages: list[CanonicalMessage],
        *,
        user_id: str | int | None = None,
    ) -> int:
        if not messages:
            if user_id is not None:
                async with self._sp.read_session() as conn:
                    await self._assert_conversation_owner(conn, conversation_uid, user_id)
            return 0
        msg_tbl = self._tables.require("message")
        conv_tbl = self._tables.require("conversation")
        max_attempts = 5
        async with self._conv_lock(conversation_uid):
            for attempt in range(max_attempts):
                now = _utc_now()

                async def _op(conn: DbExecutor, _now: datetime = now) -> int:
                    # 行锁 / 咨询锁留在外层事务，保持到整个写事务提交
                    await self._lock_conversation_row(conn, conversation_uid)
                    await self._assert_conversation_owner(conn, conversation_uid, user_id)
                    async with conn.begin_nested():
                        max_seq_val = (
                            await conn.execute(
                                select(func.coalesce(func.max(msg_tbl.c.seq), 0)).where(
                                    msg_tbl.c.conversation_uid == conversation_uid
                                )
                            )
                        ).scalar_one()
                        seq = int(max_seq_val or 0)
                        rows_to_insert: list[dict[str, Any]] = []
                        for msg in messages:
                            seq += 1
                            dumped = msg.model_dump(by_alias=True, mode="json")
                            rows_to_insert.append(
                                {
                                    "message_uid": msg.id or f"msg_{uuid.uuid4().hex[:12]}",
                                    "conversation_uid": conversation_uid,
                                    "seq": seq,
                                    "role": msg.role,
                                    "blocks": dumped.get("blocks", []),
                                    "task_uid": None,
                                    "metadata": dumped.get("metadata", {}),
                                    "created_at": _as_utc(msg.created_at) or _now,
                                }
                            )
                        await conn.execute(msg_tbl.insert(), rows_to_insert)
                        total_count = int(
                            (
                                await conn.execute(
                                    select(func.count()).select_from(msg_tbl).where(
                                        msg_tbl.c.conversation_uid == conversation_uid
                                    )
                                )
                            ).scalar_one()
                        )
                        await conn.execute(
                            update(conv_tbl)
                            .where(conv_tbl.c.conversation_uid == conversation_uid)
                            .values(message_count=total_count, updated_at=_now)
                        )
                        return total_count

                try:
                    return await self._sp.run_write(_op)
                except (IntegrityError, OperationalError):
                    if attempt >= max_attempts - 1:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt) + random.uniform(0.0, 0.01))
        return 0

    async def get_messages(
        self,
        conversation_uid: str,
        *,
        after_seq: int = 0,
        limit: int = 100,
    ) -> list[CanonicalMessage]:
        msg_tbl = self._tables.require("message")
        stmt = (
            select(msg_tbl)
            .where(
                and_(
                    msg_tbl.c.conversation_uid == conversation_uid,
                    msg_tbl.c.seq > max(0, after_seq),
                )
            )
            .order_by(msg_tbl.c.seq.asc())
            .limit(limit)
        )
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_message(row) for row in rows]

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
        user_id: str | int | None = None,
    ) -> list[CanonicalMessage]:
        eff_limit = max(0, int(limit))
        msg_tbl = self._tables.require("message")
        async with self._sp.read_session() as conn:
            await self._assert_conversation_owner(conn, conversation_uid, user_id)
            if eff_limit == 0:
                return []
            conditions = [msg_tbl.c.conversation_uid == conversation_uid]
            if before_seq is not None:
                conditions.append(msg_tbl.c.seq < int(before_seq))
            stmt = select(msg_tbl).where(and_(*conditions)).order_by(msg_tbl.c.seq.desc()).limit(eff_limit)
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_message(row) for row in reversed(rows)]

    async def delete_conversation(self, conversation_uid: str) -> bool:
        conv_tbl = self._tables.require("conversation")
        msg_tbl = self._tables.require("message")

        async def _op(conn: DbExecutor) -> bool:
            msg_res = cast(
                CursorResult[Any],
                await conn.execute(delete(msg_tbl).where(msg_tbl.c.conversation_uid == conversation_uid)),
            )
            conv_res = cast(
                CursorResult[Any],
                await conn.execute(delete(conv_tbl).where(conv_tbl.c.conversation_uid == conversation_uid)),
            )
            return (int(conv_res.rowcount or 0) + int(msg_res.rowcount or 0)) > 0

        async with self._conv_lock(conversation_uid):
            for attempt in range(4):
                try:
                    return await self._sp.run_write(_op)
                except OperationalError:
                    if attempt >= 3:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt) + random.uniform(0.0, 0.01))
        raise RuntimeError("delete_conversation 重试耗尽")

    async def append_delivery_message_atomic(
        self,
        conversation_uid: str,
        message: CanonicalMessage,
        task_uid: str,
    ) -> bool:
        msg_tbl = self._tables.require("message")
        conv_tbl = self._tables.require("conversation")
        max_attempts = 5
        async with self._conv_lock(conversation_uid):
            for attempt in range(max_attempts):
                now = _utc_now()

                async def _op(conn: DbExecutor, _now: datetime = now) -> bool:
                    await self._lock_conversation_row(conn, conversation_uid)
                    existing = (
                        await conn.execute(
                            select(msg_tbl.c.message_uid)
                            .where(
                                and_(
                                    msg_tbl.c.conversation_uid == conversation_uid,
                                    msg_tbl.c.task_uid == task_uid,
                                )
                            )
                            .limit(1)
                        )
                    ).first()
                    if existing is not None:
                        return False

                    max_seq_val = (
                        await conn.execute(
                            select(func.coalesce(func.max(msg_tbl.c.seq), 0)).where(
                                msg_tbl.c.conversation_uid == conversation_uid
                            )
                        )
                    ).scalar_one()
                    next_seq = int(max_seq_val or 0) + 1
                    dumped = message.model_dump(by_alias=True, mode="json")
                    try:
                        # 仅包裹插入子操作，唯一键冲突时原位回查幂等键而不终止外层 PG 事务
                        async with conn.begin_nested():
                            await conn.execute(
                                msg_tbl.insert().values(
                                    message_uid=message.id or f"msg_{uuid.uuid4().hex[:12]}",
                                    conversation_uid=conversation_uid,
                                    seq=next_seq,
                                    role=message.role,
                                    blocks=dumped.get("blocks", []),
                                    task_uid=task_uid,
                                    metadata=dumped.get("metadata", {}),
                                    created_at=_as_utc(message.created_at) or _now,
                                )
                            )
                    except IntegrityError:
                        dup = (
                            await conn.execute(
                                select(msg_tbl.c.message_uid)
                                .where(
                                    and_(
                                        msg_tbl.c.conversation_uid == conversation_uid,
                                        msg_tbl.c.task_uid == task_uid,
                                    )
                                )
                                .limit(1)
                            )
                        ).first()
                        if dup is not None:
                            return False
                        raise
                    total_count = int(
                        (
                            await conn.execute(
                                select(func.count()).select_from(msg_tbl).where(
                                    msg_tbl.c.conversation_uid == conversation_uid
                                )
                            )
                        ).scalar_one()
                    )
                    await conn.execute(
                        update(conv_tbl)
                        .where(conv_tbl.c.conversation_uid == conversation_uid)
                        .values(message_count=total_count, updated_at=_now)
                    )
                    return True

                try:
                    return await self._sp.run_write(_op)
                except (IntegrityError, OperationalError):
                    if attempt >= max_attempts - 1:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt) + random.uniform(0.0, 0.01))
        return False

    async def repair_paused_siblings(
        self,
        conversation_uid: str,
        *,
        paused_call_id: str | None = None,
        placeholder_content: str = "（该工具调用因人工确认暂停暂未执行。）",
    ) -> int:
        """为最近一条含 tool_calls 的助手消息中尚未落库结果的兄弟调用补齐占位工具行。"""
        msg_tbl = self._tables.require("message")
        conv_tbl = self._tables.require("conversation")
        async with self._conv_lock(conversation_uid):
            now = _utc_now()

            async def _op(conn: DbExecutor) -> int:
                await self._lock_conversation_row(conn, conversation_uid)
                rows = (
                    await conn.execute(
                        select(msg_tbl)
                        .where(msg_tbl.c.conversation_uid == conversation_uid)
                        .order_by(msg_tbl.c.seq.desc())
                    )
                ).mappings().all()
                msgs = [self._row_to_message(r) for r in rows]
                target_idx: int | None = None
                target_calls: list[ToolCallBlock] = []
                for idx, msg in enumerate(msgs):
                    if msg.role == "assistant":
                        calls = [b for b in msg.blocks if isinstance(b, ToolCallBlock)]
                        if calls:
                            target_idx = idx
                            target_calls = calls
                            break
                if target_idx is None or not target_calls:
                    return 0
                existing_result_ids: set[str] = set()
                for msg in msgs[:target_idx]:
                    for blk in msg.blocks:
                        if isinstance(blk, ToolResultBlock):
                            existing_result_ids.add(blk.call_id)
                missing_calls = [
                    c for c in target_calls if c.call_id != paused_call_id and c.call_id not in existing_result_ids
                ]
                if not missing_calls:
                    return 0
                seq = int(rows[0]["seq"] or 0)
                to_insert: list[dict[str, Any]] = []
                for call in missing_calls:
                    seq += 1
                    placeholder = CanonicalMessage(
                        id=f"msg_{uuid.uuid4().hex[:12]}",
                        role="tool",
                        blocks=[
                            ToolResultBlock(
                                call_id=call.call_id,
                                name=call.name,
                                content=placeholder_content,
                                is_error=False,
                            )
                        ],
                        metadata={"placeholder": True},
                        created_at=now,
                    )
                    dumped = placeholder.model_dump(by_alias=True, mode="json")
                    to_insert.append(
                        {
                            "message_uid": placeholder.id,
                            "conversation_uid": conversation_uid,
                            "seq": seq,
                            "role": "tool",
                            "blocks": dumped.get("blocks", []),
                            "task_uid": None,
                            "metadata": dumped.get("metadata", {}),
                            "created_at": now,
                        }
                    )
                async with conn.begin_nested():
                    await conn.execute(msg_tbl.insert(), to_insert)
                    total_count = int(
                        (
                            await conn.execute(
                                select(func.count()).select_from(msg_tbl).where(
                                    msg_tbl.c.conversation_uid == conversation_uid
                                )
                            )
                        ).scalar_one()
                    )
                    await conn.execute(
                        update(conv_tbl)
                        .where(conv_tbl.c.conversation_uid == conversation_uid)
                        .values(message_count=total_count, updated_at=now)
                    )
                return len(to_insert)

            return await self._sp.run_write(_op)

    async def upsert_tool_result(
        self,
        conversation_uid: str,
        *,
        call_id: str,
        name: str,
        content: str,
        is_error: bool = False,
    ) -> bool | None:
        """原地覆写匹配 call_id 的既有工具结果消息；未找到占位/旧行时返回 False 供调用方回退追加。"""
        msg_tbl = self._tables.require("message")
        async with self._conv_lock(conversation_uid):
            async def _op(conn: DbExecutor) -> bool:
                await self._lock_conversation_row(conn, conversation_uid)
                rows = (
                    await conn.execute(
                        select(msg_tbl)
                        .where(
                            and_(
                                msg_tbl.c.conversation_uid == conversation_uid,
                                msg_tbl.c.role == "tool",
                            )
                        )
                        .order_by(msg_tbl.c.seq.desc())
                    )
                ).mappings().all()
                for row in rows:
                    raw_blocks = list(row["blocks"] or [])
                    replaced = False
                    new_blocks: list[dict[str, Any]] = []
                    for blk in raw_blocks:
                        if isinstance(blk, dict) and (blk.get("callId") == call_id or blk.get("call_id") == call_id):
                            if blk.get("type") == "tool_result":
                                updated_blk = ToolResultBlock(
                                    call_id=call_id,
                                    name=name,
                                    content=content,
                                    is_error=is_error,
                                ).model_dump(by_alias=True, mode="json")
                                new_blocks.append(updated_blk)
                                replaced = True
                                continue
                        new_blocks.append(blk)
                    if replaced:
                        meta = dict(row["metadata"] or {})
                        meta.pop("placeholder", None)
                        await conn.execute(
                            update(msg_tbl)
                            .where(msg_tbl.c.message_uid == row["message_uid"])
                            .values(blocks=new_blocks, metadata=meta)
                        )
                        return True
                return False

            return await self._sp.run_write(_op)

    async def upsert_tool_results(
        self,
        conversation_uid: str,
        items: Sequence[ToolResultUpsertItem],
    ) -> list[bool]:
        """批量原地覆写工具结果，直接委托标准辅助函数 `default_upsert_tool_results`。"""
        return await default_upsert_tool_results(self, conversation_uid, items)


__all__ = ["SqlAlchemyConversationStore"]
