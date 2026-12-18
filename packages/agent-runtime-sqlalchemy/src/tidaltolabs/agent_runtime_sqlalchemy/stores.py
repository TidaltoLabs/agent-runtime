"""基于 SQLAlchemy 2.0 SessionProvider 的四大标准化套表 Store 与 Suite 门面。"""

from __future__ import annotations

import asyncio
import hashlib
import random
import uuid
import weakref
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, RowMapping, and_, delete, func, or_, select, text, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine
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
    TurnPhase,
    is_turn_phase,
    normalize_guard_source,
)
from tidaltolabs.agent_runtime import (
    ConversationAccessError,
    ConversationRecord,
    ScheduledJobRecord,
    sanitize_tool_audit,
    sanitize_turn_audit,
)

from tidaltolabs.agent_runtime_sqlalchemy.migrations import (
    get_agent_schema_version,
    upgrade_agent_schema,
)
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    EngineSessionProvider,
    SessionProvider,
    coerce_session_provider,
)
from tidaltolabs.agent_runtime_sqlalchemy.tables import AgentTableBundle, build_agent_tables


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


class SqlAlchemyConversationStore:
    """基于 SessionProvider 的会话 CRUD、游标消息读取与幂等交付回写实现。"""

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

        async def _op(conn: DbExecutor) -> ConversationRecord:
            existing = (
                await conn.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
            ).mappings().first()
            if existing is not None:
                if str(existing["user_id"]) != str(user_id):
                    raise ConversationAccessError("会话已被其他用户占用，禁止覆盖属主。")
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
            else:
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
            fresh = (
                await conn.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
            ).mappings().one()
            return self._row_to_conversation(fresh)

        async with self._conv_lock(conversation_uid):
            for attempt in range(4):
                try:
                    return await self._sp.run_write(_op)
                except IntegrityError as exc:
                    orig_exc = exc

                    async def _recover(
                        conn2: DbExecutor, _orig: IntegrityError = orig_exc
                    ) -> ConversationRecord | None:
                        existing2 = (
                            await conn2.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
                        ).mappings().first()
                        if existing2 is None:
                            return None
                        if str(existing2["user_id"]) != str(user_id):
                            raise ConversationAccessError("会话已被其他用户占用，禁止覆盖属主。") from _orig
                        await conn2.execute(
                            update(tbl)
                            .where(tbl.c.conversation_uid == conversation_uid)
                            .values(
                                principal=principal if principal is not None else existing2["principal"],
                                mode=mode,
                                title=title,
                                group_name=group_name if group_name is not None else existing2["group_name"],
                                metadata=meta_dict if metadata is not None else dict(existing2["metadata"] or {}),
                                updated_at=now,
                            )
                        )
                        fresh2 = (
                            await conn2.execute(select(tbl).where(tbl.c.conversation_uid == conversation_uid))
                        ).mappings().one()
                        return self._row_to_conversation(fresh2)

                    recovered = await self._sp.run_write(_recover)
                    if recovered is not None:
                        return recovered
                    if attempt >= 3:
                        raise
                except OperationalError:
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

    async def _lock_conversation_row(self, conn: DbExecutor, conversation_uid: str) -> None:
        if self._sp.dialect_name == "postgresql":
            conv_tbl = self._tables.require("conversation")
            row = (
                await conn.execute(
                    select(conv_tbl.c.conversation_uid)
                    .where(conv_tbl.c.conversation_uid == conversation_uid)
                    .with_for_update()
                )
            ).first()
            if row is None:
                digest = hashlib.blake2b(f"conv:{conversation_uid}".encode(), digest_size=8).digest()
                lock_id = int.from_bytes(digest, byteorder="big", signed=False) & 0x7FFF_FFFF_FFFF_FFFF
                await conn.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": lock_id})

    async def append_messages(
        self,
        conversation_uid: str,
        messages: list[CanonicalMessage],
    ) -> int:
        if not messages:
            return 0
        msg_tbl = self._tables.require("message")
        conv_tbl = self._tables.require("conversation")
        max_attempts = 5
        async with self._conv_lock(conversation_uid):
            for attempt in range(max_attempts):
                now = _utc_now()

                async def _op(conn: DbExecutor, _now: datetime = now) -> int:
                    await self._lock_conversation_row(conn, conversation_uid)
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
    ) -> list[CanonicalMessage]:
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        msg_tbl = self._tables.require("message")
        conditions = [msg_tbl.c.conversation_uid == conversation_uid]
        if before_seq is not None:
            conditions.append(msg_tbl.c.seq < int(before_seq))
        stmt = select(msg_tbl).where(and_(*conditions)).order_by(msg_tbl.c.seq.desc()).limit(eff_limit)
        async with self._sp.read_session() as conn:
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
                except IntegrityError:
                    async with self._sp.read_session() as conn:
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
                    if attempt >= max_attempts - 1:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt))
                except OperationalError:
                    if attempt >= max_attempts - 1:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt) + random.uniform(0.0, 0.01))
        return False


class SqlAlchemyTaskLedgerStore:
    """基于 SessionProvider 的异步任务状态机账本实现。"""

    def __init__(self, target: AsyncEngine | SessionProvider | Any, tables: AgentTableBundle) -> None:
        self._sp = coerce_session_provider(target)
        self._tables = tables

    def _row_to_task(self, row: RowMapping) -> AsyncTaskRecord:
        art_raw = row["artifact"]
        artifact = ArtifactRef.model_validate(art_raw) if isinstance(art_raw, Mapping) else None
        return AsyncTaskRecord(
            task_uid=str(row["task_uid"]),
            task_type=str(row["task_type"]),
            title=str(row["title"]),
            status=cast(TaskStatus, str(row["status"])),
            conversation_uid=str(row["conversation_uid"]) if row["conversation_uid"] is not None else None,
            owner_id=str(row["owner_id"]) if row["owner_id"] is not None else None,
            worker_id=str(row["worker_id"]) if row["worker_id"] is not None else None,
            stage=str(row["stage"]) if row["stage"] is not None else None,
            progress_pct=int(row["progress_pct"] or 0),
            artifact=artifact,
            summary_payload=dict(row["summary_payload"] or {}),
            error_message=str(row["error_message"]) if row["error_message"] is not None else None,
            created_at=_as_utc_req(row["created_at"]),
            updated_at=_as_utc_req(row["updated_at"]),
        )

    async def create_task(self, record: AsyncTaskRecord) -> AsyncTaskRecord:
        now = _utc_now()
        tbl = self._tables.require("async_task")
        dumped_art = record.artifact.model_dump(by_alias=True, mode="json") if record.artifact else None
        created = _as_utc(record.created_at) or now
        updated = _as_utc(record.updated_at) or now

        async def _op(conn: DbExecutor) -> AsyncTaskRecord:
            await conn.execute(
                tbl.insert().values(
                    task_uid=record.task_uid,
                    task_type=record.task_type,
                    title=record.title,
                    status=record.status,
                    conversation_uid=record.conversation_uid,
                    owner_id=str(record.owner_id) if record.owner_id is not None else None,
                    worker_id=record.worker_id,
                    stage=record.stage,
                    progress_pct=record.progress_pct,
                    artifact=dumped_art,
                    summary_payload=dict(record.summary_payload),
                    error_message=record.error_message,
                    created_at=created,
                    updated_at=updated,
                )
            )
            fresh = (await conn.execute(select(tbl).where(tbl.c.task_uid == record.task_uid))).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def get_task(self, task_uid: str) -> AsyncTaskRecord | None:
        tbl = self._tables.require("async_task")
        async with self._sp.read_session() as conn:
            row = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().first()
        return self._row_to_task(row) if row is not None else None

    async def list_tasks(
        self,
        *,
        conversation_uid: str | None = None,
        owner_id: str | int | None = None,
        status: TaskStatus | None = None,
        limit: int = 50,
    ) -> list[AsyncTaskRecord]:
        tbl = self._tables.require("async_task")
        stmt = select(tbl)
        if conversation_uid is not None:
            stmt = stmt.where(tbl.c.conversation_uid == conversation_uid)
        if owner_id is not None:
            stmt = stmt.where(tbl.c.owner_id == str(owner_id))
        if status is not None:
            stmt = stmt.where(tbl.c.status == status)
        stmt = stmt.order_by(tbl.c.created_at.desc()).limit(limit)
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_task(row) for row in rows]

    async def update_task_progress(
        self,
        task_uid: str,
        *,
        status: TaskStatus | None = None,
        stage: str | None = None,
        progress_pct: int | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        tbl = self._tables.require("async_task")

        async def _op(conn: DbExecutor) -> AsyncTaskRecord:
            existing = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            merged_summary = dict(existing["summary_payload"] or {})
            if summary_payload:
                merged_summary.update(summary_payload)
            eff_status = str(existing["status"])
            if eff_status in {"succeeded", "failed", "cancelled", "interrupted", "expired"}:
                return self._row_to_task(existing)
            if status is not None:
                eff_status = str(status)
            await conn.execute(
                update(tbl)
                .where(and_(tbl.c.task_uid == task_uid, tbl.c.status.in_(["queued", "running"])))
                .values(
                    status=eff_status,
                    stage=stage if stage is not None else existing["stage"],
                    progress_pct=progress_pct if progress_pct is not None else existing["progress_pct"],
                    summary_payload=merged_summary,
                    updated_at=_utc_now(),
                )
            )
            fresh = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def complete_task(
        self,
        task_uid: str,
        *,
        artifact: ArtifactRef | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        tbl = self._tables.require("async_task")

        async def _op(conn: DbExecutor) -> AsyncTaskRecord:
            existing = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            if str(existing["status"]) in {"succeeded", "failed", "cancelled", "interrupted", "expired"}:
                return self._row_to_task(existing)
            merged_summary = dict(existing["summary_payload"] or {})
            if summary_payload:
                merged_summary.update(summary_payload)
            dumped_art = artifact.model_dump(by_alias=True, mode="json") if artifact else None
            await conn.execute(
                update(tbl)
                .where(and_(tbl.c.task_uid == task_uid, tbl.c.status.in_(["queued", "running"])))
                .values(
                    status="succeeded",
                    progress_pct=100,
                    artifact=dumped_art,
                    summary_payload=merged_summary,
                    updated_at=_utc_now(),
                )
            )
            fresh = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def fail_task(
        self,
        task_uid: str,
        *,
        error_message: str,
        status: TaskStatus = "failed",
    ) -> AsyncTaskRecord:
        tbl = self._tables.require("async_task")

        async def _op(conn: DbExecutor) -> AsyncTaskRecord:
            existing = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在: {task_uid}")
            if str(existing["status"]) in {"succeeded", "failed", "cancelled", "interrupted", "expired"}:
                return self._row_to_task(existing)
            await conn.execute(
                update(tbl)
                .where(and_(tbl.c.task_uid == task_uid, tbl.c.status.in_(["queued", "running"])))
                .values(
                    status=status,
                    error_message=error_message,
                    updated_at=_utc_now(),
                )
            )
            fresh = (await conn.execute(select(tbl).where(tbl.c.task_uid == task_uid))).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def mark_interrupted_running_tasks(self, *, worker_id: str | None = None) -> int:
        tbl = self._tables.require("async_task")
        now = _utc_now()
        cond: ColumnElement[bool] = tbl.c.status.in_(["queued", "running"])
        if worker_id is not None:
            cond = and_(cond, tbl.c.worker_id == worker_id)

        async def _op(conn: DbExecutor) -> int:
            res = await conn.execute(
                update(tbl)
                .where(cond)
                .values(
                    status="interrupted",
                    error_message=func.coalesce(tbl.c.error_message, "服务重启或主动停止导致任务中断"),
                    updated_at=now,
                )
            )
            return int(cast(CursorResult[Any], res).rowcount or 0)

        return await self._sp.run_write(_op)


class SqlAlchemyScheduleStore:
    """基于 SessionProvider 的分布式原子防重入定时调度存储实现。"""

    def __init__(self, target: AsyncEngine | SessionProvider | Any, tables: AgentTableBundle) -> None:
        self._sp = coerce_session_provider(target)
        self._tables = tables

    def _row_to_job(self, row: RowMapping) -> ScheduledJobRecord:
        return ScheduledJobRecord(
            job_uid=str(row["job_uid"]),
            name=str(row["name"]),
            interval_seconds=int(row["interval_seconds"]) if row["interval_seconds"] is not None else None,
            cron_expr=str(row["cron_expr"]) if row["cron_expr"] is not None else None,
            timezone=str(row["timezone"] or "UTC"),
            next_run_at=_as_utc_req(row["next_run_at"]),
            enabled=bool(row["enabled"]),
            mode=str(row["mode"]),
            prompt=str(row["prompt"]),
            owner_id=str(row["owner_id"]),
            principal=str(row["principal"]) if row["principal"] is not None else None,
            metadata=dict(row["metadata"] or {}),
            last_run_at=_as_utc(row["last_run_at"]),
            last_status=str(row["last_status"]) if row["last_status"] is not None else None,
            last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        )

    async def upsert_job(self, job: ScheduledJobRecord) -> ScheduledJobRecord:
        tbl = self._tables.require("scheduled_job")
        values = {
            "name": job.name,
            "interval_seconds": job.interval_seconds,
            "cron_expr": job.cron_expr,
            "timezone": job.timezone,
            "next_run_at": _as_utc_req(job.next_run_at),
            "enabled": job.enabled,
            "mode": job.mode,
            "prompt": job.prompt,
            "owner_id": job.owner_id,
            "principal": job.principal,
            "metadata": dict(job.metadata),
            "last_run_at": _as_utc(job.last_run_at),
            "last_status": job.last_status,
            "last_error": job.last_error,
        }

        async def _op(conn: DbExecutor) -> ScheduledJobRecord:
            existing = (
                await conn.execute(select(tbl.c.job_uid, tbl.c.owner_id).where(tbl.c.job_uid == job.job_uid))
            ).first()
            if existing is not None:
                if str(existing[1]) != str(job.owner_id):
                    raise PermissionError(f"无权覆写其他用户的定时任务: {job.job_uid}")
                await conn.execute(update(tbl).where(tbl.c.job_uid == job.job_uid).values(**values))
            else:
                await conn.execute(
                    tbl.insert().values(
                        job_uid=job.job_uid,
                        lease_owner=None,
                        lease_expires_at=None,
                        **values,
                    )
                )
            fresh = (await conn.execute(select(tbl).where(tbl.c.job_uid == job.job_uid))).mappings().one()
            return self._row_to_job(fresh)

        for attempt in range(2):
            try:
                return await self._sp.run_write(_op)
            except IntegrityError:
                if attempt == 1:
                    raise
        raise AssertionError("unreachable")

    async def get_job(self, job_uid: str) -> ScheduledJobRecord | None:
        tbl = self._tables.require("scheduled_job")
        async with self._sp.read_session() as conn:
            row = (await conn.execute(select(tbl).where(tbl.c.job_uid == job_uid))).mappings().first()
        return self._row_to_job(row) if row is not None else None

    async def list_jobs(
        self,
        *,
        owner_id: str | None = None,
        enabled: bool | None = None,
    ) -> list[ScheduledJobRecord]:
        tbl = self._tables.require("scheduled_job")
        stmt = select(tbl)
        if owner_id is not None:
            stmt = stmt.where(tbl.c.owner_id == str(owner_id))
        if enabled is not None:
            stmt = stmt.where(tbl.c.enabled.is_(bool(enabled)))
        stmt = stmt.order_by(tbl.c.next_run_at.asc())
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_job(row) for row in rows]

    async def toggle_job(
        self,
        job_uid: str,
        *,
        enabled: bool,
        owner_id: str | None = None,
    ) -> ScheduledJobRecord | None:
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> ScheduledJobRecord | None:
            existing = (await conn.execute(select(tbl).where(tbl.c.job_uid == job_uid))).mappings().first()
            if existing is None:
                return None
            if owner_id is not None and str(existing["owner_id"]) != str(owner_id):
                raise PermissionError(f"无权操作其他用户的定时任务: {job_uid}")
            await conn.execute(update(tbl).where(tbl.c.job_uid == job_uid).values(enabled=bool(enabled)))
            fresh = (await conn.execute(select(tbl).where(tbl.c.job_uid == job_uid))).mappings().one()
            return self._row_to_job(fresh)

        return await self._sp.run_write(_op)

    async def list_due_jobs(self, now: datetime | None = None) -> list[ScheduledJobRecord]:
        cutoff = _as_utc_req(now) if now is not None else _utc_now()
        tbl = self._tables.require("scheduled_job")
        stmt = (
            select(tbl)
            .where(and_(tbl.c.enabled.is_(True), tbl.c.next_run_at <= cutoff))
            .order_by(tbl.c.next_run_at.asc())
        )
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_job(row) for row in rows]

    async def acquire_due_lock(
        self,
        job_uid: str,
        worker_id: str,
        *,
        ttl_seconds: int = 60,
        now: datetime | None = None,
    ) -> bool:
        cur = _as_utc_req(now) if now is not None else _utc_now()
        expires_at = cur + timedelta(seconds=ttl_seconds)
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> bool:
            res = await conn.execute(
                update(tbl)
                .where(
                    and_(
                        tbl.c.job_uid == job_uid,
                        or_(
                            tbl.c.lease_owner.is_(None),
                            tbl.c.lease_owner == worker_id,
                            tbl.c.lease_expires_at <= cur,
                        ),
                    )
                )
                .values(lease_owner=worker_id, lease_expires_at=expires_at)
            )
            return int(cast(CursorResult[Any], res).rowcount or 0) > 0

        return await self._sp.run_write(_op)

    async def release_due_lock(self, job_uid: str, worker_id: str) -> None:
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> None:
            await conn.execute(
                update(tbl)
                .where(and_(tbl.c.job_uid == job_uid, tbl.c.lease_owner == worker_id))
                .values(lease_owner=None, lease_expires_at=None)
            )

        await self._sp.run_write(_op)

    async def renew_due_lock(
        self,
        job_uid: str,
        worker_id: str,
        *,
        ttl_seconds: int = 60,
        now: datetime | None = None,
    ) -> bool:
        cur = _as_utc_req(now) if now is not None else _utc_now()
        expires_at = cur + timedelta(seconds=max(1, ttl_seconds))
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> bool:
            res = await conn.execute(
                update(tbl)
                .where(and_(tbl.c.job_uid == job_uid, tbl.c.lease_owner == worker_id))
                .values(lease_expires_at=expires_at)
            )
            return int(cast(CursorResult[Any], res).rowcount or 0) > 0

        return await self._sp.run_write(_op)

    async def record_execution(
        self,
        job_uid: str,
        *,
        status: str,
        next_run_at: datetime,
        error: str | None = None,
        now: datetime | None = None,
    ) -> None:
        cur = _as_utc_req(now) if now is not None else _utc_now()
        tbl = self._tables.require("scheduled_job")

        async def _op(conn: DbExecutor) -> None:
            await conn.execute(
                update(tbl)
                .where(tbl.c.job_uid == job_uid)
                .values(
                    last_run_at=cur,
                    last_status=status,
                    last_error=error,
                    next_run_at=_as_utc_req(next_run_at),
                )
            )

        await self._sp.run_write(_op)


class SqlAlchemyAuditStore:
    """基于 SessionProvider 的标准化双表审计存储（独立事务写入 + 内置凭据脱敏）。"""

    def __init__(
        self,
        target: AsyncEngine | SessionProvider | Any,
        tables: AgentTableBundle,
        *,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
    ) -> None:
        self._sp = coerce_session_provider(target)
        self._tables = tables
        self._sanitizer = sanitizer or TextSanitizer()
        self._post_sanitizer = post_sanitizer

    def _row_to_turn_audit(self, row: RowMapping) -> TurnAuditRecord:
        raw_phase = row["phase"]
        phase_val: TurnPhase | None = (
            cast(TurnPhase, str(raw_phase))
            if isinstance(raw_phase, str) and is_turn_phase(raw_phase)
            else None
        )
        raw_tc = row["transition_count"]
        return TurnAuditRecord(
            run_id=str(row["run_id"]),
            conversation_uid=str(row["conversation_uid"]),
            user_id=str(row["user_id"]),
            principal=str(row["principal"]) if row["principal"] is not None else None,
            mode=str(row["mode"]),
            status=cast(TurnAuditStatus, str(row["status"])),
            finish_reason=str(row["finish_reason"]) if row["finish_reason"] is not None else None,
            reason_detail=str(row["reason_detail"]) if row["reason_detail"] is not None else None,
            phase=phase_val,
            transition_count=int(raw_tc or 0),
            total_steps=int(row["total_steps"] or 0),
            tool_call_count=int(row["tool_call_count"] or 0),
            subagent_count=int(row["subagent_count"] or 0),
            latency_ms=int(row["latency_ms"] or 0),
            ttft_ms=int(row["ttft_ms"]) if row["ttft_ms"] is not None else None,
            prompt_tokens=int(row["prompt_tokens"] or 0),
            completion_tokens=int(row["completion_tokens"] or 0),
            total_tokens=int(row["total_tokens"] or 0),
            cached_tokens=int(row["cached_tokens"] or 0),
            model_slot=str(row["model_slot"]) if row["model_slot"] is not None else None,
            provider_id=str(row["provider_id"]) if row["provider_id"] is not None else None,
            system1_ready=bool(row["system1_ready"]),
            guard_verdict=str(row["guard_verdict"]) if row["guard_verdict"] is not None else None,
            guard_source=normalize_guard_source(row["guard_source"]) if row["guard_source"] is not None else None,
            guard_latency_ms=int(row["guard_latency_ms"] or 0),
            fast_lane_route=str(row["fast_lane_route"]) if row["fast_lane_route"] is not None else None,
            compacted_layers=list(row["compacted_layers"] or []),
            tripped_scopes=list(row["tripped_scopes"] or []),
            error_code=str(row["error_code"]) if row["error_code"] is not None else None,
            error_message=str(row["error_message"]) if row["error_message"] is not None else None,
            telemetry=dict(row["telemetry"] or {}),
            created_at=_as_utc_req(row["created_at"]),
        )

    def _row_to_tool_audit(self, row: RowMapping) -> ToolAuditRecord:
        return ToolAuditRecord(
            audit_uid=str(row["audit_uid"]),
            run_id=str(row["run_id"]),
            conversation_uid=str(row["conversation_uid"]),
            message_uid=str(row["message_uid"]) if row["message_uid"] is not None else None,
            user_id=str(row["user_id"]),
            mode=str(row["mode"]),
            step_id=str(row["step_id"] or ""),
            parent_step_id=str(row["parent_step_id"]) if row["parent_step_id"] is not None else None,
            subagent_id=str(row["subagent_id"]) if row["subagent_id"] is not None else None,
            phase=str(row["phase"] or ""),
            tool_name=str(row["tool_name"]),
            pack=str(row["pack"] or "core"),
            risk_level=str(row["risk_level"] or "read"),
            status=cast(ToolAuditStatus, str(row["status"])),
            ok=bool(row["ok"]),
            masked=bool(row["masked"]),
            guard_passed=bool(row["guard_passed"]) if row["guard_passed"] is not None else None,
            retry_count=int(row["retry_count"] or 0),
            latency_ms=int(row["latency_ms"] or 0),
            error_code=str(row["error_code"]) if row["error_code"] is not None else None,
            reject_reason=str(row["reject_reason"]) if row["reject_reason"] is not None else None,
            args_summary=dict(row["args_summary"] or {}),
            result_summary=dict(row["result_summary"] or {}),
            metadata=dict(row["metadata"] or {}),
            created_at=_as_utc_req(row["created_at"]),
        )

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord:
        cleaned = sanitize_turn_audit(record, self._sanitizer, post_sanitizer=self._post_sanitizer)
        tbl = self._tables.require("turn_audit")
        values = {
            "conversation_uid": cleaned.conversation_uid,
            "user_id": cleaned.user_id,
            "principal": cleaned.principal,
            "mode": cleaned.mode,
            "status": cleaned.status,
            "finish_reason": cleaned.finish_reason,
            "reason_detail": cleaned.reason_detail,
            "phase": cleaned.phase,
            "transition_count": cleaned.transition_count,
            "total_steps": cleaned.total_steps,
            "tool_call_count": cleaned.tool_call_count,
            "subagent_count": cleaned.subagent_count,
            "latency_ms": cleaned.latency_ms,
            "ttft_ms": cleaned.ttft_ms,
            "prompt_tokens": cleaned.prompt_tokens,
            "completion_tokens": cleaned.completion_tokens,
            "total_tokens": cleaned.total_tokens,
            "cached_tokens": cleaned.cached_tokens,
            "model_slot": cleaned.model_slot,
            "provider_id": cleaned.provider_id,
            "system1_ready": cleaned.system1_ready,
            "guard_verdict": cleaned.guard_verdict,
            "guard_source": cleaned.guard_source,
            "guard_latency_ms": cleaned.guard_latency_ms,
            "fast_lane_route": cleaned.fast_lane_route,
            "compacted_layers": list(cleaned.compacted_layers),
            "tripped_scopes": list(cleaned.tripped_scopes),
            "error_code": cleaned.error_code,
            "error_message": cleaned.error_message,
            "telemetry": dict(cleaned.telemetry),
            "created_at": _as_utc_req(cleaned.created_at),
        }

        async def _op_insert(conn: DbExecutor) -> TurnAuditRecord:
            existing = (await conn.execute(select(tbl.c.run_id).where(tbl.c.run_id == cleaned.run_id))).first()
            if existing is not None:
                await conn.execute(update(tbl).where(tbl.c.run_id == cleaned.run_id).values(**values))
            else:
                await conn.execute(tbl.insert().values(run_id=cleaned.run_id, **values))
            fresh = (await conn.execute(select(tbl).where(tbl.c.run_id == cleaned.run_id))).mappings().one()
            return self._row_to_turn_audit(fresh)

        async def _op_update(conn: DbExecutor, orig_exc: IntegrityError) -> TurnAuditRecord:
            res = await conn.execute(update(tbl).where(tbl.c.run_id == cleaned.run_id).values(**values))
            if int(cast(CursorResult[Any], res).rowcount or 0) == 0:
                raise orig_exc
            fresh = (await conn.execute(select(tbl).where(tbl.c.run_id == cleaned.run_id))).mappings().one()
            return self._row_to_turn_audit(fresh)

        try:
            return await self._sp.run_write(_op_insert)
        except IntegrityError as exc:
            err = exc
            return await self._sp.run_write(lambda conn: _op_update(conn, err))

    def _tool_audit_values(self, cleaned: ToolAuditRecord) -> dict[str, Any]:
        return {
            "run_id": cleaned.run_id,
            "conversation_uid": cleaned.conversation_uid,
            "message_uid": cleaned.message_uid,
            "user_id": cleaned.user_id,
            "mode": cleaned.mode,
            "step_id": cleaned.step_id,
            "parent_step_id": cleaned.parent_step_id,
            "subagent_id": cleaned.subagent_id,
            "phase": cleaned.phase,
            "tool_name": cleaned.tool_name,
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

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord:
        cleaned = sanitize_tool_audit(record, self._sanitizer)
        tbl = self._tables.require("tool_audit")
        values = self._tool_audit_values(cleaned)

        async def _op_insert(conn: DbExecutor) -> ToolAuditRecord:
            existing = (
                await conn.execute(select(tbl.c.audit_uid).where(tbl.c.audit_uid == cleaned.audit_uid))
            ).first()
            if existing is not None:
                await conn.execute(update(tbl).where(tbl.c.audit_uid == cleaned.audit_uid).values(**values))
            else:
                await conn.execute(tbl.insert().values(audit_uid=cleaned.audit_uid, **values))
            fresh = (await conn.execute(select(tbl).where(tbl.c.audit_uid == cleaned.audit_uid))).mappings().one()
            return self._row_to_tool_audit(fresh)

        async def _op_update(conn: DbExecutor, orig_exc: IntegrityError) -> ToolAuditRecord:
            res = await conn.execute(update(tbl).where(tbl.c.audit_uid == cleaned.audit_uid).values(**values))
            if int(cast(CursorResult[Any], res).rowcount or 0) == 0:
                raise orig_exc
            fresh = (await conn.execute(select(tbl).where(tbl.c.audit_uid == cleaned.audit_uid))).mappings().one()
            return self._row_to_tool_audit(fresh)

        try:
            return await self._sp.run_write(_op_insert)
        except IntegrityError as exc:
            err = exc
            return await self._sp.run_write(lambda conn: _op_update(conn, err))

    async def record_tool_audits_batch(
        self,
        records: Sequence[ToolAuditRecord],
    ) -> list[ToolAuditRecord]:
        """在单次写事务内批量脱敏并插入工具调用审计记录。"""
        if not records:
            return []
        cleaned_list = [sanitize_tool_audit(rec, self._sanitizer) for rec in records]
        tbl = self._tables.require("tool_audit")
        rows_to_insert = [{"audit_uid": c.audit_uid, **self._tool_audit_values(c)} for c in cleaned_list]
        uids = [c.audit_uid for c in cleaned_list]

        async def _op(conn: DbExecutor) -> list[ToolAuditRecord]:
            await conn.execute(tbl.insert(), rows_to_insert)
            fresh_rows = (await conn.execute(select(tbl).where(tbl.c.audit_uid.in_(uids)))).mappings().all()
            by_uid = {str(row["audit_uid"]): self._row_to_tool_audit(row) for row in fresh_rows}
            return [by_uid[uid] for uid in uids if uid in by_uid]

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
        tbl = self._tables.require("turn_audit")
        stmt = select(tbl)
        if user_id is not None:
            stmt = stmt.where(tbl.c.user_id == str(user_id))
        if conversation_uid is not None:
            stmt = stmt.where(tbl.c.conversation_uid == conversation_uid)
        if mode is not None:
            stmt = stmt.where(tbl.c.mode == mode)
        if status is not None:
            stmt = stmt.where(tbl.c.status == str(status))
        stmt = stmt.order_by(tbl.c.created_at.desc()).offset(offset).limit(limit)
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_turn_audit(row) for row in rows]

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
        tbl = self._tables.require("tool_audit")
        stmt = select(tbl)
        if user_id is not None:
            stmt = stmt.where(tbl.c.user_id == str(user_id))
        if conversation_uid is not None:
            stmt = stmt.where(tbl.c.conversation_uid == conversation_uid)
        if run_id is not None:
            stmt = stmt.where(tbl.c.run_id == run_id)
        if mode is not None:
            stmt = stmt.where(tbl.c.mode == mode)
        if status is not None:
            stmt = stmt.where(tbl.c.status == str(status))
        stmt = stmt.order_by(tbl.c.created_at.desc()).offset(offset).limit(limit)
        async with self._sp.read_session() as conn:
            rows = (await conn.execute(stmt)).mappings().all()
        return [self._row_to_tool_audit(row) for row in rows]


class SqlAlchemyStoreSuite:
    """一次装配标准化套表（支持全 7 表或按需子集裁剪）及持久化 Store 的便捷门面。"""

    def __init__(
        self,
        *,
        engine: AsyncEngine | None = None,
        session_provider: SessionProvider | None = None,
        tables: AgentTableBundle,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
    ) -> None:
        if session_provider is not None:
            self.session_provider = session_provider
        elif engine is not None:
            self.session_provider = EngineSessionProvider(engine)
        else:
            raise ValueError("必须传入 engine 或 session_provider")
        self.engine = engine
        self.tables = tables
        self.conversations = SqlAlchemyConversationStore(self.session_provider, tables)
        self.task_ledger = SqlAlchemyTaskLedgerStore(self.session_provider, tables)
        self.schedules = SqlAlchemyScheduleStore(self.session_provider, tables)
        self.audits = SqlAlchemyAuditStore(
            self.session_provider,
            tables,
            sanitizer=sanitizer,
            post_sanitizer=post_sanitizer,
        )

    @classmethod
    def from_engine(
        cls,
        engine: AsyncEngine,
        *,
        table_prefix: str = "agent_",
        schema: str | None = None,
        include: Sequence[str] | None = None,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
    ) -> SqlAlchemyStoreSuite:
        """基于宿主共享 AsyncEngine 构建隔离前缀套表（支持 include 按需裁剪）与全部 Store。"""
        tables = build_agent_tables(table_prefix=table_prefix, schema=schema, include=include)
        return cls(engine=engine, tables=tables, sanitizer=sanitizer, post_sanitizer=post_sanitizer)

    @classmethod
    def from_session_provider(
        cls,
        session_provider: SessionProvider,
        *,
        table_prefix: str = "agent_",
        schema: str | None = None,
        include: Sequence[str] | None = None,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
    ) -> SqlAlchemyStoreSuite:
        """基于自定义 SessionProvider 装配 Store Suite。"""
        tables = build_agent_tables(table_prefix=table_prefix, schema=schema, include=include)
        return cls(session_provider=session_provider, tables=tables, sanitizer=sanitizer, post_sanitizer=post_sanitizer)

    async def upgrade_schema(self, *, target_version: int | None = None) -> int:
        if self.engine is None:
            raise RuntimeError("upgrade_schema 需要注入 AsyncEngine 实例")
        return await upgrade_agent_schema(
            self.engine,
            table_prefix=self.tables.table_prefix,
            schema=self.tables.schema,
            target_version=target_version,
        )

    async def get_schema_version(self) -> int:
        if self.engine is None:
            raise RuntimeError("get_schema_version 需要注入 AsyncEngine 实例")
        return await get_agent_schema_version(
            self.engine,
            table_prefix=self.tables.table_prefix,
            schema=self.tables.schema,
        )


__all__ = [
    "SqlAlchemyAuditStore",
    "SqlAlchemyConversationStore",
    "SqlAlchemyScheduleStore",
    "SqlAlchemyStoreSuite",
    "SqlAlchemyTaskLedgerStore",
]
