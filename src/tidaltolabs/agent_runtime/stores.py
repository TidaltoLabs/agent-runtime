"""会话、消息历史与异步任务账本存储端口及内存参考实现。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel
from tidaltolabs.agent_protocol import ArtifactRef, AsyncTaskRecord, CanonicalMessage, TaskStatus

from tidaltolabs.agent_runtime.errors import ConversationAccessError
from tidaltolabs.agent_runtime.ports import (
    DeliveryMessagePort,
    SummaryPort,
    TaskLedgerPort,
    TurnHistoryPort,
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_user_id(user_id: str | int | None) -> str | None:
    """归一化并校验 user_id（允许 None 与 0/'0'，拒绝 bool、空串及纯空白）。"""
    if user_id is None:
        return None
    if isinstance(user_id, bool):
        raise ValueError("user_id 不能为布尔值。")
    text = str(user_id)
    if not text.strip():
        raise ValueError("user_id 不能为空或纯空白。")
    return text


class ConversationRecord(BaseModel):
    """会话元信息记录。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    conversation_uid: str
    user_id: str | int
    principal: str | None = None
    mode: str = "default"
    title: str = "新对话"
    group_name: str | None = None
    rolling_summary: str | None = None
    message_count: int = 0
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=_utc_now)
    updated_at: datetime = Field(default_factory=_utc_now)


@runtime_checkable
class ConversationAdminPort(Protocol):
    """可选会话管理 CRUD 端口（列表、分组、更新与删除）。"""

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
    ) -> ConversationRecord: ...

    async def get_conversation(
        self,
        conversation_uid: str,
        *,
        user_id: str | int | None = None,
    ) -> ConversationRecord | None: ...

    async def list_conversations(
        self,
        user_id: str | int,
        *,
        mode: str | None = None,
        group_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ConversationRecord]: ...

    async def update_conversation(
        self,
        conversation_uid: str,
        *,
        title: str | None = None,
        group_name: str | None = None,
        rolling_summary: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ConversationRecord | None: ...

    async def get_messages(
        self,
        conversation_uid: str,
        *,
        after_seq: int | None = None,
        before_seq: int | None = None,
        limit: int = 100,
    ) -> list[CanonicalMessage]: ...

    async def delete_conversation(self, conversation_uid: str) -> bool: ...


@runtime_checkable
class ConversationStore(TurnHistoryPort, ConversationAdminPort, SummaryPort, DeliveryMessagePort, Protocol):
    """完整会话 CRUD、游标消息读取、滚动摘要与异步交付卡片幂等回写组合端口。"""


class InMemoryConversationStore:
    """线程/协程安全的内存会话存储，支持属主隔离、滚动摘要与按 task_uid 幂等交付卡片回写。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._conversations: dict[str, ConversationRecord] = {}
        self._messages: dict[str, list[CanonicalMessage]] = {}
        self._delivered_tasks: set[tuple[str, str]] = set()
        self._implicit_owners: dict[str, str] = {}

    def _assert_owner_locked(
        self,
        conversation_uid: str,
        user_id: str | int | None,
        *,
        bind_if_missing: bool = False,
    ) -> None:
        """校验会话属主（调用方须持有 self._lock）；无预建会话按需在首次写入时绑定属主。"""
        uid_str = _normalize_user_id(user_id)
        if uid_str is None:
            return
        rec = self._conversations.get(conversation_uid)
        if rec is not None:
            if str(rec.user_id) != uid_str:
                raise ConversationAccessError("会话已被其他用户占用，禁止跨用户访问或写入。")
            return
        bound = self._implicit_owners.get(conversation_uid)
        if bound is not None:
            if bound != uid_str:
                raise ConversationAccessError("会话已被其他用户绑定，禁止跨用户访问或写入。")
            return
        if bind_if_missing:
            self._implicit_owners[conversation_uid] = uid_str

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
        uid_str = _normalize_user_id(user_id)
        assert uid_str is not None
        now = _utc_now()
        async with self._lock:
            existing = self._conversations.get(conversation_uid)
            if existing is not None:
                if str(existing.user_id) != uid_str:
                    raise ConversationAccessError("会话已被其他用户占用，禁止覆盖属主。")
                updated = existing.model_copy(
                    update={
                        "principal": principal if principal is not None else existing.principal,
                        "mode": mode,
                        "title": title,
                        "group_name": group_name if group_name is not None else existing.group_name,
                        "metadata": dict(metadata) if metadata is not None else dict(existing.metadata),
                        "updated_at": now,
                    },
                    deep=True,
                )
                self._conversations[conversation_uid] = updated
                self._messages.setdefault(conversation_uid, [])
                return updated.model_copy(deep=True)

            self._assert_owner_locked(conversation_uid, user_id)
            rec = ConversationRecord(
                conversation_uid=conversation_uid,
                user_id=user_id,
                principal=principal,
                mode=mode,
                title=title,
                group_name=group_name,
                metadata=dict(metadata or {}),
                created_at=now,
                updated_at=now,
            )
            self._conversations[conversation_uid] = rec
            self._implicit_owners.pop(conversation_uid, None)
            self._messages.setdefault(conversation_uid, [])
            return rec.model_copy(deep=True)

    async def get_conversation(
        self,
        conversation_uid: str,
        *,
        user_id: str | int | None = None,
    ) -> ConversationRecord | None:
        uid_str = _normalize_user_id(user_id)
        async with self._lock:
            rec = self._conversations.get(conversation_uid)
            if rec is None:
                return None
            if uid_str is not None and str(rec.user_id) != uid_str:
                return None
            return rec.model_copy(deep=True)

    async def list_conversations(
        self,
        user_id: str | int,
        *,
        mode: str | None = None,
        group_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ConversationRecord]:
        uid_str = _normalize_user_id(user_id)
        assert uid_str is not None
        async with self._lock:
            items = [c for c in self._conversations.values() if str(c.user_id) == uid_str]
            if mode is not None:
                items = [c for c in items if c.mode == mode]
            if group_name is not None:
                items = [c for c in items if c.group_name == group_name]
            items.sort(key=lambda c: c.updated_at, reverse=True)
            sliced = items[offset : offset + limit]
            return [c.model_copy(deep=True) for c in sliced]

    async def update_conversation(
        self,
        conversation_uid: str,
        *,
        title: str | None = None,
        group_name: str | None = None,
        rolling_summary: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ConversationRecord | None:
        async with self._lock:
            rec = self._conversations.get(conversation_uid)
            if rec is None:
                return None
            if title is not None:
                rec.title = title
            if group_name is not None:
                rec.group_name = group_name
            if rolling_summary is not None:
                rec.rolling_summary = rolling_summary
            if metadata is not None:
                rec.metadata.update(metadata)
            rec.updated_at = _utc_now()
            return rec.model_copy(deep=True)

    async def get_rolling_summary(self, conversation_uid: str) -> str | None:
        """读取指定会话的跨轮滚动摘要（实现 `SummaryPort`）。"""
        async with self._lock:
            rec = self._conversations.get(conversation_uid)
            return rec.rolling_summary if rec is not None else None

    async def save_rolling_summary(self, conversation_uid: str, rolling_summary: str) -> None:
        """保存指定会话的跨轮滚动摘要（实现 `SummaryPort`）。"""
        await self.update_conversation(conversation_uid, rolling_summary=rolling_summary)

    async def append_messages(
        self,
        conversation_uid: str,
        messages: list[CanonicalMessage],
        *,
        user_id: str | int | None = None,
    ) -> int:
        if not messages:
            if user_id is not None:
                async with self._lock:
                    self._assert_owner_locked(conversation_uid, user_id)
            return 0
        async with self._lock:
            self._assert_owner_locked(conversation_uid, user_id, bind_if_missing=True)
            rec = self._conversations.get(conversation_uid)
            buf = self._messages.setdefault(conversation_uid, [])
            buf.extend(m.model_copy(deep=True) for m in messages)
            if rec is not None:
                rec.message_count = len(buf)
                rec.updated_at = _utc_now()
            return len(buf)

    async def get_messages(
        self,
        conversation_uid: str,
        *,
        after_seq: int | None = None,
        before_seq: int | None = None,
        limit: int = 100,
    ) -> list[CanonicalMessage]:
        """游标分页读取会话消息（P0-G：无游标默认返回最新 `limit` 条并按 seq ASC 返回）。"""
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        async with self._lock:
            buf = self._messages.get(conversation_uid, [])
            if not buf:
                return []
            if before_seq is not None:
                end = max(0, int(before_seq) - 1)
                start = max(0, int(after_seq)) if after_seq is not None else 0
                pool = buf[start:end]
                offset_base = start + max(0, len(pool) - eff_limit)
                sliced = pool[max(0, len(pool) - eff_limit) :]
            elif after_seq is not None:
                start = max(0, int(after_seq))
                offset_base = start
                sliced = buf[start : start + eff_limit]
            else:
                offset_base = max(0, len(buf) - eff_limit)
                sliced = buf[offset_base:]
            out: list[CanonicalMessage] = []
            for offset, msg in enumerate(sliced):
                copied = msg.model_copy(deep=True)
                copied.metadata["seq"] = offset_base + offset + 1
                out.append(copied)
            return out

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
        user_id: str | int | None = None,
    ) -> list[CanonicalMessage]:
        """按倒序取最近 `limit` 条（支持 `before_seq` 游标与属主校验），再反转为正序返回。"""
        eff_limit = max(0, int(limit))
        async with self._lock:
            self._assert_owner_locked(conversation_uid, user_id)
            if eff_limit == 0:
                return []
            buf = self._messages.get(conversation_uid, [])
            if before_seq is not None:
                # 内存消息序号以 1 为起始：seq < before_seq 对应切片 [:before_seq - 1]
                end = max(0, int(before_seq) - 1)
                pool = buf[:end]
            else:
                pool = buf
            start_idx = max(0, len(pool) - eff_limit)
            sliced = pool[start_idx:]
            out: list[CanonicalMessage] = []
            for offset, msg in enumerate(sliced):
                copied = msg.model_copy(deep=True)
                copied.metadata["seq"] = start_idx + offset + 1
                out.append(copied)
            return out

    async def delete_conversation(self, conversation_uid: str) -> bool:
        async with self._lock:
            existed = (
                conversation_uid in self._conversations
                or conversation_uid in self._messages
                or conversation_uid in self._implicit_owners
            )
            self._conversations.pop(conversation_uid, None)
            self._messages.pop(conversation_uid, None)
            self._implicit_owners.pop(conversation_uid, None)
            self._delivered_tasks = {pair for pair in self._delivered_tasks if pair[0] != conversation_uid}
            return existed

    async def append_delivery_message_atomic(
        self,
        conversation_uid: str,
        message: CanonicalMessage,
        task_uid: str,
    ) -> bool:
        """在同一锁/事务内按 (conversation_uid, task_uid) 幂等写入异步交付卡片。"""
        async with self._lock:
            key = (conversation_uid, task_uid)
            if key in self._delivered_tasks:
                return False
            self._delivered_tasks.add(key)
            buf = self._messages.setdefault(conversation_uid, [])
            buf.append(message.model_copy(deep=True))
            rec = self._conversations.get(conversation_uid)
            if rec is not None:
                rec.message_count = len(buf)
                rec.updated_at = _utc_now()
            return True


class TaskLedgerStore(TaskLedgerPort, Protocol):
    """异步长任务状态机与进度账本端口协议（兼容别名，等价于 TaskLedgerPort）。"""


class InMemoryTaskLedgerStore:
    """内存异步任务账本实现。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._tasks: dict[str, AsyncTaskRecord] = {}

    async def create_task(self, record: AsyncTaskRecord) -> AsyncTaskRecord:
        now = _utc_now()
        stored = record.model_copy(
            update={
                "created_at": record.created_at or now,
                "updated_at": record.updated_at or now,
            },
            deep=True,
        )
        async with self._lock:
            self._tasks[stored.task_uid] = stored
        return stored.model_copy(deep=True)

    async def get_task(self, task_uid: str) -> AsyncTaskRecord | None:
        async with self._lock:
            rec = self._tasks.get(task_uid)
            return rec.model_copy(deep=True) if rec else None

    async def list_tasks(
        self,
        *,
        conversation_uid: str | None = None,
        owner_id: str | int | None = None,
        status: TaskStatus | None = None,
        limit: int = 50,
    ) -> list[AsyncTaskRecord]:
        async with self._lock:
            items = list(self._tasks.values())
            if conversation_uid is not None:
                items = [t for t in items if t.conversation_uid == conversation_uid]
            if owner_id is not None:
                items = [t for t in items if t.owner_id is not None and str(t.owner_id) == str(owner_id)]
            if status is not None:
                items = [t for t in items if t.status == status]
            items.sort(key=lambda t: t.created_at or _utc_now(), reverse=True)
            return [t.model_copy(deep=True) for t in items[:limit]]

    async def update_task_progress(
        self,
        task_uid: str,
        *,
        status: TaskStatus | None = None,
        stage: str | None = None,
        progress_pct: int | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        async with self._lock:
            rec = self._tasks.get(task_uid)
            if rec is None:
                raise KeyError(f"任务不存在: {task_uid}")
            merged_summary = dict(rec.summary_payload)
            if summary_payload:
                merged_summary.update(summary_payload)
            terminal_set = {"succeeded", "failed", "cancelled", "interrupted", "expired"}
            # 终态单调保护：已进入终态后禁止任何字段回退或覆写（含 status=None 的迟到进度心跳）
            if rec.status in terminal_set:
                return rec.model_copy(deep=True)
            eff_status = status if status is not None else rec.status
            updated = rec.model_copy(
                update={
                    "status": eff_status,
                    "stage": stage if stage is not None else rec.stage,
                    "progress_pct": progress_pct if progress_pct is not None else rec.progress_pct,
                    "summary_payload": merged_summary,
                    "updated_at": _utc_now(),
                }
            )
            self._tasks[task_uid] = updated
            return updated.model_copy(deep=True)

    async def complete_task(
        self,
        task_uid: str,
        *,
        artifact: ArtifactRef | None = None,
        summary_payload: dict[str, Any] | None = None,
    ) -> AsyncTaskRecord:
        async with self._lock:
            rec = self._tasks.get(task_uid)
            if rec is None:
                raise KeyError(f"任务不存在: {task_uid}")
            # 终态 CAS 守卫：已取消/失败/中断/过期的任务不可被后台晚到完成覆写为 succeeded
            if rec.status in {"succeeded", "failed", "cancelled", "interrupted", "expired"}:
                return rec.model_copy(deep=True)
            merged_summary = dict(rec.summary_payload)
            if summary_payload:
                merged_summary.update(summary_payload)
            updated = rec.model_copy(
                update={
                    "status": "succeeded",
                    "progress_pct": 100,
                    "artifact": artifact,
                    "summary_payload": merged_summary,
                    "updated_at": _utc_now(),
                }
            )
            self._tasks[task_uid] = updated
            return updated.model_copy(deep=True)

    async def fail_task(
        self,
        task_uid: str,
        *,
        error_message: str,
        status: TaskStatus = "failed",
    ) -> AsyncTaskRecord:
        async with self._lock:
            rec = self._tasks.get(task_uid)
            if rec is None:
                raise KeyError(f"任务不存在: {task_uid}")
            # 终态 CAS 守卫：已进入终态的任务不再被后续失败/取消覆写
            if rec.status in {"succeeded", "failed", "cancelled", "interrupted", "expired"}:
                return rec.model_copy(deep=True)
            updated = rec.model_copy(
                update={
                    "status": status,
                    "error_message": error_message,
                    "updated_at": _utc_now(),
                }
            )
            self._tasks[task_uid] = updated
            return updated.model_copy(deep=True)

    async def mark_interrupted_running_tasks(self, *, worker_id: str | None = None) -> int:
        count = 0
        now = _utc_now()
        async with self._lock:
            for uid, rec in list(self._tasks.items()):
                if rec.status in {"queued", "running"} and (
                    worker_id is None or rec.worker_id == worker_id
                ):
                    self._tasks[uid] = rec.model_copy(
                        update={
                            "status": "interrupted",
                            "error_message": rec.error_message or "服务重启或主动停止导致任务中断",
                            "updated_at": now,
                        }
                    )
                    count += 1
        return count
