"""Agent Runtime 官方内存测试双打（供业务宿主与适配器契约测试直接复用）。"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from tidaltolabs.agent_core import AgentRuntimeApp
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    TextBlock,
    ToolCallBlock,
    ToolResultBlock,
)

from tidaltolabs.agent_runtime.artifacts import InMemoryArtifactStore
from tidaltolabs.agent_runtime.audit import InMemoryAuditStore
from tidaltolabs.agent_runtime.broker import InMemoryRunBroker
from tidaltolabs.agent_runtime.coordinator import TurnLifecycleCoordinator
from tidaltolabs.agent_runtime.ports import (
    DEFAULT_PAUSED_SIBLING_PLACEHOLDER,
    TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY,
    TOOL_RESULT_PLACEHOLDER_META_KEY,
    TOOL_RESULT_PLACEHOLDER_REASON_KEY,
    ToolResultKind,
    ToolResultUpsertItem,
    default_upsert_tool_results,
)
from tidaltolabs.agent_runtime.runner import TurnPorts, TurnRunner, TurnRunnerConfig
from tidaltolabs.agent_runtime.stores import InMemoryConversationStore, InMemoryTaskLedgerStore


def _is_entry_placeholder(meta: Mapping[str, Any], blk: ToolResultBlock, call_id: str) -> bool:
    """判断既有 `tool_result` 块是否处于占位未执行态（P1-4：存在 `placeholderCallIds` 时不连坐兄弟真块）。"""
    if "result_kind" in ToolResultBlock.model_fields:
        try:
            blk_kind = blk.result_kind
        except AttributeError:
            blk_kind = None
        if isinstance(blk_kind, str) and blk_kind != "executed":
            return True
    raw_call_ids = meta.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
    if isinstance(raw_call_ids, (list, tuple, set, frozenset)) and len(raw_call_ids) > 0:
        return call_id in {str(x) for x in raw_call_ids}
    if bool(meta.get(TOOL_RESULT_PLACEHOLDER_META_KEY)) or bool(meta.get("is_placeholder")):
        return True
    raw_kind = meta.get("result_kind") or meta.get("resultKind")
    if isinstance(raw_kind, str) and raw_kind != "executed":
        return True
    return False


def _make_tool_result_block(
    *,
    call_id: str,
    name: str,
    content: str,
    is_error: bool,
    result_kind: ToolResultKind,
) -> ToolResultBlock:
    """兼容 protocol 1.1.x / 1.2+ 构造 ToolResultBlock。"""
    kwargs: dict[str, Any] = {
        "call_id": call_id,
        "name": name,
        "content": content,
        "is_error": is_error,
    }
    if "result_kind" in ToolResultBlock.model_fields:
        kwargs["result_kind"] = result_kind
    return ToolResultBlock(**kwargs)


class InMemoryToolResultPairingPort:
    """官方内存版 `ToolResultPairingPort` + `BatchToolResultPairingPort` 双打实现。

    完整实现结构化占位元数据标记、`only_if_placeholder=True` 真结果保护与批量原地覆写。
    """

    def __init__(self, conversations: InMemoryConversationStore | None = None) -> None:
        self.conversations = conversations if conversations is not None else InMemoryConversationStore()

    async def repair_paused_siblings(
        self,
        conversation_uid: str,
        *,
        paused_call_id: str | None = None,
        placeholder_content: str = DEFAULT_PAUSED_SIBLING_PLACEHOLDER,
    ) -> int:
        """为最近一条含 tool_calls 的助手消息中尚未落库的兄弟调用补齐结构化占位工具行。"""
        async with self.conversations._lock:
            msgs = list(self.conversations._messages.get(conversation_uid, ()))
            target_idx: int | None = None
            target_calls: list[ToolCallBlock] = []
            for idx in range(len(msgs) - 1, -1, -1):
                if msgs[idx].role == "assistant":
                    calls = [b for b in msgs[idx].blocks if isinstance(b, ToolCallBlock)]
                    if calls:
                        target_idx = idx
                        target_calls = calls
                        break
            if target_idx is None:
                return 0
            existing_ids: set[str] = {
                blk.call_id
                for m in msgs[target_idx + 1 :]
                for blk in m.blocks
                if isinstance(blk, ToolResultBlock)
            }
            missing = [c for c in target_calls if c.call_id != paused_call_id and c.call_id not in existing_ids]
            if not missing:
                return 0
            now = datetime.now(timezone.utc)
            bucket = self.conversations._messages.setdefault(conversation_uid, [])
            for call in missing:
                seq = len(bucket) + 1
                msg = CanonicalMessage(
                    id=f"msg_{uuid.uuid4().hex[:12]}",
                    role="tool",
                    blocks=[
                        _make_tool_result_block(
                            call_id=call.call_id,
                            name=call.name,
                            content=placeholder_content,
                            is_error=False,
                            result_kind="hitl_sibling_skipped",
                        )
                    ],
                    metadata={
                        "seq": seq,
                        TOOL_RESULT_PLACEHOLDER_META_KEY: True,
                        "is_placeholder": True,
                        TOOL_RESULT_PLACEHOLDER_REASON_KEY: "hitl_paused_sibling",
                        TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY: [call.call_id],
                        "result_kind": "hitl_sibling_skipped",
                    },
                    created_at=now,
                )
                bucket.append(msg)
            return len(missing)

    async def upsert_tool_result(
        self,
        conversation_uid: str,
        *,
        call_id: str,
        name: str,
        content: str,
        is_error: bool = False,
        result_kind: ToolResultKind = "executed",
        only_if_placeholder: bool = False,
        placeholder_reason: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> bool | None:
        """原地覆写既有 `tool_result`；`only_if_placeholder=True` 命中真结果拒绝覆写并返回 `True`。"""
        async with self.conversations._lock:
            bucket = self.conversations._messages.get(conversation_uid)
            if not bucket:
                return False
            for idx in range(len(bucket) - 1, -1, -1):
                msg = bucket[idx]
                if msg.role != "tool":
                    continue
                matched_blk: ToolResultBlock | None = None
                for blk in msg.blocks:
                    if isinstance(blk, ToolResultBlock) and blk.call_id == call_id:
                        matched_blk = blk
                        break
                if matched_blk is None:
                    continue
                cur_meta = dict(msg.metadata or {})
                if only_if_placeholder and not _is_entry_placeholder(cur_meta, matched_blk, call_id):
                    # 保护已执行真结果不被覆写，同时返回 True 绝不诱导回退重复追加
                    return True
                new_blocks = [
                    _make_tool_result_block(
                        call_id=call_id,
                        name=name,
                        content=content,
                        is_error=is_error,
                        result_kind=result_kind,
                    )
                    if (isinstance(b, ToolResultBlock) and b.call_id == call_id)
                    else b
                    for b in msg.blocks
                ]
                if metadata:
                    cur_meta.update(dict(metadata))
                is_new_placeholder = result_kind != "executed" or bool(
                    (metadata or {}).get(TOOL_RESULT_PLACEHOLDER_META_KEY)
                    or (metadata or {}).get("is_placeholder")
                )
                if is_new_placeholder:
                    cur_meta[TOOL_RESULT_PLACEHOLDER_META_KEY] = True
                    cur_meta["is_placeholder"] = True
                    cur_meta["result_kind"] = result_kind
                    if placeholder_reason is not None:
                        cur_meta[TOOL_RESULT_PLACEHOLDER_REASON_KEY] = placeholder_reason
                    raw_ids = cur_meta.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
                    id_list = [str(x) for x in raw_ids] if isinstance(raw_ids, list) else []
                    if call_id not in id_list:
                        id_list.append(call_id)
                    cur_meta[TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY] = id_list
                else:
                    raw_ids = cur_meta.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
                    if isinstance(raw_ids, list):
                        rem = [str(x) for x in raw_ids if str(x) != call_id]
                        if rem:
                            # 同消息仍有其他兄弟占位块未覆写，保留并同步双写行级占位标记
                            cur_meta[TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY] = rem
                            cur_meta[TOOL_RESULT_PLACEHOLDER_META_KEY] = True
                            cur_meta["is_placeholder"] = True
                        else:
                            cur_meta.pop(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY, None)
                            cur_meta.pop(TOOL_RESULT_PLACEHOLDER_META_KEY, None)
                            cur_meta.pop("is_placeholder", None)
                            cur_meta.pop(TOOL_RESULT_PLACEHOLDER_REASON_KEY, None)
                            cur_meta.pop("resultKind", None)
                            cur_meta["result_kind"] = "executed"
                    else:
                        cur_meta.pop(TOOL_RESULT_PLACEHOLDER_META_KEY, None)
                        cur_meta.pop("is_placeholder", None)
                        cur_meta.pop(TOOL_RESULT_PLACEHOLDER_REASON_KEY, None)
                        cur_meta.pop("resultKind", None)
                        cur_meta["result_kind"] = "executed"
                bucket[idx] = msg.model_copy(update={"blocks": new_blocks, "metadata": cur_meta})
                return True
            return False

    async def upsert_tool_results(
        self,
        conversation_uid: str,
        items: Sequence[ToolResultUpsertItem],
    ) -> list[bool]:
        """批量原地覆写工具结果，复用标准 `default_upsert_tool_results`。"""
        return await default_upsert_tool_results(self, conversation_uid, items)


class InMemoryEmptyReplyFallbackPort:
    """官方内存版 `EmptyReplyFallbackPort` 双打实现（过滤中间 tool_calls 独白、时间下界与排除文本）。"""

    def __init__(self, conversations: InMemoryConversationStore | None = None) -> None:
        self.conversations = conversations if conversations is not None else InMemoryConversationStore()

    async def find_last_plain_assistant_reply(
        self,
        conversation_uid: str,
        *,
        since: datetime | None = None,
        exclude_texts: Sequence[str] = (),
    ) -> str | None:
        """倒序检索最近一条无 `ToolCallBlock` 的纯正文助手回复。"""
        excluded = {t.strip() for t in exclude_texts if t and t.strip()}
        msgs = await self.conversations.get_messages(conversation_uid, limit=500)
        for msg in reversed(msgs):
            if msg.role != "assistant":
                continue
            if since is not None and msg.created_at is not None and msg.created_at < since:
                continue
            if any(isinstance(b, ToolCallBlock) for b in msg.blocks):
                continue
            text = "\n".join(b.text for b in msg.blocks if isinstance(b, TextBlock) and b.text).strip()
            if not text or text in excluded:
                continue
            return text
        return None


class InMemoryObjectStorageBackend:
    """官方内存版流式对象存储后端双打（供 `ObjectStorageSqlArtifactStore` 契约测试复用）。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._objects: dict[str, tuple[bytes, str]] = {}

    async def put_bytes(self, key: str, data: bytes, *, content_type: str = "application/octet-stream") -> None:
        """写入字节对象。"""
        async with self._lock:
            self._objects[key] = (bytes(data), content_type)

    async def get_bytes(self, key: str) -> bytes:
        """读取完整字节对象；不存在时抛出 `FileNotFoundError`。"""
        async with self._lock:
            entry = self._objects.get(key)
        if entry is None:
            raise FileNotFoundError(f"对象不存在: {key}")
        return entry[0]

    async def delete_object(self, key: str) -> bool:
        """幂等删除对象，返回删除前是否存在。"""
        async with self._lock:
            return self._objects.pop(key, None) is not None

    async def put_file(
        self,
        key: str,
        source_path: str | Path,
        *,
        content_type: str = "application/octet-stream",
    ) -> int:
        """从本地文件写入对象并返回字节大小。"""
        raw = await asyncio.to_thread(Path(source_path).read_bytes)
        await self.put_bytes(key, raw, content_type=content_type)
        return len(raw)

    async def open_stream(self, key: str, *, chunk_size: int = 65536) -> AsyncIterator[bytes]:
        """打开分块异步字节流；不存在时抛出 `FileNotFoundError`。"""
        raw = await self.get_bytes(key)
        step = max(1, int(chunk_size))

        async def _iter() -> AsyncIterator[bytes]:
            for pos in range(0, len(raw), step):
                yield raw[pos : pos + step]

        return _iter()

    def has_object(self, key: str) -> bool:
        """同步检查对象是否仍存在（便于断言失败补偿与删除行为）。"""
        return key in self._objects


@dataclass
class InMemoryTurnPorts:
    """开箱即用的全套内存端口装配夹具（测试场景一键构造 `TurnRunner` / `TurnLifecycleCoordinator`）。"""

    conversations: InMemoryConversationStore = field(default_factory=InMemoryConversationStore)
    audits: InMemoryAuditStore = field(default_factory=InMemoryAuditStore)
    task_ledger: InMemoryTaskLedgerStore = field(default_factory=InMemoryTaskLedgerStore)
    artifacts: InMemoryArtifactStore = field(default_factory=InMemoryArtifactStore)
    broker: InMemoryRunBroker = field(default_factory=InMemoryRunBroker)
    pairing: InMemoryToolResultPairingPort = field(init=False)
    empty_reply_fallback: InMemoryEmptyReplyFallbackPort = field(init=False)

    def __post_init__(self) -> None:
        self.pairing = InMemoryToolResultPairingPort(self.conversations)
        self.empty_reply_fallback = InMemoryEmptyReplyFallbackPort(self.conversations)

    def to_turn_ports(self) -> TurnPorts:
        """导出为标准 `TurnPorts` 配置对象。"""
        return TurnPorts(
            history=self.conversations,
            summary_port=self.conversations,
            pairing_port=self.pairing,
            empty_reply_fallback=self.empty_reply_fallback,
            audits=self.audits,
        )

    def make_runner(self, app: AgentRuntimeApp, *, config: TurnRunnerConfig | None = None) -> TurnRunner:
        """快捷构造绑定当前内存端口集合的 `TurnRunner`。"""
        return TurnRunner(app=app, ports=self.to_turn_ports(), config=config)

    def make_coordinator(
        self,
        app: AgentRuntimeApp,
        *,
        config: TurnRunnerConfig | None = None,
    ) -> TurnLifecycleCoordinator:
        """快捷构造绑定当前内存端口集合与经纪人的 `TurnLifecycleCoordinator`。"""
        return TurnLifecycleCoordinator(
            broker=self.broker,
            app=app,
            ports=self.to_turn_ports(),
            config=config,
        )

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
        """优雅关闭内部内存 Broker。"""
        await self.broker.shutdown(grace_seconds=grace_seconds)

    def reset(self) -> None:
        """原地重建全部内存存储，方便测试间快速复位。"""
        self.conversations = InMemoryConversationStore()
        self.audits = InMemoryAuditStore()
        self.task_ledger = InMemoryTaskLedgerStore()
        self.artifacts = InMemoryArtifactStore()
        self.broker = InMemoryRunBroker()
        self.pairing = InMemoryToolResultPairingPort(self.conversations)
        self.empty_reply_fallback = InMemoryEmptyReplyFallbackPort(self.conversations)


__all__ = [
    "InMemoryEmptyReplyFallbackPort",
    "InMemoryObjectStorageBackend",
    "InMemoryToolResultPairingPort",
    "InMemoryTurnPorts",
]
