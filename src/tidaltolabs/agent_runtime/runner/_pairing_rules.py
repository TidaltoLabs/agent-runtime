"""C7 工具结果配对与兄弟占位纯规则（零 SQL / 零 getattr，单一事实来源）。"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from tidaltolabs.agent_protocol import CanonicalMessage, ToolCallBlock, ToolResultBlock

from tidaltolabs.agent_runtime.ports import (
    TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY,
    TOOL_RESULT_PLACEHOLDER_META_KEY,
    TOOL_RESULT_PLACEHOLDER_REASON_KEY,
    ToolResultKind,
)


def make_tool_result_block(
    *,
    call_id: str,
    name: str,
    content: str,
    is_error: bool,
    result_kind: ToolResultKind,
) -> ToolResultBlock:
    """兼容 `agent-protocol` 1.1.x / 1.2+ 构造 `ToolResultBlock`。"""
    kwargs: dict[str, Any] = {
        "call_id": call_id,
        "name": name,
        "content": content,
        "is_error": is_error,
    }
    if "result_kind" in ToolResultBlock.model_fields:
        kwargs["result_kind"] = result_kind
    return ToolResultBlock(**kwargs)


def make_tool_result_dump(
    *,
    call_id: str,
    name: str,
    content: str,
    is_error: bool,
    result_kind: ToolResultKind,
) -> dict[str, Any]:
    """兼容 `agent-protocol` 1.1.x / 1.2+ 构造 `ToolResultBlock` JSON 字典。"""
    return make_tool_result_block(
        call_id=call_id,
        name=name,
        content=content,
        is_error=is_error,
        result_kind=result_kind,
    ).model_dump(by_alias=True, mode="json")


def is_row_or_block_placeholder(
    row_meta: Mapping[str, Any],
    blk: Mapping[str, Any],
    call_id: str,
) -> bool:
    """判定既有工具结果块是否处于占位态（存在 `placeholderCallIds` 时不连坐同消息已执行兄弟块）。"""
    blk_kind = blk.get("resultKind") or blk.get("result_kind")
    if isinstance(blk_kind, str) and blk_kind != "executed":
        return True
    raw_ids = row_meta.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
    if isinstance(raw_ids, (list, tuple, set, frozenset)) and len(raw_ids) > 0:
        return call_id in {str(x) for x in raw_ids}
    if bool(row_meta.get(TOOL_RESULT_PLACEHOLDER_META_KEY)) or bool(row_meta.get("is_placeholder")):
        return True
    meta_kind = row_meta.get("result_kind") or row_meta.get("resultKind")
    if isinstance(meta_kind, str) and meta_kind != "executed":
        return True
    return False


def find_missing_sibling_calls(
    target_calls: Sequence[ToolCallBlock],
    *,
    paused_call_id: str | None,
    existing_result_ids: set[str],
) -> list[ToolCallBlock]:
    """从同批 `tool_calls` 中筛选尚未落库且非当前暂停项的兄弟调用。"""
    return [c for c in target_calls if c.call_id != paused_call_id and c.call_id not in existing_result_ids]


def build_paused_sibling_placeholder_message(
    *,
    call: ToolCallBlock,
    placeholder_content: str,
    now: datetime,
    message_id: str | None = None,
    extra_metadata: Mapping[str, Any] | None = None,
) -> CanonicalMessage:
    """构造未执行兄弟 `tool_call` 的结构化占位 `CanonicalMessage`。"""
    meta: dict[str, Any] = {
        TOOL_RESULT_PLACEHOLDER_META_KEY: True,
        "is_placeholder": True,
        TOOL_RESULT_PLACEHOLDER_REASON_KEY: "hitl_paused_sibling",
        TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY: [call.call_id],
        "result_kind": "hitl_sibling_skipped",
    }
    if extra_metadata:
        meta.update(dict(extra_metadata))
    return CanonicalMessage(
        id=message_id or f"msg_{uuid.uuid4().hex[:12]}",
        role="tool",
        blocks=[
            make_tool_result_block(
                call_id=call.call_id,
                name=call.name,
                content=placeholder_content,
                is_error=False,
                result_kind="hitl_sibling_skipped",
            )
        ],
        metadata=meta,
        created_at=now,
    )


def apply_tool_result_metadata_transition(
    row_meta: Mapping[str, Any],
    *,
    call_id: str,
    result_kind: ToolResultKind,
    placeholder_reason: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """原地覆写 `tool_result` 后计算新的行级占位元数据状态（纯函数）。"""
    updated = dict(row_meta)
    if metadata:
        updated.update(dict(metadata))
    is_new_placeholder = result_kind != "executed" or bool(
        (metadata or {}).get(TOOL_RESULT_PLACEHOLDER_META_KEY) or (metadata or {}).get("is_placeholder")
    )
    if is_new_placeholder:
        updated[TOOL_RESULT_PLACEHOLDER_META_KEY] = True
        updated["is_placeholder"] = True
        updated["result_kind"] = result_kind
        if placeholder_reason is not None:
            updated[TOOL_RESULT_PLACEHOLDER_REASON_KEY] = placeholder_reason
        raw_ids = updated.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
        id_list = [str(x) for x in raw_ids] if isinstance(raw_ids, list) else []
        if call_id not in id_list:
            id_list.append(call_id)
        updated[TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY] = id_list
        return updated

    raw_ids = updated.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
    if isinstance(raw_ids, list):
        rem = [str(x) for x in raw_ids if str(x) != call_id]
        if rem:
            # 同消息仍有其他占位块未替换，保留并同步双写行级占位双键
            updated[TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY] = rem
            updated[TOOL_RESULT_PLACEHOLDER_META_KEY] = True
            updated["is_placeholder"] = True
            return updated
        updated.pop(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY, None)
    updated.pop(TOOL_RESULT_PLACEHOLDER_META_KEY, None)
    updated.pop("is_placeholder", None)
    updated.pop(TOOL_RESULT_PLACEHOLDER_REASON_KEY, None)
    updated.pop("resultKind", None)
    updated["result_kind"] = "executed"
    return updated


__all__ = [
    "apply_tool_result_metadata_transition",
    "build_paused_sibling_placeholder_message",
    "find_missing_sibling_calls",
    "is_row_or_block_placeholder",
    "make_tool_result_block",
    "make_tool_result_dump",
]
