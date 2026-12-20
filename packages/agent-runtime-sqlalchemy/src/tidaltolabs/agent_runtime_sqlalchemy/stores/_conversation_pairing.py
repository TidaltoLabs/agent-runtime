"""会话工具结果配对与占位修补有界批扫辅助（从 stores/conversation.py 拆出）。"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

from sqlalchemy import RowMapping, Table, and_, func, select, update
from tidaltolabs.agent_protocol import CanonicalMessage, ToolCallBlock, ToolResultBlock
from tidaltolabs.agent_runtime.ports import (
    TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY,
    TOOL_RESULT_PLACEHOLDER_META_KEY,
    TOOL_RESULT_PLACEHOLDER_REASON_KEY,
    ToolResultKind,
)

from tidaltolabs.agent_runtime_sqlalchemy.session import DbExecutor


def _make_tool_result_dump(
    *,
    call_id: str,
    name: str,
    content: str,
    is_error: bool,
    result_kind: ToolResultKind,
) -> dict[str, Any]:
    """兼容 protocol 1.1.x / 1.2+ 构造 ToolResultBlock JSON 字典。"""
    kwargs: dict[str, Any] = {
        "call_id": call_id,
        "name": name,
        "content": content,
        "is_error": is_error,
    }
    if "result_kind" in ToolResultBlock.model_fields:
        kwargs["result_kind"] = result_kind
    return ToolResultBlock(**kwargs).model_dump(by_alias=True, mode="json")


def _is_row_or_block_placeholder(row_meta: Mapping[str, Any], blk: Mapping[str, Any], call_id: str) -> bool:
    """判定既有工具结果块是否处于占位态（P1-4：存在 `placeholderCallIds` 时不连坐同消息已执行兄弟块）。"""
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


async def repair_paused_siblings_in_tx(
    conn: DbExecutor,
    *,
    msg_tbl: Table,
    conv_tbl: Table,
    conversation_uid: str,
    paused_call_id: str | None,
    placeholder_content: str,
    now: datetime,
    row_to_message: Callable[[RowMapping], CanonicalMessage],
    scan_batch_size: int = 50,
    max_scan_rows: int = 500,
) -> int:
    """在已加锁事务内有界倒序批扫并补齐未执行兄弟 tool_call 的占位结果行。"""
    batch_sz = max(1, int(scan_batch_size))
    scan_cap = max(batch_sz, int(max_scan_rows))
    collected_msgs: list[CanonicalMessage] = []
    top_seq = 0
    cursor_seq: int | None = None
    target_idx: int | None = None
    target_calls: list[ToolCallBlock] = []

    while len(collected_msgs) < scan_cap and target_idx is None:
        conds = [msg_tbl.c.conversation_uid == conversation_uid]
        if cursor_seq is not None:
            conds.append(msg_tbl.c.seq < cursor_seq)
        rows = (
            await conn.execute(
                select(msg_tbl)
                .where(and_(*conds))
                .order_by(msg_tbl.c.seq.desc())
                .limit(batch_sz)
            )
        ).mappings().all()
        if not rows:
            break
        if top_seq == 0:
            top_seq = int(rows[0]["seq"] or 0)
        cursor_seq = int(rows[-1]["seq"] or 0)
        for row in rows:
            msg = row_to_message(row)
            cur_idx = len(collected_msgs)
            collected_msgs.append(msg)
            if msg.role == "assistant":
                calls = [b for b in msg.blocks if isinstance(b, ToolCallBlock)]
                if calls:
                    target_idx = cur_idx
                    target_calls = calls
                    break
        if len(rows) < batch_sz:
            break

    if target_idx is None or not target_calls:
        return 0
    existing_result_ids: set[str] = set()
    for msg in collected_msgs[:target_idx]:
        for blk in msg.blocks:
            if isinstance(blk, ToolResultBlock):
                existing_result_ids.add(blk.call_id)
    missing_calls = [
        c for c in target_calls if c.call_id != paused_call_id and c.call_id not in existing_result_ids
    ]
    if not missing_calls:
        return 0

    seq = top_seq
    to_insert: list[dict[str, Any]] = []
    for call in missing_calls:
        seq += 1
        tr_kwargs: dict[str, Any] = {
            "call_id": call.call_id,
            "name": call.name,
            "content": placeholder_content,
            "is_error": False,
        }
        if "result_kind" in ToolResultBlock.model_fields:
            tr_kwargs["result_kind"] = "hitl_sibling_skipped"
        placeholder = CanonicalMessage(
            id=f"msg_{uuid.uuid4().hex[:12]}",
            role="tool",
            blocks=[ToolResultBlock(**tr_kwargs)],
            metadata={
                TOOL_RESULT_PLACEHOLDER_META_KEY: True,
                "is_placeholder": True,
                TOOL_RESULT_PLACEHOLDER_REASON_KEY: "hitl_paused_sibling",
                TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY: [call.call_id],
                "result_kind": "hitl_sibling_skipped",
            },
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


async def upsert_tool_result_in_tx(
    conn: DbExecutor,
    *,
    msg_tbl: Table,
    conversation_uid: str,
    call_id: str,
    name: str,
    content: str,
    is_error: bool,
    result_kind: ToolResultKind = "executed",
    only_if_placeholder: bool = False,
    placeholder_reason: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    scan_batch_size: int = 50,
    max_scan_rows: int = 500,
) -> bool:
    """在已加锁事务内有界倒序游标扫描并原地覆写匹配 call_id 的 tool_result 块（支持占位保护）。"""
    batch_sz = max(1, int(scan_batch_size))
    scan_cap = max(batch_sz, int(max_scan_rows))
    scanned = 0
    cursor_seq: int | None = None
    while scanned < scan_cap:
        conds = [
            msg_tbl.c.conversation_uid == conversation_uid,
            msg_tbl.c.role == "tool",
        ]
        if cursor_seq is not None:
            conds.append(msg_tbl.c.seq < cursor_seq)
        rows = (
            await conn.execute(
                select(msg_tbl)
                .where(and_(*conds))
                .order_by(msg_tbl.c.seq.desc())
                .limit(batch_sz)
            )
        ).mappings().all()
        if not rows:
            break
        scanned += len(rows)
        cursor_seq = int(rows[-1]["seq"] or 0)
        for row in rows:
            raw_blocks = list(row["blocks"] or [])
            row_meta = dict(row["metadata"] or {})
            replaced = False
            blocked_by_real = False
            new_blocks: list[dict[str, Any]] = []
            for blk in raw_blocks:
                if (
                    isinstance(blk, dict)
                    and (blk.get("callId") == call_id or blk.get("call_id") == call_id)
                    and blk.get("type") == "tool_result"
                ):
                    if only_if_placeholder and not _is_row_or_block_placeholder(row_meta, blk, call_id):
                        blocked_by_real = True
                        break
                    updated_blk = _make_tool_result_dump(
                        call_id=call_id,
                        name=name,
                        content=content,
                        is_error=is_error,
                        result_kind=result_kind,
                    )
                    new_blocks.append(updated_blk)
                    replaced = True
                    continue
                new_blocks.append(blk)
            if blocked_by_real:
                # 已执行真实结果受保护拒绝覆写，返回 True 绝不诱导上层回退重复追加
                return True
            if replaced:
                if metadata:
                    row_meta.update(dict(metadata))
                is_new_placeholder = result_kind != "executed" or bool(
                    (metadata or {}).get(TOOL_RESULT_PLACEHOLDER_META_KEY)
                    or (metadata or {}).get("is_placeholder")
                )
                if is_new_placeholder:
                    row_meta[TOOL_RESULT_PLACEHOLDER_META_KEY] = True
                    row_meta["is_placeholder"] = True
                    row_meta["result_kind"] = result_kind
                    if placeholder_reason is not None:
                        row_meta[TOOL_RESULT_PLACEHOLDER_REASON_KEY] = placeholder_reason
                    raw_ids = row_meta.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
                    id_list = [str(x) for x in raw_ids] if isinstance(raw_ids, list) else []
                    if call_id not in id_list:
                        id_list.append(call_id)
                    row_meta[TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY] = id_list
                else:
                    raw_ids = row_meta.get(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY)
                    if isinstance(raw_ids, list):
                        rem = [str(x) for x in raw_ids if str(x) != call_id]
                        if rem:
                            # 同消息仍有其他占位块未替换，保留并同步双写行级占位双键与 placeholderReason 标记
                            row_meta[TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY] = rem
                            row_meta[TOOL_RESULT_PLACEHOLDER_META_KEY] = True
                            row_meta["is_placeholder"] = True
                        else:
                            row_meta.pop(TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY, None)
                            row_meta.pop(TOOL_RESULT_PLACEHOLDER_META_KEY, None)
                            row_meta.pop("is_placeholder", None)
                            row_meta.pop(TOOL_RESULT_PLACEHOLDER_REASON_KEY, None)
                            row_meta.pop("resultKind", None)
                            row_meta["result_kind"] = "executed"
                    else:
                        row_meta.pop(TOOL_RESULT_PLACEHOLDER_META_KEY, None)
                        row_meta.pop("is_placeholder", None)
                        row_meta.pop(TOOL_RESULT_PLACEHOLDER_REASON_KEY, None)
                        row_meta.pop("resultKind", None)
                        row_meta["result_kind"] = "executed"
                await conn.execute(
                    update(msg_tbl)
                    .where(msg_tbl.c.message_uid == row["message_uid"])
                    .values(blocks=new_blocks, metadata=row_meta)
                )
                return True
        if len(rows) < batch_sz:
            break
    return False
