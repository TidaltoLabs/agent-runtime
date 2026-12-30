"""会话工具结果配对与占位修补有界批扫辅助（从 stores/conversation.py 拆出）。"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

from sqlalchemy import RowMapping, Table, and_, func, select, update
from tidaltolabs.agent_protocol import CanonicalMessage, ToolCallBlock, ToolResultBlock
from tidaltolabs.agent_runtime.ports import ToolResultKind
from tidaltolabs.agent_runtime.runner._pairing_rules import (
    apply_tool_result_metadata_transition,
    build_paused_sibling_placeholder_message,
    find_missing_sibling_calls,
)
from tidaltolabs.agent_runtime.runner._pairing_rules import (
    is_row_or_block_placeholder as _is_row_or_block_placeholder,
)
from tidaltolabs.agent_runtime.runner._pairing_rules import (
    make_tool_result_dump as _make_tool_result_dump,
)

from tidaltolabs.agent_runtime_sqlalchemy.session import DbExecutor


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
    missing_calls = find_missing_sibling_calls(
        target_calls,
        paused_call_id=paused_call_id,
        existing_result_ids=existing_result_ids,
    )
    if not missing_calls:
        return 0

    seq = top_seq
    to_insert: list[dict[str, Any]] = []
    for call in missing_calls:
        seq += 1
        placeholder = build_paused_sibling_placeholder_message(
            call=call,
            placeholder_content=placeholder_content,
            now=now,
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
                row_meta = apply_tool_result_metadata_transition(
                    row_meta,
                    call_id=call_id,
                    result_kind=result_kind,
                    placeholder_reason=placeholder_reason,
                    metadata=metadata,
                )
                await conn.execute(
                    update(msg_tbl)
                    .where(msg_tbl.c.message_uid == row["message_uid"])
                    .values(blocks=new_blocks, metadata=row_meta)
                )
                return True
        if len(rows) < batch_sz:
            break
    return False
