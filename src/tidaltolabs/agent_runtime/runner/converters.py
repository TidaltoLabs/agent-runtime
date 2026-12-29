"""消息格式转换、主体归一化、异步迭代器关闭与可选参数探测工具。"""

from __future__ import annotations

import contextlib
import inspect
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from tidaltolabs.agent_llm import LlmMessage
from tidaltolabs.agent_protocol import (
    ArtifactRefBlock,
    CanonicalMessage,
    ContentBlock,
    HitlRequestEventPayload,
    HitlRequestPayload,
    ImageBlock,
    TextBlock,
    ThinkingBlock,
    ToolCallBlock,
    ToolResultBlock,
)


@runtime_checkable
class AsyncClosable(Protocol):
    """具备异步关闭方法 `aclose()` 的轻量结构协议。"""

    async def aclose(self) -> Any: ...


def canonical_to_history_dicts(messages: list[CanonicalMessage]) -> list[dict[str, Any]]:
    """将持久化 CanonicalMessage 列表无损转换为 TurnInput 兼容的历史消息字典。

    完整保留多段 thinking/redacted_thinking 签名、tool_call.signature 以及
    metadata.{thought_signatures, source_model, source_api} 跨供应商回载元数据。
    """
    history: list[dict[str, Any]] = []
    for msg in messages:
        if msg.role not in {"user", "assistant", "tool"}:
            continue
        meta = msg.metadata if isinstance(msg.metadata, Mapping) else {}
        preserved_meta: dict[str, Any] = {}
        for meta_key in ("thought_signatures", "source_model", "source_api"):
            if meta_key in meta and meta[meta_key] is not None:
                val = meta[meta_key]
                preserved_meta[meta_key] = dict(val) if isinstance(val, Mapping) else val
        raw_redacted = meta.get("redactedThinking") or meta.get("redacted_thinking")
        redacted_items: list[dict[str, Any]] = []
        if isinstance(raw_redacted, Sequence) and not isinstance(raw_redacted, (str, bytes)):
            for item in raw_redacted:
                if isinstance(item, Mapping):
                    redacted_items.append(dict(item))
        has_structured_block = bool(redacted_items) or any(
            isinstance(blk, (ToolCallBlock, ToolResultBlock, ThinkingBlock, ImageBlock)) for blk in msg.blocks
        )
        if has_structured_block or msg.role == "tool":
            serialized_blocks: list[dict[str, Any]] = []
            for blk in msg.blocks:
                if isinstance(blk, ArtifactRefBlock):
                    serialized_blocks.append({"type": "text", "text": f"[异步产出: {blk.title} ({blk.status})]"})
                else:
                    serialized_blocks.append(blk.model_dump(by_alias=True, exclude_none=True))
            # 按原索引回插 redacted_thinking 块，避免破坏多段思考签名顺序
            for r_item in sorted(redacted_items, key=lambda x: int(x.get("index", len(serialized_blocks)))):
                r_block: dict[str, Any] = {
                    "type": "redacted_thinking",
                    "data": str(r_item.get("data") or ""),
                }
                if r_item.get("signature") is not None:
                    r_block["signature"] = str(r_item["signature"])
                pos = int(r_item.get("index", len(serialized_blocks)))
                pos = max(0, min(pos, len(serialized_blocks)))
                serialized_blocks.insert(pos, r_block)
            if serialized_blocks:
                entry: dict[str, Any] = {"role": msg.role, "blocks": serialized_blocks}
                if preserved_meta:
                    entry["metadata"] = preserved_meta
                history.append(entry)
            continue

        parts: list[str] = []
        for blk in msg.blocks:
            if isinstance(blk, TextBlock) and blk.text.strip():
                parts.append(blk.text)
            elif isinstance(blk, ArtifactRefBlock):
                parts.append(f"[异步产出: {blk.title} ({blk.status})]")
        content = "\n".join(parts).strip()
        if content:
            entry = {"role": msg.role, "content": content}
            if preserved_meta:
                entry["metadata"] = preserved_meta
            history.append(entry)
    return history


def llm_messages_to_canonical(
    messages: Sequence[LlmMessage],
    *,
    run_id: str,
    step_kind: str,
) -> list[CanonicalMessage]:
    """将内核步级产生的 LlmMessage（含 thinking/redacted_thinking/tool_call 签名与元数据）转为 CanonicalMessage。"""
    out: list[CanonicalMessage] = []
    for lm in messages:
        if lm.role not in {"user", "assistant", "tool"}:
            continue
        blocks: list[ContentBlock] = []
        redacted_entries: list[dict[str, Any]] = []
        for blk in lm.blocks:
            if blk.type == "text" and blk.text:
                blocks.append(TextBlock(text=blk.text))
            elif blk.type == "thinking" and (blk.thinking or blk.signature):
                blocks.append(ThinkingBlock(thinking=blk.thinking, signature=blk.signature))
            elif blk.type == "redacted_thinking":
                r_entry: dict[str, Any] = {
                    "index": len(blocks) + len(redacted_entries),
                    "data": blk.data or "",
                }
                if blk.signature is not None:
                    r_entry["signature"] = blk.signature
                redacted_entries.append(r_entry)
            elif blk.type == "tool_call":
                blocks.append(
                    ToolCallBlock(
                        call_id=blk.call_id,
                        name=blk.name,
                        arguments=dict(blk.arguments),
                        signature=blk.signature,
                    )
                )
            elif blk.type == "tool_result":
                tr_kwargs: dict[str, Any] = {
                    "call_id": blk.call_id,
                    "name": blk.name,
                    "content": blk.content,
                    "is_error": blk.is_error,
                }
                if "result_kind" in ToolResultBlock.model_fields:
                    try:
                        blk_rk = blk.result_kind  # type: ignore[attr-defined]
                    except AttributeError:
                        blk_rk = None
                    if blk_rk is not None:
                        tr_kwargs["result_kind"] = blk_rk
                blocks.append(ToolResultBlock(**tr_kwargs))
            elif blk.type == "image":
                blocks.append(
                    ImageBlock(
                        url=blk.url,
                        base64=blk.base64,
                        mime_type=blk.mime_type or "image/png",
                    )
                )
        if not blocks and not redacted_entries:
            continue
        msg_meta: dict[str, Any] = {
            "runId": run_id,
            "stepKind": step_kind,
            "intermediateStep": True,
        }
        if redacted_entries:
            msg_meta["redactedThinking"] = redacted_entries
        src_meta = lm.metadata if isinstance(lm.metadata, Mapping) else {}
        for meta_key in (
            "thought_signatures",
            "source_model",
            "source_api",
            "placeholder",
            "placeholderReason",
            "placeholder_reason",
            "placeholderCallIds",
            "result_kind",
            "resultKind",
            "is_placeholder",
        ):
            if meta_key in src_meta and src_meta[meta_key] is not None:
                val = src_meta[meta_key]
                msg_meta[meta_key] = dict(val) if isinstance(val, Mapping) else val
        out.append(
            CanonicalMessage(
                id=f"msg_{uuid.uuid4().hex[:10]}",
                role=lm.role,
                blocks=blocks,
                metadata=msg_meta,
            )
        )
    return out


def stringify_principal(principal: Any) -> str | None:
    """将任意主体对象安全归一化为用于存储或审计的字符串标识。"""
    if principal is None:
        return None
    return principal if isinstance(principal, str) else str(principal)


def extract_paused_call_id(pending_hitl: Any, fallback_call_id: str | None) -> str | None:
    """从挂起 HITL 载荷元数据、`approval_<call_id>` 请求标识或阻塞步骤帧中提取触发暂停的 `call_id`。"""
    meta: Mapping[str, Any] | None = None
    request_id: str | None = None
    if isinstance(pending_hitl, Mapping):
        raw_meta = pending_hitl.get("metadata")
        meta = raw_meta if isinstance(raw_meta, Mapping) else pending_hitl
        raw_req = pending_hitl.get("requestId") or pending_hitl.get("request_id")
        if isinstance(raw_req, str):
            request_id = raw_req
    elif isinstance(pending_hitl, (HitlRequestPayload, HitlRequestEventPayload)):
        meta = pending_hitl.metadata
        request_id = pending_hitl.request_id
    if meta is not None:
        for key in ("toolCallId", "tool_call_id", "callId", "call_id"):
            val = meta.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    if request_id and request_id.startswith("approval_") and len(request_id) > len("approval_"):
        return request_id[len("approval_") :]
    return fallback_call_id


@contextlib.asynccontextmanager
async def aclosing_iter(it: Any) -> AsyncIterator[Any]:
    """确保外层生成器早退或异常取消时确定性级联调用内层异步迭代器的 `aclose()`。"""
    try:
        yield it
    finally:
        if isinstance(it, AsyncClosable):
            res = it.aclose()
            if inspect.isawaitable(res):
                await res


RESERVED_METADATA_KEYS_FOLDED: frozenset[str] = frozenset(
    {
        "system_prefix_override",
        "guard_system_prefix_append",
        "systemprefixoverride",
        "guardsystemprefixappend",
        "runtimekey",
        "runtime_key",
        "checkpointid",
        "checkpoint_id",
        "checkpointsha",
        "checkpoint_sha",
        "pinnedcheckpoint",
        "pinned_checkpoint",
    }
)


def is_reserved_metadata_key(key: Any) -> bool:
    """判断 metadata 键是否命中保留系统/溯源键（casefold 及去下划线归一化）。"""
    if not isinstance(key, str):
        return False
    folded = key.casefold()
    return folded in RESERVED_METADATA_KEYS_FOLDED or folded.replace("_", "") in RESERVED_METADATA_KEYS_FOLDED


def strip_reserved_metadata_keys(raw: Mapping[str, Any] | None) -> dict[str, Any]:
    """按 casefold 与去下划线归一化剥离非受信任外部 metadata 中的保留系统与溯源键（防劫持与伪造）。"""
    if not raw:
        return {}
    return {k: v for k, v in raw.items() if not is_reserved_metadata_key(k)}


def filter_optional_kwargs(fn: Any, optional_kwargs: dict[str, Any]) -> dict[str, Any]:
    """按目标函数签名过滤可选透传关键字参数，兼容精简签名的自定义测试桩。"""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return optional_kwargs
    params = sig.parameters
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return optional_kwargs
    return {
        k: v
        for k, v in optional_kwargs.items()
        if k in params
        and params[k].kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }


__all__ = [
    "AsyncClosable",
    "RESERVED_METADATA_KEYS_FOLDED",
    "aclosing_iter",
    "canonical_to_history_dicts",
    "extract_paused_call_id",
    "filter_optional_kwargs",
    "is_reserved_metadata_key",
    "llm_messages_to_canonical",
    "stringify_principal",
    "strip_reserved_metadata_keys",
]
