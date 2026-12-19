"""消息格式转换、主体归一化、异步迭代器关闭与可选参数探测工具。"""

from __future__ import annotations

import contextlib
import inspect
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from tidaltolabs.agent_core import TurnInput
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
    """将持久化 CanonicalMessage 列表无损转换为 TurnInput 兼容的历史消息字典。"""
    history: list[dict[str, Any]] = []
    for msg in messages:
        if msg.role not in {"user", "assistant", "tool"}:
            continue
        has_structured_block = any(
            isinstance(blk, (ToolCallBlock, ToolResultBlock, ThinkingBlock, ImageBlock)) for blk in msg.blocks
        )
        if has_structured_block or msg.role == "tool":
            serialized_blocks: list[dict[str, Any]] = []
            for blk in msg.blocks:
                if isinstance(blk, ArtifactRefBlock):
                    serialized_blocks.append({"type": "text", "text": f"[异步产出: {blk.title} ({blk.status})]"})
                else:
                    serialized_blocks.append(blk.model_dump(by_alias=True, exclude_none=True))
            if serialized_blocks:
                history.append({"role": msg.role, "blocks": serialized_blocks})
            continue

        parts: list[str] = []
        for blk in msg.blocks:
            if isinstance(blk, TextBlock) and blk.text.strip():
                parts.append(blk.text)
            elif isinstance(blk, ArtifactRefBlock):
                parts.append(f"[异步产出: {blk.title} ({blk.status})]")
        content = "\n".join(parts).strip()
        if content:
            history.append({"role": msg.role, "content": content})
    return history


def llm_messages_to_canonical(
    messages: Sequence[LlmMessage],
    *,
    run_id: str,
    step_kind: str,
) -> list[CanonicalMessage]:
    """将内核步级产生的 LlmMessage（含 tool_call/tool_result）转为 CanonicalMessage。"""
    out: list[CanonicalMessage] = []
    for lm in messages:
        if lm.role not in {"user", "assistant", "tool"}:
            continue
        blocks: list[ContentBlock] = []
        for blk in lm.blocks:
            if blk.type == "text" and blk.text:
                blocks.append(TextBlock(text=blk.text))
            elif blk.type == "thinking" and blk.thinking:
                blocks.append(ThinkingBlock(thinking=blk.thinking, signature=blk.signature))
            elif blk.type == "tool_call":
                blocks.append(
                    ToolCallBlock(
                        call_id=blk.call_id,
                        name=blk.name,
                        arguments=dict(blk.arguments),
                    )
                )
            elif blk.type == "tool_result":
                blocks.append(
                    ToolResultBlock(
                        call_id=blk.call_id,
                        name=blk.name,
                        content=blk.content,
                        is_error=blk.is_error,
                    )
                )
            elif blk.type == "image":
                blocks.append(
                    ImageBlock(
                        url=blk.url,
                        base64=blk.base64,
                        mime_type=blk.mime_type or "image/png",
                    )
                )
        if not blocks:
            continue
        out.append(
            CanonicalMessage(
                id=f"msg_{uuid.uuid4().hex[:10]}",
                role=lm.role,
                blocks=blocks,
                metadata={
                    "runId": run_id,
                    "stepKind": step_kind,
                    "intermediateStep": True,
                },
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


def with_system_prefix_override(turn_input: TurnInput, system_prefix_override: str | None) -> TurnInput:
    """将 `PreparedTurn.system_prefix_override` 幂等注入 `TurnInput.metadata`。"""
    if not system_prefix_override or "system_prefix_override" in turn_input.metadata:
        return turn_input
    merged_meta = dict(turn_input.metadata)
    merged_meta["system_prefix_override"] = system_prefix_override
    return TurnInput(
        message=turn_input.message,
        mode=turn_input.mode,
        history=turn_input.history,
        context_summary=turn_input.context_summary,
        hitl_resolution=turn_input.hitl_resolution,
        metadata=merged_meta,
    )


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
    "aclosing_iter",
    "canonical_to_history_dicts",
    "extract_paused_call_id",
    "filter_optional_kwargs",
    "llm_messages_to_canonical",
    "stringify_principal",
    "with_system_prefix_override",
]
