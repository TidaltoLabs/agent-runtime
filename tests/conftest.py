"""agent-runtime 主包测试公共夹具与最小协议替身。"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, RouterOptions, SlotBinding
from tidaltolabs.agent_protocol import CanonicalMessage


def make_sse_response(chunks: list[dict[str, Any]]) -> httpx.Response:
    """构造 OpenAI 兼容 SSE 流式 HTTP 响应。"""
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


def make_mock_llm(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    model_id: str = "mock/chat-m",
    slot: str = "chat.main",
) -> LlmRouter:
    """构造带 MockTransport 的轻量异步 LlmRouter。"""
    provider_id = model_id.split("/", 1)[0]
    cfg = LlmKitConfig(
        providers={provider_id: ProviderConfig(id=provider_id, base_url="http://mock.local/v1")},
        models={
            model_id: ModelSpec(
                id=model_id,
                provider=provider_id,
                model_name="mock-model",
                kind="chat",
                api="openai-completions",
            )
        },
        slots={slot: SlotBinding(slot=slot, kind="chat", primary=model_id)},
    )
    return LlmRouter(cfg, options=RouterOptions(http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))))


class MinimalHistoryOnly:
    """仅实现 TurnHistoryPort 两个方法的最小消息历史替身（支持显式 user_id 透传）。"""

    def __init__(self) -> None:
        self._msgs: dict[str, list[CanonicalMessage]] = {}
        self.seen_user_ids: list[str | int | None] = []

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
        user_id: str | int | None = None,
    ) -> list[CanonicalMessage]:
        _ = before_seq
        self.seen_user_ids.append(user_id)
        return list(self._msgs.get(conversation_uid, []))[-limit:]

    async def append_messages(
        self,
        conversation_uid: str,
        messages: list[CanonicalMessage],
        *,
        user_id: str | int | None = None,
    ) -> int:
        self.seen_user_ids.append(user_id)
        buf = self._msgs.setdefault(conversation_uid, [])
        buf.extend(messages)
        return len(buf)


@pytest.fixture
def sse_response_factory() -> Callable[[list[dict[str, Any]]], httpx.Response]:
    """返回 SSE Mock 响应构造工厂。"""
    return make_sse_response
