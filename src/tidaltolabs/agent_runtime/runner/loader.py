"""默认规范历史上下文装载器（CanonicalHistoryLoader）。"""

from __future__ import annotations

import uuid

from tidaltolabs.agent_core import TurnInput
from tidaltolabs.agent_protocol import CanonicalMessage, TextBlock

from tidaltolabs.agent_runtime.ports import (
    PreparedTurn,
    SummaryPort,
    TurnHistoryPort,
    TurnLoadRequest,
)
from tidaltolabs.agent_runtime.runner.converters import canonical_to_history_dicts
from tidaltolabs.agent_runtime.stores import ConversationAdminPort


def validate_history_limit(value: int) -> int:
    """校验 history_limit 必须为非负整数（禁止 bool）。"""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"history_limit 必须为 >= 0 的整数: {value!r}")
    return value


class CanonicalHistoryLoader:
    """默认上下文装载器：从 `TurnHistoryPort` 与可选 `SummaryPort` 加载规范历史与摘要。"""

    def __init__(
        self,
        history: TurnHistoryPort,
        *,
        summary_port: SummaryPort | None = None,
        history_limit: int = 40,
    ) -> None:
        self._history = history
        self._summary_port = summary_port
        self._history_limit = validate_history_limit(history_limit)

    @property
    def history_limit(self) -> int:
        """当前单轮装载的最大历史消息条数。"""
        return self._history_limit

    @history_limit.setter
    def history_limit(self, value: int) -> None:
        self._history_limit = validate_history_limit(value)

    async def _read_rolling_summary(self, conversation_uid: str) -> str | None:
        if self._summary_port is not None:
            return await self._summary_port.get_rolling_summary(conversation_uid)
        if isinstance(self._history, SummaryPort):
            return await self._history.get_rolling_summary(conversation_uid)
        if isinstance(self._history, ConversationAdminPort):
            conv = await self._history.get_conversation(conversation_uid)
            return conv.rolling_summary if conv is not None else None
        return None

    async def load_turn(self, request: TurnLoadRequest) -> PreparedTurn:
        """装载近 N 条消息（透传 `user_id` 属主校验）与滚动摘要，构造 `TurnInput`。"""
        prior_msgs = await self._history.get_recent_messages(
            request.conversation_uid,
            limit=self._history_limit,
            user_id=request.user_id,
        )
        rolling_summary = (
            request.context_summary_override
            if request.context_summary_override is not None
            else await self._read_rolling_summary(request.conversation_uid)
        )
        user_msg = CanonicalMessage(
            id=f"msg_{uuid.uuid4().hex[:10]}",
            role="user",
            blocks=[TextBlock(text=request.message)],
            metadata=dict(request.metadata or {}),
        )
        turn_input = TurnInput(
            message=request.message,
            mode=request.mode,
            history=canonical_to_history_dicts(prior_msgs),
            context_summary=rolling_summary,
            hitl_resolution=request.hitl_resolution,
            metadata=dict(request.metadata or {}),
        )
        return PreparedTurn(
            turn_input=turn_input,
            user_message=user_msg,
            user_persisted=False,
            metadata=dict(request.metadata or {}),
            fallback_since=request.fallback_since,
        )


__all__ = ["CanonicalHistoryLoader", "validate_history_limit"]
