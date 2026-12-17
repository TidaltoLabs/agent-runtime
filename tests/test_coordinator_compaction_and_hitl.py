"""无表微内核 TurnLifecycleCoordinator、HitlDraftStore、CredentialProvider、Cron 跳进与契约测试。"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

import httpx
import pytest
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    ArtifactResult,
    CompactionConfig,
    CoreError,
    ModeSpec,
)
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, SlotBinding
from tidaltolabs.agent_protocol import CanonicalMessage, SseEventFrame

from tidaltolabs.agent_runtime import (
    AgentSessionService,
    AsyncJobManager,
    HitlDraft,
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryHitlDraftStore,
    InMemoryRunBroker,
    InMemoryTaskLedgerStore,
    RedisHitlDraftStore,
    TurnLifecycleCoordinator,
    __version__,
    compute_next_cron_run,
)
from tidaltolabs.agent_runtime.testing import (
    verify_audit_store_contract,
    verify_conversation_store_contract,
    verify_history_port_contract,
    verify_hitl_draft_store_contract,
    verify_task_ledger_contract,
)


def _sse_response(chunks: list[dict[str, object]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


def _build_llm(*, compactor_reply: str = "历史摘要：用户咨询了网关超时排查。") -> LlmRouter:
    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if not body.get("stream", True):
            return httpx.Response(
                200,
                json={
                    "id": "cmp_1",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": compactor_reply}}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 8, "total_tokens": 18},
                },
            )
        return _sse_response(
            [
                {"choices": [{"delta": {"content": "已收到"}, "finish_reason": None}]},
                {
                    "choices": [{"delta": {"content": "，正在处理。"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 4, "total_tokens": 9},
                },
            ]
        )

    transport = httpx.MockTransport(handler)
    cfg = LlmKitConfig(
        providers={"mock": ProviderConfig(id="mock", base_url="http://mock/v1")},
        models={
            "mock/chat-m": ModelSpec(
                id="mock/chat-m",
                provider="mock",
                model_name="gpt-mock",
                kind="chat",
                api="openai-completions",
            ),
        },
        slots={
            "chat.main": SlotBinding(slot="chat.main", kind="chat", primary="mock/chat-m"),
            "chat.compactor": SlotBinding(slot="chat.compactor", kind="chat", primary="mock/chat-m"),
        },
    )
    return LlmRouter(cfg, http_client=httpx.AsyncClient(transport=transport))


class _MinimalHistoryOnly:
    """仅实现 TurnHistoryPort 2 个方法的最小存量消息表替身（验证无表微内核最小接入）。"""

    def __init__(self) -> None:
        self._msgs: dict[str, list[CanonicalMessage]] = {}

    async def get_recent_messages(
        self,
        conversation_uid: str,
        *,
        limit: int = 40,
        before_seq: int | None = None,
    ) -> list[CanonicalMessage]:
        _ = before_seq
        return list(self._msgs.get(conversation_uid, []))[-limit:]

    async def append_messages(self, conversation_uid: str, messages: list[CanonicalMessage]) -> int:
        buf = self._msgs.setdefault(conversation_uid, [])
        buf.extend(messages)
        return len(buf)


async def test_minimal_turn_lifecycle_coordinator_and_frame_transform() -> None:
    """验证 TurnLifecycleCoordinator 仅凭最小 TurnHistoryPort 即可运行，并支持 FrameTransform 与流直读。"""
    assert __version__ == "1.0.0b11"
    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    history = _MinimalHistoryOnly()
    seen_events: list[str] = []

    def _transform(frame: SseEventFrame) -> SseEventFrame:
        seen_events.append(frame.event)
        return frame

    coord = TurnLifecycleCoordinator(
        app=app,
        broker=InMemoryRunBroker(),
        history=history,
        frame_transform=_transform,
        auto_compact_history=False,
    )
    cid, rid = await coord.start_turn(
        conversation_uid="conv_min",
        message="你好微内核",
        user_id="u_min",
    )
    assert cid == "conv_min"
    frames = [f async for f in coord.stream_frames(rid)]
    assert frames[-1].event == "done"
    assert "done" in seen_events
    saved = await history.get_recent_messages("conv_min", limit=10)
    assert len(saved) == 2

    await coord.shutdown()
    await llm.aclose()


async def test_async_job_manager_credential_provider_and_task_event_listener(tmp_path: Any) -> None:
    """验证长耗时任务凭据自动续签与会话级任务事件监听（脱离单次 run 仍可收进度）。"""
    seen_creds: list[Any] = []
    seen_conv_events: list[tuple[str, str]] = []

    class _CredProvider:
        async def get_credentials(
            self, *, task_uid: str, user_id: str | int, conversation_uid: str | None = None
        ) -> dict[str, Any]:
            return {"token": f"renewed_{task_uid}_{user_id}_{conversation_uid}"}

    async def _listener(conv_uid: str, frame: SseEventFrame) -> None:
        seen_conv_events.append((conv_uid, frame.event))

    class _JobHandler:
        task_kind = "cred_job"

        async def run(
            self,
            task_uid: str,
            payload: dict[str, Any],
            ctx: AgentContext,
            progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            _ = (task_uid, payload)
            seen_creds.append(ctx.extras.get("credentials"))
            await progress("working", 50, "续签后执行")
            return ArtifactResult(filename="ok.txt", mime_type="text/plain", content=b"ok")

    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    mgr = AsyncJobManager(
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        conversations=InMemoryConversationStore(),
        credential_provider=_CredProvider(),
        task_event_listener=_listener,
    )
    ctx = app.create_context(user_id="u_c", username="u_c", conversation_uid="conv_cred")
    rec = await mgr.submit(handler=_JobHandler(), task_type="cred_job", title="t", payload={}, ctx=ctx)
    done = await mgr.wait_for(rec.task_uid)
    assert done is not None and done.status == "succeeded"
    assert seen_creds == [{"token": f"renewed_{rec.task_uid}_u_c_conv_cred"}]
    assert ("conv_cred", "async_task_updated") in seen_conv_events

    await mgr.shutdown(grace_seconds=0.05)
    await llm.aclose()


async def test_hitl_draft_store_inmemory_redis_and_contracts() -> None:
    """验证下沉至 agent-runtime 的 HitlDraftStore、Redis 5-ARGV Lua 路径及全部契约自检助手。"""
    await verify_history_port_contract(_MinimalHistoryOnly())
    await verify_conversation_store_contract(InMemoryConversationStore())
    await verify_task_ledger_contract(InMemoryTaskLedgerStore())
    await verify_audit_store_contract(InMemoryAuditStore())
    await verify_hitl_draft_store_contract(InMemoryHitlDraftStore())

    class _FakeLuaRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        async def set(self, k: str, v: str, *, ex: int | None = None) -> None:
            _ = ex
            self.kv[k] = v

        async def get(self, k: str) -> str | None:
            return self.kv.get(k)

        async def delete(self, k: str) -> int:
            return 1 if self.kv.pop(k, None) is not None else 0

        async def eval(
            self,
            _lua: str,
            _n: int,
            key: str,
            uid: str,
            cid: str,
            m_spec: str,
            mode: str,
            now_s: str,
        ) -> Any:
            raw = self.kv.get(key)
            if not raw:
                return ["ERR", "NOT_FOUND"]
            doc = json.loads(raw)
            if float(doc.get("expires_at") or 0) > 0 and float(now_s) >= float(doc["expires_at"]):
                self.kv.pop(key, None)
                return ["ERR", "EXPIRED"]
            if str(doc.get("user_id") or "") != uid or str(doc.get("conversation_uid") or "") != cid:
                return ["ERR", "MISMATCH"]
            dmode = str(doc.get("mode") or "default")
            if m_spec == "1" and dmode != mode:
                return ["ERR", "MISMATCH"]
            self.kv.pop(key, None)
            return ["OK", raw]

    rds_store = RedisHitlDraftStore(redis_client=_FakeLuaRedis())
    await verify_hitl_draft_store_contract(rds_store)

    # Fail-Closed 校验
    closed_store = RedisHitlDraftStore(redis_client=None, fail_open=False)
    with pytest.raises(CoreError, match="Fail-Closed"):
        await closed_store.save(
            HitlDraft(draft_id="d_fail", task_kind="excel", tool_name="t", user_id="u1", conversation_uid="c1")
        )


def test_cron_field_jumping_leap_year_and_performance() -> None:
    """验证 Cron 字段跳进算法在闰年 2 月 29 日等稀疏规则下的精确性与毫秒级耗时。"""
    t0 = time.perf_counter()
    nxt = compute_next_cron_run("0 0 29 2 *", datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc), tz_name="UTC")
    elapsed = time.perf_counter() - t0
    assert nxt == datetime(2028, 2, 29, 0, 0, tzinfo=timezone.utc)
    assert elapsed < 0.05


async def test_session_service_auto_compacts_history_into_rolling_summary() -> None:
    llm = _build_llm(compactor_reply="总结：用户连续追问星环集群与网关指标。")
    app = AgentRuntimeApp(
        llm=llm,
        compaction_config=CompactionConfig(
            history_compact_trigger_tokens=15,
            keep_recent_history_messages=2,
        ),
    )
    app.register_mode(ModeSpec(name="default", system_prompt="你是测试助手"))

    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        auto_compact_history=True,
        compactor_slot="chat.compactor",
    )

    for idx in range(2):
        cid, rid = await svc.start_turn(
            message=f"第 {idx + 1} 轮请详细排查网关超时、内存水位与下游 StarRocks 连接数异常原因。",
            user_id="u1",
            conversation_uid="conv_cmp",
        )
        assert cid == "conv_cmp"
        frames = [frame async for frame in svc.stream_run(rid)]
        assert frames[-1].event == "done"

    await svc.wait_background_tasks()
    conv = await svc.conversations.get_conversation("conv_cmp")
    assert conv is not None
    assert conv.rolling_summary == "总结：用户连续追问星环集群与网关指标。"

    await svc.shutdown()
    await llm.aclose()


async def test_session_service_passthrough_callbacks_and_cancel() -> None:
    """验证 start_turn 透传 before_step / on_step_persisted 与 broker.cancel_run 组合取消探针。"""
    from tidaltolabs.agent_llm import LlmMessage

    llm = _build_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    svc = AgentSessionService(
        app=app,
        broker=InMemoryRunBroker(),
        conversations=InMemoryConversationStore(),
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=InMemoryArtifactStore(),
        auto_compact_history=False,
    )

    seen_before: list[int] = []
    seen_persisted: list[str] = []

    async def _before_step(step: int, _ctx: AgentContext) -> list[LlmMessage]:
        seen_before.append(step)
        return []

    async def _on_persisted(_msgs: Any, kind: str) -> None:
        seen_persisted.append(kind)

    conv_uid, run_id = await svc.start_turn(
        message="你好",
        user_id="u1",
        before_step=_before_step,
        on_step_persisted=_on_persisted,
    )
    frames = [f async for f in svc.stream_run(run_id)]
    assert conv_uid
    assert seen_before == [1]
    assert "final_answer" in seen_persisted
    assert frames[-1].event == "done"

    _, run_cancel = await svc.start_turn(
        message="中断",
        user_id="u1",
        conversation_uid=conv_uid,
        is_cancelled=lambda: asyncio.sleep(0, result=True),
    )
    c_frames = [f async for f in svc.stream_run(run_cancel)]
    assert c_frames[-1].event == "done"
    assert c_frames[-1].payload.finish_reason == "cancelled"  # type: ignore[union-attr]

    await svc.shutdown()
    await llm.aclose()
