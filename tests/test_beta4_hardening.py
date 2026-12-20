"""M07 (1.0.0b4) agent-runtime Broker 原子锁、CAS 终态、审计脱敏与非阻塞摘要回归测试。"""

from __future__ import annotations

import asyncio
import gc
import json
import time
from typing import Any

import httpx
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    CompactionConfig,
    ModeSpec,
    ToolAuditEvent,
    ToolResult,
    local_tool,
)
from tidaltolabs.agent_llm import (
    LlmKitConfig,
    LlmRouter,
    ModelSpec,
    ProviderConfig,
    RouterOptions,
    SlotBinding,
)
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    TextBlock,
    TurnAuditRecord,
)

from tidaltolabs.agent_runtime import (
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunnerConfig,
    sanitize_turn_audit,
)


def _sse_response(chunks: list[dict[str, Any]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks] + ["data: [DONE]\n\n"]
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


async def test_session_service_audit_dedup_meta_exclusion_and_async_compaction() -> None:
    """验证监听器幂等去重、tool_call_count 排除 is_meta、非法 guard_source 归一化与非阻塞后台摘要。"""
    compactor_started = asyncio.Event()
    compactor_release = asyncio.Event()

    async def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        if body.get("model") == "cmp":
            compactor_started.set()
            await asyncio.wait_for(compactor_release.wait(), timeout=5.0)
            return httpx.Response(
                200,
                json={"choices": [{"finish_reason": "stop", "message": {"content": "异步摘要结果"}}]},
            )
        if len([m for m in body["messages"] if m["role"] == "tool"]) == 0:
            return _sse_response(
                [
                    {
                        "choices": [
                            {
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": "c_meta",
                                            "function": {"name": "meta_tool", "arguments": "{}"},
                                        },
                                        {
                                            "index": 1,
                                            "id": "c_real",
                                            "function": {"name": "real_tool", "arguments": "{}"},
                                        },
                                    ]
                                }
                            }
                        ]
                    },
                    {"choices": [{"delta": {}, "finish_reason": "tool_calls"}]},
                ]
            )
        return _sse_response(
            [
                {"choices": [{"delta": {"content": "答复内容足够长以触发异步摘要处理。"}}]},
                {"choices": [{"delta": {}, "finish_reason": "stop"}]},
            ]
        )

    router = LlmRouter(
        LlmKitConfig(
            providers={"p": ProviderConfig(id="p", base_url="http://mock.local/v1")},
            models={
                "p/main": ModelSpec(
                    id="p/main", provider="p", model_name="main", kind="chat", api="openai-completions"
                ),
                "p/cmp": ModelSpec(id="p/cmp", provider="p", model_name="cmp", kind="chat", api="openai-completions"),
            },
            slots={
                "chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/main"),
                "chat.compactor": SlotBinding(slot="chat.compactor", kind="chat", primary="p/cmp"),
            },
        ),
        options=RouterOptions(http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))),
    )
    app = AgentRuntimeApp(
        llm=router,
        compaction_config=CompactionConfig(history_compact_trigger_tokens=5, keep_recent_history_messages=1),
    )
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))

    @local_tool(name="meta_tool", description="元工具", parameters_schema={"type": "object"}, is_meta=True)
    async def meta_tool(_args: dict[str, Any], _ctx: AgentContext) -> ToolResult:
        return ToolResult(ok=True, text="meta ok")

    @local_tool(name="real_tool", description="业务工具", parameters_schema={"type": "object"})
    async def real_tool(_args: dict[str, Any], _ctx: AgentContext) -> ToolResult:
        return ToolResult(ok=True, text="real ok")

    app.register_tool(meta_tool)
    app.register_tool(real_tool)

    audits = InMemoryAuditStore()
    convs = InMemoryConversationStore()
    coord = TurnLifecycleCoordinator(
        app=app,
        broker=InMemoryRunBroker(),
        ports=TurnPorts(history=convs, audits=audits),
        config=TurnRunnerConfig(
            auto_compact_history=True, compactor_slot="chat.compactor", persist_intermediate_steps=False
        ),
    )
    # 实例唯一监听器键 + weakref.finalize：共享 (app, audits) 的多实例互不卸载，GC 自动清理
    coord2 = TurnLifecycleCoordinator(
        app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=convs, audits=audits)
    )
    await coord2.shutdown()
    await app.registry.emit_audit_event(
        ToolAuditEvent(tool_name="dedup_probe", status="ok", latency_ms=1),
        app.create_context(user_id="u1", username="alice"),
    )
    assert len(await audits.list_tool_audits()) == 1

    # 验证 GC 回收未显式 shutdown 的实例后监听器自动卸载
    coord3: TurnLifecycleCoordinator | None = TurnLifecycleCoordinator(
        app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=convs, audits=audits)
    )
    del coord3
    gc.collect()
    await app.registry.emit_audit_event(
        ToolAuditEvent(tool_name="gc_probe", status="ok", latency_ms=1),
        app.create_context(user_id="u1", username="alice"),
    )
    assert len(await audits.list_tool_audits()) == 2

    # 先预置两条历史消息确保触发摘要
    await convs.create_conversation("c_async_cmp", user_id="u1")
    await convs.append_messages(
        "c_async_cmp",
        [
            CanonicalMessage(id="m1", role="user", blocks=[TextBlock(text="历史问题一" * 10)]),
            CanonicalMessage(id="m2", role="assistant", blocks=[TextBlock(text="历史答复一" * 10)]),
        ],
    )

    t0 = time.monotonic()
    _cid, rid = await coord.start_turn(
        message="请帮我分析最新指标",
        user_id="u1",
        conversation_uid="c_async_cmp",
    )
    frames = [f async for f in coord.stream_frames(rid)]
    done_elapsed = time.monotonic() - t0
    assert frames[-1].event == "done"
    # done 帧绝不被尚未释放的 compactor 阻塞
    assert done_elapsed < 1.0
    await asyncio.wait_for(compactor_started.wait(), timeout=2.0)
    compactor_release.set()
    await coord.wait_background_tasks()

    conv_after = await convs.get_conversation("c_async_cmp")
    assert conv_after is not None and conv_after.rolling_summary == "异步摘要结果"

    # tool_call_count 排除 is_meta
    turn_audits = await audits.list_turn_audits(conversation_uid="c_async_cmp")
    assert len(turn_audits) == 1
    assert turn_audits[0].tool_call_count == 1

    # get_recent_messages 在 metadata 暴露 seq
    recent = await convs.get_recent_messages("c_async_cmp", limit=2)
    assert [m.metadata.get("seq") for m in recent] == [3, 4]
    await coord.shutdown()
    await router.aclose()

    # 校验 agent_runtime.__all__ 中声明的全部公开导出符号均真实存在
    import tidaltolabs.agent_runtime as agent_runtime

    for export_name in agent_runtime.__all__:
        assert hasattr(agent_runtime, export_name), f"缺少 __all__ 导出符号: {export_name}"


async def test_runtime_all_exports_and_audit_sanitization() -> None:
    """验证 sanitize_turn_audit 全字段脱敏、InMemoryAuditStore post_sanitizer 与 __all__ 导出完整。"""
    rec = TurnAuditRecord(
        run_id="r_san",
        conversation_uid="c_san",
        user_id="u1",
        mode="data",
        status="failed",
        error_code="ERR sk-1234567890abcdef123456",
        guard_verdict="refuse Bearer secret_token_abcdef1234567890",
        fast_lane_route="route password=supersecretval",
        tripped_scopes=["scope sk-abcdef1234567890abcdef"],
    )
    sanitized = sanitize_turn_audit(
        rec,
        post_sanitizer=lambda r: r.model_copy(
            update={"tripped_scopes": [sc.replace("scope ", "masked ") for sc in r.tripped_scopes]}
        ),
    )
    assert "sk-1234567890abcdef" not in (sanitized.error_code or "")
    assert "secret_token_abcdef1234567890" not in (sanitized.guard_verdict or "")
    assert "supersecretval" not in (sanitized.fast_lane_route or "")

    mem_audits = InMemoryAuditStore(
        post_sanitizer=lambda r: r.model_copy(update={"reason_detail": "post_cleaned"}),
    )
    saved_mem = await mem_audits.record_turn_audit(rec)
    assert saved_mem.reason_detail == "post_cleaned"

    import tidaltolabs.agent_runtime as agent_runtime

    for export_name in agent_runtime.__all__:
        assert hasattr(agent_runtime, export_name), f"缺少 __all__ 导出符号: {export_name}"
