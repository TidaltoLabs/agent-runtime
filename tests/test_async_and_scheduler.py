"""AsyncJobManager、ScheduleRunner 与 TurnLifecycleCoordinator 端到端离线单测。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    ArtifactResult,
    FailurePolicy,
    ModeSpec,
    RouteContinue,
    RouteDispatchAsync,
    TurnInput,
)
from tidaltolabs.agent_core.hooks import ExitVerdict, RouteVerdict
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, RouterOptions, SlotBinding
from tidaltolabs.agent_protocol import AsyncTaskCreatedPayload, ContentDeltaPayload

from tidaltolabs.agent_runtime import (
    AsyncJobManager,
    InMemoryArtifactStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryScheduleStore,
    InMemoryTaskLedgerStore,
    ScheduledJobRecord,
    ScheduleRunner,
    TurnLifecycleCoordinator,
    TurnPorts,
)


def _sse_response(chunks: list[dict[str, object]]) -> httpx.Response:
    lines = [f"data: {json.dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


class _ReportExecutor:
    @property
    def task_kind(self) -> str:
        return "deep_report"

    async def run(
        self,
        task_uid: str,
        payload: dict[str, Any],
        ctx: AgentContext,
        progress: Callable[[str, int, str], Awaitable[None]],
    ) -> ArtifactResult:
        _ = (task_uid, ctx)
        await progress("gather", 30, "采集数据中")
        await asyncio.sleep(0.01)
        await progress("render", 80, "渲染正文")
        topic = str(payload.get("topic") or "默认主题")
        return ArtifactResult(
            filename="report.md",
            mime_type="text/markdown",
            content=f"# {topic}\n\n完成。".encode(),
            summary_payload={"topic": topic},
        )


class _FailingExecutor:
    @property
    def task_kind(self) -> str:
        return "broken_job"

    async def run(
        self,
        task_uid: str,
        payload: dict[str, Any],
        ctx: AgentContext,
        progress: Callable[[str, int, str], Awaitable[None]],
    ) -> ArtifactResult:
        _ = (task_uid, payload, ctx, progress)
        raise RuntimeError("模拟异步任务执行异常")


class _DispatchReportHook:
    order = 1
    failure_policy: FailurePolicy = "fail_open"

    async def route(self, turn: TurnInput, mode: ModeSpec, ctx: AgentContext) -> RouteVerdict:
        _ = (mode, ctx)
        if "生成报告" in turn.message:
            return RouteDispatchAsync(
                task_kind="deep_report",
                payload={"topic": turn.message, "title": "周报生成"},
                immediate_reply="已为您发起异步报告生成任务。",
            )
        return RouteContinue()


async def test_async_job_manager_lifecycle_delivery_and_cancel() -> None:
    """验证 AsyncJobManager 成功归档产物、回写卡片及失败/取消处理。"""
    ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    convs = InMemoryConversationStore()
    broker = InMemoryRunBroker()
    await convs.create_conversation("c_async", user_id="u1")

    mgr = AsyncJobManager(task_ledger=ledger, artifacts=artifacts, conversations=convs, broker=broker)
    ctx = AgentContext(
        user_id="u1",
        username="alice",
        mode="default",
        principal="u1",
        conversation_uid="c_async",
        run_id="r_async",
        llm=LlmRouter(LlmKitConfig()),
    )

    rec = await mgr.submit(
        handler=_ReportExecutor(),
        task_type="deep_report",
        title="Q4专项报告",
        payload={"topic": "Q4"},
        ctx=ctx,
    )
    final = await mgr.wait_for(rec.task_uid)
    assert final is not None and final.status == "succeeded" and final.artifact is not None
    _, data = await artifacts.read_bytes(final.artifact.storage_key, expected_owner_id="u1")
    assert b"# Q4" in data

    msgs = await convs.get_messages("c_async")
    assert len(msgs) == 1
    assert any(getattr(b, "type", "") == "artifact_ref" for b in msgs[0].blocks)

    fail_rec = await mgr.submit(
        handler=_FailingExecutor(),
        task_type="broken_job",
        title="失败任务",
        payload={},
        ctx=ctx,
    )
    fail_final = await mgr.wait_for(fail_rec.task_uid)
    assert (
        fail_final is not None
        and fail_final.status == "failed"
        and "模拟异步任务执行异常" in (fail_final.error_message or "")
    )

    # 取消与启动/停机中断自愈校验
    active_gate = asyncio.Event()

    class _SlowExecutor:
        @property
        def task_kind(self) -> str:
            return "slow_job"

        async def run(
            self,
            task_uid: str,
            payload: dict[str, Any],
            ctx: AgentContext,
            progress: Callable[[str, int, str], Awaitable[None]],
        ) -> ArtifactResult:
            _ = (task_uid, payload, ctx)
            await progress("step", 50, "运行中")
            active_gate.set()
            await asyncio.sleep(5)
            return ArtifactResult(filename="a.txt", mime_type="text/plain", content=b"ok")

    slow_rec = await mgr.submit(
        handler=_SlowExecutor(),
        task_type="slow_job",
        title="慢任务",
        payload={},
        ctx=ctx,
    )
    await asyncio.wait_for(active_gate.wait(), timeout=5.0)
    assert await mgr.cancel(slow_rec.task_uid) is True
    cancelled_rec = await ledger.get_task(slow_rec.task_uid)
    assert cancelled_rec is not None and cancelled_rec.status == "cancelled"
    assert await mgr.cancel("not-exist") is False
    assert await mgr.recover_interrupted_on_startup() == 0
    await mgr.shutdown(grace_seconds=0.1)


async def test_schedule_runner_mutex_lock_and_execution() -> None:
    """验证多 Worker 并发 tick_once 防重入互斥锁与失败推进 next_run_at。"""
    store = InMemoryScheduleStore()
    now = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="job_ok",
            name="每日巡检",
            interval_seconds=60,
            next_run_at=now - timedelta(seconds=5),
            prompt="执行系统健康检查",
        )
    )
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="job_err",
            name="异常巡检",
            interval_seconds=120,
            next_run_at=now - timedelta(seconds=1),
            prompt="触发异常",
        )
    )

    runs: list[str] = []

    async def trigger(job: ScheduledJobRecord) -> None:
        await asyncio.sleep(0.02)
        if job.job_uid == "job_err":
            raise RuntimeError("巡检超时")
        runs.append(job.job_uid)

    w1 = ScheduleRunner(store=store, trigger_fn=trigger, worker_id="worker-1")
    w2 = ScheduleRunner(store=store, trigger_fn=trigger, worker_id="worker-2")

    res1, res2 = await asyncio.gather(w1.tick_once(now=now), w2.tick_once(now=now))
    assert sorted(res1 + res2) == ["job_ok"]
    assert runs == ["job_ok"]

    j_ok = await store.get_job("job_ok")
    assert j_ok is not None and j_ok.last_status == "succeeded" and j_ok.next_run_at == now + timedelta(seconds=60)
    j_err = await store.get_job("job_err")
    assert j_err is not None and j_err.last_status == "failed" and "巡检超时" in (j_err.last_error or "")


async def test_agent_session_service_end_to_end_turn_and_async_dispatch() -> None:
    """验证 AgentSessionService 完整串联对话持久化、断点续流、AsyncJobManager 与落盘卡片。"""

    def handler(req: httpx.Request) -> httpx.Response:
        _ = req
        return _sse_response(
            [
                {"choices": [{"delta": {"content": "您好，已完成分析。"}}]},
                {
                    "choices": [{"delta": {}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 6, "total_tokens": 16},
                },
            ]
        )

    router = LlmRouter(
        LlmKitConfig(
            providers={"p": ProviderConfig(id="p", base_url="http://mock.local/v1")},
            models={"p/c": ModelSpec(id="p/c", provider="p", model_name="c", kind="chat", api="openai-completions")},
            slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/c")},
        ),
        options=RouterOptions(http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler))),
    )
    app = AgentRuntimeApp(llm=router)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    app.register_hook(_DispatchReportHook())
    app.register_executor(_ReportExecutor())

    convs = InMemoryConversationStore()
    ledger = InMemoryTaskLedgerStore()
    artifacts = InMemoryArtifactStore()
    broker = InMemoryRunBroker()

    jobs = AsyncJobManager(task_ledger=ledger, artifacts=artifacts, conversations=convs, broker=broker)
    coord = TurnLifecycleCoordinator(app=app, broker=broker, ports=TurnPorts(history=convs, jobs=jobs))

    cid, rid1 = await coord.start_turn(conversation_uid="c_e2e", message="你好", user_id="u1", username="alice")
    frames1 = [f async for f in coord.stream_frames(rid1, after_seq=0)]
    assert any(isinstance(f.payload, ContentDeltaPayload) and "已完成分析" in f.payload.delta for f in frames1)
    meta1 = await coord.get_run_meta(rid1)
    assert meta1 is not None and meta1.status == "completed"
    assert await coord.get_active_run_id(cid) is None

    cid2, rid2 = await coord.start_turn(message="请帮我生成报告", user_id="u1", username="alice", conversation_uid=cid)
    assert cid2 == cid
    frames2 = [f async for f in coord.stream_frames(rid2, after_seq=0)]
    created_payloads = [f.payload for f in frames2 if isinstance(f.payload, AsyncTaskCreatedPayload)]
    assert len(created_payloads) == 1
    task_uid = created_payloads[0].task_uid

    task_final = await jobs.wait_for(task_uid)
    assert task_final is not None and task_final.status == "succeeded" and task_final.artifact is not None

    # 第三轮携带完整历史（包含文本和 ArtifactRefBlock）继续问答，覆盖历史回放转换路径
    _, rid3 = await coord.start_turn(message="基于刚才的报告总结", user_id="u1", username="alice", conversation_uid=cid)
    frames3 = [f async for f in coord.stream_frames(rid3, after_seq=0)]
    assert any(isinstance(f.payload, ContentDeltaPayload) for f in frames3)

    history = await convs.get_messages(cid)
    assert len(history) >= 7
    serialized = json.dumps([m.model_dump(by_alias=True, mode="json") for m in history], ensure_ascii=False)
    assert "artifact_ref" in serialized

    assert await coord.cancel_run(rid3) is False
    await coord.shutdown(grace_seconds=0.5)
    await app.aclose()


async def test_v03_cron_scheduler_and_service_content_reset() -> None:
    """验证标准 5 段 Cron + 时区调度计算，以及 TurnLifecycleCoordinator 消费 content_reset 清理脏草稿。"""
    from tidaltolabs.agent_core import ExitForceContinue

    from tidaltolabs.agent_runtime import compute_next_cron_run

    # 1. 验证 Asia/Shanghai 09:30 -> UTC 01:30
    after_utc = datetime(2026, 12, 10, 1, 20, tzinfo=timezone.utc)
    next_utc = compute_next_cron_run("30 9 * * 1-5", after_utc, tz_name="Asia/Shanghai")
    assert next_utc == datetime(2026, 12, 10, 1, 30, tzinfo=timezone.utc)

    store = InMemoryScheduleStore()
    cron_now = datetime(2026, 12, 10, 1, 30, tzinfo=timezone.utc)
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="job_cron",
            name="工作日早报",
            cron_expr="30 9 * * 1-5",
            timezone="Asia/Shanghai",
            next_run_at=cron_now,
            prompt="生成早报",
        )
    )
    ran: list[str] = []

    async def _cron_trigger(job: ScheduledJobRecord) -> None:
        ran.append(job.job_uid)

    runner = ScheduleRunner(store=store, trigger_fn=_cron_trigger, worker_id="w_cron")
    executed = await runner.tick_once(now=cron_now)
    assert executed == ["job_cron"] and ran == ["job_cron"]
    updated_job = await store.get_job("job_cron")
    assert updated_job is not None and updated_job.next_run_at == datetime(2026, 12, 11, 1, 30, tzinfo=timezone.utc)

    # 2. 验证 PreExitGate 触发 content_reset 后，持久化消息仅保留重置后的最终正文
    step_num = 0

    def rewrite_handler(req: httpx.Request) -> httpx.Response:
        nonlocal step_num
        step_num += 1
        _ = req
        if step_num == 1:
            return _sse_response([{"choices": [{"delta": {"content": "脏草稿"}, "finish_reason": "stop"}]}])
        return _sse_response([{"choices": [{"delta": {"content": "终版干净回复"}, "finish_reason": "stop"}]}])

    class _RequireCleanGate:
        order = 1
        failure_policy: FailurePolicy = "fail_open"

        async def check_exit(self, draft_text: str, mode: ModeSpec, ctx: AgentContext) -> ExitVerdict:
            _ = (mode, ctx)
            if "终版" not in draft_text:
                return ExitForceContinue(nudge_message="请输出终版干净回复")
            from tidaltolabs.agent_core import ExitAccept

            return ExitAccept(final_text=draft_text)

    router = LlmRouter(
        LlmKitConfig(
            providers={"p": ProviderConfig(id="p", base_url="http://mock.local/v1")},
            models={"p/c": ModelSpec(id="p/c", provider="p", model_name="c", kind="chat", api="openai-completions")},
            slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="p/c")},
        ),
        options=RouterOptions(http_client=httpx.AsyncClient(transport=httpx.MockTransport(rewrite_handler))),
    )
    app = AgentRuntimeApp(llm=router)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    app.register_hook(_RequireCleanGate())

    convs = InMemoryConversationStore()
    coord = TurnLifecycleCoordinator(app=app, broker=InMemoryRunBroker(), ports=TurnPorts(history=convs))
    cid, rid = await coord.start_turn(conversation_uid="c_reset", message="生成回答", user_id="u1", username="alice")
    sse_lines = [line async for line in coord.stream_sse(rid, after_seq=0)]
    assert any("content_reset" in line for line in sse_lines)
    saved = await convs.get_messages(cid)
    asst_msgs = [m for m in saved if m.role == "assistant"]
    assert len(asst_msgs) == 1
    assert asst_msgs[0].blocks[0].text == "终版干净回复"  # type: ignore[union-attr]
    await coord.shutdown(grace_seconds=0.5)
    await app.aclose()
