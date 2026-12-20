"""M40b / v1.2.0-rc.3 主包专项回归测试：终态超时竞态、_flush_task 全路径纳管、Redis 降级与 release_check。"""

from __future__ import annotations

import asyncio
import importlib.util
import pathlib
from collections.abc import AsyncIterator
from typing import Any

import pytest
from tidaltolabs.agent_core import AgentRuntimeApp, ModeSpec
from tidaltolabs.agent_llm import LlmContentBlock, LlmMessage
from tidaltolabs.agent_protocol import (
    ContentDeltaPayload,
    DonePayload,
    SseEventFrame,
)

from tidaltolabs.agent_runtime import (
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    ToolResultUpsertItem,
    TurnLifecycleCoordinator,
    TurnLoadRequest,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
)
from tidaltolabs.agent_runtime.broker.redis_codec import compute_xadd_kwargs, publish_frame_to_redis
from tidaltolabs.agent_runtime.broker.redis_lua import WeakClientCache, eval_lua_cached
from tidaltolabs.agent_runtime.runner.session import RunnerExecutionSession


@pytest.mark.asyncio
async def test_terminal_audit_race_does_not_split_in_turn_runner() -> None:
    """P1-1：终态帧已进入落库且恰在宽限期内完成时，TurnRunner 审计、Outcome 均保持 succeeded / 非超时。"""
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    class _SlowSuccessAudit(InMemoryAuditStore):
        async def record_turn_audit(self, record: Any) -> Any:
            await asyncio.sleep(0.08)
            return await super().record_turn_audit(record)

    async def _fast_done_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="答案"))
        await asyncio.sleep(0.03)
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    app.run_turn = _fast_done_stream  # type: ignore[method-assign]
    convs = InMemoryConversationStore()
    audits = _SlowSuccessAudit()
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=convs, audits=audits),
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.5),
    )
    outcome = await runner.run_turn(
        TurnLoadRequest(conversation_uid="c_race_tr", message="hi", user_id="u1", run_id="r_race_tr"),
        timeout_seconds=0.06,
    )
    assert outcome.timed_out is False
    assert outcome.cancelled is False
    assert outcome.audit.status == "succeeded"
    saved = await audits.list_turn_audits(conversation_uid="c_race_tr")
    assert len(saved) == 1
    assert saved[0].status == "succeeded"


@pytest.mark.asyncio
async def test_terminal_audit_race_and_post_yield_deadline_in_coordinator() -> None:
    """P1-1：Coordinator 终态落库撞 deadline 不发 TURN_TIMEOUT；已 yield 终态帧后 deadline 到期绝不置 _timed_out。"""
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    class _SlowSuccessAudit(InMemoryAuditStore):
        async def record_turn_audit(self, record: Any) -> Any:
            await asyncio.sleep(0.08)
            return await super().record_turn_audit(record)

    async def _fast_done_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="完整答复"))
        await asyncio.sleep(0.03)
        yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

    app.run_turn = _fast_done_stream  # type: ignore[method-assign]
    convs = InMemoryConversationStore()
    audits = _SlowSuccessAudit()
    broker = InMemoryRunBroker()
    coord = TurnLifecycleCoordinator(
        broker=broker,
        app=app,
        ports=TurnPorts(history=convs, audits=audits),
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.5),
    )
    _, run_id = await coord.start_turn(
        conversation_uid="c_race_coord",
        message="hi",
        user_id="u1",
        timeout_seconds=0.06,
    )
    frames = [f async for f in coord.stream_frames(run_id)]
    assert any(f.event == "done" for f in frames)
    done_frames = [f for f in frames if f.event == "done"]
    assert all(getattr(f.payload, "reason_detail", None) != "TURN_TIMEOUT" for f in done_frames)
    saved = await audits.list_turn_audits(conversation_uid="c_race_coord")
    assert len(saved) == 1
    assert saved[0].status == "succeeded"

    # 验证已 yield 终态帧后即使 deadline 到期，Coordinator 也绝不再置 session._timed_out = True
    captured_sessions: list[Any] = []
    orig_stream_prepared = coord.runner.stream_prepared_turn

    def _spy_stream_prepared(*args: Any, **kwargs: Any) -> Any:
        box = kwargs.get("_session_box")
        gen = orig_stream_prepared(*args, **kwargs)

        async def _wrap() -> AsyncIterator[SseEventFrame]:
            try:
                async for item in gen:
                    yield item
                    if item.event == "done":
                        await asyncio.sleep(0.08)
            finally:
                if isinstance(box, list) and box:
                    captured_sessions.append(box[-1])
                from tidaltolabs.agent_runtime.runner.converters import AsyncClosable

                if isinstance(gen, AsyncClosable):
                    await gen.aclose()

        return _wrap()

    async def _quick_done(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    app.run_turn = _quick_done  # type: ignore[method-assign]
    coord.runner.stream_prepared_turn = _spy_stream_prepared  # type: ignore[method-assign]
    _, run_id2 = await coord.start_turn(
        conversation_uid="c_post_yield",
        message="hi",
        user_id="u1",
        timeout_seconds=0.04,
    )
    frames2 = [f async for f in coord.stream_frames(run_id2)]
    assert any(f.event == "done" for f in frames2)
    assert all(getattr(f.payload, "reason_detail", None) != "TURN_TIMEOUT" for f in frames2 if f.event == "done")
    assert captured_sessions and captured_sessions[0]._timed_out is False


@pytest.mark.asyncio
async def test_flush_task_tracked_on_all_5_cancel_and_aclose_timeout_paths() -> None:
    """P1-2：验证 TurnRunner 与 Coordinator 全部 5 条外部取消 / aclose 超时路径均纳管 session._flush_task。"""
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    all_releases: list[asyncio.Event] = []
    # 通用构造：流触发 done 后进入顽固 _flush_assistant 审计写入（通过 release_evt 安全收尾防挂死）
    def _make_stubborn_setup() -> tuple[
        TurnRunner, InMemoryAuditStore, asyncio.Event, asyncio.Event, asyncio.Event, list[str]
    ]:
        entered_audit = asyncio.Event()
        audit_cancelled = asyncio.Event()
        release_evt = asyncio.Event()
        all_releases.append(release_evt)
        tracked_labels: list[str] = []

        class _StubbornAudit(InMemoryAuditStore):
            async def record_turn_audit(self, record: Any) -> Any:
                _ = record
                entered_audit.set()
                for _ in range(4):
                    if release_evt.is_set():
                        break
                    try:
                        await release_evt.wait()
                    except asyncio.CancelledError:
                        audit_cancelled.set()
                raise RuntimeError("stubborn audit aborted")

        async def _done_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
            _ = (args, kwargs)
            yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="hi"))
            yield SseEventFrame(event="done", seq=2, payload=DonePayload(seq=2, finish_reason="stop"))

        app.run_turn = _done_stream  # type: ignore[method-assign]
        audits = _StubbornAudit()
        runner = TurnRunner(
            app=app,
            ports=TurnPorts(history=InMemoryConversationStore(), audits=audits),
            config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.05),
        )
        orig_track = runner._track_stray_task

        def _spy_track(task: asyncio.Task[Any], *, label: str) -> None:
            tracked_labels.append(label)
            orig_track(task, label=label)

        runner._track_stray_task = _spy_track  # type: ignore[method-assign]
        return runner, audits, entered_audit, audit_cancelled, release_evt, tracked_labels

    try:
        # 路径 1：TurnRunner 软超时宽限期内被外部取消
        runner1, _, entered1, cancelled1, rel1, labels1 = _make_stubborn_setup()
        t1 = asyncio.create_task(
            runner1.run_turn(
                TurnLoadRequest(conversation_uid="c_p1", message="hi", user_id="u1", run_id="r_p1"),
                timeout_seconds=0.03,
            )
        )
        await asyncio.wait_for(entered1.wait(), timeout=1.0)
        await asyncio.sleep(0.05)  # 已进入宽限等待
        t1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t1
        assert cancelled1.is_set()
        assert "flush_assistant" in labels1
        assert len(runner1._stray_tasks) >= 1
        rel1.set()
        await runner1.shutdown(grace_seconds=0.2)

        # 路径 2：TurnRunner 正常执行中被外部取消且等待超时
        runner2, _, entered2, cancelled2, rel2, labels2 = _make_stubborn_setup()
        t2 = asyncio.create_task(
            runner2.run_turn(
                TurnLoadRequest(conversation_uid="c_p2", message="hi", user_id="u1", run_id="r_p2"),
                timeout_seconds=5.0,
            )
        )
        await asyncio.wait_for(entered2.wait(), timeout=1.0)
        t2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t2
        assert cancelled2.is_set()
        assert "flush_assistant_cancel" in labels2
        assert len(runner2._stray_tasks) >= 1
        rel2.set()
        await runner2.shutdown(grace_seconds=0.2)

        # 辅助校验 _cancel_and_track_flush_task 不重复登记
        runner_dup, _, entered_dup, _, rel_dup, _ = _make_stubborn_setup()
        t_dup = asyncio.create_task(
            runner_dup.run_turn(
                TurnLoadRequest(conversation_uid="c_dup", message="hi", user_id="u1", run_id="r_dup"),
                timeout_seconds=5.0,
            )
        )
        await asyncio.wait_for(entered_dup.wait(), timeout=1.0)
        dummy_task = asyncio.create_task(asyncio.sleep(30.0))

        class _FakeSess:
            _flush_task = dummy_task

        runner_dup._cancel_and_track_flush_task(_FakeSess(), label="lbl1")
        runner_dup._cancel_and_track_flush_task(_FakeSess(), label="lbl2")
        assert len(runner_dup._stray_tasks) == 1
        t_dup.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t_dup
        rel_dup.set()
        await runner_dup.shutdown(grace_seconds=0.2)

        # 路径 3/4：Coordinator 软超时宽限取消、外部取消
        for mode_idx in (3, 4):
            runner_c, _, entered_c, cancelled_c, rel_c, labels_c = _make_stubborn_setup()
            broker_c = InMemoryRunBroker()
            coord_c = TurnLifecycleCoordinator(broker=broker_c, runner=runner_c)
            eff_timeout = 0.03 if mode_idx == 3 else 5.0
            _, rid = await coord_c.start_turn(
                conversation_uid=f"c_coord_p{mode_idx}",
                message="hi",
                user_id="u1",
                timeout_seconds=eff_timeout,
            )
            await asyncio.wait_for(entered_c.wait(), timeout=1.0)
            if mode_idx == 3:
                await asyncio.sleep(0.05)  # 触发软超时进入宽限期
            run_task = broker_c._runs[rid].task
            assert run_task is not None
            run_task.cancel()
            await run_task
            assert cancelled_c.is_set(), f"Coordinator 路径 {mode_idx} 必须取消并纳管 _flush_task"
            expected_lbl = "coord_flush_assistant" if mode_idx == 3 else "coord_flush_cancel"
            assert expected_lbl in labels_c, f"路径 {mode_idx} 实际 labels={labels_c}"
            assert len(runner_c._stray_tasks) >= 1
            rel_c.set()
            await coord_c.shutdown(grace_seconds=0.2)

        # 路径 5：Coordinator finally 中 stream.aclose() 超时仍纳管 session._flush_task
        runner_5_labels: list[str] = []
        runner_5 = TurnRunner(
            app=app,
            ports=TurnPorts(history=InMemoryConversationStore(), audits=InMemoryAuditStore()),
            config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.05),
        )
        orig_track_5 = runner_5._track_stray_task

        def _spy_track_5(task: asyncio.Task[Any], *, label: str) -> None:
            runner_5_labels.append(label)
            orig_track_5(task, label=label)

        runner_5._track_stray_task = _spy_track_5  # type: ignore[method-assign]
        broker_5 = InMemoryRunBroker()
        coord_5 = TurnLifecycleCoordinator(broker=broker_5, runner=runner_5)
        orig_stream_5 = runner_5.stream_prepared_turn
        flush_cancelled_5 = asyncio.Event()
        flush_rel_5 = asyncio.Event()
        aclose_rel_5 = asyncio.Event()
        all_releases.extend([flush_rel_5, aclose_rel_5])
        aclose_entered_5 = asyncio.Event()

        async def _stubborn_flush_5() -> None:
            for _ in range(4):
                if flush_rel_5.is_set():
                    break
                try:
                    await flush_rel_5.wait()
                except asyncio.CancelledError:
                    flush_cancelled_5.set()

        def _slow_aclose_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
            box = kwargs.get("_session_box")
            real_gen = orig_stream_5(*args, **kwargs)

            class _SlowAcloseIter:
                def __aiter__(self) -> _SlowAcloseIter:
                    return self

                async def __anext__(self) -> SseEventFrame:
                    return await real_gen.__anext__()

                async def aclose(self) -> None:
                    if isinstance(box, list) and box:
                        box[-1]._flush_task = asyncio.create_task(_stubborn_flush_5())
                    aclose_entered_5.set()
                    await aclose_rel_5.wait()

            return _SlowAcloseIter()

        async def _simple_stream_5(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
            _ = (args, kwargs)
            yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="ok"))

        app.run_turn = _simple_stream_5  # type: ignore[method-assign]
        runner_5.stream_prepared_turn = _slow_aclose_stream  # type: ignore[method-assign]
        _, rid5 = await coord_5.start_turn(conversation_uid="c_coord_p5", message="hi", user_id="u1")
        await asyncio.wait_for(aclose_entered_5.wait(), timeout=1.0)
        await asyncio.sleep(0.15)  # 等待 aclose 超时
        await asyncio.wait_for(flush_cancelled_5.wait(), timeout=1.0)
        assert "coord_flush_aclose" in runner_5_labels
        assert len(runner_5._stray_tasks) >= 1
        aclose_rel_5.set()
        flush_rel_5.set()
        _ = rid5
        await coord_5.shutdown(grace_seconds=0.2)
    finally:
        for evt in all_releases:
            evt.set()


@pytest.mark.asyncio
async def test_redis_codec_var_kwargs_and_lua_script_disabled_fallback() -> None:
    """P2：compute_xadd_kwargs 兼容 **kwargs 代理，Lua 直接传 stream_maxlen，SCRIPT 禁用缓存回退 eval。"""

    class _VarKwargsClient:
        def __init__(self) -> None:
            self.script_load_calls = 0
            self.eval_calls: list[tuple[Any, ...]] = []

        def xadd(self, name: str, fields: dict[str, Any], **kwargs: Any) -> Any:
            _ = (name, fields, kwargs)
            return "1-0"

        async def script_load(self, script: str) -> str:
            _ = script
            self.script_load_calls += 1
            raise RuntimeError("ERR unknown command 'SCRIPT'")

        async def evalsha(self, sha: str, numkeys: int, *args: Any) -> Any:
            _ = (sha, numkeys, args)
            raise AssertionError("禁用 SCRIPT 后不得再调用 evalsha")

        async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
            self.eval_calls.append((script, numkeys, args))
            return 1

    client = _VarKwargsClient()
    cache = WeakClientCache()
    kw = compute_xadd_kwargs(client, 500, cache)
    assert kw == {"maxlen": 500, "approximate": True}

    # 验证 publish_frame_to_redis Lua 路径直接传入 stream_maxlen（即使 xadd 签名不含 maxlen）
    class _NoMaxlenXaddClient:
        def __init__(self) -> None:
            self.last_maxlen_arg: str | None = None

        def xadd(self, name: str, fields: dict[str, Any]) -> Any:
            _ = (name, fields)
            return "1-0"

        async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
            _ = (script, numkeys)
            # ARGV[7] 即末尾参数为 maxlen
            self.last_maxlen_arg = str(args[-1])
            return 1

    no_ml_client = _NoMaxlenXaddClient()
    frame = SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="x"))
    seq = await publish_frame_to_redis(
        no_ml_client,
        run_id="r1",
        frame=frame,
        meta_key="meta:r1",
        stream_key="stream:r1",
        active_key="",
        now_iso="2026-12-21T00:00:00Z",
        stream_ttl=60,
        active_ttl=0,
        stream_maxlen=321,
        xadd_kwargs_cache=WeakClientCache(),
    )
    assert seq == 1
    assert no_ml_client.last_maxlen_arg == "321"

    # 验证 SCRIPT unknown command 回退 eval 且二次调用不再重复触发 script_load
    assert await eval_lua_cached(client, "return 1", 0) == 1
    assert await eval_lua_cached(client, "return 1", 0) == 1
    assert client.script_load_calls == 1
    assert len(client.eval_calls) == 2


@pytest.mark.asyncio
async def test_mixed_tool_result_partial_fallback_strips_dirty_placeholder_meta() -> None:
    """P2：混合 tool_result 部分被消费后回退 append_messages 时精确剥离脏占位标记或收窄 placeholderCallIds。"""
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    class _PartialPairing:
        def __init__(self, consume_ids: set[str]) -> None:
            self._consume_ids = consume_ids

        async def repair_paused_siblings(self, *_a: Any, **_kw: Any) -> int:
            return 0

        async def upsert_tool_result(self, *_a: Any, **_kw: Any) -> bool:
            return False

        async def upsert_tool_results(self, _cid: str, items: list[ToolResultUpsertItem]) -> list[bool]:
            return [it.call_id in self._consume_ids for it in items]

    # 场景 A：占位块 c1 被消费，真实块 c2 回退 -> 必须剥离全部行级脏占位标记
    convs_a = InMemoryConversationStore()
    forwarded_a: list[LlmMessage] = []

    async def _on_persisted_a(msgs: Any, _kind: str) -> None:
        forwarded_a.extend(msgs)

    runner_a = TurnRunner(
        app=app,
        ports=TurnPorts(history=convs_a, pairing_port=_PartialPairing({"c1"})),
        config=TurnRunnerConfig(auto_compact_history=False, persist_intermediate_steps=True),
    )
    from tidaltolabs.agent_core import TurnInput

    from tidaltolabs.agent_runtime.runner.config import SessionIdentity, SessionRunOptions

    sess_a = RunnerExecutionSession(
        runner_a,
        identity=SessionIdentity(
            run_id="r_mix_a",
            conversation_uid="c_mix_a",
            user_id="u1",
            username="u1",
            mode="default",
            principal=None,
        ),
        options=SessionRunOptions(turn_input=TurnInput(message="m", mode="default"), on_step_persisted=_on_persisted_a),
    )
    mixed_msg_a = LlmMessage(
        role="tool",
        blocks=(
            LlmContentBlock(type="tool_result", call_id="c1", name="t1", content="paused"),
            LlmContentBlock(type="tool_result", call_id="c2", name="t2", content="real-result"),
        ),
        metadata={
            "placeholder": True,
            "is_placeholder": True,
            "placeholderCallIds": ["c1"],
            "placeholderReason": "hitl_paused",
            "result_kind": "paused_sibling",
            "resultKind": "paused_sibling",
            "source_model": "gpt-test",
            "customKeep": "yes",
        },
    )
    await sess_a._combined_on_step_persisted([mixed_msg_a], "tool_results")
    saved_a = await convs_a.get_recent_messages("c_mix_a", user_id="u1")
    assert len(saved_a) == 1
    meta_a = saved_a[0].metadata
    for forbidden in (
        "placeholder",
        "is_placeholder",
        "placeholderCallIds",
        "placeholderReason",
        "result_kind",
        "resultKind",
    ):
        assert forbidden not in meta_a
    assert meta_a["source_model"] == "gpt-test"
    assert len(forwarded_a) == 1 and forwarded_a[0].metadata["customKeep"] == "yes"

    # 场景 B：占位块 c1 被消费，仍剩占位块 c2 与真实块 c3 -> placeholderCallIds 收窄为 ["c2"]
    convs_b = InMemoryConversationStore()
    forwarded_b: list[LlmMessage] = []

    async def _on_persisted_b(msgs: Any, _kind: str) -> None:
        forwarded_b.extend(msgs)

    runner_b = TurnRunner(
        app=app,
        ports=TurnPorts(history=convs_b, pairing_port=_PartialPairing({"c1"})),
        config=TurnRunnerConfig(auto_compact_history=False, persist_intermediate_steps=True),
    )
    sess_b = RunnerExecutionSession(
        runner_b,
        identity=SessionIdentity(
            run_id="r_mix_b",
            conversation_uid="c_mix_b",
            user_id="u1",
            username="u1",
            mode="default",
            principal=None,
        ),
        options=SessionRunOptions(turn_input=TurnInput(message="m", mode="default"), on_step_persisted=_on_persisted_b),
    )
    mixed_msg_b = LlmMessage(
        role="tool",
        blocks=(
            LlmContentBlock(type="tool_result", call_id="c1", name="t1", content="p1"),
            LlmContentBlock(type="tool_result", call_id="c2", name="t2", content="p2"),
            LlmContentBlock(type="tool_result", call_id="c3", name="t3", content="real3"),
        ),
        metadata={
            "placeholder": True,
            "is_placeholder": True,
            "placeholderCallIds": ["c1", "c2"],
            "placeholder_call_ids": ["c1", "c2"],
            "placeholderReason": "hitl_paused",
            "result_kind": "paused_sibling",
        },
    )
    await sess_b._combined_on_step_persisted([mixed_msg_b], "tool_results")
    saved_b = await convs_b.get_recent_messages("c_mix_b", user_id="u1")
    assert len(saved_b) == 1
    meta_b = saved_b[0].metadata
    assert meta_b["placeholderCallIds"] == ["c2"]
    assert len(forwarded_b) == 1
    assert forwarded_b[0].metadata["placeholderCallIds"] == ["c2"]
    assert forwarded_b[0].metadata["placeholder_call_ids"] == ["c2"]


def test_release_check_exact_version_boundary_and_init_version(tmp_path: pathlib.Path, monkeypatch: Any) -> None:
    """P1-9 + P2：验证 release_check.py 不将 1.2.0 误匹配至 ## [1.2.0-rc.2] 且校验 __init__.__version__。"""
    script_path = pathlib.Path(".github/scripts/release_check.py").resolve()
    spec = importlib.util.spec_from_file_location("release_check", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    # 校验当前 3 个 __init__.py 与 1.2.0rc3 一致
    assert mod._verify_versions("1.2.0rc3") == []

    # 构造仅包含 1.2.0-rc.2 的临时仓库，校验 v1.2.0 必须失败（不得误匹配）
    for rel in (
        "pyproject.toml",
        "packages/agent-runtime-sqlalchemy/pyproject.toml",
        "packages/agent-runtime-fastapi/pyproject.toml",
    ):
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text('[project]\nname = "demo"\nversion = "1.2.0"\n', encoding="utf-8")
    for rel in (
        "src/tidaltolabs/agent_runtime/__init__.py",
        "packages/agent-runtime-sqlalchemy/src/tidaltolabs/agent_runtime_sqlalchemy/__init__.py",
        "packages/agent-runtime-fastapi/src/tidaltolabs/agent_runtime_fastapi/__init__.py",
    ):
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text('__version__ = "1.2.0"\n', encoding="utf-8")
    (tmp_path / "CHANGELOG.md").write_text(
        "# Changelog\n\n## [1.2.0-rc.2] - 2026-12-20\n\n- rc2 note\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["release_check.py", "v1.2.0", str(tmp_path / "notes.md")])
    assert mod.main() == 1

    # 将其中一个 __init__.py 改坏，_verify_versions 必须捕获
    (tmp_path / "packages/agent-runtime-fastapi/src/tidaltolabs/agent_runtime_fastapi/__init__.py").write_text(
        '__version__ = "1.1.0"\n',
        encoding="utf-8",
    )
    errs = mod._verify_versions("1.2.0")
    assert any("agent_runtime_fastapi/__init__.py" in e for e in errs)
