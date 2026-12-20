"""M40a / v1.2.0-rc.1 主包专项回归测试：HITL 占位保护、双层超时收口、Redis Hash-Tag/CAS、锁清理与测试双打。"""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from tidaltolabs.agent_core import AgentRuntimeApp, ModeSpec
from tidaltolabs.agent_llm import LlmContentBlock, LlmMessage
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    ContentDeltaPayload,
    DonePayload,
    SseEventFrame,
    ToolCallBlock,
    ToolResultBlock,
)

from tidaltolabs.agent_runtime import (
    DEFAULT_PAUSED_SIBLING_PLACEHOLDER_EN,
    DEFAULT_PAUSED_SIBLING_PLACEHOLDER_ZH,
    LocalFsArtifactStore,
    RedisBrokerConfig,
    RedisBrokerConnection,
    RedisStreamBroker,
    RunBusyError,
    RunConflictError,
    ToolResultUpsertItem,
    TurnLoadRequest,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
    default_upsert_tool_results,
)
from tidaltolabs.agent_runtime.broker._redis_helpers import resolve_redis_key
from tidaltolabs.agent_runtime.broker.redis_lua import (
    LUA_CLAIM_EXPLICIT_RUN_META,
    LUA_PUBLISH_EVENT,
    LUA_RENEW_ACTIVE_RUN,
)
from tidaltolabs.agent_runtime.testing import (
    InMemoryEmptyReplyFallbackPort,
    InMemoryObjectStorageBackend,
    InMemoryToolResultPairingPort,
    InMemoryTurnPorts,
    verify_empty_reply_fallback_contract,
    verify_tool_result_pairing_contract,
)


class _LegacyFourArgPairing:
    """模拟仅实现 4 参 upsert_tool_result 且无 upsert_tool_results 的旧适配器。"""

    def __init__(self, store: Any) -> None:
        self._store = store
        self.single_calls: list[str] = []

    async def repair_paused_siblings(
        self,
        conversation_uid: str,
        *,
        paused_call_id: str | None = None,
        placeholder_content: str = "",
    ) -> int:
        _ = (conversation_uid, paused_call_id, placeholder_content)
        return 0

    async def upsert_tool_result(
        self,
        conversation_uid: str,
        *,
        call_id: str,
        name: str,
        content: str,
        is_error: bool = False,
    ) -> bool | None:
        self.single_calls.append(call_id)
        return bool(
            await self._store.upsert_tool_result(
                conversation_uid,
                call_id=call_id,
                name=name,
                content=content,
                is_error=is_error,
            )
        )


def test_turn_runner_config_validation_and_locale_placeholder() -> None:
    """校验 timeout_grace_seconds / default_timeout_seconds 边界与语种对称默认占位文案。"""
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    for bad in (0, -1.0, float("nan"), float("inf"), True, False):
        with pytest.raises(ValueError, match="timeout_grace_seconds"):
            TurnRunner(app=app, config=TurnRunnerConfig(timeout_grace_seconds=bad))
        with pytest.raises(ValueError, match="default_timeout_seconds"):
            TurnRunner(app=app, config=TurnRunnerConfig(default_timeout_seconds=bad))

    # 默认按 app.prompt_catalog.locale 派生英文/中文默认暂停占位文案，显式传入最高优先
    class _FakeCatalog:
        def __init__(self, locale: str) -> None:
            self.locale = locale

    class _FakeRegistry:
        def add_audit_listener(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def remove_audit_listener(self, *_args: Any, **_kwargs: Any) -> None:
            pass

    class _FakeLocaleApp:
        def __init__(self, locale: str) -> None:
            self.prompt_catalog = _FakeCatalog(locale)
            self.registry = _FakeRegistry()

    en_runner = TurnRunner(app=_FakeLocaleApp("en-US"))  # type: ignore[arg-type]
    assert en_runner.paused_sibling_placeholder == DEFAULT_PAUSED_SIBLING_PLACEHOLDER_EN

    zh_runner = TurnRunner(app=_FakeLocaleApp("zh-CN"))  # type: ignore[arg-type]
    assert zh_runner.paused_sibling_placeholder == DEFAULT_PAUSED_SIBLING_PLACEHOLDER_ZH

    # 显式传入最高优先
    custom_runner = TurnRunner(
        app=_FakeLocaleApp("en-US"),  # type: ignore[arg-type]
        config=TurnRunnerConfig(paused_sibling_placeholder="override-text"),
    )
    assert custom_runner.paused_sibling_placeholder == "override-text"

    # pairing_port 缺必需方法必须 Fail-Fast
    with pytest.raises(TypeError, match="pairing_port"):
        TurnRunner(app=app, ports=TurnPorts(pairing_port=object()))  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_legacy_four_arg_pairing_no_attribute_error_and_hitl_protection() -> None:
    """P1-2/P1-5：旧 4 参 pairing 委托 default_upsert_tool_results 绝不重复追加，且测试双打契约全绿。"""
    ports = InMemoryTurnPorts()
    await verify_tool_result_pairing_contract(ports.conversations, ports.pairing, check_placeholder_protection=True)
    await verify_empty_reply_fallback_contract(ports.empty_reply_fallback, history=ports.conversations)

    # 验证 ToolResultUpsertItem.is_placeholder 派生属性
    assert ToolResultUpsertItem(call_id="c1", name="t", content="x").is_placeholder is False
    assert ToolResultUpsertItem(call_id="c1", name="t", content="x", result_kind="hitl_sibling_skipped").is_placeholder
    assert ToolResultUpsertItem(call_id="c1", name="t", content="x", metadata={"placeholder": True}).is_placeholder

    # 模拟旧 4 参适配器挂载进 TurnRunner：不得因 AttributeError 掉入 append_messages 追加重复行
    legacy_backing = InMemoryToolResultPairingPort(ports.conversations)
    legacy = _LegacyFourArgPairing(legacy_backing)
    cid = "conv_legacy_4arg"
    await ports.conversations.append_messages(
        cid,
        [
            CanonicalMessage(
                id="a1",
                role="assistant",
                blocks=[ToolCallBlock(call_id="c_ok", name="read_op", arguments={})],
            ),
            CanonicalMessage(
                id="t1",
                role="tool",
                blocks=[ToolResultBlock(call_id="c_ok", name="read_op", content="old")],
                metadata={"placeholder": True},
            ),
        ],
    )
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _fake_turn(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = args
        on_persisted = kwargs["on_step_persisted"]
        msg = LlmMessage(
            role="tool",
            blocks=(LlmContentBlock(type="tool_result", call_id="c_ok", name="read_op", content="new-real"),),
            metadata={"result_kind": "executed"},
        )
        await on_persisted([msg], "tool_results")
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    app.run_turn = _fake_turn  # type: ignore[method-assign]
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=ports.conversations, pairing_port=legacy),
        config=TurnRunnerConfig(auto_compact_history=False),
    )
    assert runner._pairing_supports_batch is False
    out = await runner.run_turn(TurnLoadRequest(conversation_uid=cid, message="go", user_id="u1"))
    assert out.snapshot.status == "completed"
    assert legacy.single_calls == ["c_ok"]
    msgs = await ports.conversations.get_messages(cid)
    matched = [b.content for m in msgs for b in m.blocks if isinstance(b, ToolResultBlock) and b.call_id == "c_ok"]
    assert matched == ["new-real"]

    # 直接测 default_upsert_tool_results 兼容旧 4 参签名
    res = await default_upsert_tool_results(
        legacy,
        cid,
        [ToolResultUpsertItem(call_id="c_ok", name="read_op", content="v2", only_if_placeholder=True)],
    )
    assert res == [True]
    await ports.shutdown()


@pytest.mark.asyncio
async def test_three_phase_timeout_stray_task_and_coordinator_no_running_aclose() -> None:
    """P1-3：硬超时移交 stray_tasks、单次幂等 TURN_TIMEOUT 审计且 coordinator 不对运行中流调 aclose()。"""
    ports = InMemoryTurnPorts()
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))
    release = asyncio.Event()

    async def _shielded_hang(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="start"))
        try:
            await release.wait()
        except asyncio.CancelledError:
            # 模拟吞掉取消并继续挂起，触发硬超时移交 stray
            await release.wait()

    app.run_turn = _shielded_hang  # type: ignore[method-assign]
    runner = ports.make_runner(
        app,
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.05),
    )
    outcome = await runner.run_turn(
        TurnLoadRequest(conversation_uid="c_stray_rt", message="hi", user_id="u1", run_id="r_stray_rt"),
        timeout_seconds=0.05,
    )
    assert outcome.timed_out is True and outcome.cancelled is True
    assert len(runner._stray_tasks) >= 1
    turns = await ports.audits.list_turn_audits(user_id="u1", conversation_uid="c_stray_rt")
    assert len([t for t in turns if t.error_code == "TURN_TIMEOUT"]) == 1

    # Coordinator 场景：不得抛 RuntimeError: already running
    coord = ports.make_coordinator(
        app,
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.05),
    )
    _cid, rid = await coord.start_turn(
        conversation_uid="c_stray_coord",
        message="hi",
        user_id="u1",
        timeout_seconds=0.05,
    )
    frames = [f async for f in coord.stream_frames(rid)]
    assert any(f.event == "done" and getattr(f.payload, "reason_detail", None) == "TURN_TIMEOUT" for f in frames)
    coord_turns = await ports.audits.list_turn_audits(user_id="u1", conversation_uid="c_stray_coord")
    assert len([t for t in coord_turns if t.error_code == "TURN_TIMEOUT"]) == 1

    release.set()
    await asyncio.sleep(0.05)
    await coord.shutdown(grace_seconds=0.2)
    await runner.shutdown(grace_seconds=0.2)


class _ClusterLuaFakeRedis:
    """支持 hash-tag 与三个核心 Lua 脚本语义的内存 Redis 替身。"""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.scripts: dict[str, str] = {}
        self.evalsha_calls: list[tuple[str, int, tuple[Any, ...]]] = []

    def register_script(self, script: str) -> Any:
        return lambda keys=(), args=(): None

    async def script_load(self, script: str) -> str:
        sha = hashlib.sha1(script.encode()).hexdigest()
        self.scripts[sha] = script
        return sha

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        self.evalsha_calls.append((self.scripts[sha], numkeys, keys_and_args))
        script = self.scripts[sha]
        keys = keys_and_args[:numkeys]
        args = keys_and_args[numkeys:]
        if script == LUA_CLAIM_EXPLICIT_RUN_META:
            meta_key = str(keys[0])
            if meta_key in self.hashes:
                return 0
            mapping: dict[str, str] = {}
            for i in range(1, len(args), 2):
                mapping[str(args[i])] = str(args[i + 1])
            self.hashes[meta_key] = mapping
            return 1
        if script == LUA_PUBLISH_EVENT:
            meta_key, stream_key = str(keys[0]), str(keys[1])
            h = self.hashes.setdefault(meta_key, {"last_seq": "0"})
            seq = int(h.get("last_seq", "0")) + 1
            h["last_seq"] = str(seq)
            h["run_id"] = str(args[3])
            payload = f"{args[1]}{seq}{args[2]}"
            self.streams.setdefault(stream_key, []).append(
                (f"{seq}-0", {"event": str(args[0]), "seq": str(seq), "payload": payload})
            )
            return seq
        if script == LUA_RENEW_ACTIVE_RUN:
            if self.kv.get(str(keys[0])) == str(args[0]):
                return 1
            return 0
        # LUA_CLEAR_ACTIVE_RUN
        if self.kv.get(str(keys[0])) == str(args[0]):
            self.kv.pop(str(keys[0]), None)
            return 1
        return 0

    async def set(self, key: str, val: str, nx: bool = False, ex: int | None = None) -> bool:
        _ = ex
        if nx and key in self.kv:
            return False
        self.kv[key] = str(val)
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def delete(self, key: str) -> int:
        self.kv.pop(key, None)
        return 1 if self.hashes.pop(key, None) is not None else 0

    async def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    async def hget(self, key: str, field: str) -> str | None:
        return self.hashes.get(key, {}).get(field)

    async def hset(self, key: str, mapping: dict[str, str]) -> int:
        self.hashes.setdefault(key, {}).update(mapping)
        return len(mapping)

    async def expire(self, key: str, ttl: int) -> bool:
        _ = (key, ttl)
        return True

    async def xrange(self, key: str, min: str = "-", max: str = "+", count: int | None = None) -> list[Any]:
        _ = (min, max, count)
        return list(self.streams.get(key, []))

    def xadd(self, name: str, fields: dict[str, Any], **kwargs: Any) -> Any:
        _ = (name, fields, kwargs)
        raise AssertionError("应走 LUA_PUBLISH_EVENT")


@pytest.mark.asyncio
async def test_redis_hash_tag_and_explicit_run_id_cas() -> None:
    """P1-1/P1-6：验证 use_hash_tag 同槽键名、独立续期与显式 run_id Lua CAS 并发防覆盖。"""
    assert resolve_redis_key("p:", "meta", "r1", use_hash_tag=False) == "p:r1:meta"
    assert resolve_redis_key("p:", "meta", "r1", use_hash_tag=True) == "p:{r1}:meta"
    assert resolve_redis_key("p:", "events", "r1", use_hash_tag=True) == "p:{r1}:events"
    assert resolve_redis_key("p:", "cancel", "r1", use_hash_tag=True) == "p:{r1}:cancel"

    rds = _ClusterLuaFakeRedis()
    broker = RedisStreamBroker(
        RedisBrokerConnection(redis_client=rds),
        config=RedisBrokerConfig(use_hash_tag=True, key_prefix="ag:"),
    )
    gate = asyncio.Event()

    async def _run(_rid: str) -> AsyncIterator[SseEventFrame]:
        await gate.wait()
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    # 并发以同一显式 run_id 发起抢占：严格 1 成功 1 冲突（409）
    res = await asyncio.gather(
        broker.start_run(conversation_uid="c_cas_1", user_id="u1", runner_factory=_run, run_id="r_cas"),
        broker.start_run(conversation_uid="c_cas_2", user_id="u2", runner_factory=_run, run_id="r_cas"),
        return_exceptions=True,
    )
    assert sum(1 for x in res if x == "r_cas") == 1
    assert sum(1 for x in res if isinstance(x, RunConflictError)) == 1

    # 当会话活跃锁被占用时，显式 run_id 抢占失败必须回滚刚占用的 meta_key
    with pytest.raises(RunBusyError):
        await broker.start_run(conversation_uid="c_cas_1", user_id="u1", runner_factory=_run, run_id="r_busy_rb")
    assert "ag:{r_busy_rb}:meta" not in rds.hashes

    # 发布帧：LUA_PUBLISH_EVENT 仅 2 同槽键；LUA_RENEW_ACTIVE_RUN 单独 1 键校验属主
    await broker.publish(
        "r_cas",
        SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="a")),
    )
    pub_calls = [c for c in rds.evalsha_calls if c[0] == LUA_PUBLISH_EVENT]
    ren_calls = [c for c in rds.evalsha_calls if c[0] == LUA_RENEW_ACTIVE_RUN]
    assert len(pub_calls) == 1 and pub_calls[0][1] == 2
    assert "{r_cas}" in pub_calls[0][2][0] and "{r_cas}" in pub_calls[0][2][1]
    assert len(ren_calls) == 1 and ren_calls[0][1] == 1

    gate.set()
    await broker.shutdown()


@pytest.mark.asyncio
async def test_local_fs_artifact_store_lock_cleanup(tmp_path: Path) -> None:
    """P1-6：热路径 delete/purge_expired 不即时 unlink 锁文件，显式 gc_idle_locks 安全清理陈旧锁。"""
    import os

    store = LocalFsArtifactStore(tmp_path / "arts")
    locks_dir = tmp_path / "arts" / ".locks"

    r1 = await store.save("u1", "a.txt", "text/plain", b"hello", owner_id="o1")
    assert locks_dir.exists() and len(list(locks_dir.glob("*.lock"))) == 1
    assert await store.delete(r1.storage_key, expected_owner_id="o1") is True
    # 热路径删除后锁文件保留，杜绝 POSIX flock + unlink inode 替换竞态
    assert len(list(locks_dir.glob("*.lock"))) == 1
    # 未超宽限期不会被回收
    assert await store.gc_idle_locks(max_age_seconds=3600.0) == 0
    # 模拟锁文件陈旧并显式 GC 回收
    for lf in locks_dir.glob("*.lock"):
        old_ts = datetime.now(timezone.utc).timestamp() - 7200
        os.utime(lf, (old_ts, old_ts))
    assert await store.gc_idle_locks(max_age_seconds=3600.0) == 1
    assert list(locks_dir.glob("*.lock")) == []

    # purge_expired 后同样走显式 gc_idle_locks 回收
    await store.save("u2", "b.txt", "text/plain", b"ttl", owner_id="o1", ttl_seconds=1)
    removed = await store.purge_expired(now=datetime.now(timezone.utc) + timedelta(seconds=10))
    assert removed == 1
    assert await store.gc_idle_locks(max_age_seconds=0.0) == 1
    assert list(locks_dir.glob("*.lock")) == []


@pytest.mark.asyncio
async def test_p1_1_audit_cancel_reset_and_fallback_write() -> None:
    """P1-1：_flush_assistant 在 record_turn_audit 阻塞超时被取消后复位为 idle，外层兜底落盘 1 条 TURN_TIMEOUT。"""
    ports = InMemoryTurnPorts()
    calls: list[str] = []
    first_blocked = asyncio.Event()

    class _SlowThenOkAudit:
        async def record_turn_audit(self, record: Any) -> Any:
            calls.append(str(record.error_code or "OK"))
            if len(calls) == 1:
                first_blocked.set()
                await asyncio.sleep(5.0)
            return await ports.audits.record_turn_audit(record)

        async def record_tool_audit(self, record: Any) -> Any:
            return await ports.audits.record_tool_audit(record)

    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _fast_cancel_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="x"))
        await asyncio.sleep(5.0)

    app.run_turn = _fast_cancel_stream  # type: ignore[method-assign]
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=ports.conversations, audits=_SlowThenOkAudit()),
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.06),
    )
    out = await runner.run_turn(
        TurnLoadRequest(conversation_uid="c_aud_fb", message="hi", user_id="u1", run_id="r_aud_fb"),
        timeout_seconds=0.04,
    )
    assert first_blocked.is_set()
    assert out.timed_out is True and out.audit.error_code == "TURN_TIMEOUT"
    persisted = await ports.audits.list_turn_audits(user_id="u1", conversation_uid="c_aud_fb")
    assert len([t for t in persisted if t.error_code == "TURN_TIMEOUT"]) == 1
    await runner.shutdown(grace_seconds=0.1)


@pytest.mark.asyncio
async def test_p1_2_p1_3_external_cancel_prep_timeout_and_bounded_shutdown() -> None:
    """P1-2/P1-3/P2-2：外部取消、prepare_turn 双层超时、aclose 与 shutdown 均在有界时间收敛不挂死。"""
    ports = InMemoryTurnPorts()
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))
    release = asyncio.Event()

    async def _hang_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        try:
            await release.wait()
        except asyncio.CancelledError:
            await release.wait()
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    app.run_turn = _hang_stream  # type: ignore[method-assign]
    runner = ports.make_runner(
        app,
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.05),
    )
    task = asyncio.create_task(
        runner.run_turn(
            TurnLoadRequest(conversation_uid="c_ext", message="hi", user_id="u1"),
            timeout_seconds=5.0,
        )
    )
    await asyncio.sleep(0.03)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1.0)
    assert len(runner._stray_tasks) >= 1

    # Coordinator prepare_turn 双层超时
    from tidaltolabs.agent_runtime.errors import TurnTimeoutError

    class _SlowLoader:
        async def load_turn(self, request: TurnLoadRequest) -> Any:
            _ = request
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()

    coord_runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=ports.conversations, context_loader=_SlowLoader(), audits=ports.audits),
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.05),
    )
    from tidaltolabs.agent_runtime import InMemoryRunBroker, TurnLifecycleCoordinator

    coord = TurnLifecycleCoordinator(broker=InMemoryRunBroker(), runner=coord_runner)
    with pytest.raises(TurnTimeoutError):
        await asyncio.wait_for(
            coord.start_turn(conversation_uid="c_coord_prep", message="hi", user_id="u1", timeout_seconds=0.04),
            timeout=1.0,
        )
    # P2-2：shutdown 对仍卡住的 stray 任务绝不挂死
    await asyncio.wait_for(runner.shutdown(grace_seconds=0.1), timeout=1.5)
    await asyncio.wait_for(coord.shutdown(grace_seconds=0.1), timeout=1.5)
    release.set()


@pytest.mark.asyncio
async def test_coordinator_aclose_stray_still_records_timeout_audit() -> None:
    """二轮残留-1：remaining <= 0 且 stream.aclose() 期间审计被卡住强杀后，仍必须兜底补写 TURN_TIMEOUT 审计。"""
    ports = InMemoryTurnPorts()
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))
    release = asyncio.Event()
    audit_calls = 0

    class _BlockFirstAudit:
        async def record_turn_audit(self, record: Any) -> Any:
            nonlocal audit_calls
            audit_calls += 1
            if audit_calls == 1:
                await release.wait()
            return await ports.audits.record_turn_audit(record)

        async def record_tool_audit(self, record: Any) -> Any:
            return await ports.audits.record_tool_audit(record)

    async def _slow_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="ok"))
        await asyncio.sleep(0.05)

    app.run_turn = _slow_stream  # type: ignore[method-assign]
    from tidaltolabs.agent_runtime import InMemoryRunBroker, TurnLifecycleCoordinator

    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=ports.conversations, audits=_BlockFirstAudit()),
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.04),
    )
    coord = TurnLifecycleCoordinator(broker=InMemoryRunBroker(), runner=runner)
    _cid, rid = await coord.start_turn(
        conversation_uid="c_aclose_stray",
        message="hi",
        user_id="u1",
        timeout_seconds=0.02,
    )
    frames = [f async for f in coord.stream_frames(rid)]
    assert any(f.event == "done" and getattr(f.payload, "reason_detail", None) == "TURN_TIMEOUT" for f in frames)
    persisted = await ports.audits.list_turn_audits(user_id="u1", conversation_uid="c_aclose_stray")
    assert len([t for t in persisted if t.error_code == "TURN_TIMEOUT"]) == 1
    release.set()
    await coord.shutdown(grace_seconds=0.1)


@pytest.mark.asyncio
async def test_p1_4_multi_block_placeholder_protection_and_p1_5_eval_proxy() -> None:
    """P1-4：同消息多 tool_result 块混合占位不连坐真块；P1-5/P2-5：无 register_script 代理走 Lua 及输入校验。"""
    ports = InMemoryTurnPorts()
    cid = "conv_multi_blk_mem"
    await ports.conversations.append_messages(
        cid,
        [
            CanonicalMessage(
                id="m_mix",
                role="tool",
                blocks=[
                    ToolResultBlock(call_id="c_real", name="r", content="real-data"),
                    ToolResultBlock(call_id="c_ph1", name="p1", content="ph-1"),
                    ToolResultBlock(call_id="c_ph2", name="p2", content="ph-2"),
                ],
                metadata={
                    "placeholder": True,
                    "placeholderReason": "hitl_paused_sibling",
                    "placeholderCallIds": ["c_ph1", "c_ph2"],
                },
            )
        ],
    )
    # 真块 c_real 即使行级 placeholder=True 也不得被覆写
    await ports.pairing.upsert_tool_result(
        cid, call_id="c_real", name="r", content="bad-overwrite", only_if_placeholder=True
    )
    # 覆写 c_ph1 后，因 c_ph2 仍在 placeholderCallIds 中，行级 placeholder/placeholderReason 必须保留
    await ports.pairing.upsert_tool_result(
        cid, call_id="c_ph1", name="p1", content="real-1", only_if_placeholder=True
    )
    mid = (await ports.conversations.get_messages(cid))[0]
    assert mid.blocks[0].content == "real-data"  # type: ignore[union-attr]
    assert mid.blocks[1].content == "real-1"  # type: ignore[union-attr]
    assert mid.metadata.get("placeholder") is True
    assert mid.metadata.get("is_placeholder") is True
    assert mid.metadata.get("placeholderReason") == "hitl_paused_sibling"
    assert mid.metadata.get("placeholderCallIds") == ["c_ph2"]
    # 再覆写 c_ph2 后行级标志全部清除
    await ports.pairing.upsert_tool_result(
        cid, call_id="c_ph2", name="p2", content="real-2", only_if_placeholder=True
    )
    done = (await ports.conversations.get_messages(cid))[0]
    assert "placeholder" not in done.metadata
    assert "is_placeholder" not in done.metadata
    assert "placeholderReason" not in done.metadata
    assert "placeholderCallIds" not in done.metadata

    # P1-5 & P2-5：无 register_script 但实现 eval 的代理仍走原子 Lua；hash-tag 拒绝花括号；ttl>=1
    from tidaltolabs.agent_runtime.broker._redis_helpers import claim_explicit_run_meta, renew_active_run_lock

    with pytest.raises(ValueError, match="hash_tag"):
        resolve_redis_key("p:", "meta", "bad{id}", use_hash_tag=True)
    with pytest.raises(ValueError, match="stream_ttl"):
        await claim_explicit_run_meta(object(), "k", {"a": "1"}, 0)

    seen_scripts: list[str] = []

    class _EvalOnlyProxy:
        async def eval(self, script: str, numkeys: int, *args: Any) -> int:
            _ = (numkeys, args)
            seen_scripts.append(script)
            return 1

    proxy = _EvalOnlyProxy()
    assert await claim_explicit_run_meta(proxy, "m", {"run_id": "r1"}, 60) is True
    assert await renew_active_run_lock(proxy, "a", "r1", 60) is True
    assert seen_scripts == [LUA_CLAIM_EXPLICIT_RUN_META, LUA_RENEW_ACTIVE_RUN]
    await ports.shutdown()


@pytest.mark.asyncio
async def test_in_memory_object_storage_and_turn_ports_helpers(tmp_path: Path) -> None:
    """验证新增官方测试双打 InMemoryObjectStorageBackend / InMemoryTurnPorts。"""
    backend = InMemoryObjectStorageBackend()
    src = tmp_path / "sample.bin"
    src.write_bytes(b"0123456789")
    assert await backend.put_file("k/1", src, content_type="application/octet-stream") == 10
    assert backend.has_object("k/1") is True
    stream = await backend.open_stream("k/1", chunk_size=4)
    chunks = [c async for c in stream]
    assert b"".join(chunks) == b"0123456789"
    assert await backend.delete_object("k/1") is True
    assert await backend.delete_object("k/1") is False

    ports = InMemoryTurnPorts()
    assert isinstance(ports.empty_reply_fallback, InMemoryEmptyReplyFallbackPort)
    ports.reset()
    await ports.shutdown()


@pytest.mark.asyncio
async def test_r06_p1_1_partial_batch_upsert_does_not_duplicate_succeeded_item() -> None:
    """R06 P1-1：单批 [item0, item1] 中 item0 成功、item1 抛异常时，仅 item1 补追加 append_messages。"""
    from tidaltolabs.agent_runtime.runner.session import RunnerExecutionSession

    item0 = ToolResultUpsertItem(call_id="c0", name="ok_tool", content="r0", is_error=False)
    item1 = ToolResultUpsertItem(call_id="c1", name="bad_tool", content="r1", is_error=False)
    upserted: list[str] = []

    class _PartialFailPairing:
        async def repair_paused_siblings(
            self,
            conversation_uid: str,
            *,
            paused_call_id: str | None = None,
            placeholder_content: str = "",
        ) -> int:
            _ = (conversation_uid, paused_call_id, placeholder_content)
            return 0

        async def upsert_tool_result(
            self,
            conversation_uid: str,
            *,
            call_id: str,
            name: str,
            content: str,
            is_error: bool = False,
        ) -> bool:
            _ = (conversation_uid, name, content, is_error)
            if call_id == "c1":
                raise RuntimeError("transient db error on c1")
            upserted.append(call_id)
            return True

    outcomes = await default_upsert_tool_results(_PartialFailPairing(), "conv_p11", [item0, item1])
    assert outcomes == [True, False]
    assert upserted == ["c0"]

    appended: list[CanonicalMessage] = []

    class _RecordHistory:
        async def get_recent_messages(
            self,
            conversation_uid: str,
            *,
            limit: int = 40,
            before_seq: int | None = None,
            user_id: str | int | None = None,
        ) -> list[CanonicalMessage]:
            _ = (conversation_uid, limit, before_seq, user_id)
            return []

        async def append_messages(
            self,
            conversation_uid: str,
            messages: list[CanonicalMessage],
            *,
            user_id: str | int | None = None,
        ) -> int:
            _ = (conversation_uid, user_id)
            appended.extend(messages)
            return len(appended)

    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))
    upserted.clear()
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=_RecordHistory(), pairing_port=_PartialFailPairing()),
        config=TurnRunnerConfig(auto_compact_history=False, persist_intermediate_steps=True),
    )
    from tidaltolabs.agent_core import TurnInput

    from tidaltolabs.agent_runtime.runner.config import SessionIdentity, SessionRunOptions

    sess = RunnerExecutionSession(
        runner=runner,
        identity=SessionIdentity(
            run_id="r_p11",
            conversation_uid="conv_p11",
            user_id="u1",
            username="u1",
            mode="default",
            principal=None,
        ),
        options=SessionRunOptions(turn_input=TurnInput(message="hi", mode="default")),
    )
    msg = LlmMessage(
        role="tool",
        blocks=(
            LlmContentBlock(type="tool_result", call_id="c0", name="ok_tool", content="r0", is_error=False),
            LlmContentBlock(type="tool_result", call_id="c1", name="bad_tool", content="r1", is_error=False),
        ),
    )
    await sess._combined_on_step_persisted([msg], "tool_results")
    assert upserted == ["c0"]
    assert len(appended) == 1
    appended_ids = [b.call_id for b in appended[0].blocks if isinstance(b, ToolResultBlock)]
    assert appended_ids == ["c1"]


@pytest.mark.asyncio
async def test_r06_p1_2_publish_frame_eval_only_proxy_uses_lua() -> None:
    """R06 P1-2：无 register_script 但实现 eval 的代理在 publish_frame_to_redis 中走真 Lua。"""
    from tidaltolabs.agent_runtime.broker.redis_codec import publish_frame_to_redis
    from tidaltolabs.agent_runtime.broker.redis_lua import WeakClientCache

    calls: list[tuple[str, int, tuple[Any, ...]]] = []

    class _EvalOnlyProxy:
        async def eval(self, script: str, numkeys: int, *args: Any) -> int:
            calls.append((script, numkeys, args))
            return 7 if "HINCRBY" in script else 1

    frame = SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="hi"))
    seq = await publish_frame_to_redis(
        _EvalOnlyProxy(),
        meta_key="p:{r1}:meta",
        stream_key="p:{r1}:events",
        active_key="p:active:c1",
        run_id="r1",
        frame=frame,
        now_iso="2026-12-20T00:00:00+00:00",
        stream_ttl=60,
        active_ttl=30,
        stream_maxlen=100,
        xadd_kwargs_cache=WeakClientCache(),
    )
    assert seq == 7
    assert [c[0] for c in calls] == [LUA_PUBLISH_EVENT, LUA_RENEW_ACTIVE_RUN]
    assert calls[0][1] == 2
    assert calls[1][1] == 1


@pytest.mark.asyncio
async def test_r06_p1_3_grace_period_external_cancel_tracks_stray_without_dup_callback() -> None:
    """R06 P1-3 & P2-5：超时阶段 2 宽限等待叠加外部取消时任务进入 _stray_tasks 且不重复挂 callback。"""
    from tidaltolabs.agent_runtime import InMemoryRunBroker, TurnLifecycleCoordinator

    ports = InMemoryTurnPorts()
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))
    release = asyncio.Event()
    entered_cancel = asyncio.Event()

    async def _stubborn_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="x"))
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                entered_cancel.set()

    app.run_turn = _stubborn_stream  # type: ignore[method-assign]
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=ports.conversations, audits=ports.audits),
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=5.0),
    )

    outer = asyncio.create_task(
        runner.run_turn(
            TurnLoadRequest(conversation_uid="c_p13_run", message="hi", user_id="u1"),
            timeout_seconds=0.03,
        )
    )
    await asyncio.wait_for(entered_cancel.wait(), timeout=1.0)
    outer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await outer
    assert len(runner._stray_tasks) >= 1
    stray_task = next(iter(runner._stray_tasks))
    runner._track_stray_task(stray_task, label="dup_check")
    runner._track_stray_task(stray_task, label="dup_check_2")
    assert len(runner._stray_tasks) == 1
    release.set()
    await asyncio.wait_for(runner.shutdown(grace_seconds=0.2), timeout=1.0)

    # 同步验证 coordinator.py 阶段 2 宽限等待叠加外部取消登记 stray
    release_c = asyncio.Event()
    entered_cancel_c = asyncio.Event()

    async def _stubborn_coord_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="y"))
        while not release_c.is_set():
            try:
                await release_c.wait()
            except asyncio.CancelledError:
                entered_cancel_c.set()

    app2 = AgentRuntimeApp(llm=None)
    app2.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))
    app2.run_turn = _stubborn_coord_stream  # type: ignore[method-assign]
    runner2 = TurnRunner(
        app=app2,
        ports=TurnPorts(history=ports.conversations, audits=ports.audits),
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=5.0),
    )
    mem_broker = InMemoryRunBroker()
    coord = TurnLifecycleCoordinator(broker=mem_broker, runner=runner2)
    _cid, rid = await coord.start_turn(
        conversation_uid="c_p13_coord", message="hi", user_id="u1", timeout_seconds=0.03
    )
    await asyncio.wait_for(entered_cancel_c.wait(), timeout=1.0)
    broker_task = mem_broker._runs[rid].task
    assert broker_task is not None
    broker_task.cancel()
    await asyncio.gather(broker_task, return_exceptions=True)
    assert len(runner2._stray_tasks) >= 1
    release_c.set()
    await asyncio.wait_for(coord.shutdown(grace_seconds=0.2), timeout=1.0)


def test_r06_p2_1_extract_tool_result_meta_mapping_and_scoped_ids() -> None:
    """R06 P2-1：支持 MappingProxyType 且 placeholderCallIds 不广播给真实兄弟块。"""
    from tidaltolabs.agent_runtime.runner.session import RunnerExecutionSession

    lm = LlmMessage(
        role="tool",
        blocks=(
            LlmContentBlock(type="tool_result", call_id="real_1", name="r", content="ok", is_error=False),
            LlmContentBlock(type="tool_result", call_id="ph_1", name="p", content="paused", is_error=False),
        ),
        metadata=MappingProxyType(  # type: ignore[arg-type]
            {
                "placeholder": True,
                "placeholderReason": "hitl_paused_sibling",
                "placeholderCallIds": ["ph_1"],
                "result_kind": "hitl_sibling_skipped",
            }
        ),
    )
    rk_real, only_real, reason_real, meta_real = RunnerExecutionSession._extract_tool_result_meta(
        lm, lm.blocks[0], is_hitl_resume=False
    )
    assert rk_real == "executed"
    assert only_real is False
    assert reason_real is None
    assert meta_real == {}

    rk_ph, only_ph, reason_ph, meta_ph = RunnerExecutionSession._extract_tool_result_meta(
        lm, lm.blocks[1], is_hitl_resume=True
    )
    assert rk_ph == "hitl_sibling_skipped"
    assert only_ph is True
    assert reason_ph == "hitl_paused_sibling"
    assert meta_ph == {
        "placeholder": True,
        "is_placeholder": True,
        "result_kind": "hitl_sibling_skipped",
        "placeholderReason": "hitl_paused_sibling",
    }


@pytest.mark.asyncio
async def test_r06_p2_2_soft_timeout_without_audits_preserves_outcome() -> None:
    """R06 P2-2：audits=None 且软超时协作退出时保留已产出的 final_text 与 timed_out 标记。"""
    from tidaltolabs.agent_protocol import PhaseChangedPayload, StepEndPayload

    ports = InMemoryTurnPorts()
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys", model_slots={"main": "chat.main"}))

    async def _coop_stream(*args: Any, **kwargs: Any) -> AsyncIterator[SseEventFrame]:
        _ = (args, kwargs)
        yield SseEventFrame(
            event="phase_changed",
            seq=1,
            payload=PhaseChangedPayload(seq=1, from_phase="ingress", to_phase="route"),
        )
        yield SseEventFrame(event="content_delta", seq=2, payload=ContentDeltaPayload(seq=2, delta="partial-answer"))
        yield SseEventFrame(
            event="step_end",
            seq=3,
            payload=StepEndPayload(seq=3, step_id="s0", status="ok", latency_ms=1),
        )
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            yield SseEventFrame(
                event="done",
                seq=4,
                payload=DonePayload(seq=4, finish_reason="cancelled", usage={"inputTokens": 12}),
            )

    app.run_turn = _coop_stream  # type: ignore[method-assign]
    runner = TurnRunner(
        app=app,
        ports=TurnPorts(history=ports.conversations, audits=None),
        config=TurnRunnerConfig(auto_compact_history=False, timeout_grace_seconds=0.5),
    )
    outcome = await runner.run_turn(
        TurnLoadRequest(conversation_uid="c_p22", message="hi", user_id="u1"),
        timeout_seconds=0.05,
    )
    assert outcome.timed_out is True
    assert outcome.final_text == "partial-answer"
    assert len(outcome.snapshot.steps) == 1
    assert outcome.snapshot.usage.get("inputTokens") == 12
    assert len(outcome.snapshot.transitions) >= 1
    await ports.shutdown()


@pytest.mark.asyncio
async def test_rc2_p1_1_dual_placeholder_metadata_and_agent_core_interop() -> None:
    """rc.2 P1-1：双写/双认/双清 placeholder 与 is_placeholder，并与 agent-core 判定函数互通。"""
    from tidaltolabs.agent_core.context import is_placeholder_tool_message

    from tidaltolabs.agent_runtime.runner.session import RunnerExecutionSession

    assert ToolResultUpsertItem(
        call_id="c1", name="t", content="x", metadata={"is_placeholder": True}
    ).is_placeholder is True

    ports = InMemoryTurnPorts()
    cid = "conv_rc2_dual"
    await ports.conversations.append_messages(
        cid,
        [
            CanonicalMessage(
                id="asst_rc2",
                role="assistant",
                blocks=[
                    ToolCallBlock(call_id="p_rc2", name="danger", arguments={}),
                    ToolCallBlock(call_id="s_rc2", name="read", arguments={}),
                ],
            )
        ],
    )
    assert await ports.pairing.repair_paused_siblings(cid, paused_call_id="p_rc2") == 1
    ph_msg = next(m for m in await ports.conversations.get_messages(cid) if m.role == "tool")
    assert ph_msg.metadata["placeholder"] is True
    assert ph_msg.metadata["is_placeholder"] is True
    assert ph_msg.metadata["result_kind"] == "hitl_sibling_skipped"
    ph_lm = LlmMessage(
        role="tool",
        blocks=(LlmContentBlock(type="tool_result", call_id="s_rc2", name="read", content="ph"),),
        metadata=dict(ph_msg.metadata),
    )
    assert is_placeholder_tool_message(ph_lm) is True

    # 覆写真结果后两个布尔键均清除，且 agent-core 判定为 False
    assert (
        await ports.pairing.upsert_tool_result(
            cid, call_id="s_rc2", name="read", content="real-answer", only_if_placeholder=True
        )
        is True
    )
    real_msg = next(m for m in await ports.conversations.get_messages(cid) if m.role == "tool")
    assert "placeholder" not in real_msg.metadata
    assert "is_placeholder" not in real_msg.metadata
    assert real_msg.metadata.get("result_kind") == "executed"
    real_lm = LlmMessage(
        role="tool",
        blocks=(LlmContentBlock(type="tool_result", call_id="s_rc2", name="read", content="real-answer"),),
        metadata=dict(real_msg.metadata),
    )
    assert is_placeholder_tool_message(real_lm) is False

    # upsert_tool_result 写入占位态时也双写两键与 result_kind
    await ports.pairing.upsert_tool_result(
        cid,
        call_id="s_rc2",
        name="read",
        content="cancelled-ph",
        result_kind="cancelled",
        metadata={"is_placeholder": True},
    )
    ph2_msg = next(m for m in await ports.conversations.get_messages(cid) if m.role == "tool")
    assert ph2_msg.metadata["placeholder"] is True
    assert ph2_msg.metadata["is_placeholder"] is True
    assert ph2_msg.metadata["result_kind"] == "cancelled"
    ph2_lm = LlmMessage(
        role="tool",
        blocks=(LlmContentBlock(type="tool_result", call_id="s_rc2", name="read", content="cancelled-ph"),),
        metadata=dict(ph2_msg.metadata),
    )
    assert is_placeholder_tool_message(ph2_lm) is True

    # 仅带 {"is_placeholder": True} 的旧/跨包消息也必须允许被 only_if_placeholder=True 覆写
    cid_only = "conv_rc2_only_is_ph"
    await ports.conversations.append_messages(
        cid_only,
        [
            CanonicalMessage(
                id="m_is_ph",
                role="tool",
                blocks=[ToolResultBlock(call_id="only_1", name="r", content="old-ph")],
                metadata={"is_placeholder": True},
            )
        ],
    )
    assert (
        await ports.pairing.upsert_tool_result(
            cid_only, call_id="only_1", name="r", content="new-real", only_if_placeholder=True
        )
        is True
    )
    after_only = (await ports.conversations.get_messages(cid_only))[0]
    assert after_only.blocks[0].content == "new-real"  # type: ignore[union-attr]
    assert "placeholder" not in after_only.metadata
    assert "is_placeholder" not in after_only.metadata

    # _extract_tool_result_meta 识别 is_placeholder 且多块 placeholderCallIds 不连坐真实块
    mixed_lm = LlmMessage(
        role="tool",
        blocks=(
            LlmContentBlock(type="tool_result", call_id="keep_real", name="r", content="ok"),
            LlmContentBlock(type="tool_result", call_id="ph_x", name="p", content="wait"),
        ),
        metadata={"is_placeholder": True, "placeholderCallIds": ["ph_x"]},
    )
    rk_r, _, _, meta_r = RunnerExecutionSession._extract_tool_result_meta(
        mixed_lm, mixed_lm.blocks[0], is_hitl_resume=False
    )
    assert rk_r == "executed" and meta_r == {}
    rk_p, _, _, meta_p = RunnerExecutionSession._extract_tool_result_meta(
        mixed_lm, mixed_lm.blocks[1], is_hitl_resume=False
    )
    assert rk_p == "executed"
    assert meta_p == {"placeholder": True, "is_placeholder": True, "result_kind": "executed"}
    await ports.shutdown()


@pytest.mark.asyncio
async def test_rc2_p1_2_default_check_placeholder_protection_false_and_legacy_compat() -> None:
    """rc.2 P1-2：1.1.0 风格未实现 only_if_placeholder 的适配器默认通过，显式开启严检抛 AssertionError。"""
    from tidaltolabs.agent_runtime import testing as rt_testing

    class _Legacy110Pairing:
        def __init__(self) -> None:
            self._msgs: dict[str, list[CanonicalMessage]] = {}

        async def get_recent_messages(
            self,
            conversation_uid: str,
            *,
            limit: int = 40,
            before_seq: int | None = None,
            user_id: str | int | None = None,
        ) -> list[CanonicalMessage]:
            _ = (before_seq, user_id)
            return list(self._msgs.get(conversation_uid, []))[-limit:]

        async def append_messages(
            self,
            conversation_uid: str,
            messages: list[CanonicalMessage],
            *,
            user_id: str | int | None = None,
        ) -> int:
            _ = user_id
            buf = self._msgs.setdefault(conversation_uid, [])
            buf.extend(messages)
            return len(buf)

        async def repair_paused_siblings(
            self,
            conversation_uid: str,
            *,
            paused_call_id: str | None = None,
            placeholder_content: str = "",
        ) -> int:
            msgs = self._msgs.get(conversation_uid, [])
            asst = next(m for m in reversed(msgs) if m.role == "assistant")
            missing = [
                b for b in asst.blocks if isinstance(b, ToolCallBlock) and b.call_id != paused_call_id
            ]
            for call in missing:
                msgs.append(
                    CanonicalMessage(
                        id=f"ph_{call.call_id}",
                        role="tool",
                        blocks=[ToolResultBlock(call_id=call.call_id, name=call.name, content=placeholder_content)],
                    )
                )
            return len(missing)

        async def upsert_tool_result(
            self,
            conversation_uid: str,
            *,
            call_id: str,
            name: str,
            content: str,
            is_error: bool = False,
        ) -> bool:
            msgs = self._msgs.get(conversation_uid, [])
            for idx, m in enumerate(msgs):
                if m.role == "tool" and any(isinstance(b, ToolResultBlock) and b.call_id == call_id for b in m.blocks):
                    msgs[idx] = m.model_copy(
                        update={
                            "blocks": [
                                ToolResultBlock(call_id=call_id, name=name, content=content, is_error=is_error)
                            ]
                        }
                    )
                    return True
            return False

    legacy = _Legacy110Pairing()
    # 默认 check_placeholder_protection=False：1.1.0 旧适配器直接升级零红灯
    await verify_tool_result_pairing_contract(legacy, legacy)
    await rt_testing.assert_tool_result_pairing_port_contract(legacy, legacy)

    # 显式开启严检：因未实现 only_if_placeholder 覆写了已执行真结果，按预期抛 AssertionError
    with pytest.raises(AssertionError, match="only_if_placeholder"):
        await verify_tool_result_pairing_contract(legacy, legacy, check_placeholder_protection=True)


def test_rc2_p2_3_testing_exports_in_memory_conversation_store() -> None:
    """rc.2 P2-3：testing 模块重导出 InMemoryConversationStore 并包含在 __all__ 中。"""
    from tidaltolabs.agent_runtime import InMemoryConversationStore as RootStore
    from tidaltolabs.agent_runtime import testing as rt_testing
    from tidaltolabs.agent_runtime.testing import InMemoryConversationStore as TestingStore

    assert TestingStore is RootStore
    assert "InMemoryConversationStore" in rt_testing.__all__
