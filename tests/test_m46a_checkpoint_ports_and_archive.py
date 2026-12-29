"""M46a 测试：无表 Checkpoint/Evolve 窄端口、租约缓存、Pin-on-Ingress 与防 TarSlip 归档器。"""

from __future__ import annotations

import asyncio
import gzip
import io
import json
import os
import subprocess
import sys
import tarfile
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from tidaltolabs.agent_core import (
    HitlResolution,
    ModeSpec,
    TurnInput,
)
from tidaltolabs.agent_protocol import (
    CanonicalMessage,
    DonePayload,
    TextBlock,
    TurnSnapshot,
)

from tidaltolabs.agent_runtime import (
    BUILTIN_FALLBACK_CHECKPOINT_ID,
    BUILTIN_FALLBACK_SHA256,
    CanaryRoutingRule,
    CheckpointAccessError,
    CheckpointArchiveError,
    CheckpointArchiver,
    CheckpointConflictError,
    CheckpointIntegrityError,
    CheckpointLeaseCache,
    CheckpointNotFoundError,
    CheckpointRecord,
    ConversationAccessError,
    DefaultCheckpointResolver,
    EventToFrameMapper,
    EvolveRunRecord,
    InMemoryAuditStore,
    InMemoryCheckpointStore,
    InMemoryConversationStore,
    InMemoryEvolveRunStore,
    InMemoryRunBroker,
    RuntimeRoutingPolicy,
    StaticDirectoryCheckpointStore,
    TurnLifecycleCoordinator,
    TurnLoadRequest,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
    compute_bundle_sha256,
    validate_checkpoint_id,
    validate_runtime_key,
)
from tidaltolabs.agent_runtime.testing import (
    verify_checkpoint_store_contract,
    verify_evolve_run_store_contract,
)


class _ScriptedApp:
    """可控异步流式测试 App，用于验证并发热切、取消与 HITL 暂停恢复 Pin-on-Ingress。"""

    def __init__(self, script_fn: Any) -> None:
        self._script_fn = script_fn
        self.registry = _NoopRegistry()
        self.prompt_catalog = None
        self.llm = None
        self._modes = {
            "default": ModeSpec(
                name="default",
                description="默认测试模式",
                system_prompt="sys",
            )
        }

    def get_mode(self, mode: str) -> ModeSpec:
        return self._modes[mode]

    def list_modes(self) -> dict[str, ModeSpec]:
        return dict(self._modes)

    def list_capabilities(self) -> dict[str, Any]:
        return {}

    async def run_turn(
        self,
        turn_input: TurnInput,
        *,
        user_id: str | int,
        username: str = "anonymous",
        principal: Any = None,
        conversation_uid: str = "",
        run_id: str = "",
        is_cancelled: Any = None,
        before_step: Any = None,
        on_step_persisted: Any = None,
        on_context_created: Any = None,
        **_: Any,
    ) -> AsyncIterator[Any]:
        ctx = _DummyContext(
            run_id=run_id,
            conversation_uid=conversation_uid,
            user_id=user_id,
            mode=turn_input.mode,
        )
        if on_context_created is not None:
            res = on_context_created(ctx)
            if asyncio.iscoroutine(res):
                await res
        async for frame in self._script_fn(turn_input, conversation_uid, run_id, ctx):
            yield frame


class _DummyContext:
    def __init__(self, *, run_id: str, conversation_uid: str, user_id: str | int, mode: str) -> None:
        self.run_id = run_id
        self.conversation_uid = conversation_uid
        self.user_id = user_id
        self.mode = mode
        self.system_prefix_override: str | None = None
        self.metadata: dict[str, Any] = {}


class _NoopRegistry:
    def add_audit_listener(self, listener: Any, *, key: str) -> None:
        pass

    def remove_audit_listener(self, *, key: str) -> None:
        pass


def _make_sample_archive_source(base: Path) -> Path:
    src = base / "ckpt_src"
    (src / "surface").mkdir(parents=True)
    (src / "patches").mkdir(parents=True)
    (src / "manifest.json").write_text(
        json.dumps(
            {
                "runtimeKey": "demo-rt",
                "checkpointId": "ckpt_001",
                "appVersion": "1.3.0",
                "appBaseCommit": "abc123",
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    (src / "surface" / "prompt.md").write_text("你是一个严谨的助手。", encoding="utf-8")
    (src / "patches" / "fix.patch").write_text("--- a/x\n+++ b/x\n@@ -1 +1 @@\n-old\n+new\n", encoding="utf-8")
    (src / "eval_report.json").write_text(
        json.dumps({"diagScore": 0.95, "regressionScore": 1.0, "holdoutScore": 0.91}),
        encoding="utf-8",
    )
    (src / "EVIDENCE.md").write_text("# 因果证据\n\n通过全部三集门禁。\n", encoding="utf-8")
    return src


def _write_custom_tar_gz(path: Path, entries: list[tuple[tarfile.TarInfo, bytes | None]]) -> None:
    with tarfile.open(path, mode="w:gz") as tf:
        for info, payload in entries:
            if payload is not None:
                info.size = len(payload)
                tf.addfile(info, io.BytesIO(payload))
            else:
                tf.addfile(info)


async def test_store_contracts_in_memory() -> None:
    """InMemoryCheckpointStore 与 InMemoryEvolveRunStore 必须通过契约自检套件。"""
    await verify_checkpoint_store_contract(InMemoryCheckpointStore())
    await verify_evolve_run_store_contract(InMemoryEvolveRunStore())


def test_checkpoint_record_canonical_hash_and_validation() -> None:
    """规范化 SHA-256 必须与键序无关，并拦截篡改与路径穿越标识符。"""
    sha1 = compute_bundle_sha256({"b": 2, "a": {"y": 1, "x": 0}})
    sha2 = compute_bundle_sha256({"a": {"x": 0, "y": 1}, "b": 2})
    assert sha1 == sha2

    rec = CheckpointRecord(
        runtime_key="demo-rt",
        checkpoint_id="ckpt_v1",
        bundle={"b": 2, "a": {"y": 1, "x": 0}},
    )
    assert rec.content_sha256 == sha1

    with pytest.raises(ValueError, match="摘要不一致"):
        CheckpointRecord(
            runtime_key="demo-rt",
            checkpoint_id="ckpt_v1",
            content_sha256="0" * 64,
            bundle={"a": 1},
        )

    for bad_id in ("", " ", "../evil", "a/b", "a\\b", "bad\x00id", ".hidden"):
        with pytest.raises(ValueError):
            validate_checkpoint_id(bad_id)
    with pytest.raises(ValueError):
        validate_runtime_key("../rt")

    with pytest.raises(ValueError, match="NaN"):
        compute_bundle_sha256({"x": float("nan")})


async def test_static_directory_checkpoint_store(tmp_path: Path) -> None:
    """StaticDirectoryCheckpointStore 支持只读加载、默认路由与防符号链接逃逸。"""
    rt_dir = tmp_path / "demo-rt"
    c1 = rt_dir / "ckpt_1"
    (c1 / "surface").mkdir(parents=True)
    (c1 / "manifest.json").write_text(
        json.dumps({"appVersion": "1.3.0", "status": "active"}),
        encoding="utf-8",
    )
    (c1 / "surface" / "sys.md").write_text("系统提示词 v1", encoding="utf-8")
    (rt_dir / "routing.json").write_text(
        json.dumps({"activeCheckpointId": "ckpt_1"}),
        encoding="utf-8",
    )

    store = StaticDirectoryCheckpointStore(tmp_path)
    listed = await store.list_checkpoints("demo-rt")
    assert len(listed) == 1
    assert listed[0].checkpoint_id == "ckpt_1"
    assert listed[0].bundle["system_prompts"]["sys.md"] == "系统提示词 v1"

    policy = await store.get_routing("demo-rt")
    assert policy is not None and policy.active_checkpoint_id == "ckpt_1"

    # 只读存储拒绝写入与切换
    with pytest.raises(CheckpointAccessError):
        await store.put(listed[0])
    with pytest.raises(CheckpointAccessError):
        await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_1"))
    with pytest.raises(CheckpointAccessError):
        await store.update_review("demo-rt", "ckpt_1", status="rejected")

    # 符号链接资产拒绝加载
    outside = tmp_path / "secret.md"
    outside.write_text("SECRET", encoding="utf-8")
    (c1 / "surface" / "escape.md").symlink_to(outside)
    with pytest.raises(CheckpointAccessError, match="符号链接"):
        await store.get("demo-rt", "ckpt_1")


async def test_lease_cache_hot_swap_and_cancelled_error() -> None:
    """CheckpointLeaseCache 在热切/淘汰与 CancelledError 下必须保持在途隔离并严格归还租约。"""
    cache: CheckpointLeaseCache[str] = CheckpointLeaseCache(max_entries=2)
    cache.put_or_replace("k1", "v1")

    entered = asyncio.Event()
    release_gate = asyncio.Event()
    seen_value: list[str] = []

    async def _worker() -> None:
        async with cache.async_lease("k1") as val:
            seen_value.append(val)
            entered.set()
            await release_gate.wait()

    task = asyncio.create_task(_worker())
    await entered.wait()
    assert cache.active_leases("k1") == 1

    # 热切 k1 并挤满 LRU，原 v1 必须平滑退役而非丢失
    cache.put_or_replace("k1", "v2")
    cache.put_or_replace("k2", "x2")
    cache.put_or_replace("k3", "x3")
    assert cache.retired_count == 1
    assert cache.active_leases("k1") == 1
    assert seen_value == ["v1"]

    # 取消任务（触发 CancelledError），租约必须归零且退役条目立即释放
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cache.total_leases == 0
    assert cache.retired_count == 0


async def test_resolver_auth_canary_and_fallback() -> None:
    """DefaultCheckpointResolver：非超管显式覆盖必 403、超管放行、灰度命中与故障回落。"""
    store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(runtime_key="rt", checkpoint_id="c1", status="active", bundle={"v": 1})
    c2 = CheckpointRecord(runtime_key="rt", checkpoint_id="c2", status="canary", bundle={"v": 2})
    await store.put(c1)
    await store.put(c2)
    await store.set_routing(
        RuntimeRoutingPolicy(
            runtime_key="rt",
            active_checkpoint_id="c1",
            canary_rules=[CanaryRoutingRule.model_validate({"checkpointId": "c2", "userIds": ["vip"]})],
        )
    )
    resolver = DefaultCheckpointResolver(store)

    normal_user = {"user_id": "u1", "principal": {"role": "user"}}
    admin_user = {"user_id": "admin1", "principal": {"role": "superadmin"}}
    vip_user = {"user_id": "vip", "principal": {"role": "user"}}

    # 普通用户传 explicit_id 必须抛 403 CheckpointAccessError
    with pytest.raises(CheckpointAccessError) as exc_info:
        await resolver.resolve("rt", normal_user, explicit_id="c2")
    assert exc_info.value.status_code == 403

    # 超管显式指定 c2 成功
    exp = await resolver.resolve("rt", admin_user, explicit_id="c2")
    assert exp.checkpoint_id == "c2" and exp.source == "explicit"

    # 超管指定不存在版本抛 404
    with pytest.raises(CheckpointNotFoundError):
        await resolver.resolve("rt", admin_user, explicit_id="missing")

    # 灰度用户命中 c2，普通用户命中 active c1
    vip_ref = await resolver.resolve("rt", vip_user)
    norm_ref = await resolver.resolve("rt", normal_user)
    assert vip_ref.checkpoint_id == "c2" and vip_ref.source == "canary"
    assert norm_ref.checkpoint_id == "c1" and norm_ref.source == "active"

    # 存储故障自动回落 builtin_fallback
    class _BrokenStore(InMemoryCheckpointStore):
        async def get_routing(self, runtime_key: str, *, tenant_scope: str = "global") -> RuntimeRoutingPolicy | None:
            raise RuntimeError("db down")

    broken_resolver = DefaultCheckpointResolver(_BrokenStore())
    fb = await broken_resolver.resolve("rt", normal_user)
    assert fb.is_fallback is True
    assert fb.checkpoint_id == BUILTIN_FALLBACK_CHECKPOINT_ID
    assert fb.checkpoint_sha == BUILTIN_FALLBACK_SHA256


async def test_pin_on_ingress_disabled_keeps_v12_behavior() -> None:
    """未配置 checkpoint_resolver 时，RunMeta/TurnSnapshot/done.telemetry 零新增溯源字段。"""

    async def _script(turn_input: TurnInput, conv_uid: str, run_id: str, ctx: Any) -> AsyncIterator[Any]:
        mapper = EventToFrameMapper(run_id)
        yield mapper.run_started(conversation_uid=conv_uid, mode=turn_input.mode)
        yield mapper.content_delta("你好")
        yield mapper.done(finish_reason="stop", telemetry={"modelSlot": "chat.main"})

    broker = InMemoryRunBroker()
    conv = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    coord = TurnLifecycleCoordinator(
        broker=broker,
        app=_ScriptedApp(_script),  # type: ignore[arg-type]
        ports=TurnPorts(history=conv, audits=audits),
    )
    _, run_id = await coord.start_turn(conversation_uid="c_v12", message="hi", user_id="u1")
    frames = [f async for f in coord.stream_frames(run_id)]
    meta = await coord.get_run_meta(run_id)
    assert meta is not None
    assert "checkpointId" not in meta.metadata
    done_frame = [f for f in frames if f.event == "done"][-1]
    assert isinstance(done_frame.payload, DonePayload)
    assert "checkpointId" not in (done_frame.payload.telemetry or {})


async def test_pin_on_ingress_hot_swap_and_hitl_resume() -> None:
    """并发热切期间在途 Turn 与 HITL 恢复必须 100% 锁定原 checkpoint_id + sha，且取消时租约归零。"""
    store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="ckpt_v1", status="active", bundle={"v": 1})
    c2 = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="ckpt_v2", status="active", bundle={"v": 2})
    await store.put(c1)
    await store.put(c2)
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_v1"))
    resolver = DefaultCheckpointResolver(store)

    in_flight_started = asyncio.Event()
    allow_finish = asyncio.Event()

    async def _script(turn_input: TurnInput, conv_uid: str, run_id: str, ctx: Any) -> AsyncIterator[Any]:
        mapper = EventToFrameMapper(run_id)
        yield mapper.run_started(conversation_uid=conv_uid, mode=turn_input.mode)
        if turn_input.message == "hold":
            in_flight_started.set()
            await allow_finish.wait()
            yield mapper.content_delta("done-v1")
            yield mapper.done(finish_reason="stop", telemetry={"modelSlot": "chat.main"})
        elif turn_input.message == "pause":
            yield mapper.hitl_request(request_id="req_hitl_1", kind="approval", prompt="确认继续?")
            yield mapper.done(finish_reason="hitl_paused", telemetry={"modelSlot": "chat.main"})
        else:
            yield mapper.content_delta("resumed")
            yield mapper.done(finish_reason="stop", telemetry={"modelSlot": "chat.main"})

    broker = InMemoryRunBroker()
    conv = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    runner = TurnRunner(
        app=_ScriptedApp(_script),  # type: ignore[arg-type]
        ports=TurnPorts(history=conv, audits=audits, checkpoint_resolver=resolver),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    coord = TurnLifecycleCoordinator(broker=broker, runner=runner)

    # 非超管传 explicit_checkpoint_id 在 Coordinator 入口直接 403 且不启动运行
    with pytest.raises(CheckpointAccessError):
        await coord.start_turn(
            conversation_uid="c_forbid",
            message="hi",
            user_id="u1",
            principal={"role": "user"},
            explicit_checkpoint_id="ckpt_v2",
        )
    assert await coord.get_active_run_id("c_forbid") is None

    # 1. 启动在途 Turn (锁定 ckpt_v1)
    _, run1 = await coord.start_turn(conversation_uid="c_swap", message="hold", user_id="u1")
    consumer1 = asyncio.create_task(_collect(coord, run1))
    await in_flight_started.wait()
    assert resolver.cache.total_leases == 1

    # 2. 启动 HITL 暂停 Turn (此时仍为 ckpt_v1)
    _, run_pause = await coord.start_turn(conversation_uid="c_hitl", message="pause", user_id="u1")
    await _collect(coord, run_pause)

    # 3. 后台热切 active 指针至 ckpt_v2
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_v2"))

    # 放行 run1：其 RunMeta、done.telemetry、TurnSnapshot 仍 100% 锁定 ckpt_v1
    allow_finish.set()
    frames1 = await consumer1
    meta1 = await coord.get_run_meta(run1)
    assert meta1 is not None and meta1.metadata["checkpointId"] == "ckpt_v1"
    assert meta1.metadata["checkpointSha"] == c1.content_sha256
    done1 = [f for f in frames1 if f.event == "done"][-1]
    assert isinstance(done1.payload, DonePayload)
    assert done1.payload.telemetry is not None
    assert done1.payload.telemetry["checkpointId"] == "ckpt_v1"
    assert done1.payload.telemetry["checkpointSha"] == c1.content_sha256

    # 4. 新发起普通 Turn 命中 ckpt_v2
    _, run_new = await coord.start_turn(conversation_uid="c_new", message="hello", user_id="u1")
    frames_new = await _collect(coord, run_new)
    done_new = [f for f in frames_new if f.event == "done"][-1]
    assert isinstance(done_new.payload, DonePayload)
    assert done_new.payload.telemetry is not None
    assert done_new.payload.telemetry["checkpointId"] == "ckpt_v2"
    assert done_new.payload.telemetry["checkpointSha"] == c2.content_sha256

    # 5. HITL 恢复 c_hitl：虽然 active 已是 ckpt_v2，但必须锁死原暂停轮次的 ckpt_v1（含空正文暂停卡场景）
    _, run_resume = await coord.start_turn(
        conversation_uid="c_hitl",
        message="确认",
        user_id="u1",
        hitl_resolution=HitlResolution(request_id="req_hitl_1", approved=True, action="confirm"),
    )
    frames_resume = await _collect(coord, run_resume)
    meta_resume = await coord.get_run_meta(run_resume)
    assert meta_resume is not None and meta_resume.metadata["checkpointId"] == "ckpt_v1"
    done_resume = [f for f in frames_resume if f.event == "done"][-1]
    assert isinstance(done_resume.payload, DonePayload)
    assert done_resume.payload.telemetry is not None
    assert done_resume.payload.telemetry["checkpointId"] == "ckpt_v1"
    assert done_resume.payload.telemetry["checkpointSha"] == c1.content_sha256

    # 持久化快照及审计记录也必须携带溯源字段
    turn_audits = await audits.list_turn_audits(user_id="u1", conversation_uid="c_hitl")
    assert all(a.telemetry.get("checkpointId") == "ckpt_v1" for a in turn_audits)

    # 全部轮次结束后等待 Broker 生产者任务完成收尾并归还租约
    await coord.shutdown()
    for _ in range(20):
        if resolver.cache.total_leases == 0:
            break
        await asyncio.sleep(0.01)
    assert resolver.cache.total_leases == 0
    assert resolver.cache.retired_count == 0


async def test_pin_on_ingress_hitl_resume_from_persisted_history() -> None:
    """跨进程重启（清空进程内 _hitl_pins）后 HITL 恢复仍必须从持久化助手消息锁死原 Checkpoint。"""
    store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="ckpt_v1", status="active", bundle={"v": 1})
    c2 = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="ckpt_v2", status="active", bundle={"v": 2})
    await store.put(c1)
    await store.put(c2)
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_v1"))
    resolver = DefaultCheckpointResolver(store)

    async def _script(turn_input: TurnInput, conv_uid: str, run_id: str, ctx: Any) -> AsyncIterator[Any]:
        mapper = EventToFrameMapper(run_id)
        yield mapper.run_started(conversation_uid=conv_uid, mode=turn_input.mode)
        if turn_input.message == "pause":
            yield mapper.content_delta("请审批")
            yield mapper.hitl_request(request_id="req_persist_1", kind="approval", prompt="确认?")
            yield mapper.done(finish_reason="hitl_paused", telemetry={"modelSlot": "chat.main"})
        else:
            yield mapper.content_delta("已恢复")
            yield mapper.done(finish_reason="stop", telemetry={"modelSlot": "chat.main"})

    conv = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    runner = TurnRunner(
        app=_ScriptedApp(_script),  # type: ignore[arg-type]
        ports=TurnPorts(history=conv, audits=audits, checkpoint_resolver=resolver),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    out_pause = await runner.run_turn(TurnLoadRequest(conversation_uid="c_persist", message="pause", user_id="u1"))
    assert (out_pause.snapshot.telemetry or {}).get("checkpointId") == "ckpt_v1"

    # 模拟进程重启：清空进程内 _hitl_pins 并热切 active 至 ckpt_v2
    runner._hitl_pins.clear()
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_v2"))

    out_resume = await runner.run_turn(
        TurnLoadRequest(
            conversation_uid="c_persist",
            message="同意",
            user_id="u1",
            hitl_resolution=HitlResolution(request_id="req_persist_1", approved=True, action="confirm"),
        )
    )
    assert (out_resume.snapshot.telemetry or {}).get("checkpointId") == "ckpt_v1"
    assert (out_resume.snapshot.telemetry or {}).get("checkpointSha") == c1.content_sha256
    assert resolver.cache.total_leases == 0


async def _collect(coord: TurnLifecycleCoordinator, run_id: str) -> list[Any]:
    return [f async for f in coord.stream_frames(run_id)]


async def test_pin_on_ingress_direct_runner_cancel_releases_lease() -> None:
    """TurnRunner 直驱在 CancelledError 中断时必须归还 Checkpoint 租约。"""
    store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="ckpt_v1", status="active", bundle={"v": 1})
    await store.put(c1)
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_v1"))
    resolver = DefaultCheckpointResolver(store)

    started = asyncio.Event()

    async def _hanging(turn_input: TurnInput, conv_uid: str, run_id: str, ctx: Any) -> AsyncIterator[Any]:
        mapper = EventToFrameMapper(run_id)
        yield mapper.run_started(conversation_uid=conv_uid, mode=turn_input.mode)
        started.set()
        await asyncio.sleep(10)

    runner = TurnRunner(
        app=_ScriptedApp(_hanging),  # type: ignore[arg-type]
        ports=TurnPorts(history=InMemoryConversationStore(), checkpoint_resolver=resolver),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    req = TurnLoadRequest(conversation_uid="c_cancel", message="wait", user_id="u1")
    task = asyncio.create_task(runner.run_turn(req))
    await started.wait()
    assert resolver.cache.total_leases == 1
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert resolver.cache.total_leases == 0


def test_archiver_deterministic_and_tarslip_rejected(tmp_path: Path) -> None:
    """CheckpointArchiver：确定性打包、SHA-256 校验、防 TarSlip/符号链接/可执行注入/泄密拦截。"""
    src = _make_sample_archive_source(tmp_path)
    archiver = CheckpointArchiver(verdict_markers=("FORBIDDEN_VERDICT_TOKEN",))
    out1 = tmp_path / "a1.tar.gz"
    out2 = tmp_path / "a2.tar.gz"
    r1 = archiver.pack(src, out1)
    r2 = archiver.pack(src, out2)
    assert r1.sha256 == r2.sha256
    assert out1.read_bytes() == out2.read_bytes()

    ver = archiver.verify(out1)
    assert ver.ok is True
    assert ver.manifest["checkpointId"] == "ckpt_001"
    extracted = tmp_path / "extracted"
    archiver.extract(out1, extracted)
    assert (extracted / "surface" / "prompt.md").read_text(encoding="utf-8") == "你是一个严谨的助手。"
    assert (extracted / "checksums.sha256").is_file()

    # 对抗 1：../evil 路径穿越
    evil_traversal = tmp_path / "evil_traversal.tar.gz"
    _write_custom_tar_gz(
        evil_traversal,
        [(tarfile.TarInfo(name="../evil"), b"pwn")],
    )
    with pytest.raises(CheckpointArchiveError, match="TarSlip"):
        archiver.verify(evil_traversal)

    # 对抗 2：symlink 逃逸
    evil_sym = tmp_path / "evil_sym.tar.gz"
    sym_info = tarfile.TarInfo(name="surface/link")
    sym_info.type = tarfile.SYMTYPE
    sym_info.linkname = "/etc/passwd"
    _write_custom_tar_gz(evil_sym, [(sym_info, None)])
    with pytest.raises(CheckpointArchiveError, match="符号链接"):
        archiver.verify(evil_sym)

    # 对抗 3：篡改归档内文件内容（SHA-256 不一致）
    tampered = tmp_path / "tampered.tar.gz"
    with tarfile.open(out1, "r:gz") as rf:
        members = []
        for m in rf.getmembers():
            data = rf.extractfile(m).read() if m.isfile() else None  # type: ignore[union-attr]
            if m.name == "surface/prompt.md":
                data = b"TAMPERED"
            members.append((m, data))
    _write_custom_tar_gz(tampered, members)
    with pytest.raises(CheckpointArchiveError, match="SHA-256"):
        archiver.verify(tampered)

    # 对抗 4：surface 含可执行 .py 文件
    bad_exec_src = _make_sample_archive_source(tmp_path / "exec_case")
    (bad_exec_src / "surface" / "evil.py").write_text("import os\n", encoding="utf-8")
    with pytest.raises(CheckpointArchiveError, match="可执行文件"):
        archiver.pack(bad_exec_src, tmp_path / "exec.tar.gz")

    # 对抗 5：surface 命中评判标记词
    bad_marker_src = _make_sample_archive_source(tmp_path / "marker_case")
    (bad_marker_src / "surface" / "leak.md").write_text("FORBIDDEN_VERDICT_TOKEN", encoding="utf-8")
    with pytest.raises(CheckpointArchiveError, match="评判标记词"):
        archiver.pack(bad_marker_src, tmp_path / "marker.tar.gz")

    # 对抗 6：manifest 含可执行字段
    bad_manifest_src = _make_sample_archive_source(tmp_path / "man_case")
    (bad_manifest_src / "manifest.json").write_text(json.dumps({"script": "rm -rf /"}), encoding="utf-8")
    with pytest.raises(CheckpointArchiveError, match="可执行字段"):
        archiver.pack(bad_manifest_src, tmp_path / "man.tar.gz")

    # 对抗 7：.env 敏感文件
    bad_env_src = _make_sample_archive_source(tmp_path / "env_case")
    (bad_env_src / "surface" / ".env").write_text("API_KEY=xxx", encoding="utf-8")
    with pytest.raises(CheckpointArchiveError, match="敏感泄密"):
        archiver.pack(bad_env_src, tmp_path / "env.tar.gz")


def test_tableless_import_isolation() -> None:
    """隔离导入哨兵：主包顶层导入严禁加载 sqlalchemy / fastapi / agent_eval / agent_evolve。"""
    code = (
        "import sys, tidaltolabs.agent_runtime; "
        "bad = [m for m in sys.modules if m.startswith("
        "('sqlalchemy','fastapi','tidaltolabs.agent_eval','tidaltolabs.agent_evolve'))]; "
        "assert not bad, f'unexpected imports: {bad}'; "
        "print('ISOLATION_OK')"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr or proc.stdout
    assert "ISOLATION_OK" in proc.stdout


def test_evolve_run_record_and_snapshot_compat() -> None:
    """确认 EvolveRunRecord 与 TurnSnapshot 在 v1.2.0 与 v1.3.0 协议环境下均正常建模。"""
    rec = EvolveRunRecord(
        evolve_run_id="ev_001",
        runtime_key="demo-rt",
        app_version="1.3.0",
        stage="awaiting_review",
        diag_score=0.9,
        regression_score=1.0,
        holdout_score=None,
    )
    dumped = rec.model_dump(by_alias=True)
    assert dumped["holdoutScore"] is None
    assert dumped["evolveRunId"] == "ev_001"
    # 确保未出现 CheckpointConflictError 导入未用提示
    assert issubclass(CheckpointConflictError, Exception)
    # 确认 TurnSnapshot 正常可实例化
    snap = TurnSnapshot(run_id="r1", conversation_uid="c1", mode="default")
    assert snap.run_id == "r1"
    # 确认 CanonicalMessage 正常实例化
    msg = CanonicalMessage(id="m1", role="user", blocks=[TextBlock(text="hi")])
    assert msg.role == "user"


async def test_r08_p1_04_non_superadmin_runtime_key_switch_denied() -> None:
    """R08 P1-04：非超管禁止通过 runtime_key 切换目标运行时 Checkpoint（403）。"""
    store = InMemoryCheckpointStore()
    c_default = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="c_def", status="active", bundle={"v": 1})
    c_secret = CheckpointRecord(runtime_key="secret-rt", checkpoint_id="c_sec", status="active", bundle={"v": 2})
    await store.put(c_default)
    await store.put(c_secret)
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="c_def"))
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="secret-rt", active_checkpoint_id="c_sec"))
    resolver = DefaultCheckpointResolver(store)

    async def _script(turn_input: TurnInput, conv_uid: str, run_id: str, ctx: Any) -> AsyncIterator[Any]:
        mapper = EventToFrameMapper(run_id)
        yield mapper.run_started(conversation_uid=conv_uid, mode=turn_input.mode)
        yield mapper.done(finish_reason="stop")

    runner = TurnRunner(
        app=_ScriptedApp(_script),  # type: ignore[arg-type]
        ports=TurnPorts(history=InMemoryConversationStore(), checkpoint_resolver=resolver),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    # 普通用户显式传同名 runtime_key 允许
    same_pin = await runner.resolve_checkpoint_for_request(
        conversation_uid="c1",
        user_id="u1",
        principal={"role": "user"},
        runtime_key="demo-rt",
    )
    assert same_pin is not None and same_pin.runtime_key == "demo-rt"

    # 普通用户跨 runtime_key 必须抛 403 CheckpointAccessError
    with pytest.raises(CheckpointAccessError) as exc_info:
        await runner.resolve_checkpoint_for_request(
            conversation_uid="c2",
            user_id="u1",
            principal={"role": "user"},
            runtime_key="secret-rt",
        )
    assert exc_info.value.status_code == 403

    # 超管跨 runtime_key 允许
    admin_pin = await runner.resolve_checkpoint_for_request(
        conversation_uid="c3",
        user_id="admin1",
        principal={"role": "superadmin"},
        runtime_key="secret-rt",
    )
    assert admin_pin is not None and admin_pin.runtime_key == "secret-rt" and admin_pin.checkpoint_id == "c_sec"


async def test_r08_p1_05_and_p2_4_hitl_empty_persist_sha_and_strict_match() -> None:
    """R08 P1-05 & P2-4：空正文 HITL 持久化、SHA 篡改/缺失拒收、严格 request_id 与属主校验前置。"""
    store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="ckpt_v1", status="active", bundle={"v": 1})
    c2 = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="ckpt_v2", status="active", bundle={"v": 2})
    await store.put(c1)
    await store.put(c2)
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_v1"))
    resolver = DefaultCheckpointResolver(store)

    async def _script(turn_input: TurnInput, conv_uid: str, run_id: str, ctx: Any) -> AsyncIterator[Any]:
        mapper = EventToFrameMapper(run_id)
        yield mapper.run_started(conversation_uid=conv_uid, mode=turn_input.mode)
        if turn_input.message == "pause_empty":
            # 空正文 HITL 暂停（persist_empty_deliverable_assistant=False）
            yield mapper.hitl_request(request_id="req_empty_1", kind="approval", prompt="审批?")
            yield mapper.done(finish_reason="hitl_paused")
        elif turn_input.message == "pause_second":
            yield mapper.hitl_request(request_id="req_second_2", kind="approval", prompt="审批2?")
            yield mapper.done(finish_reason="hitl_paused")
        else:
            yield mapper.content_delta("resumed")
            yield mapper.done(finish_reason="stop")

    conv = InMemoryConversationStore()
    await conv.create_conversation("c_empty", user_id="u1", mode="default", title="test")
    runner = TurnRunner(
        app=_ScriptedApp(_script),  # type: ignore[arg-type]
        ports=TurnPorts(history=conv, checkpoint_resolver=resolver),
        config=TurnRunnerConfig(runtime_key="demo-rt", persist_empty_deliverable_assistant=False),
    )
    await runner.run_turn(TurnLoadRequest(conversation_uid="c_empty", message="pause_empty", user_id="u1"))

    # P2-4d：其他用户 u2 尝试恢复时必须在查 hitl_pins 之前被属主校验拦截
    with pytest.raises(ConversationAccessError):
        await runner.resolve_checkpoint_for_request(
            conversation_uid="c_empty",
            user_id="u2",
            hitl_resolution=HitlResolution(request_id="req_empty_1", approved=True, action="confirm"),
        )

    # P2-4c：HITL 恢复期间即使超管也不允许通过 explicit_checkpoint_id 换版
    with pytest.raises(CheckpointAccessError):
        await runner.resolve_checkpoint_for_request(
            conversation_uid="c_empty",
            user_id="u1",
            principal={"role": "superadmin"},
            explicit_checkpoint_id="ckpt_v2",
            hitl_resolution=HitlResolution(request_id="req_empty_1", approved=True, action="confirm"),
        )

    # 切到 ckpt_v2 并再暂停一条 req_second_2，然后清空进程内 LRU 模拟重启
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_v2"))
    await runner.run_turn(TurnLoadRequest(conversation_uid="c_empty", message="pause_second", user_id="u1"))
    runner._hitl_pins.clear()

    # P1-05 + P2-4a：恢复 req_empty_1 必须严格匹配并锁定 ckpt_v1（而非较新的 ckpt_v2）
    pin_first = await runner.resolve_checkpoint_for_request(
        conversation_uid="c_empty",
        user_id="u1",
        hitl_resolution=HitlResolution(request_id="req_empty_1", approved=True, action="confirm"),
    )
    assert pin_first is not None and pin_first.checkpoint_id == "ckpt_v1"

    # P2-4a：不存在的 request_id 不得误绑最近暂停消息
    pin_unknown = await runner.resolve_checkpoint_for_request(
        conversation_uid="c_empty",
        user_id="u1",
        hitl_resolution=HitlResolution(request_id="req_unknown_99", approved=True, action="confirm"),
    )
    assert pin_unknown is not None and pin_unknown.checkpoint_id == "ckpt_v2" and pin_unknown.source == "active"

    # P1-05：SHA 被篡改时必须抛 CheckpointIntegrityError (409)（含持久化与缓存两条路径）
    tampered_c1 = c1.model_copy(update={"content_sha256": "a" * 64})
    store._records[("demo-rt", "global", "ckpt_v1")] = tampered_c1
    with pytest.raises(CheckpointIntegrityError) as int_exc:
        await runner.resolve_checkpoint_for_request(
            conversation_uid="c_empty",
            user_id="u1",
            hitl_resolution=HitlResolution(request_id="req_empty_1", approved=True, action="confirm"),
        )
    assert int_exc.value.status_code == 409

    # 缓存命中同样校验 SHA
    runner._hitl_pins[("c_empty", "req_empty_1")] = pin_first
    with pytest.raises(CheckpointIntegrityError):
        await runner.resolve_checkpoint_for_request(
            conversation_uid="c_empty",
            user_id="u1",
            hitl_resolution=HitlResolution(request_id="req_empty_1", approved=True, action="confirm"),
        )
    runner._hitl_pins.clear()

    # P1-05：原 Checkpoint 被删除时必须抛 CheckpointNotFoundError (404)，严禁静默冒充
    del store._records[("demo-rt", "global", "ckpt_v1")]
    with pytest.raises(CheckpointNotFoundError):
        await runner.resolve_checkpoint_for_request(
            conversation_uid="c_empty",
            user_id="u1",
            hitl_resolution=HitlResolution(request_id="req_empty_1", approved=True, action="confirm"),
        )

    # P1-05：store.get 异常严禁吞掉
    class _ExplodingGetStore(InMemoryCheckpointStore):
        async def get(self, runtime_key: str, checkpoint_id: str, *, tenant_scope: str = "global") -> Any:
            raise RuntimeError("store boom")

    exploding_runner = TurnRunner(
        app=_ScriptedApp(_script),  # type: ignore[arg-type]
        ports=TurnPorts(history=conv, checkpoint_resolver=DefaultCheckpointResolver(_ExplodingGetStore())),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    with pytest.raises(RuntimeError, match="store boom"):
        await exploding_runner.resolve_checkpoint_for_request(
            conversation_uid="c_empty",
            user_id="u1",
            hitl_resolution=HitlResolution(request_id="req_empty_1", approved=True, action="confirm"),
        )

    # P2-4b：持久化脏 checkpointId 必须抛 CheckpointIntegrityError 而非裸 ValueError
    conv_dirty = InMemoryConversationStore()
    await conv_dirty.create_conversation("c_dirty", user_id="u1", mode="default", title="dirty")
    await conv_dirty.append_messages(
        "c_dirty",
        [
            CanonicalMessage(
                id="m_dirty",
                role="assistant",
                blocks=[],
                metadata={
                    "pinnedCheckpoint": {"runtimeKey": "demo-rt", "checkpointId": "../evil", "checkpointSha": "b" * 64},
                    "turnSnapshot": {"status": "awaiting_hitl", "pendingHitl": {"requestId": "req_dirty"}},
                },
            )
        ],
        user_id="u1",
    )
    dirty_runner = TurnRunner(
        app=_ScriptedApp(_script),  # type: ignore[arg-type]
        ports=TurnPorts(history=conv_dirty, checkpoint_resolver=resolver),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    with pytest.raises(CheckpointIntegrityError):
        await dirty_runner.resolve_checkpoint_for_request(
            conversation_uid="c_dirty",
            user_id="u1",
            hitl_resolution=HitlResolution(request_id="req_dirty", approved=True, action="confirm"),
        )


async def test_r08_p1_06_and_p2_3_canary_rule_and_auth_order() -> None:
    """R08 P1-06 & P2-3：CanaryRoutingRule 新旧字段契约、extra 拦截与非超管非法 ID 必 403。"""
    # 新标准字段
    r_new = CanaryRoutingRule.model_validate(
        {
            "checkpointId": "c2",
            "percentage": 100,
            "allowUsers": ["u_vip"],
            "allowRoles": ["Beta"],
            "superadminOnly": True,
        }
    )
    assert r_new.percentage == 100
    assert r_new.allow_users == ["u_vip"]
    assert r_new.allow_roles == ["Beta"]
    assert r_new.superadmin_only is True

    # 旧别名兼容
    r_old = CanaryRoutingRule.model_validate({"checkpointId": "c2", "percent": 50, "userIds": ["u_old"]})
    assert r_old.percentage == 50
    assert r_old.allow_users == ["u_old"]

    # 拒绝未知字段与越界百分比
    with pytest.raises(ValueError):
        CanaryRoutingRule.model_validate({"checkpointId": "c2", "unknownField": 1})
    with pytest.raises(ValueError):
        CanaryRoutingRule.model_validate({"checkpointId": "c2", "percentage": 120})

    store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(runtime_key="rt", checkpoint_id="c1", status="active", bundle={"v": 1})
    c2 = CheckpointRecord(runtime_key="rt", checkpoint_id="c2", status="canary", bundle={"v": 2})
    await store.put(c1)
    await store.put(c2)
    await store.set_routing(
        RuntimeRoutingPolicy(
            runtime_key="rt",
            active_checkpoint_id="c1",
            canary_rules=[
                CanaryRoutingRule(checkpoint_id="c2", allow_roles=["beta"]),
                CanaryRoutingRule(checkpoint_id="c2", allow_users=["vip_1"]),
            ],
        )
    )
    resolver = DefaultCheckpointResolver(store)

    # P2-3：非超管传非法 explicit_id 必须抛 403 CheckpointAccessError 而非 400 ValueError
    with pytest.raises(CheckpointAccessError):
        await resolver.resolve("rt", {"user_id": "u1", "principal": {"role": "user"}}, explicit_id="../evil")

    # allowRoles 命中
    role_ref = await resolver.resolve("rt", {"user_id": "u_role", "principal": {"roles": ["Beta"]}})
    assert role_ref.checkpoint_id == "c2" and role_ref.source == "canary"

    # allowUsers 命中
    user_ref = await resolver.resolve("rt", {"user_id": "vip_1", "principal": {"role": "user"}})
    assert user_ref.checkpoint_id == "c2" and user_ref.source == "canary"

    # 普通用户回落 active
    plain_ref = await resolver.resolve("rt", {"user_id": "u_plain", "principal": {"role": "user"}})
    assert plain_ref.checkpoint_id == "c1" and plain_ref.source == "active"

    # percentage=100 命中
    await store.set_routing(
        RuntimeRoutingPolicy(
            runtime_key="rt",
            active_checkpoint_id="c1",
            canary_rules=[CanaryRoutingRule(checkpoint_id="c2", percentage=100)],
        )
    )
    pct_ref = await resolver.resolve("rt", {"user_id": "u_anyone", "principal": {"role": "user"}})
    assert pct_ref.checkpoint_id == "c2" and pct_ref.source == "canary"


async def test_r08_p1_07_metadata_spoof_stripped_and_overwritten() -> None:
    """R08 P1-07：剥离外部伪造溯源 metadata 并在 _capture_context 强制覆盖。"""
    from tidaltolabs.agent_runtime.runner.converters import strip_reserved_metadata_keys

    cleaned = strip_reserved_metadata_keys(
        {
            "runtimeKey": "fake",
            "runtime_key": "fake",
            "RUNTIME__KEY": "fake",
            "checkpointId": "fake",
            "checkpoint_id": "fake",
            "checkpointSha": "fake",
            "checkpoint_sha": "fake",
            "pinnedCheckpoint": {"checkpointId": "fake"},
            "pinned_checkpoint": {"checkpointId": "fake"},
            "traceId": "ok-123",
        }
    )
    assert cleaned == {"traceId": "ok-123"}

    store = InMemoryCheckpointStore()
    c1 = CheckpointRecord(runtime_key="demo-rt", checkpoint_id="ckpt_real", status="active", bundle={"v": 1})
    await store.put(c1)
    await store.set_routing(RuntimeRoutingPolicy(runtime_key="demo-rt", active_checkpoint_id="ckpt_real"))

    async def _script(turn_input: TurnInput, conv_uid: str, run_id: str, ctx: Any) -> AsyncIterator[Any]:
        mapper = EventToFrameMapper(run_id)
        yield mapper.run_started(conversation_uid=conv_uid, mode=turn_input.mode)
        yield mapper.done(finish_reason="stop")

    class _PoisoningApp(_ScriptedApp):
        async def run_turn(
            self,
            turn_input: TurnInput,
            *,
            user_id: str | int,
            username: str = "anonymous",
            principal: Any = None,
            conversation_uid: str = "",
            run_id: str = "",
            on_context_created: Any = None,
            **_: Any,
        ) -> AsyncIterator[Any]:
            ctx = _DummyContext(
                run_id=run_id,
                conversation_uid=conversation_uid,
                user_id=user_id,
                mode=turn_input.mode,
            )
            # 模拟外部提前写入伪造值，_capture_context 必须强制覆盖
            ctx.metadata.update(
                {"runtimeKey": "fake-rt", "checkpointId": "fake-ckpt", "checkpointSha": "0" * 64}
            )
            if on_context_created is not None:
                res = on_context_created(ctx)
                if asyncio.iscoroutine(res):
                    await res
            async for frame in self._script_fn(turn_input, conversation_uid, run_id, ctx):
                yield frame

    runner = TurnRunner(
        app=_PoisoningApp(_script),  # type: ignore[arg-type]
        ports=TurnPorts(
            history=InMemoryConversationStore(),
            checkpoint_resolver=DefaultCheckpointResolver(store),
        ),
        config=TurnRunnerConfig(runtime_key="demo-rt"),
    )
    out = await runner.run_turn(TurnLoadRequest(conversation_uid="c_spoof", message="hi", user_id="u1"))
    assert out.metadata["runtimeKey"] == "demo-rt"
    assert out.metadata["checkpointId"] == "ckpt_real"
    assert out.metadata["checkpointSha"] == c1.content_sha256


def test_r08_p1_08_and_p2_4_p2_5_archiver_hardening(tmp_path: Path) -> None:
    """R08 P1-08 & P2-4/P2-5：PAX/空目录炸弹、文件目录同名冲突、原子解包、硬链接与大小写敏感 glob。"""
    strict_archiver = CheckpointArchiver(max_member_bytes=1024, max_total_bytes=4096, max_members=20)

    # 1. 20 MB PAX 扩展头压缩炸弹必须被 _BoundedRawStream 拦截
    pax_bomb = tmp_path / "pax_bomb.tar.gz"
    with pax_bomb.open("wb") as raw_fh:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, mtime=0) as gz_fh:
            with tarfile.open(fileobj=gz_fh, mode="w", format=tarfile.PAX_FORMAT) as tf:
                info = tarfile.TarInfo(name="surface/prompt.md")
                payload = b"ok"
                info.size = len(payload)
                info.pax_headers = {"COMMENT.bomb": "A" * (2 * 1024 * 1024)}
                tf.addfile(info, io.BytesIO(payload))
    with pytest.raises(CheckpointArchiveError, match="炸弹|PAX"):
        strict_archiver.verify(pax_bomb)

    # 2. 中等 PAX 头（超过 16 KB 但小于流字节上限）必须被单成员 PAX 上限拦截
    pax_mid = tmp_path / "pax_mid.tar.gz"
    with pax_mid.open("wb") as raw_fh:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, mtime=0) as gz_fh:
            with tarfile.open(fileobj=gz_fh, mode="w", format=tarfile.PAX_FORMAT) as tf:
                info = tarfile.TarInfo(name="surface/prompt.md")
                info.size = 2
                info.pax_headers = {"COMMENT.big": "B" * 20_000}
                tf.addfile(info, io.BytesIO(b"ok"))
    with pytest.raises(CheckpointArchiveError, match="PAX"):
        strict_archiver.verify(pax_mid)

    # 3. 超过 64 个 PAX 扩展头条目必须被拦截
    pax_many = tmp_path / "pax_many.tar.gz"
    with pax_many.open("wb") as raw_fh:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, mtime=0) as gz_fh:
            with tarfile.open(fileobj=gz_fh, mode="w", format=tarfile.PAX_FORMAT) as tf:
                info = tarfile.TarInfo(name="surface/prompt.md")
                info.size = 2
                info.pax_headers = {f"COMMENT.k{i}": "v" for i in range(65)}
                tf.addfile(info, io.BytesIO(b"ok"))
    with pytest.raises(CheckpointArchiveError, match="PAX"):
        strict_archiver.verify(pax_many)

    # 4. 50,000 个空目录成员炸弹必须流式中止
    dir_bomb = tmp_path / "dir_bomb.tar.gz"
    with dir_bomb.open("wb") as raw_fh:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, mtime=0) as gz_fh:
            with tarfile.open(fileobj=gz_fh, mode="w", format=tarfile.PAX_FORMAT) as tf:
                for i in range(5000):
                    d_info = tarfile.TarInfo(name=f"surface/d{i}/")
                    d_info.type = tarfile.DIRTYPE
                    tf.addfile(d_info)
    with pytest.raises(CheckpointArchiveError, match="成员数量"):
        strict_archiver.verify(dir_bomb)

    # 5. P2-4：顶层常规文件 surface 与 surface/a.md 并存必须拒绝，且 extract 零残留
    collide_tar = tmp_path / "collide.tar.gz"
    entries: list[tuple[tarfile.TarInfo, bytes | None]] = [
        (tarfile.TarInfo(name="surface"), b"not-a-dir"),
        (tarfile.TarInfo(name="surface/a.md"), b"nested"),
        (tarfile.TarInfo(name="patches/"), None),
        (tarfile.TarInfo(name="manifest.json"), b"{}"),
        (tarfile.TarInfo(name="eval_report.json"), b"{}"),
        (tarfile.TarInfo(name="EVIDENCE.md"), b"# ok"),
        (tarfile.TarInfo(name="checksums.sha256"), b""),
    ]
    entries[2][0].type = tarfile.DIRTYPE
    _write_custom_tar_gz(collide_tar, entries)
    collide_dest = tmp_path / "collide_out"
    with pytest.raises(CheckpointArchiveError, match="冲突"):
        CheckpointArchiver().verify(collide_tar)
    with pytest.raises(CheckpointArchiveError, match="冲突"):
        CheckpointArchiver().extract(collide_tar, collide_dest)
    assert not collide_dest.exists()

    # 6. P2-5：硬链接文件必须被 pack() 拒绝
    outside_secret = tmp_path / "outside_secret.txt"
    outside_secret.write_text("SECRET", encoding="utf-8")
    hl_src = _make_sample_archive_source(tmp_path / "hl_case")
    os.link(outside_secret, hl_src / "surface" / "linked.txt")
    with pytest.raises(CheckpointArchiveError, match="硬链接"):
        CheckpointArchiver().pack(hl_src, tmp_path / "hl.tar.gz")

    # 7. P2-5：大写敏感文件名 .ENV 必须被泄密规则拦截
    env_upper_src = _make_sample_archive_source(tmp_path / "env_upper_case")
    (env_upper_src / "surface" / ".ENV").write_text("API_KEY=xxx", encoding="utf-8")
    with pytest.raises(CheckpointArchiveError, match="敏感泄密"):
        CheckpointArchiver().pack(env_upper_src, tmp_path / "env_upper.tar.gz")
