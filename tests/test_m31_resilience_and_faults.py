"""M31a 主包韧性加固、真故障注入、两层正交收口与静态红线门禁测试套件。"""

from __future__ import annotations

import asyncio
import gc
import inspect
import json
import os
import sys
import threading
import time
import types
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import pytest
from conftest import make_mock_llm, make_sse_response  # type: ignore[import-not-found]
from tidaltolabs.agent_core import AgentContext, AgentRuntimeApp, ArtifactResult, ModeSpec, ToolAuditEvent, TurnInput
from tidaltolabs.agent_protocol import (
    AsyncTaskCreatedPayload,
    CanonicalMessage,
    ContentDeltaPayload,
    DonePayload,
    HitlRequestPayload,
    SseEventFrame,
    TextBlock,
    ToolAuditRecord,
)

from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    ArtifactTooLargeError,
    AsyncJobManager,
    BackgroundTaskPool,
    BatchToolAuditWritePort,
    ConversationAccessError,
    EventToFrameMapper,
    HitlDraft,
    InMemoryArtifactStore,
    InMemoryAuditStore,
    InMemoryConversationStore,
    InMemoryHitlDraftStore,
    InMemoryRunBroker,
    InMemoryScheduleStore,
    InMemoryTaskLedgerStore,
    LocalFsArtifactStore,
    RedisBrokerConfig,
    RedisBrokerConnection,
    RedisHitlDraftStore,
    RedisStreamBroker,
    RunConflictError,
    ScheduledJobRecord,
    ScheduleRunner,
    SessionIdentity,
    SessionRunOptions,
    TurnLifecycleCoordinator,
    TurnPorts,
    TurnRunner,
    TurnRunnerConfig,
    build_scoped_object_key,
    compute_next_cron_run,
    frames_to_sse_with_heartbeat,
    record_tool_audits_batch,
    to_protocol_table,
    validate_object_key,
)
from tidaltolabs.agent_runtime.broker.redis_codec import watch_remote_cancel
from tidaltolabs.agent_runtime.broker.redis_lua import is_noscript_error
from tidaltolabs.agent_runtime.runner import (
    DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT,
    CanonicalHistoryLoader,
)
from tidaltolabs.agent_runtime.runner.converters import extract_paused_call_id
from tidaltolabs.agent_runtime.runner.session import RunnerExecutionSession

# =====================================================================
# 1. P0-1 / P0-4 Artifacts：两阶段提交、覆写回滚保护、symlink、TOCTOU 与映射一致性
# =====================================================================


async def test_artifact_two_phase_save_file_cancel_does_not_rollback_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """阶段 2 删除源文件期间注入 CancelledError 时，必须保留已提交产物绝不双删。"""
    store = LocalFsArtifactStore(tmp_path / "store")
    src = tmp_path / "phase2_src.bin"
    src.write_bytes(b"COMMITTED_PAYLOAD")

    entered_unlink = threading.Event()
    release_unlink = threading.Event()
    orig_unlink = Path.unlink

    def _slow_src_unlink(self_p: Path, missing_ok: bool = False) -> None:
        if self_p == src:
            entered_unlink.set()
            release_unlink.wait(timeout=2.0)
        orig_unlink(self_p, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", _slow_src_unlink)
    save_task = asyncio.create_task(store.save_file("art_p2", "data.bin", "application/octet-stream", src, move=True))
    assert await asyncio.to_thread(entered_unlink.wait, 2.0)
    save_task.cancel()
    release_unlink.set()
    with pytest.raises(asyncio.CancelledError):
        await save_task
    monkeypatch.undo()

    ref = await store.get_ref("art_p2")
    assert ref is not None
    _, got = await store.read_bytes(ref.storage_key)
    assert got == b"COMMITTED_PAYLOAD"


async def test_artifact_overwrite_failure_and_cancel_preserve_old_artifact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-1 回归：覆写同名旧产物阶段 1 失败或取消，旧 target 与旧 meta_path 必须 100% 完好无损。"""
    store = LocalFsArtifactStore(tmp_path / "overwrite_store")
    old_ref = await store.save("art_ow", "report.bin", "application/octet-stream", b"OLD_V1", owner_id="u1")

    # 1. save 阶段写 meta 失败：旧 target 与旧 meta 完好
    orig_replace = os.replace

    def _fail_meta_replace(src_p: str | os.PathLike[str], dst_p: str | os.PathLike[str]) -> None:
        if str(dst_p).endswith(".meta.json"):
            raise OSError("模拟 meta replace 失败")
        orig_replace(src_p, dst_p)

    monkeypatch.setattr(os, "replace", _fail_meta_replace)
    with pytest.raises(OSError, match="模拟 meta replace 失败"):
        await store.save("art_ow", "report.bin", "application/octet-stream", b"NEW_V2", owner_id="u1")
    monkeypatch.undo()

    got_ref, got_data = await store.read_bytes(old_ref.storage_key, expected_owner_id="u1")
    assert got_ref.size_bytes == 6 and got_data == b"OLD_V1"

    # 2. save_file 覆写阶段失败（含取消前）：旧 target 与旧 meta 仍 100% 完好且 src 未删
    new_src = tmp_path / "new_v3.bin"
    new_src.write_bytes(b"NEW_V3_LONG")
    monkeypatch.setattr(os, "replace", _fail_meta_replace)
    with pytest.raises(OSError, match="模拟 meta replace 失败"):
        await store.save_file("art_ow", "report.bin", "application/octet-stream", new_src, owner_id="u1", move=True)
    monkeypatch.undo()

    assert new_src.is_file() and new_src.read_bytes() == b"NEW_V3_LONG"
    got_ref2, got_data2 = await store.read_bytes(old_ref.storage_key, expected_owner_id="u1")
    assert got_ref2.size_bytes == 6 and got_data2 == b"OLD_V1"

    # 3. save_file 禁止 src 与目标 meta_path 相同
    meta_path = store._meta_path(store._resolve_safe_path(old_ref.storage_key))
    with pytest.raises(ArtifactSecurityError):
        await store.save_file("art_ow", "report.bin", "application/octet-stream", meta_path, owner_id="u1")

    # 4. 阶段 1 真实 CancelledError 取消：覆写保留旧产物、新建不留孤儿，且无 .part/.tmp/.bak 残留
    import shutil

    copy_started = threading.Event()
    copy_release = threading.Event()
    orig_copy = shutil.copyfile

    def _slow_copy(s: Path, d: Path) -> None:
        copy_started.set()
        copy_release.wait(timeout=2.0)
        orig_copy(s, d)

    monkeypatch.setattr(shutil, "copyfile", _slow_copy)
    # 4a. 覆写取消
    ow_src = tmp_path / "ow_cancel.bin"
    ow_src.write_bytes(b"OW_CANCEL_NEW")
    t_ow = asyncio.create_task(
        store.save_file("art_ow", "report.bin", "application/octet-stream", ow_src, owner_id="u1", move=True)
    )
    for _ in range(100):
        if copy_started.is_set():
            break
        await asyncio.sleep(0.005)
    assert copy_started.is_set()
    t_ow.cancel()
    copy_release.set()
    with pytest.raises(asyncio.CancelledError):
        await t_ow
    got_ref3, got_data3 = await store.read_bytes(old_ref.storage_key, expected_owner_id="u1")
    assert got_ref3.size_bytes == 6 and got_data3 == b"OLD_V1"
    assert ow_src.is_file()
    ow_dir = store._resolve_safe_path(old_ref.storage_key).parent
    assert not any(p.suffix in {".part", ".tmp", ".bak"} for p in ow_dir.iterdir())

    # 4b. 新建取消
    copy_started.clear()
    copy_release.clear()
    new_c_src = tmp_path / "new_cancel.bin"
    new_c_src.write_bytes(b"NEW_CANCEL_DATA")
    t_new = asyncio.create_task(
        store.save_file("art_new_c", "new.bin", "application/octet-stream", new_c_src, owner_id="u1", move=True)
    )
    for _ in range(100):
        if copy_started.is_set():
            break
        await asyncio.sleep(0.005)
    assert copy_started.is_set()
    t_new.cancel()
    copy_release.set()
    with pytest.raises(asyncio.CancelledError):
        await t_new
    monkeypatch.undo()
    assert await store.get_ref("art_new_c") is None
    assert new_c_src.is_file()
    new_dir = tmp_path / "overwrite_store" / "default" / "art_new_c"
    assert not new_dir.exists() or list(new_dir.iterdir()) == []


async def test_artifact_save_file_phase2_oserror_warns_and_returns_ref(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """阶段 2 src.unlink 抛 OSError 时记录告警并正常返回 ArtifactRef。"""
    store = LocalFsArtifactStore(tmp_path / "store_oserr")
    src = tmp_path / "phase2_oserr.bin"
    src.write_bytes(b"KEEP_ME")
    orig_unlink = Path.unlink

    def _fail_unlink(self_p: Path, missing_ok: bool = False) -> None:
        if self_p == src:
            raise OSError("模拟只读文件系统无法删源")
        orig_unlink(self_p, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", _fail_unlink)
    with caplog.at_level("WARNING"):
        ref = await store.save_file("art_oserr", "ok.bin", "application/octet-stream", src, move=True)
    monkeypatch.undo()

    assert ref.size_bytes == 7
    assert any("删除源文件失败" in r.message for r in caplog.records)
    _, raw = await store.read_bytes(ref.storage_key)
    assert raw == b"KEEP_ME"


async def test_artifact_inmemory_uid_mapping_symlink_forge_meta_and_security(tmp_path: Path) -> None:
    """回归：InMemory 删旧保新、伪造 meta 不误删他人产物、root 内 symlink 拦截、编码穿越与 C1 字符。"""
    # 1. InMemoryArtifactStore 覆写同 uid 不同 key，删旧键不误删新键 _uid_to_key 映射
    mem = InMemoryArtifactStore(max_size_bytes=10)
    r_old = await mem.save("uid_same", "old.txt", "text/plain", b"old", scope="s1", owner_id="u1")
    r_new = await mem.save("uid_same", "new.txt", "text/plain", b"new", scope="s2", owner_id="u1")
    assert await mem.delete(r_old.storage_key, expected_owner_id="u1") is True
    got_latest = await mem.get_ref("uid_same")
    assert got_latest is not None and got_latest.storage_key == r_new.storage_key

    # 2. 规范化 clean key（允许前导 /），超限抛 413
    _, data = await mem.read_bytes(f"/{r_new.storage_key}", expected_owner_id="u1")
    assert data == b"new"
    with pytest.raises(ArtifactTooLargeError) as exc_info:
        await mem.save("art_big", "big.bin", "application/octet-stream", b"0123456789X")
    assert exc_info.value.status_code == 413 and exc_info.value.code == "ARTIFACT_TOO_LARGE"
    with pytest.raises(ValueError):
        LocalFsArtifactStore(tmp_path / "bad1", max_size_bytes=0)
    with pytest.raises(ValueError):
        InMemoryArtifactStore(max_size_bytes=True)

    # 3. LocalFs: open_stream 锁内打开 fd 消 TOCTOU
    fs = LocalFsArtifactStore(tmp_path / "fs", max_size_bytes=10)
    ref_fd = await fs.save("art_fd", "fd.bin", "application/octet-stream", b"0123456789")
    _, stream = await fs.open_stream(ref_fd.storage_key, chunk_size=4)
    assert await fs.delete(ref_fd.storage_key) is True
    assert b"".join([chunk async for chunk in stream]) == b"0123456789"

    # 4. purge_expired 与 get_ref 伪造 meta.json 不误删他人产物
    victim = await fs.save(
        "art_victim", "secret.bin", "application/octet-stream", b"SECRET", scope="vip", owner_id="v1"
    )
    forged_dir = tmp_path / "fs" / "evil" / "art_forged"
    forged_dir.mkdir(parents=True)
    (forged_dir / "fake.bin.meta.json").write_text(
        json.dumps(
            {
                "ref": {
                    "artifactUid": "art_forged",
                    "filename": "fake.bin",
                    "mimeType": "application/octet-stream",
                    "sizeBytes": 6,
                    "storageKey": victim.storage_key,
                    "expiresAt": (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(),
                },
                "ownerId": "attacker",
                "createdAt": datetime.now(timezone.utc).isoformat(),
            }
        ),
        encoding="utf-8",
    )
    assert await fs.get_ref("art_forged") is None
    assert await fs.purge_expired() == 0
    _, still_alive = await fs.read_bytes(victim.storage_key, expected_owner_id="v1")
    assert still_alive == b"SECRET"

    # 5. root 内 symlink 拦截
    real_outside = tmp_path / "outside.txt"
    real_outside.write_bytes(b"LEAK")
    sym_dir = tmp_path / "fs" / "sym" / "art_sym"
    sym_dir.mkdir(parents=True)
    (sym_dir / "link.txt").symlink_to(real_outside)
    with pytest.raises(ArtifactSecurityError):
        await fs.read_bytes("sym/art_sym/link.txt")

    # 6. 非法对象键：NUL/反斜杠/ASCII+C1 控制字符/编码穿越/prefix 不静默吞 ..
    for bad in ("a\\b", "a/b\x00c", "\ta/b", "a/b\x85c", "a/%2e%2e/b", "a%2fb", "a%5cb", "a%00b", "a/b/", "a//b"):
        with pytest.raises(ArtifactSecurityError):
            validate_object_key(bad)
    with pytest.raises(ArtifactSecurityError):
        build_scoped_object_key(owner_id="u1", artifact_uid="a1", prefix="safe/../escape")
    with pytest.raises(ArtifactSecurityError):
        build_scoped_object_key(owner_id=True, artifact_uid="a1")


async def test_async_job_manager_stage1_failure_keeps_source_file(tmp_path: Path) -> None:
    """P2 回归：AsyncJobManager 阶段 1 save_file 抛错未提交时绝不误删源临时文件。"""
    src = tmp_path / "keep_on_err.bin"
    src.write_bytes(b"TOO_LARGE_DATA")
    mgr = AsyncJobManager(
        task_ledger=InMemoryTaskLedgerStore(),
        artifacts=LocalFsArtifactStore(tmp_path / "tiny", max_size_bytes=4),
        conversations=InMemoryConversationStore(),
    )

    class _LargeHandler:
        task_kind = "big_export"

        async def run(self, _uid: str, _pl: dict[str, Any], _ctx: AgentContext, _cb: Any) -> ArtifactResult:
            return ArtifactResult(
                filename="big.bin", mime_type="application/octet-stream", file_path=src, delete_source_after_save=True
            )

    llm = make_mock_llm(lambda _r: make_sse_response([]))
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    ctx = app.create_context(user_id="u1", username="u1", conversation_uid="c_big", mode="default")
    rec = await mgr.submit(handler=_LargeHandler(), task_type="big_export", title="超限导出", payload={}, ctx=ctx)
    final = await mgr.wait_for(rec.task_uid)
    assert final is not None and final.status == "failed"
    assert src.is_file() and src.read_bytes() == b"TOO_LARGE_DATA"
    await mgr.shutdown(grace_seconds=0.05)
    await app.aclose()
    await llm.aclose()


# =====================================================================
# 2. P0-5 SSE 泄漏防护与有界队列取消不死锁
# =====================================================================


async def test_sse_backpressure_queue_cancel_and_cleanup_no_deadlock() -> None:
    """验证有界队列满时取消消费者绝不死锁，且早退确定性关闭上游并清空 _local_wake。"""
    with pytest.raises(ValueError):
        async for _ in frames_to_sse_with_heartbeat(_empty_aiter(), heartbeat_interval_seconds=1.0, max_queue_size=0):
            pass

    closed_fast = False
    closed_hb = False

    async def _fast_gen() -> AsyncIterator[SseEventFrame]:
        nonlocal closed_fast
        try:
            yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="a"))
            yield SseEventFrame(event="content_delta", seq=2, payload=ContentDeltaPayload(seq=2, delta="b"))
        finally:
            closed_fast = True

    fast_stream = cast(
        AsyncGenerator[str, None],
        frames_to_sse_with_heartbeat(_fast_gen(), heartbeat_interval_seconds=None),
    )
    assert "data:" in await fast_stream.__anext__()
    await fast_stream.aclose()
    assert closed_fast is True

    async def _infinite_gen() -> AsyncIterator[SseEventFrame]:
        nonlocal closed_hb
        seq = 1
        try:
            while True:
                yield SseEventFrame(event="content_delta", seq=seq, payload=ContentDeltaPayload(seq=seq, delta="x"))
                seq += 1
                await asyncio.sleep(0)
        finally:
            closed_hb = True

    hb_stream = cast(
        AsyncGenerator[str, None],
        frames_to_sse_with_heartbeat(_infinite_gen(), heartbeat_interval_seconds=0.5, max_queue_size=1),
    )
    assert "data:" in await hb_stream.__anext__()
    await asyncio.sleep(0.05)
    await asyncio.wait_for(hb_stream.aclose(), timeout=0.5)
    assert closed_hb is True

    class _IdleRedis:
        def __init__(self) -> None:
            self.hashes: dict[str, dict[str, str]] = {}

        async def hgetall(self, k: str) -> dict[str, str]:
            return dict(self.hashes.get(k, {}))

        async def xrange(self, _k: str, *, min: str = "-", max: str = "+", count: int = 200) -> list[Any]:
            _ = (min, max, count)
            return []

    idle = _IdleRedis()
    idle.hashes["agent:run:r_wake:meta"] = {
        "run_id": "r_wake",
        "conversation_uid": "c_wake",
        "user_id": "u1",
        "status": "running",
    }
    broker = RedisStreamBroker(
        RedisBrokerConnection(redis_client=idle), config=RedisBrokerConfig(heartbeat_interval_seconds=0.05)
    )
    sse = cast(AsyncGenerator[str, None], broker.subscribe_sse("r_wake"))
    assert await sse.__anext__() == ": ping\n\n"
    await asyncio.wait_for(sse.aclose(), timeout=0.5)
    assert broker._local_wake == {}


async def _empty_aiter() -> AsyncIterator[SseEventFrame]:
    if False:
        yield  # pragma: no cover


# =====================================================================
# 3. P0-2 / P0-3 / P0-6 / P1-1..P1-4 Broker 并发、断连退避与终态保护
# =====================================================================


class _FullFakeRedisCluster:
    """支持 EVALSHA/NOSCRIPT、参数记录、Pub/Sub、分段 xrange、xrange/xread 故障注入的 Redis 替身。"""

    def __init__(self) -> None:
        self.strings: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.scripts: dict[str, str] = {}
        self.channels: dict[str, list[asyncio.Queue[dict[str, Any]]]] = {}
        self.evalsha_calls: list[tuple[str, int, tuple[Any, ...]]] = []
        self.script_load_calls = 0
        self.noscript_once = False
        self.xread_calls = 0
        self.xrange_calls = 0
        self.xread_exc: Exception | None = None
        self.xrange_exc: Exception | None = None
        self.xrange_counts: list[int] = []
        self.closed = False
        self.publish_fail_remaining = 0
        self.on_publish_fail: asyncio.Event | None = None
        self._next_id = 0

    def register_script(self, _script: str) -> Any:
        return lambda keys=(), args=(): None

    async def script_load(self, script: str) -> str:
        self.script_load_calls += 1
        sha = f"sha_{len(self.scripts) + 1}"
        self.scripts[sha] = script
        return sha

    async def evalsha(self, sha: str, numkeys: int, *args: Any) -> Any:
        self.evalsha_calls.append((sha, numkeys, args))
        if self.noscript_once:
            self.noscript_once = False
            raise RuntimeError("NOSCRIPT No matching script. Please use EVAL.")
        script = self.scripts.get(sha)
        if script is None:
            raise RuntimeError("NOSCRIPT No matching script")
        return await self.eval(script, numkeys, *args)

    async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
        if "HINCRBY" in script:
            if self.publish_fail_remaining > 0:
                self.publish_fail_remaining -= 1
                if self.on_publish_fail is not None:
                    self.on_publish_fail.set()
                raise ConnectionError("模拟终态发布故障")
            keys = args[:numkeys]
            argv = args[numkeys:]
            meta_k, stream_k = str(keys[0]), str(keys[1])
            ev, prefix, suffix, rid, now_iso = (str(argv[i]) for i in range(5))
            h = self.hashes.setdefault(meta_k, {})
            seq = int(h.get("last_seq", "0")) + 1
            h["last_seq"] = str(seq)
            h["run_id"] = rid
            h["updated_at"] = now_iso
            self._next_id += 1
            eid = f"{self._next_id}-0"
            self.streams.setdefault(stream_k, []).append(
                (eid, {"event": ev, "seq": str(seq), "payload": f"{prefix}{seq}{suffix}"})
            )
            return seq
        if "EXISTS" in script and "HSET" in script:
            meta_k = str(args[0])
            if meta_k in self.hashes:
                return 0
            argv = args[numkeys:]
            mapping: dict[str, str] = {}
            for i in range(1, len(argv), 2):
                mapping[str(argv[i])] = str(argv[i + 1])
            self.hashes[meta_k] = mapping
            return 1
        if "EXPIRE" in script and "GET" in script:
            key, expected = str(args[0]), str(args[1])
            return 1 if self.strings.get(key) == expected else 0
        key, expected = str(args[0]), str(args[1])
        if self.strings.get(key) == expected:
            self.strings.pop(key, None)
            return 1
        return 0

    async def set(self, k: str, v: Any, *, nx: bool = False, ex: int | None = None) -> bool:
        _ = ex
        if nx and k in self.strings:
            return False
        self.strings[k] = str(v)
        return True

    async def get(self, k: str) -> str | None:
        return self.strings.get(k)

    async def hset(self, k: str, mapping: dict[str, str] | None = None) -> int:
        if mapping:
            self.hashes.setdefault(k, {}).update(mapping)
        return 1

    async def hget(self, k: str, field: str) -> str | None:
        return self.hashes.get(k, {}).get(field)

    async def hgetall(self, k: str) -> dict[str, str]:
        return dict(self.hashes.get(k, {}))

    async def expire(self, _k: str, _ttl: int) -> bool:
        return True

    async def publish(self, channel: str, message: str) -> int:
        subs = list(self.channels.get(channel, ()))
        for q in subs:
            q.put_nowait({"type": "message", "channel": channel, "data": message})
        return len(subs)

    def pubsub(self) -> Any:
        cluster = self

        class _FakePubSub:
            def __init__(self) -> None:
                self._queues: dict[str, asyncio.Queue[dict[str, Any]]] = {}

            async def subscribe(self, channel: str) -> None:
                q: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
                self._queues[channel] = q
                cluster.channels.setdefault(channel, []).append(q)

            async def get_message(
                self, ignore_subscribe_messages: bool = True, timeout: float = 0.1
            ) -> dict[str, Any] | None:
                _ = ignore_subscribe_messages
                if not self._queues:
                    await asyncio.sleep(timeout)
                    return None
                q = next(iter(self._queues.values()))
                try:
                    return await asyncio.wait_for(q.get(), timeout=timeout)
                except asyncio.TimeoutError:
                    return None

            async def unsubscribe(self, channel: str) -> None:
                q = self._queues.pop(channel, None)
                if q is not None and channel in cluster.channels and q in cluster.channels[channel]:
                    cluster.channels[channel].remove(q)

            async def aclose(self) -> None:
                self._queues.clear()

        return _FakePubSub()

    async def xrange(
        self, k: str, *, min: str = "-", max: str = "+", count: int = 200
    ) -> list[tuple[str, dict[str, str]]]:
        _ = max
        self.xrange_calls += 1
        self.xrange_counts.append(count)
        if self.xrange_exc is not None:
            raise self.xrange_exc
        items = self.streams.get(k, [])
        if min == "-":
            return list(items[:count])
        anchor = int(min[1:].split("-")[0]) if min.startswith("(") else int(min.split("-")[0])
        return [(eid, f) for eid, f in items if int(eid.split("-")[0]) > anchor][:count]

    async def xread(self, _streams: dict[str, str], count: int | None = None, block: int | None = None) -> Any:
        _ = (count, block)
        self.xread_calls += 1
        if self.xread_exc is not None:
            raise self.xread_exc
        await asyncio.sleep(0.05)
        return []

    async def aclose(self) -> None:
        self.closed = True


async def test_redis_broker_backoff_pubsub_evalsha_xrange_lru_finalize_and_url_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """全面验证 xrange/xread 统一退避、Pub/Sub、EVALSHA 真实参数校验、分段 xrange、LRU 与 mock aioredis 关闭。"""
    # 1a. xrange 断连不崩流且指数退避（0.22s 内 2 <= calls <= 3）
    rds_xr = _FullFakeRedisCluster()
    rds_xr.xrange_exc = ConnectionError("xrange down")
    rds_xr.hashes["agent:run:r_xr:meta"] = {
        "run_id": "r_xr",
        "conversation_uid": "c_xr",
        "user_id": "u1",
        "status": "running",
    }
    broker_xr = RedisStreamBroker(
        RedisBrokerConnection(redis_client=rds_xr), config=RedisBrokerConfig(poll_interval_seconds=0.05)
    )

    async def _consume_xr() -> None:
        async for _ in broker_xr.subscribe("r_xr"):
            pass

    t_xr = asyncio.create_task(_consume_xr())
    await asyncio.sleep(0.22)
    assert not t_xr.done()
    t_xr.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t_xr
    assert 2 <= rds_xr.xrange_calls <= 3

    # 1b. xread 异常指数退避（0.22s 内 2 <= calls <= 3）
    rds_bo = _FullFakeRedisCluster()
    rds_bo.xread_exc = ConnectionError("xread down")
    rds_bo.hashes["agent:run:r_bo:meta"] = {
        "run_id": "r_bo",
        "conversation_uid": "c_bo",
        "user_id": "u1",
        "status": "running",
    }
    broker_bo = RedisStreamBroker(
        RedisBrokerConnection(redis_client=rds_bo), config=RedisBrokerConfig(poll_interval_seconds=0.05)
    )

    async def _consume_bo() -> None:
        async for _ in broker_bo.subscribe("r_bo"):
            pass

    t_bo = asyncio.create_task(_consume_bo())
    await asyncio.sleep(0.22)
    assert not t_bo.done()
    t_bo.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t_bo
    assert 2 <= rds_bo.xread_calls <= 3

    # 2. 双 Worker Pub/Sub + EVALSHA/NOSCRIPT 参数校验 + 分段 xrange 尾排空
    shared_rds = _FullFakeRedisCluster()
    worker_a = RedisStreamBroker(
        RedisBrokerConnection(redis_client=shared_rds),
        config=RedisBrokerConfig(cancel_grace_seconds=0.02, xrange_batch_size=2),
    )
    worker_b = RedisStreamBroker(
        RedisBrokerConnection(redis_client=shared_rds),
        config=RedisBrokerConfig(cancel_grace_seconds=0.02, xrange_batch_size=2),
    )
    started = asyncio.Event()

    async def _long_runner(rid: str) -> AsyncIterator[SseEventFrame]:
        started.set()
        for i in range(1, 6):
            yield SseEventFrame(event="content_delta", seq=i, payload=ContentDeltaPayload(seq=i, delta=f"p{i}"))
        await asyncio.sleep(5)
        yield SseEventFrame(event="done", seq=6, payload=DonePayload(seq=6, finish_reason="stop"))

    rid = await worker_a.start_run(conversation_uid="c_pub", user_id="u1", runner_factory=_long_runner, run_id="r_dup")
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await asyncio.sleep(0.02)

    with pytest.raises(RunConflictError) as conflict_exc:
        await worker_a.start_run(conversation_uid="c_other", user_id="u1", runner_factory=_long_runner, run_id="r_dup")
    assert conflict_exc.value.status_code == 409

    # 注入 NOSCRIPT 并核验 evalsha 收到的 KEYS/ARGV 真实结构
    shared_rds.noscript_once = True
    await worker_a.publish(
        rid,
        SseEventFrame(event="content_delta", seq=99, payload=ContentDeltaPayload(seq=99, delta="ns")),
    )
    assert len(shared_rds.evalsha_calls) >= 2 and shared_rds.script_load_calls >= 2
    # 发布事件脚本仅操作同槽 meta/events（2 键），active_key 改为紧随其后的独立续期脚本
    _sha_pub, numkeys_pub, eval_args_pub = shared_rds.evalsha_calls[-2]
    assert numkeys_pub == 2
    assert eval_args_pub[0] == "agent:run:r_dup:meta"
    assert eval_args_pub[1] == "agent:run:r_dup:events"
    assert eval_args_pub[2] == "content_delta"
    assert eval_args_pub[5] == "r_dup"
    _sha_ren, numkeys_ren, eval_args_ren = shared_rds.evalsha_calls[-1]
    assert numkeys_ren == 1
    assert eval_args_ren[0] == "agent:run:conv:c_pub:active_run"
    assert eval_args_ren[1] == "r_dup"

    # 验证 is_noscript_error 追溯 __cause__ 链
    wrapped = RuntimeError("outer")
    wrapped.__cause__ = RuntimeError("NOSCRIPT cache flushed")
    assert is_noscript_error(wrapped) is True

    t0 = time.monotonic()
    assert await worker_b.cancel_run(rid, user_id="u1") is True
    await asyncio.sleep(0.05)
    meta = await worker_a.get_meta(rid)
    assert meta is not None and meta.status == "cancelled"
    assert (time.monotonic() - t0) < 0.25

    all_frames = [f async for f in worker_b.subscribe(rid)]
    assert len(all_frames) >= 6
    assert all(c == 2 for c in shared_rds.xrange_counts)

    # 3. _conv_by_run LRU 上限 4096
    for i in range(4105):
        worker_a._set_conv_cache(f"r_{i}", f"c_{i}")
    assert len(worker_a._conv_by_run) == 4096 and "r_0" not in worker_a._conv_by_run

    # 4. shutdown 仅关闭内部 _url_client（mock aioredis.from_url，零真实连接泄漏）
    await worker_a.shutdown()
    await worker_b.shutdown()
    assert shared_rds.closed is False

    fake_url_client = _FullFakeRedisCluster()
    fake_aioredis = types.ModuleType("redis.asyncio")
    fake_aioredis.from_url = lambda _url, **_kw: fake_url_client  # type: ignore[attr-defined]
    fake_redis_pkg = types.ModuleType("redis")
    fake_redis_pkg.asyncio = fake_aioredis  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "redis", fake_redis_pkg)
    monkeypatch.setitem(sys.modules, "redis.asyncio", fake_aioredis)
    url_broker = RedisStreamBroker(
        RedisBrokerConnection(redis_url="redis://mock-only/0"), config=RedisBrokerConfig(auto_fallback=False)
    )
    await url_broker.shutdown()
    assert fake_url_client.closed is True and url_broker._url_client is None

    # 5. _finalize_redis_run 终态发布 3 次全失败仍更新 meta 状态并释放锁
    fail_rds = _FullFakeRedisCluster()
    fail_rds.publish_fail_remaining = 10
    fail_broker = RedisStreamBroker(RedisBrokerConnection(redis_client=fail_rds))

    async def _boom_runner(_rid: str) -> AsyncIterator[SseEventFrame]:
        raise RuntimeError("驱动崩了")
        if False:
            yield  # pragma: no cover

    fid = await fail_broker.start_run(conversation_uid="c_fail", user_id="u1", runner_factory=_boom_runner)
    await asyncio.sleep(0.25)
    f_meta = await fail_broker.get_meta(fid)
    assert f_meta is not None and f_meta.status == "failed" and f_meta.error_message == "驱动崩了"
    assert await fail_broker.get_active_run_id("c_fail") is None


async def test_broker_p0_watcher_cancel_terminal_protection_provider_pin_and_pubsub_close() -> None:
    """P0-2/P0-3/P1-2/P1-4 回归：watcher 挂起取消零锁泄漏、saw_terminal 后不覆写、provider 透传与 pubsub 关闭。"""
    # 1. P0-2: _resolve_sub_client 挂起期间被取消，活跃锁、_local_runs、meta 状态均完整收口
    rds_hang = _FullFakeRedisCluster()
    entered_sub = asyncio.Event()

    async def _hang_sub_provider() -> Any:
        entered_sub.set()
        await asyncio.sleep(5)
        return None

    b_hang = RedisStreamBroker(RedisBrokerConnection(redis_client=rds_hang, sub_redis_provider=_hang_sub_provider))

    async def _noop_runner(_rid: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid_h = await b_hang.start_run(conversation_uid="c_watch_hang", user_id="u1", runner_factory=_noop_runner)
    await asyncio.wait_for(entered_sub.wait(), timeout=2.0)
    assert await b_hang.cancel_run(rid_h, user_id="u1") is True
    assert await b_hang.get_active_run_id("c_watch_hang") is None
    assert rid_h not in b_hang._local_runs and rid_h not in b_hang._local_tasks
    meta_h = await b_hang.get_meta(rid_h)
    assert meta_h is not None and meta_h.status == "cancelled"

    # 2. P0-3: saw_terminal=True 后触发 CancelledError，Memory 与 Redis 均不覆写已落盘 completed 终态
    mem_b = InMemoryRunBroker()
    fin_done = asyncio.Event()

    async def _done_then_cancel(_rid: str) -> AsyncIterator[SseEventFrame]:
        fin_done.set()
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    # 直接验证 RedisStreamBroker: _finalize_redis_run 落盘 completed 后，即使 cancel task 亦保持 completed
    rds_term = _FullFakeRedisCluster()
    provider_calls = 0

    def _flaky_provider() -> Any:
        nonlocal provider_calls
        provider_calls += 1
        # P1-4: start_run 获取客户端后，即便 provider 后续瞬时返回 None，终态发布仍透传原 client 不误进 fallback
        return rds_term if provider_calls == 1 else None

    b_term = RedisStreamBroker(
        RedisBrokerConnection(redis_provider=_flaky_provider), config=RedisBrokerConfig(auto_fallback=True)
    )
    rid_t = await b_term.start_run(conversation_uid="c_term_pin", user_id="u1", runner_factory=_done_then_cancel)
    await asyncio.wait_for(fin_done.wait(), timeout=2.0)
    await asyncio.sleep(0.05)
    t_meta = await b_term.get_meta(rid_t)
    assert t_meta is not None or rds_term.hashes.get(f"agent:run:{rid_t}:meta", {}).get("status") == "completed"
    assert rds_term.hashes[f"agent:run:{rid_t}:meta"]["status"] == "completed"
    assert rid_t not in b_term._fallback_run_ids

    rid_mt = await mem_b.start_run(conversation_uid="c_mem_term", user_id="u1", runner_factory=_done_then_cancel)
    await asyncio.sleep(0.05)
    assert (await mem_b.get_meta(rid_mt)).status == "completed"  # type: ignore[union-attr]
    # 模拟对已落盘任务补触发取消，终态保持 completed
    assert await mem_b.cancel_run(rid_mt) is False
    assert (await mem_b.get_meta(rid_mt)).status == "completed"  # type: ignore[union-attr]

    # 2b. P1-NEW-1 回归：正在执行 finalize_redis_run 退避重试期间注入 driver_task.cancel()，
    # 依赖 shield=True 终态仍落稳为 completed 且活跃锁释放，绝不僵死 "running" 或被覆写为 "cancelled"
    rds_fin_cancel = _FullFakeRedisCluster()
    hit_backoff = asyncio.Event()
    rds_fin_cancel.publish_fail_remaining = 1
    rds_fin_cancel.on_publish_fail = hit_backoff
    b_fin_cancel = RedisStreamBroker(RedisBrokerConnection(redis_client=rds_fin_cancel))

    async def _done_for_shield(_rid: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(event="done", seq=1, payload=DonePayload(seq=1, finish_reason="stop"))

    rid_fc = await b_fin_cancel.start_run(
        conversation_uid="c_fin_shield", user_id="u1", runner_factory=_done_for_shield
    )
    await asyncio.wait_for(hit_backoff.wait(), timeout=2.0)
    driver_fc = b_fin_cancel._local_tasks.get(rid_fc)
    assert driver_fc is not None and not driver_fc.done()
    driver_fc.cancel()
    await asyncio.sleep(0.15)
    fc_meta = await b_fin_cancel.get_meta(rid_fc)
    assert fc_meta is not None and fc_meta.status == "completed"
    assert await b_fin_cancel.get_active_run_id("c_fin_shield") is None

    # 3. P1-2: watch_remote_cancel 中 unsubscribe 抛 CancelledError 时 aclose() 仍必执行
    closed_ps = False

    class _CancelUnsubPubSub:
        async def subscribe(self, _ch: str) -> None:
            return None

        async def get_message(self, **_kw: Any) -> Any:
            await asyncio.sleep(5)
            return None

        async def unsubscribe(self, _ch: str) -> None:
            raise asyncio.CancelledError("unsub cancelled")

        async def aclose(self) -> None:
            nonlocal closed_ps
            closed_ps = True

    class _SubCli:
        def pubsub(self) -> Any:
            return _CancelUnsubPubSub()

        async def get(self, _k: str) -> None:
            return None

    stop_ev = asyncio.Event()
    wt = asyncio.create_task(
        watch_remote_cancel(
            run_id="r_ps",
            channel="ch",
            cancel_key="ck",
            main_client=_SubCli(),
            sub_client=_SubCli(),
            driver_task=asyncio.current_task(),  # type: ignore[arg-type]
            stop_event=stop_ev,
            grace_seconds=0.01,
            on_cancelled=lambda: None,
        )
    )
    await asyncio.sleep(0.02)
    stop_ev.set()
    wt.cancel()
    with pytest.raises(asyncio.CancelledError):
        await wt
    assert closed_ps is True


async def test_inmemory_broker_ring_buffer_conflict_and_grace_cancel() -> None:
    """验证 InMemoryRunBroker deque 有界缓冲保留尾帧 [6, 7, 8]、重复 run_id(409) 与 active_run_ids()。"""
    broker = InMemoryRunBroker(max_frames_per_run=3, cancel_grace_seconds=0.05)

    async def _burst_runner(_rid: str) -> AsyncIterator[SseEventFrame]:
        for i in range(1, 8):
            yield SseEventFrame(event="content_delta", seq=i, payload=ContentDeltaPayload(seq=i, delta=str(i)))
        yield SseEventFrame(event="done", seq=8, payload=DonePayload(seq=8, finish_reason="stop"))

    rid = await broker.start_run(conversation_uid="c_ring", user_id="u1", runner_factory=_burst_runner, run_id="mem_1")
    assert rid in broker.active_run_ids()
    with pytest.raises(RunConflictError) as exc_info:
        await broker.start_run(conversation_uid="c_other", user_id="u1", runner_factory=_burst_runner, run_id="mem_1")
    assert exc_info.value.status_code == 409

    # 等生产任务自然结束后再订阅回放，精确验证 deque(maxlen=3) 仅保留尾帧 [6, 7, 8]
    await asyncio.sleep(0.05)
    frames = [f async for f in broker.subscribe(rid, after_seq=0)]
    assert [f.seq for f in frames] == [6, 7, 8]
    assert frames[-1].event == "done"

    async def _hang(_rid: str) -> AsyncIterator[SseEventFrame]:
        yield SseEventFrame(event="content_delta", seq=1, payload=ContentDeltaPayload(seq=1, delta="start"))
        await asyncio.sleep(5)

    cid_h = await broker.start_run(conversation_uid="c_hang", user_id="u1", runner_factory=_hang)
    await asyncio.sleep(0.01)
    assert await broker.cancel_run(cid_h, user_id="u1") is True
    assert await broker.get_active_run_id("c_hang") is None
    meta_h = await broker.get_meta(cid_h)
    assert meta_h is not None and meta_h.status == "cancelled"


# =====================================================================
# 4. 两层正交收口、审计防互卸/GC、超时审计、P1 修复与 M29/M30 适配
# =====================================================================


async def test_orthogonal_runner_owner_isolation_audit_gc_and_timeout_audit() -> None:
    """验证默认常量、runner 注入、user_id 校验、审计防互卸/GC、未启动超时补审计与 handler=None 不 pop。"""
    assert DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT is False
    app = AgentRuntimeApp(llm=None)
    app.register_mode(ModeSpec(name="default", system_prompt="sys"))
    convs = InMemoryConversationStore()
    audits = InMemoryAuditStore()
    assert isinstance(audits, BatchToolAuditWritePort)
    assert (
        len(
            await record_tool_audits_batch(
                audits,
                [
                    ToolAuditRecord(
                        audit_uid="aud_m31",
                        run_id="r1",
                        conversation_uid="c1",
                        user_id="u1",
                        mode="default",
                        step_id="s1",
                        phase="act_tools",
                        tool_name="t1",
                        status="ok",
                        ok=True,
                    )
                ],
            )
        )
        == 1
    )

    # 多实例 TurnRunner 共享 (app, audits) 不互卸 + GC 回收自动卸载
    r_keep = TurnRunner(
        app=app, ports=TurnPorts(history=convs, audits=audits), config=TurnRunnerConfig(history_limit=12)
    )
    r_drop = TurnRunner(
        app=app, ports=TurnPorts(history=convs, audits=audits), config=TurnRunnerConfig(history_limit=12)
    )
    await r_drop.shutdown()
    r_gc: TurnRunner | None = TurnRunner(
        app=app, ports=TurnPorts(history=convs, audits=audits), config=TurnRunnerConfig(history_limit=12)
    )
    del r_gc
    gc.collect()
    llm_audit = make_mock_llm(lambda _r: make_sse_response([]))
    await app.registry.emit_audit_event(
        ToolAuditEvent(tool_name="gc_check", status="ok", latency_ms=1),
        app.create_context(user_id="u1", username="u1", mode="default", llm=llm_audit),
    )
    await llm_audit.aclose()
    assert len(await audits.list_tool_audits(user_id="u1")) == 2  # aud_m31 + gc_check（仅 r_keep 存活）

    coord = TurnLifecycleCoordinator(broker=InMemoryRunBroker(), runner=r_keep)
    assert coord.runner is r_keep and coord.persist_empty_deliverable_assistant is False
    assert isinstance(r_keep.context_loader, CanonicalHistoryLoader)
    coord.history_limit = 25
    assert r_keep.history_limit == 25 and r_keep.context_loader.history_limit == 25
    with pytest.raises(ValueError):
        coord.history_limit = -1

    # P1-8: user_id 拒 bool/空串/纯空白，兼容 0 / "0"
    for bad_uid in (True, "", "   "):
        with pytest.raises(ValueError):
            await convs.create_conversation("c_bad_uid", user_id=bad_uid)
    await convs.create_conversation("c_zero_uid", user_id=0)
    assert await convs.get_conversation("c_zero_uid", user_id="0") is not None

    # 无预建会话首次带 user_id 写入绑定后跨用户拒访问
    m = CanonicalMessage(id="m_bind", role="user", blocks=[TextBlock(text="私有消息")])
    await convs.append_messages("c_implicit", [m], user_id="owner_1")
    with pytest.raises(ConversationAccessError):
        await convs.get_recent_messages("c_implicit", user_id="intruder_2")
    with pytest.raises(ConversationAccessError):
        await convs.append_messages("c_implicit", [m], user_id="intruder_2")
    with pytest.raises(ConversationAccessError):
        await convs.create_conversation("c_implicit", user_id="intruder_2")

    # P1-5: 流在 _flush_assistant 尚未执行前被超时打断（_final_audit is None），仍必须补记 TURN_TIMEOUT 审计
    async def _slow_enter(*_a: Any, **_kw: Any) -> AsyncIterator[SseEventFrame]:
        await asyncio.sleep(5)
        yield EventToFrameMapper().done(finish_reason="stop")

    app_to = AgentRuntimeApp(llm=None)
    app_to.register_mode(ModeSpec(name="default", system_prompt="sys"))
    app_to.run_turn = _slow_enter  # type: ignore[method-assign]
    aud_to = InMemoryAuditStore()
    c_to = TurnLifecycleCoordinator(
        app=app_to, broker=InMemoryRunBroker(), ports=TurnPorts(history=convs, audits=aud_to)
    )
    _, rid_to = await c_to.start_turn(conversation_uid="c_to_audit", message="hi", user_id="u1", timeout_seconds=0.05)
    to_frames = [f async for f in c_to.stream_frames(rid_to)]
    assert to_frames[-1].event == "done" and to_frames[-1].payload.reason_detail == "TURN_TIMEOUT"  # type: ignore[union-attr]
    assert any(a.error_code == "TURN_TIMEOUT" for a in await aud_to.list_turn_audits(conversation_uid="c_to_audit"))
    await c_to.shutdown()
    await app_to.aclose()

    # handler is None 时绝不提前 pop dispatch_payload_store
    await app.dispatch_payload_store.stash("tsk_keep", {"secret": "must_survive"})

    class _DummyJobs:
        async def submit(self, **_kw: Any) -> None:
            raise AssertionError("unreachable")

        async def shutdown(self, *, grace_seconds: float = 5.0) -> None:
            _ = grace_seconds

    r_keep.jobs = _DummyJobs()  # type: ignore[assignment]
    sess = RunnerExecutionSession(
        r_keep,
        identity=SessionIdentity(
            run_id="r_pop",
            conversation_uid="c_pop",
            user_id="owner_1",
            username="owner_1",
            mode="default",
            principal="owner_1",
        ),
        options=SessionRunOptions(
            turn_input=TurnInput(message="hi", mode="default"),
            is_cancelled=None,
            before_step=None,
            on_step_persisted=None,
        ),
    )
    await sess._dispatch_async_task(
        AsyncTaskCreatedPayload(seq=1, task_uid="tsk_keep", task_type="missing_exec", title="无执行器", status="queued")
    )
    assert await app.dispatch_payload_store.pop("tsk_keep") == {"secret": "must_survive"}

    hitl = HitlRequestPayload(
        request_id="approval_call_xyz",
        kind="approval",
        prompt="确认",
        metadata={"toolCallId": "meta_call_1"},
    )
    assert extract_paused_call_id(hitl, None) == "meta_call_1"

    await coord.shutdown()
    await app.aclose()


async def test_scheduler_dst_half_hour_stop_pool_cleanup_hitl_5argv_and_m29_mapper() -> None:
    """验证普通+半小时 DST 回拨（Lord Howe）、ScheduleRunner.stop、引用清理、HITL 5-ARGV 与 M29/M30 mapper。"""
    # 1. DST 春季缺失时间跳过（America/New_York 2026-03-08 02:30）
    ny = ZoneInfo("America/New_York")
    spring_next = compute_next_cron_run(
        "30 2 * * *", datetime(2026, 3, 8, 6, 0, tzinfo=timezone.utc), tz_name="America/New_York"
    )
    assert spring_next.astimezone(ny).strftime("%Y-%m-%d %H:%M") == "2026-03-09 02:30"

    # 秋季 1 小时回拨（America/New_York 2026-11-01 01:30 EDT -> EST）
    fall_first = compute_next_cron_run(
        "30 1 * * *", datetime(2026, 11, 1, 5, 0, tzinfo=timezone.utc), tz_name="America/New_York"
    )
    assert fall_first == datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc)
    assert compute_next_cron_run("30 1 * * *", fall_first, tz_name="America/New_York") == datetime(
        2026, 11, 1, 6, 30, tzinfo=timezone.utc
    )

    # P1-10: 半小时 DST 回拨（Australia/Lord_Howe 2026-04-05 01:45 LHST+11:00 -> LHST+10:30）
    lh_first = compute_next_cron_run(
        "45 1 * * *", datetime(2026, 4, 4, 14, 30, tzinfo=timezone.utc), tz_name="Australia/Lord_Howe"
    )
    lh_second = compute_next_cron_run("45 1 * * *", lh_first, tz_name="Australia/Lord_Howe")
    assert lh_first == datetime(2026, 4, 4, 14, 45, tzinfo=timezone.utc)
    assert lh_second == datetime(2026, 4, 4, 15, 15, tzinfo=timezone.utc)

    # ScheduleRunner.stop 显式取消并释放锁
    store = InMemoryScheduleStore()
    await store.upsert_job(
        ScheduledJobRecord(
            job_uid="j_dst",
            name="hang",
            interval_seconds=60,
            next_run_at=datetime.now(timezone.utc) - timedelta(seconds=1),
            prompt="hi",
        )
    )
    entered = asyncio.Event()

    async def _hang_trigger(_job: ScheduledJobRecord) -> None:
        entered.set()
        await asyncio.sleep(5)

    sched = ScheduleRunner(store=store, trigger_fn=_hang_trigger, poll_interval_seconds=30.0)
    sched.start()
    await asyncio.wait_for(entered.wait(), timeout=2.0)
    await asyncio.wait_for(sched.stop(grace_seconds=0.0), timeout=0.5)
    assert await store.acquire_due_lock("j_dst", "other_worker", ttl_seconds=10) is True

    # 2. BackgroundTaskPool._cleanup 引用比对
    pool = BackgroundTaskPool()
    old_done = asyncio.Event()
    new_hold = asyncio.Event()
    old_t = pool.spawn("same_uid", old_done.wait())
    new_t = pool.spawn("same_uid", new_hold.wait())
    old_done.set()
    await old_t
    await asyncio.sleep(0)
    assert pool.tasks.get("same_uid") is new_t
    new_hold.set()
    await new_t

    # 3. HitlDraft max_revisions=0 + Redis EVALSHA 5-ARGV 顺序校验
    mem_hitl = InMemoryHitlDraftStore()
    d0 = HitlDraft(
        draft_id="d_zero",
        task_kind="excel",
        tool_name="export",
        user_id="u1",
        conversation_uid="c1",
        mode="data",
        max_revisions=0,
    )
    assert (await mem_hitl.save(d0)).max_revisions == 0
    assert (await mem_hitl.get("d_zero")).max_revisions == 0  # type: ignore[union-attr]

    class _EvalShaHitlRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}
            self.scripts: dict[str, str] = {}
            self.last_evalsha_args: tuple[int, tuple[Any, ...]] | None = None

        async def set(self, k: str, v: str, *, ex: int | None = None) -> None:
            _ = ex
            self.kv[k] = v

        async def get(self, k: str) -> str | None:
            return self.kv.get(k)

        async def delete(self, k: str) -> int:
            return 1 if self.kv.pop(k, None) is not None else 0

        async def script_load(self, script: str) -> str:
            self.scripts["s1"] = script
            return "s1"

        async def evalsha(self, _sha: str, numkeys: int, *args: Any) -> Any:
            self.last_evalsha_args = (numkeys, args)
            raw = self.kv.pop(str(args[0]), None)
            return ["OK", raw] if raw else ["ERR", "NOT_FOUND"]

    hitl_rds = _EvalShaHitlRedis()
    rds_hitl = RedisHitlDraftStore(redis_client=hitl_rds)
    assert (await rds_hitl.save(d0)).max_revisions == 0
    consumed_r = await rds_hitl.consume("d_zero", user_id="u1", conversation_uid="c1", mode="data")
    assert consumed_r is not None and consumed_r.max_revisions == 0
    assert hitl_rds.last_evalsha_args is not None
    numk, argv_all = hitl_rds.last_evalsha_args
    assert numk == 1 and len(argv_all) == 6
    assert argv_all[1:5] == ("u1", "c1", "1", "data")
    assert float(argv_all[5]) > 0

    # 4. M29/M30 mapper 适配校验
    tbl = to_protocol_table(
        {
            "columns": ["a"],
            "rows": [[1]],
            "exportTicket": "tk_1",
            "spaceCode": "org_1",
            "space_name": "财务",
            "metadata": {"custom": True},
        },
        "t1",
    )
    assert set(tbl.keys()) == {
        "tableId",
        "title",
        "columns",
        "rows",
        "totalRows",
        "truncated",
        "maskedColumns",
        "metadata",
    }
    assert tbl["metadata"] == {"custom": True, "exportTicket": "tk_1", "scopeCode": "org_1", "scopeName": "财务"}
    assert to_protocol_table({"columns": ["a"], "rows": [], "exportTicket": None}, "t2")["metadata"] == {}
    em_sig = inspect.signature(EventToFrameMapper.evidence_meta)
    assert "sql_trace" not in em_sig.parameters
    assert set(em_sig.parameters.keys()) == {"self", "citations", "metadata"}


# =====================================================================
# 5. 静态门禁：零 getattr、PEP 420、全 src 单文件 < 800 LOC
# =====================================================================


def test_static_architecture_gates_zero_getattr_pep420_and_loc() -> None:
    """强制核验零 getattr/__getattr__、PEP 420 命名空间、清理旧文件及单文件 < 800 LOC。"""
    root = Path(__file__).resolve().parent.parent / "src" / "tidaltolabs"
    assert not (root / "__init__.py").exists(), "PEP 420 禁在 src/tidaltolabs/ 放置 __init__.py"
    pkg_dir = root / "agent_runtime"
    py_files = sorted(pkg_dir.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        text = py_file.read_text(encoding="utf-8")
        assert "getattr(" not in text, f"{py_file} 禁止使用 getattr("
        assert "__getattr__" not in text, f"{py_file} 禁止使用 __getattr__"
        loc = len(text.splitlines())
        assert loc < 800, f"{py_file} 行数 {loc} 超过 800 LOC 硬上限"
    for obsolete in ("service.py", "fastapi.py", "sqlalchemy", "broker.py", "runner.py"):
        assert not (pkg_dir / obsolete).exists()
    pycache = pkg_dir / "__pycache__"
    if pycache.exists():
        for stale in pycache.iterdir():
            assert not stale.name.startswith(("service.", "fastapi.", "broker.", "runner."))
