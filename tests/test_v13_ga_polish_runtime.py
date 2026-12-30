"""v1.3 GA 修瑕回归测试（主包）：R4b _verify_pinned_ref 复用、R5 超管对称性与 role_extractor、R6 流式字节上限。"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace

import pytest

from tidaltolabs.agent_runtime import (
    CanaryRoutingRule,
    CheckpointArchiveError,
    CheckpointIntegrityError,
    CheckpointRecord,
    DefaultCheckpointResolver,
    InMemoryCheckpointStore,
    LocalFsCheckpointArchiveStorage,
    ObjectStorageCheckpointArchiveAdapter,
    PinnedCheckpointRef,
    RuntimeRoutingPolicy,
    default_is_superadmin,
    resolve_archive_bytes_and_verify,
)
from tidaltolabs.agent_runtime.runner._checkpoint_helper import (
    _verify_pinned_ref,
    find_paused_checkpoint_pin,
)


@pytest.mark.asyncio
async def test_r4_verify_pinned_ref_reuses_resolver_method_and_falls_back() -> None:
    """R4b：_verify_pinned_ref 优先复用 resolver.verify_pinned_checkpoint，缺失时回退 store.get。"""
    store = InMemoryCheckpointStore()
    rec = CheckpointRecord(runtime_key="rt", checkpoint_id="ckpt_1", bundle={"k": "v"})
    await store.put(rec)
    pin = PinnedCheckpointRef(
        runtime_key="rt",
        checkpoint_id="ckpt_1",
        checkpoint_sha=rec.content_sha256,
        tenant_scope="global",
        source="pinned_resume",
    )

    calls: list[PinnedCheckpointRef] = []

    class _ResolverWithVerify:
        def __init__(self) -> None:
            self.store = store

        async def verify_pinned_checkpoint(self, pinned: PinnedCheckpointRef) -> CheckpointRecord:
            calls.append(pinned)
            return rec

    r_verify = _ResolverWithVerify()
    verified = await _verify_pinned_ref(store, pin, tenant_scope="global", resolver=r_verify)  # type: ignore[arg-type]
    assert verified.record == rec
    assert len(calls) == 1

    # find_paused_checkpoint_pin 也必须把 resolver 传入 _verify_pinned_ref
    hitl_pins: OrderedDict[tuple[str, str], PinnedCheckpointRef] = OrderedDict({("conv1", "req1"): pin})
    resumed = await find_paused_checkpoint_pin(
        history=None,
        resolver=r_verify,  # type: ignore[arg-type]
        hitl_pins=hitl_pins,
        conversation_uid="conv1",
        user_id="u1",
        request_id="req1",
        fallback_runtime_key="rt",
        tenant_scope="global",
    )
    assert resumed is not None and resumed.record == rec
    assert len(calls) == 2

    # verify_pinned_checkpoint 抛出的完整性错误不得被吞掉
    class _FailingVerifyResolver:
        store = None

        async def verify_pinned_checkpoint(self, pinned: PinnedCheckpointRef) -> CheckpointRecord:
            raise CheckpointIntegrityError(
                "tampered",
                runtime_key=pinned.runtime_key,
                checkpoint_id=pinned.checkpoint_id,
            )

    with pytest.raises(CheckpointIntegrityError):
        await _verify_pinned_ref(
            store,
            pin,
            tenant_scope="global",
            resolver=_FailingVerifyResolver(),  # type: ignore[arg-type]
        )

    # 未实现 verify_pinned_checkpoint 的旧自定义 resolver 仍通过 store.get 兜底
    class _LegacyResolver:
        def __init__(self) -> None:
            self.store = store

    leg_verified = await _verify_pinned_ref(
        store,
        pin,
        tenant_scope="global",
        resolver=_LegacyResolver(),  # type: ignore[arg-type]
    )
    assert leg_verified.record is not None and leg_verified.record.checkpoint_id == "ckpt_1"


def test_r5_default_is_superadmin_symmetry() -> None:
    """R5a：裸 Mapping 与对象形态在顶层 role/roles/is_superadmin 与 principal 上完全对称。"""
    # 裸 Mapping 顶层检查
    assert default_is_superadmin({"role": "superadmin"}) is True
    assert default_is_superadmin({"role": " SUPER_ADMIN "}) is True
    assert default_is_superadmin({"roles": ["viewer", "superadmin"]}) is True
    assert default_is_superadmin({"is_superadmin": True}) is True
    assert default_is_superadmin({"isSuperadmin": True}) is True
    assert default_is_superadmin({"role": "admin"}) is False
    assert default_is_superadmin({"role": "user", "principal": {"role": "super_admin"}}) is True

    # 对象形态：自身属性与 principal 对称
    assert default_is_superadmin(SimpleNamespace(role="superadmin")) is True
    assert default_is_superadmin(SimpleNamespace(roles=["SUPER_ADMIN"])) is True
    assert default_is_superadmin(SimpleNamespace(is_superadmin=True)) is True
    assert default_is_superadmin(SimpleNamespace(role="user", principal={"role": "superadmin"})) is True
    assert default_is_superadmin(SimpleNamespace(role="user", principal=SimpleNamespace(roles=["super_admin"]))) is True
    assert default_is_superadmin(SimpleNamespace(role="admin", principal={"role": "viewer"})) is False


@pytest.mark.asyncio
async def test_r5_resolver_custom_role_extractor() -> None:
    """R5b：DefaultCheckpointResolver 支持可选 role_extractor 归一化并用于灰度 allow_roles 判定。"""
    store = InMemoryCheckpointStore()
    await store.put(CheckpointRecord(runtime_key="rt", checkpoint_id="c_base", bundle={"v": 0}))
    await store.put(CheckpointRecord(runtime_key="rt", checkpoint_id="c_beta", bundle={"v": 1}))
    await store.set_routing(
        RuntimeRoutingPolicy(
            runtime_key="rt",
            active_checkpoint_id="c_base",
            canary_rules=[CanaryRoutingRule(checkpoint_id="c_beta", allow_roles=["beta_tester"])],
        )
    )

    resolver = DefaultCheckpointResolver(
        store,
        role_extractor=lambda ctx: ctx.get("caller_roles"),
    )
    hit = await resolver.resolve("rt", {"user_id": "u1", "caller_roles": ["  BETA_TESTER  ", ""]})
    assert hit.checkpoint_id == "c_beta" and hit.source == "canary"

    # 显式返回空列表时不得回落 ctx.roles
    miss = await resolver.resolve("rt", {"user_id": "u1", "caller_roles": [], "roles": ["beta_tester"]})
    assert miss.checkpoint_id == "c_base" and miss.source == "active"

    # 返回 None 时回落默认 extract_user_roles(ctx)
    fallback = await resolver.resolve("rt", {"user_id": "u1", "roles": ["beta_tester"]})
    assert fallback.checkpoint_id == "c_beta" and fallback.source == "canary"


@pytest.mark.asyncio
async def test_r6_open_archive_stream_max_bytes_enforcement(tmp_path: Path) -> None:
    """R6：open_archive_stream 在本地文件、对象流式、对象 _raw_get_bytes 三分支均严格前置限流。"""
    payload = b"x" * 2048

    # 1. 本地文件存储
    local = LocalFsCheckpointArchiveStorage(tmp_path / "local")
    uri, _ = await local.put_archive("rt/big.tar.gz", payload)
    with pytest.raises(CheckpointArchiveError):
        async for _ in local.open_archive_stream(uri, chunk_size=1024, max_bytes=100):
            pass
    with pytest.raises(CheckpointArchiveError):
        async for _ in local.open_archive_stream(uri, max_bytes=-1):
            pass
    collected = bytearray()
    async for chunk in local.open_archive_stream(uri, chunk_size=1024, max_bytes=2048):
        collected.extend(chunk)
    assert bytes(collected) == payload

    # 2. 对象存储流式分支（open_stream）：超限立即中断，不拉取后续分片
    pulled_chunks = 0

    class _StreamingBackend:
        async def put_bytes(
            self, key: str, data: bytes, *, content_type: str = "application/octet-stream"
        ) -> None:
            del key, data, content_type
            raise AssertionError("不应调用 put_bytes")

        async def get_bytes(self, key: str) -> bytes:
            del key
            raise AssertionError("流式分支不应回落 get_bytes")

        async def delete_object(self, key: str) -> bool:
            del key
            return False

        async def open_stream(self, key: str, *, chunk_size: int = 1024) -> AsyncIterator[bytes]:
            nonlocal pulled_chunks
            del key, chunk_size
            for _ in range(5):
                pulled_chunks += 1
                yield b"a" * 512

    s_adapter = ObjectStorageCheckpointArchiveAdapter(_StreamingBackend())
    with pytest.raises(CheckpointArchiveError):
        async for _ in s_adapter.open_archive_stream("rt/s.tar.gz", max_bytes=800):
            pass
    assert pulled_chunks == 2

    # 3. 对象存储 _raw_get_bytes 分支：未 yield 任何字节即抛错
    class _BytesOnlyBackend:
        async def put_bytes(
            self, key: str, data: bytes, *, content_type: str = "application/octet-stream"
        ) -> None:
            del key, data, content_type
            raise AssertionError("不应调用 put_bytes")

        async def get_bytes(self, key: str) -> bytes:
            del key
            return payload

        async def delete_object(self, key: str) -> bool:
            del key
            return False

    b_adapter = ObjectStorageCheckpointArchiveAdapter(_BytesOnlyBackend())
    yielded = 0
    with pytest.raises(CheckpointArchiveError):
        async for _ in b_adapter.open_archive_stream("rt/b.tar.gz", max_bytes=100):
            yielded += 1
    assert yielded == 0

    # 4. resolve_archive_bytes_and_verify 对未接收 max_bytes 的自定义外部实现平滑兜底
    class _LegacyArchiveStorage:
        async def put_archive(
            self, key: str, data: bytes, *, content_type: str = "application/gzip"
        ) -> tuple[str, str]:
            del key, data, content_type
            return "mem://a", "0" * 64

        async def open_archive_stream(
            self,
            uri_or_key: str,
            *,
            chunk_size: int = 65536,
            expected_sha256: str | None = None,
        ) -> AsyncIterator[bytes]:
            del uri_or_key, chunk_size, expected_sha256
            yield b"hello"

        async def read_archive_bytes(
            self, uri_or_key: str, *, max_bytes: int = 10, expected_sha256: str | None = None
        ) -> bytes:
            del uri_or_key, max_bytes, expected_sha256
            return b"hello"

        async def read_archive_member(
            self, uri_or_key: str, member_path: str, *, max_bytes: int = 10, expected_sha256: str | None = None
        ) -> bytes:
            del uri_or_key, member_path, max_bytes, expected_sha256
            return b"hello"

        async def exists(self, uri_or_key: str) -> bool:
            del uri_or_key
            return True

    # 故意传入无 max_bytes 形参的旧实现以验证运行时平滑兜底
    data, _ = await resolve_archive_bytes_and_verify(_LegacyArchiveStorage(), "mem://a", max_bytes=16)  # type: ignore[arg-type]
    assert data == b"hello"
    with pytest.raises(CheckpointArchiveError):
        await resolve_archive_bytes_and_verify(_LegacyArchiveStorage(), "mem://a", max_bytes=4)  # type: ignore[arg-type]
