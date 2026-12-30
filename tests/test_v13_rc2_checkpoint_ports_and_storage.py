"""v1.3-rc2 主包测试：归档存储适配器、allow_attributes 灰度、分页计数与 Pin 校验。"""

from __future__ import annotations

import gzip
import io
import json
import tarfile
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from tidaltolabs.agent_runtime import (
    BUILTIN_FALLBACK_CHECKPOINT_ID,
    BUILTIN_FALLBACK_SHA256,
    CanaryRoutingRule,
    CheckpointAccessError,
    CheckpointArchiveError,
    CheckpointArchiver,
    CheckpointArchiveStorage,
    CheckpointIntegrityError,
    CheckpointNotFoundError,
    CheckpointRecord,
    DefaultCheckpointResolver,
    EvolveRunRecord,
    InMemoryCheckpointStore,
    InMemoryEvolveRunStore,
    LocalFsCheckpointArchiveStorage,
    ObjectStorageCheckpointArchiveAdapter,
    PinnedCheckpointRef,
    RuntimeRoutingPolicy,
    StaticDirectoryCheckpointStore,
    default_is_superadmin,
    match_canary_rule,
    resolve_archive_bytes_and_verify,
    verify_checkpoint_store_contract,
    verify_evolve_run_store_contract,
)
from tidaltolabs.agent_runtime import checkpoint_pinning as cp_pin


def _make_sample_archive(tmp_path: Path, name: str = "sample.tar.gz") -> tuple[bytes, str]:
    src = tmp_path / f"src_{name}"
    (src / "surface").mkdir(parents=True, exist_ok=True)
    (src / "patches").mkdir(parents=True, exist_ok=True)
    (src / "manifest.json").write_text(json.dumps({"checkpointId": "ckpt_1"}), encoding="utf-8")
    (src / "surface" / "system.md").write_text("hello prompt", encoding="utf-8")
    (src / "patches" / "01.diff").write_text("--- a\n+++ b\n", encoding="utf-8")
    (src / "eval_report.json").write_text(json.dumps({"gatePassed": True, "score": 0.95}), encoding="utf-8")
    (src / "EVIDENCE.md").write_text("# evidence ok\n", encoding="utf-8")
    out = tmp_path / name
    res = CheckpointArchiver().pack(src, out)
    return out.read_bytes(), res.sha256


class _GenericObjectBackend:
    """模拟最小通用对象存储后端（put / get / get_stream / exists）。"""

    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    async def put(self, key: str, data: bytes, *, content_type: str = "application/gzip") -> None:
        del content_type
        self.data[key] = bytes(data)

    async def get(self, key: str) -> bytes:
        if key not in self.data:
            raise FileNotFoundError(key)
        return self.data[key]

    async def get_stream(self, key: str, *, chunk_size: int = 8) -> AsyncIterator[bytes]:
        raw = await self.get(key)
        for i in range(0, len(raw), max(1, chunk_size)):
            yield raw[i : i + max(1, chunk_size)]

    async def exists(self, key: str) -> bool:
        return key in self.data


class _TypedObjectBackend:
    """模拟 `ObjectStorageBackend`（put_bytes / get_bytes / open_stream）。"""

    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    async def put_bytes(self, key: str, data: bytes, *, content_type: str = "application/octet-stream") -> None:
        del content_type
        self.data[key] = bytes(data)

    async def get_bytes(self, key: str) -> bytes:
        if key not in self.data:
            raise KeyError(key)
        return self.data[key]

    async def open_stream(self, key: str, *, chunk_size: int = 16) -> AsyncIterator[bytes]:
        raw = await self.get_bytes(key)
        for i in range(0, len(raw), chunk_size):
            yield raw[i : i + chunk_size]

    async def delete_object(self, key: str) -> bool:
        return self.data.pop(key, None) is not None


@pytest.mark.asyncio
async def test_local_fs_checkpoint_archive_storage_security_and_member_read(tmp_path: Path) -> None:
    base = tmp_path / "archives"
    storage = LocalFsCheckpointArchiveStorage(base)
    assert isinstance(storage, CheckpointArchiveStorage)

    archive_bytes, expected_sha = _make_sample_archive(tmp_path, "local.tar.gz")
    uri, sha = await storage.put_archive("demo-rt/ckpt_1.tar.gz", archive_bytes)
    assert sha == expected_sha
    assert await storage.exists(uri) is True
    assert await storage.exists("demo-rt/ckpt_1.tar.gz") is True
    assert await storage.exists("demo-rt/missing.tar.gz") is False

    # 流式读取 + resolve_archive_bytes_and_verify
    data, got_sha = await resolve_archive_bytes_and_verify(storage, uri, expected_sha256=expected_sha)
    assert data == archive_bytes and got_sha == expected_sha

    # 读取单成员
    member = await storage.read_archive_member(uri, "surface/system.md", expected_sha256=expected_sha)
    assert member == b"hello prompt"

    # SHA 篡改校验抛 CheckpointIntegrityError (HTTP 409)
    with pytest.raises(CheckpointIntegrityError) as exc_info:
        await storage.read_archive_bytes(uri, expected_sha256="0" * 64)
    assert exc_info.value.status_code == 409

    # file:// 合法路径允许，远程 host / http / .. / symlink 全部拦截
    file_uri = f"file://{uri}"
    assert await storage.read_archive_bytes(file_uri) == archive_bytes
    for bad in (
        "../outside.tar.gz",
        "/etc/passwd",
        "http://evil.example.com/a.tar.gz",
        "file://evil.example.com/tmp/a.tar.gz",
        "demo-rt/%2e%2e/escape.tar.gz",
    ):
        with pytest.raises(CheckpointAccessError):
            await storage.read_archive_bytes(bad)

    sym_dir = base / "sym_dir"
    sym_dir.symlink_to(tmp_path)
    with pytest.raises(CheckpointAccessError):
        await storage.read_archive_bytes(str(sym_dir / "local.tar.gz"))

    # 含 symlink 成员的归档包读取单成员必须被拦截
    evil_buf = io.BytesIO()
    with gzip.GzipFile(fileobj=evil_buf, mode="wb") as gz:
        with tarfile.open(fileobj=gz, mode="w") as tf:
            link = tarfile.TarInfo("surface/evil")
            link.type = tarfile.SYMTYPE
            link.linkname = "/etc/passwd"
            tf.addfile(link)
    evil_uri, _ = await storage.put_archive("demo-rt/evil.tar.gz", evil_buf.getvalue())
    with pytest.raises(CheckpointArchiveError):
        await storage.read_archive_member(evil_uri, "surface/evil")


@pytest.mark.asyncio
async def test_object_storage_adapter_both_protocols_and_tamper_409(tmp_path: Path) -> None:
    archive_bytes, expected_sha = _make_sample_archive(tmp_path, "obj.tar.gz")

    for backend in (_GenericObjectBackend(), _TypedObjectBackend()):
        adapter = ObjectStorageCheckpointArchiveAdapter(
            backend,
            prefix="checkpoints/",
            uri_scheme="s3://",
            bucket="my-bucket",
        )
        assert isinstance(adapter, CheckpointArchiveStorage)
        uri, sha = await adapter.put_archive("demo-rt/ckpt_obj.tar.gz", archive_bytes)
        assert uri == "s3://my-bucket/checkpoints/demo-rt/ckpt_obj.tar.gz"
        assert sha == expected_sha
        assert await adapter.exists(uri) is True
        assert await adapter.exists("demo-rt/ckpt_obj.tar.gz") is True
        assert await adapter.exists("demo-rt/no_such.tar.gz") is False

        # 流式读 + SHA 校验
        raw = await adapter.read_archive_bytes(uri, expected_sha256=expected_sha)
        assert raw == archive_bytes
        member = await adapter.read_archive_member("demo-rt/ckpt_obj.tar.gz", "patches/01.diff")
        assert member == b"--- a\n+++ b\n"

        # 篡改返回 409
        with pytest.raises(CheckpointIntegrityError) as exc_info:
            await adapter.read_archive_bytes(uri, expected_sha256="f" * 64)
        assert exc_info.value.status_code == 409

        # 非法 bucket / scheme / 穿越拦截
        for bad in (
            "oss://my-bucket/checkpoints/a.tar.gz",
            "s3://other-bucket/checkpoints/a.tar.gz",
            "../secret.tar.gz",
            "demo-rt/%2e%2e/secret.tar.gz",
        ):
            with pytest.raises(CheckpointAccessError):
                await adapter.read_archive_bytes(bad)


def test_canary_allow_attributes_and_superadmin_roles() -> None:
    assert default_is_superadmin({"principal": {"role": "superadmin"}}) is True
    assert default_is_superadmin({"principal": {"role": "super_admin"}}) is True
    assert default_is_superadmin({"principal": {"roles": ["viewer", "SUPER_ADMIN"]}}) is True
    assert default_is_superadmin({"principal": {"role": "admin"}}) is False
    assert default_is_superadmin(None) is False

    rule = CanaryRoutingRule(
        checkpoint_id="ckpt_canary",
        allow_attributes={"tenantTier": ["enterprise", "vip"], "region": ["cn-sh"]},
    )
    assert match_canary_rule(
        rule,
        user_id="u1",
        is_superadmin=False,
        user_attributes={"attributes": {"tenantTier": "enterprise"}},
    )
    assert match_canary_rule(
        rule,
        user_id="u2",
        is_superadmin=False,
        user_attributes={"region": ["us-east", "cn-sh"]},
    )
    assert not match_canary_rule(
        rule,
        user_id="u3",
        is_superadmin=False,
        user_attributes={"attributes": {"tenantTier": "free"}},
    )


@pytest.mark.asyncio
async def test_pagination_pushdown_counts_and_verify_pinned(tmp_path: Path) -> None:
    store = InMemoryCheckpointStore()
    await verify_checkpoint_store_contract(store)

    for idx in range(5):
        await store.put(
            CheckpointRecord(
                runtime_key="rt-a" if idx % 2 == 0 else "rt-b",
                checkpoint_id=f"v{idx}",
                app_version="2.0.0" if idx >= 3 else "1.0.0",
                status="approved" if idx == 4 else "eval_passed",
                reviewed_by_name="Alice" if idx == 4 else None,
                archive_sha256="a" * 64 if idx == 4 else None,
                bundle={"v": idx},
            )
        )
    # 跨运行时 + app_version 下推分页不出现空页 Bug
    total_v2 = await store.count_checkpoints(runtime_key=None, app_version="2.0.0")
    assert total_v2 == 2
    page1 = await store.list_checkpoints(runtime_key=None, app_version="2.0.0", limit=1, offset=0)
    page2 = await store.list_checkpoints(runtime_key=None, app_version="2.0.0", limit=1, offset=1)
    assert len(page1) == 1 and len(page2) == 1 and page1[0].checkpoint_id != page2[0].checkpoint_id

    # StaticDirectoryCheckpointStore 支持 runtime_key=None 与 app_version 下推
    root = tmp_path / "static"
    for rk, cid, ver in (("rt-1", "c1", "1.0.0"), ("rt-2", "c2", "2.0.0")):
        d = root / rk / cid
        d.mkdir(parents=True)
        (d / "manifest.json").write_text(
            json.dumps({"checkpointId": cid, "appVersion": ver, "status": "approved"}),
            encoding="utf-8",
        )
        (d / "bundle.json").write_text(json.dumps({"id": cid}), encoding="utf-8")
    static_store = StaticDirectoryCheckpointStore(root)
    assert await static_store.count_checkpoints(runtime_key=None, app_version="2.0.0") == 1
    st_items = await static_store.list_checkpoints(runtime_key=None, app_version="2.0.0")
    assert [i.checkpoint_id for i in st_items] == ["c2"]

    # EvolveRunStore count_runs
    ev_store = InMemoryEvolveRunStore()
    await verify_evolve_run_store_contract(ev_store)
    await ev_store.create_run(
        EvolveRunRecord(evolve_run_id="r_cnt", runtime_key="rt-a", app_version="2.0.0", stage="collecting")
    )
    assert await ev_store.count_runs(runtime_key="rt-a", app_version="2.0.0") == 1

    # DefaultCheckpointResolver: allow_attributes 灰度命中 + verify_pinned_checkpoint
    await store.set_routing(
        RuntimeRoutingPolicy(
            runtime_key="rt-a",
            active_checkpoint_id="v0",
            canary_rules=[
                CanaryRoutingRule(checkpoint_id="v4", allow_attributes={"beta": ["on"]})
            ],
        )
    )
    resolver = DefaultCheckpointResolver(store)
    pin = await resolver.resolve("rt-a", {"user_id": "u1", "attributes": {"beta": "on"}})
    assert pin.checkpoint_id == "v4" and pin.source == "canary"
    verified = await resolver.verify_pinned_checkpoint(pin)
    assert verified.checkpoint_id == "v4"

    # 篡改 SHA 或 fallback 引用校验
    with pytest.raises(CheckpointIntegrityError):
        await resolver.verify_pinned_checkpoint(
            PinnedCheckpointRef(runtime_key="rt-a", checkpoint_id="v4", checkpoint_sha="b" * 64)
        )
    with pytest.raises(CheckpointNotFoundError):
        await resolver.verify_pinned_checkpoint(
            PinnedCheckpointRef(
                runtime_key="rt-a",
                checkpoint_id=BUILTIN_FALLBACK_CHECKPOINT_ID,
                checkpoint_sha=BUILTIN_FALLBACK_SHA256,
                is_fallback=True,
            )
        )
    with pytest.raises(CheckpointNotFoundError):
        await resolver.verify_pinned_checkpoint(
            PinnedCheckpointRef(runtime_key="rt-a", checkpoint_id="nope", checkpoint_sha="c" * 64)
        )

    # 公开模块 checkpoint_pinning 符号导出校验
    for sym in (
        "resolve_checkpoint_for_turn",
        "find_paused_checkpoint_pin",
        "remember_hitl_pin",
        "stamp_frame_provenance",
        "stamp_snapshot_provenance",
        "acquire_checkpoint_lease",
        "extract_hitl_request_id",
    ):
        assert callable(getattr(cp_pin, sym))


def test_main_package_does_not_import_forbidden_deps() -> None:
    """在干净子进程中确保主包顶层导入零加载 sqlalchemy / fastapi / agent_evolve / agent_eval。"""
    import subprocess
    import sys

    code = (
        "import sys, tidaltolabs.agent_runtime as ar; "
        "from tidaltolabs.agent_runtime import checkpoint_archive_storage, checkpoint_pinning; "
        "bad = [m for m in ('sqlalchemy', 'fastapi', 'tidaltolabs.agent_evolve', 'tidaltolabs.agent_eval') "
        "if m in sys.modules]; "
        "assert not bad, f'主包意外导入了禁止依赖: {bad}'; "
        "assert ar.__version__"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, f"stderr={res.stderr}\nstdout={res.stdout}"


@pytest.mark.asyncio
async def test_r09_ports_archive_and_storage_regressions(tmp_path: Path) -> None:
    """R09 回归：标识符后缀约束、EvolveRunRecord 新字段、归档多文件大小写净化与存储边界。"""
    from tidaltolabs.agent_runtime import validate_checkpoint_id

    # P2-10：拒绝末尾 '.' 与 '.lock'
    for bad_id in ("ckpt.", "ckpt.lock", "ckpt.LOCK"):
        with pytest.raises(ValueError):
            validate_checkpoint_id(bad_id)

    # P1-03：EvolveRunRecord 支持 overfit_suspected 与 eval_summary
    rec = EvolveRunRecord(
        evolve_run_id="ev_overfit",
        runtime_key="rt-a",
        stage="rejected",
        overfit_suspected=True,
        eval_summary={"gate_verdict": {"passed": False}},
    )
    assert rec.overfit_suspected is True
    assert rec.eval_summary == {"gate_verdict": {"passed": False}}

    # P1-09：CheckpointArchiver 对 EVIDENCE.md / manifest.json / eval_report.json 做大小写不敏感扫描
    for target_file in ("EVIDENCE.md", "manifest.json", "eval_report.json"):
        src = tmp_path / f"leak_{target_file}"
        (src / "surface").mkdir(parents=True, exist_ok=True)
        (src / "patches").mkdir(parents=True, exist_ok=True)
        (src / "manifest.json").write_text(json.dumps({"id": "ok"}), encoding="utf-8")
        (src / "surface" / "s.md").write_text("clean", encoding="utf-8")
        (src / "eval_report.json").write_text(json.dumps({"ok": True}), encoding="utf-8")
        (src / "EVIDENCE.md").write_text("clean evidence", encoding="utf-8")
        if target_file.endswith(".json"):
            (src / target_file).write_text(json.dumps({"note": "EXPECTED_ANSWER leak"}), encoding="utf-8")
        else:
            (src / target_file).write_text("contains Expected_Answer token", encoding="utf-8")
        with pytest.raises(CheckpointArchiveError):
            CheckpointArchiver(verdict_markers=("expected_answer",)).pack(src, tmp_path / f"{target_file}.tar.gz")

    # P2-3：同 bucket 绕过 prefix 与空 bucket 跨 bucket 完整 URI 拦截
    backend = _GenericObjectBackend()
    prefixed = ObjectStorageCheckpointArchiveAdapter(
        backend,
        prefix="checkpoints/",
        uri_scheme="s3://",
        bucket="my-bucket",
    )
    with pytest.raises(CheckpointAccessError):
        await prefixed.read_archive_bytes("s3://my-bucket/other-prefix/secret.tar.gz")
    no_bucket = ObjectStorageCheckpointArchiveAdapter(
        backend,
        prefix="checkpoints/",
        uri_scheme="s3://",
        bucket="",
    )
    with pytest.raises(CheckpointAccessError):
        await no_bucket.read_archive_bytes("s3://other-bucket/checkpoints/a.tar.gz")

    # P2-4：self_link -> base_dir 符号链接父目录必须拦截
    base = tmp_path / "self_link_base"
    base.mkdir(parents=True)
    archive_bytes, _ = _make_sample_archive(tmp_path, "self.tar.gz")
    storage = LocalFsCheckpointArchiveStorage(base)
    await storage.put_archive("real.tar.gz", archive_bytes)
    self_link = base / "self_link"
    self_link.symlink_to(base)
    with pytest.raises(CheckpointAccessError):
        await storage.read_archive_bytes(str(self_link / "real.tar.gz"))
