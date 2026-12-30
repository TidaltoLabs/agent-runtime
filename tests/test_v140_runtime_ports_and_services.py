"""v1.4.0 主包测试：ObjectStorage 协议上移、纯内存归档、EvolveStateStore 与领域服务直调。"""

from __future__ import annotations

import ast
import asyncio
import base64
import gzip
import io
import json
import subprocess
import sys
import tarfile
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from tidaltolabs.agent_runtime import (
    DEFAULT_MAX_STATE_BYTES,
    HARD_MAX_STATE_BYTES,
    ROUTABLE_CHECKPOINT_STATUSES,
    VALID_STATE_NAMESPACES,
    CheckpointAccessError,
    CheckpointAdminService,
    CheckpointArchiveError,
    CheckpointArchiver,
    CheckpointInspector,
    CheckpointIntegrityError,
    CheckpointRecord,
    EvolveStateConflictError,
    EvolveStateLeakageError,
    EvolveStateStore,
    EvolveStateTooLargeError,
    EvolveWorkerService,
    InMemoryCheckpointStore,
    InMemoryEvolveRunStore,
    InMemoryEvolveStateStore,
    LocalFsCheckpointArchiveStorage,
    ObjectStorageBackend,
    ObjectStorageCheckpointArchiveAdapter,
    ObjectStorageEvolveStateAdapter,
    RuntimeErrorBase,
    StreamingObjectStorageBackend,
    WorkerCheckpointRegisterInput,
    WorkerRunEventInput,
    compute_bundle_sha256,
    effective_max_state_bytes,
    normalize_etag,
    scan_state_leak_markers,
    validate_state_namespace,
)
from tidaltolabs.agent_runtime.checkpoint_ports import EvolveRunRecord
from tidaltolabs.agent_runtime.evolve_services import (
    TERMINAL_EVOLVE_STAGES,
    WORKER_COMPLETION_EVOLVE_STAGES,
)
from tidaltolabs.agent_runtime.testing import InMemoryObjectStorageBackend


def _sample_files(*, prompt: str = "system prompt v1") -> dict[str, bytes]:
    return {
        "manifest.json": json.dumps({"checkpointId": "ckpt_mem"}).encode("utf-8"),
        "eval_report.json": json.dumps({"gatePassed": True, "score": 0.95}).encode("utf-8"),
        "EVIDENCE.md": b"# Evidence\nAll checks passed.\n",
        "surface/core.md": prompt.encode("utf-8"),
        "patches/01.diff": b"--- a\n+++ b\n+ok\n",
    }


def test_pack_bytes_verify_bytes_verify_stream_and_security(tmp_path: Path) -> None:
    """纯内存打包与磁盘打包 SHA-256 逐字节一致，且完整保留安全校验门禁。"""
    archiver = CheckpointArchiver(verdict_markers=("TOP_SECRET_VERDICT",))
    files = _sample_files()
    raw_bytes, pack_res = archiver.pack_bytes(files, dirs=("surface/sub",))
    assert pack_res.archive_path is None
    assert pack_res.size_bytes == len(raw_bytes)
    assert pack_res.file_count == len(files) + 1

    # 与磁盘 pack() 产出完全一致（确定性）
    src = tmp_path / "src"
    (src / "surface" / "sub").mkdir(parents=True)
    (src / "patches").mkdir(parents=True)
    for rel, data in files.items():
        (src / rel).write_bytes(data)
    disk_out = tmp_path / "disk.tar.gz"
    disk_res = archiver.pack(src, disk_out)
    assert disk_res.sha256 == pack_res.sha256
    assert disk_out.read_bytes() == raw_bytes

    # verify_bytes / verify_stream 均返回一致 SHA-256
    v_bytes = archiver.verify_bytes(raw_bytes)
    v_stream = archiver.verify_stream(io.BytesIO(raw_bytes))
    assert v_bytes.ok is True and v_bytes.sha256 == pack_res.sha256
    assert v_stream.ok is True and v_stream.sha256 == pack_res.sha256
    assert v_bytes.entries == v_stream.entries

    # 拒绝手动传入 checksums.sha256 与非法顶层项 / 穿越路径 / 泄密标记词
    with pytest.raises(CheckpointArchiveError):
        archiver.pack_bytes({**files, "checksums.sha256": b"fake"})
    with pytest.raises(CheckpointArchiveError):
        archiver.pack_bytes({**files, "extra/a.txt": b"x"})
    with pytest.raises(CheckpointArchiveError):
        archiver.pack_bytes({**files, "surface/../escape.md": b"x"})
    with pytest.raises(CheckpointArchiveError):
        archiver.pack_bytes(_sample_files(prompt="contains top_secret_verdict"))
    with pytest.raises(CheckpointArchiveError):
        archiver.pack_bytes({k: v for k, v in files.items() if k != "EVIDENCE.md"})

    # verify_bytes 拦截含 TarSlip / 符号链接的恶意归档
    evil_buf = io.BytesIO()
    with gzip.GzipFile(fileobj=evil_buf, mode="wb") as gz:
        with tarfile.open(fileobj=gz, mode="w") as tf:
            link = tarfile.TarInfo("surface/sym")
            link.type = tarfile.SYMTYPE
            link.linkname = "/etc/passwd"
            tf.addfile(link)
    with pytest.raises(CheckpointArchiveError):
        archiver.verify_bytes(evil_buf.getvalue())

    # verify_bytes 拦截解压体积超限（压缩炸弹）
    tiny = CheckpointArchiver(max_total_bytes=1024, max_member_bytes=1024)
    big_files = _sample_files(prompt="A" * 2048)
    big_bytes, _ = CheckpointArchiver().pack_bytes(big_files)
    with pytest.raises(CheckpointArchiveError):
        tiny.verify_bytes(big_bytes)


def test_object_storage_protocols_in_main_package() -> None:
    """主包公开导出 `ObjectStorageBackend` / `StreamingObjectStorageBackend`。"""
    backend = InMemoryObjectStorageBackend()
    assert isinstance(backend, ObjectStorageBackend)
    assert isinstance(backend, StreamingObjectStorageBackend)


def test_state_namespace_and_leak_helpers() -> None:
    """严格校验状态命名空间、16MiB 钳位、ETag 归一化与防泄密扫描。"""
    assert VALID_STATE_NAMESPACES == frozenset(
        {"experience_library", "trace_cursor", "trace_pool", "review_cursor", "epoch_meta"}
    )
    assert DEFAULT_MAX_STATE_BYTES == 4 * 1024 * 1024
    assert HARD_MAX_STATE_BYTES == 16 * 1024 * 1024
    for ok_ns in (*VALID_STATE_NAMESPACES, "custom.v1_state-2", "a"):
        assert validate_state_namespace(ok_ns) == ok_ns
    for bad_ns in (
        "",
        " ",
        "UpperCase",
        "a/b",
        "a\\b",
        "a..b",
        "a:b",
        "ns.",
        "a\x00b",
        "a\nb",
        "x" * 65,
        "-bad",
    ):
        with pytest.raises(ValueError):
            validate_state_namespace(bad_ns)

    assert effective_max_state_bytes(1024) == 1024
    assert effective_max_state_bytes(HARD_MAX_STATE_BYTES * 2) == HARD_MAX_STATE_BYTES
    with pytest.raises(ValueError):
        effective_max_state_bytes(True)

    assert normalize_etag('W/"abc123"') == "abc123"
    assert normalize_etag('"xyz"') == "xyz"
    assert normalize_etag("  ") is None

    scan_state_leak_markers(b'{"ok": true}', ("secret_token",))
    with pytest.raises(EvolveStateLeakageError) as exc_leak:
        scan_state_leak_markers(b'{"msg": "SECRET_TOKEN"}', ("secret_token",), namespace="epoch_meta")
    assert exc_leak.value.status_code == 422
    with pytest.raises(EvolveStateLeakageError):
        scan_state_leak_markers(b"-----BEGIN RSA PRIVATE KEY-----\nabc", ())


@pytest.mark.asyncio
async def test_in_memory_and_object_storage_evolve_state_stores() -> None:
    """`InMemoryEvolveStateStore` 与 `ObjectStorageEvolveStateAdapter` 完整 CAS 与安全边界。"""
    backend = InMemoryObjectStorageBackend()
    obj_adapter = ObjectStorageEvolveStateAdapter(backend, max_state_bytes=1024)
    assert obj_adapter.build_object_key("rt-a", "trace_cursor", tenant_scope="t1") == (
        "evolve-state/rt-a/t1/trace_cursor.json"
    )
    with pytest.raises(ValueError):
        obj_adapter.build_object_key("rt-a", "../escape", tenant_scope="t1")

    for store in (InMemoryEvolveStateStore(max_state_bytes=1024), obj_adapter):
        assert isinstance(store, EvolveStateStore)
        assert await store.get_state("rt-a", "trace_cursor") is None

        # create_only 首次成功、二次冲突 412
        s1 = await store.put_state(
            "rt-a",
            "trace_cursor",
            b'{"cursor": 1}',
            create_only=True,
            updated_by="worker-1",
        )
        assert s1.size_bytes == len(b'{"cursor": 1}')
        with pytest.raises(EvolveStateConflictError) as exc_c:
            await store.put_state("rt-a", "trace_cursor", b'{"cursor": 2}', create_only=True)
        assert exc_c.value.status_code == 412

        # expected_etag 失配 412，匹配（含引号/弱前缀归一化）成功
        with pytest.raises(EvolveStateConflictError):
            await store.put_state("rt-a", "trace_cursor", b'{"cursor": 3}', expected_etag="0" * 64)
        s2 = await store.put_state(
            "rt-a",
            "trace_cursor",
            b'{"cursor": 2}',
            expected_etag=f'"{s1.etag}"',
            schema_version=2,
        )
        assert s2.payload == b'{"cursor": 2}' and s2.schema_version == 2

        # 超限 413
        with pytest.raises(EvolveStateTooLargeError) as exc_big:
            await store.put_state("rt-a", "trace_cursor", b"x" * 2048)
        assert exc_big.value.status_code == 413

        # 并发 create_only 仅 1 个成功
        results = await asyncio.gather(
            *[
                store.put_state("rt-a", "epoch_meta", f'{{"n":{i}}}'.encode(), create_only=True)
                for i in range(5)
            ],
            return_exceptions=True,
        )
        assert sum(1 for r in results if not isinstance(r, BaseException)) == 1
        assert sum(1 for r in results if isinstance(r, EvolveStateConflictError)) == 4

        # delete_state CAS 冲突 412 / 匹配 True / 缺失 False
        with pytest.raises(EvolveStateConflictError):
            await store.delete_state("rt-a", "trace_cursor", expected_etag="bad")
        assert await store.delete_state("rt-a", "trace_cursor", expected_etag=s2.etag) is True
        assert await store.delete_state("rt-a", "trace_cursor") is False

    # 兼容读取外部裸 JSON 字节对象与拦截被篡改的信封 SHA-256
    await backend.put_bytes("evolve-state/rt-a/global/review_cursor.json", b'{"raw":true}')
    raw_obj = await obj_adapter.get_state("rt-a", "review_cursor")
    assert raw_obj is not None and raw_obj.payload == b'{"raw":true}'
    tampered = json.dumps(
        {
            "_format": "evolve_state_v1",
            "payloadBase64": base64.b64encode(b'{"x":1}').decode("ascii"),
            "sha256": "f" * 64,
        }
    ).encode("utf-8")
    await backend.put_bytes("evolve-state/rt-a/global/trace_pool.json", tampered)
    with pytest.raises(ValueError, match="SHA-256"):
        await obj_adapter.get_state("rt-a", "trace_pool")


@pytest.mark.asyncio
async def test_services_detached_from_fastapi_and_zero_tmp_writes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """主包服务脱离 FastAPI 直调，且归档上传/检视/下载全程零 `NamedTemporaryFile` 落盘。"""
    def _forbid_tempfile(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("严禁在内存归档验包/检视/下载路径创建 NamedTemporaryFile！")

    monkeypatch.setattr(tempfile, "NamedTemporaryFile", _forbid_tempfile)

    ckpt_store = InMemoryCheckpointStore()
    ev_store = InMemoryEvolveRunStore()
    storage = LocalFsCheckpointArchiveStorage(tmp_path / "arch")
    archiver = CheckpointArchiver()
    archive_bytes, pack_res = archiver.pack_bytes(_sample_files())

    worker = EvolveWorkerService(
        checkpoint_store=ckpt_store,
        evolve_run_store=ev_store,
        archive_storage=storage,
        checkpoint_archiver=archiver,
    )
    admin = CheckpointAdminService(
        checkpoint_store=ckpt_store,
        evolve_run_store=ev_store,
        default_runtime_key="rt-direct",
        archive_storage=storage,
        checkpoint_archiver=archiver,
        leak_markers=("forbidden_marker",),
    )

    # 1. Worker 演进事件单调状态机 + 终态不可变 + token_breakdown 单调 max
    await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_d1",
            runtime_key="rt-direct",
            stage="probing",
            prompt_tokens=100,
            eval_summary={"baseline": {"score": 0.7}},
        )
    )
    ev2 = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_d1",
            runtime_key="rt-direct",
            stage="collecting",
            prompt_tokens=50,
            completion_tokens=40,
        )
    )
    assert ev2.stage == "probing"
    assert ev2.eval_summary == {
        "baseline": {"score": 0.7},
        "token_breakdown": {"prompt_tokens": 100, "completion_tokens": 40},
    }

    # 2. Worker 注册候选（禁用直写 approved；纯内存验包上传零 /tmp）
    bundle = {"system_prompts": {"core": "v1"}}
    sha = compute_bundle_sha256(bundle)
    with pytest.raises(CheckpointAccessError):
        await worker.register_checkpoint(
            WorkerCheckpointRegisterInput(
                runtime_key="rt-direct",
                checkpoint_id="ckpt_illegal",
                content_sha256=sha,
                bundle=bundle,
                status="approved",  # type: ignore[arg-type]
            )
        )
    stored, created = await worker.register_checkpoint(
        WorkerCheckpointRegisterInput(
            runtime_key="rt-direct",
            checkpoint_id="ckpt_fail",
            content_sha256=sha,
            bundle=bundle,
            eval_summary={"gate_verdict": {"passed": False}},
            archive_sha256=pack_res.sha256,
            archive_base64=base64.b64encode(archive_bytes).decode("ascii"),
        )
    )
    assert created is True and stored.archive_sha256 == pack_res.sha256

    # 3. Admin 检视与下载准备全程零 NamedTemporaryFile 落盘
    insp = await admin.inspect_checkpoint("ckpt_fail")
    assert insp.integrity_sha256 == pack_res.sha256
    assert insp.manifest["checkpointId"] == "ckpt_mem"
    dl = await admin.prepare_archive_download("ckpt_fail")
    assert dl.data == archive_bytes and dl.sha256 == pack_res.sha256

    # 4. 审批门禁 + 默认 approve -> approved + 路由激活状态集合
    assert ROUTABLE_CHECKPOINT_STATUSES == frozenset({"approved", "canary", "active"})
    with pytest.raises(RuntimeErrorBase) as exc_gate:
        await admin.review_checkpoint("ckpt_fail", decision="approve")
    assert exc_gate.value.status_code == 409 and exc_gate.value.code == "CHECKPOINT_GATE_FAILED"

    with pytest.raises(RuntimeErrorBase) as exc_route:
        await admin.update_routing(active_checkpoint_id="ckpt_fail")
    assert exc_route.value.status_code == 409 and exc_route.value.code == "CHECKPOINT_NOT_ROUTABLE"

    rev = await admin.review_checkpoint(
        "ckpt_fail",
        decision="approve",
        force_override=True,
        reason="人工复核放行",
        admin_actor="ops_admin",
    )
    assert rev.status == "approved" and rev.reviewed_by == "ops_admin"
    pol = await admin.update_routing(active_checkpoint_id="ckpt_fail", admin_actor="ops_admin")
    assert pol.active_checkpoint_id == "ckpt_fail"

    # 5. Worker 拉取审阅回执
    feedback = await worker.list_reviews(runtime_key="rt-direct")
    assert [f.checkpoint_id for f in feedback] == ["ckpt_fail"]

    # 6. 纯内存 CheckpointInspector 校验 SHA 失配 409
    inspector = CheckpointInspector(checkpoint_archiver=archiver)
    with pytest.raises(CheckpointIntegrityError):
        await inspector.verify_archive_bytes(archive_bytes, expected_sha256="0" * 64)

    # 7. ObjectStorageCheckpointArchiveAdapter 配合主包 InMemoryObjectStorageBackend
    obj_backend = InMemoryObjectStorageBackend()
    obj_storage = ObjectStorageCheckpointArchiveAdapter(obj_backend, bucket="bkt")
    uri, _ = await obj_storage.put_archive("rt-direct/ckpt_obj.tar.gz", archive_bytes)
    await ckpt_store.put(
        CheckpointRecord(
            runtime_key="rt-direct",
            checkpoint_id="ckpt_obj",
            bundle=bundle,
            archive_uri=uri,
            archive_sha256=pack_res.sha256,
        )
    )
    obj_dl = await admin.__class__(
        checkpoint_store=ckpt_store,
        default_runtime_key="rt-direct",
        archive_storage=obj_storage,
    ).prepare_archive_download("ckpt_obj")
    assert obj_dl.data == archive_bytes


def test_v140_new_modules_zero_forbidden_imports_and_clean_subprocess() -> None:
    """静态 AST 校验新建模块零 pydantic/sqlalchemy/fastapi/agent_evolve 导入且干净子进程零泄漏。"""
    src_dir = Path(__file__).resolve().parent.parent / "src" / "tidaltolabs" / "agent_runtime"
    forbidden_roots = {"pydantic", "sqlalchemy", "fastapi", "agent_evolve", "agent_eval"}
    for filename in (
        "evolve_state_ports.py",
        "evolve_state_stores.py",
        "checkpoint_inspector.py",
        "_evolve_service_helpers.py",
        "evolve_services.py",
    ):
        tree = ast.parse((src_dir / filename).read_text(encoding="utf-8"), filename=filename)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in forbidden_roots, f"{filename} 禁止导入 {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in forbidden_roots, f"{filename} 禁止导入 {node.module}"

    code = (
        "import sys; "
        "import tidaltolabs.agent_runtime as ar; "
        "from tidaltolabs.agent_runtime import ("
        "evolve_state_ports, evolve_state_stores, checkpoint_inspector, evolve_services"
        "); "
        "bad = [m for m in ('sqlalchemy', 'fastapi', 'tidaltolabs.agent_evolve', 'tidaltolabs.agent_eval') "
        "if m in sys.modules]; "
        "assert not bad, f'主包加载了禁止依赖: {bad}'; "
        "assert ar.EvolveStateStore and evolve_state_ports.VALID_STATE_NAMESPACES "
        "and evolve_state_stores.InMemoryEvolveStateStore "
        "and checkpoint_inspector.CheckpointInspector "
        "and evolve_services.CheckpointAdminService"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"


@pytest.mark.asyncio
async def test_f5_awaiting_review_records_and_preserves_worker_finished_at() -> None:
    """F5：`awaiting_review` 即记录 Worker `finished_at`，后续人工审阅终态不覆盖且空分数不伪造 0.0。"""
    assert "awaiting_review" not in TERMINAL_EVOLVE_STAGES
    assert WORKER_COMPLETION_EVOLVE_STAGES == TERMINAL_EVOLVE_STAGES | {"awaiting_review"}

    ev_store = InMemoryEvolveRunStore()
    worker = EvolveWorkerService(
        checkpoint_store=InMemoryCheckpointStore(),
        evolve_run_store=ev_store,
    )

    t_start = datetime(2026, 12, 30, 1, 0, 0, tzinfo=timezone.utc)
    t_worker_done = datetime(2026, 12, 30, 1, 15, 0, tzinfo=timezone.utc)
    t_retry = datetime(2026, 12, 30, 1, 20, 0, tzinfo=timezone.utc)
    t_review_promoted = t_worker_done + timedelta(days=3)

    # 1. probing -> awaiting_review -> promoted 全链路
    r_probing = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_flow",
            runtime_key="rt-f5",
            stage="probing",
            started_at=t_start,
            event_timestamp=t_start,
        )
    )
    assert r_probing.stage == "probing"
    assert r_probing.finished_at is None
    assert r_probing.diag_score is None
    assert r_probing.regression_score is None
    assert r_probing.holdout_score is None

    r_awaiting = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_flow",
            runtime_key="rt-f5",
            stage="awaiting_review",
            diag_score=0.88,
            regression_score=None,
            holdout_score=None,
            event_timestamp=t_worker_done,
        )
    )
    assert r_awaiting.stage == "awaiting_review"
    assert r_awaiting.finished_at == t_worker_done
    assert r_awaiting.diag_score == 0.88
    assert r_awaiting.regression_score is None
    assert r_awaiting.holdout_score is None

    # 重复上报 awaiting_review 或乱序旧阶段：不覆盖 finished_at 与已有非空分数
    r_retry = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_flow",
            runtime_key="rt-f5",
            stage="awaiting_review",
            diag_score=None,
            regression_score=0.95,
            holdout_score=None,
            finished_at=t_retry,
            event_timestamp=t_retry,
        )
    )
    assert r_retry.stage == "awaiting_review"
    assert r_retry.finished_at == t_worker_done
    assert r_retry.diag_score == 0.88
    assert r_retry.regression_score == 0.95
    assert r_retry.holdout_score is None

    # 多天后人工审阅跃迁到 promoted：stage 更新为 promoted，finished_at 仍保留 Worker 完成时间
    r_promoted = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_flow",
            runtime_key="rt-f5",
            stage="promoted",
            diag_score=None,
            regression_score=None,
            holdout_score=None,
            finished_at=t_review_promoted,
            event_timestamp=t_review_promoted,
        )
    )
    assert r_promoted.stage == "promoted"
    assert r_promoted.finished_at == t_worker_done
    assert r_promoted.diag_score == 0.88
    assert r_promoted.regression_score == 0.95
    assert r_promoted.holdout_score is None

    # 终态不可变仍然生效
    r_after = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_flow",
            runtime_key="rt-f5",
            stage="rejected",
            finished_at=t_review_promoted + timedelta(hours=1),
            event_timestamp=t_review_promoted + timedelta(hours=1),
        )
    )
    assert r_after.stage == "promoted"
    assert r_after.finished_at == t_worker_done

    # 2. 直接以 stage="awaiting_review" 创建记录：finished_at 非空，diag_score=None 保持 None
    r_direct = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_direct",
            runtime_key="rt-f5",
            stage="awaiting_review",
            diag_score=None,
            regression_score=None,
            holdout_score=None,
            event_timestamp=t_worker_done,
        )
    )
    assert r_direct.stage == "awaiting_review"
    assert r_direct.finished_at == t_worker_done
    assert r_direct.diag_score is None
    assert r_direct.regression_score is None
    assert r_direct.holdout_score is None

    # 直接创建且显式传入 naive finished_at 时归一化为 UTC
    t_naive = datetime(2026, 12, 30, 2, 30, 0)
    r_direct_explicit = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_direct_explicit",
            runtime_key="rt-f5",
            stage="awaiting_review",
            finished_at=t_naive,
            event_timestamp=t_worker_done,
        )
    )
    assert r_direct_explicit.finished_at == t_naive.replace(tzinfo=timezone.utc)

    # 3. 存量 awaiting_review（finished_at=None）收到乱序旧阶段时不回填 finished_at；跃迁至终态时才补齐
    await ev_store.create_run(
        EvolveRunRecord(
            evolve_run_id="ev_f5_legacy",
            runtime_key="rt-f5",
            stage="awaiting_review",
            started_at=t_start,
            finished_at=None,
        )
    )
    r_legacy_stale = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_legacy",
            runtime_key="rt-f5",
            stage="probing",
            event_timestamp=t_start - timedelta(minutes=5),
        )
    )
    assert r_legacy_stale.stage == "awaiting_review"
    assert r_legacy_stale.finished_at is None

    r_legacy_done = await worker.ingest_run_event(
        WorkerRunEventInput(
            evolve_run_id="ev_f5_legacy",
            runtime_key="rt-f5",
            stage="promoted",
            finished_at=t_review_promoted,
            event_timestamp=t_review_promoted,
        )
    )
    assert r_legacy_done.stage == "promoted"
    assert r_legacy_done.finished_at == t_review_promoted
