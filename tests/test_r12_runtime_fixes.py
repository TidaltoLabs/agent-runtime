"""R12 审计回归测试：覆盖 P1-1/P1-2/P1-3/P1-5 与 P2-1/P2-2/P2-3/P2-5 全部 PoC。"""

from __future__ import annotations

import ast
import base64
import gzip
import io
import json
import struct
import tarfile
from pathlib import Path
from typing import Any

import pytest

from tidaltolabs.agent_runtime import (
    CheckpointArchiveError,
    CheckpointArchiver,
    CheckpointInspector,
    CheckpointRecord,
    EvolveStateConflictError,
    EvolveStateLeakageError,
    EvolveWorkerService,
    InMemoryCheckpointStore,
    InMemoryEvolveRunStore,
    InMemoryEvolveStateStore,
    LocalFsCheckpointArchiveStorage,
    ObjectStorageEvolveStateAdapter,
    WorkerCheckpointRegisterInput,
    compute_bundle_sha256,
    normalize_etag,
    parse_if_none_match,
    parse_strict_expected_etag,
    parse_strict_if_match,
    scan_state_leak_markers,
)
from tidaltolabs.agent_runtime.checkpoint_archive import (
    _normalize_member_path,
    _scan_manifest_forbidden_keys,
)
from tidaltolabs.agent_runtime.checkpoint_archive_storage import _extract_tar_member_bytes
from tidaltolabs.agent_runtime.testing import InMemoryObjectStorageBackend


def _sample_files(*, prompt: str = "system prompt v1", manifest: dict[str, Any] | None = None) -> dict[str, bytes]:
    return {
        "manifest.json": json.dumps(manifest or {"checkpointId": "ckpt_r12"}).encode("utf-8"),
        "eval_report.json": json.dumps({"gatePassed": True, "score": 0.9}).encode("utf-8"),
        "EVIDENCE.md": b"# Evidence\nOK\n",
        "surface/core.md": prompt.encode("utf-8"),
        "patches/01.diff": b"--- a\n+++ b\n+ok\n",
    }


def _flip_u32_le(data: bytes, offset: int) -> bytes:
    buf = bytearray(data)
    val = struct.unpack_from("<I", buf, offset)[0]
    struct.pack_into("<I", buf, offset, val ^ 0x1)
    return bytes(buf)


def _pack_raw_tar(entries: list[tuple[str, bytes, bytes]], *, extra_after_tar: bytes = b"") -> bytes:
    """构造自定义 tar.gz（支持指定成员类型与 tar EOF 后走私载荷）。"""
    tar_buf = io.BytesIO()
    with tarfile.open(fileobj=tar_buf, mode="w", format=tarfile.PAX_FORMAT) as tf:
        for name, data, kind in entries:
            info = tarfile.TarInfo(name=name)
            info.type = kind
            if kind == tarfile.SYMTYPE:
                info.linkname = "/etc/passwd"
                tf.addfile(info)
            elif kind == tarfile.DIRTYPE:
                tf.addfile(info)
            else:
                info.size = len(data)
                tf.addfile(info, io.BytesIO(data))
    tar_raw = tar_buf.getvalue()
    if extra_after_tar:
        # 找到首个 512B 零块（tar EOF）后紧跟写入非零走私字节
        tar_raw = tar_raw[:2048] + extra_after_tar + tar_raw[2048:]
    gz_buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=gz_buf, mtime=0) as gz:
        gz.write(tar_raw)
    return gz_buf.getvalue()


def test_p1_1_gzip_trailer_and_tar_eof_smuggling_rejected() -> None:
    """P1-1: 翻转 CRC32/ISIZE、截断 8B 尾、尾随垃圾、多 member 拼接及 tar EOF 后走私均必须拒收。"""
    archiver = CheckpointArchiver()
    valid_bytes, _ = archiver.pack_bytes(_sample_files())

    # 基线合法包应通过 verify_bytes 与 _extract_tar_member_bytes
    assert archiver.verify_bytes(valid_bytes).ok is True
    assert _extract_tar_member_bytes(valid_bytes, "EVIDENCE.md", max_bytes=4096) == b"# Evidence\nOK\n"

    bad_variants = [
        ("flip_crc32", _flip_u32_le(valid_bytes, len(valid_bytes) - 8)),
        ("flip_isize", _flip_u32_le(valid_bytes, len(valid_bytes) - 4)),
        ("truncate_8b_trailer", valid_bytes[:-8]),
        ("trailing_garbage", valid_bytes + b"GARBAGE"),
        ("concat_multi_member", valid_bytes + gzip.compress(b"second-member")),
    ]
    for label, payload in bad_variants:
        with pytest.raises(CheckpointArchiveError, match="."):
            archiver.verify_bytes(payload)
        with pytest.raises(CheckpointArchiveError, match="."):
            _extract_tar_member_bytes(payload, "EVIDENCE.md", max_bytes=4096)
        _ = label

    # tar EOF 后走私载荷（含紧贴对齐 EOF 块、首个零块后短载荷及 10MB 载荷）
    tar_raw = gzip.decompress(valid_bytes)
    with tarfile.open(fileobj=io.BytesIO(tar_raw), mode="r:") as tf_scan:
        last_end = max(
            m.offset_data + ((m.size + 511) // 512) * 512 if m.isfile() else m.offset + 512
            for m in tf_scan
        )
    # 1a. 紧贴对齐 EOF 块写入 7B 非零载荷（防止 Python tarfile 静默吞掉 InvalidHeaderError）
    smug_at_eof_gz = gzip.compress(tar_raw[:last_end] + b"SMUGGLE" + tar_raw[last_end + 7 :])
    with pytest.raises(CheckpointArchiveError):
        archiver.verify_bytes(smug_at_eof_gz)
    with pytest.raises(CheckpointArchiveError):
        _extract_tar_member_bytes(smug_at_eof_gz, "EVIDENCE.md", max_bytes=4096)

    # 1b. 首个零 EOF 块后写入短走私载荷（即使仍在 10240 块内，bufsize=512 也必须检出）
    smug_after_eof_gz = gzip.compress(tar_raw[: last_end + 512] + b"SMUGGLE" + tar_raw[last_end + 519 :])
    with pytest.raises(CheckpointArchiveError):
        archiver.verify_bytes(smug_after_eof_gz)
    with pytest.raises(CheckpointArchiveError):
        _extract_tar_member_bytes(smug_after_eof_gz, "EVIDENCE.md", max_bytes=4096)

    # 2. 10MB 走私载荷（非零与全零均拒收）
    smug_10mb_gz = gzip.compress(tar_raw + b"X" * (10 * 1024 * 1024))
    with pytest.raises(CheckpointArchiveError):
        archiver.verify_bytes(smug_10mb_gz)
    with pytest.raises(CheckpointArchiveError):
        _extract_tar_member_bytes(smug_10mb_gz, "EVIDENCE.md", max_bytes=4096)

    smug_10mb_zero_gz = gzip.compress(tar_raw + b"\x00" * (10 * 1024 * 1024))
    with pytest.raises(CheckpointArchiveError):
        archiver.verify_bytes(smug_10mb_zero_gz)

    # 3. _extract_tar_member_bytes 也拒绝目标成员之后的符号链接
    evil_sym_gz = _pack_raw_tar(
        [
            ("EVIDENCE.md", b"ok", tarfile.REGTYPE),
            ("surface/evil", b"", tarfile.SYMTYPE),
        ]
    )
    with pytest.raises(CheckpointArchiveError):
        _extract_tar_member_bytes(evil_sym_gz, "EVIDENCE.md", max_bytes=4096)


@pytest.mark.asyncio
async def test_p1_2_strict_etag_parsing_and_store_fail_closed() -> None:
    """P1-2: 保留展示用 normalize_etag，严格 CAS 解析与双主包存储均 fail-closed 抛 412。"""
    assert normalize_etag('W/"abc123"') == "abc123"
    assert parse_strict_if_match(None) is None
    assert parse_strict_if_match("*") is not None and parse_strict_if_match("*").wildcard is True
    assert parse_strict_if_match('"abc", "def"') is not None
    assert parse_strict_if_match('"abc", "def"').etags == ("abc", "def")

    for bad_if_match in ("", "   ", '""', '"   "', 'W/"abc"', 'w/"abc"', '"abc', 'abc"', '*, "abc"', '"a",'):
        with pytest.raises(EvolveStateConflictError) as exc_im:
            parse_strict_if_match(bad_if_match)
        assert exc_im.value.status_code == 412

    assert parse_if_none_match(None) is None
    assert parse_if_none_match("*") is not None and parse_if_none_match("*").wildcard is True
    inm = parse_if_none_match('W/"abc", "def"')
    assert inm is not None and inm.wildcard is False and inm.etags == ("abc", "def")
    for bad_inm in ("", "  ", '""', 'w/"abc"', '*, "a"', '"unclosed'):
        with pytest.raises(EvolveStateConflictError):
            parse_if_none_match(bad_inm)

    for bad_expected in ("", "   ", '""', '"   "', 'W/"abc"', "W/abc", '"abc', 'abc"', '"a""b"'):
        with pytest.raises(EvolveStateConflictError):
            parse_strict_expected_etag(bad_expected)

    # InMemory & ObjectStorage 严禁退化为无条件写/删
    for store in (
        InMemoryEvolveStateStore(),
        ObjectStorageEvolveStateAdapter(InMemoryObjectStorageBackend()),
    ):
        s1 = await store.put_state("rt", "trace_cursor", b'{"v":1}')
        for bad in ("", "   ", '""', 'W/"' + s1.etag + '"', '"bad'):
            with pytest.raises(EvolveStateConflictError):
                await store.put_state("rt", "trace_cursor", b'{"v":2}', expected_etag=bad)
            with pytest.raises(EvolveStateConflictError):
                await store.delete_state("rt", "trace_cursor", expected_etag=bad)
        # 确认未被误写或误删
        kept = await store.get_state("rt", "trace_cursor")
        assert kept is not None and kept.payload == b'{"v":1}'

        # require_exists 原子语义
        with pytest.raises(EvolveStateConflictError):
            await store.put_state("rt", "epoch_meta", b'{"v":1}', require_exists=True)
        saved_upd, created_upd = await store.put_state_with_status(
            "rt",
            "trace_cursor",
            b'{"v":2}',
            require_exists=True,
        )
        assert created_upd is False and saved_upd.payload == b'{"v":2}'
        with pytest.raises(ValueError):
            await store.put_state("rt", "trace_cursor", b"{}", create_only=True, require_exists=True)


def test_p1_3_invalid_utf8_and_json_unicode_escape_leak_scan() -> None:
    """P1-3: 非法 UTF-8 字节与 JSON Unicode 转义均无法绕过私钥/泄密标记扫描。"""
    markers = ("TOP_SECRET_MARKER",)

    # 1. state 扫描：非法 UTF-8 + 私钥/标记词；非法字节夹入标记词；JSON \u0054 转义；深度护栏
    for bad_payload in (
        b"\xff-----BEGIN RSA PRIVATE KEY-----\nabc",
        b"-----BEGIN\xff RSA PRIVATE KEY-----\nabc",
        b"\xfftop_secret_marker",
        b"TOP_\xffSECRET_MARKER",
        b'{"k": "\\u0054OP_SECRET_MARKER"}',
        b'{"\\u0054OP_SECRET_MARKER": 1}',
        b'{"k": "\\u002d----BEGIN EC PRIVATE KEY-----"}',
        b'{"k": "\\u0054OP_SECRET_MARKER"}\xff',
        b"[" * 200 + b"1" + b"]" * 200,
        b"[" * 1500 + b"1" + b"]" * 1500,
    ):
        with pytest.raises(EvolveStateLeakageError):
            scan_state_leak_markers(bad_payload, markers, namespace="epoch_meta")

    # 2. CheckpointArchiver._sanitize_entry 同步拦截非法 UTF-8 + 私钥/标记词 + JSON 转义
    archiver = CheckpointArchiver(verdict_markers=markers)
    for bad_file in (
        ("surface/core.md", b"\xff-----BEGIN RSA PRIVATE KEY-----\nabc"),
        ("surface/core.md", b"\xffTOP_SECRET_MARKER"),
        ("surface/core.md", b"TOP_\xffSECRET_MARKER"),
        ("manifest.json", b'{"note": "\\u0054OP_SECRET_MARKER"}'),
        ("eval_report.json", b'{"note": "\\u0054OP_SECRET_MARKER"}'),
    ):
        files = _sample_files()
        files[bad_file[0]] = bad_file[1]
        with pytest.raises(CheckpointArchiveError):
            archiver.pack_bytes(files)


@pytest.mark.asyncio
async def test_p1_5_register_checkpoint_isolates_tenant_scope_archive_key(tmp_path: Path) -> None:
    """P1-5: 同 runtime_key/checkpoint_id 不同 tenant_scope 写入独立归档键且不互覆写，存量仍可按旧 uri 读取。"""
    ckpt_store = InMemoryCheckpointStore()
    ev_store = InMemoryEvolveRunStore()
    storage = LocalFsCheckpointArchiveStorage(tmp_path / "arch")
    archiver = CheckpointArchiver()
    worker = EvolveWorkerService(
        checkpoint_store=ckpt_store,
        evolve_run_store=ev_store,
        archive_storage=storage,
        checkpoint_archiver=archiver,
    )

    arch_a, res_a = archiver.pack_bytes(_sample_files(prompt="tenant-a"))
    arch_b, res_b = archiver.pack_bytes(_sample_files(prompt="tenant-b"))
    b_a = {"system_prompts": {"core": "a"}}
    b_b = {"system_prompts": {"core": "b"}}

    rec_a, _ = await worker.register_checkpoint(
        WorkerCheckpointRegisterInput(
            runtime_key="rt-shared",
            tenant_scope="tenant_a",
            checkpoint_id="ckpt_same",
            content_sha256=compute_bundle_sha256(b_a),
            bundle=b_a,
            archive_sha256=res_a.sha256,
            archive_base64=base64.b64encode(arch_a).decode("ascii"),
        )
    )
    rec_b, _ = await worker.register_checkpoint(
        WorkerCheckpointRegisterInput(
            runtime_key="rt-shared",
            tenant_scope="tenant_b",
            checkpoint_id="ckpt_same",
            content_sha256=compute_bundle_sha256(b_b),
            bundle=b_b,
            archive_sha256=res_b.sha256,
            archive_base64=base64.b64encode(arch_b).decode("ascii"),
        )
    )
    assert rec_a.archive_uri is not None and rec_b.archive_uri is not None
    assert rec_a.archive_uri != rec_b.archive_uri
    assert rec_a.archive_uri.endswith("rt-shared/tenant_a/ckpt_same.tar.gz")
    assert rec_b.archive_uri.endswith("rt-shared/tenant_b/ckpt_same.tar.gz")
    assert await storage.read_archive_bytes(rec_a.archive_uri, expected_sha256=res_a.sha256) == arch_a
    assert await storage.read_archive_bytes(rec_b.archive_uri, expected_sha256=res_b.sha256) == arch_b

    # 存量记录按原 archive_uri 读取不受影响
    legacy_uri, legacy_sha = await storage.put_archive("rt-shared/ckpt_legacy.tar.gz", arch_a)
    assert await storage.read_archive_bytes(legacy_uri, expected_sha256=legacy_sha) == arch_a


def test_p2_1_and_p2_2_manifest_depth_and_member_path_rules() -> None:
    """P2-1: 1500 层嵌套 manifest 抛 CheckpointArchiveError；P2-2: 控制字符与超长 UTF-8 路径一致拦截。"""
    deep_dict: dict[str, Any] = {"leaf": 1}
    for _ in range(1500):
        deep_dict = {"nested": deep_dict}
    with pytest.raises(CheckpointArchiveError):
        _scan_manifest_forbidden_keys(deep_dict)

    deep_json = (b'{"a":' * 1500) + b"1" + (b"}" * 1500)
    archiver = CheckpointArchiver()
    files = _sample_files()
    files["manifest.json"] = deep_json
    with pytest.raises(CheckpointArchiveError):
        archiver.pack_bytes(files)

    # P2-2: 控制字符与 >1024 UTF-8 字节路径拒绝
    for bad_path in (
        "surface/a\nb.md",
        "surface/a\rb.md",
        "surface/a\x00b.md",
        "surface/a\tb.md",
        "surface/a\x7fb.md",
        "surface/" + "a" * 1020,
        "surface/" + "中" * 340,
    ):
        with pytest.raises(CheckpointArchiveError):
            _normalize_member_path(bad_path, allow_dir=False)
        bad_files = _sample_files()
        bad_files[bad_path] = b"x"
        with pytest.raises(CheckpointArchiveError):
            archiver.pack_bytes(bad_files)

        evil_gz = _pack_raw_tar([(bad_path, b"x", tarfile.REGTYPE)])
        with pytest.raises(CheckpointArchiveError):
            archiver.verify_bytes(evil_gz)


@pytest.mark.asyncio
async def test_p2_3_inspector_read_entries_safety_and_single_pass(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P2-3: read_archive_text_entries 补齐路径/链接/体积上限；inspect_record 单遍解压。"""
    archiver = CheckpointArchiver(max_member_bytes=1024, max_total_bytes=4096)
    inspector = CheckpointInspector(checkpoint_archiver=archiver, leak_markers=("NO_LEAK",))

    for bad_gz in (
        _pack_raw_tar([("../escape.txt", b"x", tarfile.REGTYPE)]),
        _pack_raw_tar([("/etc/passwd", b"x", tarfile.REGTYPE)]),
        _pack_raw_tar([("surface/sym", b"", tarfile.SYMTYPE)]),
        _pack_raw_tar([("surface/big.md", b"A" * 2048, tarfile.REGTYPE)]),
    ):
        with pytest.raises(CheckpointArchiveError):
            inspector.read_archive_text_entries(bad_gz)

    # inspect_record 单遍解压计数断言
    raw_arch, pack_res = archiver.pack_bytes(_sample_files())
    storage = LocalFsCheckpointArchiveStorage(tmp_path / "insp")
    uri, _ = await storage.put_archive("rt/t/ckpt.tar.gz", raw_arch)
    rec = CheckpointRecord(
        runtime_key="rt",
        tenant_scope="t",
        checkpoint_id="ckpt",
        bundle={"system_prompts": {"core": "v1"}},
        archive_uri=uri,
        archive_sha256=pack_res.sha256,
    )

    calls = 0
    orig_inspect = archiver._inspect_tar_stream

    def _counting_inspect(raw_fh: Any) -> Any:
        nonlocal calls
        calls += 1
        return orig_inspect(raw_fh)

    monkeypatch.setattr(archiver, "_inspect_tar_stream", _counting_inspect)
    result = await inspector.inspect_record(rec, archive_storage=storage)
    assert calls == 1
    assert result.integrity_sha256 == pack_res.sha256
    assert result.manifest["checkpointId"] == "ckpt_r12"


@pytest.mark.asyncio
async def test_p2_5_object_storage_envelope_integrity_and_raw_fallback() -> None:
    """P2-5: 篡改信封 etag 始终返回重算 computed_etag；外部裸 JSON 含 _format 容错回退。"""
    backend = InMemoryObjectStorageBackend()
    adapter = ObjectStorageEvolveStateAdapter(backend)

    # 1. 信封内 etag 被篡改，get_state 必须忽略篡改值并返回重算 etag
    payload = b'{"ok":true}'
    saved = await adapter.put_state("rt", "trace_cursor", payload)
    key = adapter.build_object_key("rt", "trace_cursor")
    raw_env = json.loads((await backend.get_bytes(key)).decode("utf-8"))
    raw_env["etag"] = "f" * 64
    await backend.put_bytes(key, json.dumps(raw_env).encode("utf-8"))

    loaded = await adapter.get_state("rt", "trace_cursor")
    assert loaded is not None
    assert loaded.etag == saved.sha256
    assert loaded.etag != "f" * 64

    # 2. 篡改 sizeBytes 或缺失 sha256 的信封必须抛 ValueError
    bad_size = dict(raw_env, etag=saved.sha256, sizeBytes=999)
    await backend.put_bytes(key, json.dumps(bad_size).encode("utf-8"))
    with pytest.raises(ValueError, match="sizeBytes"):
        await adapter.get_state("rt", "trace_cursor")

    missing_sha = dict(raw_env, etag=saved.sha256)
    del missing_sha["sha256"]
    await backend.put_bytes(key, json.dumps(missing_sha).encode("utf-8"))
    with pytest.raises(ValueError, match="SHA-256"):
        await adapter.get_state("rt", "trace_cursor")

    # 3. 外部裸 JSON 偶然包含 "_format": "evolve_state_v1" 时容错回退为裸载荷
    external_raw = json.dumps({"_format": "evolve_state_v1", "custom": "value"}).encode("utf-8")
    ext_key = adapter.build_object_key("rt", "epoch_meta")
    await backend.put_bytes(ext_key, external_raw)
    ext_obj = await adapter.get_state("rt", "epoch_meta")
    assert ext_obj is not None and ext_obj.payload == external_raw


def test_new_gzip_helper_zero_getattr_and_forbidden_imports() -> None:
    """确认新增 _gzip_stream.py 零 getattr 且零 sqlalchemy/fastapi/pydantic/agent_evolve。"""
    src_path = Path(__file__).resolve().parent.parent / "src" / "tidaltolabs" / "agent_runtime" / "_gzip_stream.py"
    tree = ast.parse(src_path.read_text(encoding="utf-8"), filename="_gzip_stream.py")
    forbidden_roots = {"pydantic", "sqlalchemy", "fastapi", "agent_evolve", "agent_eval"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            assert node.func.id != "getattr", "_gzip_stream.py 禁止使用 getattr"
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in forbidden_roots
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert node.module.split(".")[0] not in forbidden_roots
