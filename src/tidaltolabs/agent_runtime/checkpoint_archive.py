"""确定性 Checkpoint 归档打包与安全校验器（`CheckpointArchiver`，严守 C92 防 TarSlip）。

固定归档 6 项顶层内容：
1. `manifest.json`
2. `surface/`
3. `patches/`
4. `eval_report.json`
5. `EVIDENCE.md`
6. `checksums.sha256`
"""

from __future__ import annotations

import fnmatch
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import tarfile
import tempfile
import zlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO

from tidaltolabs.agent_runtime._gzip_stream import _StrictGzipStream
from tidaltolabs.agent_runtime.errors import CheckpointArchiveError
from tidaltolabs.agent_runtime.evolve_state_ports import _scan_bytes_for_leaks

REQUIRED_ARCHIVE_FILES: frozenset[str] = frozenset(
    {"manifest.json", "eval_report.json", "EVIDENCE.md", "checksums.sha256"}
)
REQUIRED_ARCHIVE_DIRS: frozenset[str] = frozenset({"surface", "patches"})
REQUIRED_ARCHIVE_TOP_LEVEL: frozenset[str] = REQUIRED_ARCHIVE_FILES | REQUIRED_ARCHIVE_DIRS
PAYLOAD_TOP_LEVEL: frozenset[str] = REQUIRED_ARCHIVE_TOP_LEVEL - {"checksums.sha256"}

_FORBIDDEN_SURFACE_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".py",
        ".pyc",
        ".pyo",
        ".sh",
        ".bash",
        ".zsh",
        ".bat",
        ".cmd",
        ".ps1",
        ".js",
        ".mjs",
        ".cjs",
        ".exe",
        ".so",
        ".dylib",
    }
)
_FORBIDDEN_MANIFEST_KEYS: frozenset[str] = frozenset(
    {
        "script",
        "scripts",
        "python",
        "python_code",
        "hook_code",
        "source_code",
        "exec",
        "eval",
        "shell",
        "command",
        "subprocess",
    }
)
_DEFAULT_LEAK_GLOBS: tuple[str, ...] = (
    ".env",
    ".env.*",
    "*.pem",
    "*.key",
    "id_rsa",
    "id_ed25519",
    "*credentials*.json",
    "*secret*.json",
)
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")
_CHECKSUM_LINE_RE = re.compile(r"^([0-9a-f]{64})  (.+)$")
_MAX_PAX_HEADER_ENTRIES = 64
_MAX_PAX_HEADER_BYTES = 16_384
_MAX_MEMBER_PATH_BYTES = 1024
_MAX_MANIFEST_DEPTH = 64


class _BoundedRawStream(io.RawIOBase):
    """对累计解压字节数施加硬上限的流包装器，防御压缩炸弹 / PAX 头 / 尾部零块 DoS。"""

    def __init__(self, inner: Any, *, max_bytes: int) -> None:
        self._inner = inner
        self._max_bytes = max_bytes
        self._total_read = 0

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        remaining = self._max_bytes - self._total_read
        if size is None or size < 0:
            chunk = self._inner.read(remaining + 1)
        elif size == 0:
            return b""
        else:
            chunk = self._inner.read(min(size, remaining + 1))
        if not chunk:
            return b""
        chunk_bytes = chunk if isinstance(chunk, bytes) else bytes(chunk)
        self._total_read += len(chunk_bytes)
        if self._total_read > self._max_bytes:
            raise CheckpointArchiveError(f"归档解压流总字节数超过上限 ({self._max_bytes})，疑似压缩炸弹。")
        return chunk_bytes

    def readinto(self, b: Any) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n


class _HashingReader(io.RawIOBase):
    """单遍流式读取包装器：边读取边累计 SHA-256，并对原始压缩流施加硬上限。"""

    def __init__(self, inner: BinaryIO, *, max_bytes: int) -> None:
        self._inner = inner
        self._max_bytes = max_bytes
        self._total_read = 0
        self._hasher = hashlib.sha256()

    @property
    def total_read(self) -> int:
        return self._total_read

    def hexdigest(self) -> str:
        """返回截至当前已读取字节的 SHA-256 十六进制摘要。"""
        return self._hasher.hexdigest()

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        remaining = self._max_bytes - self._total_read
        if remaining < 0:
            raise CheckpointArchiveError(f"压缩归档流体积超过上限 ({self._max_bytes})。")
        if size is None or size < 0:
            chunk = self._inner.read(remaining + 1)
        elif size == 0:
            return b""
        else:
            chunk = self._inner.read(min(size, remaining + 1))
        if not chunk:
            return b""
        chunk_bytes = chunk if isinstance(chunk, bytes) else bytes(chunk)
        self._total_read += len(chunk_bytes)
        if self._total_read > self._max_bytes:
            raise CheckpointArchiveError(f"压缩归档流体积超过上限 ({self._max_bytes})。")
        self._hasher.update(chunk_bytes)
        return chunk_bytes

    def drain(self) -> None:
        """消费剩余尾部字节以保证整段归档流的 SHA-256 完整准确（仍受上限约束）。"""
        while self.read(65536):
            pass

    def readinto(self, b: Any) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n


def _validate_pax_headers(pax_headers: Mapping[str, Any] | None, *, label: str) -> None:
    """校验单成员或全局 PAX 扩展头的条目数与总 UTF-8 字节数，防止超大 PAX 头绕过上限。"""
    if not pax_headers:
        return
    if len(pax_headers) > _MAX_PAX_HEADER_ENTRIES:
        raise CheckpointArchiveError(f"归档 PAX 扩展头条目数超过上限 ({_MAX_PAX_HEADER_ENTRIES}): {label!r}")
    total_bytes = sum(len(str(k).encode("utf-8")) + len(str(v).encode("utf-8")) for k, v in pax_headers.items())
    if total_bytes > _MAX_PAX_HEADER_BYTES:
        raise CheckpointArchiveError(f"归档 PAX 扩展头总字节数超过上限 ({_MAX_PAX_HEADER_BYTES}): {label!r}")


def _ancestor_prefixes(norm_path: str) -> list[str]:
    parts = norm_path.split("/")
    return ["/".join(parts[:i]) for i in range(1, len(parts))]


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _normalize_member_path(raw_name: str, *, allow_dir: bool) -> str:
    """严格规范化并校验归档成员相对路径，彻底拦截 TarSlip / 绝对路径 / 控制字符 / 超长路径。"""
    if not isinstance(raw_name, str) or not raw_name:
        raise CheckpointArchiveError("归档成员路径为空。")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F or 0x80 <= ord(ch) <= 0x9F for ch in raw_name):
        raise CheckpointArchiveError(f"归档成员路径包含控制字符: {raw_name!r}")
    try:
        raw_bytes_len = len(raw_name.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise CheckpointArchiveError(f"归档成员路径非合法 UTF-8: {raw_name!r}") from exc
    if raw_bytes_len > _MAX_MEMBER_PATH_BYTES:
        raise CheckpointArchiveError(f"归档成员路径 UTF-8 字节长度超过上限 ({_MAX_MEMBER_PATH_BYTES}): {raw_name!r}")
    if "\\" in raw_name:
        raise CheckpointArchiveError(f"归档成员路径包含非法反斜杠: {raw_name!r}")
    stripped = raw_name.rstrip("/") if allow_dir else raw_name
    if not stripped or stripped == ".":
        raise CheckpointArchiveError(f"归档成员路径非法: {raw_name!r}")
    if stripped.startswith("/") or _WINDOWS_DRIVE_RE.match(stripped):
        raise CheckpointArchiveError(f"禁止绝对路径或盘符路径（TarSlip）: {raw_name!r}")
    parts = PurePosixPath(stripped).parts
    for part in parts:
        if part in ("..", "", "."):
            raise CheckpointArchiveError(f"禁止路径穿越或冗余段（TarSlip）: {raw_name!r}")
    return "/".join(parts)


def _matches_any_glob(rel_path: str, patterns: Sequence[str]) -> str | None:
    rel_low = rel_path.lower()
    name_low = PurePosixPath(rel_path).name.lower()
    for pat in patterns:
        pat_low = pat.lower()
        if fnmatch.fnmatchcase(rel_low, pat_low) or fnmatch.fnmatchcase(name_low, pat_low):
            return pat
    return None


def _scan_manifest_forbidden_keys(obj: Any, path: str = "$") -> None:
    """迭代栈扫描 manifest 禁止字段并限制嵌套深度（防 RecursionError DoS）。"""
    stack: list[tuple[Any, str, int]] = [(obj, path, 0)]
    while stack:
        cur, cur_path, depth = stack.pop()
        if depth > _MAX_MANIFEST_DEPTH:
            raise CheckpointArchiveError(f"manifest.json 嵌套深度超过上限 ({_MAX_MANIFEST_DEPTH}): {cur_path}")
        if isinstance(cur, Mapping):
            for k, v in cur.items():
                norm_k = str(k).strip().lower().replace("-", "_")
                if norm_k in _FORBIDDEN_MANIFEST_KEYS:
                    raise CheckpointArchiveError(f"manifest.json 包含禁止的可执行字段 {cur_path}.{k}。")
                if isinstance(v, (Mapping, list)):
                    stack.append((v, f"{cur_path}.{k}", depth + 1))
        elif isinstance(cur, list):
            for idx, item in enumerate(cur):
                if isinstance(item, (Mapping, list)):
                    stack.append((item, f"{cur_path}[{idx}]", depth + 1))


@dataclass(frozen=True, slots=True)
class ArchivePackResult:
    """确定性归档打包结果摘要（纯内存 `pack_bytes` 时 `archive_path` 为 `None`）。"""

    archive_path: Path | None
    sha256: str
    size_bytes: int
    file_count: int
    checksums: dict[str, str]


@dataclass(frozen=True, slots=True)
class ArchiveVerifyResult:
    """归档包安全校验结果摘要。"""

    ok: bool
    sha256: str
    manifest: dict[str, Any]
    file_count: int
    entries: tuple[str, ...]


class CheckpointArchiver:
    """确定性 `.tar.gz` Checkpoint 归档打包、完整性与声明式净化校验器。"""

    def __init__(
        self,
        *,
        leak_globs: Sequence[str] = (),
        verdict_markers: Sequence[str] = (),
        max_total_bytes: int = 50 * 1024 * 1024,
        max_member_bytes: int = 10 * 1024 * 1024,
        max_members: int = 2000,
    ) -> None:
        self._leak_globs: tuple[str, ...] = (*_DEFAULT_LEAK_GLOBS, *leak_globs)
        self._verdict_markers: tuple[str, ...] = tuple(m for m in verdict_markers if m)
        self._max_total_bytes = max(1024, int(max_total_bytes))
        self._max_member_bytes = max(1024, int(max_member_bytes))
        self._max_members = max(6, int(max_members))

    @property
    def max_total_bytes(self) -> int:
        """返回归档解压总体积上限（字节）。"""
        return self._max_total_bytes

    @property
    def max_member_bytes(self) -> int:
        """返回单个归档成员体积上限（字节）。"""
        return self._max_member_bytes

    @property
    def max_members(self) -> int:
        """返回归档最大成员数量上限。"""
        return self._max_members

    def _sanitize_entry(self, rel_path: str, data: bytes) -> None:
        """执行声明式净化检查：拦截泄密文件模式、surface 可执行扩展名、私钥与评判标记词。"""
        matched_glob = _matches_any_glob(rel_path, self._leak_globs)
        if matched_glob is not None:
            raise CheckpointArchiveError(f"归档成员 {rel_path!r} 命中敏感泄密规则 {matched_glob!r}。")
        top = rel_path.split("/", 1)[0]
        if top == "surface":
            ext = PurePosixPath(rel_path).suffix.lower()
            if ext in _FORBIDDEN_SURFACE_EXTENSIONS:
                raise CheckpointArchiveError(f"surface/ 严禁包含可执行文件类型: {rel_path!r}")
        if rel_path in {"manifest.json", "eval_report.json"}:
            try:
                parsed = json.loads(data.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, RecursionError) as exc:
                raise CheckpointArchiveError(f"{rel_path} 非合法 UTF-8 JSON 或嵌套过深: {exc}") from exc
            if not isinstance(parsed, dict):
                raise CheckpointArchiveError(f"{rel_path} 顶层必须为 JSON 对象。")
            if rel_path == "manifest.json":
                _scan_manifest_forbidden_keys(parsed)
        check_markers = bool(
            self._verdict_markers
            and (top == "surface" or rel_path in {"EVIDENCE.md", "manifest.json", "eval_report.json"})
        )
        hit = _scan_bytes_for_leaks(data, self._verdict_markers, check_markers=check_markers)
        if hit == "private_key":
            raise CheckpointArchiveError(f"归档成员 {rel_path!r} 疑似包含明文私钥，已拦截。")
        if hit == "marker":
            raise CheckpointArchiveError(f"归档资产 {rel_path!r} 命中禁止的评判标记词，已拦截。")
        if hit == "json_depth":
            raise CheckpointArchiveError(f"归档成员 {rel_path!r} JSON 嵌套深度超过安全扫描上限。")

    def _collect_source_files(self, source_dir: Path) -> tuple[list[str], dict[str, bytes]]:
        """校验源目录固定结构并安全读取全部常规文件（拒绝符号链接与硬链接异常）。"""
        root = source_dir.resolve()
        if not root.exists() or not root.is_dir():
            raise CheckpointArchiveError(f"归档源目录不存在或非目录: {source_dir}")

        present_top = {entry.name for entry in root.iterdir()}
        missing = sorted(PAYLOAD_TOP_LEVEL - present_top)
        if missing:
            raise CheckpointArchiveError(f"归档源目录缺少必需顶层项: {missing}")

        dirs: set[str] = {"surface", "patches"}
        files: dict[str, bytes] = {}
        total_bytes = 0
        for top_name in sorted(PAYLOAD_TOP_LEVEL):
            top_path = root / top_name
            if top_path.is_symlink():
                raise CheckpointArchiveError(f"禁止归档符号链接: {top_name}")
            if top_name in REQUIRED_ARCHIVE_DIRS:
                if not top_path.is_dir():
                    raise CheckpointArchiveError(f"归档项 {top_name!r} 必须为目录。")
                for cur_root, cur_dirs, cur_files in os.walk(top_path, followlinks=False):
                    cur_path = Path(cur_root)
                    cur_dirs.sort()
                    cur_files.sort()
                    for d_name in cur_dirs:
                        d_full = cur_path / d_name
                        if d_full.is_symlink():
                            raise CheckpointArchiveError(f"禁止归档符号链接目录: {d_full.relative_to(root)}")
                        rel_d = _normalize_member_path(d_full.relative_to(root).as_posix(), allow_dir=True)
                        dirs.add(rel_d)
                    for f_name in cur_files:
                        f_full = cur_path / f_name
                        if f_full.is_symlink() or not f_full.is_file():
                            raise CheckpointArchiveError(f"禁止归档符号链接或特殊文件: {f_full.relative_to(root)}")
                        if f_full.stat(follow_symlinks=False).st_nlink > 1:
                            raise CheckpointArchiveError(f"禁止归档硬链接文件: {f_full.relative_to(root)}")
                        rel_f = _normalize_member_path(f_full.relative_to(root).as_posix(), allow_dir=False)
                        data = f_full.read_bytes()
                        total_bytes += len(data)
                        if len(data) > self._max_member_bytes or total_bytes > self._max_total_bytes:
                            raise CheckpointArchiveError("归档内容体积超过上限。")
                        self._sanitize_entry(rel_f, data)
                        files[rel_f] = data
            else:
                if not top_path.is_file():
                    raise CheckpointArchiveError(f"归档项 {top_name!r} 必须为常规文件。")
                if top_path.stat(follow_symlinks=False).st_nlink > 1:
                    raise CheckpointArchiveError(f"禁止归档硬链接文件: {top_name}")
                data = top_path.read_bytes()
                total_bytes += len(data)
                if len(data) > self._max_member_bytes or total_bytes > self._max_total_bytes:
                    raise CheckpointArchiveError("归档内容体积超过上限。")
                self._sanitize_entry(top_name, data)
                files[top_name] = data

        if len(files) + len(dirs) + 1 > self._max_members:
            raise CheckpointArchiveError("归档成员数量超过上限。")
        return sorted(dirs), files

    def _normalize_in_memory_payload(
        self,
        files: Mapping[str, bytes],
        dirs: Sequence[str] = (),
    ) -> tuple[list[str], dict[str, bytes]]:
        """校验纯内存打包入参（固定顶层结构、防 TarSlip、防文件/目录冲突、体积与声明式净化）。"""
        norm_dirs: set[str] = set(REQUIRED_ARCHIVE_DIRS)
        for raw_dir in dirs:
            norm_d = _normalize_member_path(raw_dir, allow_dir=True)
            top = norm_d.split("/", 1)[0]
            if top not in REQUIRED_ARCHIVE_DIRS:
                raise CheckpointArchiveError(f"内存归档目录必须位于 surface/ 或 patches/ 下: {norm_d!r}")
            for anc in _ancestor_prefixes(norm_d):
                norm_dirs.add(anc)
            norm_dirs.add(norm_d)

        norm_files: dict[str, bytes] = {}
        top_levels: set[str] = set(REQUIRED_ARCHIVE_DIRS)
        total_bytes = 0
        for raw_rel, raw_data in sorted(files.items(), key=lambda kv: kv[0]):
            norm_f = _normalize_member_path(raw_rel, allow_dir=False)
            if norm_f == "checksums.sha256":
                raise CheckpointArchiveError("pack_bytes 会自动生成 checksums.sha256，请勿手动传入。")
            top = norm_f.split("/", 1)[0]
            if top not in PAYLOAD_TOP_LEVEL:
                raise CheckpointArchiveError(f"归档包含未允许的顶层项: {top!r}")
            if norm_f in norm_files:
                raise CheckpointArchiveError(f"归档包含重复文件路径: {norm_f!r}")
            if norm_f in norm_dirs:
                raise CheckpointArchiveError(f"归档路径冲突（文件与目录同名并存）: {norm_f!r}")
            for anc in _ancestor_prefixes(norm_f):
                if anc in norm_files:
                    raise CheckpointArchiveError(f"归档路径冲突（父路径为常规文件）: {norm_f!r}")
                norm_dirs.add(anc)
            payload = bytes(raw_data)
            total_bytes += len(payload)
            if len(payload) > self._max_member_bytes or total_bytes > self._max_total_bytes:
                raise CheckpointArchiveError("归档内容体积超过上限。")
            self._sanitize_entry(norm_f, payload)
            norm_files[norm_f] = payload
            top_levels.add(top)

        missing = sorted(PAYLOAD_TOP_LEVEL - set(top_levels))
        if missing:
            raise CheckpointArchiveError(f"内存归档缺少必需顶层项: {missing}")
        for req_file in sorted(PAYLOAD_TOP_LEVEL - REQUIRED_ARCHIVE_DIRS):
            if req_file not in norm_files:
                raise CheckpointArchiveError(f"内存归档缺少必需文件: {req_file!r}")
        if len(norm_files) + len(norm_dirs) + 1 > self._max_members:
            raise CheckpointArchiveError("归档成员数量超过上限。")
        return sorted(norm_dirs), norm_files

    def _write_deterministic_tar_gz(
        self,
        raw_fh: BinaryIO,
        dirs: Sequence[str],
        files: Mapping[str, bytes],
    ) -> dict[str, str]:
        """向目标二进制流写入确定性 `.tar.gz`（含自动生成的 `checksums.sha256`）。"""
        checksums = {rel: _sha256_bytes(files[rel]) for rel in sorted(files)}
        checksum_lines = [f"{digest}  {rel}" for rel, digest in checksums.items()]
        checksum_bytes = ("\n".join(checksum_lines) + "\n").encode("utf-8")
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, mtime=0) as gz_fh:
            with tarfile.open(fileobj=gz_fh, mode="w", format=tarfile.PAX_FORMAT) as tf:
                for d_rel in sorted(set(dirs)):
                    info = tarfile.TarInfo(name=f"{d_rel}/")
                    info.type = tarfile.DIRTYPE
                    info.mode = 0o755
                    info.uid = 0
                    info.gid = 0
                    info.uname = ""
                    info.gname = ""
                    info.mtime = 0
                    tf.addfile(info)
                all_files = dict(files)
                all_files["checksums.sha256"] = checksum_bytes
                for f_rel in sorted(all_files):
                    payload = all_files[f_rel]
                    info = tarfile.TarInfo(name=f_rel)
                    info.type = tarfile.REGTYPE
                    info.size = len(payload)
                    info.mode = 0o644
                    info.uid = 0
                    info.gid = 0
                    info.uname = ""
                    info.gname = ""
                    info.mtime = 0
                    tf.addfile(info, io.BytesIO(payload))
        return checksums

    def pack_bytes(
        self,
        files: Mapping[str, bytes],
        dirs: Sequence[str] = (),
    ) -> tuple[bytes, ArchivePackResult]:
        """在纯内存中将文件映射确定性打包为 `.tar.gz` 字节串（零磁盘临时文件）。"""
        norm_dirs, norm_files = self._normalize_in_memory_payload(files, dirs)
        buf = io.BytesIO()
        checksums = self._write_deterministic_tar_gz(buf, norm_dirs, norm_files)
        archive_bytes = buf.getvalue()
        return archive_bytes, ArchivePackResult(
            archive_path=None,
            sha256=_sha256_bytes(archive_bytes),
            size_bytes=len(archive_bytes),
            file_count=len(norm_files) + 1,
            checksums=checksums,
        )

    def pack(self, source_dir: Path | str, output_path: Path | str) -> ArchivePackResult:
        """将规范 Checkpoint 目录原子打包为确定性 `.tar.gz`（含 `checksums.sha256`）。"""
        dirs, files = self._collect_source_files(Path(source_dir))
        out_path = Path(output_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".ckpt_pack_", suffix=".tmp", dir=str(out_path.parent))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as raw_fh:
                checksums = self._write_deterministic_tar_gz(raw_fh, dirs, files)
            os.replace(tmp_path, out_path)
        except BaseException:
            with _suppress_unlink(tmp_path):
                pass
            raise

        archive_sha = _sha256_file(out_path)
        return ArchivePackResult(
            archive_path=out_path,
            sha256=archive_sha,
            size_bytes=out_path.stat().st_size,
            file_count=len(files) + 1,
            checksums=checksums,
        )

    def _inspect_tar_stream(self, raw_fh: BinaryIO) -> tuple[dict[str, bytes], list[str], dict[str, Any], str]:
        """在单遍流式读取中完成归档安全性、固定 6 项结构、SHA-256 校验和与声明式净化检查。"""
        seen_paths: set[str] = set()
        file_paths: set[str] = set()
        dir_paths: set[str] = set()
        top_levels: set[str] = set()
        dirs: list[str] = []
        file_bytes: dict[str, bytes] = {}
        total_bytes = 0
        member_count = 0
        max_stream_bytes = self._max_total_bytes + self._max_members * 8192 + 1_048_576
        hashing_reader = _HashingReader(raw_fh, max_bytes=max_stream_bytes)

        try:
            gz_stream = _StrictGzipStream(hashing_reader, max_decompressed_bytes=max_stream_bytes)
            with tarfile.open(fileobj=gz_stream, mode="r|", bufsize=512) as tf:
                _validate_pax_headers(tf.pax_headers, label="<global>")
                for member in tf:
                    member_count += 1
                    if member_count > self._max_members:
                        raise CheckpointArchiveError("归档成员数量超过上限。")
                    _validate_pax_headers(tf.pax_headers, label="<global>")
                    _validate_pax_headers(member.pax_headers, label=member.name)
                    if member.issym() or member.islnk():
                        raise CheckpointArchiveError(f"禁止符号链接或硬链接（TarSlip）: {member.name!r}")
                    if member.ischr() or member.isblk() or member.isfifo() or member.isdev():
                        raise CheckpointArchiveError(f"禁止设备或特殊文件: {member.name!r}")
                    if not (member.isdir() or member.isfile()):
                        raise CheckpointArchiveError(f"不支持的归档条目类型: {member.name!r}")
                    norm = _normalize_member_path(member.name, allow_dir=member.isdir())
                    if norm in seen_paths:
                        raise CheckpointArchiveError(f"归档包含重复成员路径: {norm!r}")
                    ancestors = _ancestor_prefixes(norm)
                    for anc in ancestors:
                        if anc in file_paths:
                            raise CheckpointArchiveError(f"归档路径冲突（父路径为常规文件）: {norm!r}")
                        dir_paths.add(anc)
                    if member.isdir():
                        if norm in file_paths:
                            raise CheckpointArchiveError(f"归档路径冲突（文件与目录同名并存）: {norm!r}")
                        dir_paths.add(norm)
                        seen_paths.add(norm)
                        top_levels.add(norm.split("/", 1)[0])
                        dirs.append(norm)
                        continue
                    if norm in dir_paths or norm in REQUIRED_ARCHIVE_DIRS:
                        raise CheckpointArchiveError(f"归档路径冲突（文件与目录同名并存）: {norm!r}")
                    seen_paths.add(norm)
                    file_paths.add(norm)
                    top_levels.add(norm.split("/", 1)[0])
                    if member.size < 0 or member.size > self._max_member_bytes:
                        raise CheckpointArchiveError(f"归档单文件体积超过上限: {norm!r}")
                    total_bytes += member.size
                    if total_bytes > self._max_total_bytes:
                        raise CheckpointArchiveError("归档解压总体积超过上限。")
                    extracted = tf.extractfile(member)
                    if extracted is None:
                        raise CheckpointArchiveError(f"无法读取归档文件内容: {norm!r}")
                    data = extracted.read(self._max_member_bytes + 1)
                    if len(data) != member.size or len(data) > self._max_member_bytes:
                        raise CheckpointArchiveError(f"归档文件长度异常: {norm!r}")
                    file_bytes[norm] = data
            # 严格排空 tar EOF 后剩余解压数据并校验单成员 gzip CRC32/ISIZE/无尾随垃圾或拼接
            gz_stream.drain_and_verify_eof()
        except CheckpointArchiveError:
            raise
        except (tarfile.TarError, EOFError, zlib.error) as exc:
            raise CheckpointArchiveError(f"无效的 tar.gz 归档文件: {exc}") from exc
        except OSError as exc:
            raise CheckpointArchiveError(f"读取归档文件失败: {exc}") from exc

        missing = sorted(REQUIRED_ARCHIVE_TOP_LEVEL - top_levels)
        unexpected = sorted(top_levels - REQUIRED_ARCHIVE_TOP_LEVEL)
        if missing:
            raise CheckpointArchiveError(f"归档缺少必需顶层项: {missing}")
        if unexpected:
            raise CheckpointArchiveError(f"归档包含未允许的顶层项: {unexpected}")
        for req_file in sorted(REQUIRED_ARCHIVE_FILES):
            if req_file not in file_bytes:
                raise CheckpointArchiveError(f"必需文件 {req_file!r} 必须为常规文件。")
        for req_dir in sorted(REQUIRED_ARCHIVE_DIRS):
            if req_dir not in dirs and not any(p.startswith(f"{req_dir}/") for p in file_bytes):
                raise CheckpointArchiveError(f"必需项 {req_dir!r} 必须为目录。")

        # 校验 checksums.sha256 与实际文件内容逐字节一致
        try:
            checksum_text = file_bytes["checksums.sha256"].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise CheckpointArchiveError("checksums.sha256 非合法 UTF-8 文本。") from exc
        declared: dict[str, str] = {}
        for line in checksum_text.splitlines():
            if not line.strip():
                continue
            match = _CHECKSUM_LINE_RE.fullmatch(line)
            if match is None:
                raise CheckpointArchiveError(f"checksums.sha256 行格式非法: {line!r}")
            digest, raw_rel = match.group(1), match.group(2)
            norm_rel = _normalize_member_path(raw_rel, allow_dir=False)
            if norm_rel in declared:
                raise CheckpointArchiveError(f"checksums.sha256 存在重复条目: {norm_rel!r}")
            declared[norm_rel] = digest

        actual_payload_files = {k: v for k, v in file_bytes.items() if k != "checksums.sha256"}
        missing_in_checksums = sorted(set(actual_payload_files) - set(declared))
        missing_in_archive = sorted(set(declared) - set(actual_payload_files))
        if missing_in_checksums:
            raise CheckpointArchiveError(f"checksums.sha256 漏记文件: {missing_in_checksums}")
        if missing_in_archive:
            raise CheckpointArchiveError(f"checksums.sha256 引用了不存在的文件: {missing_in_archive}")
        for rel, data in sorted(actual_payload_files.items()):
            actual_sha = _sha256_bytes(data)
            if actual_sha != declared[rel]:
                raise CheckpointArchiveError(f"文件 {rel!r} SHA-256 校验不匹配。")
            self._sanitize_entry(rel, data)

        try:
            manifest = json.loads(file_bytes["manifest.json"].decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError) as exc:
            raise CheckpointArchiveError(f"manifest.json 非合法 UTF-8 JSON 或嵌套过深: {exc}") from exc
        return file_bytes, sorted(dirs), manifest, hashing_reader.hexdigest()

    def _inspect_tar(self, archive_path: Path) -> tuple[dict[str, bytes], list[str], dict[str, Any]]:
        """在解包前全量校验归档安全性、固定 6 项结构、SHA-256 校验和与声明式净化。"""
        if not archive_path.is_file() or archive_path.is_symlink():
            raise CheckpointArchiveError(f"归档文件不存在或为符号链接: {archive_path}")
        try:
            with archive_path.open("rb") as raw_fh:
                file_bytes, dirs, manifest, _ = self._inspect_tar_stream(raw_fh)
        except OSError as exc:
            raise CheckpointArchiveError(f"读取归档文件失败: {exc}") from exc
        return file_bytes, dirs, manifest

    def verify_stream(self, raw_fh: BinaryIO) -> ArchiveVerifyResult:
        """从二进制流直接校验归档安全性、固定 6 项结构、SHA-256 与声明式净化（零落盘）。"""
        file_bytes, _, manifest, archive_sha = self._inspect_tar_stream(raw_fh)
        return ArchiveVerifyResult(
            ok=True,
            sha256=archive_sha,
            manifest=manifest,
            file_count=len(file_bytes),
            entries=tuple(sorted(file_bytes)),
        )

    def verify_bytes(self, data: bytes) -> ArchiveVerifyResult:
        """在纯内存中校验 `.tar.gz` 归档字节串（零磁盘临时文件）。"""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise CheckpointArchiveError("归档字节数据必须为 bytes / bytearray / memoryview。")
        payload = bytes(data)
        max_compressed_bytes = self._max_total_bytes + self._max_members * 8192 + 1_048_576
        if len(payload) > max_compressed_bytes:
            raise CheckpointArchiveError(f"压缩归档字节数超过上限 ({max_compressed_bytes})。")
        return self.verify_stream(io.BytesIO(payload))

    def verify(self, archive_path: Path | str) -> ArchiveVerifyResult:
        """校验归档包的路径安全性、固定 6 项结构、SHA-256 与声明式净化。"""
        path = Path(archive_path)
        if not path.is_file() or path.is_symlink():
            raise CheckpointArchiveError(f"归档文件不存在或为符号链接: {path}")
        try:
            with path.open("rb") as raw_fh:
                return self.verify_stream(raw_fh)
        except OSError as exc:
            raise CheckpointArchiveError(f"读取归档文件失败: {exc}") from exc

    def extract(self, archive_path: Path | str, dest_dir: Path | str) -> ArchiveVerifyResult:
        """先全量校验归档安全性，再解包至同级临时目录并原子替换至 `dest_dir`（失败零残留）。"""
        path = Path(archive_path)
        file_bytes, dirs, manifest = self._inspect_tar(path)
        dest_raw = Path(dest_dir)
        if dest_raw.is_symlink():
            raise CheckpointArchiveError(f"禁止解包至符号链接目标目录: {dest_dir}")
        dest_root = dest_raw.resolve()
        resolved_archive = path.resolve()
        try:
            resolved_archive.relative_to(dest_root)
        except ValueError:
            pass
        else:
            raise CheckpointArchiveError("解包目标目录不得包含源归档文件。")
        archive_sha = _sha256_file(path)
        dest_root.parent.mkdir(parents=True, exist_ok=True)
        stage_dir = Path(tempfile.mkdtemp(prefix=".ckpt_extract_", dir=str(dest_root.parent)))
        stage_root = stage_dir.resolve()
        backup_dir: Path | None = None
        try:
            for d_rel in dirs:
                target_dir = (stage_root / d_rel).resolve()
                try:
                    target_dir.relative_to(stage_root)
                except ValueError as exc:
                    raise CheckpointArchiveError(f"解包目录逃逸目标根路径: {d_rel!r}") from exc
                target_dir.mkdir(parents=True, exist_ok=True)
            for f_rel, data in sorted(file_bytes.items()):
                target_file = (stage_root / f_rel).resolve()
                try:
                    target_file.relative_to(stage_root)
                except ValueError as exc:
                    raise CheckpointArchiveError(f"解包文件逃逸目标根路径: {f_rel!r}") from exc
                target_file.parent.mkdir(parents=True, exist_ok=True)
                target_file.write_bytes(data)
            if dest_root.exists():
                if not dest_root.is_dir():
                    raise CheckpointArchiveError(f"解包目标路径已存在且非目录: {dest_dir}")
                backup_dir = Path(tempfile.mkdtemp(prefix=".ckpt_bak_", dir=str(dest_root.parent)))
                backup_dir.rmdir()
                os.replace(dest_root, backup_dir)
                try:
                    os.replace(stage_root, dest_root)
                except BaseException:
                    os.replace(backup_dir, dest_root)
                    backup_dir = None
                    raise
                shutil.rmtree(backup_dir, ignore_errors=True)
            else:
                os.replace(stage_root, dest_root)
        except BaseException:
            if stage_root.exists():
                shutil.rmtree(stage_root, ignore_errors=True)
            raise
        return ArchiveVerifyResult(
            ok=True,
            sha256=archive_sha,
            manifest=manifest,
            file_count=len(file_bytes),
            entries=tuple(sorted(file_bytes)),
        )


class _suppress_unlink:
    """内部辅助上下文：清理打包失败时的临时文件。"""

    def __init__(self, path: Path) -> None:
        self._path = path

    def __enter__(self) -> None:
        return None

    def __exit__(self, *_: Any) -> None:
        try:
            self._path.unlink(missing_ok=True)
        except OSError:
            pass


__all__ = [
    "ArchivePackResult",
    "ArchiveVerifyResult",
    "CheckpointArchiver",
    "CheckpointArchiveError",
    "PAYLOAD_TOP_LEVEL",
    "REQUIRED_ARCHIVE_DIRS",
    "REQUIRED_ARCHIVE_FILES",
    "REQUIRED_ARCHIVE_TOP_LEVEL",
]
