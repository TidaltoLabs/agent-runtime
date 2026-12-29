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
import tarfile
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

from tidaltolabs.agent_runtime.errors import CheckpointArchiveError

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
_PRIVATE_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")
_CHECKSUM_LINE_RE = re.compile(r"^([0-9a-f]{64})  (.+)$")


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _normalize_member_path(raw_name: str, *, allow_dir: bool) -> str:
    """严格规范化并校验归档成员相对路径，彻底拦截 TarSlip / 绝对路径 / 盘符 / NUL。"""
    if not isinstance(raw_name, str) or not raw_name:
        raise CheckpointArchiveError("归档成员路径为空。")
    if "\x00" in raw_name:
        raise CheckpointArchiveError(f"归档成员路径包含 NUL 字节: {raw_name!r}")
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
    name = PurePosixPath(rel_path).name
    for pat in patterns:
        if fnmatch.fnmatch(rel_path, pat) or fnmatch.fnmatch(name, pat):
            return pat
    return None


def _scan_manifest_forbidden_keys(obj: Any, path: str = "$") -> None:
    if isinstance(obj, Mapping):
        for k, v in obj.items():
            norm_k = str(k).strip().lower().replace("-", "_")
            if norm_k in _FORBIDDEN_MANIFEST_KEYS:
                raise CheckpointArchiveError(f"manifest.json 包含禁止的可执行字段 {path}.{k}。")
            _scan_manifest_forbidden_keys(v, f"{path}.{k}")
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _scan_manifest_forbidden_keys(item, f"{path}[{idx}]")


@dataclass(frozen=True, slots=True)
class ArchivePackResult:
    """确定性归档打包结果摘要。"""

    archive_path: Path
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
        if rel_path == "manifest.json":
            try:
                manifest = json.loads(data.decode("utf-8"))
            except (UnicodeDecodeError, ValueError) as exc:
                raise CheckpointArchiveError(f"manifest.json 非合法 UTF-8 JSON: {exc}") from exc
            if not isinstance(manifest, dict):
                raise CheckpointArchiveError("manifest.json 顶层必须为 JSON 对象。")
            _scan_manifest_forbidden_keys(manifest)
        if rel_path == "eval_report.json":
            try:
                report = json.loads(data.decode("utf-8"))
            except (UnicodeDecodeError, ValueError) as exc:
                raise CheckpointArchiveError(f"eval_report.json 非合法 UTF-8 JSON: {exc}") from exc
            if not isinstance(report, dict):
                raise CheckpointArchiveError("eval_report.json 顶层必须为 JSON 对象。")
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            return
        if _PRIVATE_KEY_RE.search(text):
            raise CheckpointArchiveError(f"归档成员 {rel_path!r} 疑似包含明文私钥，已拦截。")
        if top == "surface" and self._verdict_markers:
            for marker in self._verdict_markers:
                if marker in text:
                    raise CheckpointArchiveError(f"surface/ 资产 {rel_path!r} 命中禁止的评判标记词，已拦截。")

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
                data = top_path.read_bytes()
                total_bytes += len(data)
                if len(data) > self._max_member_bytes or total_bytes > self._max_total_bytes:
                    raise CheckpointArchiveError("归档内容体积超过上限。")
                self._sanitize_entry(top_name, data)
                files[top_name] = data

        if len(files) + len(dirs) + 1 > self._max_members:
            raise CheckpointArchiveError("归档成员数量超过上限。")
        return sorted(dirs), files

    def pack(self, source_dir: Path | str, output_path: Path | str) -> ArchivePackResult:
        """将规范 Checkpoint 目录原子打包为确定性 `.tar.gz`（含 `checksums.sha256`）。"""
        dirs, files = self._collect_source_files(Path(source_dir))
        checksums = {rel: _sha256_bytes(files[rel]) for rel in sorted(files)}
        checksum_lines = [f"{digest}  {rel}" for rel, digest in checksums.items()]
        checksum_bytes = ("\n".join(checksum_lines) + "\n").encode("utf-8")

        out_path = Path(output_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".ckpt_pack_", suffix=".tmp", dir=str(out_path.parent))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as raw_fh:
                with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, mtime=0) as gz_fh:
                    with tarfile.open(fileobj=gz_fh, mode="w", format=tarfile.PAX_FORMAT) as tf:
                        for d_rel in dirs:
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

    def _inspect_tar(self, archive_path: Path) -> tuple[dict[str, bytes], list[str], dict[str, Any]]:
        """在解包前全量校验归档安全性、固定 6 项结构、SHA-256 校验和与声明式净化。"""
        if not archive_path.is_file() or archive_path.is_symlink():
            raise CheckpointArchiveError(f"归档文件不存在或为符号链接: {archive_path}")

        seen_paths: set[str] = set()
        top_levels: set[str] = set()
        dirs: list[str] = []
        file_bytes: dict[str, bytes] = {}
        total_bytes = 0
        member_count = 0

        try:
            with tarfile.open(archive_path, mode="r:gz") as tf:
                for member in tf.getmembers():
                    member_count += 1
                    if member_count > self._max_members:
                        raise CheckpointArchiveError("归档成员数量超过上限。")
                    if member.issym() or member.islnk():
                        raise CheckpointArchiveError(f"禁止符号链接或硬链接（TarSlip）: {member.name!r}")
                    if member.ischr() or member.isblk() or member.isfifo() or member.isdev():
                        raise CheckpointArchiveError(f"禁止设备或特殊文件: {member.name!r}")
                    if not (member.isdir() or member.isfile()):
                        raise CheckpointArchiveError(f"不支持的归档条目类型: {member.name!r}")
                    norm = _normalize_member_path(member.name, allow_dir=member.isdir())
                    if norm in seen_paths:
                        raise CheckpointArchiveError(f"归档包含重复成员路径: {norm!r}")
                    seen_paths.add(norm)
                    top_levels.add(norm.split("/", 1)[0])
                    if member.isdir():
                        dirs.append(norm)
                        continue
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
        except tarfile.TarError as exc:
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

        manifest = json.loads(file_bytes["manifest.json"].decode("utf-8"))
        return file_bytes, sorted(dirs), manifest

    def verify(self, archive_path: Path | str) -> ArchiveVerifyResult:
        """校验归档包的路径安全性、固定 6 项结构、SHA-256 与声明式净化。"""
        path = Path(archive_path)
        file_bytes, _, manifest = self._inspect_tar(path)
        return ArchiveVerifyResult(
            ok=True,
            sha256=_sha256_file(path),
            manifest=manifest,
            file_count=len(file_bytes),
            entries=tuple(sorted(file_bytes)),
        )

    def extract(self, archive_path: Path | str, dest_dir: Path | str) -> ArchiveVerifyResult:
        """先全量校验归档安全性，再严格限域解包至 `dest_dir`。"""
        path = Path(archive_path)
        file_bytes, dirs, manifest = self._inspect_tar(path)
        dest_root = Path(dest_dir).resolve()
        dest_root.mkdir(parents=True, exist_ok=True)
        for d_rel in dirs:
            target_dir = (dest_root / d_rel).resolve()
            try:
                target_dir.relative_to(dest_root)
            except ValueError as exc:
                raise CheckpointArchiveError(f"解包目录逃逸目标根路径: {d_rel!r}") from exc
            target_dir.mkdir(parents=True, exist_ok=True)
        for f_rel, data in sorted(file_bytes.items()):
            target_file = (dest_root / f_rel).resolve()
            try:
                target_file.relative_to(dest_root)
            except ValueError as exc:
                raise CheckpointArchiveError(f"解包文件逃逸目标根路径: {f_rel!r}") from exc
            target_file.parent.mkdir(parents=True, exist_ok=True)
            target_file.write_bytes(data)
        return ArchiveVerifyResult(
            ok=True,
            sha256=_sha256_file(path),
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
