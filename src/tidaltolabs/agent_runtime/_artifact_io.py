"""本地产物存储私有原子文件提交、跨进程锁与路径/目录扫描辅助。"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import shutil
import threading
import uuid
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

from tidaltolabs.agent_runtime._time import utc_now as _utc_now
from tidaltolabs.agent_runtime.errors import ArtifactSecurityError, ArtifactTooLargeError

try:
    import fcntl as _fcntl
except ImportError:  # pragma: no cover - 仅非 POSIX 平台兜底
    _fcntl = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_SAFE_UID_RE = re.compile(r"[^A-Za-z0-9_-]")
_SAFE_EXT_RE = re.compile(r"^[a-z0-9]{1,10}$")
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e%2e|2f|5c|00)", re.IGNORECASE)


def _has_control_or_nul(value: str) -> bool:
    """检查字符串是否包含 NUL、ASCII 控制字符或 C1 控制字符（0x80..0x9F）。"""
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F or 0x80 <= ord(ch) <= 0x9F for ch in value)


def _validate_max_size_bytes(max_size_bytes: int | None) -> int | None:
    """校验 max_size_bytes 配置合法性（必须为 None 或正整数且非布尔）。"""
    if max_size_bytes is None:
        return None
    if isinstance(max_size_bytes, bool) or not isinstance(max_size_bytes, int) or max_size_bytes <= 0:
        raise ValueError(f"max_size_bytes 必须为正整数或 None: {max_size_bytes!r}")
    return max_size_bytes


def _check_size_limit(size_bytes: int, max_size_bytes: int | None) -> None:
    """校验产物字节数未超过上限，超限抛出 HTTP 413 语义的 ArtifactTooLargeError。"""
    if max_size_bytes is not None and size_bytes > max_size_bytes:
        raise ArtifactTooLargeError(
            f"产物大小 {size_bytes} 字节超过允许上限 {max_size_bytes} 字节。",
            size_bytes=size_bytes,
            max_size_bytes=max_size_bytes,
        )


def validate_object_key(key: str | None) -> str:
    """校验对象存储键名合法性并阻止路径穿越、反斜杠、编码穿越、控制字符与非法空段。"""
    raw = key or ""
    if _has_control_or_nul(raw) or "\\" in raw or _ENCODED_TRAVERSAL_RE.search(raw):
        raise ArtifactSecurityError("非法或包含危险控制字符/反斜杠/编码穿越的对象路径")
    clean = raw.strip().lstrip("/")
    if not clean or clean.endswith("/"):
        raise ArtifactSecurityError("非法或空对象路径")
    parts = clean.split("/")
    if any(seg in {"", ".", ".."} for seg in parts):
        raise ArtifactSecurityError("非法或包含路径穿越成分的对象路径")
    return clean


def build_scoped_object_key(
    *,
    owner_id: str | int,
    artifact_uid: str,
    ext: str = "bin",
    prefix: str = "artifacts",
    now: datetime | None = None,
) -> str:
    """生成隔离至用户目录的对象存储路径：`{prefix}/{yyyy}/{mm}/{owner_id}/{artifact_uid}.{ext}`。"""
    raw_prefix = prefix or "artifacts"
    if _has_control_or_nul(raw_prefix) or "\\" in raw_prefix or _ENCODED_TRAVERSAL_RE.search(raw_prefix):
        raise ArtifactSecurityError(f"非法 prefix: {prefix!r}")
    stripped_prefix = raw_prefix.strip().strip("/")
    prefix_parts = stripped_prefix.split("/") if stripped_prefix else ["artifacts"]
    if any(seg in {"", ".", ".."} for seg in prefix_parts):
        raise ArtifactSecurityError(f"prefix 包含非法路径段: {prefix!r}")
    clean_prefix = "/".join(prefix_parts)

    raw_uid = artifact_uid or ""
    if _has_control_or_nul(raw_uid):
        raise ArtifactSecurityError(f"非法 artifact_uid: {artifact_uid!r}")
    clean_uid = _SAFE_UID_RE.sub("", raw_uid)[:64]
    if not clean_uid:
        raise ArtifactSecurityError("非法的任务或产物标识，无法构建对象路径")

    raw_ext = ext or "bin"
    if _has_control_or_nul(raw_ext):
        raise ArtifactSecurityError(f"非法文件扩展名: {ext!r}")
    clean_ext = raw_ext.strip().lstrip(".").lower()
    if not _SAFE_EXT_RE.match(clean_ext):
        raise ArtifactSecurityError(f"不支持的文件扩展名: {ext!r}")

    if isinstance(owner_id, bool):
        raise ArtifactSecurityError(f"非法 owner_id: {owner_id!r}")
    raw_owner = str(owner_id)
    if (
        _has_control_or_nul(raw_owner)
        or "\\" in raw_owner
        or "/" in raw_owner
        or _ENCODED_TRAVERSAL_RE.search(raw_owner)
    ):
        raise ArtifactSecurityError(f"非法 owner_id: {owner_id!r}")
    owner_seg = raw_owner.strip()
    if not owner_seg or owner_seg in {".", ".."} or not _SAFE_SEGMENT_RE.match(owner_seg):
        raise ArtifactSecurityError(f"非法 owner_id: {owner_id!r}")
    ts = now or _utc_now()
    return f"{clean_prefix}/{ts:%Y/%m}/{owner_seg}/{clean_uid}.{clean_ext}"


def _validate_segment(val: str, *, field_name: str) -> str:
    """校验路径段，防止目录穿越、反斜杠、ASCII/C1 控制字符与非法分隔符。"""
    if _has_control_or_nul(val) or "\\" in val or "/" in val or _ENCODED_TRAVERSAL_RE.search(val):
        raise ArtifactSecurityError(f"非法 {field_name}: {val!r}")
    cleaned = val.strip()
    if not cleaned or cleaned in {".", ".."}:
        raise ArtifactSecurityError(f"非法 {field_name}: {val!r}")
    if not _SAFE_SEGMENT_RE.match(cleaned):
        raise ArtifactSecurityError(f"{field_name} 包含不允许的字符: {val!r}")
    return cleaned


def _sanitize_filename(filename: str) -> str:
    """保留可读文件名并剥离任何目录成分与控制字符。"""
    cleaned = "".join(ch for ch in filename if ord(ch) >= 0x20 and ord(ch) != 0x7F and not (0x80 <= ord(ch) <= 0x9F))
    base = Path(cleaned.replace("\\", "/")).name.strip()
    if not base or base in {".", ".."}:
        return "artifact.bin"
    return re.sub(r"[^A-Za-z0-9._\-\u4e00-\u9fff]", "_", base)


@contextlib.contextmanager
def _file_lock_sync(lock_path: Path, *, shared: bool = False) -> Iterator[None]:
    """跨进程文件锁（POSIX fcntl.flock + fstat/stat inode 校验重锁循环，消除 unlink 替换竞态）。"""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    if _fcntl is None:  # pragma: no cover
        yield
        return
    mode = _fcntl.LOCK_SH if shared else _fcntl.LOCK_EX
    while True:
        lock_fh = lock_path.open("a+b")
        try:
            _fcntl.flock(lock_fh.fileno(), mode)
            # P1-6：核验持锁 fd 与磁盘当前路径inode 一致；若已被并发 GC 替换/删除则闭句柄重试
            try:
                fd_stat = os.fstat(lock_fh.fileno())
                path_stat = os.stat(lock_path)
            except FileNotFoundError:
                _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_UN)
                lock_fh.close()
                continue
            if fd_stat.st_ino != path_stat.st_ino or fd_stat.st_dev != path_stat.st_dev:
                _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_UN)
                lock_fh.close()
                continue
            break
        except BaseException:
            with contextlib.suppress(OSError):
                lock_fh.close()
            raise
    try:
        yield
    finally:
        with contextlib.suppress(OSError):
            _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_UN)
        with contextlib.suppress(OSError):
            lock_fh.close()


class _StageCancelledError(BaseException):
    """内部标记：阶段 1 后台线程在原子提交前检测到协程已取消。"""


def _atomic_commit_pair_sync(
    target: Path,
    meta_path: Path,
    stage_data: Callable[[Path], str],
    *,
    cancel_flag: threading.Event | None = None,
) -> None:
    """同目录临时文件 + 旧目标备份原子提交数据与元数据；任何阶段失败或取消均保留或恢复完好旧产物。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    token = uuid.uuid4().hex[:8]
    part_path = target.with_name(f".{target.name}.{token}.part")
    meta_tmp = meta_path.with_name(f".{meta_path.name}.{token}.tmp")
    backup_target = target.with_name(f".{target.name}.{token}.bak")
    had_existing_target = False
    target_replaced = False
    meta_replaced = False
    try:
        meta_json = stage_data(part_path)
        if cancel_flag is not None and cancel_flag.is_set():
            raise _StageCancelledError()
        meta_tmp.write_text(meta_json, encoding="utf-8")
        if cancel_flag is not None and cancel_flag.is_set():
            raise _StageCancelledError()
        if target.exists():
            try:
                os.link(target, backup_target)
            except OSError:
                shutil.copy2(target, backup_target)
            had_existing_target = True
        if cancel_flag is not None and cancel_flag.is_set():
            raise _StageCancelledError()
        os.replace(part_path, target)
        target_replaced = True
        os.replace(meta_tmp, meta_path)
        meta_replaced = True
    except BaseException:
        with contextlib.suppress(OSError):
            if part_path.exists():
                part_path.unlink()
        with contextlib.suppress(OSError):
            if meta_tmp.exists():
                meta_tmp.unlink()
        if target_replaced and not meta_replaced:
            with contextlib.suppress(OSError):
                if had_existing_target and backup_target.exists():
                    os.replace(backup_target, target)
                elif not had_existing_target and target.exists():
                    target.unlink()
        raise
    finally:
        with contextlib.suppress(OSError):
            if backup_target.exists():
                backup_target.unlink()


async def _best_effort_unlink_src(src: Path, storage_key: str) -> None:
    """阶段 2 独立 best-effort 删除源文件；绝不回滚已提交目标产物。"""
    unlink_task = asyncio.create_task(asyncio.to_thread(src.unlink, True))
    try:
        await asyncio.shield(unlink_task)
    except asyncio.CancelledError:
        if not unlink_task.done():
            with contextlib.suppress(BaseException):
                await unlink_task
        logger.warning("产物已提交但删除源文件阶段被取消，保留已提交产物 storage_key=%s src=%s", storage_key, src)
        raise
    except OSError:
        logger.warning(
            "产物已提交但删除源文件失败，保留已提交产物 storage_key=%s src=%s",
            storage_key,
            src,
            exc_info=True,
        )


def _collect_expired_meta_sync(
    root: Path,
    cutoff: datetime,
    scan_limit: int,
    record_cls: type[Any],
) -> list[tuple[str, Path]]:
    """有界栈式 os.scandir 枚举过期元数据文件（避免无界 rglob 内存暴涨）。"""
    candidates: list[tuple[str, Path]] = []
    scanned = 0
    stack: list[Path] = [root]
    while stack and scanned < scan_limit:
        cur_dir = stack.pop()
        try:
            with os.scandir(cur_dir) as entries:
                for entry in entries:
                    if scanned >= scan_limit:
                        break
                    try:
                        if entry.is_symlink():
                            continue
                        if entry.is_dir(follow_symlinks=False):
                            if entry.name != ".locks":
                                stack.append(Path(entry.path))
                            continue
                    except OSError:
                        continue
                    if not entry.name.endswith(".meta.json"):
                        continue
                    scanned += 1
                    meta_path = Path(entry.path)
                    try:
                        raw = json.loads(meta_path.read_text(encoding="utf-8"))
                        rec = record_cls.model_validate(raw)
                    except Exception:
                        continue
                    if rec.ref.expires_at is not None and rec.ref.expires_at <= cutoff:
                        candidates.append((rec.ref.storage_key, meta_path))
        except OSError:
            continue
    return candidates
