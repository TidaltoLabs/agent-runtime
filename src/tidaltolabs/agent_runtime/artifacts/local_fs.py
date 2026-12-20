"""基于本地目录的产物存储安全适配器（LocalFsArtifactStore，含 .locks 锁文件回收）。"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import os
import shutil
import threading
import time
import weakref
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, BinaryIO

from pydantic import ValidationError
from tidaltolabs.agent_protocol import ArtifactRef

from tidaltolabs.agent_runtime._artifact_io import (
    _ENCODED_TRAVERSAL_RE,
    _atomic_commit_pair_sync,
    _best_effort_unlink_src,
    _check_size_limit,
    _collect_expired_meta_sync,
    _file_lock_sync,
    _has_control_or_nul,
    _sanitize_filename,
    _validate_max_size_bytes,
    _validate_segment,
)
from tidaltolabs.agent_runtime._time import utc_now as _utc_now
from tidaltolabs.agent_runtime.artifacts.protocol import StoredArtifactRecord
from tidaltolabs.agent_runtime.errors import ArtifactSecurityError

try:
    import fcntl as _fcntl
except ImportError:  # pragma: no cover - 仅非 POSIX 平台兜底
    _fcntl = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)


def _gc_stale_locks_sync(locks_dir: Path, *, max_age_seconds: float) -> int:
    """低频安全回收超过宽限期且当前空闲可非阻塞独占锁定的陈旧 `.lock` 文件。

    配合 `_file_lock_sync` 的 `fstat`/`stat` inode 重锁校验循环彻底消除 POSIX 替换竞态。
    """
    if not locks_dir.is_dir():
        return 0
    cutoff = time.time() - max(0.0, float(max_age_seconds))
    removed = 0
    try:
        with os.scandir(locks_dir) as entries:
            for entry in entries:
                if not entry.name.endswith(".lock"):
                    continue
                lock_path = Path(entry.path)
                try:
                    if entry.is_symlink():
                        continue
                    st = os.stat(lock_path)
                except OSError:
                    continue
                if st.st_mtime > cutoff:
                    continue
                if _fcntl is None:  # pragma: no cover
                    with contextlib.suppress(OSError):
                        lock_path.unlink()
                        removed += 1
                    continue
                try:
                    with lock_path.open("r+b") as lock_fh:
                        try:
                            _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
                        except OSError:
                            continue
                        try:
                            fd_st = os.fstat(lock_fh.fileno())
                            cur_st = os.stat(lock_path)
                            if (
                                fd_st.st_ino == cur_st.st_ino
                                and fd_st.st_dev == cur_st.st_dev
                                and cur_st.st_mtime <= cutoff
                            ):
                                lock_path.unlink()
                                removed += 1
                        except OSError:
                            continue
                        finally:
                            with contextlib.suppress(OSError):
                                _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_UN)
                except OSError:
                    continue
    except OSError:
        return removed
    return removed


class LocalFsArtifactStore:
    """基于本地目录的产物存储实现（按 storage_key 细粒度锁、原子备份覆写、锁文件回收与防 symlink/穿越）。"""

    def __init__(self, root_dir: str | Path, *, max_size_bytes: int | None = None) -> None:
        self._max_size_bytes = _validate_max_size_bytes(max_size_bytes)
        self._root = Path(root_dir).resolve()
        self._root.mkdir(parents=True, exist_ok=True)
        self._key_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()
        self._key_refcounts: dict[str, int] = {}

    @contextlib.asynccontextmanager
    async def _use_key_lock(self, storage_key: str) -> AsyncIterator[int]:
        """获取细粒度锁并维护在途引用计数（返回值 1 表示无其他同进程并发等待者）。"""
        lock = self._key_locks.get(storage_key)
        if lock is None:
            lock = asyncio.Lock()
            self._key_locks[storage_key] = lock
        self._key_refcounts[storage_key] = self._key_refcounts.get(storage_key, 0) + 1
        try:
            async with lock:
                yield self._key_refcounts.get(storage_key, 1)
        finally:
            remaining = self._key_refcounts.get(storage_key, 1) - 1
            if remaining <= 0:
                self._key_refcounts.pop(storage_key, None)
            else:
                self._key_refcounts[storage_key] = remaining

    def _resolve_safe_path(self, storage_key: str) -> Path:
        if (
            not storage_key
            or _has_control_or_nul(storage_key)
            or "\\" in storage_key
            or _ENCODED_TRAVERSAL_RE.search(storage_key)
            or storage_key.startswith("/")
            or storage_key.endswith("/")
        ):
            raise ArtifactSecurityError(f"非法 storage_key: {storage_key!r}")
        parts = storage_key.split("/")
        if any(p in {"", ".", ".."} for p in parts):
            raise ArtifactSecurityError(f"检测到路径穿越成分: {storage_key!r}")
        cur = self._root
        for part in parts:
            cur = cur / part
            if cur.is_symlink():
                raise ArtifactSecurityError(f"禁止访问符号链接路径: {storage_key!r}")
        candidate = cur.resolve()
        try:
            candidate.relative_to(self._root)
        except ValueError as exc:
            raise ArtifactSecurityError(f"目标路径越界: {storage_key!r}") from exc
        return candidate

    def _lock_path(self, target: Path) -> Path:
        # 锁文件统一收口至根目录 .locks/ 下，避免污染业务产物目录及干扰目录枚举
        rel = str(target.relative_to(self._root))
        digest = hashlib.sha256(rel.encode("utf-8")).hexdigest()[:32]
        return self._root / ".locks" / f"{digest}.lock"

    def _meta_path(self, data_path: Path) -> Path:
        return data_path.with_name(f"{data_path.name}.meta.json")

    def _check_access_and_load_meta(
        self,
        storage_key: str,
        target: Path,
        meta_path: Path,
        *,
        expected_owner_id: str | None,
    ) -> StoredArtifactRecord:
        if target.is_symlink() or meta_path.is_symlink():
            raise ArtifactSecurityError(f"禁止访问符号链接产物: {storage_key!r}")
        if not target.is_file() or not meta_path.is_file():
            raise FileNotFoundError(f"产物不存在: {storage_key}")
        if self._meta_path(target.resolve()) != meta_path.resolve():
            raise ArtifactSecurityError(f"产物元数据路径不一致: {storage_key!r}")
        rec = StoredArtifactRecord.model_validate_json(meta_path.read_text(encoding="utf-8"))
        if expected_owner_id is not None and (rec.owner_id is None or rec.owner_id != expected_owner_id):
            raise ArtifactSecurityError("无权读取其他用户或无归属者的产物。")
        if rec.ref.expires_at is not None and rec.ref.expires_at <= _utc_now():
            raise FileNotFoundError(f"产物已过期: {storage_key}")
        return rec

    async def save(
        self,
        artifact_uid: str,
        filename: str,
        mime_type: str,
        content: bytes,
        *,
        scope: str = "default",
        owner_id: str | None = None,
        ttl_seconds: int | None = None,
    ) -> ArtifactRef:
        safe_scope = _validate_segment(scope, field_name="scope")
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        safe_name = _sanitize_filename(filename)
        payload = bytes(content)
        _check_size_limit(len(payload), self._max_size_bytes)
        storage_key = f"{safe_scope}/{safe_uid}/{safe_name}"
        target = self._resolve_safe_path(storage_key)
        meta_path = self._meta_path(target)

        now = _utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds) if ttl_seconds and ttl_seconds > 0 else None
        ref = ArtifactRef(
            artifact_uid=safe_uid,
            filename=safe_name,
            mime_type=mime_type,
            size_bytes=len(payload),
            storage_key=storage_key,
            expires_at=expires_at,
        )
        meta_json = StoredArtifactRecord(ref=ref, owner_id=owner_id, created_at=now).model_dump_json(by_alias=True)

        def _stage(part_path: Path) -> str:
            part_path.write_bytes(payload)
            return meta_json

        lock_path = self._lock_path(target)

        def _commit_locked() -> None:
            with _file_lock_sync(lock_path, shared=False):
                _atomic_commit_pair_sync(target, meta_path, _stage, cancel_flag=cancel_flag)

        async with self._use_key_lock(storage_key):
            cancel_flag = threading.Event()
            write_task = asyncio.create_task(asyncio.to_thread(_commit_locked))
            try:
                await asyncio.shield(write_task)
            except BaseException:
                cancel_flag.set()
                if not write_task.done():
                    with contextlib.suppress(BaseException):
                        await write_task
                raise
        return ref

    async def read_bytes(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> tuple[ArtifactRef, bytes]:
        target = self._resolve_safe_path(storage_key)
        meta_path = self._meta_path(target)
        lock_path = self._lock_path(target)

        def _read_sync() -> tuple[ArtifactRef, bytes]:
            with _file_lock_sync(lock_path, shared=True):
                rec = self._check_access_and_load_meta(
                    storage_key, target, meta_path, expected_owner_id=expected_owner_id
                )
                return rec.ref, target.read_bytes()

        async with self._use_key_lock(storage_key):
            return await asyncio.to_thread(_read_sync)

    async def save_file(
        self,
        artifact_uid: str,
        filename: str,
        mime_type: str,
        source_path: str | Path,
        *,
        scope: str = "default",
        owner_id: str | None = None,
        ttl_seconds: int | None = None,
        move: bool = False,
    ) -> ArtifactRef:
        """两阶段提交大体积产物归档：阶段 1 独立拷贝+备份原子提交，阶段 2 best-effort 删源。"""
        safe_scope = _validate_segment(scope, field_name="scope")
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        safe_name = _sanitize_filename(filename)
        storage_key = f"{safe_scope}/{safe_uid}/{safe_name}"
        target = self._resolve_safe_path(storage_key)
        meta_path = self._meta_path(target)
        src = Path(source_path)

        now = _utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds) if ttl_seconds and ttl_seconds > 0 else None

        def _stat_src_sync() -> None:
            if not src.is_file():
                raise FileNotFoundError(f"源产物文件不存在: {source_path}")
            src_resolved = src.resolve()
            if src_resolved in {target, meta_path.resolve()}:
                raise ArtifactSecurityError("源文件路径不能与目标归档或元数据路径相同")
            _check_size_limit(src.stat().st_size, self._max_size_bytes)

        committed_box: list[ArtifactRef] = []

        def _stage_copy(part_path: Path) -> str:
            # 统一先拷贝至同目录临时文件，避免硬链接在阶段 2 unlink 失败时源与目标共享 inode
            shutil.copyfile(src, part_path)
            actual_size = part_path.stat().st_size
            _check_size_limit(actual_size, self._max_size_bytes)
            committed_ref = ArtifactRef(
                artifact_uid=safe_uid,
                filename=safe_name,
                mime_type=mime_type,
                size_bytes=actual_size,
                storage_key=storage_key,
                expires_at=expires_at,
            )
            committed_box.append(committed_ref)
            return StoredArtifactRecord(ref=committed_ref, owner_id=owner_id, created_at=now).model_dump_json(
                by_alias=True
            )

        lock_path = self._lock_path(target)

        def _commit_copy_locked() -> None:
            with _file_lock_sync(lock_path, shared=False):
                _atomic_commit_pair_sync(target, meta_path, _stage_copy, cancel_flag=cancel_flag)

        async with self._use_key_lock(storage_key):
            await asyncio.to_thread(_stat_src_sync)
            cancel_flag = threading.Event()
            transfer_task = asyncio.create_task(asyncio.to_thread(_commit_copy_locked))
            try:
                await asyncio.shield(transfer_task)
            except BaseException:
                cancel_flag.set()
                if not transfer_task.done():
                    with contextlib.suppress(BaseException):
                        await transfer_task
                raise

        ref = committed_box[-1]
        if move:
            await _best_effort_unlink_src(src, storage_key)
        return ref

    async def open_stream(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
        chunk_size: int = 65536,
    ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
        """锁内校权、验元数据一致性并立即打开 fd 消 TOCTOU；请配合 `contextlib.aclosing(stream)` 消费。"""
        target = self._resolve_safe_path(storage_key)
        meta_path = self._meta_path(target)
        lock_path = self._lock_path(target)

        def _open_sync() -> tuple[StoredArtifactRecord, BinaryIO]:
            with _file_lock_sync(lock_path, shared=True):
                rec = self._check_access_and_load_meta(
                    storage_key, target, meta_path, expected_owner_id=expected_owner_id
                )
                return rec, target.open("rb")

        async with self._use_key_lock(storage_key):
            rec, fh = await asyncio.to_thread(_open_sync)

        step = max(1, int(chunk_size))
        finalizer_box: list[weakref.finalize[Any, Any]] = []

        def _close_fh_sync(file_obj: BinaryIO) -> None:
            with contextlib.suppress(Exception):
                if not file_obj.closed:
                    file_obj.close()

        async def _file_chunks() -> AsyncIterator[bytes]:
            try:
                while True:
                    chunk = await asyncio.to_thread(fh.read, step)
                    if not chunk:
                        break
                    yield chunk
            finally:
                if finalizer_box:
                    finalizer_box[0].detach()
                try:
                    await asyncio.shield(asyncio.to_thread(_close_fh_sync, fh))
                except BaseException:
                    _close_fh_sync(fh)

        stream = _file_chunks()
        # 兜底防止调用方未消费/未调用 aclose() 时底层文件描述符泄漏
        finalizer_box.append(weakref.finalize(stream, _close_fh_sync, fh))
        return rec.ref, stream

    async def get_ref(self, artifact_uid: str) -> ArtifactRef | None:
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        now = _utc_now()

        def _scan_ref_sync() -> ArtifactRef | None:
            try:
                scope_iter = os.scandir(self._root)
            except OSError:
                return None
            with scope_iter as scope_entries:
                for scope_entry in scope_entries:
                    try:
                        if (
                            scope_entry.name == ".locks"
                            or scope_entry.is_symlink()
                            or not scope_entry.is_dir(follow_symlinks=False)
                        ):
                            continue
                    except OSError:
                        continue
                    uid_dir = Path(scope_entry.path) / safe_uid
                    if uid_dir.is_symlink() or not uid_dir.is_dir():
                        continue
                    try:
                        file_iter = os.scandir(uid_dir)
                    except OSError:
                        continue
                    with file_iter as file_entries:
                        for f_entry in file_entries:
                            if not f_entry.name.endswith(".meta.json") or f_entry.is_symlink():
                                continue
                            meta = Path(f_entry.path)
                            try:
                                rec = StoredArtifactRecord.model_validate_json(meta.read_text(encoding="utf-8"))
                                data_path = self._resolve_safe_path(rec.ref.storage_key)
                            except Exception:
                                continue
                            if self._meta_path(data_path) != meta.resolve():
                                logger.warning("忽略路径与元数据不一致的产物索引 meta=%s", meta)
                                continue
                            if data_path.is_file() and (rec.ref.expires_at is None or rec.ref.expires_at > now):
                                return rec.ref
            return None

        return await asyncio.to_thread(_scan_ref_sync)

    async def delete(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> bool:
        target = self._resolve_safe_path(storage_key)
        meta_path = self._meta_path(target)
        lock_path = self._lock_path(target)

        def _delete_sync() -> bool:
            # P1-6：热路径不再即时 unlink .locks/*.lock，避免 POSIX flock inode 替换竞态
            with _file_lock_sync(lock_path, shared=False):
                if meta_path.is_symlink():
                    raise ArtifactSecurityError(f"禁止删除符号链接元数据: {storage_key!r}")
                existed = target.exists() or meta_path.exists()
                if not existed:
                    return False
                if expected_owner_id is not None:
                    if not meta_path.is_file():
                        raise ArtifactSecurityError("无权删除无元信息或无归属者的产物。")
                    try:
                        rec = StoredArtifactRecord.model_validate_json(meta_path.read_text(encoding="utf-8"))
                    except (ValidationError, ValueError) as exc:
                        raise ArtifactSecurityError("元数据已损坏，按 Fail-Closed 拒绝带属主校验删除。") from exc
                    if rec.owner_id is None or rec.owner_id != expected_owner_id:
                        raise ArtifactSecurityError("无权删除其他用户或无归属者的产物。")
                if target.exists():
                    target.unlink()
                if meta_path.exists():
                    meta_path.unlink()
                return True

        async with self._use_key_lock(storage_key):
            return await asyncio.to_thread(_delete_sync)

    async def gc_idle_locks(self, *, max_age_seconds: float = 86400.0) -> int:
        """显式安全回收超过宽限期的陈旧空闲锁文件（配合 `_file_lock_sync` inode 重锁防竞态）。"""
        return await asyncio.to_thread(
            _gc_stale_locks_sync,
            self._root / ".locks",
            max_age_seconds=max_age_seconds,
        )

    async def purge_expired(self, now: datetime | None = None, *, max_scan: int = 10000) -> int:
        cutoff = now or _utc_now()
        scan_limit = max(1, int(max_scan))
        candidates = await asyncio.to_thread(
            _collect_expired_meta_sync, self._root, cutoff, scan_limit, StoredArtifactRecord
        )
        removed = 0
        for storage_key, meta_path in candidates:
            try:
                data_path = self._resolve_safe_path(storage_key)
            except ArtifactSecurityError:
                continue
            if self._meta_path(data_path) != meta_path.resolve():
                logger.warning("purge_expired 跳过伪造或路径不一致的元数据 meta=%s key=%s", meta_path, storage_key)
                continue
            lock_path = self._lock_path(data_path)

            def _purge_one_sync(
                dp: Path = data_path,
                mp: Path = meta_path,
                lp: Path = lock_path,
            ) -> bool:
                with _file_lock_sync(lp, shared=False):
                    if mp.is_symlink() or not mp.is_file() or self._meta_path(dp) != mp.resolve():
                        return False
                    try:
                        rec = StoredArtifactRecord.model_validate_json(mp.read_text(encoding="utf-8"))
                    except Exception:
                        return False
                    if rec.ref.expires_at is None or rec.ref.expires_at > cutoff:
                        return False
                    if dp.exists():
                        dp.unlink()
                    if mp.exists():
                        mp.unlink()
                return True

            async with self._use_key_lock(storage_key):
                if await asyncio.to_thread(_purge_one_sync):
                    removed += 1
        return removed


__all__ = ["LocalFsArtifactStore"]
