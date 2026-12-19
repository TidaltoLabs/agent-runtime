"""产物存储端口（ArtifactStore）、内存参考实现与本地文件系统安全适配器。"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import os
import shutil
import threading
import weakref
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, BinaryIO, Protocol

from pydantic import BaseModel, ValidationError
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
    build_scoped_object_key,
    validate_object_key,
)
from tidaltolabs.agent_runtime._time import utc_now as _utc_now
from tidaltolabs.agent_runtime.errors import ArtifactSecurityError

logger = logging.getLogger(__name__)


class StoredArtifactRecord(BaseModel):
    """包含归属者元数据的存储索引记录。"""

    ref: ArtifactRef
    owner_id: str | None = None
    created_at: datetime


class ArtifactStore(Protocol):
    """异步产出物归档、隔离读取与 TTL 清理端口协议。"""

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
    ) -> ArtifactRef: ...

    async def read_bytes(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> tuple[ArtifactRef, bytes]: ...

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
    ) -> ArtifactRef: ...

    async def open_stream(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
        chunk_size: int = 65536,
    ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
        """打开分块异步流；调用方务必配合 `contextlib.aclosing(stream)` 消费以确定性释放底层句柄。"""
        ...

    async def get_ref(self, artifact_uid: str) -> ArtifactRef | None: ...

    async def delete(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> bool: ...

    async def purge_expired(self, now: datetime | None = None) -> int: ...


class InMemoryArtifactStore:
    """内存产物存储实现，支持体积上限、归属隔离校验与 TTL 过期清理。"""

    def __init__(self, *, max_size_bytes: int | None = None) -> None:
        self._max_size_bytes = _validate_max_size_bytes(max_size_bytes)
        self._lock = asyncio.Lock()
        self._by_key: dict[str, tuple[StoredArtifactRecord, bytes]] = {}
        self._uid_to_key: dict[str, str] = {}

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
        rec = StoredArtifactRecord(ref=ref, owner_id=owner_id, created_at=now)
        async with self._lock:
            self._by_key[storage_key] = (rec, payload)
            self._uid_to_key[safe_uid] = storage_key
        return ref

    async def read_bytes(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> tuple[ArtifactRef, bytes]:
        clean_key = validate_object_key(storage_key)
        async with self._lock:
            item = self._by_key.get(clean_key)
        if item is None:
            raise FileNotFoundError(f"产物不存在: {clean_key}")
        rec, data = item
        if expected_owner_id is not None and (rec.owner_id is None or rec.owner_id != expected_owner_id):
            raise ArtifactSecurityError("无权读取其他用户或无归属者的产物。")
        if rec.ref.expires_at is not None and rec.ref.expires_at <= _utc_now():
            raise FileNotFoundError(f"产物已过期: {clean_key}")
        return rec.ref, data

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
        """从本地文件归档至内存产物存储；阶段 1 提交成功后，阶段 2 独立 best-effort 删除源文件。"""
        safe_scope = _validate_segment(scope, field_name="scope")
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        src = Path(source_path)

        def _read_sync() -> bytes:
            if not src.is_file():
                raise FileNotFoundError(f"源产物文件不存在: {source_path}")
            _check_size_limit(src.stat().st_size, self._max_size_bytes)
            raw = src.read_bytes()
            _check_size_limit(len(raw), self._max_size_bytes)
            return raw

        data = await asyncio.to_thread(_read_sync)
        ref = await self.save(
            safe_uid,
            filename,
            mime_type,
            data,
            scope=safe_scope,
            owner_id=owner_id,
            ttl_seconds=ttl_seconds,
        )
        if move:
            await _best_effort_unlink_src(src, ref.storage_key)
        return ref

    async def open_stream(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
        chunk_size: int = 65536,
    ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
        """打开内存产物分块流（推荐配合 `contextlib.aclosing(stream)` 消费）。"""
        ref, data = await self.read_bytes(storage_key, expected_owner_id=expected_owner_id)
        step = max(1, int(chunk_size))

        async def _iter() -> AsyncIterator[bytes]:
            for pos in range(0, len(data), step):
                yield data[pos : pos + step]

        return ref, _iter()

    async def get_ref(self, artifact_uid: str) -> ArtifactRef | None:
        now = _utc_now()
        async with self._lock:
            key = self._uid_to_key.get(artifact_uid)
            if key is None:
                return None
            item = self._by_key.get(key)
            if item is None:
                self._uid_to_key.pop(artifact_uid, None)
                return None
            rec = item[0]
            if rec.ref.expires_at is not None and rec.ref.expires_at <= now:
                return None
            return rec.ref

    async def delete(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> bool:
        clean_key = validate_object_key(storage_key)
        async with self._lock:
            item = self._by_key.get(clean_key)
            if item is None:
                return False
            rec, _ = item
            if expected_owner_id is not None and (rec.owner_id is None or rec.owner_id != expected_owner_id):
                raise ArtifactSecurityError("无权删除其他用户或无归属者的产物。")
            self._by_key.pop(clean_key, None)
            # 仅当映射仍指向被删除 key 时才清除，防止删旧键误删同 uid 新键
            if self._uid_to_key.get(rec.ref.artifact_uid) == clean_key:
                self._uid_to_key.pop(rec.ref.artifact_uid, None)
            return True

    async def purge_expired(self, now: datetime | None = None) -> int:
        cutoff = now or _utc_now()
        removed = 0
        async with self._lock:
            expired_keys = [
                k
                for k, (rec, _) in self._by_key.items()
                if rec.ref.expires_at is not None and rec.ref.expires_at <= cutoff
            ]
            for k in expired_keys:
                item = self._by_key.pop(k)
                uid = item[0].ref.artifact_uid
                if self._uid_to_key.get(uid) == k:
                    self._uid_to_key.pop(uid, None)
                removed += 1
        return removed


class LocalFsArtifactStore:
    """基于本地目录的产物存储实现（按 storage_key 细粒度锁、原子备份覆写与防 symlink/穿越）。"""

    def __init__(self, root_dir: str | Path, *, max_size_bytes: int | None = None) -> None:
        self._max_size_bytes = _validate_max_size_bytes(max_size_bytes)
        self._root = Path(root_dir).resolve()
        self._root.mkdir(parents=True, exist_ok=True)
        self._key_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()

    def _key_lock(self, storage_key: str) -> asyncio.Lock:
        """获取指定 storage_key 对应的细粒度协程锁（随引用释放自动回收）。"""
        lock = self._key_locks.get(storage_key)
        if lock is None:
            lock = asyncio.Lock()
            self._key_locks[storage_key] = lock
        return lock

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

        async with self._key_lock(storage_key):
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

        async with self._key_lock(storage_key):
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

        async with self._key_lock(storage_key):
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

        async with self._key_lock(storage_key):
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

        async with self._key_lock(storage_key):
            return await asyncio.to_thread(_delete_sync)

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

            def _purge_one_sync(dp: Path = data_path, mp: Path = meta_path, lp: Path = lock_path) -> bool:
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

            async with self._key_lock(storage_key):
                if await asyncio.to_thread(_purge_one_sync):
                    removed += 1
        return removed


__all__ = [
    "ArtifactStore",
    "InMemoryArtifactStore",
    "LocalFsArtifactStore",
    "StoredArtifactRecord",
    "build_scoped_object_key",
    "validate_object_key",
]
