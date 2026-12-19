"""产物存储端口（ArtifactStore）、内存参考实现与本地文件系统安全适配器。"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import shutil
import threading
import weakref
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import BinaryIO, Protocol

from pydantic import BaseModel, ValidationError
from tidaltolabs.agent_protocol import ArtifactRef

from tidaltolabs.agent_runtime._artifact_io import _atomic_commit_pair_sync, _best_effort_unlink_src
from tidaltolabs.agent_runtime.errors import ArtifactSecurityError, ArtifactTooLargeError

logger = logging.getLogger(__name__)

_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_SAFE_UID_RE = re.compile(r"[^A-Za-z0-9_-]")
_SAFE_EXT_RE = re.compile(r"^[a-z0-9]{1,10}$")
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e%2e|2f|5c|00)", re.IGNORECASE)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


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
    # strip() 前先拦 NUL、反斜杠、ASCII/C1 控制字符及百分号编码穿越片段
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

        async with self._key_lock(storage_key):
            cancel_flag = threading.Event()
            write_task = asyncio.create_task(
                asyncio.to_thread(_atomic_commit_pair_sync, target, meta_path, _stage, cancel_flag=cancel_flag)
            )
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

        def _read_sync() -> tuple[ArtifactRef, bytes]:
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

        async with self._key_lock(storage_key):
            await asyncio.to_thread(_stat_src_sync)
            cancel_flag = threading.Event()
            transfer_task = asyncio.create_task(
                asyncio.to_thread(
                    _atomic_commit_pair_sync, target, meta_path, _stage_copy, cancel_flag=cancel_flag
                )
            )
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

        def _open_sync() -> tuple[StoredArtifactRecord, BinaryIO]:
            rec = self._check_access_and_load_meta(
                storage_key, target, meta_path, expected_owner_id=expected_owner_id
            )
            return rec, target.open("rb")

        async with self._key_lock(storage_key):
            rec, fh = await asyncio.to_thread(_open_sync)

        step = max(1, int(chunk_size))

        async def _file_chunks() -> AsyncIterator[bytes]:
            try:
                while True:
                    chunk = await asyncio.to_thread(fh.read, step)
                    if not chunk:
                        break
                    yield chunk
            finally:
                try:
                    await asyncio.shield(asyncio.to_thread(fh.close))
                except BaseException:
                    with contextlib.suppress(Exception):
                        fh.close()

        return rec.ref, _file_chunks()

    async def get_ref(self, artifact_uid: str) -> ArtifactRef | None:
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        now = _utc_now()

        def _scan_ref_sync() -> ArtifactRef | None:
            for meta in self._root.glob(f"*/{safe_uid}/*.meta.json"):
                if meta.is_symlink():
                    continue
                try:
                    rec = StoredArtifactRecord.model_validate_json(meta.read_text(encoding="utf-8"))
                    data_path = self._resolve_safe_path(rec.ref.storage_key)
                except Exception:
                    continue
                if self._meta_path(data_path) != meta.resolve():
                    logger.warning("忽略路径与元数据不一致的产物索引 meta=%s key=%s", meta, rec.ref.storage_key)
                    continue
                if not data_path.is_file():
                    continue
                if rec.ref.expires_at is not None and rec.ref.expires_at <= now:
                    continue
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

        def _delete_sync() -> bool:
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

    async def purge_expired(self, now: datetime | None = None) -> int:
        cutoff = now or _utc_now()

        def _collect_expired_sync() -> list[tuple[str, Path]]:
            candidates: list[tuple[str, Path]] = []
            for meta_path in list(self._root.rglob("*.meta.json")):
                if meta_path.is_symlink():
                    continue
                try:
                    raw = json.loads(meta_path.read_text(encoding="utf-8"))
                    rec = StoredArtifactRecord.model_validate(raw)
                except Exception:
                    continue
                if rec.ref.expires_at is not None and rec.ref.expires_at <= cutoff:
                    candidates.append((rec.ref.storage_key, meta_path))
            return candidates

        candidates = await asyncio.to_thread(_collect_expired_sync)
        removed = 0
        for storage_key, meta_path in candidates:
            try:
                data_path = self._resolve_safe_path(storage_key)
            except ArtifactSecurityError:
                continue
            if self._meta_path(data_path) != meta_path.resolve():
                logger.warning("purge_expired 跳过伪造或路径不一致的元数据 meta=%s key=%s", meta_path, storage_key)
                continue

            def _purge_one_sync(dp: Path = data_path, mp: Path = meta_path) -> bool:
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
