"""产物存储端口（ArtifactStore）、内存参考实现与本地文件系统安全适配器。"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Protocol

from pydantic import BaseModel
from tidaltolabs.agent_protocol import ArtifactRef

from tidaltolabs.agent_runtime.errors import ArtifactSecurityError

_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_SAFE_UID_RE = re.compile(r"[^A-Za-z0-9_-]")
_SAFE_EXT_RE = re.compile(r"^[a-z0-9]{1,10}$")


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def validate_object_key(key: str | None) -> str:
    """校验对象存储键名合法性并阻止路径穿越（`..`）。"""
    clean = (key or "").strip().lstrip("/")
    if not clean or ".." in clean.split("/"):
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
    raw_prefix = (prefix or "artifacts").strip().strip("/")
    clean_prefix = "/".join(seg for seg in raw_prefix.split("/") if seg and seg != "..") or "artifacts"
    clean_uid = _SAFE_UID_RE.sub("", artifact_uid or "")[:64]
    if not clean_uid:
        raise ArtifactSecurityError("非法的任务或产物标识，无法构建对象路径")
    clean_ext = (ext or "bin").strip().lstrip(".").lower()
    if not _SAFE_EXT_RE.match(clean_ext):
        raise ArtifactSecurityError(f"不支持的文件扩展名: {ext!r}")
    owner_seg = str(owner_id).strip()
    if not owner_seg or owner_seg in {".", ".."} or "/" in owner_seg or "\\" in owner_seg:
        raise ArtifactSecurityError(f"非法 owner_id: {owner_id!r}")
    ts = now or _utc_now()
    return f"{clean_prefix}/{ts:%Y/%m}/{owner_seg}/{clean_uid}.{clean_ext}"


def _validate_segment(val: str, *, field_name: str) -> str:
    """校验路径段，防止目录穿越与非法分隔符。"""
    cleaned = val.strip()
    if not cleaned or cleaned in {".", ".."} or "/" in cleaned or "\\" in cleaned:
        raise ArtifactSecurityError(f"非法 {field_name}: {val!r}")
    if not _SAFE_SEGMENT_RE.match(cleaned):
        raise ArtifactSecurityError(f"{field_name} 包含不允许的字符: {val!r}")
    return cleaned


def _sanitize_filename(filename: str) -> str:
    """保留可读文件名并剥离任何目录成分。"""
    base = Path(filename.replace("\\", "/")).name.strip()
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
    ) -> tuple[ArtifactRef, AsyncIterator[bytes]]: ...

    async def get_ref(self, artifact_uid: str) -> ArtifactRef | None: ...

    async def delete(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> bool: ...

    async def purge_expired(self, now: datetime | None = None) -> int: ...


class InMemoryArtifactStore:
    """内存产物存储实现，支持归属隔离校验与 TTL 过期清理。"""

    def __init__(self) -> None:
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
        storage_key = f"{safe_scope}/{safe_uid}/{safe_name}"
        now = _utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds) if ttl_seconds and ttl_seconds > 0 else None
        ref = ArtifactRef(
            artifact_uid=safe_uid,
            filename=safe_name,
            mime_type=mime_type,
            size_bytes=len(content),
            storage_key=storage_key,
            expires_at=expires_at,
        )
        rec = StoredArtifactRecord(ref=ref, owner_id=owner_id, created_at=now)
        async with self._lock:
            self._by_key[storage_key] = (rec, bytes(content))
            self._uid_to_key[safe_uid] = storage_key
        return ref

    async def read_bytes(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> tuple[ArtifactRef, bytes]:
        async with self._lock:
            item = self._by_key.get(storage_key)
        if item is None:
            raise FileNotFoundError(f"产物不存在: {storage_key}")
        rec, data = item
        if expected_owner_id is not None and (rec.owner_id is None or rec.owner_id != expected_owner_id):
            raise ArtifactSecurityError("无权读取其他用户或无归属者的产物。")
        if rec.ref.expires_at is not None and rec.ref.expires_at <= _utc_now():
            raise FileNotFoundError(f"产物已过期: {storage_key}")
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
        safe_scope = _validate_segment(scope, field_name="scope")
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        src = Path(source_path)

        def _read_sync() -> bytes:
            if not src.is_file():
                raise FileNotFoundError(f"源产物文件不存在: {source_path}")
            return src.read_bytes()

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
            await asyncio.to_thread(src.unlink, True)
        return ref

    async def open_stream(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
        chunk_size: int = 65536,
    ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
        ref, data = await self.read_bytes(storage_key, expected_owner_id=expected_owner_id)
        step = max(1, int(chunk_size))

        async def _iter() -> AsyncIterator[bytes]:
            for pos in range(0, len(data), step):
                yield data[pos : pos + step]

        return ref, _iter()

    async def get_ref(self, artifact_uid: str) -> ArtifactRef | None:
        async with self._lock:
            key = self._uid_to_key.get(artifact_uid)
            if key is None:
                return None
            item = self._by_key.get(key)
            return item[0].ref if item else None

    async def delete(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
    ) -> bool:
        async with self._lock:
            item = self._by_key.get(storage_key)
            if item is None:
                return False
            rec, _ = item
            if expected_owner_id is not None and (rec.owner_id is None or rec.owner_id != expected_owner_id):
                raise ArtifactSecurityError("无权删除其他用户或无归属者的产物。")
            self._by_key.pop(storage_key, None)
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
                self._uid_to_key.pop(item[0].ref.artifact_uid, None)
                removed += 1
        return removed


class LocalFsArtifactStore:
    """基于本地目录的产物存储实现（严格防止路径穿越与支持 TTL 清理）。"""

    def __init__(self, root_dir: str | Path) -> None:
        self._root = Path(root_dir).resolve()
        self._root.mkdir(parents=True, exist_ok=True)
        self._lock = asyncio.Lock()

    def _resolve_safe_path(self, storage_key: str) -> Path:
        if not storage_key or storage_key.startswith("/") or storage_key.startswith("\\"):
            raise ArtifactSecurityError(f"非法 storage_key: {storage_key!r}")
        parts = storage_key.replace("\\", "/").split("/")
        if any(p in {"", ".", ".."} for p in parts):
            raise ArtifactSecurityError(f"检测到路径穿越成分: {storage_key!r}")
        candidate = (self._root / Path(*parts)).resolve()
        try:
            candidate.relative_to(self._root)
        except ValueError as exc:
            raise ArtifactSecurityError(f"目标路径越界: {storage_key!r}") from exc
        return candidate

    def _meta_path(self, data_path: Path) -> Path:
        return data_path.with_name(f"{data_path.name}.meta.json")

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
        storage_key = f"{safe_scope}/{safe_uid}/{safe_name}"
        target = self._resolve_safe_path(storage_key)

        now = _utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds) if ttl_seconds and ttl_seconds > 0 else None
        ref = ArtifactRef(
            artifact_uid=safe_uid,
            filename=safe_name,
            mime_type=mime_type,
            size_bytes=len(content),
            storage_key=storage_key,
            expires_at=expires_at,
        )
        rec = StoredArtifactRecord(ref=ref, owner_id=owner_id, created_at=now)
        meta_path = self._meta_path(target)
        meta_json = rec.model_dump_json(by_alias=True)

        def _write_sync() -> None:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            meta_path.write_text(meta_json, encoding="utf-8")

        async with self._lock:
            await asyncio.to_thread(_write_sync)
        return ref

    def _check_access_and_load_meta(
        self,
        storage_key: str,
        target: Path,
        meta_path: Path,
        *,
        expected_owner_id: str | None,
    ) -> StoredArtifactRecord:
        if not target.is_file() or not meta_path.is_file():
            raise FileNotFoundError(f"产物不存在: {storage_key}")
        rec = StoredArtifactRecord.model_validate_json(meta_path.read_text(encoding="utf-8"))
        if expected_owner_id is not None and (rec.owner_id is None or rec.owner_id != expected_owner_id):
            raise ArtifactSecurityError("无权读取其他用户或无归属者的产物。")
        if rec.ref.expires_at is not None and rec.ref.expires_at <= _utc_now():
            raise FileNotFoundError(f"产物已过期: {storage_key}")
        return rec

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

        async with self._lock:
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
        """从磁盘源文件原子拷贝或硬链接零拷贝归档大体积产物，异常时不提前删除源文件且不留孤儿。"""
        safe_scope = _validate_segment(scope, field_name="scope")
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        safe_name = _sanitize_filename(filename)
        storage_key = f"{safe_scope}/{safe_uid}/{safe_name}"
        target = self._resolve_safe_path(storage_key)

        src = Path(source_path)

        def _stat_src_sync() -> int:
            if not src.is_file():
                raise FileNotFoundError(f"源产物文件不存在: {source_path}")
            if src.resolve() == target:
                raise ArtifactSecurityError("源文件路径不能与目标归档路径相同")
            return src.stat().st_size

        size_bytes = await asyncio.to_thread(_stat_src_sync)

        now = _utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds) if ttl_seconds and ttl_seconds > 0 else None
        ref = ArtifactRef(
            artifact_uid=safe_uid,
            filename=safe_name,
            mime_type=mime_type,
            size_bytes=size_bytes,
            storage_key=storage_key,
            expires_at=expires_at,
        )
        rec = StoredArtifactRecord(ref=ref, owner_id=owner_id, created_at=now)
        meta_path = self._meta_path(target)
        meta_json = rec.model_dump_json(by_alias=True)

        def _transfer_sync() -> None:
            target.parent.mkdir(parents=True, exist_ok=True)
            part_path = target.with_name(f".{target.name}.{uuid.uuid4().hex[:8]}.part")
            meta_tmp = meta_path.with_name(f".{meta_path.name}.{uuid.uuid4().hex[:8]}.tmp")
            target_replaced = False
            try:
                if move:
                    try:
                        os.link(src, part_path)
                    except OSError:
                        shutil.copyfile(src, part_path)
                else:
                    shutil.copyfile(src, part_path)
                meta_tmp.write_text(meta_json, encoding="utf-8")
                os.replace(part_path, target)
                target_replaced = True
                os.replace(meta_tmp, meta_path)
            except BaseException:
                with contextlib.suppress(OSError):
                    if part_path.exists():
                        part_path.unlink()
                    if meta_tmp.exists():
                        meta_tmp.unlink()
                    if target_replaced and target.exists():
                        target.unlink()
                raise

        def _rollback_target_sync() -> None:
            with contextlib.suppress(OSError):
                if meta_path.exists():
                    meta_path.unlink()
            with contextlib.suppress(OSError):
                if target.exists():
                    target.unlink()

        async with self._lock:
            transfer_task = asyncio.create_task(asyncio.to_thread(_transfer_sync))
            try:
                await asyncio.shield(transfer_task)
                if move:
                    unlink_task = asyncio.create_task(asyncio.to_thread(src.unlink, True))
                    try:
                        await asyncio.shield(unlink_task)
                    except BaseException:
                        if not unlink_task.done():
                            with contextlib.suppress(BaseException):
                                await unlink_task
                        raise
            except BaseException:
                if not transfer_task.done():
                    with contextlib.suppress(BaseException):
                        await transfer_task
                await asyncio.shield(asyncio.to_thread(_rollback_target_sync))
                raise
        return ref

    async def open_stream(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | None = None,
        chunk_size: int = 65536,
    ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
        """先校权与有效期，再返回异步非阻塞分块流式读取器。"""
        target = self._resolve_safe_path(storage_key)
        meta_path = self._meta_path(target)
        async with self._lock:
            rec = await asyncio.to_thread(
                self._check_access_and_load_meta,
                storage_key,
                target,
                meta_path,
                expected_owner_id=expected_owner_id,
            )

        step = max(1, int(chunk_size))

        async def _file_chunks() -> AsyncIterator[bytes]:
            fh = await asyncio.to_thread(target.open, "rb")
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

        def _scan_ref_sync() -> ArtifactRef | None:
            for meta in self._root.glob(f"*/{safe_uid}/*.meta.json"):
                rec = StoredArtifactRecord.model_validate_json(meta.read_text(encoding="utf-8"))
                return rec.ref
            return None

        async with self._lock:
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
            existed = target.exists() or meta_path.exists()
            if not existed:
                return False
            if expected_owner_id is not None:
                if not meta_path.is_file():
                    raise ArtifactSecurityError("无权删除无元信息或无归属者的产物。")
                rec = StoredArtifactRecord.model_validate_json(meta_path.read_text(encoding="utf-8"))
                if rec.owner_id is None or rec.owner_id != expected_owner_id:
                    raise ArtifactSecurityError("无权删除其他用户或无归属者的产物。")
            if target.exists():
                target.unlink()
            if meta_path.exists():
                meta_path.unlink()
            return True

        async with self._lock:
            return await asyncio.to_thread(_delete_sync)

    async def purge_expired(self, now: datetime | None = None) -> int:
        cutoff = now or _utc_now()

        def _purge_sync() -> int:
            removed = 0
            for meta_path in list(self._root.rglob("*.meta.json")):
                try:
                    raw = json.loads(meta_path.read_text(encoding="utf-8"))
                    rec = StoredArtifactRecord.model_validate(raw)
                except Exception:
                    continue
                if rec.ref.expires_at is not None and rec.ref.expires_at <= cutoff:
                    data_path = self._resolve_safe_path(rec.ref.storage_key)
                    if data_path.exists():
                        data_path.unlink()
                    if meta_path.exists():
                        meta_path.unlink()
                    removed += 1
            return removed

        async with self._lock:
            return await asyncio.to_thread(_purge_sync)
