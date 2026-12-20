"""内存产物存储参考实现（InMemoryArtifactStore）。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from pathlib import Path

from tidaltolabs.agent_protocol import ArtifactRef

from tidaltolabs.agent_runtime._artifact_io import (
    _best_effort_unlink_src,
    _check_size_limit,
    _sanitize_filename,
    _validate_max_size_bytes,
    _validate_segment,
    validate_object_key,
)
from tidaltolabs.agent_runtime._time import utc_now as _utc_now
from tidaltolabs.agent_runtime.artifacts.protocol import StoredArtifactRecord
from tidaltolabs.agent_runtime.errors import ArtifactSecurityError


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


__all__ = ["InMemoryArtifactStore"]
