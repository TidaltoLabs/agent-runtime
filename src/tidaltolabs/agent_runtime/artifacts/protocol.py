"""产物存储核心协议（ArtifactStore / ObjectStorageBackend）与索引记录模型。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path
from typing import Protocol, runtime_checkable

from pydantic import BaseModel
from tidaltolabs.agent_protocol import ArtifactRef

from tidaltolabs.agent_runtime._artifact_io import (
    _check_size_limit as check_artifact_size_limit,
)
from tidaltolabs.agent_runtime._artifact_io import (
    _has_control_or_nul as has_control_or_nul,
)
from tidaltolabs.agent_runtime._artifact_io import (
    _sanitize_filename as sanitize_artifact_filename,
)
from tidaltolabs.agent_runtime._artifact_io import (
    _validate_max_size_bytes as validate_max_size_bytes,
)
from tidaltolabs.agent_runtime._artifact_io import (
    _validate_segment as validate_artifact_segment,
)
from tidaltolabs.agent_runtime._artifact_io import (
    build_scoped_object_key,
    validate_object_key,
)


@runtime_checkable
class ObjectStorageBackend(Protocol):
    """零厂商耦合的最小对象存储后端协议（S3 / OSS / MinIO / GCS / 本地测试双打均可实现）。"""

    async def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> None: ...

    async def get_bytes(self, key: str) -> bytes: ...

    async def delete_object(self, key: str) -> bool: ...


@runtime_checkable
class StreamingObjectStorageBackend(ObjectStorageBackend, Protocol):
    """可选流式对象存储扩展协议（支持大文件直传与分块异步流读取）。"""

    async def put_file(
        self,
        key: str,
        source_path: str | Path,
        *,
        content_type: str = "application/octet-stream",
    ) -> int: ...

    async def open_stream(
        self,
        key: str,
        *,
        chunk_size: int = 65536,
    ) -> AsyncIterator[bytes]: ...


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


__all__ = [
    "ArtifactStore",
    "ObjectStorageBackend",
    "StoredArtifactRecord",
    "StreamingObjectStorageBackend",
    "build_scoped_object_key",
    "check_artifact_size_limit",
    "has_control_or_nul",
    "sanitize_artifact_filename",
    "validate_artifact_segment",
    "validate_max_size_bytes",
    "validate_object_key",
]
