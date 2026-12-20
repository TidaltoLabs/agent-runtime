"""产物存储核心协议（ArtifactStore）与索引记录模型。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path
from typing import Protocol

from pydantic import BaseModel
from tidaltolabs.agent_protocol import ArtifactRef

from tidaltolabs.agent_runtime._artifact_io import (
    build_scoped_object_key,
    validate_object_key,
)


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
    "StoredArtifactRecord",
    "build_scoped_object_key",
    "validate_object_key",
]
