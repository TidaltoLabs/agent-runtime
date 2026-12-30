"""无表微内核 Checkpoint 归档存储窄端口与本地/对象存储适配器（P0-B）。

严守 C55 / C88 / C92：
- 零 sqlalchemy / fastapi / 云 SDK 依赖；
- 严守零 `getattr` 静态架构门禁；
- 防 `..` / 绝对路径 / 反斜杠 / NUL / 编码穿越 / 符号链接逃逸；
- 流式校验 SHA-256，摘要失配抛 `CheckpointIntegrityError`（HTTP 409）。
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import io
import os
import re
import tarfile
import tempfile
import zlib
from collections.abc import AsyncIterator
from pathlib import Path, PurePosixPath
from typing import Protocol, runtime_checkable
from urllib.parse import unquote, urlsplit

from tidaltolabs.agent_runtime._gzip_stream import _StrictGzipStream
from tidaltolabs.agent_runtime.artifacts.protocol import (
    ObjectStorageBackend,
    StreamingObjectStorageBackend,
)
from tidaltolabs.agent_runtime.checkpoint_archive import (
    _normalize_member_path,
    _validate_pax_headers,
)
from tidaltolabs.agent_runtime.errors import (
    CheckpointAccessError,
    CheckpointArchiveError,
    CheckpointIntegrityError,
    CheckpointNotFoundError,
)

DEFAULT_MAX_ARCHIVE_BYTES: int = 50 * 1024 * 1024
DEFAULT_MAX_MEMBER_BYTES: int = 1 * 1024 * 1024
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e%2e|2f|5c|00)", re.IGNORECASE)


def compute_sha256(data: bytes) -> str:
    """计算字节串的 lowercase SHA-256 十六进制摘要。"""
    return hashlib.sha256(data).hexdigest()


def verify_archive_sha256(
    actual_sha256: str,
    expected_sha256: str | None,
    *,
    label: str = "",
) -> None:
    """校验归档 SHA-256 摘要；失配时抛出 `CheckpointIntegrityError`（HTTP 409）。"""
    if not expected_sha256:
        return
    expected_norm = expected_sha256.strip().lower()
    if not _SHA256_RE.fullmatch(expected_norm):
        raise CheckpointIntegrityError(f"非法的期望 SHA-256 摘要格式: {expected_sha256!r}")
    if actual_sha256.strip().lower() != expected_norm:
        target = f" ({label})" if label else ""
        raise CheckpointIntegrityError(
            f"Checkpoint 归档包 SHA-256 校验失败{target}: "
            f"expected={expected_norm}, actual={actual_sha256.strip().lower()}"
        )


def validate_archive_key(raw_key: str) -> str:
    """校验并规范化相对归档对象键（严防路径穿越、绝对路径、反斜杠与编码绕过）。"""
    if not isinstance(raw_key, str) or not raw_key or raw_key != raw_key.strip():
        raise CheckpointAccessError(f"非法归档对象键: {raw_key!r}")
    if "\x00" in raw_key or "\\" in raw_key:
        raise CheckpointAccessError(f"归档对象键包含非法字符: {raw_key!r}")
    if _ENCODED_TRAVERSAL_RE.search(raw_key):
        raise CheckpointAccessError(f"归档对象键包含编码路径穿越片段: {raw_key!r}")
    if raw_key.startswith("/") or _WINDOWS_DRIVE_RE.match(raw_key):
        raise CheckpointAccessError(f"归档对象键禁止绝对路径或盘符: {raw_key!r}")
    parts = PurePosixPath(raw_key).parts
    if not parts:
        raise CheckpointAccessError(f"非法归档对象键: {raw_key!r}")
    for part in parts:
        if part in ("", ".", ".."):
            raise CheckpointAccessError(f"归档对象键包含非法路径段: {raw_key!r}")
    return "/".join(parts)


def _extract_tar_member_bytes(
    archive_bytes: bytes,
    member_path: str,
    *,
    max_bytes: int,
    max_stream_bytes: int = DEFAULT_MAX_ARCHIVE_BYTES + 16 * 1024 * 1024,
) -> bytes:
    """从 `.tar.gz` 字节流安全提取单个常规文件成员（严防 TarSlip、gzip 篡改与压缩炸弹）。"""
    norm_target = _normalize_member_path(member_path, allow_dir=False)
    found_data: bytes | None = None
    seen_paths: set[str] = set()
    try:
        gz_stream = _StrictGzipStream(
            io.BytesIO(archive_bytes),
            max_decompressed_bytes=max(max_bytes + 1024, max_stream_bytes),
        )
        with tarfile.open(fileobj=gz_stream, mode="r|", bufsize=512) as tf:
            _validate_pax_headers(tf.pax_headers, label="<global>")
            for member in tf:
                _validate_pax_headers(tf.pax_headers, label="<global>")
                _validate_pax_headers(member.pax_headers, label=member.name)
                if member.issym() or member.islnk():
                    raise CheckpointArchiveError(f"归档包含禁止的链接成员: {member.name!r}")
                if member.ischr() or member.isblk() or member.isfifo() or member.isdev():
                    raise CheckpointArchiveError(f"归档包含禁止的特殊设备成员: {member.name!r}")
                if not (member.isdir() or member.isfile()):
                    raise CheckpointArchiveError(f"归档包含不支持的条目类型: {member.name!r}")
                norm_cur = _normalize_member_path(member.name, allow_dir=member.isdir())
                if norm_cur in seen_paths:
                    raise CheckpointArchiveError(f"归档包含重复成员路径: {norm_cur!r}")
                seen_paths.add(norm_cur)
                if member.isfile() and norm_cur == norm_target:
                    if member.size < 0 or member.size > max_bytes:
                        raise CheckpointArchiveError(f"归档成员 {norm_target!r} 体积超过上限 ({max_bytes})。")
                    extracted = tf.extractfile(member)
                    if extracted is None:
                        raise CheckpointArchiveError(f"无法读取归档成员: {norm_target!r}")
                    data = extracted.read(max_bytes + 1)
                    if len(data) != member.size or len(data) > max_bytes:
                        raise CheckpointArchiveError(f"归档成员 {norm_target!r} 长度异常或超限。")
                    found_data = data
        gz_stream.drain_and_verify_eof()
    except CheckpointArchiveError:
        raise
    except (tarfile.TarError, EOFError, zlib.error, OSError) as exc:
        raise CheckpointArchiveError(f"读取 tar.gz 归档成员失败: {exc}") from exc
    if found_data is None:
        raise CheckpointNotFoundError(f"归档包中不存在成员 {norm_target!r}。")
    return found_data


def _validate_stream_max_bytes(max_bytes: int | None) -> int | None:
    """校验可选的流式字节上限 `max_bytes`（非 `None` 时必须为非负整数）。"""
    if max_bytes is None:
        return None
    limit = int(max_bytes)
    if limit < 0:
        raise CheckpointArchiveError(f"归档读取上限 max_bytes 必须 >= 0，实际为 {limit}。")
    return limit


@runtime_checkable
class CheckpointArchiveStorage(Protocol):
    """零 ORM 耦合的 Checkpoint 归档包持久化与安全读取窄端口。"""

    async def put_archive(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/gzip",
    ) -> tuple[str, str]:
        """写入归档包并返回 `(uri, sha256)`。"""
        ...

    def open_archive_stream(
        self,
        uri_or_key: str,
        *,
        chunk_size: int = 65536,
        expected_sha256: str | None = None,
        max_bytes: int | None = None,
    ) -> AsyncIterator[bytes]:
        """流式读取归档包字节块，并在超限或结束时可选校验 `max_bytes` 与 SHA-256。"""
        ...

    async def read_archive_bytes(
        self,
        uri_or_key: str,
        *,
        max_bytes: int = DEFAULT_MAX_ARCHIVE_BYTES,
        expected_sha256: str | None = None,
    ) -> bytes:
        """读取归档包完整字节（强制施加 `max_bytes` 上限并可选校验 SHA-256）。"""
        ...

    async def read_archive_member(
        self,
        uri_or_key: str,
        member_path: str,
        *,
        max_bytes: int = DEFAULT_MAX_MEMBER_BYTES,
        expected_sha256: str | None = None,
    ) -> bytes:
        """安全读取归档包内指定常规文件成员字节。"""
        ...

    async def exists(self, uri_or_key: str) -> bool:
        """判断指定归档对象是否存在。"""
        ...


async def resolve_archive_bytes_and_verify(
    storage: CheckpointArchiveStorage,
    uri_or_key: str,
    *,
    max_bytes: int = DEFAULT_MAX_ARCHIVE_BYTES,
    expected_sha256: str | None = None,
) -> tuple[bytes, str]:
    """通过存储端口流式读取归档字节并计算/校验 SHA-256，返回 `(data, sha256)`。"""
    limit = _validate_stream_max_bytes(max_bytes)
    sig_params = inspect.signature(storage.open_archive_stream).parameters
    supports_max_bytes = "max_bytes" in sig_params or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in sig_params.values()
    )
    stream_iter = (
        storage.open_archive_stream(uri_or_key, chunk_size=65536, max_bytes=limit)
        if supports_max_bytes
        else storage.open_archive_stream(uri_or_key, chunk_size=65536)
    )
    buf = bytearray()
    hasher = hashlib.sha256()
    async for chunk in stream_iter:
        if limit is not None and len(buf) + len(chunk) > limit:
            raise CheckpointArchiveError(f"归档包体积超过读取上限 ({limit})。")
        buf.extend(chunk)
        hasher.update(chunk)
    digest = hasher.hexdigest()
    verify_archive_sha256(digest, expected_sha256, label=uri_or_key)
    return bytes(buf), digest


class LocalFsCheckpointArchiveStorage:
    """基于受控本地目录的 `CheckpointArchiveStorage` 实现（严格防路径穿越与符号链接逃逸）。"""

    def __init__(self, base_dir: str | Path) -> None:
        self._base_dir = Path(base_dir).resolve()

    @property
    def base_dir(self) -> Path:
        return self._base_dir

    def _check_no_symlink_chain(self, path: Path) -> None:
        if path.is_symlink():
            raise CheckpointAccessError("禁止访问符号链接归档包。")
        cur = path.parent
        while True:
            if cur == self._base_dir or cur.parent == cur:
                break
            if cur.is_symlink():
                raise CheckpointAccessError("禁止访问包含符号链接父目录的归档包。")
            try:
                if cur.resolve() == self._base_dir:
                    break
            except OSError:
                break
            cur = cur.parent

    def _resolve_target(self, uri_or_key: str, *, for_write: bool = False) -> Path:
        if not isinstance(uri_or_key, str) or not uri_or_key or "\x00" in uri_or_key:
            raise CheckpointAccessError(f"非法归档路径或 URI: {uri_or_key!r}")
        if _ENCODED_TRAVERSAL_RE.search(uri_or_key):
            raise CheckpointAccessError(f"归档路径包含编码穿越片段: {uri_or_key!r}")
        parsed = urlsplit(uri_or_key)
        if parsed.scheme:
            if parsed.scheme.lower() != "file":
                raise CheckpointAccessError(f"LocalFsCheckpointArchiveStorage 不支持 URI scheme: {parsed.scheme!r}")
            if parsed.netloc and parsed.netloc.lower() != "localhost":
                raise CheckpointAccessError("禁止使用远程主机 file:// 归档 URI。")
            raw = unquote(parsed.path)
            if not raw or "\x00" in raw:
                raise CheckpointAccessError("归档 file:// URI 路径为空或含非法字符。")
            candidate = Path(raw)
        elif "\\" in uri_or_key:
            raise CheckpointAccessError(f"归档路径包含非法反斜杠: {uri_or_key!r}")
        elif uri_or_key.startswith("/") or _WINDOWS_DRIVE_RE.match(uri_or_key):
            if for_write:
                raise CheckpointAccessError(f"写入归档仅允许相对 key，禁止绝对路径: {uri_or_key!r}")
            candidate = Path(uri_or_key)
        else:
            rel_key = validate_archive_key(uri_or_key)
            candidate = self._base_dir / rel_key

        self._check_no_symlink_chain(candidate)
        resolved = candidate.resolve()
        try:
            resolved.relative_to(self._base_dir)
        except ValueError as exc:
            raise CheckpointAccessError("归档包路径逃逸出受控根目录。") from exc
        if resolved == self._base_dir:
            raise CheckpointAccessError("归档路径不能指向根目录本身。")
        return resolved

    async def put_archive(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/gzip",
    ) -> tuple[str, str]:
        del content_type
        target = self._resolve_target(key, for_write=True)
        digest = compute_sha256(data)

        def _write_atomic() -> str:
            self._base_dir.mkdir(parents=True, exist_ok=True)
            target.parent.mkdir(parents=True, exist_ok=True)
            self._check_no_symlink_chain(target)
            fd, tmp_name = tempfile.mkstemp(prefix=".ckpt_store_", suffix=".tmp", dir=str(target.parent))
            tmp_path = Path(tmp_name)
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(data)
                os.replace(tmp_path, target)
            except BaseException:
                tmp_path.unlink(missing_ok=True)
                raise
            return str(target)

        uri = await asyncio.to_thread(_write_atomic)
        return uri, digest

    async def open_archive_stream(
        self,
        uri_or_key: str,
        *,
        chunk_size: int = 65536,
        expected_sha256: str | None = None,
        max_bytes: int | None = None,
    ) -> AsyncIterator[bytes]:
        limit = _validate_stream_max_bytes(max_bytes)
        target = self._resolve_target(uri_or_key)
        if not target.is_file():
            raise CheckpointNotFoundError(f"Checkpoint 归档包文件不存在: {target.name}")
        step = max(1024, int(chunk_size))
        hasher = hashlib.sha256()
        total_read = 0
        with target.open("rb") as fh:
            while True:
                read_size = step if limit is None else min(step, max(1, limit - total_read + 1))
                chunk = await asyncio.to_thread(fh.read, read_size)
                if not chunk:
                    break
                total_read += len(chunk)
                if limit is not None and total_read > limit:
                    raise CheckpointArchiveError(f"归档包体积超过读取上限 ({limit})。")
                hasher.update(chunk)
                yield chunk
        verify_archive_sha256(hasher.hexdigest(), expected_sha256, label=uri_or_key)

    async def read_archive_bytes(
        self,
        uri_or_key: str,
        *,
        max_bytes: int = DEFAULT_MAX_ARCHIVE_BYTES,
        expected_sha256: str | None = None,
    ) -> bytes:
        data, _ = await resolve_archive_bytes_and_verify(
            self,
            uri_or_key,
            max_bytes=max_bytes,
            expected_sha256=expected_sha256,
        )
        return data

    async def read_archive_member(
        self,
        uri_or_key: str,
        member_path: str,
        *,
        max_bytes: int = DEFAULT_MAX_MEMBER_BYTES,
        expected_sha256: str | None = None,
    ) -> bytes:
        archive_bytes = await self.read_archive_bytes(uri_or_key, expected_sha256=expected_sha256)
        return await asyncio.to_thread(
            _extract_tar_member_bytes,
            archive_bytes,
            member_path,
            max_bytes=max_bytes,
        )

    async def exists(self, uri_or_key: str) -> bool:
        try:
            target = self._resolve_target(uri_or_key)
        except CheckpointAccessError:
            return False
        return target.is_file() and not target.is_symlink()


@runtime_checkable
class _LegacyPutGetBackend(Protocol):
    """兼容仅实现 `put` / `get` 的轻量对象存储协议。"""

    def put(self, key: str, data: bytes) -> object: ...

    def get(self, key: str) -> object: ...


@runtime_checkable
class _BytesPutCapable(Protocol):
    """具备 `put_bytes` 方法的对象存储协议子集。"""

    def put_bytes(self, key: str, data: bytes) -> object: ...


@runtime_checkable
class _BytesGetCapable(Protocol):
    """具备 `get_bytes` 方法的对象存储协议子集。"""

    def get_bytes(self, key: str) -> object: ...


@runtime_checkable
class _OpenStreamCapable(Protocol):
    """具备 `open_stream` 方法的流式读取协议子集。"""

    def open_stream(self, key: str) -> object: ...


@runtime_checkable
class _LegacyStreamCapable(Protocol):
    """兼容仅实现 `get_stream` 的流式读取协议子集。"""

    def get_stream(self, key: str) -> object: ...


@runtime_checkable
class _ExistsCapable(Protocol):
    """可选的 `exists` 存在性探测协议子集。"""

    def exists(self, key: str) -> object: ...


def _normalize_prefix(prefix: str) -> str:
    cleaned = prefix.strip().strip("/")
    if not cleaned:
        return ""
    return f"{validate_archive_key(cleaned)}/"


class ObjectStorageCheckpointArchiveAdapter:
    """面向 `ObjectStorageBackend` / `StreamingObjectStorageBackend` 的归档存储适配器。

    严禁导入 sqlalchemy / 云 SDK，并兼容轻量 `put` / `get` / `get_stream` / `exists` 协议子集。
    """

    def __init__(
        self,
        backend: ObjectStorageBackend | StreamingObjectStorageBackend | _LegacyPutGetBackend,
        *,
        prefix: str = "checkpoints/",
        uri_scheme: str = "s3://",
        bucket: str = "",
    ) -> None:
        self._backend = backend
        self._prefix = _normalize_prefix(prefix)
        scheme_raw = uri_scheme.strip()
        if not scheme_raw.endswith("://"):
            scheme_raw = f"{scheme_raw.rstrip(':/')}://"
        self._uri_scheme = scheme_raw.lower()
        self._scheme_name = self._uri_scheme[:-3]
        self._bucket = bucket.strip().strip("/")

    def _build_uri(self, storage_key: str) -> str:
        if self._bucket:
            return f"{self._uri_scheme}{self._bucket}/{storage_key}"
        return f"{self._uri_scheme}{storage_key}"

    def _resolve_key(self, uri_or_key: str, *, for_write: bool = False) -> str:
        if not isinstance(uri_or_key, str) or not uri_or_key or "\x00" in uri_or_key:
            raise CheckpointAccessError(f"非法对象存储归档键或 URI: {uri_or_key!r}")
        if _ENCODED_TRAVERSAL_RE.search(uri_or_key):
            raise CheckpointAccessError(f"归档键包含编码穿越片段: {uri_or_key!r}")

        parsed = urlsplit(uri_or_key)
        if parsed.scheme:
            if parsed.scheme.lower() != self._scheme_name:
                raise CheckpointAccessError(
                    f"归档 URI scheme 不匹配: expected={self._scheme_name!r}, got={parsed.scheme!r}"
                )
            if self._bucket:
                if parsed.netloc != self._bucket:
                    raise CheckpointAccessError(
                        f"归档 URI bucket 不匹配: expected={self._bucket!r}, got={parsed.netloc!r}"
                    )
                raw_key = unquote(parsed.path.lstrip("/"))
            else:
                if parsed.netloc:
                    raise CheckpointAccessError(
                        f"对象存储适配器未配置 bucket，拒绝跨 bucket 完整 URI: {uri_or_key!r}"
                    )
                raw_key = unquote(parsed.path.lstrip("/"))
            clean_key = validate_archive_key(raw_key)
            if self._prefix and not clean_key.startswith(self._prefix):
                raise CheckpointAccessError(
                    f"归档 URI 键未命中受控前缀 {self._prefix!r}: {uri_or_key!r}"
                )
            return clean_key

        norm = validate_archive_key(uri_or_key)
        if for_write and self._prefix and not norm.startswith(self._prefix):
            return f"{self._prefix}{norm}"
        if not for_write and self._prefix and not norm.startswith(self._prefix):
            return f"{self._prefix}{norm}"
        return norm

    async def put_archive(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/gzip",
    ) -> tuple[str, str]:
        storage_key = self._resolve_key(key, for_write=True)
        digest = compute_sha256(data)
        backend = self._backend
        if isinstance(backend, ObjectStorageBackend):
            await backend.put_bytes(storage_key, data, content_type=content_type)
            return self._build_uri(storage_key), digest
        if isinstance(backend, _BytesPutCapable):
            put_fn = backend.put_bytes
        elif isinstance(backend, _LegacyPutGetBackend):
            put_fn = backend.put
        else:
            raise CheckpointArchiveError("对象存储后端缺少 put_bytes 或 put 方法。")
        sig = inspect.signature(put_fn)
        if "content_type" in sig.parameters or any(
            p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        ):
            res = put_fn(storage_key, data, content_type=content_type)  # type: ignore[call-arg]
        else:
            res = put_fn(storage_key, data)
        if inspect.isawaitable(res):
            await res
        return self._build_uri(storage_key), digest

    async def _raw_get_bytes(self, storage_key: str) -> bytes:
        backend = self._backend
        try:
            if isinstance(backend, ObjectStorageBackend):
                data: object = await backend.get_bytes(storage_key)
            elif isinstance(backend, _BytesGetCapable):
                res = backend.get_bytes(storage_key)
                data = await res if inspect.isawaitable(res) else res
            elif isinstance(backend, _LegacyPutGetBackend):
                res = backend.get(storage_key)
                data = await res if inspect.isawaitable(res) else res
            else:
                raise CheckpointArchiveError("对象存储后端缺少 get_bytes / get / 流式读取方法。")
        except (FileNotFoundError, KeyError) as exc:
            raise CheckpointNotFoundError(f"归档对象不存在: {storage_key}") from exc
        if data is None:
            raise CheckpointNotFoundError(f"归档对象不存在: {storage_key}")
        if isinstance(data, memoryview):
            return data.tobytes()
        if isinstance(data, (bytes, bytearray)):
            return bytes(data)
        raise CheckpointArchiveError(f"归档对象读取结果不是字节类型: {type(data).__name__}")

    async def open_archive_stream(
        self,
        uri_or_key: str,
        *,
        chunk_size: int = 65536,
        expected_sha256: str | None = None,
        max_bytes: int | None = None,
    ) -> AsyncIterator[bytes]:
        limit = _validate_stream_max_bytes(max_bytes)
        storage_key = self._resolve_key(uri_or_key)
        step = max(1024, int(chunk_size))
        hasher = hashlib.sha256()
        total_read = 0
        backend = self._backend

        stream_fn: object | None = None
        if isinstance(backend, (StreamingObjectStorageBackend, _OpenStreamCapable)):
            stream_fn = backend.open_stream
        elif isinstance(backend, _LegacyStreamCapable):
            stream_fn = backend.get_stream

        if callable(stream_fn):
            try:
                sig = inspect.signature(stream_fn)
                if "chunk_size" in sig.parameters or any(
                    p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    stream_obj: object = stream_fn(storage_key, chunk_size=step)
                else:
                    stream_obj = stream_fn(storage_key)
                if inspect.isawaitable(stream_obj):
                    stream_obj = await stream_obj
                async for chunk in stream_obj:
                    raw = bytes(chunk)
                    total_read += len(raw)
                    if limit is not None and total_read > limit:
                        raise CheckpointArchiveError(f"归档包体积超过读取上限 ({limit})。")
                    hasher.update(raw)
                    yield raw
            except (FileNotFoundError, KeyError) as exc:
                raise CheckpointNotFoundError(f"归档对象不存在: {storage_key}") from exc
            verify_archive_sha256(hasher.hexdigest(), expected_sha256, label=uri_or_key)
            return

        payload = await self._raw_get_bytes(storage_key)
        if limit is not None and len(payload) > limit:
            raise CheckpointArchiveError(f"归档包体积超过读取上限 ({limit})。")
        for offset in range(0, len(payload), step):
            chunk = payload[offset : offset + step]
            hasher.update(chunk)
            yield chunk
        verify_archive_sha256(hasher.hexdigest(), expected_sha256, label=uri_or_key)

    async def read_archive_bytes(
        self,
        uri_or_key: str,
        *,
        max_bytes: int = DEFAULT_MAX_ARCHIVE_BYTES,
        expected_sha256: str | None = None,
    ) -> bytes:
        data, _ = await resolve_archive_bytes_and_verify(
            self,
            uri_or_key,
            max_bytes=max_bytes,
            expected_sha256=expected_sha256,
        )
        return data

    async def read_archive_member(
        self,
        uri_or_key: str,
        member_path: str,
        *,
        max_bytes: int = DEFAULT_MAX_MEMBER_BYTES,
        expected_sha256: str | None = None,
    ) -> bytes:
        archive_bytes = await self.read_archive_bytes(uri_or_key, expected_sha256=expected_sha256)
        return await asyncio.to_thread(
            _extract_tar_member_bytes,
            archive_bytes,
            member_path,
            max_bytes=max_bytes,
        )

    async def exists(self, uri_or_key: str) -> bool:
        try:
            storage_key = self._resolve_key(uri_or_key)
        except CheckpointAccessError:
            return False
        backend = self._backend
        if isinstance(backend, _ExistsCapable):
            res = backend.exists(storage_key)
            return bool(await res if inspect.isawaitable(res) else res)
        try:
            await self._raw_get_bytes(storage_key)
        except CheckpointNotFoundError:
            return False
        return True


__all__ = [
    "CheckpointArchiveStorage",
    "DEFAULT_MAX_ARCHIVE_BYTES",
    "DEFAULT_MAX_MEMBER_BYTES",
    "LocalFsCheckpointArchiveStorage",
    "ObjectStorageCheckpointArchiveAdapter",
    "compute_sha256",
    "resolve_archive_bytes_and_verify",
    "validate_archive_key",
    "verify_archive_sha256",
]
