"""严格单成员 gzip 流式解压与 tar EOF 尾随载荷校验器（零反射、防压缩炸弹与走私载荷）。"""

from __future__ import annotations

import io
import zlib
from typing import Any

from tidaltolabs.agent_runtime.errors import CheckpointArchiveError

_READ_CHUNK_SIZE = 65536
_MAX_TAR_TRAILING_ZEROS = 1_048_576


class _StrictGzipStream(io.RawIOBase):
    """基于 `zlib.decompressobj(16 + MAX_WBITS)` 的严格单成员 gzip 解压流。

    强制校验：
    - gzip CRC32 与 ISIZE 校验尾完整合法；
    - 拒绝截断流 / 缺失 8 字节校验尾；
    - 拒绝尾部附加垃圾字节与多 gzip member 拼接；
    - 严格限制累计解压字节上限（防止压缩炸弹）；
    - 提供 `drain_and_verify_eof()` 在退出 `tarfile` 后排空并拒绝任何非零尾随载荷与超大零填充。
    """

    def __init__(self, raw_fh: Any, *, max_decompressed_bytes: int) -> None:
        self._raw = raw_fh
        self._max_bytes = max(1, int(max_decompressed_bytes))
        self._total_out = 0
        self._decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)
        self._pending = b""
        self._raw_eof = False
        self._verified_eof = False
        self._last_block_nonzero = False

    def readable(self) -> bool:
        return True

    def _verify_no_trailing_raw_bytes(self) -> None:
        """确认单个 gzip member 结束后无 `unused_data` 且底层流无多余字节。"""
        if self._verified_eof:
            return
        if self._decomp.unused_data:
            raise CheckpointArchiveError("gzip 归档流尾部存在多余字节或拼接了多个 gzip member。")
        extra = self._raw.read(1)
        if extra:
            raise CheckpointArchiveError("gzip 归档流尾部存在多余字节或拼接了多个 gzip member。")
        self._raw_eof = True
        self._verified_eof = True

    def _consume_output(self, chunk: bytes) -> bytes:
        if not chunk:
            return b""
        self._total_out += len(chunk)
        if self._total_out > self._max_bytes:
            raise CheckpointArchiveError(f"归档解压流总字节数超过上限 ({self._max_bytes})，疑似压缩炸弹。")
        return chunk

    def read(self, size: int = -1) -> bytes:
        if size == 0:
            return b""
        remaining = self._max_bytes - self._total_out
        if remaining < 0:
            raise CheckpointArchiveError(f"归档解压流总字节数超过上限 ({self._max_bytes})，疑似压缩炸弹。")
        if size is None or size < 0:
            target = remaining + 1
        else:
            target = min(size, remaining + 1)

        out = bytearray()
        while len(out) < target:
            if self._decomp.eof:
                self._verify_no_trailing_raw_bytes()
                break

            if not self._pending:
                if self._raw_eof:
                    try:
                        flushed = self._decomp.flush()
                    except zlib.error as exc:
                        raise CheckpointArchiveError(f"gzip 归档流损坏或校验尾错误: {exc}") from exc
                    if flushed:
                        out.extend(self._consume_output(flushed))
                    if not self._decomp.eof:
                        raise CheckpointArchiveError("gzip 归档流被截断或缺少 CRC32/ISIZE 校验尾。")
                    self._verify_no_trailing_raw_bytes()
                    break
                raw_chunk = self._raw.read(_READ_CHUNK_SIZE)
                if not raw_chunk:
                    self._raw_eof = True
                    continue
                self._pending = raw_chunk if isinstance(raw_chunk, bytes) else bytes(raw_chunk)

            want = target - len(out)
            try:
                piece = self._decomp.decompress(self._pending, max_length=want)
            except zlib.error as exc:
                raise CheckpointArchiveError(f"gzip 归档流损坏或 CRC32/ISIZE 校验失败: {exc}") from exc
            self._pending = self._decomp.unconsumed_tail
            if piece:
                out.extend(self._consume_output(piece))
            if self._decomp.eof:
                self._verify_no_trailing_raw_bytes()
                break

        result = bytes(out)
        if result:
            self._last_block_nonzero = bool(result.strip(b"\x00"))
        return result

    def readinto(self, b: Any) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n

    def drain_and_verify_eof(self, *, max_trailing_zeros: int = _MAX_TAR_TRAILING_ZEROS) -> None:
        """退出 `tarfile` 后排空剩余解压字节，拒绝任何非零走私数据、超长零填充与损坏校验尾。"""
        # 拦截 Python tarfile 在 offset>0 时吞掉首个非零无效头块（如紧贴 tar EOF 的 <=512B 走私载荷）
        if self._last_block_nonzero:
            raise CheckpointArchiveError("tar 归档终止块包含非零字节或缺少合法零 EOF 块。")
        trailing_zeros = 0
        while True:
            chunk = self.read(_READ_CHUNK_SIZE)
            if not chunk:
                break
            if chunk.strip(b"\x00"):
                raise CheckpointArchiveError("tar 归档 EOF 后存在未预期的非零走私字节。")
            trailing_zeros += len(chunk)
            if trailing_zeros > max_trailing_zeros:
                raise CheckpointArchiveError(
                    f"tar 归档 EOF 后尾随零填充字节超过上限 ({max_trailing_zeros})。"
                )
        if not self._decomp.eof:
            raise CheckpointArchiveError("gzip 归档流被截断或缺少 CRC32/ISIZE 校验尾。")
        self._verify_no_trailing_raw_bytes()


__all__ = ["_MAX_TAR_TRAILING_ZEROS", "_StrictGzipStream"]
