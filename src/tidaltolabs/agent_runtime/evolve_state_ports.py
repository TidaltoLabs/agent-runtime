"""存储无关的 Harness² 演进状态对象窄端口契约（C100）。

严守 C95 / C100：
- 零 pydantic / sqlalchemy / fastapi / agent_evolve / 云 SDK 依赖；
- 严守零动态反射（禁止动态属性探测）；
- 统一定义 404 / 412 / 413 / 422 语义异常、命名空间与体积上限校验、纯文本防泄密扫描。
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, runtime_checkable

from tidaltolabs.agent_runtime.errors import RuntimeErrorBase

VALID_STATE_NAMESPACES: frozenset[str] = frozenset(
    {
        "experience_library",
        "trace_cursor",
        "trace_pool",
        "review_cursor",
        "epoch_meta",
    }
)
DEFAULT_MAX_STATE_BYTES: int = 4 * 1024 * 1024
HARD_MAX_STATE_BYTES: int = 16 * 1024 * 1024

_STATE_NAMESPACE_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_PRIVATE_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")


class EvolveStateNotFoundError(RuntimeErrorBase):
    """请求的演进状态对象不存在（HTTP 404）。"""

    def __init__(
        self,
        message: str = "指定的演进状态对象不存在。",
        *,
        runtime_key: str | None = None,
        namespace: str | None = None,
    ) -> None:
        super().__init__("EVOLVE_STATE_NOT_FOUND", message, status_code=404)
        self.runtime_key = runtime_key
        self.namespace = namespace


class EvolveStateConflictError(RuntimeErrorBase):
    """演进状态对象 ETag CAS 冲突或仅新建冲突（HTTP 412）。"""

    def __init__(
        self,
        message: str = "演进状态对象 ETag 校验冲突，请重新拉取后再写入。",
        *,
        runtime_key: str | None = None,
        namespace: str | None = None,
        expected_etag: str | None = None,
        actual_etag: str | None = None,
    ) -> None:
        super().__init__("STATE_ETAG_CONFLICT", message, status_code=412)
        self.runtime_key = runtime_key
        self.namespace = namespace
        self.expected_etag = expected_etag
        self.actual_etag = actual_etag


class EvolveStateTooLargeError(RuntimeErrorBase):
    """演进状态对象体积超过允许上限（HTTP 413）。"""

    def __init__(
        self,
        message: str = "演进状态对象体积超过允许上限。",
        *,
        size_bytes: int | None = None,
        max_bytes: int | None = None,
    ) -> None:
        super().__init__("EVOLVE_STATE_TOO_LARGE", message, status_code=413)
        self.size_bytes = size_bytes
        self.max_bytes = max_bytes


class EvolveStateLeakageError(RuntimeErrorBase):
    """演进状态载荷命中防泄密标记词或私钥模式（HTTP 422）。"""

    def __init__(
        self,
        message: str = "演进状态载荷命中防泄密安全规则，已拒绝写入。",
        *,
        namespace: str | None = None,
    ) -> None:
        super().__init__("STATE_LEAKAGE_DETECTED", message, status_code=422)
        self.namespace = namespace


def _has_control_char(value: str) -> bool:
    """检测字符串是否包含 ASCII 控制字符、DEL 或 C1 控制字符。"""
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F or 0x80 <= ord(ch) <= 0x9F for ch in value)


def validate_state_namespace(ns: str) -> str:
    """严格校验演进状态命名空间（仅允许 `^[a-z0-9][a-z0-9._-]{0,63}$`）。

    拒绝 `/`, `\\`, `..`, `:`, 控制字符、末尾 `.` 以及首尾空白。
    """
    if not isinstance(ns, str):
        raise ValueError("state namespace 必须为字符串。")
    if not ns or ns != ns.strip():
        raise ValueError("state namespace 不能为空且不得包含首尾空白。")
    if _has_control_char(ns) or "/" in ns or "\\" in ns or ".." in ns or ":" in ns:
        raise ValueError(f"state namespace 包含非法字符或路径穿越片段: {ns!r}")
    if ns.endswith("."):
        raise ValueError(f"state namespace 不得以 '.' 结尾: {ns!r}")
    if not _STATE_NAMESPACE_RE.fullmatch(ns):
        raise ValueError(f"state namespace 格式非法（须匹配 ^[a-z0-9][a-z0-9._-]{{0,63}}$）: {ns!r}")
    return ns


def effective_max_state_bytes(max_state_bytes: int | None = None) -> int:
    """计算受 `HARD_MAX_STATE_BYTES` 钳位的有效体积上限（正整数且非布尔）。"""
    if max_state_bytes is None:
        return DEFAULT_MAX_STATE_BYTES
    if isinstance(max_state_bytes, bool) or not isinstance(max_state_bytes, int) or max_state_bytes <= 0:
        raise ValueError(f"max_state_bytes 必须为正整数或 None: {max_state_bytes!r}")
    return min(max_state_bytes, HARD_MAX_STATE_BYTES)


def compute_state_sha256_and_etag(payload: bytes) -> tuple[str, str]:
    """计算状态字节载荷的 lowercase SHA-256 与规范化强 ETag（裸十六进制值）。"""
    digest = hashlib.sha256(payload).hexdigest()
    return digest, digest


def normalize_etag(raw_etag: str | None) -> str | None:
    """归一化 HTTP `If-Match` / 端口 `expected_etag`（剥离可选弱前缀与首尾双引号）。"""
    if raw_etag is None:
        return None
    cleaned = raw_etag.strip()
    if not cleaned:
        return None
    if cleaned.startswith("W/"):
        cleaned = cleaned[2:].strip()
    if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
        cleaned = cleaned[1:-1]
    return cleaned.strip() or None


def scan_state_leak_markers(
    payload: bytes,
    markers: Sequence[str] = (),
    *,
    namespace: str | None = None,
) -> None:
    """在写入状态前执行无依赖纯文本防泄密扫描（私钥头 + 大小写不敏感标记词）。"""
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError:
        return
    if _PRIVATE_KEY_RE.search(text):
        raise EvolveStateLeakageError(
            "演进状态载荷疑似包含明文私钥，已拒绝写入。",
            namespace=namespace,
        )
    if not markers:
        return
    lower_text = text.lower()
    for marker in markers:
        if marker and marker.lower() in lower_text:
            raise EvolveStateLeakageError(
                "演进状态载荷命中禁止的防泄密标记词，已拒绝写入。",
                namespace=namespace,
            )


@dataclass(frozen=True, slots=True)
class EvolveStateObject:
    """存储无关的演进状态对象快照。"""

    runtime_key: str
    tenant_scope: str
    namespace: str
    content_type: str
    payload: bytes
    sha256: str
    etag: str
    size_bytes: int
    schema_version: int
    updated_by: str | None
    updated_at: datetime


@runtime_checkable
class EvolveStateStore(Protocol):
    """存储无关的 Harness² 演进状态对象窄端口（支持 ETag 乐观并发控制）。"""

    async def get_state(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
    ) -> EvolveStateObject | None:
        """读取指定 `(runtime_key, tenant_scope, namespace)` 的状态对象；缺失返回 `None`。"""
        ...

    async def put_state(
        self,
        runtime_key: str,
        namespace: str,
        payload: bytes,
        *,
        tenant_scope: str = "global",
        content_type: str = "application/json",
        schema_version: int = 1,
        updated_by: str | None = None,
        expected_etag: str | None = None,
        create_only: bool = False,
        max_bytes: int = DEFAULT_MAX_STATE_BYTES,
    ) -> EvolveStateObject:
        """按体积上限与可选 `expected_etag` / `create_only` 原子写入状态对象。"""
        ...

    async def delete_state(
        self,
        runtime_key: str,
        namespace: str,
        *,
        tenant_scope: str = "global",
        expected_etag: str | None = None,
    ) -> bool:
        """按可选 `expected_etag` 删除状态对象，返回删除前是否存在。"""
        ...


__all__ = [
    "DEFAULT_MAX_STATE_BYTES",
    "EvolveStateConflictError",
    "EvolveStateLeakageError",
    "EvolveStateNotFoundError",
    "EvolveStateObject",
    "EvolveStateStore",
    "EvolveStateTooLargeError",
    "HARD_MAX_STATE_BYTES",
    "VALID_STATE_NAMESPACES",
    "compute_state_sha256_and_etag",
    "effective_max_state_bytes",
    "normalize_etag",
    "scan_state_leak_markers",
    "validate_state_namespace",
]
