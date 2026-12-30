"""存储无关的 Harness² 演进状态对象窄端口契约（C100）。

严守 C95 / C100：
- 零 pydantic / sqlalchemy / fastapi / agent_evolve / 云 SDK 依赖；
- 严守零动态反射（禁止动态属性探测）；
- 统一定义 404 / 412 / 413 / 422 语义异常、命名空间与体积上限校验、纯文本防泄密扫描。
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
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
_PRIVATE_KEY_BYTES_RE = re.compile(rb"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")
_MAX_JSON_SCAN_DEPTH = 128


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
    """归一化展示用 ETag（剥离可选弱前缀与首尾双引号；严禁用于严格 CAS 写删判定）。"""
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


@dataclass(frozen=True, slots=True)
class IfMatchCondition:
    """严格解析后的 HTTP `If-Match` 条件（RFC 9110 强比较）。"""

    wildcard: bool = False
    etags: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class IfNoneMatchCondition:
    """严格解析后的 HTTP `If-None-Match` 条件（RFC 9110 弱比较）。"""

    wildcard: bool = False
    etags: tuple[str, ...] = ()


def _split_etag_list(
    raw_header: str,
    *,
    runtime_key: str | None = None,
    namespace: str | None = None,
) -> list[str]:
    """按 RFC 9110 规则拆分逗号分隔的 ETag 列表（尊重双引号边界并拒绝空项与未闭合引号）。"""
    items: list[str] = []
    start = 0
    in_quotes = False
    for idx, ch in enumerate(raw_header):
        if _has_control_char(ch):
            raise EvolveStateConflictError(
                "条件请求头包含非法控制字符。",
                runtime_key=runtime_key,
                namespace=namespace,
            )
        if ch == '"':
            in_quotes = not in_quotes
        elif ch == "," and not in_quotes:
            segment = raw_header[start:idx].strip()
            if not segment:
                raise EvolveStateConflictError(
                    "条件请求头包含空 ETag 项。",
                    runtime_key=runtime_key,
                    namespace=namespace,
                )
            items.append(segment)
            start = idx + 1
    if in_quotes:
        raise EvolveStateConflictError(
            "条件请求头存在未闭合的双引号。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    tail = raw_header[start:].strip()
    if not tail:
        raise EvolveStateConflictError(
            "条件请求头末尾包含非法逗号或空项。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    items.append(tail)
    return items


def _parse_single_http_etag(
    token: str,
    *,
    allow_weak: bool,
    runtime_key: str | None = None,
    namespace: str | None = None,
) -> str:
    """解析单个 HTTP entity-tag；严格拦截空引号 `""`、空白内容、非法引号及 `If-Match` 弱标签。"""
    cleaned = token.strip()
    if not cleaned:
        raise EvolveStateConflictError(
            "条件请求头 ETag 不能为空。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    if cleaned.startswith(("W/", "w/")):
        if not allow_weak or cleaned.startswith("w/"):
            raise EvolveStateConflictError(
                "If-Match 严禁使用弱 ETag 或非法弱前缀。",
                runtime_key=runtime_key,
                namespace=namespace,
            )
        cleaned = cleaned[2:]
    if len(cleaned) < 3 or cleaned[0] != '"' or cleaned[-1] != '"':
        raise EvolveStateConflictError(
            "条件请求头 ETag 格式非法（须为非空双引号包裹字符串）。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    inner = cleaned[1:-1]
    if '"' in inner or not inner.strip():
        raise EvolveStateConflictError(
            "条件请求头 ETag 内容非法（禁止空值、纯空白或内嵌双引号）。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    if not allow_weak and (inner.startswith(("W/", "w/")) or "W/" in inner):
        raise EvolveStateConflictError(
            "If-Match 严禁包含弱 ETag 标识。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    return inner


def parse_strict_if_match(
    raw_header: str | None,
    *,
    runtime_key: str | None = None,
    namespace: str | None = None,
) -> IfMatchCondition | None:
    """严格解析 HTTP `If-Match` 请求头（仅字面 `None` 视为无条件，其余异常一律 fail-closed 412）。"""
    if raw_header is None:
        return None
    if not isinstance(raw_header, str) or not raw_header.strip():
        raise EvolveStateConflictError(
            "If-Match 请求头不能为空或纯空白。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    if raw_header.strip() == "*":
        return IfMatchCondition(wildcard=True)
    items = _split_etag_list(raw_header, runtime_key=runtime_key, namespace=namespace)
    if any(item.strip() == "*" for item in items):
        raise EvolveStateConflictError(
            "If-Match 通配符 '*' 不得与其他 ETag 混用。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    etags = tuple(
        _parse_single_http_etag(item, allow_weak=False, runtime_key=runtime_key, namespace=namespace)
        for item in items
    )
    return IfMatchCondition(wildcard=False, etags=etags)


def parse_if_none_match(
    raw_header: str | None,
    *,
    runtime_key: str | None = None,
    namespace: str | None = None,
) -> IfNoneMatchCondition | None:
    """严格解析 HTTP `If-None-Match` 请求头（支持 `*` 与逗号分隔列表弱比较，非法值 fail-closed 412）。"""
    if raw_header is None:
        return None
    if not isinstance(raw_header, str) or not raw_header.strip():
        raise EvolveStateConflictError(
            "If-None-Match 请求头不能为空或纯空白。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    if raw_header.strip() == "*":
        return IfNoneMatchCondition(wildcard=True)
    items = _split_etag_list(raw_header, runtime_key=runtime_key, namespace=namespace)
    if any(item.strip() == "*" for item in items):
        raise EvolveStateConflictError(
            "If-None-Match 通配符 '*' 不得与其他 ETag 混用。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    etags = tuple(
        _parse_single_http_etag(item, allow_weak=True, runtime_key=runtime_key, namespace=namespace)
        for item in items
    )
    return IfNoneMatchCondition(wildcard=False, etags=etags)


def parse_strict_expected_etag(
    expected_etag: str | None,
    *,
    runtime_key: str | None = None,
    namespace: str | None = None,
) -> str | None:
    """严格校验存储端口 `expected_etag`（仅 `None` 为无条件；空/空白/含 `W/`/非法引号均抛 412）。"""
    if expected_etag is None:
        return None
    if not isinstance(expected_etag, str):
        raise EvolveStateConflictError(
            "expected_etag 必须为字符串或 None。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    cleaned = expected_etag.strip()
    if not cleaned or _has_control_char(cleaned):
        raise EvolveStateConflictError(
            "expected_etag 不能为空、纯空白或包含控制字符。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    if cleaned.startswith(("W/", "w/")) or "W/" in cleaned:
        raise EvolveStateConflictError(
            "expected_etag 严禁使用弱 ETag（W/）。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    if cleaned[0] == '"' or cleaned[-1] == '"':
        if len(cleaned) < 3 or cleaned[0] != '"' or cleaned[-1] != '"' or cleaned.count('"') != 2:
            raise EvolveStateConflictError(
                "expected_etag 引号格式非法或为空引号。",
                runtime_key=runtime_key,
                namespace=namespace,
            )
        inner = cleaned[1:-1]
        if not inner.strip() or inner.startswith(("W/", "w/")) or "W/" in inner:
            raise EvolveStateConflictError(
                "expected_etag 引号内为空或包含弱 ETag 标识。",
                runtime_key=runtime_key,
                namespace=namespace,
            )
        return inner
    if '"' in cleaned:
        raise EvolveStateConflictError(
            "expected_etag 包含非法双引号。",
            runtime_key=runtime_key,
            namespace=namespace,
        )
    return cleaned


def _scan_text_for_leaks(text: str, markers_lower: tuple[str, ...]) -> str | None:
    if _PRIVATE_KEY_RE.search(text):
        return "private_key"
    if markers_lower:
        lower_text = text.lower()
        for marker in markers_lower:
            if marker in lower_text:
                return "marker"
    return None


def _scan_bytes_for_leaks(
    payload: bytes,
    markers: Sequence[str] = (),
    *,
    check_markers: bool = True,
    max_json_depth: int = _MAX_JSON_SCAN_DEPTH,
) -> str | None:
    """字节级 + 容错 UTF-8 + 迭代式 JSON Unicode 转义展开防泄密扫描。"""
    markers_lower = tuple(m.lower() for m in markers if m) if check_markers else ()
    # 1. 原始字节扫描（防御单字节非法 UTF-8 截断解码）
    if _PRIVATE_KEY_BYTES_RE.search(payload):
        return "private_key"
    if markers_lower:
        lower_bytes = payload.lower()
        for marker in markers_lower:
            if marker.encode("utf-8") in lower_bytes:
                return "marker"

    # 2. 容错 UTF-8 扫描（防御非法字节夹在关键字中间及非 ASCII 大小写折叠绕过）
    lossy_text = payload.decode("utf-8", errors="ignore")
    hit = _scan_text_for_leaks(lossy_text, markers_lower)
    if hit is not None:
        return hit

    # 3. 合法 JSON 迭代展开字符串键与值（防御 \u0054 等 Unicode 转义绕过，深度护栏防 DoS）
    stripped = lossy_text.lstrip("\ufeff \t\r\n")
    if stripped[:1] in ("{", "[", '"'):
        try:
            parsed = json.loads(lossy_text.lstrip("\ufeff"))
        except RecursionError:
            return "json_depth"
        except ValueError:
            return None
        stack: list[tuple[object, int]] = [(parsed, 0)]
        while stack:
            node, depth = stack.pop()
            if depth > max_json_depth:
                return "json_depth"
            if isinstance(node, str):
                hit = _scan_text_for_leaks(node, markers_lower)
                if hit is not None:
                    return hit
            elif isinstance(node, Mapping):
                for key, val in node.items():
                    if isinstance(key, str):
                        hit = _scan_text_for_leaks(key, markers_lower)
                        if hit is not None:
                            return hit
                    if isinstance(val, (str, Mapping, list)):
                        stack.append((val, depth + 1))
            elif isinstance(node, list):
                for item in node:
                    if isinstance(item, (str, Mapping, list)):
                        stack.append((item, depth + 1))
    return None


def scan_state_leak_markers(
    payload: bytes,
    markers: Sequence[str] = (),
    *,
    namespace: str | None = None,
) -> None:
    """在写入状态前执行字节级与 JSON Unicode 转义展开防泄密扫描（私钥头 + 大小写不敏感标记词）。"""
    hit = _scan_bytes_for_leaks(payload, markers, check_markers=True)
    if hit == "private_key":
        raise EvolveStateLeakageError(
            "演进状态载荷疑似包含明文私钥，已拒绝写入。",
            namespace=namespace,
        )
    if hit == "marker":
        raise EvolveStateLeakageError(
            "演进状态载荷命中禁止的防泄密标记词，已拒绝写入。",
            namespace=namespace,
        )
    if hit == "json_depth":
        raise EvolveStateLeakageError(
            "演进状态 JSON 嵌套深度超过安全扫描上限，已拒绝写入。",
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
        require_exists: bool = False,
        max_bytes: int = DEFAULT_MAX_STATE_BYTES,
    ) -> EvolveStateObject:
        """按体积上限与可选 `expected_etag` / `create_only` / `require_exists` 原子写入状态对象。"""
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
    "IfMatchCondition",
    "IfNoneMatchCondition",
    "VALID_STATE_NAMESPACES",
    "compute_state_sha256_and_etag",
    "effective_max_state_bytes",
    "normalize_etag",
    "parse_if_none_match",
    "parse_strict_expected_etag",
    "parse_strict_if_match",
    "scan_state_leak_markers",
    "validate_state_namespace",
]
