"""Web 与编排器无关的演进任务派发端口（JobDispatcherPort）与默认实现。

严守硬红线：
- 零 `getattr` 静态架构门禁；
- 零新三方运行依赖（`WebhookJobDispatcher` 仅使用 Python 标准库）；
- `WebhookJobDispatcher` 内置防 SSRF、非规范 IPv4 归一化拦截、云元数据/链路本地阻断、
  同源校验、禁自动重定向、DNS 固定连接防 Rebinding 与响应体体积上限保护。
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import http.client
import inspect
import ipaddress
import json
import logging
import re
import socket
import ssl
import time
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Any, Literal, Protocol, runtime_checkable
from urllib.parse import quote, unquote, urlsplit

from tidaltolabs.agent_runtime.async_runner import BackgroundTaskPool
from tidaltolabs.agent_runtime.errors import RuntimeErrorBase

logger = logging.getLogger(__name__)

JobStatus = Literal["queued", "running", "succeeded", "failed", "cancelled", "unknown"]

_CLOUD_METADATA_HOSTS: frozenset[str] = frozenset(
    {
        "metadata.google.internal",
        "metadata.goog",
        "metadata",
        "169.254.169.254",
        "169.254.170.2",
        "100.100.100.200",
        "fd00:ec2::254",
    }
)
_CLOUD_METADATA_IPS: frozenset[str] = frozenset(
    {
        "169.254.169.254",
        "169.254.170.2",
        "100.100.100.200",
        "fd00:ec2::254",
    }
)
_DEFAULT_MAX_RESPONSE_BYTES = 1_048_576
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e%2e|2f|5c|00)", re.IGNORECASE)
_RESERVED_HEADER_NAMES: frozenset[str] = frozenset(
    {
        "host",
        "content-type",
        "content-length",
        "authorization",
        "x-webhook-timestamp",
        "x-webhook-signature-256",
    }
)


def _is_reserved_header(name: str) -> bool:
    """判定请求头是否为安全保留头（大小写不敏感，禁止 `extra_headers` 覆盖）。"""
    lower = name.strip().lower()
    return lower in _RESERVED_HEADER_NAMES or lower.startswith("x-evolve-")


def _has_control_chars(value: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in value)


def _validate_job_id(job_id: str) -> str:
    """校验动态拼入 URL 的 `job_id`，阻断路径穿越、Query/Fragment 注入与控制字符。"""
    if not isinstance(job_id, str):
        raise RuntimeErrorBase("WEBHOOK_INVALID_JOB_ID", "job_id 必须为字符串。", status_code=400)
    cleaned = job_id.strip()
    if not cleaned or cleaned in (".", ".."):
        raise RuntimeErrorBase("WEBHOOK_INVALID_JOB_ID", f"非法 job_id: {job_id!r}", status_code=400)
    if _has_control_chars(cleaned) or any(ch in cleaned for ch in ("/", "\\", "?", "#")):
        raise RuntimeErrorBase("WEBHOOK_INVALID_JOB_ID", f"job_id 包含非法路径或控制字符: {job_id!r}", status_code=400)
    if ".." in cleaned or _ENCODED_TRAVERSAL_RE.search(cleaned):
        raise RuntimeErrorBase("WEBHOOK_INVALID_JOB_ID", f"job_id 包含路径穿越片段: {job_id!r}", status_code=400)
    return cleaned


def _validate_path_query(path: str, *, fragment: str, raw_url: str) -> None:
    """校验 URL 路径防穿越（拦截 raw/编码 `..`、`%2f`、`%5c`、`\\x00`、反斜杠与 fragment）。"""
    if fragment:
        raise RuntimeErrorBase("WEBHOOK_INVALID_URL", f"Webhook URL 禁止包含 fragment: {raw_url!r}", status_code=400)
    if _has_control_chars(raw_url) or "\\" in path:
        raise RuntimeErrorBase("WEBHOOK_INVALID_URL", f"Webhook URL 路径包含非法字符: {raw_url!r}", status_code=400)
    if _ENCODED_TRAVERSAL_RE.search(path):
        raise RuntimeErrorBase("WEBHOOK_INVALID_URL", f"Webhook URL 包含编码路径穿越片段: {raw_url!r}", status_code=400)
    cur = path
    for _ in range(2):
        decoded = unquote(cur)
        if "\x00" in decoded or "\\" in decoded or _has_control_chars(decoded):
            raise RuntimeErrorBase(
                "WEBHOOK_INVALID_URL",
                f"Webhook URL 解码路径包含非法字符: {raw_url!r}",
                status_code=400,
            )
        if any(part == ".." for part in PurePosixPath(decoded).parts):
            raise RuntimeErrorBase(
                "WEBHOOK_INVALID_URL",
                f"Webhook URL 禁止包含路径穿越段 '..': {raw_url!r}",
                status_code=400,
            )
        if decoded == cur:
            break
        cur = decoded


@dataclass(frozen=True, slots=True)
class JobDispatchSpec:
    """异步演进/后台任务派发规格。"""

    runtime_key: str
    job_id: str | None = None
    tenant_scope: str = "global"
    app_version: str = "0.0.0"
    base_checkpoint_id: str | None = None
    trigger_source: str = "manual"
    reason: str | None = None
    requested_by: str | None = None
    options: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class JobDispatchRef:
    """任务派发结果引用。"""

    job_id: str
    status: JobStatus = "queued"
    backend: str = "generic"
    message: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def to_payload(self) -> dict[str, Any]:
        """导出 camelCase JSON 可序列化响应字典（兼容演进触发端点）。"""
        return {
            "evolveRunId": self.job_id,
            "jobId": self.job_id,
            "status": self.status,
            "backend": self.backend,
            "message": self.message,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True, slots=True)
class JobStatusSnapshot:
    """远端或进程内任务状态快照。"""

    job_id: str
    status: JobStatus
    message: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)


@runtime_checkable
class JobDispatcherPort(Protocol):
    """Web/K8s/Rancher 无关的演进任务派发与生命周期控制窄端口。"""

    async def dispatch(self, spec: JobDispatchSpec) -> JobDispatchRef: ...

    async def cancel(self, job_id: str, *, reason: str | None = None) -> bool: ...

    async def get_status(self, job_id: str) -> JobStatusSnapshot: ...


class InProcessAsyncJobDispatcher:
    """基于 `BackgroundTaskPool` 的进程内异步任务派发器（适合单机开发与轻量宿主）。"""

    def __init__(
        self,
        handler: Callable[[str, JobDispatchSpec], Coroutine[Any, Any, Any]],
        *,
        max_concurrency: int | None = None,
        name_prefix: str = "evolve-job",
        pool: BackgroundTaskPool | None = None,
    ) -> None:
        self._handler = handler
        self._pool = pool or BackgroundTaskPool(max_concurrency=max_concurrency, name_prefix=name_prefix)
        self._statuses: dict[str, JobStatusSnapshot] = {}

    async def dispatch(self, spec: JobDispatchSpec) -> JobDispatchRef:
        job_id = (spec.job_id or "").strip() or f"job_{uuid.uuid4().hex[:12]}"
        if self._pool.has_task(job_id):
            return JobDispatchRef(
                job_id=job_id,
                status="running",
                backend="in_process",
                message="任务已在进程内运行中。",
            )
        self._statuses[job_id] = JobStatusSnapshot(job_id=job_id, status="queued")

        async def _runner() -> None:
            async with self._pool.semaphore:
                self._statuses[job_id] = JobStatusSnapshot(job_id=job_id, status="running")
                try:
                    await self._handler(job_id, spec)
                except asyncio.CancelledError:
                    self._statuses[job_id] = JobStatusSnapshot(job_id=job_id, status="cancelled")
                    raise
                except Exception as exc:
                    logger.warning("InProcessAsyncJobDispatcher 任务失败 job_id=%s err=%s", job_id, exc)
                    self._statuses[job_id] = JobStatusSnapshot(
                        job_id=job_id,
                        status="failed",
                        message=str(exc),
                    )
                else:
                    self._statuses[job_id] = JobStatusSnapshot(job_id=job_id, status="succeeded")

        self._pool.spawn(job_id, _runner())
        return JobDispatchRef(job_id=job_id, status="queued", backend="in_process")

    async def cancel(self, job_id: str, *, reason: str | None = None) -> bool:
        aborted = self._pool.abort(job_id)
        if aborted:
            self._statuses[job_id] = JobStatusSnapshot(job_id=job_id, status="cancelled", message=reason)
        return aborted

    async def get_status(self, job_id: str) -> JobStatusSnapshot:
        snap = self._statuses.get(job_id)
        if snap is not None:
            return snap
        return JobStatusSnapshot(job_id=job_id, status="unknown")

    async def shutdown(self, *, grace_seconds: float = 0.0) -> None:
        """优雅关闭托管任务池。"""
        await self._pool.shutdown(grace_seconds=grace_seconds)


class CallableJobDispatcher:
    """函数式任务派发适配器（便于 K8s Job / Rancher / Celery 等宿主薄接入）。"""

    def __init__(
        self,
        *,
        dispatch_fn: Callable[[JobDispatchSpec], JobDispatchRef | Awaitable[JobDispatchRef]],
        cancel_fn: Callable[[str, str | None], bool | Awaitable[bool]] | None = None,
        status_fn: Callable[[str], JobStatusSnapshot | Awaitable[JobStatusSnapshot]] | None = None,
    ) -> None:
        self._dispatch_fn = dispatch_fn
        self._cancel_fn = cancel_fn
        self._status_fn = status_fn

    async def dispatch(self, spec: JobDispatchSpec) -> JobDispatchRef:
        out = self._dispatch_fn(spec)
        return await out if inspect.isawaitable(out) else out

    async def cancel(self, job_id: str, *, reason: str | None = None) -> bool:
        if self._cancel_fn is None:
            return False
        out = self._cancel_fn(job_id, reason)
        return bool(await out if inspect.isawaitable(out) else out)

    async def get_status(self, job_id: str) -> JobStatusSnapshot:
        if self._status_fn is None:
            return JobStatusSnapshot(job_id=job_id, status="unknown")
        out = self._status_fn(job_id)
        return await out if inspect.isawaitable(out) else out


def _effective_port(scheme: str, port: int | None) -> int:
    if port is not None:
        return port
    return 443 if scheme == "https" else 80


def _origin_tuple(url: str) -> tuple[str, str, int]:
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    return scheme, host, _effective_port(scheme, parsed.port)


def _normalize_non_canonical_ipv4(host: str) -> str | None:
    """识别并规范化十进制、十六进制、八进制及缩写 IPv4（如 `2130706433`、`0x7f000001`、`127.1`）。"""
    try:
        ipaddress.ip_address(host)
        return None
    except ValueError:
        pass
    if any(ch.isalpha() and ch.lower() not in "abcdefx" for ch in host):
        return None
    if all(ch in "0123456789abcdefxABCDEFX." for ch in host) and host:
        try:
            packed = socket.inet_aton(host)
            return socket.inet_ntoa(packed)
        except OSError:
            return None
    return None


def _validate_ip_addr(
    raw_ip: str,
    *,
    allow_private_networks: bool,
    original_host: str,
) -> None:
    """校验目标 IP 地址合法性：云元数据/链路本地/未指定/组播恒拦截，默认拦截所有非全球单播地址。"""
    ip_obj = ipaddress.ip_address(raw_ip)
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        ip_obj = ip_obj.ipv4_mapped
    norm_ip = str(ip_obj).lower()
    if norm_ip in _CLOUD_METADATA_IPS or ip_obj.is_link_local:
        raise RuntimeErrorBase(
            "WEBHOOK_SSRF_BLOCKED",
            f"禁止访问云元数据或链路本地地址: {original_host!r}",
            status_code=400,
        )
    if ip_obj.is_unspecified or ip_obj.is_multicast:
        raise RuntimeErrorBase(
            "WEBHOOK_SSRF_BLOCKED",
            f"禁止访问未指定或组播地址: {original_host!r}",
            status_code=400,
        )
    if not allow_private_networks and not ip_obj.is_global:
        raise RuntimeErrorBase(
            "WEBHOOK_SSRF_BLOCKED",
            f"禁止访问非公网地址（含私网/回环/CGNAT 100.64.0.0/10/保留网段）: {original_host!r}",
            status_code=400,
        )


def _validate_and_resolve_url(
    url: str,
    *,
    allow_private_networks: bool,
    expected_origin: tuple[str, str, int] | None = None,
) -> tuple[str, str, int, str, str]:
    """校验 URL 协议、同源、防 SSRF 与非规范 IPv4，返回 `(scheme, host, port, path_query, connect_ip)`。"""
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise RuntimeErrorBase(
            "WEBHOOK_INVALID_URL",
            f"Webhook URL 仅支持 http/https 协议，实际为 {parsed.scheme!r}。",
            status_code=400,
        )
    if parsed.username is not None or parsed.password is not None:
        raise RuntimeErrorBase("WEBHOOK_INVALID_URL", "Webhook URL 禁止包含 userinfo 凭据。", status_code=400)
    raw_host = (parsed.hostname or "").strip()
    if not raw_host:
        raise RuntimeErrorBase("WEBHOOK_INVALID_URL", "Webhook URL 缺少主机名。", status_code=400)
    lower_host = raw_host.lower().rstrip(".")
    port = _effective_port(scheme, parsed.port)
    if expected_origin is not None and (scheme, lower_host, port) != expected_origin:
        raise RuntimeErrorBase(
            "WEBHOOK_ORIGIN_MISMATCH",
            "cancel_url/status_url 必须与 dispatch_url 保持同源。",
            status_code=400,
        )
    if lower_host in _CLOUD_METADATA_HOSTS:
        raise RuntimeErrorBase(
            "WEBHOOK_SSRF_BLOCKED",
            f"禁止访问云元数据主机: {raw_host!r}",
            status_code=400,
        )
    canonical_v4 = _normalize_non_canonical_ipv4(lower_host)
    if canonical_v4 is not None:
        raise RuntimeErrorBase(
            "WEBHOOK_SSRF_BLOCKED",
            f"禁止使用非规范 IPv4 字面量: {raw_host!r}（归一化 {canonical_v4}）。",
            status_code=400,
        )
    _validate_path_query(parsed.path or "/", fragment=parsed.fragment, raw_url=url)
    path_query = parsed.path or "/"
    if parsed.query:
        path_query = f"{path_query}?{parsed.query}"

    try:
        ip_literal = ipaddress.ip_address(lower_host)
    except ValueError:
        ip_literal = None

    if ip_literal is not None:
        _validate_ip_addr(str(ip_literal), allow_private_networks=allow_private_networks, original_host=raw_host)
        return scheme, raw_host, port, path_query, str(ip_literal)

    try:
        infos = socket.getaddrinfo(raw_host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise RuntimeErrorBase(
            "WEBHOOK_DNS_ERROR",
            f"无法解析 Webhook 主机名 {raw_host!r}: {exc}",
            status_code=502,
        ) from exc
    if not infos:
        raise RuntimeErrorBase("WEBHOOK_DNS_ERROR", f"主机名 {raw_host!r} 未返回任何解析地址。", status_code=502)
    connect_ip: str | None = None
    for info in infos:
        addr = str(info[4][0])
        _validate_ip_addr(addr, allow_private_networks=allow_private_networks, original_host=raw_host)
        if connect_ip is None:
            connect_ip = addr
    assert connect_ip is not None
    return scheme, raw_host, port, path_query, connect_ip


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """将 TCP 连接固定至预校验 IP 并保留原域名 SNI，防止 DNS Rebinding。"""

    def __init__(
        self,
        connect_ip: str,
        *,
        server_hostname: str,
        port: int,
        timeout: float,
        ssl_context: ssl.SSLContext,
    ) -> None:
        super().__init__(connect_ip, port=port, timeout=timeout, context=ssl_context)
        self._connect_ip = connect_ip
        self._server_hostname = server_hostname
        self._ssl_ctx = ssl_context

    def connect(self) -> None:
        raw_sock = socket.create_connection((self._connect_ip, self.port), self.timeout)
        self.sock = self._ssl_ctx.wrap_socket(raw_sock, server_hostname=self._server_hostname)


def _format_host_header(host: str, scheme: str, port: int) -> str:
    display_host = f"[{host}]" if ":" in host and not host.startswith("[") else host
    default_port = 443 if scheme == "https" else 80
    return display_host if port == default_port else f"{display_host}:{port}"


def _read_bounded_response(resp: http.client.HTTPResponse, *, max_bytes: int) -> bytes:
    """流式读取 HTTP 响应体并严格限制最大字节数。"""
    declared_raw = resp.getheader("Content-Length")
    if declared_raw:
        try:
            declared = int(declared_raw)
        except ValueError:
            declared = 0
        if declared > max_bytes:
            raise RuntimeErrorBase(
                "WEBHOOK_RESPONSE_TOO_LARGE",
                f"Webhook 响应体长度超过上限 {max_bytes} 字节。",
                status_code=502,
            )
    buf = bytearray()
    while True:
        chunk = resp.read(min(65536, max_bytes - len(buf) + 1))
        if not chunk:
            break
        if len(buf) + len(chunk) > max_bytes:
            raise RuntimeErrorBase(
                "WEBHOOK_RESPONSE_TOO_LARGE",
                f"Webhook 响应体实际大小超过上限 {max_bytes} 字节。",
                status_code=502,
            )
        buf.extend(chunk)
    return bytes(buf)


_VALID_JOB_STATUSES: frozenset[str] = frozenset({"queued", "running", "succeeded", "failed", "cancelled", "unknown"})


def _coerce_job_status(raw: Any, *, default: JobStatus = "queued") -> JobStatus:
    val = str(raw or "").strip().lower()
    if val in _VALID_JOB_STATUSES:
        return val  # type: ignore[return-value]
    return default


class WebhookJobDispatcher:
    """安全加固的 HTTP/HTTPS Webhook 任务派发器（零新三方依赖）。

    异常契约：
    - 构造期 URL 格式、路径穿越、保留头覆盖、同源与 IP 字面量 SSRF 校验失败统一抛出 `ValueError`；
    - 运行期 DNS 解析结果 SSRF、重定向、响应超限与动态 `job_id` 校验失败抛出 `RuntimeErrorBase`
      （如 `WEBHOOK_SSRF_BLOCKED` / `WEBHOOK_INVALID_JOB_ID` / `WEBHOOK_REDIRECT_BLOCKED`）。
    """

    def __init__(
        self,
        *,
        dispatch_url: str,
        cancel_url: str | None = None,
        status_url: str | None = None,
        bearer_token: str | None = None,
        hmac_secret: str | None = None,
        timeout_seconds: float = 15.0,
        max_response_bytes: int = _DEFAULT_MAX_RESPONSE_BYTES,
        allow_private_networks: bool = False,
        ssl_context: ssl.SSLContext | None = None,
        extra_headers: Mapping[str, str] | None = None,
    ) -> None:
        self.dispatch_url = dispatch_url.strip()
        self.cancel_url = cancel_url.strip() if cancel_url else None
        self.status_url = status_url.strip() if status_url else None
        self._bearer_token = bearer_token
        self._hmac_secret = hmac_secret
        self._timeout_seconds = max(0.5, float(timeout_seconds))
        self._max_response_bytes = max(1024, int(max_response_bytes))
        self._allow_private_networks = bool(allow_private_networks)
        self._ssl_context = ssl_context or ssl.create_default_context()
        raw_extra = dict(extra_headers or {})
        for hdr_name in raw_extra:
            if _is_reserved_header(hdr_name):
                raise ValueError(f"extra_headers 禁止覆盖安全保留头: {hdr_name!r}")
        self._extra_headers = raw_extra
        self._origin = _origin_tuple(self.dispatch_url)

        # 构造期立即校验 URL 合法性、路径穿越、IP 字面量 SSRF 与同源性（DNS 延后至请求期）
        for candidate, require_same in (
            (self.dispatch_url, False),
            (self.cancel_url, True),
            (self.status_url, True),
        ):
            if candidate is None:
                continue
            parsed = urlsplit(candidate)
            scheme = parsed.scheme.lower()
            if scheme not in ("http", "https"):
                raise ValueError(f"Webhook URL 仅支持 http/https: {candidate!r}")
            if parsed.username is not None or parsed.password is not None:
                raise ValueError("Webhook URL 禁止包含 userinfo 凭据。")
            host = (parsed.hostname or "").strip().lower().rstrip(".")
            if not host:
                raise ValueError("Webhook URL 缺少主机名。")
            if host in _CLOUD_METADATA_HOSTS:
                raise ValueError(f"Webhook URL 禁止指向云元数据地址: {candidate!r}")
            if _normalize_non_canonical_ipv4(host) is not None:
                raise ValueError(f"Webhook URL 禁止使用非规范 IPv4 字面量: {candidate!r}")
            try:
                _validate_path_query(parsed.path or "/", fragment=parsed.fragment, raw_url=candidate)
            except RuntimeErrorBase as exc:
                raise ValueError(exc.message) from exc
            try:
                ip_lit = ipaddress.ip_address(host)
            except ValueError:
                ip_lit = None
            if ip_lit is not None:
                try:
                    _validate_ip_addr(
                        str(ip_lit),
                        allow_private_networks=self._allow_private_networks,
                        original_host=host,
                    )
                except RuntimeErrorBase as exc:
                    raise ValueError(exc.message) from exc
            if require_same and _origin_tuple(candidate) != self._origin:
                raise ValueError("cancel_url / status_url 必须与 dispatch_url 同源。")

    def _build_headers(self, raw_body: bytes, *, host: str, scheme: str, port: int) -> dict[str, str]:
        headers: dict[str, str] = {
            "Host": _format_host_header(host, scheme, port),
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "tidaltolabs-agent-runtime-webhook/1.5",
        }
        headers.update(self._extra_headers)
        if self._bearer_token:
            headers["Authorization"] = f"Bearer {self._bearer_token}"
        if self._hmac_secret:
            ts = str(int(time.time()))
            sig = hmac.new(
                self._hmac_secret.encode("utf-8"),
                f"{ts}.".encode() + raw_body,
                hashlib.sha256,
            ).hexdigest()
            headers["X-Webhook-Timestamp"] = ts
            headers["X-Webhook-Signature-256"] = f"sha256={sig}"
        return headers

    def _send_sync(
        self,
        method: str,
        url: str,
        *,
        payload: Mapping[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        scheme, host, port, path_query, connect_ip = _validate_and_resolve_url(
            url,
            allow_private_networks=self._allow_private_networks,
            expected_origin=self._origin,
        )
        raw_body = json.dumps(dict(payload or {}), ensure_ascii=False).encode("utf-8") if method != "GET" else b""
        headers = self._build_headers(raw_body, host=host, scheme=scheme, port=port)
        conn: http.client.HTTPConnection
        if scheme == "https":
            conn = _PinnedHTTPSConnection(
                connect_ip,
                server_hostname=host,
                port=port,
                timeout=self._timeout_seconds,
                ssl_context=self._ssl_context,
            )
        else:
            conn = http.client.HTTPConnection(connect_ip, port=port, timeout=self._timeout_seconds)
        try:
            conn.request(method, path_query, body=raw_body if raw_body else None, headers=headers)
            resp = conn.getresponse()
            if 300 <= resp.status < 400:
                raise RuntimeErrorBase(
                    "WEBHOOK_REDIRECT_BLOCKED",
                    f"安全策略禁止 Webhook 跟随重定向（HTTP {resp.status}）。",
                    status_code=502,
                )
            body_bytes = _read_bounded_response(resp, max_bytes=self._max_response_bytes)
            if resp.status >= 400:
                raise RuntimeErrorBase(
                    "WEBHOOK_HTTP_ERROR",
                    f"Webhook 返回异常状态码 HTTP {resp.status}。",
                    status_code=502,
                )
            if not body_bytes:
                return resp.status, {}
            try:
                decoded = json.loads(body_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise RuntimeErrorBase(
                    "WEBHOOK_INVALID_RESPONSE",
                    "Webhook 响应不是合法 JSON。",
                    status_code=502,
                ) from exc
            return resp.status, decoded if isinstance(decoded, dict) else {"data": decoded}
        finally:
            conn.close()

    async def dispatch(self, spec: JobDispatchSpec) -> JobDispatchRef:
        job_id = (spec.job_id or "").strip() or f"job_{uuid.uuid4().hex[:12]}"
        payload: dict[str, Any] = {
            "jobId": job_id,
            "runtimeKey": spec.runtime_key,
            "tenantScope": spec.tenant_scope,
            "appVersion": spec.app_version,
            "baseCheckpointId": spec.base_checkpoint_id,
            "triggerSource": spec.trigger_source,
            "reason": spec.reason,
            "requestedBy": spec.requested_by,
            "options": dict(spec.options),
        }
        _, data = await asyncio.to_thread(self._send_sync, "POST", self.dispatch_url, payload=payload)
        resolved_id = str(data.get("jobId") or data.get("evolveRunId") or job_id)
        return JobDispatchRef(
            job_id=resolved_id,
            status=_coerce_job_status(data.get("status"), default="queued"),
            backend="webhook",
            message=str(data["message"]) if data.get("message") is not None else None,
            metadata=data,
        )

    async def cancel(self, job_id: str, *, reason: str | None = None) -> bool:
        if self.cancel_url is None:
            return False
        clean_id = _validate_job_id(job_id)
        target_url = self.cancel_url.replace("{job_id}", quote(clean_id, safe=""))
        _, data = await asyncio.to_thread(
            self._send_sync,
            "POST",
            target_url,
            payload={"jobId": clean_id, "reason": reason},
        )
        if "cancelled" in data:
            return bool(data["cancelled"])
        return True

    async def get_status(self, job_id: str) -> JobStatusSnapshot:
        if self.status_url is None:
            return JobStatusSnapshot(job_id=job_id, status="unknown")
        clean_id = _validate_job_id(job_id)
        target_url = self.status_url.replace("{job_id}", quote(clean_id, safe=""))
        _, data = await asyncio.to_thread(self._send_sync, "GET", target_url)
        return JobStatusSnapshot(
            job_id=str(data.get("jobId") or clean_id),
            status=_coerce_job_status(data.get("status"), default="unknown"),
            message=str(data["message"]) if data.get("message") is not None else None,
            metadata=data,
        )


__all__ = [
    "CallableJobDispatcher",
    "InProcessAsyncJobDispatcher",
    "JobDispatchRef",
    "JobDispatchSpec",
    "JobDispatcherPort",
    "JobStatus",
    "JobStatusSnapshot",
    "WebhookJobDispatcher",
]
