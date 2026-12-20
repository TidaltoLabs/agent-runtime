"""RedisStreamBroker 的连接与运行参数配置对象定义。"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, kw_only=True)
class RedisBrokerConnection:
    """RedisStreamBroker 的连接来源配置（静态客户端、懒解析工厂或连接 URL）。"""

    redis_client: Any = None
    sub_redis_client: Any = None
    redis_provider: Callable[[], Any] | None = None
    sub_redis_provider: Callable[[], Any] | None = None
    redis_url: str | None = None


@dataclass(frozen=True, kw_only=True)
class RedisBrokerConfig:
    """RedisStreamBroker 的键前缀、TTL、流裁剪与保活参数配置。"""

    key_prefix: str = "agent:run:"
    stream_ttl_seconds: int = 3600
    active_lock_ttl_seconds: int = 600
    ttl_provider: Callable[[], int] | None = None
    active_ttl_provider: Callable[[], int] | None = None
    poll_interval_seconds: float = 0.05
    xread_block_ms: int = 5000
    heartbeat_interval_seconds: float = 15.0
    auto_fallback: bool = False
    stream_maxlen: int = 5000
    cancel_check_interval_seconds: float = 0.2
    cancel_grace_seconds: float = 0.2
    xrange_batch_size: int = 200
    use_hash_tag: bool = False


__all__ = [
    "RedisBrokerConfig",
    "RedisBrokerConnection",
]
