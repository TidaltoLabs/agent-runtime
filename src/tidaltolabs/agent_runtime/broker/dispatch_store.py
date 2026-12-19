"""分布式 Redis 异步任务敏感载荷暂存器（GETDEL + EVALSHA/NOSCRIPT 原子消费）。"""

from __future__ import annotations

import json
from typing import Any

from tidaltolabs.agent_core import InMemoryDispatchPayloadStore

from tidaltolabs.agent_runtime.broker.redis_lua import (
    LUA_GETDEL,
    RedisEvalClient,
    RedisGetDelClient,
    RedisScriptLoadClient,
    decode_redis_text,
    eval_lua_cached,
    maybe_await,
)


class RedisDispatchPayloadStore:
    """分布式 Redis 异步任务敏感载荷暂存器（SET EX + GETDEL/Lua 原子消费，无客户端时自动退回内存存储）。"""

    def __init__(
        self,
        *,
        redis_client: Any = None,
        key_prefix: str = "agent:dispatch_payload:",
        default_ttl_seconds: int = 300,
    ) -> None:
        self._client = redis_client
        self._prefix = key_prefix
        self._default_ttl_seconds = max(1, int(default_ttl_seconds))
        self._fallback = InMemoryDispatchPayloadStore(default_ttl_seconds=self._default_ttl_seconds)

    def _key(self, task_uid: str) -> str:
        return f"{self._prefix}{task_uid}"

    async def stash(
        self,
        task_uid: str,
        payload: dict[str, Any],
        *,
        ttl_seconds: int | None = None,
    ) -> None:
        if not task_uid:
            return
        if self._client is None:
            await self._fallback.stash(task_uid, payload, ttl_seconds=ttl_seconds)
            return
        ttl = max(1, int(ttl_seconds if ttl_seconds is not None else self._default_ttl_seconds))
        encoded = json.dumps(dict(payload), ensure_ascii=False, default=str)
        await self._client.set(self._key(task_uid), encoded, ex=ttl)

    async def pop(self, task_uid: str) -> dict[str, Any] | None:
        if not task_uid:
            return None
        if self._client is None:
            return await self._fallback.pop(task_uid)
        key = self._key(task_uid)
        supports_lua = isinstance(self._client, (RedisScriptLoadClient, RedisEvalClient))
        if isinstance(self._client, RedisGetDelClient):
            try:
                raw = await maybe_await(self._client.getdel(key))
            except Exception as exc:
                # 兼容 Redis < 6.2 服务端不支持 GETDEL 命令自动降级为原子 Lua
                if supports_lua and "GETDEL" in str(exc).upper():
                    raw = await eval_lua_cached(self._client, LUA_GETDEL, 1, key)
                else:
                    raise
        elif supports_lua:
            raw = await eval_lua_cached(self._client, LUA_GETDEL, 1, key)
        else:
            raw = None
        if raw is None:
            return None
        text = decode_redis_text(raw)
        try:
            loaded = json.loads(text)
        except (ValueError, TypeError):
            return None
        return dict(loaded) if isinstance(loaded, dict) else None


__all__ = ["RedisDispatchPayloadStore"]
