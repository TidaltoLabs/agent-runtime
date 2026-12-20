"""Redis Lua 脚本常量、能力窄协议簇与 EVALSHA/NOSCRIPT 自动缓存执行器。"""

from __future__ import annotations

import hashlib
import inspect
import weakref
from collections import OrderedDict
from typing import Any, Protocol, runtime_checkable

# 仅当 active_run 等于当前 run_id 时才删除锁键，防止误删后续新 run 持有的锁
LUA_CLEAR_ACTIVE_RUN = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
)
# 仅当 active_run 等于当前 run_id 时才续期锁 TTL，并独立于事件发布脚本以避免 Cluster CROSSSLOT
LUA_RENEW_ACTIVE_RUN = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then "
    "return redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2])) "
    "else return 0 end"
)
# 显式 run_id 原子抢占 CAS：仅当 meta 键不存在时一次性写入全部字段并设置 TTL，防多 Pod 并发覆盖
LUA_CLAIM_EXPLICIT_RUN_META = (
    "if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end\n"
    "for i = 2, #ARGV, 2 do\n"
    "  redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])\n"
    "end\n"
    "redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))\n"
    "return 1"
)
LUA_GETDEL = "local v = redis.call('GET', KEYS[1]); if v then redis.call('DEL', KEYS[1]) end; return v"
# 原子递增 last_seq、拼接首键 seq 并 XADD 落流与刷新 TTL（仅操作同槽 meta/events，消除 Cluster CROSSSLOT）
LUA_PUBLISH_EVENT = (
    "local seq = tonumber(redis.call('HINCRBY', KEYS[1], 'last_seq', 1))\n"
    "local payload = ARGV[2] .. tostring(seq) .. ARGV[3]\n"
    "local maxlen = tonumber(ARGV[7])\n"
    "if maxlen and maxlen > 0 then\n"
    "  redis.call('XADD', KEYS[2], 'MAXLEN', '~', tostring(maxlen), '*', "
    "'event', ARGV[1], 'seq', tostring(seq), 'payload', payload)\n"
    "else\n"
    "  redis.call('XADD', KEYS[2], '*', 'event', ARGV[1], 'seq', tostring(seq), 'payload', payload)\n"
    "end\n"
    "local ttl = tonumber(ARGV[6])\n"
    "redis.call('EXPIRE', KEYS[2], ttl)\n"
    "redis.call('HSET', KEYS[1], 'run_id', ARGV[4], 'updated_at', ARGV[5])\n"
    "redis.call('EXPIRE', KEYS[1], ttl)\n"
    "return seq"
)


@runtime_checkable
class RedisEvalClient(Protocol):
    """支持 `eval` 命令的 Redis 客户端窄协议。"""

    def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any: ...


@runtime_checkable
class RedisScriptLoadClient(Protocol):
    """支持 `script_load` + `evalsha` 的 Redis 客户端窄协议。"""

    def script_load(self, script: str) -> Any: ...

    def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any: ...


@runtime_checkable
class RedisRegisterScriptClient(Protocol):
    """支持 `register_script` 能力的真实 redis-py 兼容窄协议。"""

    def register_script(self, script: str) -> Any: ...


@runtime_checkable
class RedisHGetClient(Protocol):
    """支持 `hget` 命令的 Redis 客户端窄协议。"""

    def hget(self, name: str, key: str) -> Any: ...


@runtime_checkable
class RedisHGetAllClient(Protocol):
    """支持 `hgetall` 命令的 Redis 客户端窄协议。"""

    def hgetall(self, name: str) -> Any: ...


@runtime_checkable
class RedisPipelineClient(Protocol):
    """支持 `pipeline` 批处理的 Redis 客户端窄协议。"""

    def pipeline(self, transaction: bool = ...) -> Any: ...


@runtime_checkable
class RedisXReadClient(Protocol):
    """支持 `xread` 阻塞读流的 Redis 客户端窄协议。"""

    def xread(self, streams: dict[str, Any], count: int | None = ..., block: int | None = ...) -> Any: ...


@runtime_checkable
class RedisPublishClient(Protocol):
    """支持 `publish` Pub/Sub 发布的 Redis 客户端窄协议。"""

    def publish(self, channel: str, message: str) -> Any: ...


@runtime_checkable
class RedisPubSubClient(Protocol):
    """支持 `pubsub` 订阅对象的 Redis 客户端窄协议。"""

    def pubsub(self) -> Any: ...


@runtime_checkable
class RedisGetDelClient(Protocol):
    """支持 Redis 6.2+ `getdel` 原子命令的客户端窄协议。"""

    def getdel(self, name: str) -> Any: ...


@runtime_checkable
class RedisAsyncCloseClient(Protocol):
    """支持异步 `aclose()` 释放连接的客户端/PubSub 窄协议。"""

    async def aclose(self) -> Any: ...


@runtime_checkable
class RedisSyncCloseClient(Protocol):
    """支持 `close()` 释放连接的客户端/PubSub 窄协议。"""

    def close(self) -> Any: ...


@runtime_checkable
class RedisXAddClient(Protocol):
    """支持 `xadd` 写入 Stream 的 Redis 客户端窄协议。"""

    def xadd(self, name: str, fields: dict[str, Any], **kwargs: Any) -> Any: ...


def decode_redis_text(val: Any) -> str:
    """将 Redis 返回的 bytes/bytearray 安全解码为 UTF-8 字符串。"""
    if isinstance(val, (bytes, bytearray)):
        return bytes(val).decode("utf-8")
    return str(val)


def is_noscript_error(exc: BaseException) -> bool:
    """追溯异常及其 `__cause__`/`__context__` 链判断是否为 Redis `NOSCRIPT` 脚本失效错误。"""
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if "NOSCRIPT" in str(cur).upper():
            return True
        cur = cur.__cause__ if cur.__cause__ is not None else cur.__context__
    return False


def _is_script_command_disabled_error(exc: BaseException) -> bool:
    """追溯异常链判断是否为禁用 `SCRIPT` / `EVALSHA` 的受限错误（如 unknown command / NOPERM）。"""
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        msg = str(cur).upper()
        if "UNKNOWN COMMAND" in msg or "NOPERM" in msg:
            return True
        cur = cur.__cause__ if cur.__cause__ is not None else cur.__context__
    return False


async def maybe_await(val: Any) -> Any:
    """兼容异步与同步返回值（常用于自定义测试 FakeRedis）。"""
    if inspect.isawaitable(val):
        return await val
    return val


async def close_redis_resource(resource: Any) -> None:
    """按 `aclose` -> `close` 窄协议安全关闭 Redis 客户端或 PubSub 资源。"""
    if resource is None:
        return
    if isinstance(resource, RedisAsyncCloseClient):
        await resource.aclose()
        return
    if isinstance(resource, RedisSyncCloseClient):
        await maybe_await(resource.close())


class WeakClientCache:
    """优先使用 WeakKeyDictionary、对不可弱引客户端退回有界 OrderedDict 的防碰撞缓存。"""

    def __init__(self, *, maxlen: int = 256) -> None:
        self._maxlen = max(1, int(maxlen))
        self._weak: weakref.WeakKeyDictionary[Any, Any] = weakref.WeakKeyDictionary()
        self._fallback: OrderedDict[int, Any] = OrderedDict()

    def get(self, client: Any) -> Any:
        try:
            return self._weak.get(client)
        except TypeError:
            key = id(client)
            val = self._fallback.get(key)
            if val is not None:
                self._fallback.move_to_end(key)
            return val

    def set(self, client: Any, value: Any) -> None:
        try:
            self._weak[client] = value
        except TypeError:
            key = id(client)
            self._fallback[key] = value
            self._fallback.move_to_end(key)
            while len(self._fallback) > self._maxlen:
                self._fallback.popitem(last=False)


# 缓存 client -> {script_digest: loaded_sha}；优先 WeakKeyDictionary，不支持弱引用对象走有界 LRU 兜底
_WEAK_SCRIPT_SHA_CACHE: weakref.WeakKeyDictionary[Any, dict[str, str]] = weakref.WeakKeyDictionary()
_FALLBACK_SCRIPT_SHA_CACHE: OrderedDict[tuple[int, str], str] = OrderedDict()
_FALLBACK_CACHE_MAXLEN = 256
# 缓存禁用 SCRIPT / EVALSHA 的客户端跳过标记（WeakKey 防 id 碰撞与重复报错）
_SCRIPT_LOAD_DISABLED_CACHE = WeakClientCache(maxlen=_FALLBACK_CACHE_MAXLEN)


def _get_cached_sha(client: Any, digest: str) -> str | None:
    try:
        bucket = _WEAK_SCRIPT_SHA_CACHE.get(client)
        return bucket.get(digest) if bucket is not None else None
    except TypeError:
        key = (id(client), digest)
        sha = _FALLBACK_SCRIPT_SHA_CACHE.get(key)
        if sha is not None:
            _FALLBACK_SCRIPT_SHA_CACHE.move_to_end(key)
        return sha


def _set_cached_sha(client: Any, digest: str, sha: str) -> None:
    try:
        bucket = _WEAK_SCRIPT_SHA_CACHE.get(client)
        if bucket is None:
            bucket = {}
            _WEAK_SCRIPT_SHA_CACHE[client] = bucket
        bucket[digest] = sha
    except TypeError:
        key = (id(client), digest)
        _FALLBACK_SCRIPT_SHA_CACHE[key] = sha
        _FALLBACK_SCRIPT_SHA_CACHE.move_to_end(key)
        while len(_FALLBACK_SCRIPT_SHA_CACHE) > _FALLBACK_CACHE_MAXLEN:
            _FALLBACK_SCRIPT_SHA_CACHE.popitem(last=False)


def _drop_cached_sha(client: Any, digest: str) -> None:
    try:
        bucket = _WEAK_SCRIPT_SHA_CACHE.get(client)
        if bucket is not None:
            bucket.pop(digest, None)
    except TypeError:
        _FALLBACK_SCRIPT_SHA_CACHE.pop((id(client), digest), None)


async def eval_lua_cached(
    client: Any,
    script: str,
    numkeys: int,
    *keys_and_args: Any,
) -> Any:
    """优先使用 `EVALSHA` + `NOSCRIPT` 自动 `SCRIPT LOAD` 执行 Lua；无脚本命令时退回 `EVAL`。"""
    digest = hashlib.sha1(script.encode("utf-8")).hexdigest()
    if isinstance(client, RedisScriptLoadClient) and not _SCRIPT_LOAD_DISABLED_CACHE.get(client):
        sha = _get_cached_sha(client, digest)
        if sha is None:
            try:
                loaded = await maybe_await(client.script_load(script))
                sha = decode_redis_text(loaded)
                _set_cached_sha(client, digest, sha)
            except (AttributeError, NotImplementedError):
                _SCRIPT_LOAD_DISABLED_CACHE.set(client, True)
                sha = None
            except Exception as exc:
                if _is_script_command_disabled_error(exc):
                    _SCRIPT_LOAD_DISABLED_CACHE.set(client, True)
                    sha = None
                else:
                    raise
        if sha is not None:
            try:
                return await maybe_await(client.evalsha(sha, numkeys, *keys_and_args))
            except Exception as exc:
                if is_noscript_error(exc):
                    _drop_cached_sha(client, digest)
                    try:
                        loaded = await maybe_await(client.script_load(script))
                        new_sha = decode_redis_text(loaded)
                        _set_cached_sha(client, digest, new_sha)
                        return await maybe_await(client.evalsha(new_sha, numkeys, *keys_and_args))
                    except (AttributeError, NotImplementedError):
                        _SCRIPT_LOAD_DISABLED_CACHE.set(client, True)
                    except Exception as reload_exc:
                        if _is_script_command_disabled_error(reload_exc):
                            _SCRIPT_LOAD_DISABLED_CACHE.set(client, True)
                        else:
                            raise
                elif isinstance(exc, (AttributeError, NotImplementedError)) or _is_script_command_disabled_error(exc):
                    _SCRIPT_LOAD_DISABLED_CACHE.set(client, True)
                else:
                    raise
    if isinstance(client, RedisEvalClient):
        return await maybe_await(client.eval(script, numkeys, *keys_and_args))
    raise NotImplementedError("Redis 客户端既未实现 evalsha/script_load 也未实现 eval")


__all__ = [
    "LUA_CLAIM_EXPLICIT_RUN_META",
    "LUA_CLEAR_ACTIVE_RUN",
    "LUA_GETDEL",
    "LUA_PUBLISH_EVENT",
    "LUA_RENEW_ACTIVE_RUN",
    "RedisAsyncCloseClient",
    "RedisEvalClient",
    "RedisGetDelClient",
    "RedisHGetAllClient",
    "RedisHGetClient",
    "RedisPipelineClient",
    "RedisPubSubClient",
    "RedisPublishClient",
    "RedisRegisterScriptClient",
    "RedisScriptLoadClient",
    "RedisSyncCloseClient",
    "RedisXAddClient",
    "RedisXReadClient",
    "WeakClientCache",
    "close_redis_resource",
    "decode_redis_text",
    "eval_lua_cached",
    "is_noscript_error",
    "maybe_await",
]
