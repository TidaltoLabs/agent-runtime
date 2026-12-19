"""分布式多轮 HITL 草案存储端口与实现（InMemory & Redis 5-ARGV Lua）。"""

from __future__ import annotations

import asyncio
import copy
import inspect
import json
import logging
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

from tidaltolabs.agent_core import CoreError

from tidaltolabs.agent_runtime.broker.redis_lua import (
    RedisEvalClient,
    RedisScriptLoadClient,
    decode_redis_text,
    eval_lua_cached,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class HitlDraft:
    """挂起等待用户多轮确认/修订的重量级任务草案（严格隔离公开表单字段与受保护内部参数）。"""

    draft_id: str
    task_kind: str
    tool_name: str
    user_id: str
    conversation_uid: str
    mode: str = "default"
    round_num: int = 1
    max_revisions: int = 3
    title: str = ""
    public_args: dict[str, Any] = field(default_factory=dict)
    protected_payload: dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)
    expires_at: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)


class HitlDraftStore(Protocol):
    """多轮 HITL 草案持久化端口协议（下游宿主可替换为 Redis / DB 实现以支持多副本部署）。"""

    async def save(self, draft: HitlDraft, *, ttl_seconds: int = 1800) -> HitlDraft:
        """保存草案并设置过期时间。"""
        ...

    async def get(self, draft_id: str) -> HitlDraft | None:
        """只读探查未过期草案（用于区分草案归属 task_kind，不消费）。"""
        ...

    async def consume(
        self,
        draft_id: str,
        *,
        user_id: str | int,
        conversation_uid: str | None = None,
        mode: str | None = None,
    ) -> HitlDraft | None:
        """原子一次性 CAS 消费草案：严格校验 TTL、属主、会话与模式，不匹配或已消费返回 None。"""
        ...

    async def delete(self, draft_id: str) -> bool:
        """主动删除指定草案。"""
        ...


class InMemoryHitlDraftStore:
    """零外部依赖的进程内多轮 HITL 草案存储（单调时钟 TTL + LRU 淘汰 + 原子 CAS 消费）。"""

    def __init__(
        self,
        *,
        max_entries: int = 2000,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._max_entries = max(1, int(max_entries))
        self._clock = clock or time.monotonic
        self._lock = asyncio.Lock()
        self._entries: OrderedDict[str, tuple[HitlDraft, float]] = OrderedDict()

    def _prune_expired(self, now: float) -> None:
        expired = [k for k, (_, exp) in self._entries.items() if now >= exp]
        for k in expired:
            self._entries.pop(k, None)

    async def save(self, draft: HitlDraft, *, ttl_seconds: int = 1800) -> HitlDraft:
        eff_ttl = max(1, int(ttl_seconds))
        now_mono = self._clock()
        now_wall = time.time()
        stored = HitlDraft(
            draft_id=draft.draft_id,
            task_kind=draft.task_kind,
            tool_name=draft.tool_name,
            user_id=str(draft.user_id),
            conversation_uid=str(draft.conversation_uid or ""),
            mode=str(draft.mode or "default"),
            round_num=max(1, int(draft.round_num)),
            max_revisions=max(0, int(draft.max_revisions)),
            title=str(draft.title or ""),
            public_args=copy.deepcopy(draft.public_args),
            protected_payload=copy.deepcopy(draft.protected_payload),
            created_at=draft.created_at or now_wall,
            expires_at=now_wall + eff_ttl,
            metadata=copy.deepcopy(draft.metadata),
        )
        async with self._lock:
            self._prune_expired(now_mono)
            self._entries[stored.draft_id] = (stored, now_mono + eff_ttl)
            self._entries.move_to_end(stored.draft_id)
            while len(self._entries) > self._max_entries:
                self._entries.popitem(last=False)
        return self._clone_draft(stored)

    @staticmethod
    def _clone_draft(draft: HitlDraft) -> HitlDraft:
        """返回草案深拷贝隔离副本，避免调用方修改嵌套字典/列表污染进程内缓存。"""
        return HitlDraft(
            draft_id=draft.draft_id,
            task_kind=draft.task_kind,
            tool_name=draft.tool_name,
            user_id=draft.user_id,
            conversation_uid=draft.conversation_uid,
            mode=draft.mode,
            round_num=draft.round_num,
            max_revisions=draft.max_revisions,
            title=draft.title,
            public_args=copy.deepcopy(draft.public_args),
            protected_payload=copy.deepcopy(draft.protected_payload),
            created_at=draft.created_at,
            expires_at=draft.expires_at,
            metadata=copy.deepcopy(draft.metadata),
        )

    async def get(self, draft_id: str) -> HitlDraft | None:
        now_mono = self._clock()
        async with self._lock:
            entry = self._entries.get(draft_id)
            if entry is None:
                return None
            draft, exp = entry
            if now_mono >= exp:
                self._entries.pop(draft_id, None)
                return None
            self._entries.move_to_end(draft_id)
            return self._clone_draft(draft)

    async def consume(
        self,
        draft_id: str,
        *,
        user_id: str | int,
        conversation_uid: str | None = None,
        mode: str | None = None,
    ) -> HitlDraft | None:
        """原子一次性 CAS 消费草案：严格校验 TTL、属主、会话与模式，任何空值或跨边界访问一律拒绝。"""
        now_mono = self._clock()
        async with self._lock:
            entry = self._entries.get(draft_id)
            if entry is None:
                return None
            draft, exp = entry
            if now_mono >= exp:
                self._entries.pop(draft_id, None)
                return None
            if str(draft.user_id) != str(user_id):
                return None
            if draft.conversation_uid != str(conversation_uid or ""):
                return None
            if mode is not None:
                if draft.mode != str(mode):
                    return None
            elif draft.mode and draft.mode != "default":
                return None
            self._entries.pop(draft_id, None)
            return self._clone_draft(draft)

    async def delete(self, draft_id: str) -> bool:
        async with self._lock:
            return self._entries.pop(draft_id, None) is not None


_REDIS_CONSUME_LUA = """
local raw = redis.call('GET', KEYS[1])
if not raw then
  return {'ERR', 'NOT_FOUND'}
end
local ok, doc = pcall(cjson.decode, raw)
if not ok or type(doc) ~= 'table' then
  redis.call('DEL', KEYS[1])
  return {'ERR', 'CORRUPT'}
end
local exp_at = tonumber(doc['expires_at'] or 0)
local now_wall = tonumber(ARGV[5]) or 0
if exp_at and exp_at > 0 and now_wall >= exp_at then
  redis.call('DEL', KEYS[1])
  return {'ERR', 'EXPIRED'}
end
if tostring(doc['user_id'] or '') ~= ARGV[1] then
  return {'ERR', 'MISMATCH'}
end
if tostring(doc['conversation_uid'] or '') ~= ARGV[2] then
  return {'ERR', 'MISMATCH'}
end
local dmode = tostring(doc['mode'] or 'default')
if ARGV[3] == '1' then
  if dmode ~= ARGV[4] then
    return {'ERR', 'MISMATCH'}
  end
else
  if dmode ~= '' and dmode ~= 'default' then
    return {'ERR', 'MISMATCH'}
  end
end
redis.call('DEL', KEYS[1])
return {'OK', raw}
"""


def _validate_draft_id(draft_id: str) -> str:
    """校验 draft_id 安全性，严禁 `{`/`}`/空白/控制字符，防止 Redis Cluster hash-tag 逃逸或 key 错配。"""
    if not isinstance(draft_id, str) or not draft_id:
        raise ValueError("非法的 HITL draft_id：不能为空")
    for ch in draft_id:
        code = ord(ch)
        if ch in "{}" or code <= 0x20 or code == 0x7F:
            raise ValueError(f"非法的 HITL draft_id（禁止包含空白、控制字符或大括号）: {draft_id!r}")
    return draft_id


def _decode_redis_text(val: Any) -> str:
    return decode_redis_text(val)


def _serialize_draft(draft: HitlDraft) -> str:
    return json.dumps(
        {
            "draft_id": draft.draft_id,
            "task_kind": draft.task_kind,
            "tool_name": draft.tool_name,
            "user_id": str(draft.user_id),
            "conversation_uid": str(draft.conversation_uid or ""),
            "mode": str(draft.mode or "default"),
            "round_num": max(1, int(draft.round_num)),
            "max_revisions": max(0, int(draft.max_revisions)),
            "title": str(draft.title or ""),
            "public_args": draft.public_args,
            "protected_payload": draft.protected_payload,
            "created_at": float(draft.created_at),
            "expires_at": float(draft.expires_at),
            "metadata": draft.metadata,
        },
        ensure_ascii=False,
    )


def _deserialize_draft(raw: Any) -> HitlDraft:
    doc = json.loads(_decode_redis_text(raw))
    if not isinstance(doc, Mapping):
        raise ValueError("Redis HITL 草案载荷非 JSON 对象")
    raw_max_revisions = doc.get("max_revisions")
    return HitlDraft(
        draft_id=str(doc["draft_id"]),
        task_kind=str(doc["task_kind"]),
        tool_name=str(doc["tool_name"]),
        user_id=str(doc["user_id"]),
        conversation_uid=str(doc.get("conversation_uid") or ""),
        mode=str(doc.get("mode") or "default"),
        round_num=max(1, int(doc.get("round_num") or 1)),
        max_revisions=max(0, int(raw_max_revisions)) if raw_max_revisions is not None else 3,
        title=str(doc.get("title") or ""),
        public_args=dict(doc.get("public_args") or {}),
        protected_payload=dict(doc.get("protected_payload") or {}),
        created_at=float(doc.get("created_at") or 0.0),
        expires_at=float(doc.get("expires_at") or 0.0),
        metadata=dict(doc.get("metadata") or {}),
    )


class RedisHitlDraftStore:
    """基于 Redis Cluster hash-tag 与 5-ARGV Lua 原子脚本的多副本 HITL 草案存储（满足 C43 / D16）。"""

    def __init__(
        self,
        redis_client: Any = None,
        *,
        redis_provider: Callable[[], Any] | None = None,
        key_prefix: str = "hitl:draft:",
        use_hash_tag: bool = True,
        fail_open: bool = False,
        fallback_store: HitlDraftStore | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._redis_client = redis_client
        self._redis_provider = redis_provider
        self._key_prefix = str(key_prefix or "hitl:draft:")
        self._use_hash_tag = bool(use_hash_tag)
        self._fail_open = bool(fail_open)
        self._fallback_store: HitlDraftStore | None = (
            fallback_store if fallback_store is not None else (InMemoryHitlDraftStore() if self._fail_open else None)
        )
        self._clock = clock or time.time

    def _build_key(self, draft_id: str) -> str:
        safe_id = _validate_draft_id(draft_id)
        return f"{self._key_prefix}{{{safe_id}}}" if self._use_hash_tag else f"{self._key_prefix}{safe_id}"

    async def _resolve_client(self) -> Any:
        if self._redis_client is not None:
            return self._redis_client
        if self._redis_provider is not None:
            client = self._redis_provider()
            if inspect.isawaitable(client):
                client = await client
            return client
        return None

    def _handle_unavailable(self, op_name: str, exc: Exception | None = None) -> HitlDraftStore:
        if self._fail_open and self._fallback_store is not None:
            logger.warning("[agent_runtime.hitl] Redis 存储不可用（%s），fail_open=True 降级至本地兜底存储", op_name)
            return self._fallback_store
        raise CoreError(
            "HITL_DRAFT_STORE_UNAVAILABLE",
            f"分布式 HITL 草案存储不可用（{op_name}），已按 Fail-Closed 策略拒绝操作。",
            status_code=503,
        ) from exc

    async def save(self, draft: HitlDraft, *, ttl_seconds: int = 1800) -> HitlDraft:
        key = self._build_key(draft.draft_id)
        eff_ttl = max(1, int(ttl_seconds))
        now_wall = float(self._clock())
        stored = HitlDraft(
            draft_id=draft.draft_id,
            task_kind=draft.task_kind,
            tool_name=draft.tool_name,
            user_id=str(draft.user_id),
            conversation_uid=str(draft.conversation_uid or ""),
            mode=str(draft.mode or "default"),
            round_num=max(1, int(draft.round_num)),
            max_revisions=max(0, int(draft.max_revisions)),
            title=str(draft.title or ""),
            public_args=copy.deepcopy(draft.public_args),
            protected_payload=copy.deepcopy(draft.protected_payload),
            created_at=draft.created_at or now_wall,
            expires_at=now_wall + eff_ttl,
            metadata=copy.deepcopy(draft.metadata),
        )
        rds = await self._resolve_client()
        if rds is None:
            return await self._handle_unavailable("save").save(stored, ttl_seconds=eff_ttl)
        try:
            await rds.set(key, _serialize_draft(stored), ex=eff_ttl)
            return InMemoryHitlDraftStore._clone_draft(stored)
        except ValueError:
            raise
        except Exception as exc:
            return await self._handle_unavailable("save", exc).save(stored, ttl_seconds=eff_ttl)

    async def get(self, draft_id: str) -> HitlDraft | None:
        key = self._build_key(draft_id)
        rds = await self._resolve_client()
        if rds is None:
            return await self._handle_unavailable("get").get(draft_id)
        try:
            raw = await rds.get(key)
            if raw is None:
                return None
            try:
                draft = _deserialize_draft(raw)
            except (ValueError, KeyError, TypeError):
                await rds.delete(key)
                return None
            if draft.expires_at > 0 and float(self._clock()) >= draft.expires_at:
                await rds.delete(key)
                return None
            return InMemoryHitlDraftStore._clone_draft(draft)
        except Exception as exc:
            return await self._handle_unavailable("get", exc).get(draft_id)

    async def _consume_without_lua(
        self,
        rds: Any,
        key: str,
        *,
        user_id: str | int,
        conversation_uid: str | None,
        mode: str | None,
    ) -> HitlDraft | None:
        raw = await rds.get(key)
        if raw is None:
            return None
        try:
            draft = _deserialize_draft(raw)
        except (ValueError, KeyError, TypeError):
            await rds.delete(key)
            return None
        if draft.expires_at > 0 and float(self._clock()) >= draft.expires_at:
            await rds.delete(key)
            return None
        if str(draft.user_id) != str(user_id):
            return None
        if draft.conversation_uid != str(conversation_uid or ""):
            return None
        if mode is not None:
            if draft.mode != str(mode):
                return None
        elif draft.mode and draft.mode != "default":
            return None
        deleted = await rds.delete(key)
        if int(deleted or 0) == 0:
            return None
        return InMemoryHitlDraftStore._clone_draft(draft)

    async def consume(
        self,
        draft_id: str,
        *,
        user_id: str | int,
        conversation_uid: str | None = None,
        mode: str | None = None,
    ) -> HitlDraft | None:
        """基于 5-ARGV Lua 原子脚本一次性 CAS 消费草案：错属主不删键、过期立即删键。"""
        key = self._build_key(draft_id)
        rds = await self._resolve_client()
        if rds is None:
            return await self._handle_unavailable("consume").consume(
                draft_id,
                user_id=user_id,
                conversation_uid=conversation_uid,
                mode=mode,
            )
        exp_uid = str(user_id)
        exp_conv = str(conversation_uid or "")
        mode_specified = "1" if mode is not None else "0"
        exp_mode = str(mode) if mode is not None else "default"
        now_wall = str(float(self._clock()))

        if isinstance(rds, (RedisScriptLoadClient, RedisEvalClient)):
            # 保留完整客户端引用供后续异常兜底调用 delete，避免联合类型收窄丢失 delete 签名
            rds_client: Any = rds
            try:
                res = await eval_lua_cached(
                    rds_client, _REDIS_CONSUME_LUA, 1, key, exp_uid, exp_conv, mode_specified, exp_mode, now_wall
                )
            except NotImplementedError:
                logger.warning("Redis 客户端不支持 Lua/EVALSHA（consume 降级为非原子回退）key=%s", key)
            except Exception as exc:
                msg_upper = str(exc).upper()
                if "NOPERM" in msg_upper or "UNKNOWN COMMAND" in msg_upper:
                    logger.warning(
                        "Redis 禁用或不支持脚本命令（%s），按策略降级处理 key=%s",
                        exc,
                        key,
                    )
                return await self._handle_unavailable("consume", exc).consume(
                    draft_id,
                    user_id=user_id,
                    conversation_uid=conversation_uid,
                    mode=mode,
                )
            else:
                if not isinstance(res, (list, tuple)) or len(res) < 2:
                    return None
                status = _decode_redis_text(res[0])
                if status != "OK":
                    return None
                try:
                    return InMemoryHitlDraftStore._clone_draft(_deserialize_draft(res[1]))
                except (ValueError, KeyError, TypeError):
                    await rds_client.delete(key)
                    return None
        try:
            return await self._consume_without_lua(
                rds,
                key,
                user_id=user_id,
                conversation_uid=conversation_uid,
                mode=mode,
            )
        except Exception as exc:
            return await self._handle_unavailable("consume", exc).consume(
                draft_id,
                user_id=user_id,
                conversation_uid=conversation_uid,
                mode=mode,
            )

    async def delete(self, draft_id: str) -> bool:
        key = self._build_key(draft_id)
        rds = await self._resolve_client()
        if rds is None:
            return await self._handle_unavailable("delete").delete(draft_id)
        try:
            deleted = await rds.delete(key)
            return bool(int(deleted or 0) > 0)
        except Exception as exc:
            return await self._handle_unavailable("delete", exc).delete(draft_id)


__all__ = [
    "HitlDraft",
    "HitlDraftStore",
    "InMemoryHitlDraftStore",
    "RedisHitlDraftStore",
]
