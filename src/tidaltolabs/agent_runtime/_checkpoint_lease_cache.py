"""带 `RLock`、有界 LRU 与 `lease_count` 租约计数的无锁热切缓存池。

严守零 `getattr` 静态架构门禁，内部由 `checkpoint_stores` 重导出。
"""

from __future__ import annotations

import contextlib
import threading
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from typing import Generic, TypeVar

_ValueT = TypeVar("_ValueT")


@dataclass(slots=True)
class _LeaseEntry(Generic[_ValueT]):
    """租约缓存内部条目：记录值、活跃租约计数与是否已退役。"""

    key: str
    value: _ValueT
    lease_count: int = 0
    retired: bool = False


class CheckpointLeaseCache(Generic[_ValueT]):
    """带 `RLock`、有界 LRU 与 `lease_count` 租约计数的无锁热切缓存池。

    语义保证：
    1. 每次 `acquire` 递增对应条目的 `lease_count`，在途任务持有期间即使发生热切或 LRU 淘汰，
       该条目仅被移入退役集合（`retired=True`），不会被破坏或丢弃；
    2. `release` 在 `try/finally` 内严格成对归还（含 `asyncio.CancelledError`），
       退役条目在最后一个租约归还（`lease_count == 0`）时立即释放引用，零内存泄漏。
    """

    def __init__(self, *, max_entries: int = 128) -> None:
        if isinstance(max_entries, bool) or not isinstance(max_entries, int) or max_entries < 1:
            raise ValueError(f"max_entries 必须为 >= 1 的整数: {max_entries!r}")
        self._max_entries = max_entries
        self._lock = threading.RLock()
        self._entries: OrderedDict[str, _LeaseEntry[_ValueT]] = OrderedDict()
        self._retired: dict[int, _LeaseEntry[_ValueT]] = {}

    @property
    def max_entries(self) -> int:
        return self._max_entries

    @property
    def size(self) -> int:
        """当前活跃槽位（未退役）条目数。"""
        with self._lock:
            return len(self._entries)

    @property
    def retired_count(self) -> int:
        """当前已被热切/淘汰但仍被在途任务租约钉住的退役条目数。"""
        with self._lock:
            return len(self._retired)

    @property
    def total_leases(self) -> int:
        """当前所有活跃与退役条目的活跃租约总数。"""
        with self._lock:
            active_total = sum(e.lease_count for e in self._entries.values())
            retired_total = sum(e.lease_count for e in self._retired.values())
            return active_total + retired_total

    def active_leases(self, key: str) -> int:
        """查询指定键（含退役在途实例）的当前租约计数。"""
        with self._lock:
            total = 0
            cur = self._entries.get(key)
            if cur is not None:
                total += cur.lease_count
            for entry in self._retired.values():
                if entry.key == key:
                    total += entry.lease_count
            return total

    def _retire_entry_locked(self, entry: _LeaseEntry[_ValueT]) -> None:
        if entry.retired:
            return
        entry.retired = True
        if entry.lease_count > 0:
            self._retired[id(entry)] = entry

    def _evict_lru_locked(self) -> None:
        """按 LRU 淘汰多余条目：优先淘汰无租约空闲项，极端全忙时退役最旧项等待归还释放。"""
        while len(self._entries) > self._max_entries:
            evicted_key: str | None = None
            for k, entry in self._entries.items():
                if entry.lease_count == 0:
                    evicted_key = k
                    break
            if evicted_key is not None:
                entry = self._entries.pop(evicted_key)
                entry.retired = True
            else:
                _, oldest = self._entries.popitem(last=False)
                self._retire_entry_locked(oldest)

    def put_or_replace(self, key: str, value: _ValueT) -> None:
        """原子热切/写入条目；若旧条目仍在途被租用则平滑退役而非原地修改。"""
        with self._lock:
            old = self._entries.pop(key, None)
            if old is not None:
                self._retire_entry_locked(old)
            self._entries[key] = _LeaseEntry(key=key, value=value, lease_count=0)
            self._entries.move_to_end(key)
            self._evict_lru_locked()

    def put_if_changed(self, key: str, value: _ValueT, *, equals: Callable[[_ValueT, _ValueT], bool]) -> None:
        """仅在键缺失或内容发生变化时热切替换，避免并发同版本请求无谓退役旧槽位。"""
        with self._lock:
            cur = self._entries.get(key)
            if cur is not None and equals(cur.value, value):
                self._entries.move_to_end(key)
                return
            if cur is not None:
                self._entries.pop(key)
                self._retire_entry_locked(cur)
            self._entries[key] = _LeaseEntry(key=key, value=value, lease_count=0)
            self._entries.move_to_end(key)
            self._evict_lru_locked()

    def invalidate(self, key: str) -> bool:
        """失效指定键（在途租约仍持有原实例直至归还）。"""
        with self._lock:
            old = self._entries.pop(key, None)
            if old is None:
                return False
            self._retire_entry_locked(old)
            return True

    def peek(self, key: str) -> _ValueT | None:
        """非阻塞读取活跃槽位当前值（不递增租约计数，命中时刷新 LRU）。"""
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            self._entries.move_to_end(key)
            return entry.value

    def acquire_handle(self, key: str, factory: Callable[[], _ValueT] | None = None) -> _LeaseEntry[_ValueT]:
        """获取指定键的租约句柄（调用方必须在 `try/finally` 中配对调用 `release_handle`）。"""
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                self._entries.move_to_end(key)
                entry.lease_count += 1
                return entry
            if factory is None:
                raise KeyError(f"缓存中不存在键且未提供 factory: {key!r}")
        new_value = factory()
        with self._lock:
            existing = self._entries.get(key)
            if existing is not None:
                self._entries.move_to_end(key)
                existing.lease_count += 1
                return existing
            entry = _LeaseEntry(key=key, value=new_value, lease_count=1)
            self._entries[key] = entry
            self._entries.move_to_end(key)
            self._evict_lru_locked()
            return entry

    def release_handle(self, handle: _LeaseEntry[_ValueT]) -> None:
        """归还租约句柄；若条目已退役且计数归零则立即回收。"""
        with self._lock:
            if handle.lease_count <= 0:
                return
            handle.lease_count -= 1
            if handle.retired and handle.lease_count == 0:
                self._retired.pop(id(handle), None)

    @contextlib.contextmanager
    def lease(self, key: str, factory: Callable[[], _ValueT] | None = None) -> Iterator[_ValueT]:
        """同步上下文管理器：异常与取消安全地借用并归还条目租约。"""
        handle = self.acquire_handle(key, factory=factory)
        try:
            yield handle.value
        finally:
            self.release_handle(handle)

    @contextlib.asynccontextmanager
    async def async_lease(self, key: str, factory: Callable[[], _ValueT] | None = None) -> AsyncIterator[_ValueT]:
        """异步上下文管理器：在 `CancelledError` / 异常路径严格归还租约。"""
        handle = self.acquire_handle(key, factory=factory)
        try:
            yield handle.value
        finally:
            self.release_handle(handle)


__all__ = ["CheckpointLeaseCache", "_LeaseEntry"]
