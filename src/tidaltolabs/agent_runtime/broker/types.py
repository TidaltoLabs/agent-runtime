"""SSE 流经纪人共享类型、协议端口与带背压保护的心跳包装器。"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from typing import Any, Literal, Protocol, TypeVar, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel
from tidaltolabs.agent_protocol import SseEventFrame

RunStatus = Literal["running", "completed", "failed", "cancelled", "interrupted"]

TERMINAL_EVENTS = frozenset({"done", "error"})
SSE_SENTINEL = object()

_IterItemT = TypeVar("_IterItemT")


def utc_now() -> datetime:
    """返回当前 UTC 感知时间戳。"""
    return datetime.now(timezone.utc)


@runtime_checkable
class AsyncClosable(Protocol):
    """具备异步关闭方法 `aclose()` 的轻量结构协议。"""

    async def aclose(self) -> Any: ...


@contextlib.asynccontextmanager
async def closing_async_iter(it: AsyncIterator[_IterItemT]) -> AsyncIterator[AsyncIterator[_IterItemT]]:
    """确保异步迭代器在提前退出或取消时确定性调用 `aclose()`。"""
    try:
        yield it
    finally:
        if isinstance(it, AsyncClosable):
            await it.aclose()


async def frames_to_sse_with_heartbeat(
    frames: AsyncIterator[SseEventFrame],
    *,
    heartbeat_interval_seconds: float | None,
    max_queue_size: int = 256,
) -> AsyncIterator[str]:
    """将异步事件帧迭代器包装为带空闲 `: ping` 心跳与有界队列背压的 SSE 文本流。"""
    if isinstance(max_queue_size, bool) or not isinstance(max_queue_size, int) or max_queue_size < 1:
        raise ValueError(f"max_queue_size 必须为 >= 1 的整数: {max_queue_size!r}")

    if heartbeat_interval_seconds is None or heartbeat_interval_seconds <= 0:
        async with closing_async_iter(frames) as closed_frames:
            async for frame in closed_frames:
                yield frame.to_sse()
        return

    queue: asyncio.Queue[object] = asyncio.Queue(maxsize=max_queue_size)

    async def _pump() -> None:
        try:
            async with closing_async_iter(frames) as closed_frames:
                async for frame in closed_frames:
                    await queue.put(frame)
            await queue.put(SSE_SENTINEL)
        except asyncio.CancelledError:
            # 严禁在取消路径中向可能已满的队列 put，防止消费者退出时产生死锁
            raise
        except Exception as exc:
            await queue.put(exc)

    pump_task = asyncio.create_task(_pump())
    try:
        while True:
            try:
                item = await asyncio.wait_for(queue.get(), timeout=heartbeat_interval_seconds)
            except asyncio.TimeoutError:
                yield ": ping\n\n"
                continue
            if item is SSE_SENTINEL:
                break
            if isinstance(item, BaseException):
                raise item
            assert isinstance(item, SseEventFrame)
            yield item.to_sse()
    finally:
        if not pump_task.done():
            pump_task.cancel()
        with contextlib.suppress(BaseException):
            await pump_task


class RunMeta(BaseModel):
    """单次后台流式运行元信息。"""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    run_id: str
    conversation_uid: str
    user_id: str
    status: RunStatus = "running"
    last_seq: int = 0
    error_message: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


RunnerFactory = Callable[[str], AsyncIterator[SseEventFrame]]


class RunStreamBroker(Protocol):
    """SSE 断点续流、会话防重入锁与后台运行生命周期托管端口。"""

    async def start_run(
        self,
        *,
        conversation_uid: str,
        user_id: str | int,
        runner_factory: RunnerFactory,
        run_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> str: ...

    async def publish(self, run_id: str, frame: SseEventFrame) -> int: ...

    def subscribe(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]: ...

    def subscribe_frames(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]: ...

    def subscribe_sse(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        heartbeat_interval_seconds: float | None = 15.0,
    ) -> AsyncIterator[str]: ...

    async def cancel_run(self, run_id: str, *, user_id: str | int | None = None) -> bool: ...

    async def is_cancelled(self, run_id: str) -> bool: ...

    async def get_meta(self, run_id: str) -> RunMeta | None: ...

    async def get_active_run_id(self, conversation_uid: str) -> str | None: ...

    async def shutdown(self, *, grace_seconds: float = 5.0) -> None: ...


__all__ = [
    "AsyncClosable",
    "RunMeta",
    "RunStatus",
    "RunStreamBroker",
    "RunnerFactory",
    "SSE_SENTINEL",
    "TERMINAL_EVENTS",
    "closing_async_iter",
    "frames_to_sse_with_heartbeat",
    "utc_now",
]
