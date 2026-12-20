"""M40b / v1.2.0-rc.3 FastAPI 专项回归测试（P1-5 首帧超时后断连清理顺序）。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest

from tidaltolabs.agent_runtime_fastapi._helpers import open_sse_response


@pytest.mark.asyncio
async def test_first_chunk_timeout_then_disconnect_triggers_on_disconnect_without_runtime_error() -> None:
    """P1-5：首帧超时后断连必须先取消首帧任务再 aclose，触发 on_disconnect 且无 RuntimeError。"""
    closed = asyncio.Event()
    disconnected = asyncio.Event()
    started_anext = asyncio.Event()
    aclose_errors: list[BaseException] = []

    async def _slow_sse_gen() -> AsyncIterator[str]:
        started_anext.set()
        try:
            await asyncio.sleep(30.0)
            yield "event: done\ndata: {}\n\n"
        finally:
            closed.set()

    class _FakeCoord:
        async def get_run_meta(self, run_id: str) -> dict[str, Any]:
            return {"run_id": run_id, "status": "running"}

        def stream_sse(self, run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]:
            _ = (run_id, after_seq)
            return _slow_sse_gen()

    async def _on_disconnect() -> None:
        disconnected.set()

    resp = await open_sse_response(
        _FakeCoord(),  # type: ignore[arg-type]
        "run_slow_first",
        first_chunk_timeout_seconds=0.05,
        on_disconnect=_on_disconnect,
    )
    assert resp.status_code == 200
    await asyncio.wait_for(started_anext.wait(), timeout=1.0)

    body_iter = resp.body_iterator

    async def _consume() -> None:
        try:
            async for _chunk in body_iter:
                pass
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            aclose_errors.append(exc)
            raise

    consumer = asyncio.create_task(_consume())
    await asyncio.sleep(0.02)
    consumer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await consumer

    assert aclose_errors == [], f"不应出现 RuntimeError 或其他异常: {aclose_errors!r}"
    assert closed.is_set(), "底层异步生成器必须干净关闭"
    assert disconnected.is_set(), "断连后必须触发 on_disconnect()"
