"""FastAPI 路由适配层内部辅助函数：统一错误映射、无表端口校验、HITL 转换与防泄漏 SSE 流。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
from collections.abc import AsyncIterator
from typing import Any, Literal, Protocol, TypeVar, runtime_checkable

from fastapi import HTTPException
from fastapi.responses import StreamingResponse
from tidaltolabs.agent_core import CoreError, HitlResolution
from tidaltolabs.agent_protocol import (
    ErrorPayload,
    ProtocolValidationError,
    format_sse_frame,
)
from tidaltolabs.agent_runtime import (
    RunNotFoundError,
    RuntimeErrorBase,
    TurnLifecycleCoordinator,
)

from tidaltolabs.agent_runtime_fastapi.schemas import HitlResolutionBody

logger = logging.getLogger(__name__)

SSE_RESPONSE_HEADERS: dict[str, str] = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}


def http_error(status_code: int, code: str, message: str) -> HTTPException:
    """构造带标准错误码响应头与结构化 detail 的 HTTPException。"""
    return HTTPException(
        status_code=status_code,
        detail={"code": code, "message": message},
        headers={"X-Error-Code": code},
    )


def raise_http_for_domain_error(exc: Exception) -> HTTPException:
    """将领域异常统一映射为结构化 HTTPException（保持异常子类匹配顺序）。

    Args:
        exc: 路由执行过程中捕获的异常实例。

    Returns:
        结构化的 HTTPException 实例，供调用方 `raise ... from exc`。
    """
    if isinstance(exc, HTTPException):
        return exc
    if isinstance(exc, RuntimeErrorBase):
        return http_error(exc.status_code, exc.code, exc.message)
    if isinstance(exc, CoreError):
        err_code = str(exc.error_code or type(exc).__name__)
        return http_error(exc.status_code, err_code, str(exc))
    if isinstance(exc, ProtocolValidationError):
        return http_error(400, str(exc.error_code), str(exc))
    if isinstance(exc, PermissionError):
        return http_error(403, "FORBIDDEN", str(exc))
    if isinstance(exc, ValueError):
        # 仅记录服务端告警日志并向客户端返回脱敏文案，防止底层表名/列名泄漏
        logger.warning("请求参数校验失败（ValueError）: %s", exc)
        return http_error(400, "INVALID_REQUEST", "请求参数无效。")
    return http_error(500, "INTERNAL_ERROR", "服务端内部错误，请稍后重试。")


@contextlib.asynccontextmanager
async def domain_error_boundary() -> AsyncIterator[None]:
    """统一路由异常边界：原样透传 HTTPException，其余领域异常映射为标准 HTTP 错误。"""
    try:
        yield
    except HTTPException:
        raise
    except (RuntimeErrorBase, CoreError, ProtocolValidationError, PermissionError, ValueError) as exc:
        raise raise_http_for_domain_error(exc) from exc


def validate_stateless_history_port(history: Any) -> None:
    """无表模式启动期门禁：校验 history.get_recent_messages 支持 user_id 或 **kwargs。

    Args:
        history: `TurnLifecycleCoordinator.history` 实例。

    Raises:
        ValueError: 当 `get_recent_messages` 无法接收关键字参数 `user_id` 时立即拒绝启动。
    """
    try:
        get_recent_fn = history.get_recent_messages
    except AttributeError as exc:
        raise ValueError(
            "无表模式（未挂载 conversations）要求 coordinator.history 实现可调用的 `get_recent_messages` 方法。"
        ) from exc
    if not callable(get_recent_fn):
        raise ValueError(
            "无表模式（未挂载 conversations）要求 coordinator.history.get_recent_messages 为可调用对象。"
        )
    sig = inspect.signature(get_recent_fn)
    params = sig.parameters
    user_id_param = params.get("user_id")
    if user_id_param is not None and user_id_param.kind is not inspect.Parameter.POSITIONAL_ONLY:
        return
    if any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()):
        return
    raise ValueError(
        "无表模式（未挂载 conversations）要求 coordinator.history.get_recent_messages "
        "支持关键字参数 `user_id`（或 `**kwargs`），以执行跨用户会话属主校验。"
    )


def to_hitl_resolution(body: HitlResolutionBody | None) -> HitlResolution | None:
    """将请求载荷中的 HITL 回执转换为核心层 HitlResolution（严禁将 revise 默认为 approved=True）。"""
    if body is None:
        return None
    action: Literal["confirm", "revise", "cancel"] = (
        body.action
        if body.action is not None
        else ("cancel" if body.approved is False else "confirm")
    )
    approved = (action == "confirm") if body.approved is None else body.approved
    return HitlResolution(
        request_id=body.request_id,
        selected_option_id=body.selected_option_id or "",
        selected_option_ids=list(body.selected_option_ids),
        approved=approved,
        action=action,
        custom_input=body.custom_input,
        payload=dict(body.payload),
    )


def extract_sse_seq(chunk: str) -> int | None:
    """从 SSE 文本块中提取帧序号（优先解析 `id:` 行，其次回退解析 JSON `seq` 字段）。"""
    lines = chunk.splitlines()
    for line in lines:
        if line.startswith("id:"):
            raw_id = line[3:].strip()
            try:
                seq = int(raw_id)
            except ValueError:
                continue
            if seq >= 0:
                return seq
    data_lines: list[str] = []
    for line in lines:
        if line.startswith("data:"):
            value = line[5:]
            if value.startswith(" "):
                value = value[1:]
            data_lines.append(value)
    if not data_lines:
        return None
    raw_data = "\n".join(data_lines).strip()
    if not raw_data or raw_data == "[DONE]":
        return None
    try:
        parsed = json.loads(raw_data)
    except ValueError:
        return None
    if isinstance(parsed, dict):
        seq_val = parsed.get("seq")
        if isinstance(seq_val, int) and not isinstance(seq_val, bool) and seq_val >= 0:
            return seq_val
    return None


def build_sanitized_sse_error_frame(exc: Exception, *, seq: int) -> str:
    """将流内异常转换为脱敏的合法 SSE `event: error` 帧。"""
    safe_seq = max(1, seq)
    if isinstance(exc, RuntimeErrorBase):
        error_code = exc.code or "RUNTIME_ERROR"
        message = exc.message or "运行时处理失败。"
    elif isinstance(exc, CoreError):
        error_code = str(exc.error_code or type(exc).__name__)
        message = str(exc) or "核心策略拒绝或执行失败。"
    elif isinstance(exc, ProtocolValidationError):
        error_code = str(exc.error_code or "PROTOCOL_VALIDATION_ERROR")
        message = "协议帧校验失败。"
    else:
        # 对未预期内部异常严格脱敏，避免泄露 SQL、路径或堆栈细节
        error_code = "STREAM_INTERNAL_ERROR"
        message = "流式响应处理异常，请稍后重试。"
    payload = ErrorPayload(seq=safe_seq, error_code=error_code, message=message, retryable=False)
    return format_sse_frame("error", payload)


_T = TypeVar("_T")


@runtime_checkable
class _AsyncClosable(Protocol):
    """具备异步关闭方法 `aclose()` 的迭代器协议。"""

    async def aclose(self) -> Any: ...


@contextlib.asynccontextmanager
async def closing_async_iter(iterator: AsyncIterator[_T]) -> AsyncIterator[AsyncIterator[_T]]:
    """确保异步迭代器在正常结束、异常或断连时调用 `aclose()`（兼容 Python 3.10 mypy）。"""
    try:
        yield iterator
    finally:
        if isinstance(iterator, _AsyncClosable):
            await iterator.aclose()


def stream_sse_response(
    coord: TurnLifecycleCoordinator,
    run_id: str,
    *,
    after_seq: int = 0,
) -> StreamingResponse:
    """构建防句柄/任务泄漏的共享 SSE StreamingResponse。"""

    async def _sse_generator() -> AsyncIterator[str]:
        last_seq = max(0, int(after_seq))
        try:
            async with closing_async_iter(coord.stream_sse(run_id, after_seq=after_seq)) as stream:
                async for chunk in stream:
                    parsed_seq = extract_sse_seq(chunk)
                    if parsed_seq is not None and parsed_seq > last_seq:
                        last_seq = parsed_seq
                    yield chunk
        except RunNotFoundError:
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("SSE 运行流异常中断（run_id=%s）: %s", run_id, exc, exc_info=True)
            yield build_sanitized_sse_error_frame(exc, seq=last_seq + 1)

    return StreamingResponse(
        _sse_generator(),
        media_type="text/event-stream",
        headers=dict(SSE_RESPONSE_HEADERS),
    )


__all__ = [
    "SSE_RESPONSE_HEADERS",
    "build_sanitized_sse_error_frame",
    "closing_async_iter",
    "domain_error_boundary",
    "extract_sse_seq",
    "http_error",
    "raise_http_for_domain_error",
    "stream_sse_response",
    "to_hitl_resolution",
    "validate_stateless_history_port",
]
