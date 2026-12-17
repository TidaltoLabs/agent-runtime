"""SQLAlchemy 会话与事务边界抽象（反转事务所有权，兼容 AsyncEngine / async_sessionmaker / AsyncSession）。"""

from __future__ import annotations

import asyncio
import contextlib
import random
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any, Protocol, TypeVar, runtime_checkable

from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

DbExecutor = AsyncConnection | AsyncSession

_SQLITE_WRITE_LOCKS: weakref.WeakKeyDictionary[AsyncEngine, asyncio.Lock] = weakref.WeakKeyDictionary()
_WriteResT = TypeVar("_WriteResT")


def get_sqlite_write_lock(engine: AsyncEngine) -> asyncio.Lock:
    """按 AsyncEngine 实例返回串行化写锁，防止 SQLite 并发写死锁。"""
    lock = _SQLITE_WRITE_LOCKS.get(engine)
    if lock is None:
        lock = asyncio.Lock()
        _SQLITE_WRITE_LOCKS[engine] = lock
    return lock


async def run_engine_write_tx(
    engine: AsyncEngine,
    fn: Callable[[AsyncConnection], Awaitable[_WriteResT]],
) -> _WriteResT:
    """在 SQLite 上串行化库级写事务并重试锁冲突，非 SQLite 直接开启独立事务。"""
    if engine.dialect.name == "sqlite":
        async with get_sqlite_write_lock(engine):
            for attempt in range(4):
                try:
                    async with engine.begin() as conn:
                        return await fn(conn)
                except OperationalError:
                    if attempt >= 3:
                        raise
                    await asyncio.sleep(0.005 * (2**attempt) + random.uniform(0.0, 0.01))
    async with engine.begin() as conn:
        return await fn(conn)


@runtime_checkable
class SessionProvider(Protocol):
    """数据库读写执行上下文提供者端口（可由 AsyncEngine、SessionFactory 或外部 AsyncSession 驱动）。"""

    @property
    def dialect_name(self) -> str: ...

    @contextlib.asynccontextmanager
    def read_session(self) -> AsyncIterator[DbExecutor]: ...

    @contextlib.asynccontextmanager
    def write_session(self) -> AsyncIterator[DbExecutor]: ...

    async def run_write(self, fn: Callable[[DbExecutor], Awaitable[_WriteResT]]) -> _WriteResT: ...


class EngineSessionProvider:
    """基于 AsyncEngine 的短事务会话提供者（适合默认套表与独立事务写入）。"""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    @property
    def engine(self) -> AsyncEngine:
        return self._engine

    @property
    def dialect_name(self) -> str:
        return str(self._engine.dialect.name)

    @contextlib.asynccontextmanager
    async def read_session(self) -> AsyncIterator[DbExecutor]:
        async with self._engine.connect() as conn:
            yield conn

    @contextlib.asynccontextmanager
    async def write_session(self) -> AsyncIterator[DbExecutor]:
        if self._engine.dialect.name == "sqlite":
            async with get_sqlite_write_lock(self._engine), self._engine.begin() as conn:
                yield conn
        else:
            async with self._engine.begin() as conn:
                yield conn

    async def run_write(self, fn: Callable[[DbExecutor], Awaitable[_WriteResT]]) -> _WriteResT:
        return await run_engine_write_tx(self._engine, fn)


class SessionFactoryProvider:
    """基于宿主 `async_sessionmaker` / 异步上下文管理器的会话提供者。"""

    def __init__(
        self,
        session_factory: Callable[[], Any],
        *,
        dialect_name: str = "postgresql",
        commit_on_write: bool = True,
    ) -> None:
        self._factory = session_factory
        self._dialect_name = dialect_name
        self._commit_on_write = commit_on_write

    @property
    def dialect_name(self) -> str:
        return self._dialect_name

    @contextlib.asynccontextmanager
    async def read_session(self) -> AsyncIterator[DbExecutor]:
        async with self._factory() as session:
            yield session

    @contextlib.asynccontextmanager
    async def write_session(self) -> AsyncIterator[DbExecutor]:
        async with self._factory() as session:
            try:
                yield session
                if self._commit_on_write:
                    await session.commit()
            except BaseException:
                with contextlib.suppress(Exception):
                    await session.rollback()
                raise

    async def run_write(self, fn: Callable[[DbExecutor], Awaitable[_WriteResT]]) -> _WriteResT:
        async with self.write_session() as session:
            return await fn(session)


class BoundSessionProvider:
    """直接复用宿主请求内已开启的 AsyncSession（不主动提交或关闭，严格并入宿主外层事务）。"""

    def __init__(self, session: AsyncSession, *, dialect_name: str | None = None) -> None:
        self._session = session
        if dialect_name is not None:
            self._dialect_name = dialect_name
        else:
            bind = session.get_bind()
            self._dialect_name = str(bind.dialect.name) if bind is not None else "postgresql"

    @property
    def dialect_name(self) -> str:
        return self._dialect_name

    @contextlib.asynccontextmanager
    async def read_session(self) -> AsyncIterator[DbExecutor]:
        yield self._session

    @contextlib.asynccontextmanager
    async def write_session(self) -> AsyncIterator[DbExecutor]:
        yield self._session

    async def run_write(self, fn: Callable[[DbExecutor], Awaitable[_WriteResT]]) -> _WriteResT:
        return await fn(self._session)


def coerce_session_provider(
    target: AsyncEngine | SessionProvider | AsyncSession | Callable[[], Any],
    *,
    dialect_name: str = "postgresql",
) -> SessionProvider:
    """将 AsyncEngine / AsyncSession / async_sessionmaker / SessionProvider 统一归一化为 SessionProvider。"""
    if isinstance(target, AsyncEngine):
        return EngineSessionProvider(target)
    if isinstance(target, AsyncSession):
        return BoundSessionProvider(target)
    if isinstance(target, SessionProvider):
        return target
    if callable(target):
        return SessionFactoryProvider(target, dialect_name=dialect_name)
    raise TypeError(f"不支持的数据库会话提供者类型: {type(target)!r}")


__all__ = [
    "BoundSessionProvider",
    "DbExecutor",
    "EngineSessionProvider",
    "SessionFactoryProvider",
    "SessionProvider",
    "coerce_session_provider",
    "get_sqlite_write_lock",
    "run_engine_write_tx",
]
