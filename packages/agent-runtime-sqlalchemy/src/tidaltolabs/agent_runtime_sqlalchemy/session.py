"""SQLAlchemy 会话与事务边界抽象（反转事务所有权，兼容 AsyncEngine / async_sessionmaker / AsyncSession）。"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import logging
import random
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any, Protocol, TypeVar, runtime_checkable

from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

logger = logging.getLogger(__name__)

DbExecutor = AsyncConnection | AsyncSession
UNKNOWN_DIALECT = "unknown"

_DIALECT_ALIASES: dict[str, str] = {
    "pg": "postgresql",
    "postgres": "postgresql",
}

_SQLITE_WRITE_LOCKS: weakref.WeakKeyDictionary[AsyncEngine, asyncio.Lock] = weakref.WeakKeyDictionary()
_WriteResT = TypeVar("_WriteResT")


def _resolve_explicit_dialect(
    dialect_name: str | None,
    dialect: str | None,
    *,
    cls_name: str,
) -> str | None:
    """合并并校验 `dialect_name` 与别名参数 `dialect`；均非空且归一化不一致时 Fail-Fast 抛 ValueError。"""
    norm_name = normalize_dialect_name(dialect_name)
    norm_alias = normalize_dialect_name(dialect)
    if norm_name is not None and norm_alias is not None and norm_name != norm_alias:
        raise ValueError(
            f"{cls_name} 接收到冲突的方言参数: dialect_name={dialect_name!r} ({norm_name}) "
            f"与 dialect={dialect!r} ({norm_alias}) 不一致。"
        )
    return norm_name if norm_name is not None else norm_alias


def normalize_dialect_name(raw: str | None) -> str | None:
    """规范化数据库方言名称（小写去空白，并将 `pg` / `postgres` 统一为 `postgresql`）。"""
    if raw is None or not isinstance(raw, str):
        return None
    cleaned = raw.strip().lower()
    if not cleaned:
        return None
    return _DIALECT_ALIASES.get(cleaned, cleaned)


def detect_dialect_name(
    target: Any,
    *,
    _depth: int = 0,
    _seen: set[int] | None = None,
) -> str | None:
    """递归探测 SQLAlchemy Engine/Connection/Session/sessionmaker/代理包装器的方言名（带环检测）。

    安全捕获 `get_bind()` 异常（如 `UnboundExecutionError`），绝不主动调用任意工厂函数。
    """
    if target is None or _depth > 4:
        return None
    seen = _seen if _seen is not None else set()
    obj_id = id(target)
    if obj_id in seen:
        return None
    seen.add(obj_id)

    # 1. 直接持有 dialect.name（Engine / Connection / Dialect 等）
    dialect = getattr(target, "dialect", None)
    raw_name = getattr(dialect, "name", None)
    if isinstance(raw_name, str):
        norm = normalize_dialect_name(raw_name)
        if norm is not None:
            return norm

    # 2. AsyncEngine / AsyncConnection / AsyncSession 暴露 sync_engine / sync_session
    for sync_attr in ("sync_engine", "sync_session"):
        sync_obj = getattr(target, sync_attr, None)
        if sync_obj is not None and sync_obj is not target:
            found = detect_dialect_name(sync_obj, _depth=_depth + 1, _seen=seen)
            if found is not None:
                return found

    # 3. functools.partial 包装的会话构造器
    if isinstance(target, functools.partial):
        kw = target.keywords or {}
        for key in ("bind", "engine"):
            found = detect_dialect_name(kw.get(key), _depth=_depth + 1, _seen=seen)
            if found is not None:
                return found
        for arg in target.args:
            found = detect_dialect_name(arg, _depth=_depth + 1, _seen=seen)
            if found is not None:
                return found
        return detect_dialect_name(target.func, _depth=_depth + 1, _seen=seen)

    # 4. Session / AsyncSession 的 get_bind()（安全捕获未绑定异常）
    get_bind = getattr(target, "get_bind", None)
    if callable(get_bind):
        with contextlib.suppress(Exception):
            bound = get_bind()
            if bound is not None and bound is not target:
                found = detect_dialect_name(bound, _depth=_depth + 1, _seen=seen)
                if found is not None:
                    return found

    # 5. .bind / .engine / .__wrapped__ / ._proxied 属性
    for attr in ("bind", "engine", "__wrapped__", "_proxied"):
        sub = getattr(target, attr, None)
        if sub is not None and sub is not target:
            found = detect_dialect_name(sub, _depth=_depth + 1, _seen=seen)
            if found is not None:
                return found

    # 6. sessionmaker / async_sessionmaker 的 .kw["bind" | "engine"]
    kw_attr = getattr(target, "kw", None)
    if isinstance(kw_attr, Mapping):
        for key in ("bind", "engine"):
            sub = kw_attr.get(key)
            if sub is not None and sub is not target:
                found = detect_dialect_name(sub, _depth=_depth + 1, _seen=seen)
                if found is not None:
                    return found

    return None


def executor_dialect_name(
    executor: DbExecutor,
    fallback: str | None = None,
    *,
    explicit_dialect: str | None = None,
) -> str:
    """读取执行器方言名；支持规范化别名、显式漂移告警与安全中性回退 `unknown`。"""
    detected = normalize_dialect_name(detect_dialect_name(executor))
    explicit = normalize_dialect_name(explicit_dialect)
    fb = normalize_dialect_name(fallback)
    if explicit is not None and detected is not None and explicit != detected:
        logger.warning(
            "检测到显式方言配置(%s)与真实执行器方言(%s)不一致，按实测方言执行以防 SQL 语法冲突。",
            explicit,
            detected,
        )
        return detected
    if detected is not None:
        return detected
    if explicit is not None:
        return explicit
    if fb is not None:
        return fb
    return UNKNOWN_DIALECT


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
    """基于宿主 `async_sessionmaker` / 异步上下文管理器的会话提供者（支持自动探测与首次懒回填方言）。"""

    def __init__(
        self,
        session_factory: Callable[[], Any],
        *,
        dialect_name: str | None = None,
        dialect: str | None = None,
        commit_on_write: bool = True,
        allow_uncommitted_write: bool = False,
    ) -> None:
        if not commit_on_write and not allow_uncommitted_write:
            raise ValueError(
                "SessionFactoryProvider(commit_on_write=False) 会在退出 session 上下文时静默回滚并丢弃写入；"
                "请改用 BoundSessionProvider 交由外层管理事务，或显式传入 allow_uncommitted_write=True。"
            )
        self._factory = session_factory
        self._commit_on_write = commit_on_write
        self._dialect_warned = False
        norm_explicit = _resolve_explicit_dialect(
            dialect_name,
            dialect,
            cls_name="SessionFactoryProvider",
        )
        if norm_explicit is not None:
            self._dialect_name = norm_explicit
            self._dialect_resolved = True
        else:
            detected = detect_dialect_name(session_factory)
            if detected is not None:
                self._dialect_name = detected
                self._dialect_resolved = True
            else:
                # 严禁默认回退 postgresql；未探测到时使用安全中性哨兵 unknown
                self._dialect_name = UNKNOWN_DIALECT
                self._dialect_resolved = False

    def _maybe_resolve_dialect(self, session: Any) -> None:
        """若构造期工厂不透明，则在首次获得真实会话对象后懒回填方言名（失败按实例去重告警）。"""
        if not self._dialect_resolved:
            detected = detect_dialect_name(session)
            if detected is not None:
                self._dialect_name = detected
                self._dialect_resolved = True
            elif not self._dialect_warned:
                self._dialect_warned = True
                logger.warning(
                    "SessionFactoryProvider 未能探测数据库方言，将使用安全通用路径 (%s)；"
                    "如需启用方言专属优化请显式传入 dialect_name。",
                    UNKNOWN_DIALECT,
                )

    @property
    def dialect_name(self) -> str:
        return self._dialect_name

    @contextlib.asynccontextmanager
    async def read_session(self) -> AsyncIterator[DbExecutor]:
        async with self._factory() as session:
            self._maybe_resolve_dialect(session)
            yield session

    @contextlib.asynccontextmanager
    async def write_session(self) -> AsyncIterator[DbExecutor]:
        async with self._factory() as session:
            self._maybe_resolve_dialect(session)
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
    """直接复用宿主请求内已开启的 AsyncSession（默认 SAVEPOINT + 串行锁）。

    警告：禁止在 `write_session` / `run_write` 持锁期间通过 `asyncio.gather` 或 `create_task`
    并发访问同一 `BoundSessionProvider`（子任务会继承锁令牌并立即抛出 `RuntimeError` 防永久死锁）。
    """

    def __init__(
        self,
        session: AsyncSession,
        *,
        dialect_name: str | None = None,
        dialect: str | None = None,
        use_savepoint: bool = True,
    ) -> None:
        self._session = session
        self._use_savepoint = bool(use_savepoint)
        self._lock = asyncio.Lock()
        self._lock_owner: asyncio.Task[Any] | None = None
        self._lock_depth = 0
        self._in_lock_var: contextvars.ContextVar[bool] = contextvars.ContextVar(
            f"bound_session_lock_{id(self)}", default=False
        )
        self._closed = False
        norm_explicit = _resolve_explicit_dialect(
            dialect_name,
            dialect,
            cls_name="BoundSessionProvider",
        )
        if norm_explicit is not None:
            self._dialect_name = norm_explicit
        else:
            detected = detect_dialect_name(session)
            if detected is not None:
                self._dialect_name = detected
            else:
                self._dialect_name = UNKNOWN_DIALECT
                logger.warning(
                    "BoundSessionProvider 未能探测数据库方言，将使用安全通用路径 (%s)；"
                    "如需启用方言专属优化请显式传入 dialect_name。",
                    UNKNOWN_DIALECT,
                )

    @property
    def dialect_name(self) -> str:
        return self._dialect_name

    def mark_closed(self) -> None:
        """显式标记绑定的请求级 AsyncSession 已关闭，防止后台任务继续误用。"""
        self._closed = True

    def _check_session_usable(self) -> None:
        if self._closed:
            raise RuntimeError(
                "BoundSessionProvider 绑定的 AsyncSession 已关闭；"
                "并发工具审计/后台摘要/Coordinator 后台流请改用 EngineSessionProvider 或 SessionFactoryProvider。"
            )

    @contextlib.asynccontextmanager
    async def _acquire_session_lock(self) -> AsyncIterator[None]:
        """按当前 asyncio.Task 实现可重入互斥锁，并立即拒绝锁内子 Task 并发访问以防死锁。"""
        cur_task = asyncio.current_task()
        if cur_task is not None and self._lock_owner is cur_task:
            self._lock_depth += 1
            try:
                yield
            finally:
                self._lock_depth -= 1
            return
        if self._in_lock_var.get():
            raise RuntimeError(
                "BoundSessionProvider 禁止在事务锁内通过 asyncio.gather/create_task 并发访问同一 AsyncSession。"
            )
        await self._lock.acquire()
        self._lock_owner = cur_task
        self._lock_depth = 1
        token = self._in_lock_var.set(True)
        try:
            yield
        finally:
            self._in_lock_var.reset(token)
            self._lock_depth = 0
            self._lock_owner = None
            self._lock.release()

    @contextlib.asynccontextmanager
    async def read_session(self) -> AsyncIterator[DbExecutor]:
        async with self._acquire_session_lock():
            self._check_session_usable()
            yield self._session

    @contextlib.asynccontextmanager
    async def write_session(self) -> AsyncIterator[DbExecutor]:
        async with self._acquire_session_lock():
            self._check_session_usable()
            if self._use_savepoint:
                async with self._session.begin_nested():
                    yield self._session
            else:
                yield self._session

    async def run_write(self, fn: Callable[[DbExecutor], Awaitable[_WriteResT]]) -> _WriteResT:
        async with self._acquire_session_lock():
            self._check_session_usable()
            if self._use_savepoint:
                async with self._session.begin_nested():
                    return await fn(self._session)
            return await fn(self._session)


def coerce_session_provider(
    target: AsyncEngine | SessionProvider | AsyncSession | Callable[[], Any],
    *,
    dialect_name: str | None = None,
) -> SessionProvider:
    """将 AsyncEngine / AsyncSession / async_sessionmaker / SessionProvider 统一归一化为 SessionProvider。"""
    if isinstance(target, AsyncEngine):
        return EngineSessionProvider(target)
    if isinstance(target, AsyncSession):
        return BoundSessionProvider(target, dialect_name=dialect_name)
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
    "UNKNOWN_DIALECT",
    "coerce_session_provider",
    "detect_dialect_name",
    "executor_dialect_name",
    "get_sqlite_write_lock",
    "normalize_dialect_name",
    "run_engine_write_tx",
]
