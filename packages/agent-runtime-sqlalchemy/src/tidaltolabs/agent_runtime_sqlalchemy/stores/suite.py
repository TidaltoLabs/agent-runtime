"""一次装配标准化套表（支持全 7 表或按需子集裁剪）及四大持久化 Store 的便捷门面。"""

from __future__ import annotations

from collections.abc import Callable, Sequence

from sqlalchemy.ext.asyncio import AsyncEngine
from tidaltolabs.agent_core import TextSanitizer
from tidaltolabs.agent_protocol import ToolAuditRecord, TurnAuditRecord

from tidaltolabs.agent_runtime_sqlalchemy.migrations import (
    get_agent_schema_version,
    upgrade_agent_schema,
)
from tidaltolabs.agent_runtime_sqlalchemy.session import EngineSessionProvider, SessionProvider
from tidaltolabs.agent_runtime_sqlalchemy.stores.audit import SqlAlchemyAuditStore
from tidaltolabs.agent_runtime_sqlalchemy.stores.conversation import SqlAlchemyConversationStore
from tidaltolabs.agent_runtime_sqlalchemy.stores.schedule import SqlAlchemyScheduleStore
from tidaltolabs.agent_runtime_sqlalchemy.stores.task_ledger import SqlAlchemyTaskLedgerStore
from tidaltolabs.agent_runtime_sqlalchemy.tables import AgentTableBundle, build_agent_tables


class SqlAlchemyStoreSuite:
    """一次装配标准化套表（支持全 7 表或按需子集裁剪）及持久化 Store 的便捷门面。"""

    def __init__(
        self,
        *,
        engine: AsyncEngine | None = None,
        session_provider: SessionProvider | None = None,
        tables: AgentTableBundle,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
        tool_post_sanitizer: Callable[[ToolAuditRecord], ToolAuditRecord] | None = None,
    ) -> None:
        if session_provider is not None:
            self.session_provider = session_provider
        elif engine is not None:
            self.session_provider = EngineSessionProvider(engine)
        else:
            raise ValueError("必须传入 engine 或 session_provider")
        if engine is None and isinstance(self.session_provider, EngineSessionProvider):
            engine = self.session_provider.engine
        self.engine = engine
        self.tables = tables
        self.conversations = SqlAlchemyConversationStore(self.session_provider, tables)
        self.task_ledger = SqlAlchemyTaskLedgerStore(self.session_provider, tables)
        self.schedules = SqlAlchemyScheduleStore(self.session_provider, tables)
        self.audits = SqlAlchemyAuditStore(
            self.session_provider,
            tables,
            sanitizer=sanitizer,
            post_sanitizer=post_sanitizer,
            tool_post_sanitizer=tool_post_sanitizer,
        )

    @classmethod
    def from_engine(
        cls,
        engine: AsyncEngine,
        *,
        table_prefix: str = "agent_",
        schema: str | None = None,
        include: Sequence[str] | None = None,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
        tool_post_sanitizer: Callable[[ToolAuditRecord], ToolAuditRecord] | None = None,
    ) -> SqlAlchemyStoreSuite:
        """基于宿主共享 AsyncEngine 构建隔离前缀套表（支持 include 按需裁剪）与全部 Store。"""
        tables = build_agent_tables(table_prefix=table_prefix, schema=schema, include=include)
        return cls(
            engine=engine,
            tables=tables,
            sanitizer=sanitizer,
            post_sanitizer=post_sanitizer,
            tool_post_sanitizer=tool_post_sanitizer,
        )

    @classmethod
    def from_session_provider(
        cls,
        session_provider: SessionProvider,
        *,
        table_prefix: str = "agent_",
        schema: str | None = None,
        include: Sequence[str] | None = None,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None,
        tool_post_sanitizer: Callable[[ToolAuditRecord], ToolAuditRecord] | None = None,
    ) -> SqlAlchemyStoreSuite:
        """基于自定义 SessionProvider 装配 Store Suite。"""
        tables = build_agent_tables(table_prefix=table_prefix, schema=schema, include=include)
        return cls(
            session_provider=session_provider,
            tables=tables,
            sanitizer=sanitizer,
            post_sanitizer=post_sanitizer,
            tool_post_sanitizer=tool_post_sanitizer,
        )

    async def upgrade_schema(
        self,
        *,
        target_version: int | None = None,
        include: Sequence[str] | None = None,
    ) -> int:
        """升级标准化套表；未显式传 include 时默认沿用当前 Bundle 的 included_suffixes。"""
        if self.engine is None:
            raise RuntimeError("upgrade_schema 需要注入 AsyncEngine 实例")
        eff_include = include if include is not None else self.tables.included_suffixes
        return await upgrade_agent_schema(
            self.engine,
            table_prefix=self.tables.table_prefix,
            schema=self.tables.schema,
            target_version=target_version,
            include=eff_include,
        )

    async def get_schema_version(self) -> int:
        if self.engine is None:
            raise RuntimeError("get_schema_version 需要注入 AsyncEngine 实例")
        return await get_agent_schema_version(
            self.engine,
            table_prefix=self.tables.table_prefix,
            schema=self.tables.schema,
        )


__all__ = ["SqlAlchemyStoreSuite"]
