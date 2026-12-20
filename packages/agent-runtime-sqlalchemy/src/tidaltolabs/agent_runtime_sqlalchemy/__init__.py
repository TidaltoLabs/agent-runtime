"""Agent Runtime SQLAlchemy 2.0 持久化契合包（三模式自有表同构适配 + 可裁剪规范套表 + Alembic 守卫）。"""

from tidaltolabs.agent_runtime_sqlalchemy.adapters import (
    CompositeAuditStore,
    EmbeddedAuditOptions,
    EmbeddedAuditTableSpec,
    EmbeddedJsonAuditStore,
    MappedSqlConversationStore,
    MappedSqlTaskLedgerStore,
    MappedSqlToolAuditStore,
    MessageCodecAdapter,
    MessageCodecTableSpec,
    MessageRowCodec,
    ParentJoinSpec,
    TableMappingSpec,
)
from tidaltolabs.agent_runtime_sqlalchemy.alembic_guard import (
    AlembicIncludeObject,
    is_agent_table,
    make_alembic_include_object,
)
from tidaltolabs.agent_runtime_sqlalchemy.migrations import (
    get_agent_schema_version,
    render_agent_schema_sql,
    upgrade_agent_schema,
    upgrade_agent_schema_sync,
)
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    BoundSessionProvider,
    DbExecutor,
    EngineSessionProvider,
    SessionFactoryProvider,
    SessionProvider,
    coerce_session_provider,
)
from tidaltolabs.agent_runtime_sqlalchemy.stores import (
    SqlAlchemyAuditStore,
    SqlAlchemyConversationStore,
    SqlAlchemyScheduleStore,
    SqlAlchemyStoreSuite,
    SqlAlchemyTaskLedgerStore,
)
from tidaltolabs.agent_runtime_sqlalchemy.tables import (
    AGENT_SCHEMA_LATEST_VERSION,
    AGENT_TABLE_SUFFIXES,
    AgentTableBundle,
    build_agent_tables,
    validate_table_prefix,
)

__version__ = "1.1.0rc2"

__all__ = [
    "__version__",
    "AGENT_SCHEMA_LATEST_VERSION",
    "AGENT_TABLE_SUFFIXES",
    "AgentTableBundle",
    "AlembicIncludeObject",
    "BoundSessionProvider",
    "CompositeAuditStore",
    "DbExecutor",
    "EmbeddedAuditOptions",
    "EmbeddedAuditTableSpec",
    "EmbeddedJsonAuditStore",
    "EngineSessionProvider",
    "MappedSqlConversationStore",
    "MappedSqlTaskLedgerStore",
    "MappedSqlToolAuditStore",
    "MessageCodecAdapter",
    "MessageCodecTableSpec",
    "MessageRowCodec",
    "ParentJoinSpec",
    "SessionFactoryProvider",
    "SessionProvider",
    "SqlAlchemyAuditStore",
    "SqlAlchemyConversationStore",
    "SqlAlchemyScheduleStore",
    "SqlAlchemyStoreSuite",
    "SqlAlchemyTaskLedgerStore",
    "TableMappingSpec",
    "build_agent_tables",
    "coerce_session_provider",
    "get_agent_schema_version",
    "is_agent_table",
    "make_alembic_include_object",
    "render_agent_schema_sql",
    "upgrade_agent_schema",
    "upgrade_agent_schema_sync",
    "validate_table_prefix",
]
