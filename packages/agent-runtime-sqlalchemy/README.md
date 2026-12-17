# tidaltolabs-agent-runtime-sqlalchemy

TidaltoLabs Agent Runtime 的 SQLAlchemy 2.0 持久化契合包：

- **`SessionProvider`**：支持宿主传入外部 `AsyncEngine`、`async_sessionmaker` 或已开启的 `AsyncSession`，反转事务所有权；
- **三模式存量自有表同构适配器**：
  - 模式 A：`TableMappingSpec` + `MappedSqlConversationStore` / `MappedSqlTaskLedgerStore` / `MappedSqlToolAuditStore` / `MappedSqlTurnAuditStore`
  - 模式 B：`EmbeddedJsonAuditStore`（JSONB 列内嵌审计）
  - 模式 C：`MessageCodecAdapter`（异构消息表投影编解码）
- **可裁剪规范套表**：`build_agent_tables(include=...)` 支持全 7 表或按表子集建表与 Alembic 零冲突守卫。
