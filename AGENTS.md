# AGENTS.md — agent-runtime

本仓库属于 `TidaltoLabs/agent-kit` 生态的 **L1 Runtime 基础设施多包仓库**（单仓产出 3 个 PyPI 包），与总仓约定保持一致：

1. **三包拆分结构（PEP 420）**：
   - `tidaltolabs-agent-runtime`（根包）：无表微内核（`TurnRunner` + 三窄端口 `TurnContextLoader` / `ToolResultPairingPort` / `EmptyReplyFallbackPort`）、`TurnLifecycleCoordinator`、`AgentSessionService`、`AsyncJobManager`、`ScheduleRunner`、`InMemoryRunBroker` / `RedisStreamBroker` 与核心 Port Protocol（**零 `sqlalchemy` / `fastapi` 硬依赖**）。
   - `tidaltolabs-agent-runtime-sqlalchemy`（`packages/agent-runtime-sqlalchemy`）：SQLAlchemy 三模式存量自有表适配器（声明式映射 / JSON 内嵌 / 异构编解码）与 7 表独立 `MetaData` 套表及 Alembic 护栏。
   - `tidaltolabs-agent-runtime-fastapi`（`packages/agent-runtime-fastapi`）：可选的 16 个标准 REST / SSE FastAPI 路由挂载层。
   - 所有包的 `src/tidaltolabs/` 下严禁放置 `__init__.py`，且各自包目录内保留 `py.typed`。
2. **代码注释与交互规范**：所有注释、Docstring、提交信息与文档强制使用简体中文。
3. **跨包接缝不变量**：
   - `TurnRunner` / `TurnLifecycleCoordinator` 必须透传 `is_cancelled` / `before_step` / `on_step_persisted` 至 `agent-core`，并在 `complete_task` 确认 `succeeded` 后隔离交付卡片异常及停机取消；
   - 回合落盘时必须处理 `content_reset` 清空分片，并提取 `done.telemetry` 中的 `phase` 与 `transitions` 写入持久化 `TurnSnapshot`；
   - `tidaltolabs.agent_runtime.sqlalchemy` 与 `tidaltolabs.agent_runtime.fastapi` 转发垫片在 `1.x` 周期内保持零报错兼容。
4. **版本号映射**：正式版 Git Tag `vX.Y.Z` 对应 `X.Y.Z`；预发布 Git Tag `vX.Y.Z-beta.N` / `vX.Y.Z-rc.N` 对应 PEP 440 `X.Y.ZbN` / `X.Y.ZrcN`。全仓 3 包严格锁步统一版本号。
5. **验证命令**：
   - `uv run --extra dev ruff check .`
   - `uv run --extra dev mypy src tests && (cd packages/agent-runtime-sqlalchemy && uv run --extra dev mypy src tests) && (cd packages/agent-runtime-fastapi && uv run --extra dev mypy src tests)`
   - `uv run --extra dev pytest --cov=tidaltolabs.agent_runtime --cov-fail-under=85 -q`
   - `uv run --extra dev pytest packages/agent-runtime-sqlalchemy/tests packages/agent-runtime-fastapi/tests -q`
