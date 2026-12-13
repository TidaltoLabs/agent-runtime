# AGENTS.md — agent-runtime

本仓库属于 `TidaltoLabs/agent-kit` 生态的 **L1 Runtime 基础设施包**（`tidaltolabs-agent-runtime`），与总仓约定保持一致：

1. **命名空间规范（PEP 420）**：`src/tidaltolabs/` 下严禁放置 `__init__.py`，仅在 `src/tidaltolabs/agent_runtime/` 下组织模块。
2. **代码注释与交互规范**：所有注释、Docstring、提交信息与文档强制使用简体中文。
3. **六大运行时端口解耦**：通过 `Protocol` 定义 `RunStreamBroker`、`ConversationStore`、`TaskLedgerStore`、`ArtifactStore`、`ScheduleStore`、`AuditStore` 六大端口，并提供内存 / 本地文件系统 / Redis Stream（含 `raw_broker`）/ SQLAlchemy 7 表独立迁移方案；禁止强绑定特定 Web 框架或 ORM 数据库驱动。
4. **跨包接缝不变量**：
   - `AgentSessionService.start_turn()` 必须支持联合取消与透传 `is_cancelled` / `before_step` / `on_step_persisted` 至 `agent-core`；
   - 回合落盘时必须处理 `content_reset` 清空分片，并提取 `done.telemetry` 中的 `phase` 与 `transitions` 写入持久化 `TurnSnapshot`。
5. **预发布版本号映射**：Git Tag `vX.Y.Z-beta.N` 对应 `pyproject.toml` 与 `__init__.__version__` 中的 PEP 440 格式 `X.Y.ZbN`（如 `1.0.0b1`）。
6. **验证命令**：
   - `uv run --extra dev ruff check .`
   - `uv run --extra dev mypy src tests`
   - `uv run --extra dev pytest --cov=tidaltolabs.agent_runtime --cov-fail-under=85 -q`