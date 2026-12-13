# Changelog

所有重要变更都将记录在本文件中。格式遵循 Keep a Changelog。

## [1.0.0-beta.1] - 2026-12-13

### Added & Changed
- 核心依赖升级对齐 `tidaltolabs-agent-protocol>=1.0.0b1` 与 `tidaltolabs-agent-core>=1.0.0b1`；
- `AgentSessionService` 在轮次落库时同步将 `done.telemetry` 中的状态机终态 `phase` 与全链路 `transitions` 跃迁轨迹写入持久化 `TurnSnapshot`（支持预发布标签 `v1.0.0-beta.1` 自动发布流水线）。

## [0.5.0] - 2026-12-13

### Added & Changed
- 核心依赖升级对齐 `tidaltolabs-agent-protocol>=0.5.1` 与 `tidaltolabs-agent-core>=0.8.0`；
- `AgentSessionService.start_turn()` 新增可选 `is_cancelled`、`before_step` 与 `on_step_persisted` 参数，并自动将 `broker.is_cancelled(run_id)` 与外部 `is_cancelled` 组合透传至 `app.run_turn()`，打通后台运行的取消信号与步级落库/注入钩子。

## [0.4.0] - 2026-12-11

### Added & Changed
- 核心依赖升级对齐 `tidaltolabs-agent-protocol>=0.4.0` 与 `tidaltolabs-agent-core>=0.5.0`；
- 新增标准化可观测审计端口 `AuditStore` 与 `InMemoryAuditStore`（内置 `TextSanitizer` 敏感凭据/键名脱敏：`sanitize_turn_audit`、`sanitize_tool_audit`）；
- 新增可选 `sqlalchemy` extra（`tidaltolabs.agent_runtime.sqlalchemy`）：
  - 基于**独立 `MetaData`** 定义 7 张标准化 Core 套表（`{prefix}schema_version`、`{prefix}conversation`、`{prefix}message`、`{prefix}async_task`、`{prefix}scheduled_job`、`{prefix}turn_audit`、`{prefix}tool_audit`）；
  - 提供独立版本迁移 `upgrade_agent_schema()` / `upgrade_agent_schema_sync()`（PG 自动带 `pg_advisory_xact_lock`）、`get_agent_schema_version()` 与离线 DDL 导出 `render_agent_schema_sql()`；
  - 提供宿主业务 Alembic 零冲突守卫 `make_alembic_include_object()` 与 `is_agent_table()`，使业务自己的 `alembic_version` 与 `--autogenerate` 对 Agent 套表完全无感知；
  - 提供 `SqlAlchemyConversationStore`、`SqlAlchemyTaskLedgerStore`、`SqlAlchemyScheduleStore`、`SqlAlchemyAuditStore` 与一站式 `SqlAlchemyStoreSuite`；
- `AgentSessionService` 支持可选 `audits: AuditStore`，每轮自动聚合 `TurnFrameAccumulator` 生成与前端同构的 `TurnSnapshot` 写入 assistant `CanonicalMessage.metadata["turnSnapshot"]`（覆盖 HITL 暂停及纯产物/图表回合），并同步沉淀 `TurnAuditRecord` 与通过 `ToolRegistry.add_audit_listener` 自动捕获的 `ToolAuditRecord`；
- `create_fastapi_router` 补齐与 `@tidaltolabs/agent-client@0.4.0` 全量对齐端点：`POST /runs/stream`、`GET/POST /conversations`、`GET/PATCH/DELETE /conversations/{conversation_uid}`、`GET /capabilities`、`GET /audits/turns`、`GET /audits/tools`。

## [0.3.0] - 2026-12-11

### Added & Changed
- 对齐 `tidaltolabs-agent-protocol>=0.3.0` 与 `tidaltolabs-agent-core>=0.4.0`；
- `RedisStreamBroker` 吸收 `RedisRawStreamBroker` 生产特性：`sub_redis_client` / `redis_provider` 独立订阅连接注入、`XREAD BLOCK` 流式阻塞消费、空闲 `: ping\n\n` 心跳 `subscribe_sse()`、首帧 `run_started` 延迟绑定 `conversation_uid` 及终态落流前置解锁（含 3 次退避重试）；`InMemoryRunBroker` 同步对齐 `subscribe_sse()`；
- `AgentSessionService` 新增消费 `content_reset` 清理暂存分片（防重写脏草稿入库），`stream_sse()` 优先委派 `broker.subscribe_sse()`；
- `ArtifactStore`（`InMemoryArtifactStore` & `LocalFsArtifactStore`）新增大文件零拷贝流式读写方法 `save_file()` 与 `open_stream()`；
- `ScheduledJobRecord` 与 `ScheduleRunner` 新增 `cron_expr` + `timezone` 支持与标准 5 段 Cron 计算函数 `compute_next_cron_run()`。

## [0.2.1] - 2026-12-11

### Fixed
- 修复 `RedisRawStreamBroker` 在配合 `agent-protocol@0.2.0` 时未识别首帧 `run_started` / `conversationUid` 导致新建会话未写入活跃锁（刷新召回 `activeRun` 为空）的缺陷，并同时向后兼容 `run_start` / `conversation_id`。
- 兼容 `done` 帧中的 `finishReason == "cancelled"`，并将 `error` 纳入 `done` / `error` 双终态退出及异常兜底帧标准字段（`errorCode`、`runId`、`finishReason`）。

## [0.2.0] - 2026-12-11

### Added
- 新增协议无关的生产级跨 Worker SSE 断点续流引擎 `RedisRawStreamBroker`（及 `parse_raw_sse_frame` / `format_raw_sse_frame`），支持 `XREAD BLOCK`、独立订阅池、`: ping` 心跳保活、TTL 过期尾帧排空、`conversation_uid` 首帧绑定与终态前置 Lua 原子锁释放，并保留本地内存自动降级与并发 `Condition` 防死锁唤醒。
- 新增通用后台异步任务托管池 `BackgroundTaskPool`（内置 `max_concurrency` 并发信号量、任务映射自动回收、单任务中止及区分主动取消的 `is_shutting_down` 优雅停机语义），并为 `AsyncJobManager` 增加可选 `max_concurrency` 限流参数。
- 新增并导出安全对象存储路径工具 `build_scoped_object_key` 与 `validate_object_key`，统一阻止路径穿越与非法扩展名。

### Changed
- 将 `tidaltolabs-agent-core` 最低版本约束对齐至 `>=0.2.0`。

## [0.1.0] - 2026-12-10

### Added
- 定义并导出五大运行时端口协议：`RunStreamBroker`、`ConversationStore`、`TaskLedgerStore`、`ArtifactStore`、`ScheduleStore`。
- 实现跨 Worker SSE 断点续流与事件流托管：`InMemoryRunBroker`、`RedisStreamBroker`（支持 `afterSeq` 回放、并发订阅、取消锁及无 Redis 自动降级）。
- 实现标准会话、消息与异步任务账本内存参考实现（支持按 `task_uid` 幂等回写交付卡片）。
- 实现产物存储 `InMemoryArtifactStore` 与 `LocalFsArtifactStore`（内置路径穿越安全校验与 TTL 自动清理）。
- 实现异步后台交付工作台 `AsyncJobManager` 与分布式防重入定时调度器 `ScheduleRunner`。
- 提供开箱即用高层会话服务门面 `AgentSessionService`。
