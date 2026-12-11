# Changelog

所有重要变更都将记录在本文件中。格式遵循 Keep a Changelog。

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
