# Changelog

所有重要变更都将记录在本文件中。格式遵循 Keep a Changelog。

## [0.1.0] - 2026-12-10

### Added
- 定义并导出五大运行时端口协议：`RunStreamBroker`、`ConversationStore`、`TaskLedgerStore`、`ArtifactStore`、`ScheduleStore`。
- 实现跨 Worker SSE 断点续流与事件流托管：`InMemoryRunBroker`、`RedisStreamBroker`（支持 `afterSeq` 回放、并发订阅、取消锁及无 Redis 自动降级）。
- 实现标准会话、消息与异步任务账本内存参考实现（支持按 `task_uid` 幂等回写交付卡片）。
- 实现产物存储 `InMemoryArtifactStore` 与 `LocalFsArtifactStore`（内置路径穿越安全校验与 TTL 自动清理）。
- 实现异步后台交付工作台 `AsyncJobManager` 与分布式防重入定时调度器 `ScheduleRunner`。
- 提供开箱即用高层会话服务门面 `AgentSessionService`。
