# agent-runtime 跨仓对接契约

`agent-runtime` 位于协议前端与核心引擎之间的服务端运行时边界，确保浏览器无头 SDK 与 Python 内核在并发、断线重连、多 Pod 部署下状态严格同步。

---

## 1. 全链路对接图

```mermaid
flowchart LR
    Front["agent-web-core (AgentClient + TurnController)"] -- "POST /runs -> GET /runs/:id/stream?afterSeq=N" --> Router["tidaltolabs-agent-runtime-fastapi"]
    Router --> Service["AgentSessionService / TurnLifecycleCoordinator"]
    Service -- "1. 调用" --> Core["agent-core (AgentRuntimeApp)"]
    Service -- "2. 推/拉帧" --> Redis["RedisStreamBroker"]
    Service -- "3. 持久化" --> PG["tidaltolabs-agent-runtime-sqlalchemy (自有表/7 表)"]
    Service -- "4. 审计/文件" --> Art["LocalFsArtifactStore"]
```

---

## 2. 分仓对接契约明细

### 2.1 与 `@tidaltolabs/agent-client` / `@tidaltolabs/agent-state`（前端 L1）

- **端点协议 100% 镜像**：`tidaltolabs.agent_runtime_fastapi` 的 16 个路由与 `@tidaltolabs/agent-client` 默认 `DEFAULT_ENDPOINTS` 完全逐字匹配（例如 `/runs`、`/runs/stream`、`/runs/{run_id}/stream?afterSeq=0`、`/conversations/{uid}/active-run`、`/artifacts/{uid}`）。
- **F5 页面刷新零丢失续流**：
  1. 页面刷新后，前端调用 `GET /conversations/{uid}/active-run` 探测正在运行的 `runId`；
  2. 随后发起 `GET /runs/{runId}/stream?afterSeq=0`（或局部检查点 `afterSeq`）从 Redis Streams `XRANGE` 回放并无缝衔接 `XREAD` 增量帧。
- **并发与权限响应**：同一会话并发启动第 2 个活跃 run 时抛出 `RunBusyError`（带活跃 `active_run_id`）；访问他人会话/运行/产物抛出 `ConversationAccessError` / `RunAccessError` / `ArtifactSecurityError`。

### 2.2 与 `agent-core`（后端 L1）

- **敏感异步分发隔离**：将 `RedisDispatchPayloadStore` 传入 `AgentRuntimeApp(dispatch_payload_store=...)`，确保 `RouteDispatchAsync` 的内部参数（SQL、用户上下文、配置细节）跨 Pod 落盘 Redis，不经由 SSE 暴露给客户端。
- **`AsyncJobManager` 进度联动**：异步执行器调用 `progress(stage, pct, message)` 回调时，`AsyncJobManager` 同时更新数据库 `async_task` 表与向主对话 Redis Stream 推入 `async_task_updated` 帧，任务完成时原子写入一条带 `ArtifactRefBlock` 的助手交付消息。

### 2.3 与 `agent-protocol`（L0 契约）

- **审计 `guard_source` 对齐**：所有进入 `AuditStore` 的 `TurnAuditRecord` 在入库前均受 `agent_protocol` 字段模型约束，不接受 `'d3'`/`'fast_path'` 等已废除别名；历史读库受 `PersistedProtocolModel` 容错保护。
- **回合归约**：当 `AgentSessionService` 流结束或挂起 HITL 时，利用 `agent_protocol.TurnFrameAccumulator` 生成标准 `TurnSnapshot`，直接序列化写入消息的 `metadata["turnSnapshot"]`，供前端加载历史会话时调用 `hydrateTurnState()` 原样还原交互卡片、图表与 12 态时间线。
