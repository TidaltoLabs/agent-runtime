# agent-runtime 使用指南

本指南阐述如何在生产环境正确部署与使用 `tidaltolabs-agent-runtime` 的会话服务、Redis 断点续传、数据库迁移、文件产物与定时任务。

---

## 1. 生产级多 Pod Redis SSE 续传配置

### 1.1 `RedisStreamBroker` Lazy Provider 最佳实践

业务应用常在模块导入阶段初始化 `broker`，此时 FastAPI `lifespan` 里的 Redis 连接池可能尚未建立：
- **禁止**在模块级直接求值传固定 `None`；**应当**传入 `redis_provider=lambda: get_async_redis()`（与可选独立订阅连接 `sub_redis_provider`）。
- `1.0.0b8` 的 `RedisStreamBroker` 在运行期按需解析 `redis_provider()`：即便导入期返回 `None`，只要后续 Redis 准备就绪，下次发布或订阅就会自动切换使用真实 Redis Streams（`is_using_fallback` 仅表示无可用客户端且开启 `auto_fallback=True`）。
- 若订阅端有独立阻塞超时要求，`sub_redis_provider` 建议与写连接隔离（防阻塞 `XREAD` 饿死普通读写连接池）。

### 1.2 动态 TTL、活跃锁与属主安全取消

- 通过 `ttl_provider` / `active_ttl_provider` 可按环境动态调整流历史保留期；
- `start_run(..., metadata={"mode": "analyst", "userMessage": "..."})` 可将模式与用户消息写入 `RunMeta.metadata`，在 SSE 订阅端点接入层做前置鉴权；
- `service.cancel_run(run_id, user_id=current_user_id)` 会校验运行记录属主，非本人调用触发 `RunAccessError`（HTTP 403）。

---

## 2. 数据库持久化、迁移与 Alembic 防误删护栏

### 2.1 一键初始化与 Schema 升级

`SqlAlchemyStoreSuite.from_engine(engine, table_prefix="agent_", schema=None)` 自动构建基于独立 `MetaData` 的 **7 张套表**：

| 表后缀 | 用途 | 关键约束 / 设计 |
|---|---|---|
| `schema_version` | Schema 版本账本 | 当前最新版本 `AGENT_SCHEMA_LATEST_VERSION = 1` |
| `conversation` | 会话主表 | `user_id`、`mode`、`rolling_summary`、`message_count`、`metadata` |
| `message` | 规范消息流水 | 包含基于 `delivery_task_uid` 的局部唯一约束，保证多 Pod 异步交付卡片零重复入库 |
| `async_task` | 后台任务账本 | `owner_id`、`worker_id`、`progress_pct`、`artifact`（支持多实例启动僵尸回收） |
| `scheduled_job` | 定时调度作业表 | 含分布式抢占租约锁字段 |
| `turn_audit` | 回合级审计与遥测 | 存储脱敏后的用户提问、Token 命中率、门禁源码来源 `guard_source` |
| `tool_audit` | 工具级明细审计 | 关联 `parent_step_id` / `subagent_id` / `phase` / `args_summary` / `result_summary` |

在应用启动钩子（或独立迁移脚本）中运行幂等建表/升级：

```python
await stores.upgrade_schema()  # 或 upgrade_agent_schema_sync(sync_conn)
```

亦可通过 `render_agent_schema_sql(dialect_name="postgresql")` 导出纯粹 DDL 交给 DBA 审核执行。

### 2.2 与宿主 Alembic 协同（极重要）

`build_agent_tables()` 使用独立 `MetaData`，默认不注册到宿主 ORM `Base.metadata`。因此若宿主使用 Alembic `autogenerate`，务必在 `env.py` 注入 `make_alembic_include_object`：

```python
from tidaltolabs.agent_runtime.sqlalchemy import make_alembic_include_object

context.configure(
    connection=connection,
    target_metadata=HostBase.metadata,
    include_object=make_alembic_include_object(table_prefix="agent_"),
)
```

这样 Alembic 执行 `revision --autogenerate` 时会自动忽略所有 `agent_*` 套表，避免生成误 `DROP TABLE` 语句。

---

## 3. 后台长耗时任务、文件产物与原子交付

1. **大文件产物零拷贝保存与流式下载**：
   - 导出插件返回 `ArtifactResult(file_path=tmp_path, delete_source_after_save=True, ...)` 时，`AsyncJobManager` 直接调用 `artifacts.save_file(..., move=True)` 移动或落盘文件，并回填 `ArtifactRef`；
   - FastAPI 下载接口 `/artifacts/{artifact_uid}` 调用 `artifacts.open_stream(storage_key, expected_owner_id=user_id, chunk_size=65536)` 流式传输并校验用户越权。
2. **原子防重消息交付**：`append_delivery_message_atomic(conversation_uid, msg, task_uid)` 确保同一异步任务完成时仅向会话插入一次产物卡片。
3. **启动僵尸任务清理**：Worker 启动时调用 `await job_manager.recover_interrupted_on_startup()`，自动将遗留 `"running"` 状态任务标记为 `"interrupted"`。

---

## 4. 分布式定时调度（`ScheduleRunner`）

`ScheduleRunner(store=stores.schedules, trigger_fn=on_job_due, poll_interval_seconds=5.0, lock_ttl_seconds=60)`：
- 支持 `interval_seconds` 固定周期与标准 5 段 `cron_expr`（配合 `tz_name` 时区，内置 `validate_cron_expr` 与 `compute_next_cron_run`）；
- 多实例部署时自动通过 `acquire_due_lock` / `renew_due_lock` 保证同一个周期点仅有一台 Worker 真正触发执行。
