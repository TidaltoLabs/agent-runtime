# tidaltolabs-agent-runtime

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

`TidaltoLabs/agent-kit` 的 **L1 四维正交无表微内核、有状态会话运行时与持久化多包套件**（PEP 420 原生命名空间包 `tidaltolabs.agent_runtime`，当前正式版 **`1.0.0`**）。

自 `1.0.0` 起采用**单仓三包拆分架构**，主包保持零 `sqlalchemy` / `fastapi` 硬依赖，按宿主形态按需接入：

| PyPI 包名 | Import 路径 | 职责定位 |
| --- | --- | --- |
| `tidaltolabs-agent-runtime` | `tidaltolabs.agent_runtime` | 无表微内核（`TurnRunner` + 3 窄端口）、`TurnLifecycleCoordinator`、`AgentSessionService`、`AsyncJobManager`、`ScheduleRunner`、`RedisStreamBroker`、`LocalFsArtifactStore`、`hitl_store`、`testing` 契约测试套件 |
| `tidaltolabs-agent-runtime-sqlalchemy` | `tidaltolabs.agent_runtime_sqlalchemy` | 存量自有表三模式适配器（`TableMappingSpec` / `ParentJoinSpec` / `EmbeddedJsonAuditStore` / `MappedSqlToolAuditStore` / `CompositeAuditStore`）与独立 `MetaData` 7 表套表 + Alembic 护栏 |
| `tidaltolabs-agent-runtime-fastapi` | `tidaltolabs.agent_runtime_fastapi` | 可选的 16 个标准 REST / SSE FastAPI 路由层 |

## 生产运行时拓扑

```mermaid
flowchart TB
    Web["前端 @tidaltolabs/agent-client"] --> API["tidaltolabs-agent-runtime-fastapi (16 个 REST + SSE 端点)"]
    IM["IM / CLI / 定时任务宿主"] --> Runner["TurnRunner (无表微内核 + 3 窄端口)"]
    API --> Coord["TurnLifecycleCoordinator / AgentSessionService"]
    Coord --> Runner
    Runner --> Core["agent-core (AgentRuntimeApp / ReconcileLoopKernel)"]
    Coord --> Broker["RedisStreamBroker (XADD / XREAD / afterSeq / PubSub Cancel)"]
    Coord --> JobMgr["AsyncJobManager + BackgroundTaskPool"]
    Coord --> DB["tidaltolabs-agent-runtime-sqlalchemy (三模式自有表或 7 表套表)"]
    JobMgr --> Art["LocalFsArtifactStore (save_file / open_stream / TTL)"]
    Sched["ScheduleRunner (分布式 Cron 锁)"] --> Coord
```

## 安装

当前正式版基线为 **`1.0.0`**（要求 Python `>=3.10`）：

```bash
# 1. 无表微内核（IM / CLI / 自有表直驱宿主首选，零 sqlalchemy / fastapi）
uv add "tidaltolabs-agent-runtime>=1.0.0,<2.0"

# 2. 完整 Web SSE + Redis + SQLAlchemy 适配器（按需选装 extras）
uv add "tidaltolabs-agent-runtime[fastapi,redis,sqlalchemy]>=1.0.0,<2.0"

# 3. 如需数据库驱动（PostgreSQL/SQLite），请按宿主实际选型另行安装（如 asyncpg、aiosqlite）
```

## 快速上手（Web 全栈规范包路径）

```python
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import create_async_engine
from tidaltolabs.agent_core import AgentRuntimeApp, ModeSpec
from tidaltolabs.agent_llm import LlmRouter
from tidaltolabs.agent_runtime import (
    AgentSessionService,
    LocalFsArtifactStore,
    RedisDispatchPayloadStore,
    RedisStreamBroker,
)
from tidaltolabs.agent_runtime_fastapi import RequestUser, create_fastapi_router
from tidaltolabs.agent_runtime_sqlalchemy import SqlAlchemyStoreSuite

# 1. 初始化 SQLAlchemy 7 表仓储套件（独立 MetaData，不污染宿主表）
engine = create_async_engine("sqlite+aiosqlite:///./agent_runtime.db")
stores = SqlAlchemyStoreSuite.from_engine(engine, table_prefix="agent_")

# 2. Redis 断点续传 Broker + 跨 Pod 异步分发载荷存储
redis_client = None  # 启动期 lifespan 注入实际 redis.asyncio.Redis
broker = RedisStreamBroker(redis_provider=lambda: redis_client, auto_fallback=True)
dispatch_store = RedisDispatchPayloadStore(redis_client=redis_client)

llm = LlmRouter.from_dict(...)
core_app = AgentRuntimeApp(llm=llm, dispatch_payload_store=dispatch_store)
core_app.register_mode(ModeSpec(name="default", system_prompt="你是企业级智能助手。"))

service = AgentSessionService(
    app=core_app,
    broker=broker,
    conversations=stores.conversations,
    task_ledger=stores.tasks,
    artifacts=LocalFsArtifactStore("./artifacts"),
    audits=stores.audits,
)

# 3. 挂载 16 个标准 REST/SSE 路由到宿主 FastAPI
api = FastAPI()

async def resolve_user(request) -> RequestUser:
    return RequestUser(user_id=request.headers.get("X-User-Id", "u_demo"))

api.include_router(
    create_fastapi_router(service, user_resolver=resolve_user, allow_anonymous=False),
    prefix="/api/agent",
)
```

> 兼容提示：`tidaltolabs.agent_runtime.fastapi` 与 `tidaltolabs.agent_runtime.sqlalchemy` 转发垫片在 `1.x` 全生命周期保持零报错兼容，但新代码推荐直接导入规范包路径 `tidaltolabs.agent_runtime_fastapi` / `tidaltolabs.agent_runtime_sqlalchemy`。

## 核心特性（`1.0.0` GA 基准）

- **直驱无表微内核 `TurnRunner`**：支持 `timeout_seconds`（区分 `cancelled` 与 `timed_out`）、`llm` per-turn 覆写、`TurnSpec` 动态预算透传、批量 `upsert_tool_results` 与 `used_default_empty_reply`，附三大窄端口契约测试工具（`tidaltolabs.agent_runtime.testing`）。
- **惰性重连 `RedisStreamBroker`**：`redis_provider` / `sub_redis_provider` 与 `ttl_provider` 按需动态求值；支持 `RunMeta.metadata` 透传与 `cancel_run(..., user_id=...)` 属主校验。
- **`AsyncJobManager` 终态隔离**：`complete_task` 持久化 `succeeded` 后彻底隔离交付卡片异常及停机 `CancelledError`，严禁覆盖成功终态。
- **存量表三模式同构适配器（`agent-runtime-sqlalchemy`）**：支持 `TableMappingSpec`、`ParentJoinSpec`、`EmbeddedJsonAuditStore`、`MappedSqlToolAuditStore`（含单列非外键自增 PK 跳过 `id_codec`、`max_scan_rows=5000` 截断告警）与批量 `record_tool_audits_batch`。
- **真文件直传 `LocalFsArtifactStore.save_file` & `open_stream`**：大导出文件流式下发并严格拦截路径穿越与属主越权（`ArtifactSecurityError`）。

## 文档导航

| 文档 | 内容摘要 | 适用读者 |
|---|---|---|
| [使用指南](docs/guide.md) | 无表微内核与全栈模式接入、Redis 部署、存量表/7 表迁移与 Alembic 隔离、异步任务与定时调度 | 后端平台与运维架构师 |
| [完整 API 与参数参考](docs/api-reference.md) | `TurnRunner`、`TurnLifecycleCoordinator`、`AgentSessionService`、16 个 FastAPI 路由与所有 Port Protocol | 服务端集成与扩展开发 |
| [跨仓对接契约](docs/integration.md) | 与 `agent-core`、`agent-protocol`、`@tidaltolabs/agent-client` 前后端 SSE 断点续传全链路契约 | 全栈前后端研发 |

## 本地验证

```bash
uv run --extra dev --extra fastapi --extra redis --extra sqlalchemy ruff check .
uv run --extra dev --extra fastapi --extra redis --extra sqlalchemy mypy src tests
(cd packages/agent-runtime-sqlalchemy && uv run --extra dev mypy src tests)
(cd packages/agent-runtime-fastapi && uv run --extra dev mypy src tests)
uv run --extra dev --extra fastapi --extra redis --extra sqlalchemy pytest --cov=tidaltolabs.agent_runtime --cov-fail-under=85 -q
uv run --extra dev pytest packages/agent-runtime-sqlalchemy/tests packages/agent-runtime-fastapi/tests -q
```

## 开源协议

[Apache-2.0](LICENSE)
