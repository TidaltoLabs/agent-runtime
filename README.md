# tidaltolabs-agent-runtime

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

`TidaltoLabs/agent-kit` 的 **L1 有状态会话运行时、生产级 FastAPI 网关与持久化服务套件**（PEP 420 原生命名空间包 `tidaltolabs.agent_runtime`，当前基准版本 `1.0.0b8`）。

把纯无状态、框架无关的 `agent-core` 引擎接入真实分布式后端设施：基于 **Redis Streams**（支持懒解析与断线重连）的可断点续传 `RunStreamBroker`、`RedisDispatchPayloadStore`、`AsyncJobManager` 多实例后台任务池与启动僵尸恢复、`LocalFsArtifactStore` 流式文件读写、独立 `MetaData` 的 **7 张 SQLAlchemy Core 套表与自动化 Schema 迁移**、文本/载荷脱敏审计落库、`ScheduleRunner` 分布式定时调度以及一键挂载的 **16 个标准 FastAPI 端点**。

## 生产运行时拓扑

```mermaid
flowchart TB
    Web["前端 @tidaltolabs/agent-client"] --> API["create_fastapi_router (16 个 REST + SSE 端点)"]
    API --> Svc["AgentSessionService"]
    Svc --> Core["agent-core (AgentRuntimeApp / ReconcileLoopKernel)"]
    Svc --> Broker["RedisStreamBroker (XADD / XREAD / afterSeq / PubSub Cancel)"]
    Svc --> JobMgr["AsyncJobManager + BackgroundTaskPool"]
    Svc --> DB["SqlAlchemyStoreSuite (7 张独立前缀套表)"]
    JobMgr --> Art["LocalFsArtifactStore (save_file / open_stream / TTL)"]
    Sched["ScheduleRunner (分布式 Cron 锁)"] --> Svc
```

## 安装

当前总仓统一预发布基准为 **`1.0.0b8`**（要求 Python `>=3.11`）：

```bash
# uv（按需安装完整支持 extras: fastapi + redis + sqlalchemy）
uv add --prerelease=allow "tidaltolabs-agent-runtime[fastapi,redis,sqlalchemy]==1.0.0b8"

# 如需数据库驱动（PostgreSQL/SQLite）或额外插件，请按宿主实际选型另行安装（如 asyncpg、aiosqlite）
```

## 快速上手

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
from tidaltolabs.agent_runtime.fastapi import RequestUser, create_fastapi_router
from tidaltolabs.agent_runtime.sqlalchemy import SqlAlchemyStoreSuite

# 1. 初始化 SQLAlchemy 7 表仓储套件（独立 MetaData，绝不污染宿主表）
engine = create_async_engine("sqlite+aiosqlite:///./agent_runtime.db")
stores = SqlAlchemyStoreSuite.from_engine(engine, table_prefix="agent_")

# 2. 推荐生产配置：Redis 断点续传 Broker + 跨 Pod 异步分发载荷存储
#    支持传 redis_provider（惰性求值），避免导入期 Redis 未就绪误降级！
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

## 核心特性（`1.0.0b8` 基准）

- **惰性重连 `RedisStreamBroker`（已移除旧 `RedisRawStreamBroker`）**：`redis_provider` / `sub_redis_provider` 与 `ttl_provider` 支持运行期按需动态求值；支持 `RunMeta.metadata` 透传（供订阅前做 Mode 权限校验）及 `cancel_run(..., user_id=...)` 属主校验。
- **真文件直传 `LocalFsArtifactStore.save_file` & `open_stream`**：大导出文件无需整包读入内存字节流，零拷贝/分片流式下发并严格拦截路径穿越与属主越权（`ArtifactSecurityError`）。
- **独立 `MetaData` 7 表 Suite（v1）与 Alembic 护栏**：`agent_schema_version` / `conversation` / `message` / `async_task` / `scheduled_job` / `turn_audit` / `tool_audit`，内置多 Pod 防重复交付部分唯一索引与 `make_alembic_include_object()` 防宿主机 Alembic `autogenerate --purge` 误删表。

## 文档导航

| 文档 | 内容摘要 | 适用读者 |
|---|---|---|
| [使用指南](docs/guide.md) | 生产多 Pod Redis 部署、Lazy Provider 避坑、SQLAlchemy 7 表迁移与 Alembic 隔离、异步任务与定时调度 | 后端平台与运维架构师 |
| [完整 API 与参数参考](docs/api-reference.md) | `AgentSessionService`、`RedisStreamBroker`、16 个 FastAPI 路由规范、7 表定义与所有 Store Protocol 签名 | 服务端集成与扩展开发 |
| [跨仓对接契约](docs/integration.md) | 与 `agent-core`、`agent-protocol`、`@tidaltolabs/agent-client` 前后端 SSE 断点续传全链路契约 | 全栈前后端研发 |

## 本地验证

```bash
uv run --extra dev --extra fastapi --extra redis --extra sqlalchemy ruff check .
uv run --extra dev --extra fastapi --extra redis --extra sqlalchemy mypy src tests
uv run --extra dev --extra fastapi --extra redis --extra sqlalchemy pytest --cov=tidaltolabs.agent_runtime --cov-fail-under=85 -q
```

## 开源协议

[Apache-2.0](LICENSE)
