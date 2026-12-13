# TidaltoLabs Agent Runtime (`tidaltolabs-agent-runtime`)

> 服务驱动 Agent 的有状态运行时底座：跨 Worker SSE 断点续流经纪人、六大运行时端口、会话/任务/产物/审计存储契约、异步后台交付工作台、防重入定时调度器与 FastAPI 一键适配路由。

---

## 安装

当前稳定线为 `0.5.0`，`v1.0.0-beta.1` 已作为 PEP 440 预发布版（`1.0.0b1`）上线 PyPI（依赖 `agent-protocol>=1.0.0b1` 与 `agent-core>=1.0.0b1`）：

```bash
# 基础运行时（仅内存适配器 + 核心服务门面）
pip install "tidaltolabs-agent-runtime==1.0.0b1"

# 启用 Redis Streams 跨 Worker 断点续流
pip install "tidaltolabs-agent-runtime[redis]==1.0.0b1"

# 启用 FastAPI 标准 REST / SSE 路由器
pip install "tidaltolabs-agent-runtime[fastapi]==1.0.0b1"

# 启用 SQLAlchemy 2.0 标准化 7 表持久化套表与独立版本迁移
pip install "tidaltolabs-agent-runtime[sqlalchemy]==1.0.0b1"
```

## 架构职责清单

| 模块 | 核心对象 | 职责说明 |
| --- | --- | --- |
| `broker` | `RunStreamBroker`、`InMemoryRunBroker`、`RedisStreamBroker` | 基于单调 `seq` 托管后台执行与 SSE 帧缓存；支持 `?afterSeq=` 历史回放、`XREAD BLOCK`、`subscribe_sse` `: ping` 心跳保活、终态前置解锁及降级模式 |
| `raw_broker` | `RedisRawStreamBroker`、`RawRunnerFactory`、`format_raw_sse_frame`、`parse_raw_sse_frame` | 协议无关的原生 SSE 跨 Worker 断点续流经纪人 |
| `stores` | `ConversationStore`、`TaskLedgerStore`、`InMemory*Store` | 会话历史、滚动摘要持久化，以及按 `(conversation_uid, task_uid)` 幂等回写异步交付卡片 |
| `artifacts` | `ArtifactStore`、`InMemoryArtifactStore`、`LocalFsArtifactStore` | 隔离产物读写、流式大文件 `save_file`/`open_stream`、路径穿越拦截与 TTL 过期清理 |
| `async_runner` | `AsyncJobManager`、`BackgroundTaskPool` | 衔接 `agent-core` 的 `AsyncExecutionHandler`，统一进度上报、产物归档、卡片回写与停机中断自愈 |
| `scheduler` | `ScheduleStore`、`ScheduleRunner`、`compute_next_cron_run` | 基于分布式互斥锁（`acquire_due_lock`）防重入触发，支持固定间隔与标准 5 段 `cron_expr` + 时区调度 |
| `service` | `AgentSessionService` | 高层运行门面：加载历史与滚动摘要、防重入启动 Run、透传步级回调、持久化同构 `turnSnapshot`（含 `phase` 与 `transitions`）、沉淀双审计日志与输出 SSE 心跳流 |
| `audit` | `AuditStore`、`InMemoryAuditStore`、`sanitize_turn_audit`、`sanitize_tool_audit` | 标准化单轮遥测审计（`TurnAuditRecord`）与工具/越权拦截审计（`ToolAuditRecord`），内置凭据脱敏 |
| `sqlalchemy` | `SqlAlchemyStoreSuite`、`upgrade_agent_schema`、`make_alembic_include_object` | 7 张标准化 SQLAlchemy 套表、独立版本账本与宿主 Alembic 零冲突守卫 |
| `fastapi` | `create_fastapi_router`、`RequestUser` | 可选依赖适配器，直接暴露与前端 `@tidaltolabs/agent-client@1.0.0-beta.1` 对齐的全套 REST/SSE 路由 |

## FastAPI 快速挂载与步级回调示例

```python
from fastapi import FastAPI
from tidaltolabs.agent_core import AgentRuntimeApp, ModeSpec
from tidaltolabs.agent_llm import LlmRouter
from tidaltolabs.agent_runtime import (
    AgentSessionService,
    InMemoryArtifactStore,
    InMemoryConversationStore,
    InMemoryTaskLedgerStore,
    RedisStreamBroker,
)
from tidaltolabs.agent_runtime.fastapi import RequestUser, create_fastapi_router

app = AgentRuntimeApp(llm=LlmRouter.from_file("llm.yaml"))
app.register_mode(ModeSpec(name="default", system_prompt="你是服务端智能助手。"))

service = AgentSessionService(
    app=app,
    broker=RedisStreamBroker(redis_url="redis://127.0.0.1:6379/0"),
    conversations=InMemoryConversationStore(),
    task_ledger=InMemoryTaskLedgerStore(),
    artifacts=InMemoryArtifactStore(),
)

web = FastAPI()
web.include_router(
    create_fastapi_router(
        service,
        user_resolver=lambda req: RequestUser(user_id=req.headers.get("x-user-id", "anonymous")),
    ),
    prefix="/api/agent",
)
```

> 对齐 `@tidaltolabs/agent-client@1.0.0-beta.1` 全套端点：`POST /runs`、`POST /runs/stream`、`GET/POST /conversations`、`GET/PATCH/DELETE /conversations/{conversation_uid}`、`GET /conversations/{conversation_uid}/active-run`、`GET /runs/{run_id}/stream?afterSeq=0`、`POST /runs/{run_id}/cancel`、`GET /tasks`、`POST /tasks/{task_uid}/cancel`、`GET /artifacts/{artifact_uid}`、`GET /capabilities`、`GET /audits/turns`、`GET /audits/tools`。

## 与上下游包的接缝契约（`v1.0.0-beta.1`）

| 对接方向 | 接缝边界与不变量 |
| --- | --- |
| `agent-runtime` → `agent-core` | `AgentSessionService.start_turn()` 支持传入 `is_cancelled`（自动与 `broker.is_cancelled` 联合）、`before_step` 与 `on_step_persisted`，透传给 `app.run_turn()` 驱动水平触发内核 |
| `agent-core` / `agent-protocol` → `agent-runtime` | `_flush_assistant()` 在消费 `content_reset` 时清空暂存文本，并在终态提取 `done.telemetry` 中的 `phase: TurnPhase` 与 `transitions: list[TransitionRecord]` 写入持久化 `TurnSnapshot`（存放在助手消息 `metadata.turnSnapshot`） |
| `agent-runtime` → `agent-web-core` | REST/SSE 路由输出标准 18 类 SSE v1 帧与完整 `TurnSnapshot`，由 `@tidaltolabs/agent-client` / `@tidaltolabs/agent-state` 归约与水合 |

## SQLAlchemy 标准化套表与业务 Alembic 零冲突示例

当项目自身已经使用 SQLAlchemy + Alembic 维护业务表时，Agent 套表使用独立的 `MetaData` 与 `{prefix}schema_version` 版本账本，双方互不干扰：

```python
from sqlalchemy.ext.asyncio import create_async_engine
from tidaltolabs.agent_runtime.sqlalchemy import (
    SqlAlchemyStoreSuite,
    make_alembic_include_object,
)

engine = create_async_engine("postgresql+asyncpg://...")
suite = SqlAlchemyStoreSuite.from_engine(engine, table_prefix="agent_")
await suite.upgrade_schema()  # 自动 pg_advisory_xact_lock，初始化 7 张表（含 turn_audit / tool_audit）

# 在宿主业务项目的 alembic/env.py 中只需加一行 include_object：
context.configure(
    connection=connection,
    target_metadata=BizBase.metadata,
    include_object=make_alembic_include_object(table_prefix="agent_"),
)
```

## 优雅停机与自愈规范

- 进程退出前务必调用 `await service.shutdown(grace_seconds=5.0)`：先等待后台异步任务收口并标注未完成任务为 `interrupted`，再关闭 `RunStreamBroker`。
- 进程重启时建议执行 `await service.jobs.recover_interrupted_on_startup()`，清理异常退出遗留的卡死任务状态。

## 校验

```bash
uv run --extra dev ruff check .
uv run --extra dev mypy src tests
uv run --extra dev pytest --cov=tidaltolabs.agent_runtime --cov-report=term-missing --cov-fail-under=85 -q
```