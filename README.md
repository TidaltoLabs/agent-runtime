# TidaltoLabs Agent Runtime (`tidaltolabs-agent-runtime`)

> 服务驱动 Agent 的有状态运行时底座：跨 Worker SSE 断点续流经纪人、会话/任务/产物存储契约、异步后台交付工作台、防重入定时调度器与 FastAPI 一键适配路由。

---

## 安装

```bash
# 基础运行时（仅内存适配器 + 核心服务门面）
pip install tidaltolabs-agent-runtime

# 启用 Redis Streams 跨 Worker 断点续流
pip install "tidaltolabs-agent-runtime[redis]"

# 启用 FastAPI 标准 7 端点 REST / SSE 路由器
pip install "tidaltolabs-agent-runtime[fastapi]"
```

## 架构职责清单

| 模块 | 核心对象 | 职责说明 |
| --- | --- | --- |
| `broker` | `RunStreamBroker`、`InMemoryRunBroker`、`RedisStreamBroker` | 基于单调 `seq` 托管后台执行与 SSE 帧缓存；支持 `?afterSeq=` 历史回放、`XREAD BLOCK`、`subscribe_sse` `: ping` 心跳保活、终态前置解锁及降级模式 |
| `stores` | `ConversationStore`、`TaskLedgerStore`、`InMemory*Store` | 会话历史、滚动摘要持久化，以及按 `(conversation_uid, task_uid)` 幂等回写异步交付卡片 |
| `artifacts` | `ArtifactStore`、`InMemoryArtifactStore`、`LocalFsArtifactStore` | 隔离产物读写、流式大文件 `save_file`/`open_stream`、路径穿越拦截与 TTL 过期清理 |
| `async_runner` | `AsyncJobManager` | 衔接 `agent-core` 的 `AsyncExecutionHandler`，统一进度上报、产物归档、卡片回写与停机中断自愈 |
| `scheduler` | `ScheduleStore`、`ScheduleRunner`、`compute_next_cron_run` | 基于分布式互斥锁（`acquire_due_lock`）防重入触发，支持固定间隔与标准 5 段 `cron_expr` + 时区调度 |
| `service` | `AgentSessionService` | 高层运行门面：加载历史与滚动摘要、防重入启动 Run、处理 `content_reset`、托管异步任务与输出 SSE 心跳流 |
| `fastapi` | `create_fastapi_router`、`RequestUser` | 可选依赖适配器，直接暴露与前端 `@tidaltolabs/agent-client` 100% 对齐的 REST/SSE 路由 |

## FastAPI 快速挂载示例

```python
from fastapi import FastAPI, Request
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

> 挂载后的 7 个端点：`POST /runs`、`GET /conversations/{conversation_uid}/active-run`、`GET /runs/{run_id}/stream?afterSeq=0`、`POST /runs/{run_id}/cancel`、`GET /tasks`、`POST /tasks/{task_uid}/cancel`、`GET /artifacts/{artifact_uid}`，与 `@tidaltolabs/agent-client` 开箱直连。

## 优雅停机与自愈规范

- 进程退出前务必调用 `await service.shutdown(grace_seconds=5.0)`：先等待后台异步任务收口并标注未完成任务为 `interrupted`，再关闭 `RunStreamBroker`。
- 进程重启时建议执行 `await service.jobs.recover_interrupted_on_startup()`，清理异常退出遗留的卡死任务状态。

## 校验

```bash
uv run --extra dev ruff check .
uv run --extra dev mypy src tests
uv run --extra dev pytest --cov=tidaltolabs.agent_runtime --cov-report=term-missing --cov-fail-under=85 -q
```
