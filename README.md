# TidaltoLabs Agent Runtime (`tidaltolabs-agent-runtime`)

> 服务驱动 Agent 的有状态运行时底座：跨 Worker SSE 断点续流经纪人、会话/任务/产物存储契约、异步后台交付工作台与防重入定时调度器。

---

## 核心能力

| 模块 | 职责说明 |
| --- | --- |
| `broker` | `RunStreamBroker` 协议、`InMemoryRunBroker`（单进程）与 `RedisStreamBroker`（跨 Worker `XADD`/`XRANGE` 回放+实时订阅，支持无 Redis 自动降级） |
| `stores` | `ConversationStore`（含按 `task_uid` 幂等回写交付卡片）与 `TaskLedgerStore` 端口及内存参考实现 |
| `artifacts` | `ArtifactStore` 端口、`InMemoryArtifactStore` 与带路径穿越保护/TTL 自动清理的 `LocalFsArtifactStore` |
| `async_runner` | `AsyncJobManager` 衔接 `agent-core` 的 `AsyncExecutionHandler`，统一管理排队、阶段进度推送、产物入库、卡片原子回写与停机中断自愈 |
| `scheduler` | `ScheduleStore`（分布式 `acquire_due_lock` 互斥锁）与 `ScheduleRunner`（`tick_once` + 后台轮询循环） |
| `service` | `AgentSessionService` 高层会话运行门面：加载历史、落库对话、托管后台流运行及提交异步任务 |

## 快速使用

```python
from tidaltolabs.agent_core import AgentRuntimeApp, ModeSpec
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter
from tidaltolabs.agent_runtime import (
    AgentSessionService,
    InMemoryArtifactStore,
    InMemoryConversationStore,
    InMemoryRunBroker,
    InMemoryTaskLedgerStore,
)

app = AgentRuntimeApp(llm=LlmRouter(LlmKitConfig()))
app.register_mode(ModeSpec(name="default", system_prompt="你是资深助手"))

svc = AgentSessionService(
    app=app,
    broker=InMemoryRunBroker(),
    conversations=InMemoryConversationStore(),
    task_ledger=InMemoryTaskLedgerStore(),
    artifacts=InMemoryArtifactStore(),
)
```

## 校验

```bash
uv run --extra dev ruff check .
uv run --extra dev mypy src tests
uv run --extra dev pytest --cov=tidaltolabs.agent_runtime --cov-report=term-missing --cov-fail-under=85 -q
```
