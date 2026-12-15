# agent-runtime 完整 API 与参数参考

本文档列出 `tidaltolabs-agent-runtime==1.0.0b8` 的服务编排器、SSE 流 Broker、产物存储、后台任务池、定时调度、SQLAlchemy 存储套件及 16 个 FastAPI 标准路由契约。

---

## 1. 会话编排与 SSE 流中间件 (`service.py`, `broker.py`)

### 1.1 `AgentSessionService`

- `__init__(self, *, app: AgentRuntimeApp, broker: RunStreamBroker, conversations: ConversationStore, task_ledger: TaskLedgerStore, artifacts: ArtifactStore, audits: AuditStore | None = None, history_limit: int = 40, artifact_ttl_seconds: int | None = None, auto_compact_history: bool = True, compactor_slot: str = 'chat.compactor', persist_intermediate_steps: bool = True, worker_id: str | None = None)`
- 核心方法：
  - `async ensure_conversation(*, conversation_uid, user_id, mode='default', title='新对话', principal=None) -> ConversationRecord`
  - `async start_turn(*, message, user_id, username='anonymous', mode='default', conversation_uid=None, principal=None, hitl_resolution=None, metadata=None, run_id=None, is_cancelled=None, before_step=None, on_step_persisted=None) -> tuple[str, str]`（返回 `(conversation_uid, run_id)`）
  - `async stream_run(run_id: str, *, after_seq: int = 0) -> AsyncIterator[SseEventFrame]`
  - `async stream_sse(run_id: str, *, after_seq: int = 0) -> AsyncIterator[str]`
  - `async cancel_run(run_id: str, *, user_id: str | int | None = None) -> bool`
  - `async get_run_meta(run_id: str) -> RunMeta | None`
  - `async get_active_run_id(conversation_uid: str) -> str | None`
  - `async wait_background_tasks(*, timeout: float = 5.0) -> None`
  - `async shutdown(*, grace_seconds: float = 5.0) -> None`

### 1.2 `RunStreamBroker` 实现（`InMemoryRunBroker` / `RedisStreamBroker`）与 `RedisDispatchPayloadStore`

- **`RunMeta`**：`run_id`, `conversation_uid`, `user_id`, `status: Literal['running','completed','failed','cancelled','interrupted'] = 'running'`, `last_seq = 0`, `error_message = None`, `metadata: dict = {}`, `created_at`, `updated_at`。
- **`RedisStreamBroker` 构造参数**：
  - `redis_client = None` / `sub_redis_client = None`
  - `redis_provider: Callable[[], Any] | None = None` / `sub_redis_provider: Callable[[], Any] | None = None`（**推荐生产使用，惰性按需解析**）
  - `redis_url: str | None = None`、`key_prefix: str = 'agent:run:'`
  - `stream_ttl_seconds: int = 3600`、`active_lock_ttl_seconds: int = 600`
  - `ttl_provider: Callable[[], int] | None = None`、`active_ttl_provider: Callable[[], int] | None = None`
  - `poll_interval_seconds: float = 0.05`、`xread_block_ms: int = 5000`、`heartbeat_interval_seconds: float = 15.0`
  - `auto_fallback: bool = True`、`stream_maxlen: int = 5000`、`cancel_check_interval_seconds: float = 0.2`、`cancel_grace_seconds: float = 0.2`
  - 属性：`is_using_fallback -> bool`；核心方法：`start_run`、`publish`、`subscribe`、`subscribe_sse`、`cancel_run`、`is_cancelled`、`get_meta`、`get_active_run_id`、`shutdown`。
- **`RedisDispatchPayloadStore`**：`__init__(*, redis_client=None, key_prefix='agent:dispatch_payload:', default_ttl_seconds=300)`；实现 `agent_core.DispatchPayloadStore` 的 `stash` / `pop`。
- **`frames_to_sse_with_heartbeat(frames, *, heartbeat_interval_seconds)`**：将事件帧转换为带 SSE 保活注释行 `: ping\n\n` 的文本流。

---

## 2. 产物存储与后台任务 (`artifacts.py`, `async_runner.py`)

- **路径校验工具**：`validate_object_key(key) -> str`、`build_scoped_object_key(*, owner_id, artifact_uid, ext='bin', prefix='artifacts', now=None) -> str`。
- **`ArtifactStore` 实现（`InMemoryArtifactStore` / `LocalFsArtifactStore(root_dir)`）**：
  - `save(artifact_uid, filename, mime_type, content: bytes, *, scope='default', owner_id=None, ttl_seconds=None) -> ArtifactRef`
  - `save_file(artifact_uid, filename, mime_type, source_path: str | Path, *, scope='default', owner_id=None, ttl_seconds=None, move=False) -> ArtifactRef`
  - `read_bytes(storage_key, *, expected_owner_id=None) -> tuple[ArtifactRef, bytes]`
  - `open_stream(storage_key, *, expected_owner_id=None, chunk_size=65536) -> tuple[ArtifactRef, AsyncIterator[bytes]]`
  - `get_ref(artifact_uid) -> ArtifactRef | None` / `delete(storage_key) -> bool` / `purge_expired(now=None) -> int`
- **`BackgroundTaskPool` & `AsyncJobManager`**：
  - `AsyncJobManager(*, task_ledger, artifacts, conversations, broker=None, artifact_ttl_seconds=None, max_concurrency=None, worker_id=None)`
  - `submit(*, handler, task_type, title, payload, ctx, task_uid=None, run_id=None, emit_created_event=True, summary_payload=None) -> AsyncTaskRecord`
  - `wait_for(task_uid)`、`cancel(task_uid)`、`recover_interrupted_on_startup(*, worker_id=None)`、`shutdown(*, grace_seconds=5.0)`。

---

## 3. FastAPI 路由套件 (`fastapi.py`)

`create_fastapi_router(service: AgentSessionService, *, user_resolver: UserResolver | None = None, prefix: str = '', allow_anonymous: bool = True) -> APIRouter`

| 方法与路径 | 说明 | 请求体 / 查询参数 |
|---|---|---|
| `POST /runs` | 启动异步回合并立刻返回 `{conversationUid, runId}` | `StartTurnBody(message, mode='default', conversation_uid=None, hitl_resolution=None, metadata={})` |
| `POST /runs/stream` | 一步直连流式执行并返回 `text/event-stream` | `StartTurnBody` |
| `GET /runs/{run_id}/stream` | 断线续传 SSE 流（附带心跳） | `afterSeq: int = 0`（亦支持 `Last-Event-ID` 头） |
| `POST /runs/{run_id}/cancel` | 请求取消运行中的回合（校验属主） | — |
| `GET /conversations` | 分页获取当前用户会话列表 | `mode`, `groupName`（`alias="groupName"`）, `limit=50`, `offset=0` |
| `POST /conversations` | 预先创建空白会话 | `CreateConversationBody(conversation_uid=None, mode='default', title='新对话', ...)` |
| `GET /conversations/{conversation_uid}` | 获取会话详情与历史 `CanonicalMessage` 列表 | `afterSeq`, `limit` |
| `PATCH /conversations/{conversation_uid}` | 更新会话标题、分组或摘要 | `UpdateConversationBody` |
| `DELETE /conversations/{conversation_uid}` | 删除会话（校验属主） | — |
| `GET /conversations/{conversation_uid}/active-run` | 查询页面刷新恢复所需的活跃 `runId` | — |
| `GET /capabilities` | 获取已注册 `ModeSpec` 与 `Capability` 清单 | — |
| `GET /audits/turns` / `GET /audits/tools` | 分页查询回合与工具审计台账 | 公共：`conversationUid`（`alias="conversationUid"`）, `mode`, `status`, `limit=50`, `offset=0`；`/audits/tools` 另支持 `runId`（`alias="runId"`，`/audits/turns` 不含 `runId`） |
| `GET /tasks` / `POST /tasks/{task_uid}/cancel` | 查询异步任务台账与请求取消任务 | `conversationUid`（`alias="conversationUid"`） |
| `GET /artifacts/{artifact_uid}` | 流式下载交付产物（校验 `owner_id`） | `Content-Disposition` 附件下载 |

---

## 4. 存储、审计、SQLAlchemy 与异常 (`stores.py`, `audit.py`, `scheduler.py`, `sqlalchemy/`, `errors.py`)

- **内存与 SQLAlchemy 双实现仓储 Protocol**：`ConversationStore`、`TaskLedgerStore`、`ScheduleStore`、`AuditStore`（SQLAlchemy 端统一由 `SqlAlchemyStoreSuite.from_engine(...)` 聚合装配）。
- **脱敏工具 (`audit.py`)**：`sanitize_turn_audit(record, sanitizer=None, post_sanitizer=None)`、`sanitize_tool_audit(record, sanitizer=None)`。
- **迁移与 Alembic 工具 (`sqlalchemy/`)**：`build_agent_tables(*, table_prefix='agent_', schema=None, metadata=None)`、`upgrade_agent_schema` / `upgrade_agent_schema_sync`、`get_agent_schema_version`、`render_agent_schema_sql`、`is_agent_table`、`make_alembic_include_object`。
- **Cron 调度 (`scheduler.py`)**：`ScheduledJobRecord`、`ScheduleRunner`、`validate_cron_expr(cron_expr, tz_name='UTC')`、`compute_next_cron_run(cron_expr, after, tz_name='UTC')`。
- **异常列表 (`errors.py`)**：`RuntimeErrorBase`、`RunBusyError`、`RunNotFoundError`、`ArtifactSecurityError`、`TaskConflictError`、`ConversationAccessError`、`RunAccessError`。
