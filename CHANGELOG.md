# Changelog

所有重要变更都将记录在本文件中。格式遵循 Keep a Changelog。

## [1.5.1] - 2026-12-30

### 变更
- 全仓锁步升版至 `1.5.1`（单仓 3 个分发包：`tidaltolabs-agent-runtime`、`tidaltolabs-agent-runtime-fastapi`、`tidaltolabs-agent-runtime-sqlalchemy` 同步对齐，全部 `tidaltolabs-agent-*` 跨仓与内部依赖边界统一升至 `>=1.5.1,<2.0`）。
- 本仓无功能代码或破坏性变更，随 `agent-kit v1.5.1` 锁步发版并对齐上游依赖。

## [1.5.0] - 2026-12-30

### 变更
- 全 9 仓锁步升版至 `1.5.0`（单仓 3 个分发包：`tidaltolabs-agent-runtime`、`tidaltolabs-agent-runtime-fastapi`、`tidaltolabs-agent-runtime-sqlalchemy` 同步对齐，跨仓与内部依赖边界统一升至 `>=1.5.0,<2.0`）。

### 新增与架构收敛
- **发版世代熔断守卫（G1 Epoch Guard）**：`CheckpointConflictError` 支持自定义 `code`/`status_code`（默认保持 `CHECKPOINT_CONFLICT`/`409`）；新增纯函数 `is_checkpoint_epoch_compatible` 及 `PinnedCheckpointRef`/`CheckpointRecord`/`RuntimeRoutingPolicy` 非持久化世代兼容字段；`DefaultCheckpointResolver` 支持 `current_app_base_commit`/`current_app_version`/`epoch_mismatch_policy`/`allow_cross_epoch_explicit` 与 `fallback_reason`；`verify_pinned_checkpoint` 新增可选参数 `*, check_epoch: bool = False`；`CheckpointAdminService` 与 FastAPI 管理端路由透传世代兼容注解，`PUT /routing` 跨世代默认返回 `409 CHECKPOINT_STALE_EPOCH`，`forceOverride` 缺 `reason` 返回 `422`。
- **`CheckpointResolver` 协议扩展**：新增公开 `is_superadmin` 与 `lease` 方法，并在 `DefaultCheckpointResolver` 实现。
- **顶层导出补齐（G3）**：主包 `__init__.py` 补导出 `WORKER_COMPLETION_EVOLVE_STAGES`、`is_checkpoint_epoch_compatible` 及新增公开符号。
- **任务派发端口与内置实现（B-P1）**：新增零重依赖 `job_dispatcher.py`，提供 `JobDispatcherPort`、`InProcessAsyncJobDispatcher`、`WebhookJobDispatcher`（防 SSRF/非规范 IPv4/同源/禁重定向/限体长）与 `CallableJobDispatcher`；`create_evolve_admin_router` 新增可选 `job_dispatcher`（显式回调优先）。
- **公共组件上移主包**：`CompositeAuditStore` 上移至主包 `audit.py`，C7 兄弟占位纯规则抽至 `runner/_pairing_rules.py`，SQLAlchemy 子包改为同源复用与兼容重导出。

### 安全与审计修复（R14）
- **SSRF 与路径穿越加固（R14-PY-P0-01 / P1-01）**：`WebhookJobDispatcher` 校验动态 `job_id` 并执行 `quote` 编码，拦截路径穿越、编码穿越与 fragment；非私网模式改为拦截 `not ip_obj.is_global`（覆盖 CGNAT `100.64.0.0/10` 与 `::ffff:100.64.0.1`）；构造期复用 `_validate_ip_addr`（含 `ipv4_mapped` 解包）并统一抛 `ValueError`，运行期 DNS 校验抛 `RuntimeErrorBase(WEBHOOK_SSRF_BLOCKED)`。
- **跨世代特批审计日志（R14-PY-P1-02）**：`CheckpointAdminService.update_routing` 在 `force_override` 跨世代放行时输出单行结构化 `WARNING` 审计日志（去除 `reason`/`actor`/`stale_ids` 换行）。
- **协议签名同步（R14-PY-P2-01）**：同步 `CheckpointResolver.verify_pinned_checkpoint` Protocol 签名（补充 `*, check_epoch: bool = False`）。
- **保留安全头与有界读取（R14-PY-P2-03）**：禁止 `extra_headers` 覆盖保留安全头（`host`/`content-type`/`content-length`/`authorization`/`x-webhook-*`/`x-evolve-*`），并将 `_read_bounded_response` 改为按剩余字节上限 `+1` 有界读取。

## [1.4.1] - 2026-12-30

### 变更
- 全 9 仓锁步升版至 `1.4.1`（单仓 3 个分发包：`tidaltolabs-agent-runtime`、`tidaltolabs-agent-runtime-fastapi`、`tidaltolabs-agent-runtime-sqlalchemy` 同步对齐，跨仓与内部依赖边界统一升至 `>=1.4.1,<2.0`）。

### 新增与修复
- **Worker 完成耗时记录（F5）**：`_evolve_service_helpers.py` 新增 `WORKER_COMPLETION_EVOLVE_STAGES`（`TERMINAL_EVOLVE_STAGES | {"awaiting_review"}`），保持 `TERMINAL_EVOLVE_STAGES` 不变以允许 `awaiting_review` 继续跃迁至终态；`EvolveWorkerService.ingest_run_event` 在进入 `awaiting_review` 时写入 `finished_at`，并在后续事件中保留已有非空 Worker `finished_at` 不被人工审阅时间覆盖。
- **乱序旧阶段守卫（R13 P2-5）**：`EvolveWorkerService.ingest_run_event` 在补齐存量 `awaiting_review`（`finished_at=None`）的时间戳时增加 `event.stage in WORKER_COMPLETION_EVOLVE_STAGES` 守卫，防止乱序旧阶段事件（如 `probing`）回填早于 `started_at` 的 `finished_at`。

## [1.4.0] - 2026-12-30

### 变更
- 全 9 仓锁步升版至 `1.4.0`（单仓 3 个分发包：`tidaltolabs-agent-runtime`、`tidaltolabs-agent-runtime-fastapi`、`tidaltolabs-agent-runtime-sqlalchemy` 同步对齐，跨仓与内部依赖边界统一升至 `>=1.4.0,<2.0`）。

### 新增与架构收敛
- **对象存储协议上移主包（A 刀 #4）**：在 `artifacts/protocol.py` 定义并导出 `ObjectStorageBackend`、`StreamingObjectStorageBackend` 及公共产物键/体积校验函数；`agent-runtime-sqlalchemy/adapters/artifact.py` 改为同源导入并兼容重导出；重构 `ObjectStorageCheckpointArchiveAdapter` 面向协议编程并移除 `_try_method` 字符串探测。
- **纯内存/流化归档与严格单成员 gzip 校验（A 刀 #1）**：`CheckpointArchiver` 新增 `pack_bytes`、`verify_bytes`、`verify_stream`（含压缩流上限与单遍 SHA-256），`ArchivePackResult.archive_path` 支持 `Path | None`；新增 `_gzip_stream._StrictGzipStream` 校验单成员 gzip CRC32/ISIZE/EOF/无尾随垃圾与拼接，配合 `tarfile(bufsize=512)` 拦截对齐 EOF 的异常头块与尾随走私载荷。
- **领域控制服务下沉主包（A 刀 #3）**：新增 `checkpoint_inspector.py`、`_evolve_service_helpers.py` 与 `evolve_services.py`（`CheckpointInspector`、`CheckpointAdminService`、`EvolveWorkerService`），归档检视/下载/上传校验全部走 `verify_bytes` 消除 `/tmp` 临时文件落盘；FastAPI `evolve_admin_handlers.py`、`evolve_worker_handlers.py` 及旧 `handlers.py` 全部改为薄委托，消除旧 `handlers.py` 分叉。
- **`EvolveStateStore` 窄端口与可选 HTTP/SQL 适配**：新增 `evolve_state_ports.py`、`evolve_state_stores.py`（`InMemoryEvolveStateStore`、`ObjectStorageEvolveStateAdapter`）；FastAPI 新增 `evolve_state_routers.py` 支持可选挂载受 `worker_auth_dependency` 保护的 `GET/PUT/DELETE /internal/evolve/state/{namespace}`（默认不挂载 fail-closed）；SQLAlchemy 新增独立第 4 表 `build_evolve_state_table` 与 `MappedSqlEvolveStateStore` / `SqlAlchemyEvolveStateStore`（保留既有 3 表兼容）。

### 安全与契约修复（R12）
- 严格 RFC 9110 条件写校验：新增 `parse_strict_if_match` / `parse_if_none_match` / `parse_strict_expected_etag`，空/空白/弱 ETag/非法引号一律 fail-closed 返回 412；`PUT` 支持原子 `require_exists` 与 `put_state_with_status` 免预读大载荷，并校验 `X-Updated-By` 与 `Content-Type <= 128`。
- 租户归档键隔离：`EvolveWorkerService.register_checkpoint` 归档键纳入 `tenant_scope`（`{rk}/{ts}/{cid}.tar.gz`）并校验三段防路径穿越，存量记录按已保存 `archive_uri` 兼容读取。
- 字节/Unicode 防泄密扫描与输入加固：统一字节级私钥/标记词匹配、容错 UTF-8 与迭代式 JSON Unicode 转义展开（含深度护栏）；`_scan_manifest_forbidden_keys` 改迭代栈拦截超深 JSON 嵌套；`_normalize_member_path` 限制 UTF-8 `<= 1024B` 并拒绝控制字符；`ObjectStorageEvolveStateAdapter._decode_envelope` 强校验完整性并返回重算 ETag。

## [1.3.2] - 2026-12-30

### 变更
- 全 9 仓锁步升版至 `1.3.2`（3 个分发包同步对齐，无功能代码改动）。
- 内部依赖边界统一对齐至 `>=1.3.2,<2.0`。

## [1.3.1] - 2026-12-30

### 正式版补丁说明
- 基于 `v1.3.0` 与 `feat/v1.3.1 @ eabc79c`，全 3 包（主包、`agent-runtime-fastapi`、`agent-runtime-sqlalchemy`）锁步升版发布 **`1.3.1`**，内部与跨仓 `tidaltolabs-*` 依赖下界统一对齐至 `>=1.3.1,<2.0`（纯稳定版依赖，无预发布引用）。

### 修复与增强
- **Worker 演进事件零 DDL Token 细项透传（`agent-runtime-fastapi`）**：
  - `WorkerRunEventBody` 新增可选非负整数 `prompt_tokens`、`completion_tokens`、`cached_tokens`、`reasoning_tokens`（兼容 `camelCase` 与 `snake_case` 别名，负数返回 HTTP 422）。
  - 新增 `mode="before"` 校验器 `_reject_bool_token_counts`，显式拒绝 `bool`（`true`/`false`）作为 Token 细项计数，防止被静默强转为 `0`/`1`。
- **演进摘要保留与 `token_breakdown` 单调合并**：
  - `EvolveWorkerHandlers` 新增 `_merge_token_breakdown` 与 `_as_non_neg_int` / `_extract_and_merge_breakdown`，严守零 DDL 变更（不改动 `checkpoint_tables.py` 与 `EvolveRunRecord`），维持终态不可覆写与跨租户 409 保护。
  - 只要 `existing_summary`、`incoming_summary` 任一为 `Mapping` 或请求体含顶层 Token 细项，均以既有摘要为基底叠加新摘要，避免局部更新抹除 `baseline` 或既有 `token_breakdown`；仅当三者均无有效细项时不强加 `token_breakdown` 键。
  - 统一识别并按单调 `max` 合并 `eval_summary` 中的 `tokenBreakdown` 与 `token_breakdown` 及顶层四个非 `None` 细项，规范收口写入 `token_breakdown` 并移除 `tokenBreakdown` 驼峰别名（含空或仅含无效值的驼峰别名）以避免双键不一致。
- **测试补齐**：新增 `packages/agent-runtime-fastapi/tests/test_v131_token_breakdown_fastapi.py`，覆盖首次写入、单调合并、局部更新保留摘要、双键别名归一化、空别名移除、负数与布尔值 422 校验、终态/跨租户保护及异常历史值防御。

## [1.3.0] - 2026-12-29

### 正式版切正说明（GA）
- 基于 `v1.3.0-rc.2` 与 GA 前 R1–R6 六项零破坏修瑕（`feat/v1.3-ga-polish @ 33009f1`），全 3 包及内部/跨仓依赖锁步切正发布正式版 **`1.3.0`**（纯稳定版依赖 `>=1.3.0,<2.0`，无预发布引用）。

### v1.3.0 核心能力与安全加固汇总
- **无表 Checkpoint 套件与 Pin 校验**：提供 `checkpoint_ports.py`、`checkpoint_stores.py`（`CheckpointLeaseCache`、`StaticDirectoryCheckpointStore`、`InMemory*`、`DefaultCheckpointResolver`）、`checkpoint_archive.py`（确定性 6 项 `.tar.gz` 归档与 TarSlip 防御）及公开模块 `checkpoint_pinning.py`；全链路贯通 Pin-on-Ingress 与 `verify_pinned_checkpoint`（含 HITL 空正文恢复强校验与 HTTP 409）。
- **`CheckpointArchiveStorage` 与对象存储适配**：新增 `checkpoint_archive_storage.py`（`LocalFsCheckpointArchiveStorage`、`ObjectStorageCheckpointArchiveAdapter`），流式 SHA-256 校验与防路径穿越/symlink 保护；R6 为 `open_archive_stream` 协议及双适配器补齐可选 `max_bytes` 流式前置字节上限并在 `resolve_archive_bytes_and_verify` 中透传且兼容无该参数自定义实现。
- **独立管理与 Worker 路由**：`agent-runtime-fastapi` 提供零 Coordinator 依赖的 `evolve_admin_handlers.py`、强鉴权 `evolve_worker_handlers.py`、`evolve_schemas.py` 与 `create_evolve_admin_router` / `create_evolve_worker_router`（兼容主路由 `include_evolve_admin=False` 默认关闭）；保留审批/路由/终态门禁、大小写不敏感泄密扫描、请求体限长（413）及 `overfit_suspected` / `eval_summary` / `timestamp` 持久化。
- **SQLAlchemy 3 表适配器**：`agent-runtime-sqlalchemy` 提供独立 `MetaData` 的 `checkpoint_tables.py`、`MappedSqlCheckpointStore`、`MappedSqlEvolveRunStore` 与默认薄封装；支持 `set_routing` 首次写入 `begin_nested()` + `IntegrityError` 并发回退。
- **R1–R6 GA 前修瑕**：
  - `evolve_routers` 新增 `_attach_pagination_headers`，确保 `response_wrapper` 返回 `Response`/`JSONResponse` 时仍保留 `X-Total-Count` 与 `X-Has-More` 分页响应头。
  - 抽离 `_evolve_inspection_helpers.py`，扩展 `_extract_bundle_surface_map` 覆盖 `guardrails`、`skills`、`lexicon_overlay`、`hook_configs`、`safety_budgets`、`policy_overrides` 等全部声明式顶级段（含大小写变体）生成 `surfaceDiff`。
  - 审阅人显示名服务端提取：新增零 `getattr` 的 `_extract_actor_display_name` 与 `admin_display_name_extractor`，`review_checkpoint` 优先采用服务端显示名（缺失回退 `body.reviewed_by_name`）。
  - 旧 `handlers.py` 的 `list_checkpoints` 探测形参下推 `app_version`（无形参老 Store 回退内存过滤），`_verify_pinned_ref` 复用 `resolver.verify_pinned_checkpoint`。
  - `default_is_superadmin` 补齐裸 `Mapping` 与对象顶层/`principal` 对称性；`DefaultCheckpointResolver` 新增可选 `role_extractor` 并归一化小写角色集合。

## [1.3.0-rc.2] - 2026-12-29

### 新增
- **Checkpoint 归档对象存储与 Pin 校验**：新增 `checkpoint_archive_storage.py`（`CheckpointArchiveStorage`、`LocalFsCheckpointArchiveStorage`、`ObjectStorageCheckpointArchiveAdapter`，流式 SHA-256 校验失配返 HTTP 409，严防路径穿越与 symlink）；新增公开模块 `checkpoint_pinning.py`，并在 `CheckpointResolver` / `DefaultCheckpointResolver` 实现 `verify_pinned_checkpoint`。
- **独立 Evolve FastAPI 路由与处理器**：新增 `evolve_schemas.py`、`evolve_admin_handlers.py`（零 Coordinator 依赖）、`evolve_worker_handlers.py`（独立强鉴权）与 `evolve_routers.py`，提供独立 `create_evolve_admin_router` / `create_evolve_worker_router`，补齐详情/检视/审阅门禁/触发取消及 `X-Total-Count` / `X-Has-More` 分页响应头。
- **SQLAlchemy 3 表适配器**：`agent-runtime-sqlalchemy` 新增独立 `MetaData` 的 3 张参考表（`checkpoint_tables.py`）及 `MappedSqlCheckpointStore` / `MappedSqlEvolveRunStore` 与默认薄封装；拆分 `_checkpoint_lease_cache.py` 与 `_checkpoint_store_helpers.py`。
- **端口模型扩展与分页下推**：`CheckpointStatus` 扩展为 7 态（新增 `approved`），`CheckpointRecord` 增加 `reviewed_by_name`/`archive_sha256`，`CanaryRoutingRule` 增加 `allow_attributes`，`default_is_superadmin` 识别 `super_admin`；`CheckpointStore` / `EvolveRunStore` 下推 `runtime_key=None` 与 `app_version` 过滤并新增 `count_checkpoints` / `count_runs`。
- **`overfit_suspected` / `eval_summary` / `timestamp` 持久化**：`EvolveRunRecord`、`agent_evolve_run` 与 `WorkerRunEventBody` 补齐 `overfit_suspected` 与 `eval_summary`（表列 `eval_summary_json`），兼容 `event_timestamp` 的 `timestamp` 别名并在 `ingest_run_event` 中保留已有值。

### 安全与审计加固（R09）
- **审批、路由与终态门禁**：`_gate_failed` 兼容顶层及嵌套 `gate_verdict.passed` / `gateVerdict.passed` 门禁拦截；`update_routing` 强制校验 `active_checkpoint_id` 与全部 `canary_rules` 目标状态属于 `approved`/`canary`/`active`（否则 HTTP 409）；`ingest_run_event` 增加跨运行时/租户归属校验（409）与终态完全不可变保护。
- **防泄密扫描与请求边界加固**：`/inspection` 与 `CheckpointArchiver` 改为大小写不敏感泄密扫描，覆盖 `EVIDENCE.md`/`manifest.json`/`eval_report.json`、无归档回落分支及 `surfaceDiff`，`create_fastapi_router` 透传 `leak_markers`；补齐 json/multipart 请求体预检限长（413）、无载荷 `archive_uri` 校验（403）、完整 URI 的 prefix/bucket 校验、`_check_no_symlink_chain` 顺序修正、`manifest`/`eval_report` 计入 `maxBytes` 预算、dict actor 安全提取与强制 `admin_actor`、`validate_checkpoint_id` 拒绝末尾 `.` 与 `.lock`。
- **分页与并发修复**：`EvolveWorkerHandlers.list_reviews` 改为分页遍历全部 Checkpoint 并以 UTC datetime 比较 `since`；`MappedSqlCheckpointStore.set_routing` 首次写入使用 `begin_nested()` 捕获 `IntegrityError` 并回退 `UPDATE`。
- 全 3 包与内部/跨仓依赖锁步升版至 `1.3.0rc2`（`>=1.3.0rc2,<2.0`），严守 PEP 420 与零 `getattr` 门禁。

## [1.3.0-rc.1] - 2026-12-29

### 新增与安全加固
- **无表 Checkpoint 端口与存储套件**：新增 `checkpoint_ports.py`、`checkpoint_stores.py`（`CheckpointLeaseCache`、`StaticDirectoryCheckpointStore`、`InMemory*`、`DefaultCheckpointResolver`）与 `checkpoint_archive.py`（固定 6 项确定性 `.tar.gz` 归档与 TarSlip 防御）；全链路贯通 Pin-on-Ingress 与 `testing.py` 契约校验。
- **可选 FastAPI 管理路由**：默认关闭（`include_evolve_admin=False`），开启时强制校验 `admin_auth_dependency` 并挂载 5 个 Checkpoint/Evolve 管理与下载端点。
- **R08 红队加固**：禁止非超管通过 `body.runtimeKey` 越权切运行时（HTTP 403）；HITL 空正文暂停强制持久化 `pinnedCheckpoint` 并强校验 SHA-256（新增 `CheckpointIntegrityError` HTTP 409）；对齐 `CanaryRoutingRule` Pydantic 契约；剥离并强制覆盖 `body.metadata` 伪造溯源三键；`CheckpointArchiver` 加装 `_BoundedRawStream`、流式迭代、PAX 头上限、原子解包与硬链接拒收；管理端点优先取 `admin_actor`；`asyncio.to_thread` 卸荷 `verify()`。
- 全 3 包与内部依赖锁步升版至 `1.3.0rc1`（`>=1.3.0rc1,<2.0`），严守零 `getattr` 门禁。

## [1.2.0] - 2026-12-21

### 正式版切正说明（GA）
- 经两大生产业务宿主（`huanxi-menagement` 与 `big-data-project`）基于 `v1.2.0-rc.3` 联合复验并签字 **`Go for v1.2.0 GA`**，且通过 `agent-kit` `R07` 终局深度自审与三轮双路红队复审（**`PASS · 0 P0 / 0 P1`**），与 `v1.2.0-rc.3` **零业务逻辑差异**锁步切正发布正式版 `1.2.0`（全 3 包）。
- 汇总 `v1.2.0-rc.1 ~ rc.3` 核心演进：`TurnRunnerConfig.timeout_grace_seconds` 双层超时与三态审计栅栏、终态落库超时竞态与 5 路径 `_flush_task` 纳管、占位 metadata 双写/双认/双清、`verify_tool_result_pairing_contract` 默认 `check_placeholder_protection=False`、`InMemoryTurnPorts`/`InMemoryConversationStore`、`RedisStreamBroker` Hash-Tag/Lua 直传 `stream_maxlen`/禁用 `SCRIPT` 回退、`UNKNOWN_DIALECT` 与 `dialect=` 兼容、`ObjectStorageSqlArtifactStore`（对称 `owner_codec`/`base_where`/`fixed_values`/跨属主拒写/TOCTOU/`wait_background_tasks`）、`AgentRuntimeHandlers` 及 FastAPI 首帧超时断连取消修复。

## [1.2.0-rc.3] - 2026-12-21

### 修复与加固
- **`ObjectStorageSqlArtifactStore` 多租户隔离、对称属主校验与双写安全收口（`P0-1` / `P1-7` / `P1-8` / `P2-4`）**：
  - 全路径叠加 `TableMappingSpec.base_where`：`_load_existing_owner`、`_upsert_metadata`（`SELECT`/`UPDATE` 及并发冲突重查）、`_key_exists`、`_load_checked`、`get_ref`、`delete` 与 `purge_expired`（含 `still_alive` 重查）统一叠加 `*self._spec.base_where`，杜绝绕过多租户或软删过滤。
  - 变换型 `owner_codec` 对称校验（`P0-1`）：新增 `_normalize_expected_owner()` 与 `_encode_owner_for_write()`，读写删统一经 `try_encode_owner`（回退 `encode_owner`）对称编码并 Fail-Closed 抛出 `ArtifactSecurityError`。
  - `fixed_values["metadata"]` 与 `UPDATE` 保真（`P1-7`）：`metadata` 仅在 `INSERT` 且未配置 `fixed_values` 时默认补 `{}`，`UPDATE` 排除 `metadata`，避免覆盖固定值或清空 DB 既有元数据。
  - 跨用户同键覆写劫持防护（`P1-8a`）：写对象前先查 `_load_existing_owner()`，属主不匹配（含试图认领无主或去属主）立即 Fail-Closed 拒绝且不污染对象存储；`_upsert_metadata` 的 `UPDATE` 与 `IntegrityError` 并发分支同步附带属主约束与冲突校验。
  - 并发新建 TOCTOU 防误删（`P1-8b`）：补偿删除底层对象前先复查 `_key_exists()`，DB 已存在有效记录（或复查异常）时跳过删除以免误删健康对象。
  - 新增 `wait_background_tasks(timeout=...)`（`P2-4`），支持确定性等待后台补偿任务快照完成。
- **FastAPI 首帧超时后断连清理顺序修复（`P1-5`）**：
  - `agent-runtime-fastapi/_helpers.py` 在 `closing_async_iter(raw_stream)` 内部围绕 `await pending_first_task` 增加内层 `try...finally`，确保先取消并等待首帧任务退出 `raw_stream.__anext__()` 后再调用 `raw_stream.aclose()`，彻底消除 `RuntimeError: aclose(): asynchronous generator is already running` 并保障 `on_disconnect()` 正常执行。
- **终态超时竞态修复与 `_flush_task` 全路径纳管（`P1-1` / `P1-2`）**：
  - `coordinator.py` 与 `runner/turn_runner.py` 增加 `not saw_terminal` / `not session._saw_terminal_frame` 保护；`session._flush_assistant()` 先写 `_final_audit` 再置 `written`；当真实终态帧已落库且非 `TURN_TIMEOUT` 时不再发出矛盾的 `TURN_TIMEOUT` 取消帧或返回 `timed_out=True` 的 Outcome，保持 DB 审计、终态帧与 Outcome 三者严格一致；`coordinator.py` 宽限期内已完成的真实终态帧不再被丢弃。
  - 新增 `TurnRunner._cancel_and_track_flush_task()`，覆盖 `turn_runner.py` 与 `coordinator.py` 全部 5 条外部取消 / `aclose()` 超时路径。
- **Redis 代理兼容与混合 `tool_result` 元数据清理（`P2`）**：
  - `redis_codec.py`：Lua 发布路径直接传入 `stream_maxlen`，且 `compute_xadd_kwargs` 支持 `VAR_KEYWORD`（`**kwargs`）代理客户端。
  - `redis_lua.py`：`script_load` / `evalsha` 遇禁用脚本错误（`unknown command` / `NOPERM` / `AttributeError` / `NotImplementedError`）回退 `eval` 并按客户端弱引用缓存跳过标记。
  - `runner/session.py`：混合 `tool_result` 消息部分项被 `upsert_tool_results` 消费、剩余项回退 `append_messages` 时，精确剥离行级脏占位标记（若仍含占位块则收窄 `placeholderCallIds` 至剩余占位项）。
- **发版校验脚本加固（`P1-9` / `P2`）**：
  - `.github/scripts/release_check.py` 收紧 CHANGELOG 节标题边界正则（防止 `1.2.0` 误匹配 `## [1.2.0-rc.2]`），并静态校验全部 3 个包的 `__init__.__version__ == expected_pep440`。

### 版本
- 全 3 包（主包、`sqlalchemy`、`fastapi`）锁步升版至 `1.2.0rc3`，单仓内部互引升为 `>=1.2.0rc3,<2.0`；外部上游 `tidaltolabs-agent-protocol` / `tidaltolabs-agent-core` 暂保持 `>=1.2.0rc2,<2.0`。

## [1.2.0-rc.2] - 2026-12-20

### 修复与兼容增强
- **跨包占位 metadata 双写/双认/双清（`P1-1`）**：
  - 保持 `TOOL_RESULT_PLACEHOLDER_META_KEY = "placeholder"` 常量值不变（保障 `1.x` 向后兼容）。
  - `ports.py`：`ToolResultUpsertItem.is_placeholder` 同时识别 `"placeholder"` 与 `"is_placeholder"`。
  - `_testing_fakes.py`（`InMemoryToolResultPairingPort`）、`runner/session.py`（`_extract_tool_result_meta`）、`stores/_conversation_pairing.py`（`repair_paused_siblings_in_tx` / `upsert_tool_result_in_tx`）：写入占位态时同步双写 `"placeholder": True`、`"is_placeholder": True` 与 `"result_kind"`；覆写真实结果清除占位态时同步清除两个布尔键；读取判定双认两键（同时保持 `placeholderCallIds` 多块精确隔离不连坐真实兄弟块）。
  - `testing.py`：`verify_tool_result_pairing_contract` 覆写真结果后同时断言 `"placeholder"` 与 `"is_placeholder"` 均已清除。
- **`1.x` minor 向后兼容默认值回退（`P1-2`）**：
  - `testing.py`：`verify_tool_result_pairing_contract` 的 `check_placeholder_protection` 默认值改回 `False`（保证 `1.1.0` 旧适配器直接升级零红灯；完成 `only_if_placeholder` 改造后显式传 `check_placeholder_protection=True` 开启严检）。
- **`ObjectStorageSqlArtifactStore` 落地 `owner_codec`、`fixed_values` 与属主归一化（`P1-3`）**：
  - `adapters/artifact.py`：`save` / `save_file` / `read_bytes` / `open_stream` / `delete` 参数兼容 `str | int | None`（不破坏 `ArtifactStore` 协议 `mypy --strict` 兼容）。
  - `_upsert_metadata()` 中 `owner_id` 经 `self._spec.encode_owner(owner_id)` 编码（`None` 保持 `None`）；`INSERT` 先复制 `dict(self._spec.fixed_values)` 作为底表再合入显式业务列（业务列优先）；`UPDATE` 排除 `created_at` 与创建期非重叠 `fixed_values` 键。
  - `_load_checked()` 与 `delete()` 属主比对统一归一化为字符串（Fail-Closed 抛 `ArtifactSecurityError`）。
- **测试导出与方言参数别名统一（`P2-3`）**：
  - `testing.py` 补重导出 `InMemoryConversationStore` 并加入 `__all__`。
  - `session.py` 为 `SessionFactoryProvider.__init__` 与 `BoundSessionProvider.__init__` 新增可选关键字参数 `dialect: str | None = None`（与 `dialect_name` 均非空且归一化不一致时 Fail-Fast 抛 `ValueError`）。

### 版本
- 全 3 包（主包、`sqlalchemy`、`fastapi`）锁步升版至 `1.2.0rc2`，单仓内部互引对齐为 `>=1.2.0rc2,<2.0`；外部上游 `tidaltolabs-agent-protocol` / `tidaltolabs-agent-core` 暂保持 `>=1.2.0rc1,<2.0`。

## [1.2.0-rc.1] - 2026-12-20

### 新增
- **主包 `tidaltolabs-agent-runtime`**：
  - `ports.py` 新增与 `agent-protocol` 1.2+ 同构的 `ToolResultKind`、`TOOL_RESULT_KINDS`、`DEFAULT_PAUSED_SIBLING_PLACEHOLDER`（中/英文常量）、`TOOL_RESULT_PLACEHOLDER_META_KEY`、`TOOL_RESULT_PLACEHOLDER_REASON_KEY`、`TOOL_RESULT_PLACEHOLDER_CALL_IDS_KEY` 与 `@runtime_checkable class BatchToolResultPairingPort`；`ToolResultUpsertItem` 新增兼容默认字段 `result_kind`、`only_if_placeholder`、`placeholder_reason`、`metadata` 与只读派生属性 `is_placeholder`。
  - `TurnRunnerConfig` 新增 `default_timeout_seconds: float | None = None`、`timeout_grace_seconds: float = 15.0`，并将 `paused_sibling_placeholder` 改为 `str | None = None`（运行时自动按 `app.prompt_catalog.locale` 派生中/英文默认文案，显式传入最高优先）。
  - `RedisBrokerConfig` 新增 `use_hash_tag: bool = False`（开启后 `meta`/`events`/`cancel` 采用 `{run_id}` hash-tag 同槽，兼容 Redis Cluster）。
  - `testing.py` 扩展 `verify_tool_result_pairing_contract(..., check_placeholder_protection=True)` 并新增导出官方测试双打：`InMemoryToolResultPairingPort`、`InMemoryEmptyReplyFallbackPort`、`InMemoryTurnPorts`、`InMemoryObjectStorageBackend`。
- **`tidaltolabs-agent-runtime-sqlalchemy`**：
  - 新增 `adapters/artifact.py`（零云 SDK 依赖）：导出 `ObjectStorageBackend`、`StreamingObjectStorageBackend` 与 `ObjectStorageSqlArtifactStore`（键/体积门禁、先对象后 DB 双写失败补偿删除对象、过期过滤、Fail-Closed 属主隔离、流式回退分块、幂等删除与有界 `purge_expired`）。
  - `session.py` 新增导出 `UNKNOWN_DIALECT = "unknown"`、`normalize_dialect_name` 并升级 `executor_dialect_name(executor, fallback=None, *, explicit_dialect=None)`；`TableMappingSpec`、`EmbeddedAuditOptions`、`MessageCodecTableSpec` 均新增可选字段 `dialect: str | None = None`。
- **`tidaltolabs-agent-runtime-fastapi`**：
  - 新增 `handlers.py` 并从顶层导出路径与信封无关的 `AgentRuntimeHandlers`（封装原 17 个端点纯业务编排逻辑），`router.py` 拆薄至 `< 300 LOC`。
  - `create_fastapi_router` 渐进增强（100% 兼容 `1.1.0`）：新增 `auth_dependency`（原生 `Depends`，与 `user_resolver` 互斥）、`response_wrapper`（跳过 `StreamingResponse` 并自动置 `response_model=None`）、`handlers` 及 7 个子路由开关 `include_runs`/`include_capabilities`/`include_conversations`/`include_hitl`/`include_audits`/`include_tasks`/`include_artifacts`（联动 `CapabilitiesResponse.features`，`include_hitl=False` 时带 `hitl_resolution` 的 `start_turn` 返 400）。

### 修复与重构
- **HITL 结构化占位与批量探测兼容（P1-2 / P1-5）**：`TurnRunner.__init__` 对 `pairing_port` 做 Fail-Fast 校验并缓存批量探测结果；`runner/session.py` 消除无探测直调 `upsert_tool_results`，支持 `LlmMessage.metadata` 透传 `result_kind`/`is_placeholder` 并在 HITL 恢复轮默认传 `only_if_placeholder=True`；`default_upsert_tool_results` 安全探测旧 4 参签名。
- **双层超时治理收口（P1-3）**：兼容 Python 3.10 实现「软超时标记与首次 `cancel()` → 宽限期协作等待 → 硬超时二次 `cancel()` 并移交 `_stray_tasks` 接管异常告警 + 原子栅栏幂等补写 `TURN_TIMEOUT` 审计」三阶段收口；消除 `session.py` 裸 `asyncio.shield(self._flush_assistant())` 孤儿任务，并在 `coordinator.py` 严禁对仍在运行中的异步生成器调 `stream.aclose()`。
- **Redis Cluster `CROSSSLOT` 与显式 `run_id` 原子抢占（P1-1 / P1-6）**：`LUA_PUBLISH_EVENT` 剥离 `EXPIRE active_key`，改为校验 `GET active_key == run_id` 的独立 `LUA_RENEW_ACTIVE_RUN`；显式 `run_id` 改走 `LUA_CLAIM_EXPLICIT_RUN_META` 原子 CAS 抢占防止多 Pod 并发覆盖。
- **`artifacts.py` 拆分与 `.locks/` 安全回收（O2 / P2-5）**：拆薄为 `artifacts/{__init__,protocol,memory,local_fs}.py`（顶层导出 100% 兼容）；`_file_lock_sync` 增加 `fstat`/`stat` inode 校验重锁循环，热路径 `delete` 与 `purge_expired` 不再即时 `unlink` 锁文件，陈旧 `.locks/*.lock` 改为由显式 `gc_idle_locks(max_age_seconds=...)` 安全回收。
- **SQLAlchemy 方言防御加固（P1-4）与 `rc.3` 2 项 P2 修复**：`detect_dialect_name` 增覆盖 `sync_session`/`__wrapped__`/`_proxied`（带环检测）；`SessionFactoryProvider`/`BoundSessionProvider` 未探测方言改用 `UNKNOWN_DIALECT = "unknown"` 并去重告警；`stores/_conversation_pairing.py` 落实结构化占位与 `only_if_placeholder=True` 真结果保护（返回 `True` 防重复追加）；`adapters/message_codec.py` 统一拓扑 A/B 父会话不存在读路径返回 `[]`、写路径抛 `ConversationAccessError`，并将 `setdefault` 改为 `row_vals.get(col) is None` 判定回填。
- **FastAPI 安全与响应头修复（P2-3 / P2-4）**：`user_resolver` 执行纳入 `domain_error_boundary()` 保护；产物下载在 `size_bytes <= 0` 时省略 `Content-Length` 头防止发 0 截断响应体。

### 版本
- 全 3 包（主包、`sqlalchemy`、`fastapi`）锁步升版至 `1.2.0rc1`，内部互引对齐为 `>=1.2.0rc1,<2.0`；外部上游 `tidaltolabs-agent-protocol` / `tidaltolabs-agent-core` 在发版前暂保持 `>=1.1.0,<2.0` 并通过本地 `1.2.0rc1` wheel 隔离联调验证。

## [1.1.0] - 2026-12-20

### 正式版发布（GA）
- 经两大真实业务宿主（`huanxi-menagement` 与 `big-data-project`）基于 `v1.1.0-rc.3` 联合验收并签字确认 **`Go for v1.1.0 GA`**，全 3 包（主包、`sqlalchemy`、`fastapi`）正式由 `1.1.0rc3` 切正发布稳定版 `1.1.0`（PyPI `1.1.0`），跨仓与内部 `tidaltolabs-*` 依赖收敛为 `>=1.1.0,<2.0`。
- 完整能力与破坏性变更汇总见下方 `1.1.0-rc.1`、`1.1.0-rc.2` 与 `1.1.0-rc.3` 条目；本切正提交零业务逻辑改动。

## [1.1.0-rc.3] - 2026-12-20

### 修复
- **`MessageCodecAdapter` 完整落地 `ParentJoinSpec` 双拓扑与 Fail-Closed（P1）**：
  - 新增 `_uses_parent_fk()` 与统一父会话解析 `_resolve_parent_context()`：当子表仅含整型/外部主键 FK 列且无冗余字符串 `conversation_uid` 列时（拓扑 A），自动通过父表解析 `parent_pk`（支持 `id_codec` 与 `owner_codec` 预校验编码），统一将读写/`max_seq`/`count` 的 `WHERE` 切换至 `tbl.c[pj.fk_column] == parent_pk`，并在 `append_messages` 时自动 `setdefault` 回填外键与可选 `user_id`；父会话不存在时读返回 `[]`，写（含空列表带 `user_id`）抛 `ConversationAccessError`；父表 `user_id` 为 `NULL` 或不匹配时严格拒绝。
  - 拓扑 B（子表自带字符串 `conversation_uid` 列、仅借 `parent_join` 查父表属主）修复父表查无此会话（`row is None`）或属主列为 `NULL` 时静默放行的漏洞，统一按 Fail-Closed 抛 `ConversationAccessError`。

### 测试
- 在 `packages/agent-runtime-sqlalchemy/tests/test_m31_pg_safety_and_adapters.py` 新增拓扑 A 外键子表与拓扑 B 缺失父会话 Fail-Closed 回归单测（覆盖 `verify_history_port_contract`、跨用户隔离、空列表带 `user_id` 写入拒绝与自动外键/属主回填）。
- 在 `tests/test_orthogonal_runner_and_mapper.py` 新增 `[c1(pause_hitl), c2(unrun)]` 搭配 `TurnRunner` + `ToolResultPairingPort` 回归单测，覆盖 `c1` 未被误写 `hitl_paused_skip_reason`、`c2` 按 `paused_sibling_placeholder` 补齐与审批恢复后 `c1` 真实结果写回。

### 版本
- 全 3 包（主包、`sqlalchemy`、`fastapi`）锁步升版至 `1.1.0rc3`，跨仓及内部 `tidaltolabs-*` 依赖下界统一为 `>=1.1.0rc3,<2.0`。

## [1.1.0-rc.2] - 2026-12-20

### 破坏性变更
- **全仓 7 个 `>= 10` 参公开构造器彻底规整为不可变 `Config` / `Ports` / `Spec` 对象（零旧扁平兼容参数，全部采用 `@dataclass(frozen=True, kw_only=True)`）**：
  - `TurnRunner.__init__(self, *, app, ports: TurnPorts | None = None, config: TurnRunnerConfig | None = None)`（新增 `runner/config.py`，导出 `TurnPorts`、`TurnRunnerConfig`、`SessionIdentity`、`SessionRunOptions`）；
  - `TurnLifecycleCoordinator.__init__(self, *, broker, runner=None, app=None, ports=None, config=None)`（同时传 `runner` 与 `app`/`ports`/`config` 时显式抛 `ValueError`，彻底消除 18 参双份透传）；
  - `RunnerExecutionSession.__init__(self, runner, *, identity: SessionIdentity, options: SessionRunOptions)`；
  - `RedisStreamBroker.__init__(self, connection: RedisBrokerConnection | None = None, *, config: RedisBrokerConfig | None = None)`，并新增快捷类方法 `from_url(redis_url, *, config=...)`、`from_client(redis_client, *, sub_redis_client=None, config=...)`（新增 `broker/redis_config.py`）；
  - `AsyncJobManager.__init__(self, task_ledger, artifacts, *, conversations=None, broker=None, config: AsyncJobConfig | None = None)`（导出 `AsyncJobConfig`）；
  - `EmbeddedJsonAuditStore.__init__(self, session_provider, spec: EmbeddedAuditTableSpec, *, options: EmbeddedAuditOptions | None = None)`（导出 `EmbeddedAuditTableSpec`、`EmbeddedAuditOptions`）；
  - `MessageCodecAdapter.__init__(self, session_provider, spec: MessageCodecTableSpec, codec: MessageRowCodec)`（导出 `MessageCodecTableSpec`、`MessageRowCodec`）。
- 全 3 包（主包、`sqlalchemy`、`fastapi`）锁步升版至 `1.1.0rc2`，跨仓及内部 `tidaltolabs-*` 依赖下界统一为 `>=1.1.0rc2,<2.0`。

### 新增
- `verify_task_ledger_contract` 新增可选参数 `check_artifact_uid: bool = True`，设 `False` 时仅断言存在非空 `artifact.artifact_uid`，以兼容无独立 `artifact_uid` 列的存量扁平任务表（配合 `allow_legacy_task_uid_artifact_fallback=True`）。
- 同步适配上游 `tidaltolabs-agent-llm>=1.1.0rc2` 的 `LlmRouter(cfg, options=RouterOptions(...))` 测试调用。

## [1.1.0-rc.1] - 2026-12-19

### 破坏性变更
- **删除冗余壳与兼容垫片（`D34` / `C72`）**：物理移除 `service.py`（`AgentSessionService`）、`tidaltolabs.agent_runtime.fastapi` 与 `tidaltolabs.agent_runtime.sqlalchemy`（及空目录），移除覆盖率 `omit`；Web 宿主须直接从规范包导入 `tidaltolabs.agent_runtime_sqlalchemy` / `tidaltolabs.agent_runtime_fastapi` 并直接传入 `TurnLifecycleCoordinator` 与显式窄端口。
- **两层默认值与端口契约收口（`C72`）**：统一 `DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT = False`；`TurnHistoryPort`（`get_recent_messages`/`append_messages`）显式新增 `*, user_id: str | int | None = None` 属主校验参数；`ToolResultPairingPort` 显式声明 `upsert_tool_results`；`ConversationStore` 显式继承 `SummaryPort`；`create_fastapi_router` 移除 `AgentSessionService` 分支并在无表模式下启动期强制校验 `history.get_recent_messages` 支持 `user_id`。
- **M29 / M30 契约适配**：`BeforeStepCallback`/`OnStepPersistedCallback` 改从 `tidaltolabs.agent_core.state` 导入；`to_protocol_table` 将 `exportTicket`/`scopeCode`/`scopeName` 仅在非 `None` 时合入 `metadata`；`EventToFrameMapper.evidence_meta` 移除 `sql_trace` 形参。
- **`MappedSqlTaskLedgerStore` 扁平产物模式默认 Fail-Closed（`C73`）**：未配置/映射 `artifact_uid` 列时拒绝静默丢弃真实 `artifact_uid` 并伪造 `task_uid`（抛 `ValueError`，须显式传 `allow_legacy_task_uid_artifact_fallback=True` 才会回退）。
- **`HitlResolutionBody` 严格校验（`C73`）**：`request_id` 要求非空，拒绝矛盾载荷（`cancel`/`revise` + `approved=True` 或 `confirm` + `approved=False` -> HTTP 422），修正未传 `approved` 时仅 `action == "confirm"` 为 `True`。

### 新增
- **主包新异常与端口**：导出 `TurnTimeoutError`（504）、`RunConflictError`（409）、`ArtifactTooLargeError`（413，继承 `ArtifactSecurityError`）、`BatchToolAuditWritePort`、`ToolResultUpsertItem`、`InMemoryRunBroker.active_run_ids()` 与 `default_upsert_tool_results`。
- **`agent-runtime-sqlalchemy`**：新增 `detect_dialect_name` / `executor_dialect_name` 自动方言探测、`AgentTableBundle.included_suffixes`、`SqlAlchemyStoreSuite.upgrade_schema(..., include=...)`、`tool_post_sanitizer` 全构造入口透传、`MappedSqlTaskLedgerStore` 扁平 `artifact_uid` 逻辑列、`MessageCodecAdapter` 可选属主校验参数与 `tests/test_postgres_infra.py`（`@pytest.mark.infra`）。
- **`agent-runtime-fastapi`**：新增私有 `_helpers.py`（统一 `domain_error_boundary` / `raise_http_for_domain_error` / `stream_sse_response` / `validate_stateless_history_port` / `closing_async_iter`）。
- **基础设施标记**：三包 `pyproject.toml` 统一注册 `infra` pytest marker。

### 修复
- **主包（`C72`）**：
  - `artifacts.py`：`save_file(move=True)` 严格两阶段提交（阶段 2 取消绝不回滚已提交 `target`）、严格拦截 `\x00`/`\`/控制字符、`max_size_bytes`、`WeakValueDictionary` 细粒度锁、`open_stream` 锁内开 fd 消 TOCTOU、`get_ref` 过滤过期/孤儿/损坏记录、`save` `.part`/`.tmp` 原子写盘。
  - SSE 背压与防泄漏：`frames_to_sse_with_heartbeat(..., max_queue_size=256)` 有界队列（取消路径绝不 `put`），全链路包裹 `contextlib.aclosing`。
  - `broker/`（由原 `broker.py` 拆分为 7 文件无环子包）：`RedisStreamBroker` 补齐 `xread` 指数退避、Pub/Sub 跨 Worker 取消频道（订阅后二次 `GET`）、`EVALSHA` + `NOSCRIPT`、`xrange_batch_size` 分段读取、`_conv_by_run` `OrderedDict` LRU、`shutdown` 仅关内部 `_url_client`、`_finalize_redis_run` 终态 3 次失败仍更新 `meta` 状态；`InMemoryRunBroker` 补齐 `deque(maxlen=5000)` + `sent_seq` 安全游标、重复 `run_id` 抛 `RunConflictError(409)` 与 `cancel_grace_seconds`。
  - 其余 P1：`runner/`（拆分为 5 文件无环子包）先判 `handler is None` 再 `pop`、审计监听器实例唯一键 + `weakref.finalize` 自动卸载、统一 `DEFAULT_PERSIST_EMPTY_DELIVERABLE_ASSISTANT = False` 与 `history_limit` 实时传播、`record_timeout_audit` 与准备超时 `TurnTimeoutError`；`scheduler.py` UTC 起点 + 真 DST 往返与重叠小时校验及 `stop(grace_seconds=...)` 显式取消；`async_runner.py` `BackgroundTaskPool._cleanup` 引用比对；`hitl_store.py` 修复 `max_revisions=0` 并复用 `eval_lua_cached`；`src/tidaltolabs/agent_runtime/` 实现 **0 处 `getattr(` / `__getattr__`**。
- **`agent-runtime-sqlalchemy`（`C73`）**：
  - `BoundSessionProvider` 默认 `use_savepoint=True`；全部 9 处冲突/写路径改用 `SAVEPOINT`（`begin_nested()`）或 PG/SQLite 原生 `ON CONFLICT DO UPDATE`（含批量 `record_tool_audits_batch` 批内去重）；`SessionFactoryProvider` / `coerce_session_provider` 默认自动探测方言（含不透明工厂懒回填）；修复 Python 3.10 尾随 `'Z'` 解析 bug。
  - `MappedSqlTaskLedgerStore` & `MappedSqlToolAuditStore` 空串 `owner_id` 防 `int("")` 崩溃，缺失过滤列（`conversation_uid`/`worker_id`/`run_id`/`mode`/`group_name`）全面改 Fail-Closed，`status="interrupted"` 映射 `failed` 时补 `stage == "interrupted"`。
  - `EmbeddedJsonAuditStore` 写路径 PG `FOR UPDATE`、未命中行/缺父记录告警、全维度 SQL `WHERE` / JSON path 下推彻底消除 `LIMIT 500` 跨租户饿死。
  - `MessageCodecAdapter` PG `pg_advisory_xact_lock` + `begin_nested()` + 5 次冲突退避重试。
  - 拆分 `stores.py`（5 文件）与 `adapters.py`（6 文件）+ `_utils.py`，全 `src/` 单文件 `< 800 LOC`。
- **`agent-runtime-fastapi`（`C73`）**：
  - `GET /capabilities` 按 `access_policy` 过滤模式；`POST /conversations` / `POST /runs` / `POST /runs/stream` 先鉴权后建会话（零脏会话）；全 16 路由统一 `domain_error_boundary()`；SSE 断连 `aclose()` 与流内异常脱敏 `event: error` 帧；产物下载增 `X-Content-Type-Options: nosniff` 与分块流 `aclose()`。

### M36a 生产红线闭合与加固（增量）
- **破坏性变更**：
  - `RedisStreamBroker(..., auto_fallback=False)` 默认值由 `True` 改为 **`False`**（Fail-Closed 防多 Pod 脑裂；仅单机开发场景须显式传 `auto_fallback=True`）。
  - `StartTurnBody.metadata` 在入口拒绝保留系统前缀键（`system_prefix_override`、`guard_system_prefix_append`，`casefold` 比较 → HTTP 422）。
  - `SessionFactoryProvider(commit_on_write=False)` 默认抛 `ValueError` 防止退出 session 上下文静默丢写（须显式改用 `BoundSessionProvider` 或传 `allow_uncommitted_write=True`）。
  - `ConversationAdminPort.get_messages` / `InMemoryConversationStore.get_messages` / `SqlAlchemyConversationStore.get_messages` 无游标默认改为返回最新 `limit` 条（按 `seq DESC LIMIT N` 后反转为 `ASC`），并支持 `before_seq` / `after_seq`。
- **修复与加固**：
  - **P0-A（防远程提示词劫持）**：`runner/converters.py` 以 `strip_reserved_metadata_keys` 取代 `with_system_prefix_override`；`TurnRunner` 与 `RunnerExecutionSession` 改为经 `on_context_created` 直接写入受信任字段 `ctx.system_prefix_override`。
  - **P0-D（Thinking 签名与 `reasoningTokens`）**：`llm_messages_to_canonical` 与 `canonical_to_history_dicts` 完整往返保留多段 `thinking` / `redacted_thinking` 签名、`tool_call.signature` 与 `metadata.{thought_signatures, source_model, source_api}`；`TurnAuditRecord`、`to_protocol_usage` 与 `turn_audit` 表（含 `migrations.py` 对旧 v1 表的幂等 `ALTER TABLE` 补列）打通 `reasoning_tokens` / `reasoningTokens`。
  - **P0-E（`circuit_breaker` 终态统一）**：新增 `map_terminal_state` 并统一 `circuit_breaker` 收敛为 `status="error"` / `phase="failed"` / `audit.status="failed"`，且禁止触发空正文兜底。
  - **P0-F（FastAPI 产物/任务路由与 SSE 404/断连取消）**：新增 `GET /tasks/{task_uid}/artifact/download`（严格属主校验并复用流式下载）；新增 `open_sse_response` 对 `RunNotFoundError` 返回 HTTP 404、对 `RunStreamGapError` 返回 HTTP 410；`POST /runs/stream` 断连自动取消后台流任务。
  - **P0-G（长会话游标分页与能力声明）**：`GET /conversations/{conversation_uid}` 新增 `beforeSeq` / `afterSeq` / `limit` 游标参数；`CapabilityFeatures` 新增 `conversations` 并在无表模式明确声明 `false`。
  - **SQLAlchemy 加固**：打通 `TableMappingSpec.id_codec`、`ParentJoinSpec.id_codec` 与 `status_to_db`（`MappedSqlToolAuditStore` 读写补调，`MappedSqlTaskLedgerStore` 去硬编码 `"failed"`）；修复 `EmbeddedJsonAuditStore` 复合主键退化多行覆写；`BoundSessionProvider` 新增任务可重入串行锁与 `mark_closed()` 防后台撞车；抽取 `SqlAlchemyConversationStore._run_write_with_retry` 并有界化 `repair_paused_siblings` / `upsert_tool_result` 批扫（拆出 `stores/_conversation_pairing.py`）。
  - **Redis / 产物 / 调度**：`RedisStreamBroker` 新增 `MAXLEN` 裁剪缺口检测（抛 `RunStreamGapError` 410）；`LocalFsArtifactStore` 新增 `fcntl.flock` 跨进程文件锁（统一收口至 `.locks/` 不污染业务目录）与 O(#scopes) / 有界 `os.scandir`；`ScheduleRunner` 续约失锁取消执行任务，并在 `record_execution` 增加 `worker_id` Fencing 校验；`to_protocol_task_card` 透传 `artifactUid` 与 `metadata`。
  - **模块化瘦身**：拆出 `_artifact_io.py`、`runner/_audit_helper.py`、`broker/_redis_helpers.py`、`stores/_conversation_pairing.py`。

### M37-Fix 盲审修复（增量）
- **`agent-runtime-fastapi`**：
  - `open_sse_response` 在头前探测期发生取消或异常（除已显式映射的 404/410 外）时，通过 `asyncio.shield` 触发 `on_disconnect()` 杜绝孤儿后台 Run，并将非 404/410 领域异常与未知内部异常映射为标准脱敏 HTTP 响应；
  - `CreateConversationBody` / `UpdateConversationBody` 复用 `_check_reserved_metadata_keys` 拒绝保留系统提示词覆盖键。
- **主包（`tidaltolabs-agent-runtime`）**：
  - `broker/redis_codec.py`：当 `after_seq > 0` 且 `stream_key` 因 TTL/MAXLEN 被淘汰为空、但 `meta` 仍存在且 `last_seq > after_seq` 时显式抛出 `RunStreamGapError`（HTTP 410）；
  - `mapper.py`：`to_protocol_chart()` 完整保留 `height`、`aspectRatio`、`yamlFence`、`metadata`（兼容 snake_case 入参），并在 `chartType == "mermaid"` 且缺失/空白 `diagramCode` 时自动从非空 `option.code` 提升；
  - `scheduler.py`：`ScheduleRunner` 在异常/成功写回分支传入 `now=None if now is None else cur` 并检查 `record_execution` 返回值，为 `False` 时记录 `logger.warning` 告警。
- **`agent-runtime-sqlalchemy`**：
  - `SqlAlchemyScheduleStore.renew_due_lock` 与带 `worker_id` Fencing 的 `record_execution` 在 `now=None` 且方言为 PostgreSQL 时改用 DB 服务端时间（`sa.func.now()`），SQLite 及显式传入 `now` 场景保持兼容。

## [1.0.0] - 2026-12-19

- **正式版 GA 发布**：全 3 包（主包、`sqlalchemy`、`fastapi`）基于 `v1.0.0-rc.3` 正式升版至 `1.0.0`（PyPI `1.0.0`），内部依赖统一为 `>=1.0.0,<2.0`。
- 修复 `tests/test_coordinator_compaction_and_hitl.py` 兼容 Python 3.10 `asyncio.TimeoutError`。

## [1.0.0-rc.3] - 2026-12-19

- `AsyncTaskRunner`：在 `complete_task` 确认 `succeeded` 后隔离 `delivery_message_builder` + `append_delivery_message_atomic` 异常，避免交付卡片写入失败误入 `fail_task` / `status="failed"` 分支。
- `MappedSqlToolAuditStore`：`_build_insert_values` 将整型自增主键跳过判定提前至 `id_codec` 之前，避免 `message_uid -> message_id` 编解码器误覆盖自增主键；新增 `max_scan_rows: int = 5000` 硬上限保护内存过滤窗口。
- 全 3 包收紧 `httpx>=0.27,<1.0`；全 8 仓锁步对齐 `v1.0.0-rc.3`（PyPI `1.0.0rc3`）。

## [1.0.0-rc.2] - 2026-12-19

- 新增 `ToolResultUpsertItem` 与 `TurnRunner` 可选批量 `upsert_tool_results` 适配（兼容 `Sequence[bool] | bool | None` 与异常降级）。
- `sanitize_tool_audit` 与 `InMemoryAuditStore` 支持 `post_sanitizer` / `tool_post_sanitizer`；`ArtifactStore.delete` 全实现补齐可选 `expected_owner_id` 属主隔离。
- `AsyncJobManager` 防止空 `message` 覆盖 `progressMessage`，新增 `delivery_message_builder`/`failure_message_builder`/`error_formatter`（含异常隔离与日志）。
- `testing.py` 新增 `verify_artifact_store_contract` 与 `assert_tool_result_pairing_port_batch_contract`。
- `agent-runtime-sqlalchemy`：查询/过滤路径新增 `try_encode_owner` Fail-Closed；`MappedSqlToolAuditStore` 支持 `post_sanitizer`/`row_enricher`、自增整型 PK 跳过 `audit_uid` 写入、`list_tool_audits` 有界窗口 + PK tie-breaker；`EmbeddedJsonAuditStore._decode_payload` 回填 `mode_column`/`conv_col`/`user_col`。

## [1.0.0-rc.1] - 2026-12-18

### `agent-runtime` 3 包 RC1 API 冻结与加固（`1.0.0rc1`）
- **`TurnRunOutcome.timed_out` 与总墙钟超时覆盖**：`TurnRunner.run_turn(timeout_seconds=...)` 用统一单调 `deadline` 覆盖 `prepare_turn` + 执行流，超时产生 `cancelled=True, timed_out=True` 并在 `TurnAuditRecord` 记录 `TURN_TIMEOUT`（对比用户取消 `timed_out=False`）；
- **`TurnLifecycleCoordinator.start_turn` 对齐**：补齐 `timeout_seconds: float | None = None` 并收紧 `on_context_created` 类型注解为 `AgentContext`；
- **三大无表微内核窄端口契约测试套件**：`testing.py` 增强 `verify_tool_result_pairing_contract` 并新增 `verify_empty_reply_fallback_contract` / `verify_turn_context_loader_contract`；
- **打包与垫片冻结**：为 `agent-runtime-fastapi` 与 `agent-runtime-sqlalchemy` 补齐 `py.typed`，明确 `tidaltolabs.agent_runtime.sqlalchemy` 垫片在 `1.x` 静默兼容；内部依赖统一收紧为 `>=1.0.0rc1,<2.0`。

## [1.0.0-beta.12] - 2026-12-18

### `agent-runtime` 微内核、`EventToFrameMapper` 与 `agent-runtime-sqlalchemy` 增强（全 3 包锁步 `1.0.0b12`）
- **`TurnRunner` & `TurnLifecycleCoordinator` 架构打磨**：
  - `PreparedTurn.system_prefix_override` 仅注入 `ctx.metadata["system_prefix_override"]`，不再同时写死 `TurnSpec.system_prompt_override`，避免静默遮蔽 `PreTurnGuardHook` 对系统提示词的动态追加；
  - 新增 `dedupe_paired_tool_results: bool = True` 防止 `pairing_port` 与 `on_step_persisted` 对 `tool_results` 双写；
  - `TurnRunOutcome` 新增 `used_default_empty_reply: bool = False` 精确区分模型直出 / 复用历史纯正文 / 触发默认兜底三种收口来源；
  - `TurnRunner.run_turn` 新增 `timeout_seconds: float | None = None` 墙钟超时保护（兼容 Python 3.10，`frame_consumer` 挂起取消统一归口 `cancelled` 并拦截 `NaN`），`on_context_created` 支持同步与异步回调，`TurnLifecycleCoordinator` 同步透传属性与参数；
- **`EventToFrameMapper` & 契约测试增强**：
  - 补齐全部 19 类 `ALLOWED_EVENTS` 强类型帧工厂方法，`to_protocol_table` 兼容 `spaceCode`/`space_code`/`spaceName`/`space_name` 别名，`map_finish_reason` 与 `done()` 支持 `reason_overrides`；
  - `verify_audit_store_contract` 新增 `conversation_uid`、`run_id` 与 `check_audit_uid` 参数，适配模式 B 内嵌消息表与无 `audit_uid` 存量表；
- **批量审计与 `agent-runtime-sqlalchemy` 增强**：
  - 新增并导出 `ToolAuditWritePort` 与 `record_tool_audits_batch` 统一降级助手；`InMemoryAuditStore`、`SqlAlchemyAuditStore`、`MappedSqlToolAuditStore`、`CompositeAuditStore` 全面实现单事务批量插入（`MappedSqlToolAuditStore` 按有序异构键签名分段插入并缓存父会话外键，仅查 1 次父表）；
  - `MappedSqlToolAuditStore` 新增 `status_resolver`、无 `status` 列内存精确过滤切片与 `Integer` 型 `ok` 列读写对称适配；`EmbeddedJsonAuditStore._decode_payload` 在 JSON 缺省时从消息行 `created_at` 列回填时间；
- 对齐 `agent-protocol` / `agent-core` 与仓内子包依赖下界至 `>=1.0.0b12`。

## [1.0.0-beta.11] - 2026-12-17

### `agent-runtime` 微内核与 `agent-runtime-sqlalchemy` 修复（全 3 包锁步 `1.0.0b11`）
- **`TurnRunner` & `TurnLifecycleCoordinator` 宿主接入闭环**：
  - `TurnLoadRequest` / `PreparedTurn` / `TurnRunOutcome` 新增 `context_window`、`micro_compact_trigger_tokens`、`overflow_hard_limit_tokens`、`fallback_since` 与 `metadata`（回传最终 `ctx.metadata`）；`run_turn` / `stream_turn` / `stream_prepared_turn` 支持 per-turn `llm` 与 `on_context_created`；
  - `_flush_assistant()` 补齐 `is_refused` 判定禁止拒答触发空正文兜底，新增 `persist_final_assistant` 与 `persist_empty_deliverable_assistant` 双正交开关（`TurnRunner` 默认 `False` 保护 C7 配对，`TurnLifecycleCoordinator` 默认 `True` 并透传属性代理及 `start_turn` 的 `llm`/`fallback_since`）；
- **`tidaltolabs-agent-runtime-sqlalchemy` 存量表 P0 修复**：
  - `EmbeddedJsonAuditStore` 经 `ParentJoinSpec` 同步投影 `_parent_user_id` 回填缺失/空白 `user_id`（兼容 `user_id=0`），`record_turn_audit` 强制经父表外键收口且空 `conversation_uid` 时 Fail-Closed 跳过；
  - `TableMappingSpec.encode_id` 正式接线 `id_codec`，在 `MappedSqlToolAuditStore.record_tool_audit` 按非字符型列转换 `message_uid`/`audit_uid`；
  - `MappedSqlTaskLedgerStore.mark_interrupted_running_tasks` 补写 `stage="interrupted"`，与 `fail_task` 状态推导一致；
- 对齐 `agent-protocol` / `agent-core` 与仓内子包依赖下界至 `>=1.0.0b11`。

## [1.0.0-beta.10] - 2026-12-17

### A08 正交微内核与自有表同构 P0 修复（全 3 包统一升版 `1.0.0b10`）
- **`tidaltolabs-agent-runtime` 四轴正交无表微内核**：
  - 拆分出纯执行核 `TurnRunner`（`run_turn` / `stream_turn` / `prepare_turn` / `stream_prepared_turn` -> `TurnRunOutcome`），支持零 `RunStreamBroker`、零 DB、零 Web 框架直驱运行，适用于 IM 事件网关等常驻非 HTTP 宿主；`TurnLifecycleCoordinator` 重构为 `TurnRunner + RunStreamBroker` 组合壳；
  - 抽离可插拔窄端口 `TurnContextLoader` / `CanonicalHistoryLoader`（透传自定义历史断点、预算覆写）、`ToolResultPairingPort`（HITL 暂停 `repair_paused_siblings` 与恢复原地 `upsert_tool_result` 配对）、`EmptyReplyFallbackPort`（严格排除取消场景并支持排除 `tool_calls` 中间独白行）与 `FrameConsumer`；
  - 新增 `EventToFrameMapper`（`agent-core` SSE 帧标准映射）与 `RunStreamBroker.subscribe_frames()` 强类型订阅接口；修复 `TurnRunner` 阶段切换清空残留 `blocked tool_call_id` 集合至 `{"call_llm", "reconcile", "route", "act_tools"}` 并统一 `paused_sibling_placeholder` 默认提示。
- **`tidaltolabs-agent-runtime-sqlalchemy` 存量表 P0 四项闭环**：
  - `EmbeddedJsonAuditStore` 新增 `base_where`、`primary_key_column`（精准按主键更新，杜绝同 `run_id` 多行误覆写）、`by_alias` 开关与 `before_write_json` 钩子；
  - 全系列适配器依据列 `timezone` 属性自动适配 naive / aware UTC `datetime`（兼容 `asyncpg` + `TIMESTAMP WITHOUT TIME ZONE`）；
  - `TableMappingSpec` 与 `EmbeddedJsonAuditStore` 新增声明式 `ParentJoinSpec` 外键父子表关联与 fail-closed 租户属主隔离；
  - `MappedSqlTaskLedgerStore` 补齐 `started_at`/`finished_at`/`expires_at` 与方法级 `owner_id` 校验，并新增 `CompositeAuditStore` 门面通过契约套件验证。
- **`tidaltolabs-agent-runtime-fastapi`**：随全仓锁步升版至 `1.0.0b10` 并对齐 `tidaltolabs-agent-runtime>=1.0.0b10`。

## [1.0.0-beta.9] - 2026-12-17

### 架构拆分与无表微内核
- **单仓三包拆分**：将原单体 `tidaltolabs-agent-runtime` 拆分为三个锁步统一版本号的 PyPI 发行包：
  - `tidaltolabs-agent-runtime`：无表微内核，零 `sqlalchemy`/`fastapi` 硬依赖，新增 `ports.py`（细分窄端口与扩展钩子）、`coordinator.py`（`TurnLifecycleCoordinator` 生命周期编排核）、`hitl_store.py`（从 plugins 迁入 `HitlDraftStore`/`InMemoryHitlDraftStore`/`RedisHitlDraftStore`）、`testing.py`（通用端口契约测试套件），并优化 `compute_next_cron_run` 按字段步进跳表算法。
  - `tidaltolabs-agent-runtime-sqlalchemy`：独立包，承载 `AgentTableBundle`、Migrations、Alembic 零冲突守卫、三模式自有表同构适配器（`adapters.py`，含 `put_optional` 与 `EmbeddedJsonAuditStore` 非 audit 行防护）及标准 SQLAlchemy 存储套表。
  - `tidaltolabs-agent-runtime-fastapi`：独立包，承载 `create_agent_runtime_router`、`create_hitl_confirm_router` 与 HTTP 请求/响应 Pydantic Schemas。
- **扩展钩子增强**：`AsyncJobManager` 支持 `credential_provider` 与 `task_event_listener`；`TurnLifecycleCoordinator` 与 `AgentSessionService` 支持 `shutdown()` 优雅停机。

## [1.0.0-beta.8] - 2026-12-15

### 新增与修复
- **分布式 Broker 懒解析与不锁死降级（`broker.py`）**：
  - `RedisStreamBroker` 不再在 `__init__` 期急切求值 `redis_provider()`/`sub_redis_provider()` 或永久锁死 `_using_fallback`；支持同步与异步 `redis_provider` 运行期按需解析与断线恢复，并按客户端对象惰性缓存 `xadd` 参数与维护半途降级 `run_id` 追踪；
  - `RunMeta` 新增通用 `metadata: dict[str, Any]` 字段并在 Redis Hash 持久化（兼容缺省与损坏 JSON 的旧 Hash），`AgentSessionService.start_turn` 透传请求 `metadata`；
  - `RedisStreamBroker` 新增动态 `ttl_provider` / `active_ttl_provider`；
  - 新增 `RunAccessError(403)` 异常，为 `RunStreamBroker.cancel_run(run_id, *, user_id=...)`、`AgentSessionService.cancel_run` 与 FastAPI 路由补齐可选属主校验。

## [1.0.0-beta.7] - 2026-12-14

### 新增与加固
- **零内存大文件交付与原子双清理（`async_runner.py` / `artifacts.py`）**：
  - `AsyncJobManager._run_job()` 按 `ArtifactResult.is_file_backed` 分流调用 `ArtifactStore.save_file(..., move=result.delete_source_after_save)`；在 `finally` 块通过 `asyncio.shield` 执行未成功删除孤儿对象 + 兜底清理本地临时文件（覆盖外部对象存储 `save_file` 异常/取消竞态）；
  - `LocalFsArtifactStore.save_file()` 反置安全校验至 `stat` 之前，改用 `.part` + `.meta.json.tmp` + `os.replace` 原子落盘（绝不在写元数据前删除源文件）；`InMemoryArtifactStore.save_file()` 文件 I/O 移至 `asyncio.to_thread` 避免阻塞事件循环。

## [1.0.0-beta.6] - 2026-12-14

### Breaking Changes & Cleanup
- **Decision 2A（移除原始文本流遗留实现）**：删除 `raw_broker.py`（`RedisRawStreamBroker`、`RawRunnerFactory`、`format_raw_sse_frame`、`parse_raw_sse_frame`），全栈统一采用 SSE v1 强类型 `RunStreamBroker` / `RedisStreamBroker`，并将 `subscribe_sse()` 与 `frames_to_sse_with_heartbeat()` 纳入公开契约；
- **Decision 3B（SQLAlchemy Schema 1.0 基线压平）**：`AGENT_SCHEMA_LATEST_VERSION` 压平为 `1`，移除 `_apply_v2_migration()`、历史回填补丁、冗余索引 `ix_{prefix}msg_conv_task` 及 `sqlalchemy/stores.py` 中 `row.get()` 列兜底；
- **C38 / 接缝收口**：
  - 新增并导出 `RedisDispatchPayloadStore`（`SET EX` + `GETDEL`/Lua 原子消费，无客户端时降级 `InMemoryDispatchPayloadStore`）；
  - `AgentSessionService` 切换至 `app.registry.add_audit_listener(..., key=...)`、`await app.dispatch_payload_store.pop(...)` 与 `app.kernel.stream_turn(...)`，并统一只消费 `camelCase` 遥测字段；
  - `AsyncJobManager` 内部委托复用 `BackgroundTaskPool` 并自动向异步任务的 `AgentContext` 注入 `is_cancelled_fn`；`RedisStreamBroker.__init__` 一次性缓存 `xadd` 参数签名；清除 `fastapi.py` / `async_runner.py` / `service.py` / `scheduler.py` 5 处鸭子签名反射。

## [1.0.0-beta.4] - 2026-12-13

### Added & Changed
- **FastAPI 多轮 HITL 透传与敏感载荷隔离（C17/C18）**：`HitlResolutionBody` 新增可选 `selected_option_id=""`、`action`、`custom_input` 并完整透传至内核；`AsyncJobManager.submit()` 新增 `summary_payload` 分离公开摘要与服务端完整执行载荷，`AgentSessionService` 消费 `app.pop_dispatch_payload()` 避免受保护字段写入任务账本；
- **Broker 锁原子性与服务可靠性（C24）**：修复 `RedisRawStreamBroker` 启动失败锁回滚、终态先清锁再发帧、`asyncio.shield` 收尾与内存分支 `deadline`/`stream_maxlen`；`AgentSessionService` 将 `maybe_compact_history` 异步非阻塞化并按会话串行，修复监听器去重与 `tool_call_count`/`subagent_count` 统计；
- **账本 CAS 冻结与审计脱敏**：内存与 SQLAlchemy `TaskLedgerStore` 全面实现 5 终态（含 `interrupted`/`expired`）CAS 单调冻结；`sanitize_turn_audit` 补齐脱敏字段与 `post_sanitizer` 钩子；消息读取在 `metadata["seq"]` 暴露序号。

## [1.0.0-beta.3] - 2026-12-13

### Added & Changed
- 核心依赖升级对齐 `tidaltolabs-agent-protocol>=1.0.0b3` 与 `tidaltolabs-agent-core>=1.0.0b3`，随 `TidaltoLabs/agent-kit` 全生态统一发布 `v1.0.0-beta.3`（PEP 440 `1.0.0b3`），服务实现与 Schema v2 与 `v1.0.0-beta.2` 保持一致；
- CI `release.yml` 将 PyPI OIDC `attestations` 从 `false` 恢复为 `true`（消除 `Loss of provenance`），并为 wheel 隔离烟雾测试增加 `--refresh`。

## [1.0.0-beta.2] - 2026-12-13

### Added & Changed
- 核心依赖升级对齐 `tidaltolabs-agent-protocol>=1.0.0b2` 与 `tidaltolabs-agent-core>=1.0.0b2`；
- **SQLAlchemy Schema v2 与并发事务修复（`sqlalchemy/` / `stores.py`）**：
  - `AGENT_SCHEMA_LATEST_VERSION` 升级至 `2`（提供 `v1 -> v2` 幂等迁移，迁移前自动去重历史 `(conversation_uid, task_uid)` 重复记录）；新增 `uq_{prefix}msg_conv_task` 部分唯一索引、`{prefix}async_task.{owner_id, worker_id}`、`{prefix}scheduled_job` `ix_{prefix}sched_owner_next` 与 `{prefix}turn_audit.{phase, transition_count}`；
  - `ConversationStore` 新增 `get_recent_messages(limit, before_seq)` 修复长对话历史截断失忆；`SqlAlchemyConversationStore` 按方言启用 PG `with_for_update()` 行锁及 SQLite 并发事务锁 + 重试退避，消灭 `MAX(seq)` 并发撞库；`create_conversation` 发现属主不匹配抛出 `ConversationAccessError(403)`；
- **会话引擎与审计修复（`service.py` / `async_runner.py`）**：
  - 移除硬编码 `valid_phases` 补丁，直接消费 12 态 `TurnFrameAccumulator`；`_canonical_to_history_dicts` 完整保留 `thinking`/`tool_call`/`tool_result`/`image` 结构块并默认启用步级落库；
  - `start_turn()` 改为先抢占 `broker` 活跃锁再落库用户消息，409 冲突零污染历史；`ensure_conversation()` 禁止覆盖属主；`finally` 中通过 `asyncio.shield` 保护 `_flush_assistant()` 并记录告警日志；`_build_turn_audit()` 精确区分 `refused` / `streaming` / 未捕获异常，完整落库 `phase` 与 `transition_count`；`shutdown()` 注销工具审计监听；
  - `AsyncJobManager` 补齐 `owner_id`/`worker_id` 多节点隔离，获取信号量后再置为 `running`，停机取消正确落为 `interrupted`；
- **多租户安全、Broker 与 I/O 加固（`fastapi.py` / `broker.py` / `raw_broker.py` / `artifacts.py` / `scheduler.py`）**：
  - `fastapi.py` 新增 `allow_anonymous` 开关与未配置 `user_resolver` 启动告警、`GET /tasks` 下推 `owner_id` 过滤、`POST /tasks/{uid}/cancel` 强制检验无会话任务属主、`DELETE /conversations/{uid}` 同步取消活跃运行、`GET /capabilities` 改调 `app.list_modes()` / `list_capabilities()`、`Last-Event-ID` 续流支持与产物 `StreamingResponse` 流式下载；
  - `InMemoryRunBroker` 增加 TTL 淘汰清理；`RedisStreamBroker` 补齐 `xadd maxlen`、Pipeline 批写、防 `_save_meta` 覆写并发 `last_seq`、`is_cancelled` 200ms 本地节流、协作式优雅取消、`shutdown()` 下发 `RUN_INTERRUPTED(retryable=True)` 与尾态即时退出；`RedisRawStreamBroker` 改用 `_LUA_ACQUIRE_ACTIVE_RUN` 原子 Lua 锁；
  - `LocalFsArtifactStore` 全量磁盘读写通过 `asyncio.to_thread` 执行并对无主产物 `fail_closed`；`ScheduledJobRecord` 移除反序列化全量暴力 Cron 扫描并修复 `5-7` 周日截断 Bug，`ScheduleRunner` 增加运行期 lease 续租防重入，导出 `validate_cron_expr`。

## [1.0.0-beta.1] - 2026-12-13

### Added & Changed
- 核心依赖升级对齐 `tidaltolabs-agent-protocol>=1.0.0b1` 与 `tidaltolabs-agent-core>=1.0.0b1`；
- `AgentSessionService` 在轮次落库时同步将 `done.telemetry` 中的状态机终态 `phase` 与全链路 `transitions` 跃迁轨迹写入持久化 `TurnSnapshot`（支持预发布标签 `v1.0.0-beta.1` 自动发布流水线）。

## [0.5.0] - 2026-12-13

### Added & Changed
- 核心依赖升级对齐 `tidaltolabs-agent-protocol>=0.5.1` 与 `tidaltolabs-agent-core>=0.8.0`；
- `AgentSessionService.start_turn()` 新增可选 `is_cancelled`、`before_step` 与 `on_step_persisted` 参数，并自动将 `broker.is_cancelled(run_id)` 与外部 `is_cancelled` 组合透传至 `app.run_turn()`，打通后台运行的取消信号与步级落库/注入钩子。

## [0.4.0] - 2026-12-11

### Added & Changed
- 核心依赖升级对齐 `tidaltolabs-agent-protocol>=0.4.0` 与 `tidaltolabs-agent-core>=0.5.0`；
- 新增标准化可观测审计端口 `AuditStore` 与 `InMemoryAuditStore`（内置 `TextSanitizer` 敏感凭据/键名脱敏：`sanitize_turn_audit`、`sanitize_tool_audit`）；
- 新增可选 `sqlalchemy` extra（`tidaltolabs.agent_runtime.sqlalchemy`）：
  - 基于**独立 `MetaData`** 定义 7 张标准化 Core 套表（`{prefix}schema_version`、`{prefix}conversation`、`{prefix}message`、`{prefix}async_task`、`{prefix}scheduled_job`、`{prefix}turn_audit`、`{prefix}tool_audit`）；
  - 提供独立版本迁移 `upgrade_agent_schema()` / `upgrade_agent_schema_sync()`（PG 自动带 `pg_advisory_xact_lock`）、`get_agent_schema_version()` 与离线 DDL 导出 `render_agent_schema_sql()`；
  - 提供宿主业务 Alembic 零冲突守卫 `make_alembic_include_object()` 与 `is_agent_table()`，使业务自己的 `alembic_version` 与 `--autogenerate` 对 Agent 套表完全无感知；
  - 提供 `SqlAlchemyConversationStore`、`SqlAlchemyTaskLedgerStore`、`SqlAlchemyScheduleStore`、`SqlAlchemyAuditStore` 与一站式 `SqlAlchemyStoreSuite`；
- `AgentSessionService` 支持可选 `audits: AuditStore`，每轮自动聚合 `TurnFrameAccumulator` 生成与前端同构的 `TurnSnapshot` 写入 assistant `CanonicalMessage.metadata["turnSnapshot"]`（覆盖 HITL 暂停及纯产物/图表回合），并同步沉淀 `TurnAuditRecord` 与通过 `ToolRegistry.add_audit_listener` 自动捕获的 `ToolAuditRecord`；
- `create_fastapi_router` 补齐与 `@tidaltolabs/agent-client@0.4.0` 全量对齐端点：`POST /runs/stream`、`GET/POST /conversations`、`GET/PATCH/DELETE /conversations/{conversation_uid}`、`GET /capabilities`、`GET /audits/turns`、`GET /audits/tools`。

## [0.3.0] - 2026-12-11

### Added & Changed
- 对齐 `tidaltolabs-agent-protocol>=0.3.0` 与 `tidaltolabs-agent-core>=0.4.0`；
- `RedisStreamBroker` 吸收 `RedisRawStreamBroker` 生产特性：`sub_redis_client` / `redis_provider` 独立订阅连接注入、`XREAD BLOCK` 流式阻塞消费、空闲 `: ping\n\n` 心跳 `subscribe_sse()`、首帧 `run_started` 延迟绑定 `conversation_uid` 及终态落流前置解锁（含 3 次退避重试）；`InMemoryRunBroker` 同步对齐 `subscribe_sse()`；
- `AgentSessionService` 新增消费 `content_reset` 清理暂存分片（防重写脏草稿入库），`stream_sse()` 优先委派 `broker.subscribe_sse()`；
- `ArtifactStore`（`InMemoryArtifactStore` & `LocalFsArtifactStore`）新增大文件零拷贝流式读写方法 `save_file()` 与 `open_stream()`；
- `ScheduledJobRecord` 与 `ScheduleRunner` 新增 `cron_expr` + `timezone` 支持与标准 5 段 Cron 计算函数 `compute_next_cron_run()`。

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
