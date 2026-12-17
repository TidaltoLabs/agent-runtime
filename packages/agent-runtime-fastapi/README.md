# tidaltolabs-agent-runtime-fastapi

TidaltoLabs Agent Runtime 的可选 FastAPI 契合包：

- **按端口动态挂载路由**：支持注入 `AgentSessionService` 或 `TurnLifecycleCoordinator` + 按需微端口，未挂载的端口（如 `AuditQueryPort` / `TaskLedgerPort`）不暴露对应接口；
- **完整 OpenAPI 强类型响应模型**：全部 REST 端点均声明 Pydantic v2 `response_model`；
- **安全默认**：`allow_anonymous=False`，未注入 `user_resolver` 时拒绝启动不安全路由。
