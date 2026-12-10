# AGENTS.md — agent-runtime

本仓库属于 `TidaltoLabs/agent-kit` 生态的 **L1 Runtime 基础设施包**（`tidaltolabs-agent-runtime`），与总仓约定保持一致：

1. **命名空间规范（PEP 420）**：`src/tidaltolabs/` 下严禁放置 `__init__.py`，仅在 `src/tidaltolabs/agent_runtime/` 下组织模块。
2. **代码注释与交互规范**：所有注释、Docstring、提交信息与文档强制使用简体中文。
3. **存储解耦**：本包通过 `Protocol` 定义五大运行时端口并提供轻量内存 / 本地文件系统 / Redis Stream 实现；禁止强绑定特定 Web 框架或 ORM 数据库驱动。
4. **验证命令**：
   - `uv run --extra dev ruff check .`
   - `uv run --extra dev mypy src tests`
   - `uv run --extra dev pytest --cov=tidaltolabs.agent_runtime --cov-fail-under=85 -q`
