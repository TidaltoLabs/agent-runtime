## 变更摘要

<!-- 简要说明本 PR 的改动目标、影响包（runtime / sqlalchemy / fastapi）与关联里程碑 -->

## 强制门禁自检（PR Checklist）

- [ ] **`O6` 存量兼容开关成对约束**：凡是在 `agent-runtime-sqlalchemy` 新增 `allow_legacy_*` 等存量表兼容开关，已同步在 `agent-runtime.testing` 对应 `verify_*_contract` 提供配对选项并新增集成单测。
- [ ] **无表微内核与 PEP 420 红线**：主包 `tidaltolabs-agent-runtime` 零 `sqlalchemy` / `fastapi` / 云存储 SDK 硬依赖；3 包 `src/tidaltolabs/` 下均无 `__init__.py`。
- [ ] **多方言与并发超时安全**：未在未知方言下盲猜 `"postgresql"`；超时取消与补偿清理不遗留孤儿任务。
- [ ] **向后兼容与文档同步**：遵守 `1.x` 向后兼容纪律，已更新 `CHANGELOG.md` 并通过全 3 包 `pytest` / `ruff` / `mypy --strict`。

## 验证证据

<!-- 粘贴分包 pytest / ruff / mypy 与真基础设施测试结果 -->
