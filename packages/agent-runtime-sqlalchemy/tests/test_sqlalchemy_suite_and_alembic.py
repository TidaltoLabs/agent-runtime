"""SQLAlchemy 2.0 标准化 7 表套表、独立版本演进及宿主 Alembic 零冲突守卫单测。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Integer, String, create_engine, inspect, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from tidaltolabs.agent_core import (
    AgentContext,
    AgentRuntimeApp,
    ModeSpec,
    ToolResult,
    local_tool,
)
from tidaltolabs.agent_llm import LlmKitConfig, LlmRouter, ModelSpec, ProviderConfig, RouterOptions, SlotBinding
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    CanonicalMessage,
    TextBlock,
    ToolAuditRecord,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime import (
    AsyncJobManager,
    InMemoryArtifactStore,
    InMemoryRunBroker,
    ScheduledJobRecord,
    TurnLifecycleCoordinator,
    TurnPorts,
)

from tidaltolabs.agent_runtime_sqlalchemy import (
    AGENT_SCHEMA_LATEST_VERSION,
    AGENT_TABLE_SUFFIXES,
    SqlAlchemyStoreSuite,
    is_agent_table,
    make_alembic_include_object,
    render_agent_schema_sql,
    upgrade_agent_schema,
    upgrade_agent_schema_sync,
)


def _sse_response(chunks: list[dict[str, object]]) -> httpx.Response:
    lines = [f"data: {__import__('json').dumps(c, ensure_ascii=False)}\n\n" for c in chunks]
    lines.append("data: [DONE]\n\n")
    return httpx.Response(200, text="".join(lines), headers={"content-type": "text/event-stream"})


def _build_mock_llm() -> LlmRouter:
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/chat/completions"):
            return _sse_response(
                [
                    {
                        "id": "cmpl_sql",
                        "choices": [{"index": 0, "delta": {"content": "数据库审计与快照落库已完成。"}}],
                    },
                    {
                        "id": "cmpl_sql",
                        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20},
                    },
                ]
            )
        return httpx.Response(404)

    cfg = LlmKitConfig(
        providers={"mock": ProviderConfig(id="mock", base_url="http://mock.local/v1")},
        models={
            "mock/chat-m": ModelSpec(
                id="mock/chat-m",
                provider="mock",
                model_name="mock-m",
                kind="chat",
                api="openai-completions",
            ),
        },
        slots={"chat.main": SlotBinding(slot="chat.main", kind="chat", primary="mock/chat-m")},
    )
    return LlmRouter(cfg, options=RouterOptions(http_client=httpx.AsyncClient(transport=httpx.MockTransport(_handler))))


class _BizBase(DeclarativeBase):
    """模拟宿主项目自身的业务 SQLAlchemy ORM 基类。"""


class _BizOrder(_BizBase):
    __tablename__ = "biz_orders"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    order_no: Mapped[str] = mapped_column(String(64), nullable=False)


async def test_sqlalchemy_suite_schema_stores_and_sanitized_audit() -> None:
    """验证 7 张标准化套表幂等建表、四大持久化 Store 与脱敏审计能力。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    suite = SqlAlchemyStoreSuite.from_engine(engine, table_prefix="agent_")

    assert await suite.get_schema_version() == 0
    v1 = await upgrade_agent_schema(engine, table_prefix="agent_")
    assert v1 == AGENT_SCHEMA_LATEST_VERSION == 1
    # 重复升级必须 100% 幂等
    v1_again = await suite.upgrade_schema()
    assert v1_again == 1
    assert await suite.get_schema_version() == 1

    # 检查全部 7 张表已创建且带前缀
    async with engine.connect() as conn:
        table_names = await conn.run_sync(lambda sc: set(inspect(sc).get_table_names()))
    for suffix in AGENT_TABLE_SUFFIXES:
        assert f"agent_{suffix}" in table_names

    # 1. ConversationStore CRUD + 消息游标 + 交付幂等原子回写
    conv = await suite.conversations.create_conversation(
        "conv_sa_1",
        user_id="u_1",
        mode="default",
        title="SQLite 会话",
        group_name="分组A",
        metadata={"source": "test"},
    )
    assert conv.conversation_uid == "conv_sa_1"
    listed = await suite.conversations.list_conversations("u_1", mode="default", group_name="分组A")
    assert len(listed) == 1
    updated = await suite.conversations.update_conversation("conv_sa_1", title="已改标题", rolling_summary="摘要1")
    assert updated is not None and updated.title == "已改标题" and updated.rolling_summary == "摘要1"

    cnt = await suite.conversations.append_messages(
        "conv_sa_1",
        [
            CanonicalMessage(id="m1", role="user", blocks=[TextBlock(text="第一句")]),
            CanonicalMessage(id="m2", role="assistant", blocks=[TextBlock(text="第二句")]),
        ],
    )
    assert cnt == 2
    assert len(await suite.conversations.get_messages("conv_sa_1", after_seq=1)) == 1

    ok_first = await suite.conversations.append_delivery_message_atomic(
        "conv_sa_1",
        CanonicalMessage(id="m_deliv", role="assistant", blocks=[TextBlock(text="交付卡片")]),
        "task_100",
    )
    ok_dup = await suite.conversations.append_delivery_message_atomic(
        "conv_sa_1",
        CanonicalMessage(id="m_deliv_dup", role="assistant", blocks=[TextBlock(text="重复交付")]),
        "task_100",
    )
    assert ok_first is True
    assert ok_dup is False

    # 2. TaskLedgerStore 状态流转与中断标记
    await suite.task_ledger.create_task(
        AsyncTaskRecord(
            task_uid="task_100",
            task_type="deep_report",
            title="月报",
            status="running",
            conversation_uid="conv_sa_1",
        )
    )
    progressed = await suite.task_ledger.update_task_progress("task_100", stage="render", progress_pct=65)
    assert progressed.progress_pct == 65
    done_task = await suite.task_ledger.complete_task("task_100", summary_payload={"pages": 3})
    assert done_task.status == "succeeded" and done_task.progress_pct == 100

    await suite.task_ledger.create_task(
        AsyncTaskRecord(task_uid="task_101", task_type="export", title="中断测试", status="queued")
    )
    interrupted = await suite.task_ledger.mark_interrupted_running_tasks()
    assert interrupted == 1

    # 3. ScheduleStore 分布式锁原子互斥
    now = datetime.now(timezone.utc)
    await suite.schedules.upsert_job(
        ScheduledJobRecord(
            job_uid="job_1",
            name="巡检",
            interval_seconds=60,
            next_run_at=now - timedelta(seconds=10),
            prompt="巡检",
        )
    )
    due = await suite.schedules.list_due_jobs(now)
    assert [j.job_uid for j in due] == ["job_1"]
    assert await suite.schedules.acquire_due_lock("job_1", "worker_a", ttl_seconds=60, now=now) is True
    assert await suite.schedules.acquire_due_lock("job_1", "worker_b", ttl_seconds=60, now=now) is False
    await suite.schedules.release_due_lock("job_1", "worker_a")
    assert await suite.schedules.acquire_due_lock("job_1", "worker_b", ttl_seconds=60, now=now) is True
    await suite.schedules.record_execution("job_1", status="ok", next_run_at=now + timedelta(seconds=60), now=now)
    loaded_job = await suite.schedules.get_job("job_1")
    assert loaded_job is not None and loaded_job.last_status == "ok"

    # 4. AuditStore 脱敏落库 + 查询
    await suite.audits.record_turn_audit(
        TurnAuditRecord(
            run_id="run_sa_1",
            conversation_uid="conv_sa_1",
            user_id="u_1",
            mode="default",
            status="succeeded",
            error_message="Bearer sk-supersecret-123456 泄露拦截测试",
            telemetry={"api_key": "raw-key-value", "guardVerdict": "allow"},
        )
    )
    await suite.audits.record_tool_audit(
        ToolAuditRecord(
            audit_uid="aud_sa_1",
            run_id="run_sa_1",
            conversation_uid="conv_sa_1",
            user_id="u_1",
            tool_name="query_db",
            status="blocked",
            ok=False,
            reject_reason="password=my_secret_pwd 越权拒绝",
            args_summary={"token": "secret-tok", "sql": "SELECT 1"},
        )
    )
    turns = await suite.audits.list_turn_audits(user_id="u_1")
    tools = await suite.audits.list_tool_audits(user_id="u_1", run_id="run_sa_1")
    assert len(turns) == 1
    assert "sk-supersecret" not in (turns[0].error_message or "")
    assert turns[0].telemetry["api_key"] == "***"
    assert len(tools) == 1
    assert "my_secret_pwd" not in (tools[0].reject_reason or "")
    assert tools[0].args_summary["token"] == "***"

    # 删除会话级联清理消息
    assert await suite.conversations.delete_conversation("conv_sa_1") is True
    assert await suite.conversations.get_conversation("conv_sa_1") is None

    await engine.dispose()


def test_alembic_zero_conflict_with_business_metadata(tmp_path: Path) -> None:
    """在同一数据库中混合业务 ORM 表与 7 张 Agent 套表，实证 Alembic autogenerate 零冲突。"""
    db_file = tmp_path / "shared_app.db"
    sync_engine = create_engine(f"sqlite:///{db_file}")

    # 1. 创建业务表 + 业务自己的 alembic_version 表
    _BizBase.metadata.create_all(sync_engine)
    with sync_engine.begin() as conn:
        conn.execute(text("CREATE TABLE IF NOT EXISTS alembic_version (version_num VARCHAR(32) NOT NULL)"))
        conn.execute(text("INSERT INTO alembic_version (version_num) VALUES ('biz_rev_001')"))

    # 2. 同库初始化 Agent Runtime 7 张独立套表（各自维护版本，不碰 alembic_version）
    applied = upgrade_agent_schema_sync(sync_engine, table_prefix="agent_")
    assert applied == 1

    # 3. 挂载 make_alembic_include_object 后，业务 autogenerate 对比应为 []（零误删、零冲突）
    with sync_engine.connect() as conn:
        mc_guarded = MigrationContext.configure(
            conn,
            opts={
                "target_metadata": _BizBase.metadata,
                "include_object": make_alembic_include_object(table_prefix="agent_"),
            },
        )
        guarded_diffs = compare_metadata(mc_guarded, _BizBase.metadata)
        assert guarded_diffs == []

        # 反向对照：若不挂载守卫，Alembic 会试图把 7 张 agent_* 表当作多余表删除
        mc_unguarded = MigrationContext.configure(conn, opts={"target_metadata": _BizBase.metadata})
        unguarded_diffs = compare_metadata(mc_unguarded, _BizBase.metadata)
        removed_names = {d[1].name for d in unguarded_diffs if d[0] == "remove_table"}
        assert {f"agent_{s}" for s in AGENT_TABLE_SUFFIXES}.issubset(removed_names)

        biz_ver = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        assert biz_ver == "biz_rev_001"

    sync_engine.dispose()


def test_render_ddl_and_table_name_helper() -> None:
    """验证离线 DDL 导出（PG/SQLite）及表名判定辅助函数。"""
    ddl_pg = render_agent_schema_sql(dialect_name="postgresql", table_prefix="myagent_")
    ddl_sqlite = render_agent_schema_sql(dialect_name="sqlite", table_prefix="myagent_")
    assert "CREATE TABLE myagent_turn_audit" in ddl_pg
    assert "CREATE TABLE myagent_tool_audit" in ddl_sqlite
    assert is_agent_table("agent_turn_audit", table_prefix="agent_") is True
    assert is_agent_table("biz_orders", table_prefix="agent_") is False


async def test_session_service_with_sqlalchemy_suite_persists_snapshot_and_audits() -> None:
    """端到端验证 TurnLifecycleCoordinator + AsyncJobManager + Suite 落库快照与双审计表。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    suite = SqlAlchemyStoreSuite.from_engine(engine, table_prefix="agent_")
    await suite.upgrade_schema()

    @local_tool(
        name="ping_tool",
        description="简单探测工具",
        parameters_schema={"type": "object", "properties": {}},
    )
    async def _ping(_args: dict[str, Any], _ctx: AgentContext) -> ToolResult:
        return ToolResult(ok=True, text="pong")

    llm = _build_mock_llm()
    app = AgentRuntimeApp(llm=llm)
    app.register_mode(ModeSpec(name="default", system_prompt="测试"))
    app.register_tool(_ping)

    broker = InMemoryRunBroker()
    jobs = AsyncJobManager(
        task_ledger=suite.task_ledger,
        artifacts=InMemoryArtifactStore(),
        conversations=suite.conversations,
        broker=broker,
    )
    coord = TurnLifecycleCoordinator(
        broker=broker,
        app=app,
        ports=TurnPorts(history=suite.conversations, summary_port=suite.conversations, audits=suite.audits, jobs=jobs),
    )

    # 手动触发一次工具调用以验证 listener 自动记入 agent_tool_audit
    ctx = app.create_context(user_id="u_sa", username="sa", conversation_uid="conv_e2e", run_id="run_pre")
    await app.registry.dispatch(
        "ping_tool",
        {},
        app.get_mode("default"),
        ctx,
    )

    cid, rid = await coord.start_turn(message="测试持久化", user_id="u_sa", conversation_uid="conv_e2e")
    frames = [f async for f in coord.stream_frames(rid)]
    assert frames[-1].event == "done"

    msgs = await suite.conversations.get_messages(cid)
    assert len(msgs) == 2
    snap = msgs[1].metadata.get("turnSnapshot")
    assert isinstance(snap, dict) and snap["cleanContent"] == "数据库审计与快照落库已完成。"

    turn_audits = await suite.audits.list_turn_audits(user_id="u_sa")
    assert len(turn_audits) == 1 and turn_audits[0].run_id == rid
    tool_audits = await suite.audits.list_tool_audits(user_id="u_sa")
    assert len(tool_audits) == 1 and tool_audits[0].tool_name == "ping_tool"

    await coord.shutdown()
    await jobs.shutdown()
    await llm.aclose()
    await engine.dispose()
