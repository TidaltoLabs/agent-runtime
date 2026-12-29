"""v1.3-rc2 SQLAlchemy Checkpoint / Routing / EvolveRun 适配器与独立表测试。"""

from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import JSON, Column, DateTime, Float, Integer, MetaData, String, Table, Text
from sqlalchemy.ext.asyncio import create_async_engine
from tidaltolabs.agent_runtime import (
    CanaryRoutingRule,
    CheckpointRecord,
    RuntimeRoutingPolicy,
    verify_checkpoint_store_contract,
    verify_evolve_run_store_contract,
)

from tidaltolabs.agent_runtime_sqlalchemy import (
    MappedSqlCheckpointStore,
    MappedSqlEvolveRunStore,
    SqlAlchemyCheckpointStore,
    SqlAlchemyEvolveRunStore,
    TableMappingSpec,
    build_checkpoint_tables,
)


@pytest.mark.asyncio
async def test_default_checkpoint_tables_and_contracts(tmp_path: Path) -> None:
    db_path = tmp_path / "ckpt_default.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    bundle = build_checkpoint_tables()
    assert {t.name for t in bundle.all_tables} == {
        "agent_harness_checkpoint",
        "agent_runtime_routing_policy",
        "agent_evolve_run",
    }
    async with engine.begin() as conn:
        await conn.run_sync(bundle.metadata.create_all)

    try:
        ckpt_store = SqlAlchemyCheckpointStore(engine, tables=bundle)
        ev_store = SqlAlchemyEvolveRunStore(engine, tables=bundle)

        await verify_checkpoint_store_contract(ckpt_store)
        await verify_evolve_run_store_contract(ev_store)

        # 验证 app_version 下推、runtime_key=None、count_*、reviewed_by_name、archive_sha256、allow_attributes
        sha = "a" * 64
        await ckpt_store.put(
            CheckpointRecord(
                runtime_key="rt-one",
                checkpoint_id="c1",
                app_version="1.3.0",
                status="eval_passed",
                archive_sha256=sha,
                bundle={"system_prompts": {"core": "hello"}},
            )
        )
        await ckpt_store.put(
            CheckpointRecord(
                runtime_key="rt-two",
                checkpoint_id="c2",
                app_version="2.0.0",
                status="approved",
                bundle={"system_prompts": {"core": "world"}},
            )
        )
        assert await ckpt_store.count_checkpoints(runtime_key=None, app_version="1.3.0") == 3
        assert await ckpt_store.count_checkpoints(runtime_key=None, status="approved") == 1
        rows = await ckpt_store.list_checkpoints(runtime_key="rt-one", app_version="1.3.0")
        assert len(rows) == 1 and rows[0].archive_sha256 == sha

        rev = await ckpt_store.update_review(
            "rt-one",
            "c1",
            status="approved",
            review_note="ok",
            reviewed_by="u1",
            reviewed_by_name="Bob",
        )
        assert rev is not None and rev.reviewed_by_name == "Bob" and rev.status == "approved"

        await ckpt_store.set_routing(
            RuntimeRoutingPolicy(
                runtime_key="rt-one",
                active_checkpoint_id="c1",
                canary_rules=[
                    CanaryRoutingRule(checkpoint_id="c1", allow_attributes={"env": ["staging"]})
                ],
            )
        )
        pol = await ckpt_store.get_routing("rt-one")
        assert pol is not None and pol.canary_rules[0].allow_attributes == {"env": ["staging"]}
        assert await ckpt_store.count_checkpoints(runtime_key="rt-one") >= 1
        assert await ev_store.count_runs() >= 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_custom_mapped_t_ai_tables_contracts(tmp_path: Path) -> None:
    db_path = tmp_path / "ckpt_custom.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    meta = MetaData()

    t_ckpt = Table(
        "t_ai_checkpoint",
        meta,
        Column("rt_key", String(128), primary_key=True),
        Column("tenant_id", String(128), primary_key=True),
        Column("ckpt_id", String(128), primary_key=True),
        Column("parent_ckpt_id", String(128), nullable=True),
        Column("ver", String(64), nullable=False),
        Column("sha256", String(64), nullable=False),
        Column("state", String(32), nullable=False),
        Column("payload_json", JSON, nullable=False),
        Column("eval_json", JSON, nullable=True),
        Column("note", Text, nullable=True),
        Column("reviewer", String(128), nullable=True),
        Column("reviewer_name", String(128), nullable=True),
        Column("reviewed_time", DateTime(timezone=True), nullable=True),
        Column("created_time", DateTime(timezone=True), nullable=False),
    )
    t_route = Table(
        "t_ai_routing",
        meta,
        Column("rt_key", String(128), primary_key=True),
        Column("tenant_id", String(128), primary_key=True),
        Column("active_ckpt_id", String(128), nullable=False),
        Column("rules_json", JSON, nullable=False),
        Column("editor", String(128), nullable=True),
        Column("updated_time", DateTime(timezone=True), nullable=False),
    )
    t_run = Table(
        "t_ai_evolve_run",
        meta,
        Column("run_id", String(128), primary_key=True),
        Column("rt_key", String(128), nullable=False),
        Column("tenant_id", String(128), nullable=False),
        Column("ver", String(64), nullable=False),
        Column("cur_stage", String(32), nullable=False),
        Column("d_score", Float, nullable=True),
        Column("r_score", Float, nullable=True),
        Column("h_score", Float, nullable=True),
        Column("tok", Integer, nullable=False),
        Column("cost", Float, nullable=False),
        Column("start_time", DateTime(timezone=True), nullable=False),
        Column("end_time", DateTime(timezone=True), nullable=True),
    )

    async with engine.begin() as conn:
        await conn.run_sync(meta.create_all)

    try:
        ckpt_store = MappedSqlCheckpointStore(
            engine,
            checkpoint_mapping=TableMappingSpec(
                table=t_ckpt,
                columns={
                    "runtime_key": "rt_key",
                    "tenant_scope": "tenant_id",
                    "checkpoint_id": "ckpt_id",
                    "parent_id": "parent_ckpt_id",
                    "app_version": "ver",
                    "content_sha256": "sha256",
                    "status": "state",
                    "bundle": "payload_json",
                    "eval_summary": "eval_json",
                    "review_note": "note",
                    "reviewed_by": "reviewer",
                    "reviewed_by_name": "reviewer_name",
                    "reviewed_at": "reviewed_time",
                    "created_at": "created_time",
                },
            ),
            routing_mapping=TableMappingSpec(
                table=t_route,
                columns={
                    "runtime_key": "rt_key",
                    "tenant_scope": "tenant_id",
                    "active_checkpoint_id": "active_ckpt_id",
                    "canary_rules": "rules_json",
                    "updated_by": "editor",
                    "updated_at": "updated_time",
                },
            ),
        )
        ev_store = MappedSqlEvolveRunStore(
            engine,
            table_mapping=TableMappingSpec(
                table=t_run,
                columns={
                    "evolve_run_id": "run_id",
                    "runtime_key": "rt_key",
                    "tenant_scope": "tenant_id",
                    "app_version": "ver",
                    "stage": "cur_stage",
                    "diag_score": "d_score",
                    "regression_score": "r_score",
                    "holdout_score": "h_score",
                    "tokens_used": "tok",
                    "cost_usd": "cost",
                    "started_at": "start_time",
                    "finished_at": "end_time",
                },
            ),
        )
        await verify_checkpoint_store_contract(ckpt_store)
        await verify_evolve_run_store_contract(ev_store)
        assert await ckpt_store.count_checkpoints(app_version="1.3.0") == 2
        assert await ev_store.count_runs(stage="awaiting_review") == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_r09_evolve_run_overfit_eval_summary_and_set_routing_race(tmp_path: Path) -> None:
    """R09 回归：agent_evolve_run 读写 overfit_suspected/eval_summary_json 与 set_routing 并发竞态保护。"""
    import asyncio

    from tidaltolabs.agent_runtime import EvolveRunRecord

    db_path = tmp_path / "ckpt_r09.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    bundle = build_checkpoint_tables()
    async with engine.begin() as conn:
        await conn.run_sync(bundle.metadata.create_all)

    try:
        ckpt_store = SqlAlchemyCheckpointStore(engine, tables=bundle)
        ev_store = SqlAlchemyEvolveRunStore(engine, tables=bundle)

        # P1-03：验证 overfit_suspected 与 eval_summary_json 完整持久化与更新
        created = await ev_store.create_run(
            EvolveRunRecord(
                evolve_run_id="ev_r09_1",
                runtime_key="rt-r09",
                stage="rejected",
                overfit_suspected=True,
                eval_summary={"diag": {"pass_rate": 0.9}, "gate_verdict": {"passed": False}},
            )
        )
        assert created.overfit_suspected is True
        loaded = await ev_store.get_run("ev_r09_1")
        assert loaded is not None
        assert loaded.overfit_suspected is True
        assert loaded.eval_summary == {"diag": {"pass_rate": 0.9}, "gate_verdict": {"passed": False}}

        await ev_store.update_run(
            loaded.model_copy(update={"overfit_suspected": False, "eval_summary": {"gate_verdict": {"passed": True}}})
        )
        reloaded = await ev_store.get_run("ev_r09_1")
        assert reloaded is not None
        assert reloaded.overfit_suspected is False
        assert reloaded.eval_summary == {"gate_verdict": {"passed": True}}

        # P1-06：并发首次写入 set_routing 触发 IntegrityError 时应优雅回退 UPDATE 不抛 500
        # 另外通过直接模拟首个会话 insert 前被并发插入来确定性验证
        from unittest.mock import patch

        async def _write(cid: str) -> RuntimeRoutingPolicy:
            return await ckpt_store.set_routing(
                RuntimeRoutingPolicy(runtime_key="rt-race", active_checkpoint_id=cid)
            )

        # 并发调用（SQLite 下覆盖正常与重试路径）
        results = await asyncio.gather(_write("c_a"), _write("c_b"))
        assert {r.active_checkpoint_id for r in results} <= {"c_a", "c_b"}
        final_pol = await ckpt_store.get_routing("rt-race")
        assert final_pol is not None and final_pol.active_checkpoint_id in {"c_a", "c_b"}

        # 确定性验证：让首次 SELECT 看似不存在，由真实 SQLite 主键冲突抛 IntegrityError 并验证回退 UPDATE
        await ckpt_store.set_routing(RuntimeRoutingPolicy(runtime_key="rt-det", active_checkpoint_id="old"))
        first_call = {"seen": False}
        orig_run_write = ckpt_store._sp.run_write

        class _ProxyDb:
            def __init__(self, inner: object) -> None:
                self._inner = inner

            def begin_nested(self) -> object:
                return self._inner.begin_nested()  # type: ignore[attr-defined]

            async def execute(self, stmt: object, *a: object, **kw: object) -> object:
                if not first_call["seen"]:
                    first_call["seen"] = True

                    class _Empty:
                        def first(self) -> None:
                            return None

                    return _Empty()
                return await self._inner.execute(stmt, *a, **kw)  # type: ignore[attr-defined]

        async def _mock_run_write(op: object) -> object:
            async def _wrapped(db: object) -> object:
                return await op(_ProxyDb(db))  # type: ignore[operator]

            return await orig_run_write(_wrapped)

        with patch.object(ckpt_store._sp, "run_write", _mock_run_write):
            await ckpt_store.set_routing(RuntimeRoutingPolicy(runtime_key="rt-det", active_checkpoint_id="new"))
        det_pol = await ckpt_store.get_routing("rt-det")
        assert det_pol is not None and det_pol.active_checkpoint_id == "new"
    finally:
        await engine.dispose()
