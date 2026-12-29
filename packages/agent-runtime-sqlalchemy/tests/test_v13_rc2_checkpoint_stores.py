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
