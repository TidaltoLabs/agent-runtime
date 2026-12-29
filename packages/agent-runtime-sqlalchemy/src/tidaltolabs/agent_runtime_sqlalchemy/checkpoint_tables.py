"""Agent Runtime 可选 Checkpoint / 路由 / Evolve 独立表元数据工厂（不强绑对话 7 表）。"""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    DateTime,
    Float,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
)

from tidaltolabs.agent_runtime_sqlalchemy.tables import validate_table_prefix

CHECKPOINT_TABLE_SUFFIXES: tuple[str, ...] = (
    "harness_checkpoint",
    "runtime_routing_policy",
    "evolve_run",
)


@dataclass(frozen=True, slots=True)
class CheckpointTableBundle:
    """Checkpoint、路由策略与 Evolve 运行账本 3 张可选独立参考表集合。"""

    metadata: MetaData
    table_prefix: str
    schema: str | None
    checkpoint: Table
    routing_policy: Table
    evolve_run: Table

    @property
    def all_tables(self) -> tuple[Table, ...]:
        """按固定顺序返回全部 3 张表对象。"""
        return (self.checkpoint, self.routing_policy, self.evolve_run)


def build_checkpoint_tables(
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    metadata: MetaData | None = None,
) -> CheckpointTableBundle:
    """基于独立 MetaData 构建 3 张可选 Checkpoint / 路由 / Evolve 参考表。"""
    prefix = validate_table_prefix(table_prefix)
    meta = metadata if metadata is not None else MetaData(schema=schema)
    table_schema = schema if schema is not None else meta.schema

    checkpoint = Table(
        f"{prefix}harness_checkpoint",
        meta,
        Column("runtime_key", String(128), primary_key=True),
        Column("tenant_scope", String(128), primary_key=True, default="global"),
        Column("checkpoint_id", String(128), primary_key=True),
        Column("parent_id", String(128), nullable=True),
        Column("app_version", String(64), nullable=False, default="0.0.0"),
        Column("app_base_commit", String(128), nullable=False, default=""),
        Column("min_code_version", String(64), nullable=False, default="0.0.0"),
        Column("content_sha256", String(64), nullable=False),
        Column("status", String(32), nullable=False, default="draft"),
        Column("origin", String(32), nullable=False, default="manual"),
        Column("evolve_run_id", String(128), nullable=True),
        Column("bundle", JSON, nullable=False),
        Column("eval_summary", JSON, nullable=True),
        Column("archive_uri", Text, nullable=True),
        Column("archive_sha256", String(64), nullable=True),
        Column("review_note", Text, nullable=True),
        Column("reviewed_by", String(128), nullable=True),
        Column("reviewed_by_name", String(128), nullable=True),
        Column("reviewed_at", DateTime(timezone=True), nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Index(f"ix_{prefix}ckpt_rt_tenant_status", "runtime_key", "tenant_scope", "status"),
        Index(f"ix_{prefix}ckpt_rt_tenant_ver", "runtime_key", "tenant_scope", "app_version"),
        Index(f"ix_{prefix}ckpt_created", "created_at"),
        schema=table_schema,
    )

    routing_policy = Table(
        f"{prefix}runtime_routing_policy",
        meta,
        Column("runtime_key", String(128), primary_key=True),
        Column("tenant_scope", String(128), primary_key=True, default="global"),
        Column("active_checkpoint_id", String(128), nullable=False),
        Column("canary_rules", JSON, nullable=False),
        Column("updated_by", String(128), nullable=True),
        Column("updated_at", DateTime(timezone=True), nullable=False),
        schema=table_schema,
    )

    evolve_run = Table(
        f"{prefix}evolve_run",
        meta,
        Column("evolve_run_id", String(128), primary_key=True),
        Column("runtime_key", String(128), nullable=False),
        Column("tenant_scope", String(128), nullable=False, default="global"),
        Column("app_version", String(64), nullable=False, default="0.0.0"),
        Column("app_base_commit", String(128), nullable=False, default=""),
        Column("trigger_source", String(64), nullable=False, default="manual"),
        Column("stage", String(32), nullable=False, default="collecting"),
        Column("base_checkpoint_id", String(128), nullable=True),
        Column("result_checkpoint_id", String(128), nullable=True),
        Column("dataset_sha256", String(64), nullable=True),
        Column("diag_score", Float, nullable=True),
        Column("regression_score", Float, nullable=True),
        Column("holdout_score", Float, nullable=True),
        Column("tool_error_rate", Float, nullable=True),
        Column("avg_steps", Float, nullable=True),
        Column("prompt_chars", Integer, nullable=True),
        Column("overfit_suspected", Boolean, nullable=True),
        Column("eval_summary_json", JSON, nullable=True),
        Column("tokens_used", Integer, nullable=False, default=0),
        Column("cost_usd", Float, nullable=False, default=0.0),
        Column("error_message", Text, nullable=True),
        Column("started_at", DateTime(timezone=True), nullable=False),
        Column("finished_at", DateTime(timezone=True), nullable=True),
        Index(f"ix_{prefix}evolve_rt_tenant_stage", "runtime_key", "tenant_scope", "stage"),
        Index(f"ix_{prefix}evolve_rt_ver", "runtime_key", "app_version"),
        Index(f"ix_{prefix}evolve_started", "started_at"),
        schema=table_schema,
    )

    return CheckpointTableBundle(
        metadata=meta,
        table_prefix=prefix,
        schema=table_schema,
        checkpoint=checkpoint,
        routing_policy=routing_policy,
        evolve_run=evolve_run,
    )


__all__ = [
    "CHECKPOINT_TABLE_SUFFIXES",
    "CheckpointTableBundle",
    "build_checkpoint_tables",
]
