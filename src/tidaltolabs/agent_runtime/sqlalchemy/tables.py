"""Agent Runtime 标准化 SQLAlchemy Core 7 张套表与独立元数据工厂。"""

from __future__ import annotations

import re
from dataclasses import dataclass

from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    text,
)

AGENT_SCHEMA_LATEST_VERSION = 1

AGENT_TABLE_SUFFIXES: tuple[str, ...] = (
    "schema_version",
    "conversation",
    "message",
    "async_task",
    "scheduled_job",
    "turn_audit",
    "tool_audit",
)

_PREFIX_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")


def validate_table_prefix(table_prefix: str) -> str:
    """校验套表前缀，防止 SQL 标识符注入并保证表命名风格一致。"""
    if not _PREFIX_PATTERN.match(table_prefix):
        raise ValueError(
            f"table_prefix 非法: {table_prefix!r}，必须以字母开头且仅包含字母、数字与下划线。"
        )
    return table_prefix


@dataclass(frozen=True, slots=True)
class AgentTableBundle:
    """Agent 运行时 7 张标准化表对象集合与独立 MetaData。"""

    metadata: MetaData
    table_prefix: str
    schema: str | None
    schema_version: Table
    conversation: Table
    message: Table
    async_task: Table
    scheduled_job: Table
    turn_audit: Table
    tool_audit: Table

    @property
    def all_tables(self) -> tuple[Table, ...]:
        """按建表/依赖顺序返回全部 7 张表。"""
        return (
            self.schema_version,
            self.conversation,
            self.message,
            self.async_task,
            self.scheduled_job,
            self.turn_audit,
            self.tool_audit,
        )


def build_agent_tables(
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    metadata: MetaData | None = None,
) -> AgentTableBundle:
    """基于独立 MetaData 构建 7 张标准化 Agent 套表，绝不污染宿主业务的 DeclarativeBase。"""
    prefix = validate_table_prefix(table_prefix)
    # 关键隔离：未显式传入时始终创建独立 MetaData；若传入外部 MetaData 且显式指定 schema 则透传给各表
    meta = metadata if metadata is not None else MetaData(schema=schema)
    table_schema = schema if schema is not None else meta.schema

    schema_version = Table(
        f"{prefix}schema_version",
        meta,
        Column("version", Integer, primary_key=True),
        Column("description", String(255), nullable=False),
        Column("applied_at", DateTime(timezone=True), nullable=False),
        schema=table_schema,
    )

    conversation = Table(
        f"{prefix}conversation",
        meta,
        Column("conversation_uid", String(128), primary_key=True),
        Column("user_id", String(128), nullable=False),
        Column("principal", String(255), nullable=True),
        Column("mode", String(64), nullable=False),
        Column("title", String(255), nullable=False),
        Column("group_name", String(128), nullable=True),
        Column("rolling_summary", Text, nullable=True),
        Column("message_count", Integer, nullable=False, default=0),
        Column("metadata", JSON, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
        Index(f"ix_{prefix}conv_user_updated", "user_id", "updated_at"),
        Index(f"ix_{prefix}conv_user_mode", "user_id", "mode"),
        schema=table_schema,
    )

    message = Table(
        f"{prefix}message",
        meta,
        Column("message_uid", String(128), primary_key=True),
        Column("conversation_uid", String(128), nullable=False),
        Column("seq", Integer, nullable=False),
        Column("role", String(32), nullable=False),
        Column("blocks", JSON, nullable=False),
        Column("task_uid", String(128), nullable=True),
        Column("metadata", JSON, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        UniqueConstraint("conversation_uid", "seq", name=f"uq_{prefix}msg_conv_seq"),
        Index(
            f"uq_{prefix}msg_conv_task",
            "conversation_uid",
            "task_uid",
            unique=True,
            postgresql_where=text("task_uid IS NOT NULL"),
            sqlite_where=text("task_uid IS NOT NULL"),
        ),
        schema=table_schema,
    )

    async_task = Table(
        f"{prefix}async_task",
        meta,
        Column("task_uid", String(128), primary_key=True),
        Column("task_type", String(128), nullable=False),
        Column("title", String(255), nullable=False),
        Column("status", String(32), nullable=False),
        Column("conversation_uid", String(128), nullable=True),
        Column("owner_id", String(128), nullable=True),
        Column("worker_id", String(128), nullable=True),
        Column("stage", String(128), nullable=True),
        Column("progress_pct", Integer, nullable=False, default=0),
        Column("artifact", JSON, nullable=True),
        Column("summary_payload", JSON, nullable=False),
        Column("error_message", Text, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("updated_at", DateTime(timezone=True), nullable=False),
        Index(f"ix_{prefix}task_conv_created", "conversation_uid", "created_at"),
        Index(f"ix_{prefix}task_status", "status"),
        Index(f"ix_{prefix}task_owner_created", "owner_id", "created_at"),
        Index(f"ix_{prefix}task_worker_status", "worker_id", "status"),
        schema=table_schema,
    )

    scheduled_job = Table(
        f"{prefix}scheduled_job",
        meta,
        Column("job_uid", String(128), primary_key=True),
        Column("name", String(255), nullable=False),
        Column("interval_seconds", Integer, nullable=True),
        Column("cron_expr", String(128), nullable=True),
        Column("timezone", String(64), nullable=False, default="UTC"),
        Column("next_run_at", DateTime(timezone=True), nullable=False),
        Column("enabled", Boolean, nullable=False, default=True),
        Column("mode", String(64), nullable=False),
        Column("prompt", Text, nullable=False),
        Column("owner_id", String(128), nullable=False),
        Column("principal", String(255), nullable=True),
        Column("metadata", JSON, nullable=False),
        Column("last_run_at", DateTime(timezone=True), nullable=True),
        Column("last_status", String(64), nullable=True),
        Column("last_error", Text, nullable=True),
        Column("lease_owner", String(128), nullable=True),
        Column("lease_expires_at", DateTime(timezone=True), nullable=True),
        Index(f"ix_{prefix}sched_enabled_next", "enabled", "next_run_at"),
        Index(f"ix_{prefix}sched_owner_next", "owner_id", "next_run_at"),
        schema=table_schema,
    )

    turn_audit = Table(
        f"{prefix}turn_audit",
        meta,
        Column("run_id", String(128), primary_key=True),
        Column("conversation_uid", String(128), nullable=False),
        Column("user_id", String(128), nullable=False),
        Column("principal", String(255), nullable=True),
        Column("mode", String(64), nullable=False),
        Column("status", String(32), nullable=False),
        Column("finish_reason", String(64), nullable=True),
        Column("reason_detail", Text, nullable=True),
        Column("phase", String(32), nullable=True),
        Column("transition_count", Integer, nullable=False, default=0),
        Column("total_steps", Integer, nullable=False, default=0),
        Column("tool_call_count", Integer, nullable=False, default=0),
        Column("subagent_count", Integer, nullable=False, default=0),
        Column("latency_ms", Integer, nullable=False, default=0),
        Column("ttft_ms", Integer, nullable=True),
        Column("prompt_tokens", Integer, nullable=False, default=0),
        Column("completion_tokens", Integer, nullable=False, default=0),
        Column("total_tokens", Integer, nullable=False, default=0),
        Column("cached_tokens", Integer, nullable=False, default=0),
        Column("model_slot", String(128), nullable=True),
        Column("provider_id", String(128), nullable=True),
        Column("system1_ready", Boolean, nullable=False, default=False),
        Column("guard_verdict", String(64), nullable=True),
        Column("guard_source", String(64), nullable=True),
        Column("guard_latency_ms", Integer, nullable=False, default=0),
        Column("fast_lane_route", String(128), nullable=True),
        Column("compacted_layers", JSON, nullable=False),
        Column("tripped_scopes", JSON, nullable=False),
        Column("error_code", String(128), nullable=True),
        Column("error_message", Text, nullable=True),
        Column("telemetry", JSON, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Index(f"ix_{prefix}turn_audit_user_created", "user_id", "created_at"),
        Index(f"ix_{prefix}turn_audit_conv_created", "conversation_uid", "created_at"),
        schema=table_schema,
    )

    tool_audit = Table(
        f"{prefix}tool_audit",
        meta,
        Column("audit_uid", String(128), primary_key=True),
        Column("run_id", String(128), nullable=False),
        Column("conversation_uid", String(128), nullable=False),
        Column("message_uid", String(128), nullable=True),
        Column("user_id", String(128), nullable=False),
        Column("mode", String(64), nullable=False),
        Column("step_id", String(128), nullable=False),
        Column("parent_step_id", String(128), nullable=True),
        Column("subagent_id", String(128), nullable=True),
        Column("phase", String(64), nullable=False),
        Column("tool_name", String(128), nullable=False),
        Column("pack", String(64), nullable=False),
        Column("risk_level", String(32), nullable=False),
        Column("status", String(32), nullable=False),
        Column("ok", Boolean, nullable=False, default=True),
        Column("masked", Boolean, nullable=False, default=False),
        Column("guard_passed", Boolean, nullable=True),
        Column("retry_count", Integer, nullable=False, default=0),
        Column("latency_ms", Integer, nullable=False, default=0),
        Column("error_code", String(128), nullable=True),
        Column("reject_reason", Text, nullable=True),
        Column("args_summary", JSON, nullable=False),
        Column("result_summary", JSON, nullable=False),
        Column("metadata", JSON, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Index(f"ix_{prefix}tool_audit_run_created", "run_id", "created_at"),
        Index(f"ix_{prefix}tool_audit_user_created", "user_id", "created_at"),
        Index(f"ix_{prefix}tool_audit_conv_created", "conversation_uid", "created_at"),
        schema=table_schema,
    )

    return AgentTableBundle(
        metadata=meta,
        table_prefix=prefix,
        schema=table_schema,
        schema_version=schema_version,
        conversation=conversation,
        message=message,
        async_task=async_task,
        scheduled_job=scheduled_job,
        turn_audit=turn_audit,
        tool_audit=tool_audit,
    )


__all__ = [
    "AGENT_SCHEMA_LATEST_VERSION",
    "AGENT_TABLE_SUFFIXES",
    "AgentTableBundle",
    "build_agent_tables",
    "validate_table_prefix",
]
