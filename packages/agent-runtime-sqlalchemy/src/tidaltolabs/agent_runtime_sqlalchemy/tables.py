"""Agent Runtime 标准化 SQLAlchemy Core 可裁剪套表与独立元数据工厂。"""

from __future__ import annotations

import re
from collections.abc import Sequence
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


def _normalize_included_tables(include: Sequence[str] | None) -> set[str]:
    if include is None:
        return set(AGENT_TABLE_SUFFIXES)
    allowed = set(AGENT_TABLE_SUFFIXES)
    selected = {str(name).strip() for name in include if str(name).strip()}
    unknown = selected - allowed
    if unknown:
        raise ValueError(f"未知的 Agent 套表后缀: {sorted(unknown)}，允许值: {AGENT_TABLE_SUFFIXES}")
    return selected


@dataclass(frozen=True, slots=True)
class AgentTableBundle:
    """Agent 运行时标准化表对象集合与独立 MetaData（支持按需子集裁剪）。"""

    metadata: MetaData
    table_prefix: str
    schema: str | None
    schema_version: Table | None
    conversation: Table | None
    message: Table | None
    async_task: Table | None
    scheduled_job: Table | None
    turn_audit: Table | None
    tool_audit: Table | None

    @property
    def all_tables(self) -> tuple[Table, ...]:
        """按建表/依赖顺序返回已启用的全部表对象。"""
        candidates = (
            self.schema_version,
            self.conversation,
            self.message,
            self.async_task,
            self.scheduled_job,
            self.turn_audit,
            self.tool_audit,
        )
        return tuple(tbl for tbl in candidates if tbl is not None)

    @property
    def included_suffixes(self) -> tuple[str, ...]:
        """按固定顺序返回当前 Bundle 已启用的全部套表后缀。"""
        return tuple(suffix for suffix in AGENT_TABLE_SUFFIXES if getattr(self, suffix, None) is not None)

    def require(self, suffix: str) -> Table:
        """获取指定后缀的已启用表对象，未启用时抛出清晰异常。"""
        tbl = getattr(self, suffix, None)
        if tbl is None:
            raise ValueError(
                f"当前 AgentTableBundle 未启用表 {suffix!r}（可在 build_agent_tables(include=...) 中开启）。"
            )
        return tbl  # type: ignore[no-any-return]


def build_agent_tables(
    *,
    table_prefix: str = "agent_",
    schema: str | None = None,
    metadata: MetaData | None = None,
    include: Sequence[str] | None = None,
) -> AgentTableBundle:
    """基于独立 MetaData 构建全套或按表裁剪的标准化 Agent 套表，绝不污染宿主业务的 DeclarativeBase。"""
    prefix = validate_table_prefix(table_prefix)
    selected = _normalize_included_tables(include)
    meta = metadata if metadata is not None else MetaData(schema=schema)
    table_schema = schema if schema is not None else meta.schema

    schema_version = (
        Table(
            f"{prefix}schema_version",
            meta,
            Column("version", Integer, primary_key=True),
            Column("description", String(255), nullable=False),
            Column("applied_at", DateTime(timezone=True), nullable=False),
            schema=table_schema,
        )
        if "schema_version" in selected
        else None
    )

    conversation = (
        Table(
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
        if "conversation" in selected
        else None
    )

    message = (
        Table(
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
        if "message" in selected
        else None
    )

    async_task = (
        Table(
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
        if "async_task" in selected
        else None
    )

    scheduled_job = (
        Table(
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
        if "scheduled_job" in selected
        else None
    )

    turn_audit = (
        Table(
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
            Column("reasoning_tokens", Integer, nullable=False, default=0),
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
        if "turn_audit" in selected
        else None
    )

    tool_audit = (
        Table(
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
        if "tool_audit" in selected
        else None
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
