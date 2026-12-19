"""模式 A 声明式表映射规格与父子外键关联辅助。"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import ColumnElement, RowMapping, Table, and_, select
from tidaltolabs.agent_protocol import normalize_guard_source

from tidaltolabs.agent_runtime_sqlalchemy._utils import _adapt_dt_for_column, _resolve_sa_table
from tidaltolabs.agent_runtime_sqlalchemy.session import DbExecutor


@dataclass(frozen=True, slots=True)
class ParentJoinSpec:
    """声明式父子外键关联规格（支持仅存 `conversation_id` FK 而无冗余字符串键的存量表）。"""

    parent_table: Any
    fk_column: str
    parent_pk_column: str = "id"
    conversation_uid_column: str = "conversation_uid"
    user_id_column: str | None = None
    owner_codec: Callable[[Any], Any] | None = None

    @property
    def sa_table(self) -> Table:
        """解析并返回父表的 SQLAlchemy Table 对象。"""
        return _resolve_sa_table(self.parent_table)

    def encode_owner(self, value: Any) -> Any:
        """使用属主编码器转换 `user_id` / `owner_id` 值；未配置时原样返回。"""
        if value is None:
            return None
        return self.owner_codec(value) if self.owner_codec is not None else value

    def try_encode_owner(self, value: Any) -> tuple[bool, Any]:
        """安全尝试编码查询属主（仅查询/过滤路径使用，编码失败返回 `(False, None)` 以 Fail-Closed）。"""
        if value is None:
            return True, None
        try:
            return True, self.encode_owner(value)
        except (ValueError, TypeError):
            return False, None


async def _resolve_parent_pk(
    db: DbExecutor,
    pj: ParentJoinSpec,
    conversation_uid: str,
    *,
    user_id: str | int | None = None,
) -> Any | None:
    """根据外部业务会话 UID（可选叠加属主校验）查询父表主键，用于子表插入自动回填外键。"""
    ptbl = pj.sa_table
    conds: list[ColumnElement[bool]] = [ptbl.c[pj.conversation_uid_column] == conversation_uid]
    if user_id is not None and pj.user_id_column and pj.user_id_column in ptbl.c:
        conds.append(ptbl.c[pj.user_id_column] == pj.encode_owner(user_id))
    stmt = select(ptbl.c[pj.parent_pk_column]).where(and_(*conds)).limit(1)
    return (await db.execute(stmt)).scalar_one_or_none()


@dataclass(frozen=True, slots=True)
class TableMappingSpec:
    """模式 A：存量业务表向 Agent Runtime 端口字段的声明式映射规格。"""

    table: Any
    columns: Mapping[str, str] = field(default_factory=dict)
    id_codec: Callable[[Any], Any] | None = None
    owner_codec: Callable[[Any], Any] | None = None
    status_to_db: Mapping[str, str] = field(default_factory=dict)
    db_to_status: Mapping[str, str] = field(default_factory=dict)
    base_where: Sequence[ColumnElement[bool]] = ()
    fixed_values: Mapping[str, Any] = field(default_factory=dict)
    legacy_guard_source_aliases: Mapping[str, str] = field(default_factory=dict)
    naive_utc: bool | None = None
    parent_join: ParentJoinSpec | None = None

    @property
    def sa_table(self) -> Table:
        return _resolve_sa_table(self.table)

    def col_name(self, logical: str) -> str:
        return self.columns.get(logical, logical)

    def has_col(self, logical: str) -> bool:
        return self.col_name(logical) in self.sa_table.c

    def col(self, logical: str) -> Any:
        name = self.col_name(logical)
        if name not in self.sa_table.c:
            raise KeyError(f"表 {self.sa_table.name!r} 不存在映射列 {name!r}（逻辑字段 {logical!r}）。")
        return self.sa_table.c[name]

    def get_val(self, row: RowMapping, logical: str, default: Any = None) -> Any:
        name = self.col_name(logical)
        if name in row:
            return row[name]
        return default

    def opt_str(self, row: RowMapping, logical: str) -> str | None:
        if not self.has_col(logical):
            return None
        val = self.get_val(row, logical)
        return str(val) if val is not None else None

    def encode_owner(self, value: Any) -> Any:
        if value is None:
            return None
        return self.owner_codec(value) if self.owner_codec is not None else value

    def try_encode_owner(self, value: Any) -> tuple[bool, Any]:
        """安全尝试编码查询属主（仅查询/过滤路径使用，编码失败返回 `(False, None)` 以 Fail-Closed）。"""
        if value is None:
            return True, None
        try:
            return True, self.encode_owner(value)
        except (ValueError, TypeError):
            return False, None

    def encode_id(self, value: Any) -> Any:
        """使用 `id_codec` 转换主键或外键 ID；值为 `None` 或未配置编解码器时原样返回。"""
        if value is None:
            return None
        return self.id_codec(value) if self.id_codec is not None else value

    def encode_datetime(self, logical: str, dt: datetime | None) -> datetime | None:
        """按映射目标列的 `timezone` 声明编码 datetime（无列时默认返回 aware UTC）。"""
        if dt is None:
            return None
        if not self.has_col(logical):
            return _adapt_dt_for_column(None, dt, naive_utc=False if self.naive_utc is None else self.naive_utc)
        return _adapt_dt_for_column(self.col(logical), dt, naive_utc=self.naive_utc)

    def encode_status(self, status: str) -> str:
        return self.status_to_db.get(status, status)

    def decode_status(self, db_status: str) -> str:
        return self.db_to_status.get(db_status, db_status)

    def normalize_guard_source(self, raw: Any) -> Any:
        norm = normalize_guard_source(raw)
        if norm is not None:
            return norm
        if raw is None:
            return None
        alias = self.legacy_guard_source_aliases.get(str(raw).strip().lower())
        return normalize_guard_source(alias) if alias is not None else None

    def put_optional(self, values: dict[str, Any], logical: str, value: Any) -> None:
        """按列可空性与 fixed_values 约束安全填充可选列，避免向非空默认列写入 NULL。"""
        if not self.has_col(logical):
            return
        col_name = self.col_name(logical)
        if col_name in self.fixed_values:
            return
        if value is None and self.col(logical).nullable is False:
            return
        values[col_name] = value


__all__ = ["ParentJoinSpec", "TableMappingSpec", "_resolve_parent_pk"]
