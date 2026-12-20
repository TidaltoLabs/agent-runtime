"""模式 B JSON 内嵌轮次审计适配器（PG FOR UPDATE + SQL 级 JSON 路径下推过滤）与组合审计门面。"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, cast

from sqlalchemy import JSON as SaJSON
from sqlalchemy import ColumnElement, RowMapping, String, and_, func, or_, select, update
from sqlalchemy import String as SaString
from sqlalchemy.dialects.postgresql import JSONB as PgJSONB
from sqlalchemy.dialects.postgresql.base import PGDialect
from tidaltolabs.agent_core import TextSanitizer
from tidaltolabs.agent_protocol import (
    ToolAuditRecord,
    ToolAuditStatus,
    TurnAuditRecord,
    TurnAuditStatus,
    is_turn_phase,
    normalize_guard_source,
)
from tidaltolabs.agent_runtime import record_tool_audits_batch, sanitize_turn_audit

from tidaltolabs.agent_runtime_sqlalchemy._utils import (
    _adapt_dt_for_column,
    _as_utc,
    _normalize_owner_for_write,
    _resolve_sa_table,
)
from tidaltolabs.agent_runtime_sqlalchemy.adapters.mapping import ParentJoinSpec, _resolve_parent_pk
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
    executor_dialect_name,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, kw_only=True)
class EmbeddedAuditTableSpec:
    """模式 B 内嵌 JSON 审计表的表结构与列映射配置。"""

    table: Any
    json_column: str = "evidence"
    nested_key: str | None = "turn_audit"
    run_id_column: str = "run_id"
    conversation_uid_column: str | None = "conversation_uid"
    user_id_column: str | None = None
    mode_column: str | None = "mode"
    created_at_column: str | None = "created_at"
    primary_key_column: str = "id"
    base_where: Sequence[ColumnElement[bool]] = ()
    parent_join: ParentJoinSpec | None = None


@dataclass(frozen=True, kw_only=True)
class EmbeddedAuditOptions:
    """模式 B 内嵌 JSON 审计表的编解码与脱敏净化选项。"""

    by_alias: bool = True
    before_write_json: Callable[[dict[str, Any]], dict[str, Any]] | None = None
    naive_utc: bool | None = None
    owner_codec: Callable[[Any], Any] | None = None
    id_codec: Callable[[Any], Any] | None = None
    legacy_guard_source_aliases: Mapping[str, str] | None = None
    sanitizer: TextSanitizer | None = None
    post_sanitizer: Callable[[TurnAuditRecord], TurnAuditRecord] | None = None
    dialect: str | None = None


class EmbeddedJsonAuditStore:
    """模式 B：将 TurnAuditRecord 内嵌写入/读出宿主既有表的 JSON/JSONB 列（支持主键、base_where 与外键关联）。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        spec: EmbeddedAuditTableSpec,
        *,
        options: EmbeddedAuditOptions | None = None,
    ) -> None:
        opts = options or EmbeddedAuditOptions()
        self._sp = coerce_session_provider(session_provider)
        self._tbl = _resolve_sa_table(spec.table)
        self._json_col = spec.json_column
        self._nested_key = spec.nested_key
        self._run_id_col = spec.run_id_column
        self._conv_col = spec.conversation_uid_column
        self._user_col = spec.user_id_column
        self._mode_col = spec.mode_column
        self._created_col = spec.created_at_column
        self._pk_col = spec.primary_key_column
        self._base_where = tuple(spec.base_where)
        self._by_alias = bool(opts.by_alias)
        self._before_write_json = opts.before_write_json
        self._parent_join = spec.parent_join
        self._naive_utc = opts.naive_utc
        self._owner_codec = opts.owner_codec
        self._id_codec = opts.id_codec
        self._legacy_aliases = dict(opts.legacy_guard_source_aliases or {})
        self._sanitizer = opts.sanitizer or TextSanitizer()
        self._post_sanitizer = opts.post_sanitizer
        self._dialect = opts.dialect

    def _encode_col_id(self, col_name: str, value: Any) -> tuple[bool, Any]:
        """仅当目标列非字符串且配置了 `id_codec` 时编码 ID（失败返回 `(False, None)` 以 Fail-Closed）。"""
        if value is None or self._id_codec is None or col_name not in self._tbl.c:
            return True, value
        if isinstance(self._tbl.c[col_name].type, SaString):
            return True, value
        try:
            return True, self._id_codec(value)
        except (ValueError, TypeError):
            return False, None

    def _pk_order_cols(self) -> list[Any]:
        """返回完整主键倒序排序列（支持复合主键稳定排序，防同时间戳退化）。"""
        pk_cols = list(self._tbl.primary_key.columns)
        if pk_cols:
            return [c.desc() for c in pk_cols]
        if self._pk_col in self._tbl.c:
            return [self._tbl.c[self._pk_col].desc()]
        return []

    def adapt_datetime(self, col_name: str, dt: datetime | None) -> datetime | None:
        """按目标列 `timezone` 属性适配 datetime（列不存在且未显式指定 `naive_utc` 时默认返回 aware UTC）。"""
        if col_name not in self._tbl.c:
            return _adapt_dt_for_column(None, dt, naive_utc=False if self._naive_utc is None else self._naive_utc)
        return _adapt_dt_for_column(self._tbl.c[col_name], dt, naive_utc=self._naive_utc)

    def _unwrap_json_col_type(self, *, dialect: str = "") -> Any:
        """递归解包方言变体（with_variant）与 TypeDecorator.impl，返回底层 JSON/JSONB 类型对象。"""
        if self._json_col not in self._tbl.c:
            return None
        col_type: Any = self._tbl.c[self._json_col].type
        pg_dialect = PGDialect() if dialect == "postgresql" else None  # type: ignore[no-untyped-call]
        seen: set[int] = set()
        found_json: Any = None
        for _ in range(16):
            if col_type is None or id(col_type) in seen:
                break
            seen.add(id(col_type))
            if pg_dialect is not None:
                # PostgreSQL 方言下优先展开 with_variant(JSONB(), "postgresql")，避免错发 json_typeof(jsonb)
                if isinstance(col_type, PgJSONB):
                    return col_type
                dialect_impl_fn = getattr(col_type, "dialect_impl", None)
                if callable(dialect_impl_fn):
                    resolved = dialect_impl_fn(pg_dialect)
                    if isinstance(resolved, PgJSONB):
                        return resolved
                    # TypeDecorator.dialect_impl 可能返回同类型克隆（其 impl_instance 已按方言替换），
                    # 仅在返回更底层类型时直接 continue，同类型克隆继续解包 impl_instance/impl 避免空转
                    if resolved is not None and type(resolved) is not type(col_type):
                        col_type = resolved
                        continue
                    if resolved is not None:
                        col_type = resolved
            if isinstance(col_type, SaJSON):
                found_json = col_type
            next_impl = getattr(col_type, "impl_instance", None) or getattr(col_type, "impl", None)
            if next_impl is None or next_impl is col_type:
                break
            col_type = next_impl
        return found_json

    def _is_json_column(self) -> bool:
        """判定目标内嵌列是否为 SQLAlchemy JSON / JSONB 类型（递归解包 TypeDecorator.impl）。"""
        return self._unwrap_json_col_type() is not None

    def _sqlite_json_path(self, field_name: str) -> str:
        """构造安全转义的 SQLite JSON 路径字符串（兼容嵌套与顶层键）。"""
        parts = (self._nested_key, field_name) if self._nested_key else (field_name,)
        return "$." + ".".join(json.dumps(seg) for seg in parts)

    def _json_field_node(self, field_name: str) -> Any:
        """返回 JSON/JSONB 子路径节点表达式（用于 PG json_typeof/jsonb_typeof）。"""
        json_col = self._tbl.c[self._json_col]
        if self._nested_key:
            return json_col[(self._nested_key, field_name)]
        return json_col[field_name]

    def _json_field_text(self, field_name: str, *, dialect: str = "") -> ColumnElement[str]:
        """构建兼容 PG（JSON/JSONB `#>>` / `->>`）、SQLite（安全转义路径 `JSON_EXTRACT`）与 MySQL 的文本提取表达式。"""
        if dialect == "sqlite":
            # SQLAlchemy SQLite 方言不会转义路径段中的双引号，显式走 _sqlite_json_path 避免嵌套键失配
            return cast(
                ColumnElement[str],
                func.json_extract(self._tbl.c[self._json_col], self._sqlite_json_path(field_name)).cast(String),
            )
        return cast(ColumnElement[str], self._json_field_node(field_name).as_string())

    def _json_field_type(self, field_name: str, *, dialect: str) -> ColumnElement[str] | None:
        """按方言与列类型构造 JSON 值类型函数（SQLite json_type，PG jsonb_typeof/json_typeof）。"""
        if dialect == "sqlite":
            return cast(
                ColumnElement[str],
                func.json_type(self._tbl.c[self._json_col], self._sqlite_json_path(field_name)),
            )
        if dialect == "postgresql":
            base_type = self._unwrap_json_col_type(dialect="postgresql")
            typeof_fn = func.jsonb_typeof if isinstance(base_type, PgJSONB) else func.json_typeof
            return cast(ColumnElement[str], typeof_fn(self._json_field_node(field_name)))
        return None

    def _json_field_non_empty(self, field_name: str, *, dialect: str) -> ColumnElement[bool]:
        """判断 JSON 标量字段存在且非空/非纯空白，在 SQLite/PG 下额外排除布尔、null、数组与对象。"""
        expr = self._json_field_text(field_name, dialect=dialect)
        checks: list[ColumnElement[bool]] = [expr.is_not(None), func.trim(expr) != ""]
        jtype = self._json_field_type(field_name, dialect=dialect)
        if jtype is not None:
            excluded = ("true", "false", "null", "array", "object") if dialect == "sqlite" else (
                "boolean",
                "null",
                "array",
                "object",
            )
            checks.append(jtype.not_in(excluded))
        return and_(*checks)

    def _json_field_eq(self, field_name: str, target: str, *, dialect: str) -> ColumnElement[bool]:
        """对比 JSON 标量字段与目标字符串（SQLite/PG 下排除布尔及非标量脏值防误撞）。"""
        expr = self._json_field_text(field_name, dialect=dialect)
        jtype = self._json_field_type(field_name, dialect=dialect)
        if jtype is not None:
            excluded = (
                ("true", "false", "null", "array", "object")
                if dialect == "sqlite"
                else ("boolean", "null", "array", "object")
            )
            return and_(expr == target, jtype.not_in(excluded))
        return expr == target

    def _coerce_guard_source(self, raw: Any) -> Any:
        norm = normalize_guard_source(raw)
        if norm is not None:
            return norm
        if raw is None:
            return None
        alias = self._legacy_aliases.get(str(raw).strip().lower())
        return normalize_guard_source(alias) if alias is not None else None

    def _decode_payload(self, row: RowMapping) -> TurnAuditRecord | None:
        raw_bag = row[self._json_col]
        if not isinstance(raw_bag, Mapping):
            return None
        payload = raw_bag.get(self._nested_key) if self._nested_key else raw_bag
        if not isinstance(payload, Mapping) or not ("runId" in payload or "run_id" in payload):
            return None
        data = dict(payload)
        if "guardSource" in data:
            data["guardSource"] = self._coerce_guard_source(data.get("guardSource"))
        elif "guard_source" in data:
            data["guard_source"] = self._coerce_guard_source(data.get("guard_source"))
        raw_phase = data.get("phase")
        if raw_phase is not None and not (isinstance(raw_phase, str) and is_turn_phase(raw_phase)):
            data["phase"] = None
        if "_parent_conv_uid" in row and row["_parent_conv_uid"] is not None:
            existing_conv = data.get("conversation_uid") or data.get("conversationUid") or data.get("conversationId")
            if not str(existing_conv or "").strip():
                data.pop("conversationId", None)
                data.pop("conversationUid", None)
                data["conversation_uid"] = str(row["_parent_conv_uid"])
        elif self._conv_col and self._conv_col in row and row[self._conv_col] is not None:
            existing_conv = data.get("conversation_uid") or data.get("conversationUid") or data.get("conversationId")
            if not str(existing_conv or "").strip():
                data.pop("conversationId", None)
                data.pop("conversationUid", None)
                data["conversation_uid"] = str(row[self._conv_col])
        if "_parent_user_id" in row and row["_parent_user_id"] is not None:
            raw_uid = data.get("user_id")
            if raw_uid is None or str(raw_uid).strip() == "":
                raw_uid = data.get("userId")
            if raw_uid is None or str(raw_uid).strip() == "":
                data.pop("userId", None)
                data["user_id"] = str(row["_parent_user_id"])
        elif self._user_col and self._user_col in row and row[self._user_col] is not None:
            raw_uid = data.get("user_id")
            if raw_uid is None or str(raw_uid).strip() == "":
                raw_uid = data.get("userId")
            if raw_uid is None or str(raw_uid).strip() == "":
                data.pop("userId", None)
                data["user_id"] = str(row[self._user_col])
        if isinstance(data.get("userId"), bool) or isinstance(data.get("user_id"), bool):
            return None
        if "userId" in data and data["userId"] is not None and not isinstance(data["userId"], str):
            data["userId"] = str(data["userId"])
        if "user_id" in data and data["user_id"] is not None and not isinstance(data["user_id"], str):
            data["user_id"] = str(data["user_id"])
        if self._mode_col and self._mode_col in row and row[self._mode_col] is not None:
            raw_mode = data.get("mode")
            if raw_mode is None or str(raw_mode).strip() == "":
                data["mode"] = str(row[self._mode_col])
        if data.get("created_at") is None and data.get("createdAt") is None:
            if self._created_col and self._created_col in row and row[self._created_col] is not None:
                row_dt = _as_utc(row[self._created_col])
                if row_dt is not None:
                    data.pop("createdAt", None)
                    data["created_at"] = row_dt
        return TurnAuditRecord.model_validate(data)

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord:
        cleaned = sanitize_turn_audit(record, self._sanitizer, post_sanitizer=self._post_sanitizer)
        dumped = cleaned.model_dump(by_alias=self._by_alias, mode="json")
        tbl = self._tbl

        async def _op(db: DbExecutor) -> TurnAuditRecord:
            ok_rid, encoded_run_id = self._encode_col_id(self._run_id_col, cleaned.run_id)
            if not ok_rid:
                logger.warning(
                    "EmbeddedJsonAuditStore.record_turn_audit: run_id=%r 无法按 id_codec 编码，跳过写入",
                    cleaned.run_id,
                )
                return cleaned
            conds: list[ColumnElement[bool]] = [tbl.c[self._run_id_col] == encoded_run_id, *self._base_where]
            pj = self._parent_join
            if pj is not None and pj.fk_column in tbl.c:
                if not cleaned.conversation_uid or not cleaned.conversation_uid.strip():
                    logger.warning(
                        "EmbeddedJsonAuditStore.record_turn_audit: 已配置 parent_join 但缺少 conversation_uid，"
                        "跳过写入 run_id=%s",
                        cleaned.run_id,
                    )
                    return cleaned
                owner_norm = _normalize_owner_for_write(cleaned.user_id)
                ok_owner, _encoded_owner = pj.try_encode_owner(owner_norm)
                if not ok_owner:
                    logger.warning(
                        "EmbeddedJsonAuditStore.record_turn_audit: user_id=%r 无法按 parent_join.owner_codec 编码，"
                        "按 Fail-Closed 跳过写入 run_id=%s",
                        cleaned.user_id,
                        cleaned.run_id,
                    )
                    return cleaned
                parent_pk = await _resolve_parent_pk(
                    db,
                    pj,
                    cleaned.conversation_uid,
                    user_id=owner_norm,
                )
                if parent_pk is None:
                    logger.warning(
                        "EmbeddedJsonAuditStore.record_turn_audit: 未找到父会话记录，跳过写入 "
                        "conversation_uid=%s run_id=%s user_id=%s",
                        cleaned.conversation_uid,
                        cleaned.run_id,
                        cleaned.user_id,
                    )
                    return cleaned
                conds.append(tbl.c[pj.fk_column] == parent_pk)
            sel = select(tbl).where(and_(*conds))
            order_cols: list[Any] = []
            if self._created_col and self._created_col in tbl.c:
                order_cols.append(tbl.c[self._created_col].desc())
            order_cols.extend(self._pk_order_cols())
            if order_cols:
                sel = sel.order_by(*order_cols)
            sel = sel.limit(1)
            # PostgreSQL 下加行锁防止并发写丢失 JSON 其他键；SQLite/未知方言安全跳过
            if executor_dialect_name(db, self._sp.dialect_name, explicit_dialect=self._dialect) == "postgresql":
                sel = sel.with_for_update()
            row = (await db.execute(sel)).mappings().first()
            if row is not None:
                bag = dict(row[self._json_col] or {})
                if self._nested_key:
                    bag[self._nested_key] = dumped
                else:
                    bag.update(dumped)
                if self._before_write_json is not None:
                    bag = dict(self._before_write_json(bag))
                # 完整主键精确锁定（修复复合主键仅按单列 _pk_col 更新导致多行误覆写）
                pk_cols = list(tbl.primary_key.columns)
                if pk_cols and all(c.name in row for c in pk_cols):
                    upd_where: ColumnElement[bool] = and_(*(c == row[c.name] for c in pk_cols))
                elif not pk_cols and self._pk_col in tbl.c and self._pk_col in row:
                    upd_where = tbl.c[self._pk_col] == row[self._pk_col]
                else:
                    upd_clauses: list[ColumnElement[bool]] = list(conds)
                    if self._pk_col in tbl.c and self._pk_col in row:
                        upd_clauses.append(tbl.c[self._pk_col] == row[self._pk_col])
                    upd_where = and_(*upd_clauses)
                await db.execute(update(tbl).where(upd_where).values(**{self._json_col: bag}))
            else:
                logger.warning(
                    "EmbeddedJsonAuditStore.record_turn_audit: 未命中目标消息行，跳过内嵌审计写入 "
                    "table=%s run_id=%s conversation_uid=%s",
                    tbl.name,
                    cleaned.run_id,
                    cleaned.conversation_uid,
                )
            return cleaned

        return await self._sp.run_write(_op)

    async def list_turn_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: TurnAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]:
        tbl = self._tbl
        pj = self._parent_join
        use_join = pj is not None and pj.fk_column in tbl.c
        is_json = self._is_json_column()

        if use_join:
            assert pj is not None
            ptbl = pj.sa_table
            cols: list[Any] = [tbl, ptbl.c[pj.conversation_uid_column].label("_parent_conv_uid")]
            if pj.user_id_column and pj.user_id_column in ptbl.c:
                cols.append(ptbl.c[pj.user_id_column].label("_parent_user_id"))
            stmt = select(*cols).select_from(
                tbl.outerjoin(ptbl, tbl.c[pj.fk_column] == ptbl.c[pj.parent_pk_column])
            )
        else:
            ptbl = tbl
            stmt = select(tbl)

        async with self._sp.read_session() as db:
            dialect = executor_dialect_name(db, self._sp.dialect_name, explicit_dialect=self._dialect)
            conds: list[ColumnElement[bool]] = [*self._base_where]
            if is_json:
                # 将审计存在性（排除 NULL/空串/纯空白）下推至 SQL WHERE，消除 500 行拉取上限导致的跨租户饿死
                conds.append(
                    or_(
                        self._json_field_non_empty("runId", dialect=dialect),
                        self._json_field_non_empty("run_id", dialect=dialect),
                    )
                )

            if user_id is not None:
                if self._user_col and self._user_col in tbl.c:
                    try:
                        val = self._owner_codec(user_id) if self._owner_codec else user_id
                    except (ValueError, TypeError):
                        return []
                    conds.append(tbl.c[self._user_col] == val)
                elif use_join and pj is not None and pj.user_id_column and pj.user_id_column in ptbl.c:
                    ok, encoded = pj.try_encode_owner(user_id)
                    if not ok:
                        return []
                    conds.append(ptbl.c[pj.user_id_column] == encoded)
                elif is_json:
                    uid_str = str(user_id)
                    conds.append(
                        or_(
                            self._json_field_eq("userId", uid_str, dialect=dialect),
                            self._json_field_eq("user_id", uid_str, dialect=dialect),
                        )
                    )
                else:
                    logger.warning(
                        "EmbeddedJsonAuditStore.list_turn_audits: 表 %s 无 user_id 映射列且 %s 非 JSON 类型，"
                        "按 Fail-Closed 返回空列表",
                        tbl.name,
                        self._json_col,
                    )
                    return []

            if conversation_uid is not None:
                if self._conv_col and self._conv_col in tbl.c:
                    ok_cid, encoded_cid = self._encode_col_id(self._conv_col, conversation_uid)
                    if not ok_cid:
                        return []
                    conds.append(tbl.c[self._conv_col] == encoded_cid)
                elif use_join and pj is not None:
                    conv_col = ptbl.c[pj.conversation_uid_column]
                    if pj.id_codec is not None and not isinstance(conv_col.type, SaString):
                        ok_cid, encoded_cid = pj.try_encode_id(conversation_uid)
                        if not ok_cid:
                            return []
                        conds.append(conv_col == encoded_cid)
                    else:
                        conds.append(conv_col == conversation_uid)
                elif is_json:
                    conds.append(
                        or_(
                            self._json_field_eq("conversationUid", conversation_uid, dialect=dialect),
                            self._json_field_eq("conversation_uid", conversation_uid, dialect=dialect),
                            self._json_field_eq("conversationId", conversation_uid, dialect=dialect),
                        )
                    )
                else:
                    logger.warning(
                        "EmbeddedJsonAuditStore.list_turn_audits: 表 %s 无 conversation_uid 映射列且 %s 非 JSON 类型，"
                        "按 Fail-Closed 返回空列表",
                        tbl.name,
                        self._json_col,
                    )
                    return []

            if mode is not None:
                if self._mode_col and self._mode_col in tbl.c:
                    conds.append(tbl.c[self._mode_col] == mode)
                elif is_json:
                    conds.append(self._json_field_eq("mode", mode, dialect=dialect))
                else:
                    logger.warning(
                        "EmbeddedJsonAuditStore.list_turn_audits: 表 %s 无 mode 映射列且 %s 非 JSON 类型，"
                        "按 Fail-Closed 返回空列表",
                        tbl.name,
                        self._json_col,
                    )
                    return []

            if status is not None:
                if is_json:
                    conds.append(self._json_field_eq("status", str(status), dialect=dialect))
                else:
                    logger.warning(
                        "EmbeddedJsonAuditStore.list_turn_audits: 列 %s 非 JSON 类型，无法按 status 过滤，"
                        "按 Fail-Closed 返回空列表",
                        self._json_col,
                    )
                    return []

            if conds:
                stmt = stmt.where(and_(*conds))
            order_cols: list[Any] = []
            if self._created_col and self._created_col in tbl.c:
                order_cols.append(tbl.c[self._created_col].desc())
            order_cols.extend(self._pk_order_cols())
            if order_cols:
                stmt = stmt.order_by(*order_cols)
            stmt = stmt.offset(max(0, int(offset))).limit(max(0, int(limit)))
            rows = (await db.execute(stmt)).mappings().all()

        results: list[TurnAuditRecord] = []
        for row in rows:
            rec = self._decode_payload(row)
            if rec is not None:
                results.append(rec)
        return results


class _TurnAuditSubStore(Protocol):
    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord: ...

    async def list_turn_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: TurnAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]: ...


class _ToolAuditSubStore(Protocol):
    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord: ...

    async def list_tool_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        run_id: str | None = None,
        mode: str | None = None,
        status: ToolAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ToolAuditRecord]: ...


class CompositeAuditStore:
    """组合审计门面：将 TurnAudit（如 EmbeddedJsonAuditStore）与 ToolAudit 合成为标准 AuditStore。"""

    def __init__(
        self,
        *,
        turn_store: _TurnAuditSubStore,
        tool_store: _ToolAuditSubStore,
    ) -> None:
        self._turn_store = turn_store
        self._tool_store = tool_store

    async def record_turn_audit(self, record: TurnAuditRecord) -> TurnAuditRecord:
        """委托底层轮次审计适配器写入单条轮次审计记录。"""
        return await self._turn_store.record_turn_audit(record)

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord:
        """委托底层工具审计适配器写入单条工具审计记录。"""
        return await self._tool_store.record_tool_audit(record)

    async def record_tool_audits_batch(
        self,
        records: Sequence[ToolAuditRecord],
    ) -> list[ToolAuditRecord]:
        """委托底层工具审计适配器批量写入工具审计记录（未实现批量方法时自动回退）。"""
        return await record_tool_audits_batch(self._tool_store, records)

    async def list_turn_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: TurnAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]:
        """委托底层轮次审计适配器分页查询轮次审计列表。"""
        return await self._turn_store.list_turn_audits(
            user_id=user_id,
            conversation_uid=conversation_uid,
            mode=mode,
            status=status,
            limit=limit,
            offset=offset,
        )

    async def list_tool_audits(
        self,
        *,
        user_id: str | int | None = None,
        conversation_uid: str | None = None,
        run_id: str | None = None,
        mode: str | None = None,
        status: ToolAuditStatus | str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ToolAuditRecord]:
        """委托底层工具审计适配器分页查询工具审计列表。"""
        return await self._tool_store.list_tool_audits(
            user_id=user_id,
            conversation_uid=conversation_uid,
            run_id=run_id,
            mode=mode,
            status=status,
            limit=limit,
            offset=offset,
        )


__all__ = [
    "CompositeAuditStore",
    "EmbeddedAuditOptions",
    "EmbeddedAuditTableSpec",
    "EmbeddedJsonAuditStore",
]
