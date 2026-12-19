"""模式 A 工具调用审计适配器（支持单表直存、ParentJoinSpec 与缺列 Fail-Closed）。"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Sequence
from typing import Any, cast

from sqlalchemy import Boolean as SaBoolean
from sqlalchemy import ColumnElement, RowMapping, and_, select
from sqlalchemy import String as SaString
from tidaltolabs.agent_core import TextSanitizer
from tidaltolabs.agent_protocol import ToolAuditRecord, ToolAuditStatus
from tidaltolabs.agent_runtime import sanitize_tool_audit

from tidaltolabs.agent_runtime_sqlalchemy._utils import (
    _as_utc_req,
    _normalize_owner_for_write,
    _utc_now,
)
from tidaltolabs.agent_runtime_sqlalchemy.adapters.mapping import TableMappingSpec, _resolve_parent_pk
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
)

logger = logging.getLogger(__name__)


class MappedSqlToolAuditStore:
    """模式 A 工具调用审计适配器（支持单表直存与 ParentJoinSpec 父表外键关联）。"""

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        mapping: TableMappingSpec,
        *,
        sanitizer: TextSanitizer | None = None,
        post_sanitizer: Callable[[ToolAuditRecord], ToolAuditRecord] | None = None,
        status_resolver: Callable[[RowMapping], ToolAuditStatus] | None = None,
        row_enricher: Callable[[ToolAuditRecord, RowMapping], ToolAuditRecord] | None = None,
        max_scan_rows: int = 5000,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._m = mapping
        self._sanitizer = sanitizer or TextSanitizer()
        self._post_sanitizer = post_sanitizer
        self._status_resolver = status_resolver
        self._row_enricher = row_enricher
        self._max_scan_rows = max(1, int(max_scan_rows))

    def _derive_status(self, row: RowMapping) -> ToolAuditStatus:
        """从独立状态列、自定义解析器或 `ok/error_code` 推导标准化工具调用状态。"""
        m = self._m
        if m.has_col("status"):
            raw = m.get_val(row, "status")
            if raw is not None and str(raw).strip():
                return cast(ToolAuditStatus, m.decode_status(str(raw)))
        if self._status_resolver is not None:
            return self._status_resolver(row)
        ok_val = bool(m.get_val(row, "ok", True))
        if ok_val:
            return "ok"
        err_code = str(m.get_val(row, "error_code") or "").upper()
        if any(tok in err_code for tok in ("FORBIDDEN", "DENIED", "BLOCKED")):
            return "blocked"
        return "error"

    def _row_to_tool(self, row: RowMapping) -> ToolAuditRecord:
        m = self._m
        status_val = self._derive_status(row)
        conv_uid = m.get_val(row, "conversation_uid") if m.has_col("conversation_uid") else None
        if conv_uid is None and "_parent_conv_uid" in row:
            conv_uid = row["_parent_conv_uid"]
        user_val = m.get_val(row, "user_id") if m.has_col("user_id") else row.get("_parent_user_id", "")
        rec = ToolAuditRecord(
            audit_uid=str(m.get_val(row, "audit_uid") or f"aud_{uuid.uuid4().hex[:10]}"),
            run_id=str(m.get_val(row, "run_id")),
            conversation_uid=str(conv_uid or ""),
            message_uid=m.opt_str(row, "message_uid"),
            user_id=str(user_val or ""),
            mode=str(m.get_val(row, "mode") or "default"),
            step_id=str(m.get_val(row, "step_id") or "") if m.has_col("step_id") else "",
            parent_step_id=m.opt_str(row, "parent_step_id"),
            subagent_id=m.opt_str(row, "subagent_id"),
            phase=str(m.get_val(row, "phase") or ""),
            tool_name=str(m.get_val(row, "tool_name")),
            pack=str(m.get_val(row, "pack") or "core"),
            risk_level=str(m.get_val(row, "risk_level") or "read") if m.has_col("risk_level") else "read",
            status=status_val,
            ok=bool(m.get_val(row, "ok", True)),
            masked=bool(m.get_val(row, "masked", False)) if m.has_col("masked") else False,
            guard_passed=m.get_val(row, "guard_passed") if m.has_col("guard_passed") else None,
            retry_count=int(m.get_val(row, "retry_count") or 0) if m.has_col("retry_count") else 0,
            latency_ms=int(m.get_val(row, "latency_ms") or 0) if m.has_col("latency_ms") else 0,
            error_code=m.opt_str(row, "error_code"),
            reject_reason=m.opt_str(row, "reject_reason"),
            args_summary=dict(m.get_val(row, "args_summary") or {}) if m.has_col("args_summary") else {},
            result_summary=dict(m.get_val(row, "result_summary") or {}) if m.has_col("result_summary") else {},
            metadata=dict(m.get_val(row, "metadata") or {}) if m.has_col("metadata") else {},
            created_at=_as_utc_req(m.get_val(row, "created_at")) if m.has_col("created_at") else _utc_now(),
        )
        return self._row_enricher(rec, row) if self._row_enricher is not None else rec

    def _build_insert_values(self, cleaned: ToolAuditRecord) -> dict[str, Any]:
        """构建单条工具审计写入列映射字典（空串 user_id 归一化为 None 防 int('') 崩溃）。"""
        m = self._m
        values: dict[str, Any] = {
            **m.fixed_values,
            m.col_name("run_id"): m.encode_id_for_col("run_id", cleaned.run_id),
            m.col_name("mode"): cleaned.mode,
            m.col_name("tool_name"): cleaned.tool_name,
        }
        owner_norm = _normalize_owner_for_write(cleaned.user_id)
        m.put_optional(values, "user_id", m.encode_owner(owner_norm))
        audit_uid_val: Any = cleaned.audit_uid
        if m.has_col("audit_uid") and not isinstance(m.col("audit_uid").type, SaString):
            audit_col = m.col("audit_uid")
            autoinc = getattr(audit_col, "autoincrement", True)
            is_autoinc = (autoinc is True) or (
                autoinc == "auto"
                and len(m.sa_table.primary_key.columns) == 1
                and not audit_col.foreign_keys
            )
            if getattr(audit_col, "primary_key", False) and is_autoinc:
                # 映射至单列非外键整型自增主键时优先跳过写入，交由数据库自动生成
                audit_uid_val = None
            elif m.id_codec is not None:
                audit_uid_val = m.encode_id(cleaned.audit_uid)
            else:
                audit_uid_val = None
        message_uid_val: Any = cleaned.message_uid
        if m.has_col("message_uid") and not isinstance(m.col("message_uid").type, SaString):
            if isinstance(cleaned.message_uid, str) and not cleaned.message_uid.strip():
                message_uid_val = None
            else:
                message_uid_val = m.encode_id(cleaned.message_uid)
        ok_write_val: Any = cleaned.ok
        if m.has_col("ok") and not isinstance(m.col("ok").type, SaBoolean):
            ok_write_val = 1 if cleaned.ok else 0
        optional_fields: dict[str, Any] = {
            "audit_uid": audit_uid_val,
            "conversation_uid": m.encode_id_for_col("conversation_uid", cleaned.conversation_uid),
            "message_uid": message_uid_val,
            "step_id": cleaned.step_id,
            "parent_step_id": cleaned.parent_step_id,
            "subagent_id": cleaned.subagent_id,
            "phase": cleaned.phase,
            "pack": cleaned.pack,
            "risk_level": cleaned.risk_level,
            "status": m.encode_status(cleaned.status),
            "ok": ok_write_val,
            "masked": cleaned.masked,
            "guard_passed": cleaned.guard_passed,
            "retry_count": cleaned.retry_count,
            "latency_ms": cleaned.latency_ms,
            "error_code": cleaned.error_code,
            "reject_reason": cleaned.reject_reason,
            "args_summary": dict(cleaned.args_summary),
            "result_summary": dict(cleaned.result_summary),
            "metadata": dict(cleaned.metadata),
            "created_at": m.encode_datetime("created_at", _as_utc_req(cleaned.created_at)),
        }
        for logical, val in optional_fields.items():
            m.put_optional(values, logical, val)
        return values

    async def _attach_parent_fk(
        self,
        db: DbExecutor,
        values: dict[str, Any],
        cleaned: ToolAuditRecord,
        fk_cache: dict[tuple[str, str], Any],
    ) -> None:
        """为工具审计行回填父会话外键；批量写入时复用会话级外键缓存避免重复查表。"""
        m = self._m
        tbl = m.sa_table
        pj = m.parent_join
        if pj is None or pj.fk_column not in tbl.c or pj.fk_column in values:
            return
        if not cleaned.conversation_uid:
            if tbl.c[pj.fk_column].nullable is False:
                raise KeyError("工具审计缺少 conversation_uid，无法解析非空父会话外键")
            return
        owner_norm = _normalize_owner_for_write(cleaned.user_id)
        cache_key = (cleaned.conversation_uid, "" if owner_norm is None else str(owner_norm))
        if cache_key not in fk_cache:
            fk_cache[cache_key] = await _resolve_parent_pk(
                db,
                pj,
                cleaned.conversation_uid,
                user_id=owner_norm,
            )
        fk_val = fk_cache[cache_key]
        if fk_val is not None:
            values[pj.fk_column] = fk_val
        elif tbl.c[pj.fk_column].nullable is False:
            raise KeyError(f"无法为工具审计解析父会话外键: {cleaned.conversation_uid!r}")

    async def record_tool_audit(self, record: ToolAuditRecord) -> ToolAuditRecord:
        cleaned = sanitize_tool_audit(record, self._sanitizer, post_sanitizer=self._post_sanitizer)
        tbl = self._m.sa_table
        values = self._build_insert_values(cleaned)

        async def _op(db: DbExecutor) -> ToolAuditRecord:
            await self._attach_parent_fk(db, values, cleaned, {})
            await db.execute(tbl.insert().values(**values))
            return cleaned

        return await self._sp.run_write(_op)

    async def record_tool_audits_batch(
        self,
        records: Sequence[ToolAuditRecord],
    ) -> list[ToolAuditRecord]:
        """单事务批量写入工具审计记录，并按会话去重缓存父表外键查询。"""
        if not records:
            return []
        # 批内按非空 audit_uid 去重（后写覆盖先写），避免批量重复写入同一审计记录
        dedup_map: dict[str, ToolAuditRecord] = {}
        cleaned_list: list[ToolAuditRecord] = []
        for rec in records:
            cleaned = sanitize_tool_audit(rec, self._sanitizer, post_sanitizer=self._post_sanitizer)
            if cleaned.audit_uid:
                if cleaned.audit_uid not in dedup_map:
                    dedup_map[cleaned.audit_uid] = cleaned
                    cleaned_list.append(cleaned)
                else:
                    dedup_map[cleaned.audit_uid] = cleaned
            else:
                cleaned_list.append(cleaned)
        cleaned_list = [dedup_map[r.audit_uid] if r.audit_uid else r for r in cleaned_list]
        tbl = self._m.sa_table

        async def _op(db: DbExecutor) -> list[ToolAuditRecord]:
            fk_cache: dict[tuple[str, str], Any] = {}
            pending_group: list[dict[str, Any]] = []
            pending_keys: tuple[str, ...] | None = None
            for cleaned in cleaned_list:
                values = self._build_insert_values(cleaned)
                await self._attach_parent_fk(db, values, cleaned, fk_cache)
                keys_sig = tuple(sorted(values.keys()))
                if pending_keys is None or keys_sig == pending_keys:
                    pending_group.append(values)
                    pending_keys = keys_sig
                else:
                    await db.execute(tbl.insert(), pending_group)
                    pending_group = [values]
                    pending_keys = keys_sig
            if pending_group:
                await db.execute(tbl.insert(), pending_group)
            return cleaned_list

        return await self._sp.run_write(_op)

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
        m = self._m
        tbl = m.sa_table
        pj = m.parent_join
        use_join = pj is not None and pj.fk_column in tbl.c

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

        conds: list[ColumnElement[bool]] = [*m.base_where]
        if user_id is not None:
            if m.has_col("user_id"):
                ok, encoded = m.try_encode_owner(user_id)
                if not ok:
                    return []
                conds.append(m.col("user_id") == encoded)
            elif use_join and pj is not None and pj.user_id_column and pj.user_id_column in ptbl.c:
                ok, encoded = pj.try_encode_owner(user_id)
                if not ok:
                    return []
                conds.append(ptbl.c[pj.user_id_column] == encoded)
            else:
                logger.warning(
                    "MappedSqlToolAuditStore.list_tool_audits: 表 %s 缺少 user_id 且无可用父表属主列，返回空列表",
                    tbl.name,
                )
                return []
        if conversation_uid is not None:
            if m.has_col("conversation_uid"):
                ok_cid, enc_cid = m.try_encode_id_for_col("conversation_uid", conversation_uid)
                if not ok_cid:
                    return []
                conds.append(m.col("conversation_uid") == enc_cid)
            elif use_join and pj is not None:
                conv_col = ptbl.c[pj.conversation_uid_column]
                if pj.id_codec is not None and not isinstance(conv_col.type, SaString):
                    ok_cid, enc_cid = pj.try_encode_id(conversation_uid)
                    if not ok_cid:
                        return []
                    conds.append(conv_col == enc_cid)
                else:
                    conds.append(conv_col == conversation_uid)
            else:
                logger.warning(
                    "MappedSqlToolAuditStore.list_tool_audits: 表 %s 缺少 conversation_uid 且无 parent_join，"
                    "返回空列表",
                    tbl.name,
                )
                return []
        if run_id is not None:
            if not m.has_col("run_id"):
                logger.warning(
                    "MappedSqlToolAuditStore.list_tool_audits: 表 %s 缺少 run_id 列，按 Fail-Closed 返回空列表",
                    tbl.name,
                )
                return []
            ok_rid, enc_rid = m.try_encode_id_for_col("run_id", run_id)
            if not ok_rid:
                return []
            conds.append(m.col("run_id") == enc_rid)
        if mode is not None:
            if not m.has_col("mode"):
                logger.warning(
                    "MappedSqlToolAuditStore.list_tool_audits: 表 %s 缺少 mode 列，按 Fail-Closed 返回空列表",
                    tbl.name,
                )
                return []
            conds.append(m.col("mode") == mode)
        need_mem_status_filter = status is not None and not m.has_col("status")
        if status is not None:
            if m.has_col("status"):
                conds.append(m.col("status") == m.encode_status(str(status)))
            elif self._status_resolver is None and m.has_col("ok"):
                ok_col = m.col("ok")
                is_ok_target = str(status) == "ok"
                if isinstance(ok_col.type, SaBoolean):
                    conds.append(ok_col.is_(is_ok_target))
                else:
                    conds.append(ok_col == (1 if is_ok_target else 0))
        if conds:
            stmt = stmt.where(and_(*conds))
        order_cols: list[Any] = []
        if m.has_col("created_at"):
            order_cols.append(m.col("created_at").desc())
        if m.has_col("audit_uid"):
            order_cols.append(m.col("audit_uid").desc())
        else:
            pk_cols = list(tbl.primary_key.columns)
            if pk_cols:
                order_cols.append(pk_cols[0].desc())
        if order_cols:
            stmt = stmt.order_by(*order_cols)
        fetch_limit = min(self._max_scan_rows, max((limit + offset) * 4, 500))
        if need_mem_status_filter:
            stmt = stmt.limit(fetch_limit)
        else:
            stmt = stmt.offset(offset).limit(limit)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
        decoded = [self._row_to_tool(r) for r in rows]
        if need_mem_status_filter:
            if len(rows) >= fetch_limit:
                logger.warning(
                    "MappedSqlToolAuditStore 内存状态过滤触达扫描上限（fetch_limit=%s, max_scan_rows=%s），"
                    "结果可能被截断",
                    fetch_limit,
                    self._max_scan_rows,
                )
            target = str(status)
            filtered = [rec for rec in decoded if rec.status == target]
            return filtered[offset : offset + limit]
        return decoded


__all__ = ["MappedSqlToolAuditStore"]
