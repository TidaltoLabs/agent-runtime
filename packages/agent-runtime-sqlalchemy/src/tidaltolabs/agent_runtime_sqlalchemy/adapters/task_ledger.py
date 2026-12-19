"""模式 A 异步任务账本适配器（支持真实 artifact_uid 扁平列、外键 JOIN、Fail-Closed 过滤）。"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any, cast

from sqlalchemy import ColumnElement, CursorResult, RowMapping, and_, func, select, update
from sqlalchemy import String as SaString
from tidaltolabs.agent_protocol import ArtifactRef, AsyncTaskRecord, TaskStatus

from tidaltolabs.agent_runtime_sqlalchemy._utils import (
    _as_utc,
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


class MappedSqlTaskLedgerStore:
    """模式 A 异步任务账本适配器（实现 TaskLedgerPort，支持扁平产物列、外键 JOIN、时间戳与属主校验）。"""

    _TERMINAL_LOGICAL: frozenset[str] = frozenset({"succeeded", "failed", "cancelled", "interrupted", "expired"})

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        mapping: TableMappingSpec,
        *,
        allow_legacy_task_uid_artifact_fallback: bool = False,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        self._m = mapping
        self._allow_legacy_task_uid_artifact_fallback = bool(allow_legacy_task_uid_artifact_fallback)

    def _check_flat_artifact_uid_column(self, task_uid: str) -> None:
        """扁平产物写入前校验 artifact_uid 列是否存在，默认 Fail-Closed 拒绝伪造回退。"""
        m = self._m
        if m.has_col("artifact_uid"):
            return
        if not self._allow_legacy_task_uid_artifact_fallback:
            raise ValueError(
                f"表 {m.sa_table.name!r} 使用扁平产物列但缺少映射列 {m.col_name('artifact_uid')!r}"
                f"（逻辑字段 'artifact_uid'），请补充列映射或显式开启 allow_legacy_task_uid_artifact_fallback=True。"
            )
        logger.warning(
            "MappedSqlTaskLedgerStore: 表 %s 缺少 artifact_uid 列，已按兼容开关回退 task_uid=%s",
            m.sa_table.name,
            task_uid,
        )

    def _row_to_task(self, row: RowMapping) -> AsyncTaskRecord:
        m = self._m
        raw_db_status = str(m.get_val(row, "status"))
        stage_val = str(m.get_val(row, "stage") or "") if m.has_col("stage") else ""
        if (
            raw_db_status == m.encode_status("failed")
            and stage_val == "interrupted"
            and "interrupted" not in m.db_to_status
        ):
            logical_status = "interrupted"
        else:
            logical_status = m.decode_status(raw_db_status)

        artifact: ArtifactRef | None = None
        if m.has_col("artifact") and isinstance(m.get_val(row, "artifact"), Mapping):
            artifact = ArtifactRef.model_validate(m.get_val(row, "artifact"))
        elif m.has_col("storage_key") and m.get_val(row, "storage_key"):
            uid = str(m.get_val(row, "task_uid"))
            raw_art_uid = m.get_val(row, "artifact_uid") if m.has_col("artifact_uid") else None
            if raw_art_uid is not None and str(raw_art_uid).strip():
                artifact_uid = str(raw_art_uid)
            elif self._allow_legacy_task_uid_artifact_fallback:
                logger.warning(
                    "MappedSqlTaskLedgerStore: 表 %s 扁平产物行缺少 artifact_uid，已按兼容开关回退 task_uid=%s",
                    m.sa_table.name,
                    uid,
                )
                artifact_uid = uid
            else:
                raise ValueError(
                    f"表 {m.sa_table.name!r} 的扁平产物行缺少有效 'artifact_uid'（task_uid={uid!r}），"
                    "默认禁止伪造回退为 task_uid。"
                )
            flat_exp = _as_utc(m.get_val(row, "expires_at")) if m.has_col("expires_at") else None
            artifact = ArtifactRef(
                artifact_uid=artifact_uid,
                filename=str(m.get_val(row, "file_name") or f"{uid}.bin") if m.has_col("file_name") else f"{uid}.bin",
                mime_type=(
                    str(m.get_val(row, "file_mime") or "application/octet-stream")
                    if m.has_col("file_mime")
                    else "application/octet-stream"
                ),
                size_bytes=int(m.get_val(row, "file_size_bytes") or 0) if m.has_col("file_size_bytes") else 0,
                storage_key=str(m.get_val(row, "storage_key")),
                expires_at=flat_exp,
            )

        conv_raw = m.get_val(row, "conversation_uid") if m.has_col("conversation_uid") else None
        if conv_raw is None and "_parent_conv_uid" in row:
            conv_raw = row["_parent_conv_uid"]
        owner_raw = m.get_val(row, "owner_id") if m.has_col("owner_id") else None
        if owner_raw is None and "_parent_user_id" in row:
            owner_raw = row["_parent_user_id"]
        return AsyncTaskRecord(
            task_uid=str(m.get_val(row, "task_uid")),
            task_type=str(m.get_val(row, "task_type")),
            title=str(m.get_val(row, "title") or ""),
            status=cast(TaskStatus, logical_status),
            conversation_uid=str(conv_raw) if conv_raw is not None else None,
            owner_id=str(owner_raw) if owner_raw is not None and str(owner_raw) != "" else None,
            worker_id=(
                str(m.get_val(row, "worker_id"))
                if m.has_col("worker_id") and m.get_val(row, "worker_id") is not None
                else None
            ),
            stage=stage_val or None,
            progress_pct=int(m.get_val(row, "progress_pct") or 0) if m.has_col("progress_pct") else 0,
            artifact=artifact,
            summary_payload=dict(m.get_val(row, "summary_payload") or {}) if m.has_col("summary_payload") else {},
            error_message=(
                str(m.get_val(row, "error_message"))
                if m.has_col("error_message") and m.get_val(row, "error_message") is not None
                else None
            ),
            created_at=_as_utc_req(m.get_val(row, "created_at")) if m.has_col("created_at") else _utc_now(),
            updated_at=_as_utc_req(m.get_val(row, "updated_at")) if m.has_col("updated_at") else _utc_now(),
        )

    def _active_db_statuses(self) -> list[str]:
        return list(dict.fromkeys([self._m.encode_status("queued"), self._m.encode_status("running")]))

    def _where_with_base(self, *clauses: ColumnElement[bool]) -> ColumnElement[bool]:
        all_clauses = [*self._m.base_where, *clauses]
        return and_(*all_clauses) if len(all_clauses) > 1 else all_clauses[0]

    def _has_parent_owner_col(self) -> bool:
        pj = self._m.parent_join
        return (
            pj is not None
            and pj.fk_column in self._m.sa_table.c
            and pj.user_id_column is not None
            and bool(pj.user_id_column)
            and pj.user_id_column in pj.sa_table.c
        )

    def _owner_unverifiable(self, owner_id: str | int | None) -> bool:
        return owner_id is not None and not self._m.has_col("owner_id") and not self._has_parent_owner_col()

    def _owner_filter_clauses(
        self,
        owner_id: str | int | None,
        *,
        for_update: bool = False,
    ) -> tuple[bool, list[ColumnElement[bool]]]:
        m = self._m
        if owner_id is None:
            return True, []
        if m.has_col("owner_id"):
            ok, encoded = m.try_encode_owner(owner_id)
            if not ok:
                return False, []
            return True, [m.col("owner_id") == encoded]
        if self._has_parent_owner_col():
            pj = m.parent_join
            assert pj is not None and pj.user_id_column is not None
            ptbl = pj.sa_table
            ok, encoded_owner = pj.try_encode_owner(owner_id)
            if not ok:
                return False, []
            if for_update:
                subq = select(ptbl.c[pj.parent_pk_column]).where(ptbl.c[pj.user_id_column] == encoded_owner)
                return True, [m.sa_table.c[pj.fk_column].in_(subq)]
            return True, [ptbl.c[pj.user_id_column] == encoded_owner]
        logger.warning(
            "MappedSqlTaskLedgerStore: 表 %s 缺少 owner_id 且未配置可用父表属主列，按 Fail-Closed 拒绝匹配",
            m.sa_table.name,
        )
        return False, []

    def _select_stmt(self) -> Any:
        m = self._m
        tbl = m.sa_table
        pj = m.parent_join
        if pj is not None and pj.fk_column in tbl.c:
            ptbl = pj.sa_table
            cols: list[Any] = [tbl, ptbl.c[pj.conversation_uid_column].label("_parent_conv_uid")]
            if pj.user_id_column and pj.user_id_column in ptbl.c:
                cols.append(ptbl.c[pj.user_id_column].label("_parent_user_id"))
            return select(*cols).select_from(
                tbl.outerjoin(ptbl, tbl.c[pj.fk_column] == ptbl.c[pj.parent_pk_column])
            )
        return select(tbl)

    async def create_task(self, record: AsyncTaskRecord) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table
        now = _utc_now()
        owner_norm = _normalize_owner_for_write(record.owner_id)
        encoded_task_uid = m.encode_id_for_col("task_uid", record.task_uid)
        values: dict[str, Any] = {
            **m.fixed_values,
            m.col_name("task_uid"): encoded_task_uid,
            m.col_name("task_type"): record.task_type,
            m.col_name("title"): record.title,
            m.col_name("status"): m.encode_status(record.status),
        }
        m.put_optional(values, "conversation_uid", m.encode_id_for_col("conversation_uid", record.conversation_uid))
        m.put_optional(values, "owner_id", m.encode_owner(owner_norm))
        m.put_optional(values, "worker_id", record.worker_id)
        m.put_optional(values, "stage", record.stage or "queued")
        m.put_optional(values, "progress_pct", record.progress_pct)
        m.put_optional(values, "summary_payload", dict(record.summary_payload))
        m.put_optional(values, "error_message", record.error_message)
        m.put_optional(
            values,
            "artifact",
            record.artifact.model_dump(by_alias=True, mode="json") if record.artifact else None,
        )
        if record.artifact is not None:
            if not str(record.artifact.artifact_uid or "").strip():
                raise ValueError(
                    f"表 {tbl.name!r} 写入产物时 artifact.artifact_uid 不能为空（task_uid={record.task_uid!r}）。"
                )
            if not m.has_col("artifact") and m.has_col("storage_key"):
                self._check_flat_artifact_uid_column(record.task_uid)
            m.put_optional(values, "artifact_uid", m.encode_id_for_col("artifact_uid", record.artifact.artifact_uid))
            m.put_optional(values, "storage_key", record.artifact.storage_key)
            m.put_optional(values, "file_name", record.artifact.filename)
            m.put_optional(values, "file_mime", record.artifact.mime_type)
            m.put_optional(values, "file_size_bytes", record.artifact.size_bytes)
            if record.artifact.expires_at is not None:
                m.put_optional(values, "expires_at", m.encode_datetime("expires_at", record.artifact.expires_at))
        m.put_optional(values, "created_at", m.encode_datetime("created_at", _as_utc(record.created_at) or now))
        m.put_optional(values, "updated_at", m.encode_datetime("updated_at", _as_utc(record.updated_at) or now))
        if record.status == "running":
            m.put_optional(values, "started_at", m.encode_datetime("started_at", now))

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            pj = m.parent_join
            if pj is not None and pj.fk_column in tbl.c and pj.fk_column not in values:
                if record.conversation_uid:
                    fk_val = await _resolve_parent_pk(
                        db,
                        pj,
                        record.conversation_uid,
                        user_id=owner_norm,
                    )
                    if fk_val is not None:
                        values[pj.fk_column] = fk_val
                    elif tbl.c[pj.fk_column].nullable is False:
                        raise KeyError(f"无法为任务解析父会话外键 {record.conversation_uid!r}")
                elif tbl.c[pj.fk_column].nullable is False:
                    raise KeyError("任务缺少 conversation_uid，无法解析非空父会话外键")
            await db.execute(tbl.insert().values(**values))
            stmt_fresh = self._select_stmt().where(self._where_with_base(m.col("task_uid") == encoded_task_uid))
            fresh = (await db.execute(stmt_fresh)).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def get_task(
        self,
        task_uid: str,
        *,
        owner_id: str | int | None = None,
    ) -> AsyncTaskRecord | None:
        m = self._m
        if self._owner_unverifiable(owner_id):
            return None
        ok_tid, encoded_task_uid = m.try_encode_id_for_col("task_uid", task_uid)
        if not ok_tid:
            return None
        owner_ok, owner_conds = self._owner_filter_clauses(owner_id, for_update=False)
        if not owner_ok:
            return None
        conds: list[ColumnElement[bool]] = [
            m.col("task_uid") == encoded_task_uid,
            *owner_conds,
        ]
        async with self._sp.read_session() as db:
            row = (
                await db.execute(self._select_stmt().where(self._where_with_base(*conds)))
            ).mappings().first()
        return self._row_to_task(row) if row is not None else None

    async def list_tasks(
        self,
        *,
        conversation_uid: str | None = None,
        owner_id: str | int | None = None,
        status: TaskStatus | None = None,
        limit: int = 50,
    ) -> list[AsyncTaskRecord]:
        m = self._m
        tbl = m.sa_table
        pj = m.parent_join
        if self._owner_unverifiable(owner_id):
            return []
        conds: list[ColumnElement[bool]] = []
        if conversation_uid is not None:
            if m.has_col("conversation_uid"):
                ok_cid, enc_cid = m.try_encode_id_for_col("conversation_uid", conversation_uid)
                if not ok_cid:
                    return []
                conds.append(m.col("conversation_uid") == enc_cid)
            elif pj is not None and pj.fk_column in tbl.c:
                conv_col = pj.sa_table.c[pj.conversation_uid_column]
                if pj.id_codec is not None and not isinstance(conv_col.type, SaString):
                    ok_cid, enc_cid = pj.try_encode_id(conversation_uid)
                    if not ok_cid:
                        return []
                    conds.append(conv_col == enc_cid)
                else:
                    conds.append(conv_col == conversation_uid)
            else:
                logger.warning(
                    "MappedSqlTaskLedgerStore.list_tasks: 表 %s 缺少 conversation_uid 且无 parent_join，返回空列表",
                    tbl.name,
                )
                return []
        owner_ok, owner_conds = self._owner_filter_clauses(owner_id, for_update=False)
        if not owner_ok:
            return []
        conds.extend(owner_conds)
        if status is not None:
            encoded_status = m.encode_status(status)
            if (
                status == "interrupted"
                and encoded_status == m.encode_status("failed")
                and "interrupted" not in m.db_to_status
            ):
                if not m.has_col("stage"):
                    logger.warning(
                        "MappedSqlTaskLedgerStore.list_tasks: 表 %s 将 interrupted 映射为 failed 但缺少 stage 列，"
                        "按 Fail-Closed 返回空列表",
                        tbl.name,
                    )
                    return []
                conds.append(and_(m.col("status") == encoded_status, m.col("stage") == "interrupted"))
            else:
                conds.append(m.col("status") == encoded_status)
        stmt = self._select_stmt()
        all_conds = [*m.base_where, *conds]
        if all_conds:
            stmt = stmt.where(and_(*all_conds))
        if m.has_col("created_at"):
            stmt = stmt.order_by(m.col("created_at").desc())
        stmt = stmt.limit(limit)
        async with self._sp.read_session() as db:
            rows = (await db.execute(stmt)).mappings().all()
        return [self._row_to_task(r) for r in rows]

    async def update_task_progress(
        self,
        task_uid: str,
        *,
        status: TaskStatus | None = None,
        stage: str | None = None,
        progress_pct: int | None = None,
        summary_payload: dict[str, Any] | None = None,
        owner_id: str | int | None = None,
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table
        if self._owner_unverifiable(owner_id):
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_tid, encoded_task_uid = m.try_encode_id_for_col("task_uid", task_uid)
        if not ok_tid:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_sel, owner_select_conds = self._owner_filter_clauses(owner_id, for_update=False)
        ok_upd, owner_update_conds = self._owner_filter_clauses(owner_id, for_update=True)
        if not ok_sel or not ok_upd:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = self._select_stmt().where(
                self._where_with_base(m.col("task_uid") == encoded_task_uid, *owner_select_conds)
            )
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在或无权操作: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            now = _utc_now()
            values: dict[str, Any] = {}
            if status is not None:
                values[m.col_name("status")] = m.encode_status(status)
                if status == "running" and m.has_col("started_at"):
                    values[m.col_name("started_at")] = func.coalesce(
                        m.col("started_at"),
                        m.encode_datetime("started_at", now),
                    )
            if stage is not None and m.has_col("stage"):
                values[m.col_name("stage")] = stage
            if progress_pct is not None and m.has_col("progress_pct"):
                values[m.col_name("progress_pct")] = progress_pct
            if summary_payload and m.has_col("summary_payload"):
                merged = dict(current.summary_payload)
                merged.update(summary_payload)
                values[m.col_name("summary_payload")] = merged
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)
            if values:
                await db.execute(
                    update(tbl)
                    .where(
                        self._where_with_base(
                            m.col("task_uid") == encoded_task_uid,
                            m.col("status").in_(self._active_db_statuses()),
                            *owner_update_conds,
                        )
                    )
                    .values(**values)
                )
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def complete_task(
        self,
        task_uid: str,
        *,
        artifact: ArtifactRef | None = None,
        summary_payload: dict[str, Any] | None = None,
        owner_id: str | int | None = None,
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table
        if self._owner_unverifiable(owner_id):
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_tid, encoded_task_uid = m.try_encode_id_for_col("task_uid", task_uid)
        if not ok_tid:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_sel, owner_select_conds = self._owner_filter_clauses(owner_id, for_update=False)
        ok_upd, owner_update_conds = self._owner_filter_clauses(owner_id, for_update=True)
        if not ok_sel or not ok_upd:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = self._select_stmt().where(
                self._where_with_base(m.col("task_uid") == encoded_task_uid, *owner_select_conds)
            )
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在或无权操作: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            now = _utc_now()
            values: dict[str, Any] = {m.col_name("status"): m.encode_status("succeeded")}
            if m.has_col("progress_pct"):
                values[m.col_name("progress_pct")] = 100
            if m.has_col("stage"):
                values[m.col_name("stage")] = "done"
            if m.has_col("artifact") and artifact is not None:
                values[m.col_name("artifact")] = artifact.model_dump(by_alias=True, mode="json")
            if artifact is not None:
                if not str(artifact.artifact_uid or "").strip():
                    raise ValueError(
                        f"表 {tbl.name!r} 完成任务时 artifact.artifact_uid 不能为空（task_uid={task_uid!r}）。"
                    )
                if not m.has_col("artifact") and m.has_col("storage_key"):
                    self._check_flat_artifact_uid_column(task_uid)
                if m.has_col("artifact_uid"):
                    values[m.col_name("artifact_uid")] = m.encode_id_for_col("artifact_uid", artifact.artifact_uid)
                if m.has_col("storage_key"):
                    values[m.col_name("storage_key")] = artifact.storage_key
                if m.has_col("file_name"):
                    values[m.col_name("file_name")] = artifact.filename
                if m.has_col("file_mime"):
                    values[m.col_name("file_mime")] = artifact.mime_type
                if m.has_col("file_size_bytes"):
                    values[m.col_name("file_size_bytes")] = artifact.size_bytes
                if m.has_col("expires_at") and artifact.expires_at is not None:
                    values[m.col_name("expires_at")] = m.encode_datetime("expires_at", artifact.expires_at)
            if summary_payload and m.has_col("summary_payload"):
                merged = dict(current.summary_payload)
                merged.update(summary_payload)
                values[m.col_name("summary_payload")] = merged
            if m.has_col("finished_at"):
                values[m.col_name("finished_at")] = m.encode_datetime("finished_at", now)
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)
            await db.execute(
                update(tbl)
                .where(
                    self._where_with_base(
                        m.col("task_uid") == encoded_task_uid,
                        m.col("status").in_(self._active_db_statuses()),
                        *owner_update_conds,
                    )
                )
                .values(**values)
            )
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def fail_task(
        self,
        task_uid: str,
        *,
        error_message: str,
        status: TaskStatus = "failed",
        owner_id: str | int | None = None,
    ) -> AsyncTaskRecord:
        m = self._m
        tbl = m.sa_table
        if self._owner_unverifiable(owner_id):
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_tid, encoded_task_uid = m.try_encode_id_for_col("task_uid", task_uid)
        if not ok_tid:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")
        ok_sel, owner_select_conds = self._owner_filter_clauses(owner_id, for_update=False)
        ok_upd, owner_update_conds = self._owner_filter_clauses(owner_id, for_update=True)
        if not ok_sel or not ok_upd:
            raise KeyError(f"任务不存在或无权操作: {task_uid}")

        async def _op(db: DbExecutor) -> AsyncTaskRecord:
            stmt = self._select_stmt().where(
                self._where_with_base(m.col("task_uid") == encoded_task_uid, *owner_select_conds)
            )
            existing = (await db.execute(stmt)).mappings().first()
            if existing is None:
                raise KeyError(f"任务不存在或无权操作: {task_uid}")
            current = self._row_to_task(existing)
            if current.status in self._TERMINAL_LOGICAL:
                return current
            now = _utc_now()
            values: dict[str, Any] = {m.col_name("status"): m.encode_status(status)}
            if (
                status == "interrupted"
                and m.has_col("stage")
                and m.encode_status("interrupted") == m.encode_status("failed")
            ):
                values[m.col_name("stage")] = "interrupted"
            if m.has_col("error_message"):
                values[m.col_name("error_message")] = error_message
            if m.has_col("finished_at"):
                values[m.col_name("finished_at")] = m.encode_datetime("finished_at", now)
            if m.has_col("updated_at"):
                values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)
            await db.execute(
                update(tbl)
                .where(
                    self._where_with_base(
                        m.col("task_uid") == encoded_task_uid,
                        m.col("status").in_(self._active_db_statuses()),
                        *owner_update_conds,
                    )
                )
                .values(**values)
            )
            fresh = (await db.execute(stmt)).mappings().one()
            return self._row_to_task(fresh)

        return await self._sp.run_write(_op)

    async def mark_interrupted_running_tasks(self, *, worker_id: str | None = None) -> int:
        m = self._m
        tbl = m.sa_table
        now = _utc_now()
        conds: list[ColumnElement[bool]] = [m.col("status").in_(self._active_db_statuses())]
        if worker_id is not None:
            if not m.has_col("worker_id"):
                logger.warning(
                    "MappedSqlTaskLedgerStore.mark_interrupted_running_tasks: 表 %s 缺少 worker_id 列，"
                    "按 Fail-Closed 返回 0 避免误伤其他节点任务",
                    tbl.name,
                )
                return 0
            conds.append(m.col("worker_id") == worker_id)
        values: dict[str, Any] = {m.col_name("status"): m.encode_status("interrupted")}
        if m.has_col("stage") and m.encode_status("interrupted") == m.encode_status("failed"):
            values[m.col_name("stage")] = "interrupted"
        if m.has_col("error_message"):
            values[m.col_name("error_message")] = func.coalesce(
                m.col("error_message"), "服务重启或主动停止导致任务中断"
            )
        if m.has_col("finished_at"):
            values[m.col_name("finished_at")] = m.encode_datetime("finished_at", now)
        if m.has_col("updated_at"):
            values[m.col_name("updated_at")] = m.encode_datetime("updated_at", now)

        async def _op(db: DbExecutor) -> int:
            res = cast(
                CursorResult[Any],
                await db.execute(update(tbl).where(self._where_with_base(*conds)).values(**values)),
            )
            return int(res.rowcount or 0)

        return await self._sp.run_write(_op)


__all__ = ["MappedSqlTaskLedgerStore"]
