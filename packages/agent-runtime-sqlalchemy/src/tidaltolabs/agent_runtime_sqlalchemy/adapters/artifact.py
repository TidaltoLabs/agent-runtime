"""零云 SDK 依赖的「对象存储 + SQLAlchemy 元数据索引」产物存储适配器。"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator, Mapping
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol, cast, runtime_checkable

from sqlalchemy import CursorResult, RowMapping, Table, delete, select, update
from sqlalchemy.exc import IntegrityError
from tidaltolabs.agent_protocol import ArtifactRef
from tidaltolabs.agent_runtime import (
    ArtifactSecurityError,
    ArtifactTooLargeError,
    validate_object_key,
)

from tidaltolabs.agent_runtime_sqlalchemy._utils import (
    _adapt_dt_for_column,
    _as_utc,
    _resolve_sa_table,
    _utc_now,
)
from tidaltolabs.agent_runtime_sqlalchemy.adapters.mapping import TableMappingSpec
from tidaltolabs.agent_runtime_sqlalchemy.session import (
    DbExecutor,
    SessionProvider,
    coerce_session_provider,
)

logger = logging.getLogger(__name__)

_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e%2e|2f|5c|00)", re.IGNORECASE)


def _has_control_or_nul(value: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F or 0x80 <= ord(ch) <= 0x9F for ch in value)


def _validate_segment(value: str, *, field_name: str) -> str:
    if _has_control_or_nul(value) or "\\" in value or "/" in value or _ENCODED_TRAVERSAL_RE.search(value):
        raise ArtifactSecurityError(f"非法 {field_name}: {value!r}")
    cleaned = value.strip()
    if not cleaned or cleaned in {".", ".."} or not _SAFE_SEGMENT_RE.match(cleaned):
        raise ArtifactSecurityError(f"{field_name} 包含不允许的字符: {value!r}")
    return cleaned


def _sanitize_filename(filename: str) -> str:
    cleaned = "".join(
        ch for ch in filename if ord(ch) >= 0x20 and ord(ch) != 0x7F and not (0x80 <= ord(ch) <= 0x9F)
    )
    base = Path(cleaned.replace("\\", "/")).name.strip()
    if not base or base in {".", ".."}:
        return "artifact.bin"
    return re.sub(r"[^A-Za-z0-9._\-\u4e00-\u9fff]", "_", base)


def _validate_max_size_bytes(max_size_bytes: int | None) -> int | None:
    if max_size_bytes is None:
        return None
    if isinstance(max_size_bytes, bool) or not isinstance(max_size_bytes, int) or max_size_bytes <= 0:
        raise ValueError(f"max_size_bytes 必须为正整数或 None: {max_size_bytes!r}")
    return max_size_bytes


def _check_size_limit(size_bytes: int, max_size_bytes: int | None) -> None:
    if max_size_bytes is not None and size_bytes > max_size_bytes:
        raise ArtifactTooLargeError(
            f"产物大小 {size_bytes} 字节超过允许上限 {max_size_bytes} 字节。",
            size_bytes=size_bytes,
            max_size_bytes=max_size_bytes,
        )


@runtime_checkable
class ObjectStorageBackend(Protocol):
    """零厂商耦合的最小对象存储后端协议（S3 / OSS / MinIO / GCS / 本地测试双打均可实现）。"""

    async def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> None: ...

    async def get_bytes(self, key: str) -> bytes: ...

    async def delete_object(self, key: str) -> bool: ...


@runtime_checkable
class StreamingObjectStorageBackend(ObjectStorageBackend, Protocol):
    """可选流式对象存储扩展协议（支持大文件直传与分块异步流读取）。"""

    async def put_file(
        self,
        key: str,
        source_path: str | Path,
        *,
        content_type: str = "application/octet-stream",
    ) -> int: ...

    async def open_stream(
        self,
        key: str,
        *,
        chunk_size: int = 65536,
    ) -> AsyncIterator[bytes]: ...


class ObjectStorageSqlArtifactStore:
    """结合对象存储后端与 SQLAlchemy 元数据索引表的生产级 `ArtifactStore` 实现。

    特性：零云 SDK 依赖、复用键与体积安全门禁、先对象后 DB 双写失败补偿删除对象、
    内置过期过滤、Fail-Closed 属主隔离、流式回退分块读取、幂等删除与有界 `purge_expired`。
    """

    def __init__(
        self,
        session_provider: SessionProvider | Any,
        table: Table | TableMappingSpec | Any,
        backend: ObjectStorageBackend,
        *,
        columns: Mapping[str, str] | None = None,
        max_size_bytes: int | None = None,
        naive_utc: bool | None = None,
        dialect: str | None = None,
    ) -> None:
        self._sp = coerce_session_provider(session_provider)
        if isinstance(table, TableMappingSpec):
            self._spec = table
        else:
            self._spec = TableMappingSpec(
                table=table,
                columns=dict(columns or {}),
                naive_utc=naive_utc,
                dialect=dialect,
            )
        self._tbl = _resolve_sa_table(self._spec.table)
        self._backend = backend
        self._max_size_bytes = _validate_max_size_bytes(max_size_bytes)
        # 追踪后台补偿删除任务，避免脱管被 GC 销毁及产生未检索异常告警
        self._bg_tasks: set[asyncio.Task[None]] = set()

    def _col(self, logical: str) -> Any:
        return self._spec.col(logical)

    def _col_name(self, logical: str) -> str:
        return self._spec.col_name(logical)

    def _has_col(self, logical: str) -> bool:
        return self._spec.has_col(logical)

    def _enc_dt(self, logical: str, dt: datetime | None) -> datetime | None:
        if dt is None:
            return None
        col = self._col(logical) if self._has_col(logical) else None
        return _adapt_dt_for_column(col, dt, naive_utc=self._spec.naive_utc)

    def _row_to_ref_and_owner(self, row: RowMapping) -> tuple[ArtifactRef, str | None]:
        raw_exp = self._spec.get_val(row, "expires_at") if self._has_col("expires_at") else None
        owner_raw = self._spec.get_val(row, "owner_id") if self._has_col("owner_id") else None
        ref = ArtifactRef(
            artifact_uid=str(self._spec.get_val(row, "artifact_uid")),
            filename=str(self._spec.get_val(row, "filename")),
            mime_type=str(self._spec.get_val(row, "mime_type")),
            size_bytes=int(self._spec.get_val(row, "size_bytes") or 0),
            storage_key=str(self._spec.get_val(row, "storage_key")),
            expires_at=_as_utc(raw_exp),
        )
        owner = str(owner_raw) if owner_raw is not None else None
        return ref, owner

    def _where_with_base(self, *conds: Any) -> tuple[Any, ...]:
        """统一叠加 TableMappingSpec.base_where（多租户与软删过滤条件）。"""
        return (*self._spec.base_where, *conds)

    def _normalize_expected_owner(self, expected_owner_id: str | int | None) -> str | None:
        """对称应用属主编码器归一化预期属主；编码失败或返回 None 时 Fail-Closed 抛 ArtifactSecurityError。"""
        if expected_owner_id is None:
            return None
        try:
            try_enc = self._spec.try_encode_owner
        except AttributeError:
            try:
                encoded = self._spec.encode_owner(expected_owner_id)
            except Exception as exc:
                raise ArtifactSecurityError("属主标识编码失败，拒绝访问或操作产物。") from exc
            if encoded is None:
                raise ArtifactSecurityError("属主标识编码结果为空，拒绝访问或操作产物。") from None
            return str(encoded)
        ok, encoded = try_enc(expected_owner_id)
        if not ok or encoded is None:
            raise ArtifactSecurityError("属主标识编码失败，拒绝访问或操作产物。")
        return str(encoded)

    def _encode_owner_for_write(self, owner_id: str | int | None) -> Any:
        """写入路径编码属主（保留原生 DB 绑定类型）；编码失败 Fail-Closed 抛 ArtifactSecurityError。"""
        if owner_id is None:
            return None
        try:
            try_enc = self._spec.try_encode_owner
        except AttributeError:
            try:
                encoded = self._spec.encode_owner(owner_id)
            except Exception as exc:
                raise ArtifactSecurityError("属主标识编码失败，拒绝写入产物。") from exc
            if encoded is None:
                raise ArtifactSecurityError("属主标识编码结果为空，拒绝写入产物。") from None
            return encoded
        ok, encoded = try_enc(owner_id)
        if not ok or encoded is None:
            raise ArtifactSecurityError("属主标识编码失败，拒绝写入产物。")
        return encoded

    async def _load_existing_owner(self, storage_key: str) -> tuple[bool, str | None]:
        """叠加 base_where 查询同键记录是否存在及其归一化属主（用于写前拦截跨用户覆写劫持）。"""
        key_col = self._col("storage_key")
        has_owner = self._has_col("owner_id")
        target_col = self._col("owner_id") if has_owner else key_col
        stmt = select(target_col).where(*self._where_with_base(key_col == storage_key)).limit(1)
        async with self._sp.read_session() as db:
            row = (await db.execute(stmt)).first()
        if row is None:
            return False, None
        if not has_owner:
            return True, None
        return True, (str(row[0]) if row[0] is not None else None)

    async def _upsert_metadata(
        self,
        *,
        ref: ArtifactRef,
        owner_id: str | int | None,
        created_at: datetime,
    ) -> None:
        """先查后插/更新（使用 SAVEPOINT 防唯一键冲突污染 PG 事务），叠加 base_where 与属主校验。"""
        tbl = self._tbl
        key_col = self._col("storage_key")
        has_owner = self._has_col("owner_id")
        encoded_owner = self._encode_owner_for_write(owner_id) if has_owner else None
        new_owner_norm = str(encoded_owner) if encoded_owner is not None else None
        fixed_cols = dict(self._spec.fixed_values)
        business_values: dict[str, Any] = {
            self._col_name("artifact_uid"): ref.artifact_uid,
            self._col_name("filename"): ref.filename,
            self._col_name("mime_type"): ref.mime_type,
            self._col_name("size_bytes"): int(ref.size_bytes),
            self._col_name("storage_key"): ref.storage_key,
        }
        if has_owner:
            business_values[self._col_name("owner_id")] = encoded_owner
        if self._has_col("expires_at"):
            business_values[self._col_name("expires_at")] = self._enc_dt("expires_at", ref.expires_at)
        if self._has_col("created_at"):
            business_values[self._col_name("created_at")] = self._enc_dt("created_at", created_at)

        # INSERT 先复制创建期 fixed_values 作为底表，再合入显式业务列；metadata 仅在未配置 fixed_values 时默认补 {}
        ins_values: dict[str, Any] = {**fixed_cols, **business_values}
        if self._has_col("metadata"):
            metadata_col_name = self._col_name("metadata")
            if metadata_col_name not in fixed_cols:
                ins_values[metadata_col_name] = {}
        # UPDATE 排除 created_at 与创建期 metadata（既不覆盖 fixed_values["metadata"] 也不清空 DB 既有 metadata）
        created_col_name = self._col_name("created_at")
        upd_values: dict[str, Any] = {k: v for k, v in business_values.items() if k != created_col_name}

        base_key_conds = self._where_with_base(key_col == ref.storage_key)
        if has_owner:
            owner_col = self._col("owner_id")
            owner_match_cond = (owner_col == encoded_owner) if encoded_owner is not None else owner_col.is_(None)
            update_conds = self._where_with_base(key_col == ref.storage_key, owner_match_cond)
        else:
            update_conds = base_key_conds

        async def _assert_owner_matches_if_present(db: DbExecutor) -> None:
            if not has_owner:
                return
            recheck = (await db.execute(select(self._col("owner_id")).where(*base_key_conds).limit(1))).first()
            if recheck is not None:
                recheck_owner = str(recheck[0]) if recheck[0] is not None else None
                if recheck_owner != new_owner_norm:
                    raise ArtifactSecurityError("无权覆写其他用户或归属不匹配的产物。")

        async def _op(db: DbExecutor) -> None:
            sel_col = self._col("owner_id") if has_owner else key_col
            existing = (await db.execute(select(sel_col).where(*base_key_conds).limit(1))).first()
            if existing is not None:
                if has_owner:
                    existing_owner = str(existing[0]) if existing[0] is not None else None
                    if existing_owner != new_owner_norm:
                        raise ArtifactSecurityError("无权覆写其他用户或归属不匹配的产物。")
                res = cast(CursorResult[Any], await db.execute(update(tbl).where(*update_conds).values(**upd_values)))
                if int(res.rowcount or 0) == 0:
                    await _assert_owner_matches_if_present(db)
                return
            try:
                async with db.begin_nested():
                    await db.execute(tbl.insert().values(**ins_values))
            except IntegrityError:
                # 仅在命中同 storage_key 且属主匹配时吞并；属主冲突抛 ArtifactSecurityError，其余唯一冲突重抛触发补偿
                res = cast(CursorResult[Any], await db.execute(update(tbl).where(*update_conds).values(**upd_values)))
                if int(res.rowcount or 0) == 0:
                    await _assert_owner_matches_if_present(db)
                    raise

        await self._sp.run_write(_op)

    async def _key_exists(self, storage_key: str) -> bool:
        """叠加 base_where 探测 DB 是否已存在同键记录（用于覆写失败及并发新建补偿时避免误删健康对象）。"""
        key_col = self._col("storage_key")
        async with self._sp.read_session() as db:
            return (
                await db.execute(select(key_col).where(*self._where_with_base(key_col == storage_key)).limit(1))
            ).first() is not None

    async def _compensate_delete_object(self, storage_key: str) -> None:
        # 并发新建 TOCTOU 防护：删除底层对象前先复查 DB 是否已存在记录，避免误删并发成功写入的健康对象
        try:
            if await self._key_exists(storage_key):
                logger.warning(
                    "ObjectStorageSqlArtifactStore 补偿前复查发现 DB 已存在记录，跳过删除健康对象 storage_key=%s",
                    storage_key,
                )
                return
        except Exception:
            logger.warning(
                "ObjectStorageSqlArtifactStore 补偿前复查 DB 失败，保守跳过删除以避免误删 storage_key=%s",
                storage_key,
                exc_info=True,
            )
            return
        try:
            await self._backend.delete_object(storage_key)
        except Exception:
            logger.warning(
                "ObjectStorageSqlArtifactStore DB 写入失败后补偿删除对象失败 storage_key=%s",
                storage_key,
                exc_info=True,
            )

    def _track_bg_task(self, task: asyncio.Task[None], *, storage_key: str) -> None:
        self._bg_tasks.add(task)

        def _on_done(done_task: asyncio.Task[None]) -> None:
            self._bg_tasks.discard(done_task)
            if done_task.cancelled():
                return
            exc = done_task.exception()
            if exc is not None:
                logger.warning(
                    "ObjectStorageSqlArtifactStore 后台补偿删除任务异常 storage_key=%s err=%s",
                    storage_key,
                    exc,
                    exc_info=exc,
                )

        task.add_done_callback(_on_done)

    async def _shielded_compensate(self, storage_key: str, *, existed_before: bool) -> None:
        """仅对新建键执行受追踪的补偿删除（防 GC 销毁与未检索异常），覆写失败严禁误删旧对象。"""
        if existed_before:
            logger.warning(
                "ObjectStorageSqlArtifactStore 覆写已有键失败，保留旧对象不执行补偿删除 storage_key=%s",
                storage_key,
            )
            return
        task: asyncio.Task[None] = asyncio.create_task(self._compensate_delete_object(storage_key))
        self._track_bg_task(task, storage_key=storage_key)
        try:
            done, _ = await asyncio.wait({task}, timeout=5.0)
            if not done:
                logger.warning(
                    "ObjectStorageSqlArtifactStore 补偿删除对象等待超时，已移交 _bg_tasks 追踪 storage_key=%s",
                    storage_key,
                )
        except BaseException:
            logger.warning(
                "ObjectStorageSqlArtifactStore 补偿删除等待被中断，任务保留在 _bg_tasks storage_key=%s",
                storage_key,
                exc_info=True,
            )

    async def wait_background_tasks(self, *, timeout: float | None = None) -> None:
        """等待当前已追踪的后台补偿删除任务快照完成（支持可选 timeout）。"""
        pending = [t for t in list(self._bg_tasks) if not t.done()]
        if not pending:
            return
        if timeout is not None and timeout <= 0:
            return
        done, _ = await asyncio.wait(pending, timeout=timeout)
        for task in done:
            try:
                task.result()
            except BaseException:
                pass

    async def _load_checked(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | int | None,
    ) -> ArtifactRef:
        clean_key = validate_object_key(storage_key)
        expected_norm = self._normalize_expected_owner(expected_owner_id)
        tbl = self._tbl
        key_col = self._col("storage_key")
        async with self._sp.read_session() as db:
            row = (
                await db.execute(select(tbl).where(*self._where_with_base(key_col == clean_key)).limit(1))
            ).mappings().first()
        if row is None:
            raise FileNotFoundError(f"产物不存在: {clean_key}")
        ref, owner = self._row_to_ref_and_owner(row)
        if expected_norm is not None and (owner is None or owner != expected_norm):
            raise ArtifactSecurityError("无权访问其他用户或无归属者的产物。")
        if ref.expires_at is not None and ref.expires_at <= _utc_now():
            raise FileNotFoundError(f"产物已过期: {clean_key}")
        return ref

    async def save(
        self,
        artifact_uid: str,
        filename: str,
        mime_type: str,
        content: bytes,
        *,
        scope: str = "default",
        owner_id: str | int | None = None,
        ttl_seconds: int | None = None,
    ) -> ArtifactRef:
        """先写入对象存储，再写入 SQL 索引；写前拦截跨属主覆写，DB 失败自动补偿删除新建对象。"""
        safe_scope = _validate_segment(scope, field_name="scope")
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        safe_name = _sanitize_filename(filename)
        payload = bytes(content)
        _check_size_limit(len(payload), self._max_size_bytes)
        storage_key = validate_object_key(f"{safe_scope}/{safe_uid}/{safe_name}")
        has_owner = self._has_col("owner_id")
        encoded_owner = self._encode_owner_for_write(owner_id) if has_owner else None
        new_owner_norm = str(encoded_owner) if encoded_owner is not None else None
        existed_before, existing_owner = await self._load_existing_owner(storage_key)
        if existed_before and has_owner and existing_owner != new_owner_norm:
            raise ArtifactSecurityError("无权覆写其他用户或归属不匹配的产物。")
        now = _utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds) if ttl_seconds and ttl_seconds > 0 else None
        ref = ArtifactRef(
            artifact_uid=safe_uid,
            filename=safe_name,
            mime_type=mime_type,
            size_bytes=len(payload),
            storage_key=storage_key,
            expires_at=expires_at,
        )
        await self._backend.put_bytes(storage_key, payload, content_type=mime_type)
        try:
            await self._upsert_metadata(ref=ref, owner_id=owner_id, created_at=now)
        except BaseException:
            await self._shielded_compensate(storage_key, existed_before=existed_before)
            raise
        return ref

    async def save_file(
        self,
        artifact_uid: str,
        filename: str,
        mime_type: str,
        source_path: str | Path,
        *,
        scope: str = "default",
        owner_id: str | int | None = None,
        ttl_seconds: int | None = None,
        move: bool = False,
    ) -> ArtifactRef:
        """从本地文件归档至对象存储与 SQL 索引（支持流式 `put_file`、写前属主拦截与双写补偿）。"""
        safe_scope = _validate_segment(scope, field_name="scope")
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        safe_name = _sanitize_filename(filename)
        src = Path(source_path)

        def _check_src() -> int:
            if not src.is_file():
                raise FileNotFoundError(f"源产物文件不存在: {source_path}")
            sz = src.stat().st_size
            _check_size_limit(sz, self._max_size_bytes)
            return sz

        file_size = await asyncio.to_thread(_check_src)
        storage_key = validate_object_key(f"{safe_scope}/{safe_uid}/{safe_name}")
        has_owner = self._has_col("owner_id")
        encoded_owner = self._encode_owner_for_write(owner_id) if has_owner else None
        new_owner_norm = str(encoded_owner) if encoded_owner is not None else None
        existed_before, existing_owner = await self._load_existing_owner(storage_key)
        if existed_before and has_owner and existing_owner != new_owner_norm:
            raise ArtifactSecurityError("无权覆写其他用户或归属不匹配的产物。")
        now = _utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds) if ttl_seconds and ttl_seconds > 0 else None

        if isinstance(self._backend, StreamingObjectStorageBackend):
            written_size = await self._backend.put_file(storage_key, src, content_type=mime_type)
            size_bytes = int(written_size if written_size is not None else file_size)
        else:
            raw = await asyncio.to_thread(src.read_bytes)
            _check_size_limit(len(raw), self._max_size_bytes)
            await self._backend.put_bytes(storage_key, raw, content_type=mime_type)
            size_bytes = len(raw)

        try:
            # P1-7：将流式 put_file 后的实际字节上限校验纳入补偿 try 块，新建键超限立即删垃圾对象
            _check_size_limit(size_bytes, self._max_size_bytes)
            ref = ArtifactRef(
                artifact_uid=safe_uid,
                filename=safe_name,
                mime_type=mime_type,
                size_bytes=size_bytes,
                storage_key=storage_key,
                expires_at=expires_at,
            )
            await self._upsert_metadata(ref=ref, owner_id=owner_id, created_at=now)
        except BaseException:
            await self._shielded_compensate(storage_key, existed_before=existed_before)
            raise
        if move:
            try:
                await asyncio.to_thread(src.unlink, True)
            except OSError:
                logger.warning(
                    "ObjectStorageSqlArtifactStore 提交后删除源文件失败 storage_key=%s src=%s",
                    storage_key,
                    src,
                    exc_info=True,
                )
        return ref

    async def read_bytes(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | int | None = None,
    ) -> tuple[ArtifactRef, bytes]:
        """校验属主与过期时间后读取完整对象字节。"""
        ref = await self._load_checked(storage_key, expected_owner_id=expected_owner_id)
        data = await self._backend.get_bytes(ref.storage_key)
        return ref, data

    async def open_stream(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | int | None = None,
        chunk_size: int = 65536,
    ) -> tuple[ArtifactRef, AsyncIterator[bytes]]:
        """打开分块异步流；后端不支持流式读取时优雅回退 `get_bytes` 分块。"""
        ref = await self._load_checked(storage_key, expected_owner_id=expected_owner_id)
        step = max(1, int(chunk_size))
        if isinstance(self._backend, StreamingObjectStorageBackend):
            raw_stream = await self._backend.open_stream(ref.storage_key, chunk_size=step)
            return ref, raw_stream

        data = await self._backend.get_bytes(ref.storage_key)

        async def _fallback_chunks() -> AsyncIterator[bytes]:
            for pos in range(0, len(data), step):
                yield data[pos : pos + step]

        return ref, _fallback_chunks()

    async def get_ref(self, artifact_uid: str) -> ArtifactRef | None:
        """按 `artifact_uid` 查询未过期的最新产物元数据。"""
        safe_uid = _validate_segment(artifact_uid, field_name="artifact_uid")
        tbl = self._tbl
        uid_col = self._col("artifact_uid")
        stmt = select(tbl).where(*self._where_with_base(uid_col == safe_uid))
        if self._has_col("created_at"):
            stmt = stmt.order_by(self._col("created_at").desc())
        stmt = stmt.limit(1)
        async with self._sp.read_session() as db:
            row = (await db.execute(stmt)).mappings().first()
        if row is None:
            return None
        ref, _ = self._row_to_ref_and_owner(row)
        if ref.expires_at is not None and ref.expires_at <= _utc_now():
            return None
        return ref

    async def delete(
        self,
        storage_key: str,
        *,
        expected_owner_id: str | int | None = None,
    ) -> bool:
        """按 Fail-Closed 属主校验幂等删除 DB 索引与底层对象。"""
        clean_key = validate_object_key(storage_key)
        expected_norm = self._normalize_expected_owner(expected_owner_id)
        tbl = self._tbl
        key_col = self._col("storage_key")

        async def _op(db: DbExecutor) -> bool:
            row = (
                await db.execute(select(tbl).where(*self._where_with_base(key_col == clean_key)).limit(1))
            ).mappings().first()
            if row is None:
                return False
            _, owner = self._row_to_ref_and_owner(row)
            if expected_norm is not None and (owner is None or owner != expected_norm):
                raise ArtifactSecurityError("无权删除其他用户或无归属者的产物。")
            res = cast(
                CursorResult[Any],
                await db.execute(delete(tbl).where(*self._where_with_base(key_col == clean_key))),
            )
            return int(res.rowcount or 0) > 0

        deleted = await self._sp.run_write(_op)
        if deleted:
            try:
                await self._backend.delete_object(clean_key)
            except Exception:
                logger.warning(
                    "ObjectStorageSqlArtifactStore delete 后删除底层对象失败 storage_key=%s",
                    clean_key,
                    exc_info=True,
                )
        return deleted

    async def purge_expired(
        self,
        now: datetime | None = None,
        *,
        batch_size: int = 200,
        max_items: int = 10_000,
        max_batches: int = 100,
    ) -> int:
        """有界分批清理已过期产物记录与对应对象（受 `batch_size` / `max_items` / `max_batches` 三重上界保护）。"""
        if not self._has_col("expires_at"):
            return 0
        cutoff = self._enc_dt("expires_at", now or _utc_now())
        step = max(1, int(batch_size))
        item_cap = max(1, int(max_items))
        batch_cap = max(1, int(max_batches))
        tbl = self._tbl
        exp_col = self._col("expires_at")
        key_col = self._col("storage_key")
        total_removed = 0
        for _ in range(batch_cap):
            remaining = item_cap - total_removed
            if remaining <= 0:
                break
            cur_limit = min(step, remaining)

            async def _delete_batch(db: DbExecutor, _limit: int = cur_limit) -> list[str]:
                rows = (
                    await db.execute(
                        select(key_col)
                        .where(*self._where_with_base(exp_col.is_not(None), exp_col <= cutoff))
                        .limit(_limit)
                    )
                ).all()
                keys = [str(r[0]) for r in rows]
                if not keys:
                    return []
                res = cast(
                    CursorResult[Any],
                    await db.execute(
                        delete(tbl).where(
                            *self._where_with_base(key_col.in_(keys), exp_col.is_not(None), exp_col <= cutoff)
                        )
                    ),
                )
                deleted_count = int(res.rowcount or 0)
                if deleted_count == len(keys):
                    return keys
                # READ COMMITTED 下若部分记录被并发续期，过滤掉仍存活的键避免误删底层对象
                still_alive = {
                    str(r[0])
                    for r in (
                        await db.execute(select(key_col).where(*self._where_with_base(key_col.in_(keys))))
                    ).all()
                }
                return [k for k in keys if k not in still_alive]

            removed_keys = await self._sp.run_write(_delete_batch)
            if not removed_keys:
                break
            for key in removed_keys:
                try:
                    await self._backend.delete_object(key)
                except Exception:
                    logger.warning(
                        "ObjectStorageSqlArtifactStore purge_expired 删除对象失败 storage_key=%s",
                        key,
                        exc_info=True,
                    )
            total_removed += len(removed_keys)
            if len(removed_keys) < cur_limit:
                break
        return total_removed


__all__ = [
    "ObjectStorageBackend",
    "ObjectStorageSqlArtifactStore",
    "StreamingObjectStorageBackend",
]
