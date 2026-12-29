"""路径与信封无关的 Agent Runtime 业务编排处理器集合（AgentRuntimeHandlers）。"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlsplit

from fastapi.responses import StreamingResponse
from tidaltolabs.agent_core import ModeAccessError
from tidaltolabs.agent_protocol import (
    AsyncTaskRecord,
    ToolAuditRecord,
    TurnAuditRecord,
)
from tidaltolabs.agent_runtime import (
    ArtifactStore,
    AsyncJobManager,
    AuditQueryPort,
    CheckpointAccessError,
    CheckpointArchiver,
    CheckpointRecord,
    CheckpointStatus,
    CheckpointStore,
    ConversationAdminPort,
    ConversationRecord,
    EvolveRunRecord,
    EvolveRunStore,
    EvolveStage,
    RunNotFoundError,
    RuntimeRoutingPolicy,
    TaskLedgerPort,
    TurnHistoryPort,
    TurnLifecycleCoordinator,
    stringify_principal,
    validate_checkpoint_id,
    validate_runtime_key,
    validate_tenant_scope,
)

from tidaltolabs.agent_runtime_fastapi._helpers import (
    closing_async_iter,
    domain_error_boundary,
    http_error,
    open_sse_response,
    to_hitl_resolution,
    validate_stateless_history_port,
)
from tidaltolabs.agent_runtime_fastapi.schemas import (
    ActiveRunResponse,
    CancelResponse,
    CapabilitiesResponse,
    CapabilityFeatures,
    CapabilityModeItem,
    CapabilityPluginItem,
    CheckpointReviewBody,
    CheckpointReviewResponse,
    ConversationDetailResponse,
    CreateConversationBody,
    DeleteResponse,
    StartTurnBody,
    StartTurnResponse,
    UpdateConversationBody,
    UpdateRoutingBody,
    is_reserved_metadata_key,
)


class AgentRuntimeHandlers:
    """封装 Agent Runtime 全部 17 个 REST/SSE 端点的纯业务编排逻辑（与路径和响应信封解耦）。

    宿主既可将其传入 `create_fastapi_router(..., handlers=...)`，
    也可在自研路由前缀/统一信封控制器中直接调用各异步方法。
    """

    def __init__(
        self,
        coordinator: TurnLifecycleCoordinator,
        *,
        conversations: ConversationAdminPort | None = None,
        task_ledger: TaskLedgerPort | None = None,
        artifacts: ArtifactStore | None = None,
        audits: AuditQueryPort | None = None,
        jobs: AsyncJobManager | None = None,
        checkpoint_store: CheckpointStore | None = None,
        evolve_run_store: EvolveRunStore | None = None,
        checkpoint_archiver: CheckpointArchiver | None = None,
        include_runs: bool = True,
        include_conversations: bool = True,
        include_hitl: bool = True,
        include_audits: bool = True,
        include_tasks: bool = True,
        include_artifacts: bool = True,
        include_evolve_admin: bool = False,
        archive_base_dir: Path | str | None = None,
    ) -> None:
        self.coordinator = coordinator
        self.conversations: ConversationAdminPort | None = conversations or (
            coordinator.history if isinstance(coordinator.history, ConversationAdminPort) else None
        )
        self.audits: AuditQueryPort | None = audits or (
            coordinator.audits if isinstance(coordinator.audits, AuditQueryPort) else None
        )
        self.jobs: AsyncJobManager | None = jobs or coordinator.jobs
        self.task_ledger: TaskLedgerPort | None = task_ledger
        self.artifacts: ArtifactStore | None = artifacts
        self.checkpoint_store: CheckpointStore | None = checkpoint_store
        self.evolve_run_store: EvolveRunStore | None = evolve_run_store
        self.checkpoint_archiver: CheckpointArchiver = checkpoint_archiver or CheckpointArchiver()
        self.archive_base_dir: Path | None = Path(archive_base_dir).resolve() if archive_base_dir is not None else None

        self.include_runs = bool(include_runs)
        self.include_conversations = bool(include_conversations)
        self.include_hitl = bool(include_hitl)
        self.include_audits = bool(include_audits)
        self.include_tasks = bool(include_tasks)
        self.include_artifacts = bool(include_artifacts)
        self.include_evolve_admin = bool(include_evolve_admin)

        # 无表模式启动期门禁：拒绝缺失历史端口或无法执行跨用户属主校验的旧 TurnHistoryPort 实现
        self.stateless_history: TurnHistoryPort | None = None
        if self.conversations is None:
            if coordinator.history is None:
                raise ValueError("无表模式（未挂载 conversations）要求 coordinator.history 不可为空。")
            validate_stateless_history_port(coordinator.history)
            self.stateless_history = coordinator.history

    def _require_conversations(self) -> ConversationAdminPort:
        if self.conversations is None:
            raise http_error(404, "CONVERSATIONS_DISABLED", "当前实例未挂载会话管理端口。")
        return self.conversations

    def _require_audits(self) -> AuditQueryPort:
        if self.audits is None:
            raise http_error(404, "AUDITS_DISABLED", "当前实例未挂载审计查询端口。")
        return self.audits

    def _require_ledger(self) -> TaskLedgerPort:
        if self.task_ledger is None:
            raise http_error(404, "TASKS_DISABLED", "当前实例未挂载异步任务台账端口。")
        return self.task_ledger

    def _require_artifacts(self) -> ArtifactStore:
        if self.artifacts is None:
            raise http_error(404, "ARTIFACTS_DISABLED", "当前实例未挂载产物存储端口。")
        return self.artifacts

    async def ensure_conversation_owner(self, conversation_uid: str, user: Any) -> None:
        """校验目标会话属主（有表查会话端口，无表走 history.get_recent_messages 校验）。"""
        if self.conversations is None:
            assert self.stateless_history is not None
            await self.stateless_history.get_recent_messages(conversation_uid, limit=1, user_id=user.user_id)
            return
        conv = await self.conversations.get_conversation(conversation_uid)
        if conv is not None and str(conv.user_id) != str(user.user_id):
            raise http_error(403, "CONVERSATION_FORBIDDEN", "无权访问其他用户的会话资源。")

    async def _start_turn_for_user(self, body: StartTurnBody, user: Any) -> tuple[str, str]:
        if not self.include_hitl and body.hitl_resolution is not None:
            raise http_error(400, "HITL_DISABLED", "当前路由未启用 HITL 人工确认交互。")

        coord = self.coordinator
        conv_port = self.conversations
        # 1. 先校验模式存在性与访问权限，避免未授权请求污染会话表
        mode_spec = coord.app.get_mode(body.mode)
        mode_spec.access_policy.check_mode_access(mode_spec.name, user.principal)

        # 2. 再校验已有会话属主
        cid = body.conversation_uid
        existing_conv: ConversationRecord | None = None
        if conv_port is not None:
            if cid:
                existing_conv = await conv_port.get_conversation(cid)
                if existing_conv is not None and str(existing_conv.user_id) != str(user.user_id):
                    raise http_error(403, "CONVERSATION_FORBIDDEN", "无权访问其他用户的会话资源。")
        elif cid:
            await self.ensure_conversation_owner(cid, user)

        # 3. 全部校验通过后再按需创建会话（零脏会话）
        if conv_port is not None:
            if not cid:
                created = await conv_port.create_conversation(
                    f"conv_{uuid.uuid4().hex[:12]}",
                    user_id=user.user_id,
                    mode=body.mode,
                    title=body.message[:30] if body.message else "新对话",
                    principal=stringify_principal(user.principal),
                )
                cid = created.conversation_uid
            elif existing_conv is None:
                await conv_port.create_conversation(
                    cid,
                    user_id=user.user_id,
                    mode=body.mode,
                    title=body.message[:30] if body.message else "新对话",
                    principal=stringify_principal(user.principal),
                )
        else:
            cid = cid or f"conv_{uuid.uuid4().hex[:12]}"

        # 4. 剥离任何可能绕过 Pydantic 的保留系统元数据键并启动后台异步运行流
        safe_metadata = {
            k: v
            for k, v in (body.metadata or {}).items()
            if not is_reserved_metadata_key(k)
        }
        return await coord.start_turn(
            conversation_uid=cid,
            message=body.message,
            user_id=user.user_id,
            username=user.username,
            mode=body.mode,
            principal=user.principal,
            hitl_resolution=to_hitl_resolution(body.hitl_resolution),
            metadata=safe_metadata,
            runtime_key=body.runtime_key,
            explicit_checkpoint_id=body.explicit_checkpoint_id,
        )

    async def start_turn(self, body: StartTurnBody, user: Any) -> StartTurnResponse:
        """先完成模式鉴权与会话属主校验，再创建会话并启动后台流式运行。"""
        async with domain_error_boundary():
            cid, rid = await self._start_turn_for_user(body, user)
            return StartTurnResponse(conversation_uid=cid, run_id=rid)

    async def stream_turn_direct(self, body: StartTurnBody, user: Any) -> StreamingResponse:
        """一步直连启动对话轮次并即时返回标准 SSE 事件流（断连自动取消后台流）。"""
        async with domain_error_boundary():
            _, rid = await self._start_turn_for_user(body, user)

            async def _cancel_on_disconnect() -> None:
                await self.coordinator.cancel_run(rid, user_id=user.user_id)

            return await open_sse_response(
                self.coordinator,
                rid,
                after_seq=0,
                on_disconnect=_cancel_on_disconnect,
            )

    async def stream_run(
        self,
        run_id: str,
        user: Any,
        *,
        after_seq: int = 0,
        last_event_id: str | None = None,
    ) -> StreamingResponse:
        """建立 SSE 事件流或携带 `afterSeq` / `Last-Event-ID` 执行断点回放续流。"""
        async with domain_error_boundary():
            meta = await self.coordinator.get_run_meta(run_id)
            if meta is None:
                raise http_error(404, "RUN_NOT_FOUND", f"运行 {run_id} 不存在或已过期。")
            if str(meta.user_id) != str(user.user_id):
                raise http_error(403, "RUN_FORBIDDEN", "无权订阅其他用户的运行流。")

            eff_after = after_seq
            if last_event_id is not None:
                try:
                    parsed_id = int(last_event_id.strip())
                    if parsed_id > eff_after:
                        eff_after = parsed_id
                except ValueError:
                    pass
            return await open_sse_response(self.coordinator, run_id, after_seq=eff_after)

    async def cancel_run(self, run_id: str, user: Any) -> CancelResponse:
        """请求中断正在运行的流式执行。"""
        async with domain_error_boundary():
            meta = await self.coordinator.get_run_meta(run_id)
            if meta is None:
                raise http_error(404, "RUN_NOT_FOUND", f"运行 {run_id} 不存在或已过期。")
            cancelled = await self.coordinator.cancel_run(run_id, user_id=user.user_id)
            return CancelResponse(cancelled=cancelled)

    async def get_capabilities(self, user: Any) -> CapabilitiesResponse:
        """返回当前主体有权访问的服务端模式、能力插件与运行时特性开关清单。"""
        async with domain_error_boundary():
            raw_modes = self.coordinator.app.list_modes()
            visible_modes: list[CapabilityModeItem] = []
            for key, mode_spec in raw_modes.items():
                mode_name = mode_spec.name or key
                try:
                    mode_spec.access_policy.check_mode_access(mode_name, user.principal)
                except ModeAccessError:
                    continue
                visible_modes.append(
                    CapabilityModeItem(
                        name=mode_name,
                        description=mode_spec.description,
                        max_steps=mode_spec.default_max_steps,
                    )
                )
            raw_caps = self.coordinator.app.list_capabilities()
            return CapabilitiesResponse(
                modes=visible_modes,
                capabilities=[
                    CapabilityPluginItem(
                        name=cap.name or key,
                        version=cap.version,
                    )
                    for key, cap in raw_caps.items()
                ],
                features=CapabilityFeatures(
                    audit_enabled=self.include_audits and self.audits is not None,
                    stream_direct=self.include_runs,
                    hitl=self.include_hitl,
                    async_jobs=self.include_tasks and self.task_ledger is not None and self.jobs is not None,
                    conversations=self.include_conversations and self.conversations is not None,
                ),
            )

    async def list_conversations(
        self,
        user: Any,
        *,
        mode: str | None = None,
        group_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ConversationRecord]:
        """分页列出当前登录用户的历史会话列表。"""
        async with domain_error_boundary():
            conv_port = self._require_conversations()
            return await conv_port.list_conversations(
                user.user_id,
                mode=mode,
                group_name=group_name,
                limit=limit,
                offset=offset,
            )

    async def create_conversation(self, body: CreateConversationBody, user: Any) -> ConversationRecord:
        """先校验模式存在性与权限及已有会话属主，再显式创建会话记录。"""
        async with domain_error_boundary():
            conv_port = self._require_conversations()
            mode_spec = self.coordinator.app.get_mode(body.mode)
            mode_spec.access_policy.check_mode_access(mode_spec.name, user.principal)
            if body.conversation_uid:
                await self.ensure_conversation_owner(body.conversation_uid, user)
            cid = body.conversation_uid or f"conv_{uuid.uuid4().hex[:12]}"
            return await conv_port.create_conversation(
                cid,
                user_id=user.user_id,
                mode=body.mode,
                title=body.title,
                principal=stringify_principal(user.principal),
                group_name=body.group_name,
                metadata=body.metadata,
            )

    async def get_conversation_detail(
        self,
        conversation_uid: str,
        user: Any,
        *,
        after_seq: int | None = None,
        before_seq: int | None = None,
        limit: int = 100,
    ) -> ConversationDetailResponse:
        """读取指定会话元信息、游标分页历史 CanonicalMessage（无参默认最新 limit 条）与活跃 run。"""
        async with domain_error_boundary():
            conv_port = self._require_conversations()
            conv = await conv_port.get_conversation(conversation_uid)
            if conv is None:
                raise http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
            if str(conv.user_id) != str(user.user_id):
                raise http_error(403, "CONVERSATION_FORBIDDEN", "无权访问其他用户的会话资源。")
            get_msg_sig = inspect.signature(conv_port.get_messages)
            has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in get_msg_sig.parameters.values())
            if has_var_kw or "before_seq" in get_msg_sig.parameters:
                msgs = await conv_port.get_messages(
                    conversation_uid,
                    after_seq=after_seq,
                    before_seq=before_seq,
                    limit=limit,
                )
            else:
                msgs = await conv_port.get_messages(
                    conversation_uid,
                    after_seq=after_seq or 0,
                    limit=limit,
                )
            active_run_id = await self.coordinator.get_active_run_id(conversation_uid)
            if active_run_id:
                meta = await self.coordinator.get_run_meta(active_run_id)
                if meta is not None and str(meta.user_id) != str(user.user_id):
                    active_run_id = None
            return ConversationDetailResponse(
                conversation=conv,
                messages=msgs,
                active_run_id=active_run_id,
            )

    async def update_conversation(
        self,
        conversation_uid: str,
        body: UpdateConversationBody,
        user: Any,
    ) -> ConversationRecord:
        """更新当前用户指定会话的标题、分组、滚动摘要或扩展元数据。"""
        async with domain_error_boundary():
            conv_port = self._require_conversations()
            conv = await conv_port.get_conversation(conversation_uid)
            if conv is None:
                raise http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
            if str(conv.user_id) != str(user.user_id):
                raise http_error(403, "CONVERSATION_FORBIDDEN", "无权修改其他用户的会话资源。")
            updated = await conv_port.update_conversation(
                conversation_uid,
                title=body.title,
                group_name=body.group_name,
                rolling_summary=body.rolling_summary,
                metadata=body.metadata,
            )
            if updated is None:
                raise http_error(404, "CONVERSATION_NOT_FOUND", f"会话 {conversation_uid} 不存在。")
            return updated

    async def delete_conversation(self, conversation_uid: str, user: Any) -> DeleteResponse:
        """删除当前用户拥有的指定会话及其历史消息，并尝试取消活跃运行（忽略竞态过期）。"""
        async with domain_error_boundary():
            conv_port = self._require_conversations()
            await self.ensure_conversation_owner(conversation_uid, user)
            active_run_id = await self.coordinator.get_active_run_id(conversation_uid)
            if active_run_id:
                with contextlib.suppress(RunNotFoundError):
                    await self.coordinator.cancel_run(active_run_id, user_id=user.user_id)
            deleted = await conv_port.delete_conversation(conversation_uid)
            return DeleteResponse(deleted=deleted)

    async def get_active_run(self, conversation_uid: str, user: Any) -> ActiveRunResponse:
        """探测指定会话当前是否仍有活跃运行（用于页面刷新自动断点续流）。"""
        async with domain_error_boundary():
            self._require_conversations()
            await self.ensure_conversation_owner(conversation_uid, user)
            active_run_id = await self.coordinator.get_active_run_id(conversation_uid)
            if not active_run_id:
                return ActiveRunResponse(active_run_id=None, last_seq=0)
            meta = await self.coordinator.get_run_meta(active_run_id)
            if meta is not None and str(meta.user_id) != str(user.user_id):
                raise http_error(403, "RUN_FORBIDDEN", "无权访问其他用户的活跃运行。")
            return ActiveRunResponse(
                active_run_id=active_run_id,
                last_seq=meta.last_seq if meta is not None else 0,
            )

    async def list_turn_audits(
        self,
        user: Any,
        *,
        conversation_uid: str | None = None,
        mode: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TurnAuditRecord]:
        """分页查询当前登录用户的轮次决策与性能审计记录。"""
        async with domain_error_boundary():
            audits = self._require_audits()
            if conversation_uid:
                await self.ensure_conversation_owner(conversation_uid, user)
            return await audits.list_turn_audits(
                user_id=user.user_id,
                conversation_uid=conversation_uid,
                mode=mode,
                status=status,
                limit=limit,
                offset=offset,
            )

    async def list_tool_audits(
        self,
        user: Any,
        *,
        conversation_uid: str | None = None,
        run_id: str | None = None,
        mode: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ToolAuditRecord]:
        """分页查询当前登录用户的工具调用与越权拦截审计记录。"""
        async with domain_error_boundary():
            audits = self._require_audits()
            if conversation_uid:
                await self.ensure_conversation_owner(conversation_uid, user)
            return await audits.list_tool_audits(
                user_id=user.user_id,
                conversation_uid=conversation_uid,
                run_id=run_id,
                mode=mode,
                status=status,
                limit=limit,
                offset=offset,
            )

    async def list_tasks(self, user: Any, *, conversation_uid: str | None = None) -> list[AsyncTaskRecord]:
        """查询当前用户的异步任务台账列表。"""
        async with domain_error_boundary():
            ledger = self._require_ledger()
            if conversation_uid:
                await self.ensure_conversation_owner(conversation_uid, user)
            return await ledger.list_tasks(
                conversation_uid=conversation_uid,
                owner_id=str(user.user_id),
            )

    async def cancel_task(self, task_uid: str, user: Any) -> CancelResponse:
        """请求取消指定异步后台交付任务（对有主或无会话任务均强制校验属主）。"""
        async with domain_error_boundary():
            ledger = self._require_ledger()
            task = await ledger.get_task(task_uid)
            if task is None:
                return CancelResponse(cancelled=False)
            await self._check_task_owner(task, user, action_label="取消")
            if self.jobs is not None:
                cancelled = await self.jobs.cancel(task_uid)
            elif task.status in {"queued", "running"}:
                try:
                    failed = await ledger.fail_task(task_uid, error_message="任务已取消", status="cancelled")
                    cancelled = failed.status == "cancelled"
                except KeyError:
                    cancelled = False
            else:
                cancelled = False
            return CancelResponse(cancelled=cancelled)

    async def _check_task_owner(self, task: AsyncTaskRecord, user: Any, *, action_label: str) -> None:
        if task.owner_id is not None:
            if str(task.owner_id) != str(user.user_id):
                raise http_error(403, "TASK_FORBIDDEN", f"无权{action_label}其他用户的异步任务。")
        elif task.conversation_uid and self.conversations is not None:
            conv = await self.conversations.get_conversation(task.conversation_uid)
            if conv is None or str(conv.user_id) != str(user.user_id):
                raise http_error(403, "TASK_FORBIDDEN", f"无权{action_label}归属缺失或非本人会话的异步任务。")
        else:
            raise http_error(403, "TASK_FORBIDDEN", f"无归属者标识的无会话任务禁止{action_label}。")

    async def _stream_artifact_by_key(self, storage_key: str, user: Any) -> StreamingResponse:
        artifacts = self._require_artifacts()
        try:
            stored_ref, chunk_iter = await artifacts.open_stream(
                storage_key,
                expected_owner_id=str(user.user_id),
            )
        except FileNotFoundError as exc:
            raise http_error(404, "ARTIFACT_NOT_FOUND", "产物文件内容缺失或已过期。") from exc

        async def _safe_chunk_stream() -> AsyncIterator[bytes]:
            async with closing_async_iter(chunk_iter) as stream:
                async for chunk in stream:
                    yield chunk

        encoded_name = quote(stored_ref.filename, safe="")
        headers: dict[str, str] = {
            "Content-Disposition": f"attachment; filename*=UTF-8''{encoded_name}",
            "X-Content-Type-Options": "nosniff",
        }
        # P2-4：存量未知大小（size_bytes <= 0）省略 Content-Length，避免发 0 截断响应体
        if stored_ref.size_bytes > 0:
            headers["Content-Length"] = str(stored_ref.size_bytes)
        return StreamingResponse(_safe_chunk_stream(), media_type=stored_ref.mime_type, headers=headers)

    async def download_artifact(self, artifact_uid: str, user: Any) -> StreamingResponse:
        """按归属校验流式分块下载异步任务产物内容，并在断连时确保关闭底层流句柄。"""
        async with domain_error_boundary():
            artifacts = self._require_artifacts()
            ref = await artifacts.get_ref(artifact_uid)
            if ref is None:
                raise http_error(404, "ARTIFACT_NOT_FOUND", f"产物 {artifact_uid} 不存在。")
            return await self._stream_artifact_by_key(ref.storage_key, user)

    async def download_task_artifact(self, task_uid: str, user: Any) -> StreamingResponse:
        """按任务属主校验并复用流式分块下载对应异步任务产物（P0-F 对齐）。"""
        async with domain_error_boundary():
            ledger = self._require_ledger()
            task = await ledger.get_task(task_uid)
            if task is None:
                raise http_error(404, "TASK_NOT_FOUND", f"异步任务 {task_uid} 不存在。")
            await self._check_task_owner(task, user, action_label="下载")
            if task.artifact is None or not task.artifact.storage_key:
                raise http_error(404, "ARTIFACT_NOT_FOUND", f"任务 {task_uid} 尚无可下载产物。")
            return await self._stream_artifact_by_key(task.artifact.storage_key, user)

    def _require_checkpoint_store(self) -> CheckpointStore:
        if self.checkpoint_store is None:
            raise http_error(404, "CHECKPOINTS_DISABLED", "当前实例未挂载 CheckpointStore 端口。")
        return self.checkpoint_store

    def _require_evolve_run_store(self) -> EvolveRunStore:
        if self.evolve_run_store is None:
            raise http_error(404, "EVOLVE_RUNS_DISABLED", "当前实例未挂载 EvolveRunStore 端口。")
        return self.evolve_run_store

    def _default_runtime_key(self, runtime_key: str | None) -> str:
        eff = runtime_key or self.coordinator.runner.runtime_key or "default"
        return validate_runtime_key(eff)

    def _resolve_safe_archive_path(self, archive_uri: str) -> Path:
        if not archive_uri or "\x00" in archive_uri:
            raise http_error(400, "INVALID_ARCHIVE_URI", "归档包 URI 非法。")
        parsed = urlsplit(archive_uri)
        if parsed.scheme and parsed.scheme.lower() != "file":
            raise CheckpointAccessError(f"不支持的归档 URI scheme: {parsed.scheme!r}")
        if parsed.scheme.lower() == "file":
            if parsed.netloc and parsed.netloc.lower() != "localhost":
                raise CheckpointAccessError("禁止使用远程主机 file:// 归档 URI。")
            raw = unquote(parsed.path)
        else:
            raw = archive_uri
        if not raw or "\x00" in raw:
            raise http_error(400, "INVALID_ARCHIVE_URI", "归档包 URI 非法。")
        candidate = Path(raw)
        if candidate.is_symlink():
            raise CheckpointAccessError("禁止下载符号链接归档包。")
        cur = candidate.parent
        while True:
            if cur.parent == cur:
                break
            if self.archive_base_dir is not None:
                if cur.resolve() == self.archive_base_dir:
                    break
                if cur.is_symlink():
                    raise CheckpointAccessError("禁止下载包含符号链接父目录的归档包。")
            elif len(cur.parts) > 2 and cur.is_symlink():
                raise CheckpointAccessError("禁止下载包含符号链接父目录的归档包。")
            cur = cur.parent
        resolved = candidate.resolve()
        if self.archive_base_dir is not None:
            try:
                resolved.relative_to(self.archive_base_dir)
            except ValueError as exc:
                raise CheckpointAccessError("归档包路径逃逸出受控根目录。") from exc
        if not resolved.is_file():
            raise http_error(404, "ARCHIVE_NOT_FOUND", "Checkpoint 归档包文件不存在。")
        return resolved

    async def list_checkpoints(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
        status: CheckpointStatus | None = None,
        app_version: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[CheckpointRecord]:
        """管理端点：列出不可变 Checkpoint 版本系列。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            rk = self._default_runtime_key(runtime_key)
            ts = validate_tenant_scope(tenant_scope)
            sig_params = inspect.signature(store.list_checkpoints).parameters
            supports_app_version = "app_version" in sig_params or any(
                p.kind is inspect.Parameter.VAR_KEYWORD for p in sig_params.values()
            )
            if supports_app_version:
                return await store.list_checkpoints(
                    rk,
                    tenant_scope=ts,
                    status=status,
                    app_version=app_version,
                    limit=limit,
                    offset=offset,
                )
            items = await store.list_checkpoints(
                rk,
                tenant_scope=ts,
                status=status,
                limit=limit,
                offset=offset,
            )
            if app_version:
                items = [item for item in items if item.app_version == app_version]
            return items

    async def download_checkpoint_archive(
        self,
        checkpoint_id: str,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> StreamingResponse:
        """管理端点：校验防穿越与 SHA-256 完整性后下载确定性 `.tar.gz` 归档包。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            cid = validate_checkpoint_id(checkpoint_id)
            rk = self._default_runtime_key(runtime_key)
            ts = validate_tenant_scope(tenant_scope)
            rec = await store.get(rk, cid, tenant_scope=ts)
            if rec is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"Checkpoint {cid} 不存在。")
            if not rec.archive_uri:
                raise http_error(404, "ARCHIVE_NOT_FOUND", f"Checkpoint {cid} 未关联可下载归档包。")
            archive_path = self._resolve_safe_archive_path(rec.archive_uri)
            verify_res = await asyncio.to_thread(self.checkpoint_archiver.verify, archive_path)
            filename = f"ckpt_{rk}_{cid}.tar.gz"
            encoded_name = quote(filename, safe="")
            file_size = archive_path.stat().st_size

            async def _iter_archive() -> AsyncIterator[bytes]:
                with archive_path.open("rb") as fh:
                    while True:
                        chunk = fh.read(65536)
                        if not chunk:
                            break
                        yield chunk

            return StreamingResponse(
                _iter_archive(),
                media_type="application/gzip",
                headers={
                    "Content-Disposition": f"attachment; filename*=UTF-8''{encoded_name}",
                    "X-Content-Type-Options": "nosniff",
                    "X-Checkpoint-Sha256": verify_res.sha256,
                    "Content-Length": str(file_size),
                },
            )

    async def review_checkpoint(
        self,
        checkpoint_id: str,
        body: CheckpointReviewBody,
        *,
        admin_actor: str | None = None,
    ) -> CheckpointReviewResponse:
        """管理端点：提交 Checkpoint 人工审阅结论（approve/reject，不改不可变 bundle）。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            cid = validate_checkpoint_id(checkpoint_id)
            rk = self._default_runtime_key(body.runtime_key)
            ts = validate_tenant_scope(body.tenant_scope)
            next_status: CheckpointStatus = "active" if body.decision == "approve" else "rejected"
            reviewer = admin_actor or body.reviewed_by
            updated = await store.update_review(
                rk,
                cid,
                status=next_status,
                review_note=body.reason,
                reviewed_by=reviewer,
                tenant_scope=ts,
            )
            if updated is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"Checkpoint {cid} 不存在。")
            return CheckpointReviewResponse(
                checkpoint_id=updated.checkpoint_id,
                status=updated.status,
                decision=body.decision,
                review_note=updated.review_note,
                reviewed_by=updated.reviewed_by,
                reviewed_at=updated.reviewed_at.isoformat() if updated.reviewed_at is not None else None,
            )

    async def get_routing(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str = "global",
    ) -> RuntimeRoutingPolicy:
        """管理端点：读取当前运行时路由与灰度策略。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            rk = self._default_runtime_key(runtime_key)
            ts = validate_tenant_scope(tenant_scope)
            policy = await store.get_routing(rk, tenant_scope=ts)
            if policy is None:
                raise http_error(404, "ROUTING_NOT_FOUND", f"运行时 {rk} 尚未配置路由策略。")
            return policy

    async def update_routing(
        self,
        body: UpdateRoutingBody,
        *,
        admin_actor: str | None = None,
    ) -> RuntimeRoutingPolicy:
        """管理端点：更新运行时 `active_checkpoint_id` 与灰度规则。"""
        async with domain_error_boundary():
            store = self._require_checkpoint_store()
            rk = self._default_runtime_key(body.runtime_key)
            ts = validate_tenant_scope(body.tenant_scope)
            cid = validate_checkpoint_id(body.active_checkpoint_id)
            rec = await store.get(rk, cid, tenant_scope=ts)
            if rec is None:
                raise http_error(404, "CHECKPOINT_NOT_FOUND", f"目标 Checkpoint {cid} 不存在。")
            policy = RuntimeRoutingPolicy(
                runtime_key=rk,
                tenant_scope=ts,
                active_checkpoint_id=cid,
                canary_rules=list(body.canary_rules),
                updated_by=admin_actor or body.updated_by,
            )
            return await store.set_routing(policy)

    async def list_evolve_runs(
        self,
        *,
        runtime_key: str | None = None,
        tenant_scope: str | None = None,
        app_version: str | None = None,
        stage: EvolveStage | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[EvolveRunRecord]:
        """管理端点：分页查询 Harness² 演进运行可观测账本。"""
        async with domain_error_boundary():
            store = self._require_evolve_run_store()
            rk = validate_runtime_key(runtime_key) if runtime_key else None
            ts = validate_tenant_scope(tenant_scope) if tenant_scope else None
            return await store.list_runs(
                runtime_key=rk,
                tenant_scope=ts,
                app_version=app_version,
                stage=stage,
                limit=limit,
                offset=offset,
            )


__all__ = ["AgentRuntimeHandlers"]
