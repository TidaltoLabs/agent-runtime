"""Agent Runtime 运行时异常定义。"""

from __future__ import annotations


class RuntimeErrorBase(Exception):
    """Runtime 运行时体系异常基类。"""

    def __init__(self, code: str, message: str, *, status_code: int = 500) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code


class RunBusyError(RuntimeErrorBase):
    """同一会话已有活跃流式运行正在执行，拒绝并发启动。"""

    def __init__(self, conversation_uid: str, active_run_id: str) -> None:
        super().__init__(
            "RUN_BUSY",
            f"会话 {conversation_uid} 已有活跃运行 {active_run_id}，请等待完成或取消后再试。",
            status_code=409,
        )
        self.conversation_uid = conversation_uid
        self.active_run_id = active_run_id


class RunNotFoundError(RuntimeErrorBase):
    """指定的运行记录不存在或已过期。"""

    def __init__(self, run_id: str) -> None:
        super().__init__("RUN_NOT_FOUND", f"运行 {run_id} 不存在或已过期。", status_code=404)
        self.run_id = run_id


class RunStreamGapError(RuntimeErrorBase):
    """请求的 after_seq 落后于 Redis Stream 最早保留序号，存在裁剪缺口。"""

    def __init__(
        self,
        run_id: str,
        *,
        requested_after_seq: int,
        earliest_seq: int,
    ) -> None:
        super().__init__(
            "STREAM_SEQ_GAP",
            f"运行 {run_id} 的事件流存在裁剪缺口：请求 after_seq={requested_after_seq}，"
            f"最早保留 seq={earliest_seq}，请改从会话历史全量拉取快照。",
            status_code=410,
        )
        self.run_id = run_id
        self.requested_after_seq = requested_after_seq
        self.earliest_seq = earliest_seq


class ArtifactSecurityError(RuntimeErrorBase):
    """产物存取发生路径穿越或越权访问。"""

    def __init__(self, message: str = "非法产物路径或无权访问该产物。") -> None:
        super().__init__("ARTIFACT_SECURITY_ERROR", message, status_code=403)


class TaskConflictError(RuntimeErrorBase):
    """异步任务账本并发或重复状态冲突。"""

    def __init__(self, message: str) -> None:
        super().__init__("TASK_CONFLICT", message, status_code=409)


class ConversationAccessError(RuntimeErrorBase):
    """会话归属校验失败或试图越权覆写他人会话。"""

    def __init__(self, message: str = "无权访问或修改其他用户的会话资源。") -> None:
        super().__init__("CONVERSATION_ACCESS_DENIED", message, status_code=403)


class RunAccessError(RuntimeErrorBase):
    """运行流归属校验失败或试图越权取消/访问他人运行记录。"""

    def __init__(self, message: str = "无权访问或取消其他用户的运行记录。") -> None:
        super().__init__("RUN_FORBIDDEN", message, status_code=403)


class TurnTimeoutError(RuntimeErrorBase, TimeoutError):
    """轮次准备或执行超过墙钟超时上限。"""

    def __init__(self, message: str = "轮次执行超过墙钟超时上限。", *, run_id: str | None = None) -> None:
        super().__init__("TURN_TIMEOUT", message, status_code=504)
        self.run_id = run_id


class RunConflictError(RuntimeErrorBase):
    """显式指定的 run_id 已存在，拒绝覆盖已有运行记录。"""

    def __init__(self, run_id: str) -> None:
        super().__init__("RUN_CONFLICT", f"运行 {run_id} 已存在，请勿重复使用同一 run_id。", status_code=409)
        self.run_id = run_id


class ArtifactTooLargeError(ArtifactSecurityError):
    """产物文件体积超过配置的 max_size_bytes 上限。"""

    def __init__(
        self,
        message: str = "产物文件体积超出允许上限。",
        *,
        size_bytes: int | None = None,
        max_size_bytes: int | None = None,
    ) -> None:
        RuntimeErrorBase.__init__(self, "ARTIFACT_TOO_LARGE", message, status_code=413)
        self.size_bytes = size_bytes
        self.max_size_bytes = max_size_bytes


class CheckpointAccessError(RuntimeErrorBase):
    """非超管试图显式覆盖 Checkpoint、路径越界或对只读存储执行写操作。"""

    def __init__(
        self,
        message: str = "无权显式覆盖或修改 Checkpoint 配置。",
        *,
        runtime_key: str | None = None,
        checkpoint_id: str | None = None,
    ) -> None:
        super().__init__("CHECKPOINT_ACCESS_DENIED", message, status_code=403)
        self.runtime_key = runtime_key
        self.checkpoint_id = checkpoint_id


class CheckpointNotFoundError(RuntimeErrorBase):
    """指定的 Checkpoint 或演进记录不存在。"""

    def __init__(
        self,
        message: str = "指定的 Checkpoint 不存在。",
        *,
        runtime_key: str | None = None,
        checkpoint_id: str | None = None,
    ) -> None:
        super().__init__("CHECKPOINT_NOT_FOUND", message, status_code=404)
        self.runtime_key = runtime_key
        self.checkpoint_id = checkpoint_id


class CheckpointConflictError(RuntimeErrorBase):
    """不可变 Checkpoint 发生冲突、跨世代阻断或重复写入不同内容摘要。"""

    def __init__(
        self,
        message: str = "Checkpoint 版本已存在且内容摘要不一致，禁止原地覆写。",
        *,
        runtime_key: str | None = None,
        checkpoint_id: str | None = None,
        code: str = "CHECKPOINT_CONFLICT",
        status_code: int = 409,
    ) -> None:
        super().__init__(code, message, status_code=status_code)
        self.runtime_key = runtime_key
        self.checkpoint_id = checkpoint_id


class CheckpointIntegrityError(RuntimeErrorBase):
    """持久化 Checkpoint 记录完整性校验失败（如 SHA-256 摘要不匹配或标识非法）。"""

    def __init__(
        self,
        message: str = "Checkpoint 持久化完整性校验失败。",
        *,
        runtime_key: str | None = None,
        checkpoint_id: str | None = None,
    ) -> None:
        super().__init__("CHECKPOINT_INTEGRITY_ERROR", message, status_code=409)
        self.runtime_key = runtime_key
        self.checkpoint_id = checkpoint_id


class CheckpointArchiveError(RuntimeErrorBase, ValueError):
    """Checkpoint 归档包校验失败（如 TarSlip、符号链接、SHA-256 不一致或敏感内容泄露）。"""

    def __init__(self, message: str = "Checkpoint 归档包校验未通过。") -> None:
        super().__init__("CHECKPOINT_ARCHIVE_ERROR", message, status_code=400)
