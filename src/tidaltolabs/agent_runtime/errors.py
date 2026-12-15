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
