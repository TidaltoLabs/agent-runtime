"""Agent Runtime 可选 FastAPI REST/SSE 路由适配包。"""

from tidaltolabs.agent_runtime_fastapi.handlers import AgentRuntimeHandlers
from tidaltolabs.agent_runtime_fastapi.router import (
    CreateConversationBody,
    HitlResolutionBody,
    RequestUser,
    ResponseWrapper,
    StartTurnBody,
    UpdateConversationBody,
    UserResolver,
    create_fastapi_router,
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
    DeleteResponse,
    StartTurnResponse,
    UpdateRoutingBody,
)

__version__ = "1.3.0rc1"

__all__ = [
    "__version__",
    "ActiveRunResponse",
    "AgentRuntimeHandlers",
    "CancelResponse",
    "CapabilitiesResponse",
    "CapabilityFeatures",
    "CapabilityModeItem",
    "CapabilityPluginItem",
    "CheckpointReviewBody",
    "CheckpointReviewResponse",
    "ConversationDetailResponse",
    "CreateConversationBody",
    "DeleteResponse",
    "HitlResolutionBody",
    "RequestUser",
    "ResponseWrapper",
    "StartTurnBody",
    "StartTurnResponse",
    "UpdateConversationBody",
    "UpdateRoutingBody",
    "UserResolver",
    "create_fastapi_router",
]
