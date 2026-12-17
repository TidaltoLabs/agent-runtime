"""Agent Runtime 可选 FastAPI REST/SSE 路由适配包。"""

from tidaltolabs.agent_runtime_fastapi.router import (
    CreateConversationBody,
    HitlResolutionBody,
    RequestUser,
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
    ConversationDetailResponse,
    DeleteResponse,
    StartTurnResponse,
)

__version__ = "1.0.0b11"

__all__ = [
    "__version__",
    "ActiveRunResponse",
    "CancelResponse",
    "CapabilitiesResponse",
    "CapabilityFeatures",
    "CapabilityModeItem",
    "CapabilityPluginItem",
    "ConversationDetailResponse",
    "CreateConversationBody",
    "DeleteResponse",
    "HitlResolutionBody",
    "RequestUser",
    "StartTurnBody",
    "StartTurnResponse",
    "UpdateConversationBody",
    "UserResolver",
    "create_fastapi_router",
]
