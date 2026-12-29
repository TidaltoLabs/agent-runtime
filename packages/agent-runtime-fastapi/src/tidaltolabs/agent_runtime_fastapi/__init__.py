"""Agent Runtime 可选 FastAPI REST/SSE 路由适配包。"""

from tidaltolabs.agent_runtime_fastapi.evolve_admin_handlers import (
    DEFAULT_INSPECTION_MAX_BYTES,
    HARD_INSPECTION_MAX_BYTES,
    EvolveAdminHandlers,
)
from tidaltolabs.agent_runtime_fastapi.evolve_routers import (
    create_evolve_admin_router,
    create_evolve_worker_router,
)
from tidaltolabs.agent_runtime_fastapi.evolve_schemas import (
    CancelEvolveRunResponse,
    CheckpointDetailResponse,
    CheckpointInspectionResponse,
    CheckpointReviewBody,
    CheckpointReviewFeedbackItem,
    CheckpointReviewResponse,
    TriggerEvolveRunBody,
    UpdateRoutingBody,
    WorkerCheckpointRegisterBody,
    WorkerRunEventBody,
)
from tidaltolabs.agent_runtime_fastapi.evolve_worker_handlers import (
    TERMINAL_EVOLVE_STAGES,
    EvolveWorkerHandlers,
)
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
    ConversationDetailResponse,
    DeleteResponse,
    StartTurnResponse,
)

__version__ = "1.3.0rc1"

__all__ = [
    "__version__",
    "ActiveRunResponse",
    "AgentRuntimeHandlers",
    "CancelEvolveRunResponse",
    "CancelResponse",
    "CapabilitiesResponse",
    "CapabilityFeatures",
    "CapabilityModeItem",
    "CapabilityPluginItem",
    "CheckpointDetailResponse",
    "CheckpointInspectionResponse",
    "CheckpointReviewBody",
    "CheckpointReviewFeedbackItem",
    "CheckpointReviewResponse",
    "ConversationDetailResponse",
    "CreateConversationBody",
    "DEFAULT_INSPECTION_MAX_BYTES",
    "DeleteResponse",
    "EvolveAdminHandlers",
    "EvolveWorkerHandlers",
    "HARD_INSPECTION_MAX_BYTES",
    "HitlResolutionBody",
    "RequestUser",
    "ResponseWrapper",
    "StartTurnBody",
    "StartTurnResponse",
    "TERMINAL_EVOLVE_STAGES",
    "TriggerEvolveRunBody",
    "UpdateConversationBody",
    "UpdateRoutingBody",
    "UserResolver",
    "WorkerCheckpointRegisterBody",
    "WorkerRunEventBody",
    "create_evolve_admin_router",
    "create_evolve_worker_router",
    "create_fastapi_router",
]
