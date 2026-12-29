"""公开的 Pin-on-Ingress 无状态 Checkpoint 锁定与溯源辅助函数模块（P1-E）。

直接复用并公开导出 `runner._checkpoint_helper` 中的无状态核心函数，供外部 Runner / 控制平面调用。
"""

from tidaltolabs.agent_runtime.runner._checkpoint_helper import (
    acquire_checkpoint_lease,
    extract_hitl_request_id,
    find_paused_checkpoint_pin,
    release_checkpoint_lease,
    remember_hitl_pin,
    resolve_checkpoint_for_turn,
    stamp_frame_provenance,
    stamp_snapshot_provenance,
)

__all__ = [
    "acquire_checkpoint_lease",
    "extract_hitl_request_id",
    "find_paused_checkpoint_pin",
    "release_checkpoint_lease",
    "remember_hitl_pin",
    "resolve_checkpoint_for_turn",
    "stamp_frame_provenance",
    "stamp_snapshot_provenance",
]
