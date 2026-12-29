"""Evolve / Checkpoint 检视纯辅助函数（section 解析、声明式表面提取、差异计算、泄密扫描与预算截断）。"""

from __future__ import annotations

import difflib
import json
from collections.abc import Mapping
from typing import Any

from tidaltolabs.agent_runtime import CheckpointArchiveError

DEFAULT_INSPECTION_MAX_BYTES = 524_288
HARD_INSPECTION_MAX_BYTES = 2_097_152

_ALL_SECTIONS = frozenset({"manifest", "evidence", "eval_report", "patches", "surface_diff"})
_SECTION_ALIASES: dict[str, str] = {
    "manifest": "manifest",
    "evidence": "evidence",
    "eval_report": "eval_report",
    "evalreport": "eval_report",
    "patches": "patches",
    "surface_diff": "surface_diff",
    "surfacediff": "surface_diff",
    "surface": "surface_diff",
}

_SURFACE_SECTION_KEYS: tuple[str, ...] = (
    "system_prompts",
    "systemPrompts",
    "prompts",
    "surface",
    "guardrails",
    "skills",
    "lexicon_overlay",
    "lexiconOverlay",
    "hook_configs",
    "hookConfigs",
    "safety_budgets",
    "safetyBudgets",
    "policy_overrides",
    "policyOverrides",
)


def _parse_sections(raw: str | None) -> set[str]:
    """解析检视请求的 `sections` 逗号分隔列表，空值或全未知时返回全部段。"""
    if not raw or not raw.strip():
        return set(_ALL_SECTIONS)
    selected: set[str] = set()
    for part in raw.split(","):
        norm = _SECTION_ALIASES.get(part.strip().lower())
        if norm is not None:
            selected.add(norm)
    return selected or set(_ALL_SECTIONS)


def _serialize_surface_value(value: Any) -> str | None:
    """将表面字段值序列化为可读文本；`None` 或空集合返回 `None` 以便跳过。"""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (dict, list)):
        if not value:
            return None
        return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2)
    if isinstance(value, (int, float, bool)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2)
    return None


def _extract_bundle_surface_map(bundle: Mapping[str, Any]) -> dict[str, str]:
    """从声明式 bundle 提取纯文本表面映射，覆盖提示词与全部声明式顶级段。"""
    out: dict[str, str] = {}
    for key in _SURFACE_SECTION_KEYS:
        raw = bundle.get(key)
        if raw is None:
            continue
        if isinstance(raw, Mapping):
            for k, v in sorted(raw.items(), key=lambda kv: str(kv[0])):
                serialized = _serialize_surface_value(v)
                if serialized is not None:
                    out[f"{key}/{k}"] = serialized
        else:
            serialized = _serialize_surface_value(raw)
            if serialized is not None:
                out[key] = serialized
    return out


def _count_bundle_assets(bundle: Mapping[str, Any]) -> tuple[int, int]:
    """统计 bundle 中的表面资产项数与补丁数。"""
    surface_count = len(_extract_bundle_surface_map(bundle))
    raw_patches = bundle.get("patches")
    patch_count = len(raw_patches) if isinstance(raw_patches, (list, dict)) else 0
    return surface_count, patch_count


def _build_surface_diff(
    cur_bundle: Mapping[str, Any],
    parent_bundle: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """计算当前 bundle 与父 bundle 之间的声明式表面统一差异。"""
    cur_map = _extract_bundle_surface_map(cur_bundle)
    if parent_bundle is None:
        return {
            "hasParent": False,
            "added": sorted(cur_map.keys()),
            "removed": [],
            "changed": [],
            "unifiedDiff": "",
        }
    par_map = _extract_bundle_surface_map(parent_bundle)
    added = sorted(set(cur_map) - set(par_map))
    removed = sorted(set(par_map) - set(cur_map))
    changed = sorted(k for k in set(cur_map) & set(par_map) if cur_map[k] != par_map[k])
    diff_chunks: list[str] = []
    for k in added + removed + changed:
        old_lines = par_map.get(k, "").splitlines()
        new_lines = cur_map.get(k, "").splitlines()
        diff_lines = list(
            difflib.unified_diff(
                old_lines,
                new_lines,
                fromfile=f"parent/{k}",
                tofile=f"current/{k}",
                lineterm="",
            )
        )
        if diff_lines:
            diff_chunks.append("\n".join(diff_lines))
    return {
        "hasParent": True,
        "added": added,
        "removed": removed,
        "changed": changed,
        "unifiedDiff": "\n\n".join(diff_chunks),
    }


def _gate_failed(eval_summary: Mapping[str, Any] | None) -> bool:
    """判断评测摘要中的门禁结果是否明确为失败（含嵌套 `gate_verdict`/`gateVerdict`）。"""
    if not isinstance(eval_summary, Mapping):
        return False
    if eval_summary.get("gatePassed") is False or eval_summary.get("gate_passed") is False:
        return True
    for key in ("gate_verdict", "gateVerdict"):
        verdict = eval_summary.get(key)
        if isinstance(verdict, Mapping) and verdict.get("passed") is False:
            return True
    return False


def _scan_leak_markers(text: str, markers: tuple[str, ...], *, label: str) -> None:
    """对检视文本执行大小写不敏感的防泄密标记词扫描，命中即抛错拦截。"""
    if not markers:
        return
    lower_text = text.lower()
    for marker in markers:
        if marker and marker.lower() in lower_text:
            raise CheckpointArchiveError(f"检视内容 {label!r} 命中敏感防泄密标记词，已拦截。")


def _consume_json_budget(
    payload: dict[str, Any],
    *,
    budget: int,
    label: str,
    reasons: list[str],
) -> tuple[bool, int, bool]:
    """将 JSON 对象的 UTF-8 序列化字节数计入 maxBytes 预算，超限时标记省略。"""
    encoded_len = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    if encoded_len <= budget:
        return True, budget - encoded_len, False
    reasons.append(f"{label} 超出 maxBytes 预算已省略")
    return False, 0, True


def _truncate_text(
    text: str,
    *,
    budget: int,
    label: str,
    reasons: list[str],
) -> tuple[str, int, bool]:
    """按 UTF-8 字节预算安全截断文本并记录截断原因。"""
    encoded = text.encode("utf-8")
    if len(encoded) <= budget:
        return text, budget - len(encoded), False
    if budget <= 0:
        reasons.append(f"{label} 超出 maxBytes 预算已省略")
        return "", 0, True
    clipped = encoded[:budget].decode("utf-8", errors="ignore")
    reasons.append(f"{label} 超出 maxBytes 预算已截断")
    return clipped, 0, True


__all__ = [
    "DEFAULT_INSPECTION_MAX_BYTES",
    "HARD_INSPECTION_MAX_BYTES",
    "_ALL_SECTIONS",
    "_SECTION_ALIASES",
    "_SURFACE_SECTION_KEYS",
    "_build_surface_diff",
    "_consume_json_budget",
    "_count_bundle_assets",
    "_extract_bundle_surface_map",
    "_gate_failed",
    "_parse_sections",
    "_scan_leak_markers",
    "_serialize_surface_value",
    "_truncate_text",
]
