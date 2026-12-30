"""存储与 Web 框架无关的 Checkpoint 只读检视器（方案 1 A 刀 #3）。

严守 C95：
- 零 pydantic / sqlalchemy / fastapi / agent_evolve 依赖；
- 严守零动态反射；
- 归档检视全程走 `CheckpointArchiver.verify_bytes` 与内存流，零 `/tmp` 临时文件落盘；
- 内聚父子 `surfaceDiff`、体积截断、防二进制、防泄密标记词扫描。
"""

from __future__ import annotations

import asyncio
import difflib
import io
import json
import tarfile
import zlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from tidaltolabs.agent_runtime._gzip_stream import _StrictGzipStream
from tidaltolabs.agent_runtime.checkpoint_archive import (
    CheckpointArchiver,
    _ancestor_prefixes,
    _normalize_member_path,
    _validate_pax_headers,
)
from tidaltolabs.agent_runtime.checkpoint_archive_storage import (
    DEFAULT_MAX_ARCHIVE_BYTES,
    CheckpointArchiveStorage,
    resolve_archive_bytes_and_verify,
    verify_archive_sha256,
)
from tidaltolabs.agent_runtime.checkpoint_ports import CheckpointRecord
from tidaltolabs.agent_runtime.errors import CheckpointArchiveError

DEFAULT_INSPECTION_MAX_BYTES = 524_288
HARD_INSPECTION_MAX_BYTES = 2_097_152

ALL_INSPECTION_SECTIONS = frozenset({"manifest", "evidence", "eval_report", "patches", "surface_diff"})
INSPECTION_SECTION_ALIASES: dict[str, str] = {
    "manifest": "manifest",
    "evidence": "evidence",
    "eval_report": "eval_report",
    "evalreport": "eval_report",
    "patches": "patches",
    "surface_diff": "surface_diff",
    "surfacediff": "surface_diff",
    "surface": "surface_diff",
}

SURFACE_SECTION_KEYS: tuple[str, ...] = (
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


def parse_inspection_sections(raw: str | None) -> set[str]:
    """解析检视请求的 `sections` 逗号分隔列表，空值或全未知时返回全部段。"""
    if not raw or not raw.strip():
        return set(ALL_INSPECTION_SECTIONS)
    selected: set[str] = set()
    for part in raw.split(","):
        norm = INSPECTION_SECTION_ALIASES.get(part.strip().lower())
        if norm is not None:
            selected.add(norm)
    return selected or set(ALL_INSPECTION_SECTIONS)


def serialize_surface_value(value: Any) -> str | None:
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


def extract_bundle_surface_map(bundle: Mapping[str, Any]) -> dict[str, str]:
    """从声明式 bundle 提取纯文本表面映射，覆盖提示词与全部声明式顶级段。"""
    out: dict[str, str] = {}
    for key in SURFACE_SECTION_KEYS:
        raw = bundle.get(key)
        if raw is None:
            continue
        if isinstance(raw, Mapping):
            for k, v in sorted(raw.items(), key=lambda kv: str(kv[0])):
                serialized = serialize_surface_value(v)
                if serialized is not None:
                    out[f"{key}/{k}"] = serialized
        else:
            serialized = serialize_surface_value(raw)
            if serialized is not None:
                out[key] = serialized
    return out


def count_bundle_assets(bundle: Mapping[str, Any]) -> tuple[int, int]:
    """统计 bundle 中的表面资产项数与补丁数。"""
    surface_count = len(extract_bundle_surface_map(bundle))
    raw_patches = bundle.get("patches")
    patch_count = len(raw_patches) if isinstance(raw_patches, (list, dict)) else 0
    return surface_count, patch_count


def build_surface_diff(
    cur_bundle: Mapping[str, Any],
    parent_bundle: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """计算当前 bundle 与父 bundle 之间的声明式表面统一差异。"""
    cur_map = extract_bundle_surface_map(cur_bundle)
    if parent_bundle is None:
        return {
            "hasParent": False,
            "added": sorted(cur_map.keys()),
            "removed": [],
            "changed": [],
            "unifiedDiff": "",
        }
    par_map = extract_bundle_surface_map(parent_bundle)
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


def is_checkpoint_gate_failed(eval_summary: Mapping[str, Any] | None) -> bool:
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


def scan_leak_markers(text: str, markers: Sequence[str], *, label: str) -> None:
    """对检视文本执行大小写不敏感的防泄密标记词扫描，命中即抛 `CheckpointArchiveError`。"""
    if not markers:
        return
    lower_text = text.lower()
    for marker in markers:
        if marker and marker.lower() in lower_text:
            raise CheckpointArchiveError(f"检视内容 {label!r} 命中敏感防泄密标记词，已拦截。")


def consume_json_budget(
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


def truncate_text(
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


@dataclass(frozen=True, slots=True)
class CheckpointDetailResult:
    """Checkpoint 详情与归档可用性摘要。"""

    record: CheckpointRecord
    archive_available: bool = False
    archive_sha256: str | None = None
    surface_file_count: int = 0
    patch_count: int = 0


@dataclass(frozen=True, slots=True)
class CheckpointInspectionResult:
    """Checkpoint 只读安全检视结果（零 Web 耦合）。"""

    checkpoint_id: str
    runtime_key: str
    manifest: dict[str, Any] = field(default_factory=dict)
    eval_report: dict[str, Any] | None = None
    evidence_markdown: str | None = None
    patches: list[dict[str, str]] = field(default_factory=list)
    surface_files: list[dict[str, Any]] = field(default_factory=list)
    surface_diff: dict[str, Any] | None = None
    truncated: bool = False
    truncation_reasons: list[str] = field(default_factory=list)
    integrity_sha256: str | None = None


@dataclass(frozen=True, slots=True)
class VerifiedArchivePayload:
    """已通过内存校验的归档下载载荷。"""

    checkpoint_id: str
    runtime_key: str
    data: bytes
    sha256: str
    size_bytes: int
    filename: str


class CheckpointInspector:
    """纯内存 Checkpoint 归档检视器（消除 `/tmp` 落盘，复用 `verify_bytes`）。"""

    def __init__(
        self,
        *,
        checkpoint_archiver: CheckpointArchiver | None = None,
        leak_markers: Sequence[str] = (),
        max_archive_bytes: int = DEFAULT_MAX_ARCHIVE_BYTES,
    ) -> None:
        self._leak_markers: tuple[str, ...] = tuple(m for m in leak_markers if m)
        self.checkpoint_archiver = checkpoint_archiver or CheckpointArchiver(verdict_markers=self._leak_markers)
        self._max_archive_bytes = max(1024, int(max_archive_bytes))

    @property
    def leak_markers(self) -> tuple[str, ...]:
        """返回生效的防泄密标记词集合。"""
        return self._leak_markers

    def verify_archive_bytes_sync(self, archive_bytes: bytes, *, expected_sha256: str | None = None) -> str:
        """同步在纯内存中校验归档字节安全性与 SHA-256（零 `/tmp` 临时文件）。"""
        res = self.checkpoint_archiver.verify_bytes(archive_bytes)
        verify_archive_sha256(res.sha256, expected_sha256)
        return res.sha256

    async def verify_archive_bytes(self, archive_bytes: bytes, *, expected_sha256: str | None = None) -> str:
        """异步在线程池中纯内存校验归档字节安全性与 SHA-256。"""
        return await asyncio.to_thread(
            self.verify_archive_bytes_sync,
            archive_bytes,
            expected_sha256=expected_sha256,
        )

    def _decode_text_entries_from_bytes(self, file_bytes: Mapping[str, bytes]) -> dict[str, str]:
        """校验成员字节非二进制、合法 UTF-8 并执行防泄密标记词扫描。"""
        entries: dict[str, str] = {}
        for name, raw in file_bytes.items():
            if b"\x00" in raw:
                raise CheckpointArchiveError(f"归档成员 {name!r} 疑似二进制文件，拒绝在线检视。")
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise CheckpointArchiveError(f"归档成员 {name!r} 非 UTF-8 文本，拒绝在线检视。") from exc
            scan_leak_markers(text, self._leak_markers, label=name)
            entries[name] = text
        return entries

    def read_archive_text_entries(self, archive_bytes: bytes) -> dict[str, str]:
        """从归档字节流安全解出 UTF-8 纯文本条目（含路径校验、链接拒绝、成员上限与单成员 gzip 校验）。"""
        seen_paths: set[str] = set()
        file_paths: set[str] = set()
        dir_paths: set[str] = set()
        file_bytes: dict[str, bytes] = {}
        max_member_bytes = self.checkpoint_archiver.max_member_bytes
        max_total_bytes = min(self._max_archive_bytes, self.checkpoint_archiver.max_total_bytes)
        max_members = self.checkpoint_archiver.max_members
        max_stream_bytes = max_total_bytes + max_members * 8192 + 1_048_576
        total_bytes = 0
        member_count = 0
        try:
            gz_stream = _StrictGzipStream(io.BytesIO(archive_bytes), max_decompressed_bytes=max_stream_bytes)
            with tarfile.open(fileobj=gz_stream, mode="r|", bufsize=512) as tf:
                _validate_pax_headers(tf.pax_headers, label="<global>")
                for member in tf:
                    member_count += 1
                    if member_count > max_members:
                        raise CheckpointArchiveError("归档成员数量超过上限。")
                    _validate_pax_headers(tf.pax_headers, label="<global>")
                    _validate_pax_headers(member.pax_headers, label=member.name)
                    if member.issym() or member.islnk():
                        raise CheckpointArchiveError(f"禁止符号链接或硬链接（TarSlip）: {member.name!r}")
                    if member.ischr() or member.isblk() or member.isfifo() or member.isdev():
                        raise CheckpointArchiveError(f"禁止设备或特殊文件: {member.name!r}")
                    if not (member.isdir() or member.isfile()):
                        raise CheckpointArchiveError(f"不支持的归档条目类型: {member.name!r}")
                    norm = _normalize_member_path(member.name, allow_dir=member.isdir())
                    if norm in seen_paths:
                        raise CheckpointArchiveError(f"归档包含重复成员路径: {norm!r}")
                    for anc in _ancestor_prefixes(norm):
                        if anc in file_paths:
                            raise CheckpointArchiveError(f"归档路径冲突（父路径为常规文件）: {norm!r}")
                        dir_paths.add(anc)
                    if member.isdir():
                        if norm in file_paths:
                            raise CheckpointArchiveError(f"归档路径冲突（文件与目录同名并存）: {norm!r}")
                        dir_paths.add(norm)
                        seen_paths.add(norm)
                        continue
                    if norm in dir_paths:
                        raise CheckpointArchiveError(f"归档路径冲突（文件与目录同名并存）: {norm!r}")
                    seen_paths.add(norm)
                    file_paths.add(norm)
                    if member.size < 0 or member.size > max_member_bytes:
                        raise CheckpointArchiveError(f"归档单文件体积超过上限: {norm!r}")
                    total_bytes += member.size
                    if total_bytes > max_total_bytes:
                        raise CheckpointArchiveError("归档解压总体积超过上限。")
                    extracted = tf.extractfile(member)
                    if extracted is None:
                        raise CheckpointArchiveError(f"无法读取归档成员内容: {norm!r}")
                    raw = extracted.read(max_member_bytes + 1)
                    if len(raw) != member.size or len(raw) > max_member_bytes:
                        raise CheckpointArchiveError(f"归档成员 {norm!r} 长度异常或超限。")
                    file_bytes[norm] = raw
            gz_stream.drain_and_verify_eof()
        except CheckpointArchiveError:
            raise
        except (tarfile.TarError, EOFError, zlib.error, OSError) as exc:
            raise CheckpointArchiveError(f"解析 tar.gz 归档文本成员失败: {exc}") from exc
        return self._decode_text_entries_from_bytes(file_bytes)

    def _verify_and_read_text_entries_sync(
        self,
        archive_bytes: bytes,
        *,
        expected_sha256: str | None = None,
    ) -> tuple[str, dict[str, str]]:
        """单遍流式完成归档完整性验真与文本条目解码（避免双遍解压）。"""
        max_compressed_bytes = (
            self.checkpoint_archiver.max_total_bytes
            + self.checkpoint_archiver.max_members * 8192
            + 1_048_576
        )
        if len(archive_bytes) > max_compressed_bytes:
            raise CheckpointArchiveError(f"压缩归档字节数超过上限 ({max_compressed_bytes})。")
        file_bytes, _, _, archive_sha = self.checkpoint_archiver._inspect_tar_stream(io.BytesIO(archive_bytes))
        verify_archive_sha256(archive_sha, expected_sha256)
        return archive_sha, self._decode_text_entries_from_bytes(file_bytes)

    async def inspect_record(
        self,
        rec: CheckpointRecord,
        *,
        parent_bundle: Mapping[str, Any] | None = None,
        archive_storage: CheckpointArchiveStorage | None = None,
        sections: str | None = None,
        max_bytes: int = DEFAULT_INSPECTION_MAX_BYTES,
    ) -> CheckpointInspectionResult:
        """执行 Checkpoint 只读安全检视（支持归档包流式内存验真与 bundle-only 回落）。"""
        selected = parse_inspection_sections(sections)
        budget = max(1024, min(int(max_bytes), HARD_INSPECTION_MAX_BYTES))
        truncated = False
        reasons: list[str] = []

        manifest: dict[str, Any] = {}
        eval_report: dict[str, Any] | None = None
        evidence_md: str | None = None
        patches: list[dict[str, str]] = []
        surface_files: list[dict[str, Any]] = []
        surface_diff: dict[str, Any] | None = None
        integrity_sha: str | None = rec.archive_sha256

        if rec.archive_uri and archive_storage is not None:
            archive_bytes, computed_sha = await resolve_archive_bytes_and_verify(
                archive_storage,
                rec.archive_uri,
                max_bytes=self._max_archive_bytes,
                expected_sha256=rec.archive_sha256,
            )
            verified_sha, entries = await asyncio.to_thread(
                self._verify_and_read_text_entries_sync,
                archive_bytes,
                expected_sha256=rec.archive_sha256,
            )
            integrity_sha = verified_sha or computed_sha

            if "manifest" in selected and "manifest.json" in entries:
                try:
                    parsed_manifest = json.loads(entries["manifest.json"])
                except (ValueError, RecursionError) as exc:
                    raise CheckpointArchiveError(f"manifest.json 解析失败或嵌套过深: {exc}") from exc
                if isinstance(parsed_manifest, dict):
                    ok_m, budget, was_cut = consume_json_budget(
                        parsed_manifest, budget=budget, label="manifest.json", reasons=reasons
                    )
                    truncated = truncated or was_cut
                    if ok_m:
                        manifest = parsed_manifest
            if "eval_report" in selected and "eval_report.json" in entries:
                try:
                    parsed_eval = json.loads(entries["eval_report.json"])
                except (ValueError, RecursionError) as exc:
                    raise CheckpointArchiveError(f"eval_report.json 解析失败或嵌套过深: {exc}") from exc
                if isinstance(parsed_eval, dict):
                    ok_e, budget, was_cut = consume_json_budget(
                        parsed_eval, budget=budget, label="eval_report.json", reasons=reasons
                    )
                    truncated = truncated or was_cut
                    if ok_e:
                        eval_report = parsed_eval
            if "evidence" in selected and "EVIDENCE.md" in entries:
                evidence_md, budget, was_cut = truncate_text(
                    entries["EVIDENCE.md"], budget=budget, label="EVIDENCE.md", reasons=reasons
                )
                truncated = truncated or was_cut
            if "patches" in selected:
                for name in sorted(k for k in entries if k.startswith("patches/")):
                    body, budget, was_cut = truncate_text(
                        entries[name], budget=budget, label=name, reasons=reasons
                    )
                    truncated = truncated or was_cut
                    patches.append({"path": name, "content": body})
            if "surface_diff" in selected:
                for name in sorted(k for k in entries if k.startswith("surface/")):
                    body, budget, was_cut = truncate_text(
                        entries[name], budget=budget, label=name, reasons=reasons
                    )
                    truncated = truncated or was_cut
                    surface_files.append(
                        {"path": name, "content": body, "size": len(entries[name].encode("utf-8"))}
                    )
        else:
            if "manifest" in selected:
                fallback_manifest = {
                    "runtimeKey": rec.runtime_key,
                    "checkpointId": rec.checkpoint_id,
                    "tenantScope": rec.tenant_scope,
                    "appVersion": rec.app_version,
                    "contentSha256": rec.content_sha256,
                    "status": rec.status,
                }
                scan_leak_markers(
                    json.dumps(fallback_manifest, ensure_ascii=False),
                    self._leak_markers,
                    label="manifest",
                )
                ok_m, budget, was_cut = consume_json_budget(
                    fallback_manifest, budget=budget, label="manifest", reasons=reasons
                )
                truncated = truncated or was_cut
                if ok_m:
                    manifest = fallback_manifest
            if "eval_report" in selected and rec.eval_summary is not None:
                fallback_eval = dict(rec.eval_summary)
                scan_leak_markers(
                    json.dumps(fallback_eval, ensure_ascii=False),
                    self._leak_markers,
                    label="eval_report",
                )
                ok_e, budget, was_cut = consume_json_budget(
                    fallback_eval, budget=budget, label="eval_report", reasons=reasons
                )
                truncated = truncated or was_cut
                if ok_e:
                    eval_report = fallback_eval
            if "surface_diff" in selected:
                for path_key, text_val in sorted(extract_bundle_surface_map(rec.bundle).items()):
                    scan_leak_markers(text_val, self._leak_markers, label=path_key)
                    body, budget, was_cut = truncate_text(
                        text_val, budget=budget, label=path_key, reasons=reasons
                    )
                    truncated = truncated or was_cut
                    surface_files.append({"path": path_key, "content": body, "size": len(text_val.encode("utf-8"))})

        if "surface_diff" in selected:
            diff_obj = build_surface_diff(rec.bundle, parent_bundle)
            scan_leak_markers(
                json.dumps(diff_obj, ensure_ascii=False),
                self._leak_markers,
                label="surfaceDiff",
            )
            diff_text, budget, was_cut = truncate_text(
                str(diff_obj.get("unifiedDiff") or ""),
                budget=budget,
                label="surfaceDiff",
                reasons=reasons,
            )
            truncated = truncated or was_cut
            diff_obj["unifiedDiff"] = diff_text
            surface_diff = diff_obj

        return CheckpointInspectionResult(
            checkpoint_id=rec.checkpoint_id,
            runtime_key=rec.runtime_key,
            manifest=manifest,
            eval_report=eval_report,
            evidence_markdown=evidence_md,
            patches=patches,
            surface_files=surface_files,
            surface_diff=surface_diff,
            truncated=truncated,
            truncation_reasons=reasons,
            integrity_sha256=integrity_sha,
        )


__all__ = [
    "ALL_INSPECTION_SECTIONS",
    "CheckpointDetailResult",
    "CheckpointInspectionResult",
    "CheckpointInspector",
    "DEFAULT_INSPECTION_MAX_BYTES",
    "HARD_INSPECTION_MAX_BYTES",
    "INSPECTION_SECTION_ALIASES",
    "SURFACE_SECTION_KEYS",
    "VerifiedArchivePayload",
    "build_surface_diff",
    "consume_json_budget",
    "count_bundle_assets",
    "extract_bundle_surface_map",
    "is_checkpoint_gate_failed",
    "parse_inspection_sections",
    "scan_leak_markers",
    "serialize_surface_value",
    "truncate_text",
]
