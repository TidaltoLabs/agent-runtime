"""校验 Git 标签与 pyproject.toml 版本一致，并提取 CHANGELOG.md 对应版本说明（支持 SemVer 预发布映射 PEP 440）。"""

from __future__ import annotations

import pathlib
import re
import sys

import tomllib

_TAG_RE = re.compile(r"^v(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.(\d+))?$")
_PRE_MAP = {"alpha": "a", "beta": "b", "rc": "rc"}


def _semver_to_pep440(tag: str) -> str | None:
    match = _TAG_RE.fullmatch(tag)
    if not match:
        return None
    base, pre_kind, pre_num = match.groups()
    if pre_kind is None:
        return base
    return f"{base}{_PRE_MAP[pre_kind]}{pre_num}"


def main() -> int:
    if len(sys.argv) != 3:
        print("Usage: python .github/scripts/release_check.py <tag> <output_notes_path>", file=sys.stderr)
        return 1

    tag = sys.argv[1].strip()
    output_path = pathlib.Path(sys.argv[2])
    expected_pep440 = _semver_to_pep440(tag)
    if expected_pep440 is None:
        print(
            f"Invalid release tag format (expected vX.Y.Z or vX.Y.Z-(alpha|beta|rc).N): {tag!r}",
            file=sys.stderr,
        )
        return 1
    expected_semver = tag[1:]

    pyproject_data = tomllib.loads(pathlib.Path("pyproject.toml").read_text(encoding="utf-8"))
    pkg_version = str(pyproject_data["project"]["version"]).strip()
    if pkg_version != expected_pep440:
        print(
            f"Version mismatch: tag={tag!r} expects {expected_pep440!r}, "
            f"but pyproject.toml has {pkg_version!r}",
            file=sys.stderr,
        )
        return 1

    changelog_path = pathlib.Path("CHANGELOG.md")
    if not changelog_path.exists():
        print("Missing CHANGELOG.md", file=sys.stderr)
        return 1

    changelog = changelog_path.read_text(encoding="utf-8")
    pattern = re.compile(
        rf"^##\s+\[?(?:{re.escape(expected_semver)}|{re.escape(expected_pep440)})\]?.*?\n(.*?)(?=^##\s+|\Z)",
        re.MULTILINE | re.DOTALL,
    )
    match = pattern.search(changelog)
    if not match or not match.group(1).strip():
        print(f"CHANGELOG.md does not contain a non-empty section for {expected_semver}", file=sys.stderr)
        return 1

    notes = f"# Release v{expected_semver}\n\n{match.group(1).strip()}\n"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(notes, encoding="utf-8")
    print(f"Verified release v{expected_semver} (pep440={expected_pep440}) and extracted notes to {output_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
