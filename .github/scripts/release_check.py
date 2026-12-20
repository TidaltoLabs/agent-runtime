"""校验 Git 标签与全部子包 pyproject.toml 版本锁步一致，并提取 CHANGELOG.md 对应版本说明。"""

from __future__ import annotations

import pathlib
import re
import sys

import tomllib

_TAG_RE = re.compile(r"^v(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.(\d+))?$")
_PRE_MAP = {"alpha": "a", "beta": "b", "rc": "rc"}
_WORKSPACE_PYPROJECTS = (
    pathlib.Path("pyproject.toml"),
    pathlib.Path("packages/agent-runtime-sqlalchemy/pyproject.toml"),
    pathlib.Path("packages/agent-runtime-fastapi/pyproject.toml"),
)


def _semver_to_pep440(tag: str) -> str | None:
    match = _TAG_RE.fullmatch(tag)
    if not match:
        return None
    base, pre_kind, pre_num = match.groups()
    if pre_kind is None:
        return base
    return f"{base}{_PRE_MAP[pre_kind]}{pre_num}"


def _verify_versions(expected_pep440: str) -> list[str]:
    """校验所有 workspace pyproject.toml 版本号锁步一致。"""
    errors: list[str] = []
    for rel_path in _WORKSPACE_PYPROJECTS:
        if not rel_path.exists():
            errors.append(f"Missing pyproject.toml: {rel_path}")
            continue
        data = tomllib.loads(rel_path.read_text(encoding="utf-8"))
        pkg_name = str(data["project"]["name"]).strip()
        pkg_version = str(data["project"]["version"]).strip()
        if pkg_version != expected_pep440:
            errors.append(
                f"Version mismatch in {rel_path} ({pkg_name}): "
                f"expected {expected_pep440!r}, got {pkg_version!r}"
            )
    return errors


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

    version_errors = _verify_versions(expected_pep440)
    if version_errors:
        for err in version_errors:
            print(err, file=sys.stderr)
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

    mirror_hint = (
        "\n<details>\n"
        "<summary>国内 PyPI 镜像同步滞后兜底命令</summary>\n\n"
        "发版后 5–30 分钟内若国内镜像（清华/阿里/腾讯源）尚未同步全部锁步包，可临时补充官方源：\n\n"
        "```bash\n"
        "# uv 项目\n"
        "uv lock --refresh --extra-index-url https://pypi.org/simple --index-strategy unsafe-best-match\n"
        "# pip 项目\n"
        "pip install --upgrade --extra-index-url https://pypi.org/simple "
        f'"tidaltolabs-agent-runtime=={expected_pep440}" '
        f'"tidaltolabs-agent-runtime-sqlalchemy=={expected_pep440}" '
        f'"tidaltolabs-agent-runtime-fastapi=={expected_pep440}"\n'
        "```\n"
        "</details>\n"
    )
    notes = f"# Release v{expected_semver}\n\n{match.group(1).strip()}\n{mirror_hint}"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(notes, encoding="utf-8")
    print(
        f"Verified 3-package release v{expected_semver} (pep440={expected_pep440}) "
        f"and extracted notes to {output_path}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
