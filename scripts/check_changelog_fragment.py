"""Require a changelog fragment when the branch changes source or tests.

References:
    https://towncrier.readthedocs.io/en/latest/tutorial.html#creating-news-fragments
"""

from __future__ import annotations

import logging
import os
import re
import subprocess
import tomllib
from pathlib import Path

LOGGER = logging.getLogger(__name__)
INIT_FILE = "src/painbox/__init__.py"
VERSION = re.compile(r'^__version__ = "\d+\.\d+\.\d+"$', re.MULTILINE)


def is_fragment(path: str, types: set[str]) -> bool:
    """Identify a fragment using the configured towncrier types.

    Parameters:
        path: str path relative to the repository root.
        types: set[str] of configured towncrier fragment types.

    Returns:
        bool True if the path is a valid fragment.
    """
    match = re.fullmatch(r"changelog\.d/[^/]+\.([^. /]+)\.md", path)
    return bool(match and match.group(1) in types)


def release_cut_only(base: str, changes: list[tuple[str, str]], types: set[str]) -> bool:
    """Recognize the version and changelog changes made by the release cutter.

    Parameters:
        base: str containing the base commit or ref whose merge-base with `HEAD` is compared.
        changes: list[tuple[str, str]] of Git statuses and paths.
        types: set[str] of configured towncrier fragment types.

    Returns:
        bool True when only release-cut files changed and the source diff against the
            merge-base is version-only.

    Raises:
        subprocess.CalledProcessError: The merge-base cannot be resolved or a version file
            cannot be read from Git.
    """
    required = {("M", INIT_FILE), ("M", "pyproject.toml"), ("M", "uv.lock")}
    changes_set = set(changes)
    if not required <= changes_set:
        return False
    rest = changes_set - required
    fragments = {item for item in rest if item[0] == "D" and is_fragment(item[1], types)}
    if rest != fragments | ({("M", "CHANGELOG.md")} if fragments else set()):
        return False
    merge_base = subprocess.run(
        ["git", "merge-base", base, "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    versions = []
    for revision in (merge_base, "HEAD"):
        text = subprocess.run(
            ["git", "show", f"{revision}:{INIT_FILE}"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        normalized, count = VERSION.subn('__version__ = "VERSION"', text)
        if count != 1:
            return False
        versions.append((text, normalized))
    return versions[0][0] != versions[1][0] and versions[0][1] == versions[1][1]


def main() -> int:
    """Require an added towncrier fragment for source and test changes.

    Returns:
        int process exit status, zero when the check is skipped or passes.

    Raises:
        subprocess.CalledProcessError: The base cannot be resolved or Git fails.
    """
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    base = os.environ.get("CHANGELOG_BASE", "origin/main")
    if os.environ.get("CHANGELOG_PUSH") == "true":
        subprocess.run(["git", "merge-base", "--is-ancestor", base, "HEAD"], check=True)
    output = subprocess.run(
        ["git", "diff", "--no-renames", "--name-status", "-z", f"{base}...HEAD"],
        capture_output=True,
        text=True,
        errors="surrogateescape",
        check=True,
    ).stdout
    fields = output.removesuffix("\0").split("\0") if output else []
    changes = list(zip(fields[::2], fields[1::2], strict=True))
    if not any(path.startswith(("src/", "tests/")) for _, path in changes):
        LOGGER.info(f"Checks SKIPPED: no source or test changes against {base}.")
        return 0
    with (Path(__file__).resolve().parents[1] / "pyproject.toml").open("rb") as config:
        types = {item["directory"] for item in tomllib.load(config)["tool"]["towncrier"]["type"]}
    if release_cut_only(base, changes, types):
        LOGGER.info("Checks SKIPPED: release cut changes only the package version.")
        return 0
    for status, path in changes:
        if status == "A" and is_fragment(path, types):
            return subprocess.run(
                ["uv", "run", "towncrier", "build", "--draft", "--version", "0.0.0"],
                check=False,
            ).returncode
    LOGGER.error("Source or test changes require an added changelog fragment.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
