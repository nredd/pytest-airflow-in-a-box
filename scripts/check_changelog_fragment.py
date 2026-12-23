"""Require a changelog fragment when the branch changes source or tests.

References:
    https://towncrier.readthedocs.io/en/latest/cli.html#towncrier-check
"""

from __future__ import annotations

import logging
import os
import re
import subprocess

LOGGER = logging.getLogger(__name__)
INIT_FILE = "src/pytest_airflow_in_a_box/__init__.py"
VERSION = re.compile(r'^__version__ = "\d+\.\d+\.\d+"$', re.MULTILINE)


def release_cut_only(base: str, changed: list[str]) -> bool:
    """Recognize the version and changelog changes made by the release cutter.

    Parameters:
        base: str containing the push's previous commit.
        changed: list[str] of paths changed by the push.

    Returns:
        bool True when only release-cut files changed and the source diff is version-only.

    Raises:
        subprocess.CalledProcessError: A version file cannot be read from Git.
    """
    allowed = {INIT_FILE, "pyproject.toml", "uv.lock", "CHANGELOG.md"}
    if INIT_FILE not in changed or any(
        path not in allowed and not path.startswith("changelog.d/") for path in changed
    ):
        return False
    versions = []
    for revision in (base, "HEAD"):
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
    """Compare the branch with its base and delegate relevant changes to towncrier.

    Returns:
        int process exit status, zero when the check is skipped or passes.

    Raises:
        subprocess.CalledProcessError: The base cannot be resolved or Git fails.
    """
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    base = os.environ.get("CHANGELOG_BASE", "origin/main")
    if os.environ.get("CHANGELOG_PUSH") == "true":
        subprocess.run(["git", "merge-base", "--is-ancestor", base, "HEAD"], check=True)
    changed = subprocess.run(
        ["git", "diff", "--name-only", f"{base}...HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    if not any(path.startswith(("src/", "tests/")) for path in changed):
        LOGGER.info(f"Checks SKIPPED: no source or test changes against {base}.")
        return 0
    if os.environ.get("CHANGELOG_PUSH") == "true" and release_cut_only(base, changed):
        LOGGER.info("Checks SKIPPED: release cut changes only the package version.")
        return 0
    return subprocess.run(["uv", "run", "towncrier", "check", "--compare-with", base]).returncode


if __name__ == "__main__":
    raise SystemExit(main())
