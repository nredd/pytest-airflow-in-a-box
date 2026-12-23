"""Require a changelog fragment when the branch changes source or tests.

References:
    https://towncrier.readthedocs.io/en/latest/cli.html#towncrier-check
"""

from __future__ import annotations

import logging
import os
import subprocess

LOGGER = logging.getLogger(__name__)


def main() -> int:
    """Compare the branch with its base and delegate relevant changes to towncrier.

    Returns:
        int process exit status, zero when the check is skipped or passes.
    """
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    base = os.environ.get("CHANGELOG_BASE", "origin/main")
    changed = subprocess.run(
        ["git", "diff", "--name-only", f"{base}...HEAD", "--", "src/", "tests/"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    if not changed:
        LOGGER.info("Checks SKIPPED: no source or test changes against %s.", base)
        return 0
    return subprocess.run(["uv", "run", "towncrier", "check", "--compare-with", base]).returncode


if __name__ == "__main__":
    raise SystemExit(main())
