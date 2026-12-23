"""Exercise the changelog gate against real branch histories."""

from __future__ import annotations

import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parents[1] / "scripts" / "check_changelog_fragment.py"


def _git(repo: Path, *args: str, env: dict[str, str] | None = None) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, env=env, capture_output=True, text=True, check=True
    ).stdout.strip()


@pytest.mark.parametrize(
    ("changed_path", "author", "subject", "expected"),
    [
        ("src/example.py", "dependabot[bot]", "Update dependency", 1),
        ("tests/test_example.py", "Test", "Bump version to 1.2.3", 1),
        ("requirements.txt", "Test", "Update dependencies", 0),
    ],
)
def test_compares_entire_branch_instead_of_head_identity(
    tmp_path: Path, changed_path: str, author: str, subject: str, expected: int
) -> None:
    """Use the full base diff, regardless of the final commit's author or subject."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    (repo / "base").write_text("base", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "base")
    base = _git(repo, "rev-parse", "HEAD")
    changed = repo / changed_path
    changed.parent.mkdir(parents=True, exist_ok=True)
    changed.write_text("change", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "change")
    (repo / "last").write_text("last", encoding="utf-8")
    _git(repo, "add", ".")
    env = os.environ | {"GIT_AUTHOR_NAME": author}
    _git(repo, "commit", "-qm", subject, env=env)
    stub = tmp_path / "uv"
    stub.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    stub.chmod(stub.stat().st_mode | stat.S_IXUSR)
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=repo,
        env=env | {"PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}", "CHANGELOG_BASE": base},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected


def test_missing_base_fails_closed(tmp_path: Path) -> None:
    """Do not silently exempt a branch whose base cannot be resolved."""
    _git(tmp_path, "init", "-q")
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=tmp_path,
        env=os.environ | {"CHANGELOG_BASE": "missing"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
