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
    """Run Git in the test repository.

    Parameters:
        repo: Path containing the repository.
        args: str Git arguments.
        env: dict[str, str] | None with environment overrides.

    Returns:
        str containing stripped standard output.

    Raises:
        subprocess.CalledProcessError: Git exits unsuccessfully.
    """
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
    """Use the full base diff, regardless of the final commit's author or subject.

    Parameters:
        tmp_path: Path for the temporary repository.
        changed_path: str path changed before the final commit.
        author: str author of the final commit.
        subject: str subject of the final commit.
        expected: int expected exit status.
    """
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
    """Do not silently exempt a branch whose base cannot be resolved.

    Parameters:
        tmp_path: Path for the temporary repository.
    """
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


@pytest.mark.parametrize(("extra_source", "expected"), [(False, 0), (True, 1)])
def test_release_cut_push(tmp_path: Path, extra_source: bool, expected: int) -> None:
    """Exempt the release cutter's version-only source diff, not mixed changes.

    Parameters:
        tmp_path: Path for the temporary repository.
        extra_source: bool indicating whether to add another source change.
        expected: int expected exit status.
    """
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    init = repo / "src/pytest_airflow_in_a_box/__init__.py"
    init.parent.mkdir(parents=True)
    init.write_text('__version__ = "1.0.0"\n', encoding="utf-8")
    fragments = repo / "changelog.d"
    fragments.mkdir()
    (fragments / "1.fixed.md").write_text("Fix.\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "base")
    base = _git(repo, "rev-parse", "HEAD")
    init.write_text('__version__ = "1.1.0"\n', encoding="utf-8")
    (repo / "pyproject.toml").write_text('version = "1.1.0"\n', encoding="utf-8")
    (repo / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    if extra_source:
        (init.parent / "extra.py").write_text("changed = True\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "Bump version to 1.1.0")
    (fragments / "1.fixed.md").unlink()
    (repo / "CHANGELOG.md").write_text("Fix.\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "Update CHANGELOG.md for v1.1.0")
    stub = tmp_path / "uv"
    stub.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    stub.chmod(stub.stat().st_mode | stat.S_IXUSR)
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=repo,
        env=os.environ
        | {
            "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
            "CHANGELOG_BASE": base,
            "CHANGELOG_PUSH": "true",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected


@pytest.mark.parametrize("base", ["", "0" * 40, "missing"])
def test_push_unavailable_base_fails_closed(tmp_path: Path, base: str) -> None:
    """Fail when GitHub provides no usable prior push commit.

    Parameters:
        tmp_path: Path for the temporary repository.
        base: str unavailable prior commit.
    """
    _git(tmp_path, "init", "-q")
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=tmp_path,
        env=os.environ | {"CHANGELOG_BASE": base, "CHANGELOG_PUSH": "true"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
