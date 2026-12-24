"""Exercise the changelog gate against real branch histories."""

from __future__ import annotations

import os
import shlex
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
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=repo,
        env=env | {"CHANGELOG_BASE": base},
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


@pytest.mark.parametrize("changelog_push", ["false", "true"])
@pytest.mark.parametrize(("extra_source", "expected"), [(False, 0), (True, 1)])
def test_release_cut_exempts_version_only_diff(
    tmp_path: Path, changelog_push: str, extra_source: bool, expected: int
) -> None:
    """Exempt the release cutter's version-only source diff on PRs and pushes.

    Parameters:
        tmp_path: Path for the temporary repository.
        changelog_push: str value for `CHANGELOG_PUSH` ("false" for PR, "true" for push).
        extra_source: bool indicating whether to add another source change.
        expected: int expected exit status.
    """
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    init = repo / "src/painbox/__init__.py"
    init.parent.mkdir(parents=True)
    init.write_text('__version__ = "1.0.0"\n', encoding="utf-8")
    (repo / "pyproject.toml").write_text('version = "1.0.0"\n', encoding="utf-8")
    (repo / "uv.lock").write_text('version = "1.0.0"\n', encoding="utf-8")
    (repo / "CHANGELOG.md").write_text("Old.\n", encoding="utf-8")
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
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=repo,
        env=os.environ | {"CHANGELOG_BASE": base, "CHANGELOG_PUSH": changelog_push},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected


@pytest.mark.parametrize(("extra_source", "expected"), [(False, 0), (True, 1)])
def test_release_cut_uses_merge_base_when_base_diverges(
    tmp_path: Path, extra_source: bool, expected: int
) -> None:
    """Compare release-cut version files against the merge-base when base advances.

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
    init = repo / "src/painbox/__init__.py"
    init.parent.mkdir(parents=True)
    init.write_text('__version__ = "1.0.0"\n', encoding="utf-8")
    (repo / "pyproject.toml").write_text('version = "1.0.0"\n', encoding="utf-8")
    (repo / "uv.lock").write_text('version = "1.0.0"\n', encoding="utf-8")
    (repo / "CHANGELOG.md").write_text("Old.\n", encoding="utf-8")
    fragments = repo / "changelog.d"
    fragments.mkdir()
    (fragments / "1.fixed.md").write_text("Fix.\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "M1")
    m1 = _git(repo, "rev-parse", "HEAD")

    init.write_text('__version__ = "1.0.0"\nEXTRA = "main"\n', encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "M2")
    m2 = _git(repo, "rev-parse", "HEAD")

    _git(repo, "checkout", "-qb", "release/1.1.0", m1)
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

    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=repo,
        env=os.environ | {"CHANGELOG_BASE": m2, "CHANGELOG_PUSH": "false"},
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
    _git(tmp_path, "config", "user.email", "test@example.com")
    _git(tmp_path, "config", "user.name", "Test")
    (tmp_path / "file").write_text("base", encoding="utf-8")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-qm", "base")
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=tmp_path,
        env=os.environ | {"CHANGELOG_BASE": base, "CHANGELOG_PUSH": "true"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0


@pytest.mark.parametrize(
    ("scenario", "expected"),
    [
        ("rename", 1),
        ("unicode", 1),
        ("changelog", 1),
        ("invalid", 1),
        ("modified", 1),
        ("duplicate", 1),
        *[
            (kind, 0)
            for kind in ("added", "changed", "deprecated", "removed", "fixed", "security")
        ],
    ],
)
def test_fragment_gate_real_diff(tmp_path: Path, scenario: str, expected: int) -> None:
    """Inspect actual NUL-delimited Git changes and only accept added valid fragments.

    Parameters:
        tmp_path: Path for the temporary repository.
        scenario: str identifying the change to exercise.
        expected: int expected exit status.
    """
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "config", "user.email", "test@example.com")
    _git(tmp_path, "config", "user.name", "Test")
    source = tmp_path / "src/file.py"
    source.parent.mkdir()
    source.write_text("original\n", encoding="utf-8")
    fragments = tmp_path / "changelog.d"
    fragments.mkdir()
    (fragments / "old.fixed.md").write_text("old\n", encoding="utf-8")
    (tmp_path / "CHANGELOG.md").write_text("old\n", encoding="utf-8")
    types = ("added", "changed", "deprecated", "removed", "fixed", "security")
    config = (
        '[project]\nname = "demo"\nversion = "1.0.0"\n'
        '[tool.towncrier]\npackage = "demo"\nfilename = "CHANGELOG.md"\n'
        'directory = "changelog.d"\n'
    )
    for kind in types:
        config += f'[[tool.towncrier.type]]\ndirectory = "{kind}"\nname = "{kind}"\n'
    (tmp_path / "pyproject.toml").write_text(config, encoding="utf-8")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-qm", "base")
    base = _git(tmp_path, "rev-parse", "HEAD")
    if scenario == "rename":
        source.rename(tmp_path / "file.py")
    elif scenario == "unicode":
        (source.parent / "é.py").write_text("change\n", encoding="utf-8")
    else:
        source.write_text("changed\n", encoding="utf-8")
        if scenario == "changelog":
            (tmp_path / "CHANGELOG.md").write_text("changed\n", encoding="utf-8")
        elif scenario == "modified":
            (fragments / "old.fixed.md").write_text("changed\n", encoding="utf-8")
        else:
            kind = "fixed" if scenario == "duplicate" else scenario
            (fragments / f"123.{kind}.md").write_text("change\n", encoding="utf-8")
            if scenario == "duplicate":
                (fragments / "123.fixed.md.bak").write_text("duplicate\n", encoding="utf-8")
    _git(tmp_path, "add", "-A")
    _git(tmp_path, "commit", "-qm", "change")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    uv = bin_dir / "uv"
    towncrier = shlex.quote(str(Path(sys.executable).parent / "towncrier"))
    uv.write_text(f'#!/bin/sh\nshift 2\nexec {towncrier} "$@"\n', encoding="utf-8")
    uv.chmod(0o755)
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=tmp_path,
        env=os.environ
        | {
            "CHANGELOG_BASE": base,
            "CHANGELOG_PUSH": "false",
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected
    if scenario == "duplicate":
        assert "multiple files for 123.fixed" in result.stderr
