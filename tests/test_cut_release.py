"""Test the guard paths of `scripts/cut_release.py`.

Drives the real script with stubbed `uv` and `git` executables, mirroring
`tests/test_release.py`'s approach for the `release` make target -- nothing here touches a
real repository, remote, or PyPI.

References:
    https://docs.astral.sh/uv/reference/cli/#uv-version
"""

from __future__ import annotations

import os
import shlex
import shutil
import stat
import subprocess
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).parents[1]
SCRIPT_PATH = REPO_ROOT / "scripts" / "cut_release.py"
INIT_RELATIVE_PATH = Path("src") / "painbox" / "__init__.py"
CURRENT_VERSION = "1.0.0"
TARGET_VERSION = "1.1.0"


@dataclass(frozen=True)
class ReleaseSandbox:
    """Hold the staged project and its stub environment.

    Attributes:
        project: pathlib.Path containing the working directory the script runs in.
        bin_dir: pathlib.Path containing the stub `uv` and `git` executables.
        version_state_path: pathlib.Path holding the stub `uv`'s current version.
        commit_log_path: pathlib.Path recording each stub `git commit` message.
        tag_log_path: pathlib.Path recording each stub `git tag` invocation.
        push_log_path: pathlib.Path recording each stub `git push` invocation.
    """

    project: Path
    bin_dir: Path
    version_state_path: Path
    commit_log_path: Path
    tag_log_path: Path
    push_log_path: Path


def _write_stub(path: Path, body: str) -> None:
    """Write an executable POSIX shell stub.

    Parameters:
        path: pathlib.Path containing the stub to create.
        body: str containing the shell body placed after the shebang.
    """
    path.write_text(f"#!/bin/sh\n{textwrap.dedent(body).strip()}\n", encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _make_sandbox(
    tmp_path: Path,
    *,
    branch: str = "redd/release-1.1.0",
    git_status: str = "",
    tag_exit_code: int = 1,
    current_version: str = CURRENT_VERSION,
    init_version: str = CURRENT_VERSION,
    pending_fragment: bool = False,
) -> ReleaseSandbox:
    """Stage the real `cut_release.py` against stubbed `uv` and `git` executables.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
        branch: str the stub `git branch --show-current` reports.
        git_status: str the stub `git status --porcelain` reports.
        tag_exit_code: int exit status of `git rev-parse --verify refs/tags/...`
            (0 means the tag already exists).
        current_version: str the stub `uv version --short` initially reports.
        init_version: str written into the sandbox's `__init__.py`.
        pending_fragment: bool indicating whether to stage `changelog.d/1.fixed.md`.

    Returns:
        ReleaseSandbox describing the staged project and its stub directory.
    """
    project = tmp_path / "project"
    init_path = project / INIT_RELATIVE_PATH
    init_path.parent.mkdir(parents=True)
    init_path.write_text(f'__version__ = "{init_version}"\n', encoding="utf-8")
    changelog_dir = project / "changelog.d"
    changelog_dir.mkdir()
    (changelog_dir / "README.md").write_text("# Changelog fragments\n", encoding="utf-8")
    if pending_fragment:
        (changelog_dir / "1.fixed.md").write_text("Fix release flow.\n", encoding="utf-8")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    version_state_path = tmp_path / "uv-version-state"
    version_state_path.write_text(current_version, encoding="utf-8")
    commit_log_path = tmp_path / "commit-log"
    commit_log_path.write_text("", encoding="utf-8")
    tag_log_path = tmp_path / "tag-log"
    tag_log_path.write_text("", encoding="utf-8")
    push_log_path = tmp_path / "push-log"
    push_log_path.write_text("", encoding="utf-8")

    _write_stub(
        bin_dir / "uv",
        f"""
        case "$1" in
        version)
            if [ "$2" = "--short" ]; then
                cat {shlex.quote(str(version_state_path))}
            else
                printf '%s' "$2" > {shlex.quote(str(version_state_path))}
            fi
            ;;
        run)
            [ "$2" = "towncrier" ] || {{ printf 'unexpected uv run: %s\\n' "$*" >&2; exit 64; }}
            exit 0
            ;;
        *) printf 'unexpected uv: %s\\n' "$*" >&2; exit 64 ;;
        esac
        """,
    )
    _write_stub(
        bin_dir / "git",
        f"""
        case "$1" in
        branch) printf '%s\\n' {shlex.quote(branch)} ;;
        status) printf '%s' {shlex.quote(git_status)} ;;
        rev-parse) exit {tag_exit_code} ;;
        add) exit 0 ;;
        commit)
            shift
            printf '%s\\n' "$*" >> {shlex.quote(str(commit_log_path))}
            exit 0
            ;;
        tag)
            shift
            printf '%s\\n' "$*" >> {shlex.quote(str(tag_log_path))}
            exit 0
            ;;
        push)
            shift
            printf '%s\\n' "$*" >> {shlex.quote(str(push_log_path))}
            exit 0
            ;;
        *) printf 'unexpected git: %s\\n' "$*" >&2; exit 64 ;;
        esac
        """,
    )
    return ReleaseSandbox(
        project=project,
        bin_dir=bin_dir,
        version_state_path=version_state_path,
        commit_log_path=commit_log_path,
        tag_log_path=tag_log_path,
        push_log_path=push_log_path,
    )


def _run_cut_release(sandbox: ReleaseSandbox, *args: str) -> subprocess.CompletedProcess[str]:
    """Run the real `cut_release.py` inside the sandbox with the stubs ahead of real tools.

    Parameters:
        sandbox: ReleaseSandbox describing the staged project and stub directory.
        args: str arguments for the script, defaulting to the target version alone.

    Returns:
        subprocess.CompletedProcess[str] carrying the script's status and output.
    """
    env = os.environ | {"PATH": f"{sandbox.bin_dir}{os.pathsep}{os.environ['PATH']}"}
    return subprocess.run(
        [sys.executable, str(SCRIPT_PATH), *(args or (TARGET_VERSION,))],
        cwd=sandbox.project,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )


pytestmark = pytest.mark.skipif(shutil.which("sh") is None, reason="requires a POSIX shell")


@pytest.mark.parametrize(
    ("args", "init_version", "expected_status"),
    [
        pytest.param([], CURRENT_VERSION, 0, id="files-agree"),
        pytest.param([f"v{CURRENT_VERSION}"], CURRENT_VERSION, 0, id="tag-agrees"),
        pytest.param([], TARGET_VERSION, 1, id="files-disagree"),
        pytest.param([f"v{TARGET_VERSION}"], CURRENT_VERSION, 1, id="tag-disagrees"),
        pytest.param([""], CURRENT_VERSION, 1, id="empty-tag"),
    ],
)
def test_check_compares_versions_without_mutating(
    tmp_path: Path, args: list[str], init_version: str, expected_status: int
) -> None:
    """Report agreement through the exit status alone, touching nothing.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
        args: list[str] following `--check`.
        init_version: str written into the sandbox's `__init__.py`.
        expected_status: int exit status the script must return.
    """
    sandbox = _make_sandbox(tmp_path, init_version=init_version)

    result = _run_cut_release(sandbox, "--check", *args)

    assert result.returncode == expected_status
    assert ("version mismatch" in result.stderr) == bool(expected_status)
    assert result.stdout == ""
    assert sandbox.commit_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""


def test_rejects_a_malformed_version_before_touching_anything(tmp_path: Path) -> None:
    """Reject a non-semver argument without invoking git or uv at all.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
    """
    sandbox = _make_sandbox(tmp_path)

    result = _run_cut_release(sandbox, "not-a-version")

    assert result.returncode != 0
    assert "usage:" in result.stderr
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""


def test_rejects_a_trailing_newline_in_the_version(tmp_path: Path) -> None:
    """Reject a version argument with a trailing newline instead of matching it loosely.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
    """
    sandbox = _make_sandbox(tmp_path)

    result = _run_cut_release(sandbox, f"{TARGET_VERSION}\n")

    assert result.returncode != 0
    assert "usage:" in result.stderr


@pytest.mark.parametrize(
    ("branch", "expected_label"),
    [
        pytest.param("main", "'main'", id="main"),
        pytest.param("", "'(detached HEAD)'", id="detached-head"),
    ],
)
def test_main_or_detached_head_aborts_before_any_mutation(
    tmp_path: Path, branch: str, expected_label: str
) -> None:
    """Refuse to run from `main` or a detached HEAD.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
        branch: str branch name reported by the stub git.
        expected_label: str expected branch label in the error output.
    """
    sandbox = _make_sandbox(tmp_path, branch=branch)

    result = _run_cut_release(sandbox)

    assert result.returncode != 0
    assert "must run from a release branch" in result.stderr
    assert expected_label in result.stderr
    assert sandbox.commit_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""


def test_dirty_tree_aborts(tmp_path: Path) -> None:
    """Refuse to run against an unclean working tree.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
    """
    sandbox = _make_sandbox(tmp_path, git_status=" M some-file")

    result = _run_cut_release(sandbox)

    assert result.returncode != 0
    assert "working tree is not clean" in result.stderr
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""


def test_existing_tag_aborts(tmp_path: Path) -> None:
    """Refuse to re-cut a version whose tag already exists.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
    """
    sandbox = _make_sandbox(tmp_path, tag_exit_code=0)

    result = _run_cut_release(sandbox)

    assert result.returncode != 0
    assert "already exists" in result.stderr
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""


def test_non_newer_version_aborts(tmp_path: Path) -> None:
    """Refuse to cut a version that is not newer than the current one.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
    """
    sandbox = _make_sandbox(tmp_path, current_version="2.0.0", init_version="2.0.0")

    result = _run_cut_release(sandbox, "1.5.0")

    assert result.returncode != 0
    assert "is not newer than" in result.stderr
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""


def test_inconsistent_partial_state_raises(tmp_path: Path) -> None:
    """Fail loudly when the two version files disagree instead of guessing.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
    """
    sandbox = _make_sandbox(tmp_path, current_version=TARGET_VERSION, init_version=CURRENT_VERSION)

    result = _run_cut_release(sandbox)

    assert result.returncode != 0
    assert "inconsistent version state" in result.stderr
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""


@pytest.mark.parametrize(
    ("pending_fragment", "expected_commits"),
    [
        pytest.param(False, [], id="no-fragments"),
        pytest.param(
            True, [f"-m Update CHANGELOG.md for v{TARGET_VERSION}"], id="pending-fragment"
        ),
    ],
)
def test_idempotent_retry_skips_the_bump_without_tagging_or_pushing(
    tmp_path: Path, pending_fragment: bool, expected_commits: list[str]
) -> None:
    """Treat both files already reading the target version as a resumable retry.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
        pending_fragment: bool indicating whether a changelog fragment is pending.
        expected_commits: list[str] commit arguments expected from the retry.
    """
    sandbox = _make_sandbox(
        tmp_path,
        current_version=TARGET_VERSION,
        init_version=TARGET_VERSION,
        pending_fragment=pending_fragment,
    )

    result = _run_cut_release(sandbox)

    assert result.returncode == 0, result.stderr
    assert sandbox.commit_log_path.read_text(encoding="utf-8").splitlines() == expected_commits
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""


def test_successful_run_bumps_and_commits_without_tagging_or_pushing(tmp_path: Path) -> None:
    """Bump the version and commit on the release branch without tagging or pushing.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
    """
    sandbox = _make_sandbox(tmp_path)

    result = _run_cut_release(sandbox)

    assert result.returncode == 0, result.stderr
    assert sandbox.version_state_path.read_text(encoding="utf-8") == TARGET_VERSION
    commits = sandbox.commit_log_path.read_text(encoding="utf-8").splitlines()
    assert commits == [f"-m Bump version to {TARGET_VERSION}"]
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""
    assert "make release" in result.stderr


def test_successful_run_with_pending_fragment_builds_changelog(tmp_path: Path) -> None:
    """Run towncrier and commit the changelog update when a fragment is pending.

    Parameters:
        tmp_path: pathlib.Path containing the sandbox root.
    """
    sandbox = _make_sandbox(tmp_path, pending_fragment=True)

    result = _run_cut_release(sandbox)

    assert result.returncode == 0, result.stderr
    assert sandbox.version_state_path.read_text(encoding="utf-8") == TARGET_VERSION
    commits = sandbox.commit_log_path.read_text(encoding="utf-8").splitlines()
    assert commits == [
        f"-m Bump version to {TARGET_VERSION}",
        f"-m Update CHANGELOG.md for v{TARGET_VERSION}",
    ]
    assert sandbox.tag_log_path.read_text(encoding="utf-8") == ""
    assert sandbox.push_log_path.read_text(encoding="utf-8") == ""
