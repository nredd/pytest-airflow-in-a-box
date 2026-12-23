"""Test the Dag bag fan-out child script's own error handling directly.

Its success path is exercised end to end (as a real subprocess) by
`tests/test_dag_bag_fanout.py`; these tests cover the two failure branches that never
reach that far: missing environment configuration, and an exception raised while
building the shard's payload.
"""

from __future__ import annotations

import contextlib
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from pytest_airflow_in_a_box import parallel_dagbag_child
from pytest_airflow_in_a_box.parallel_dagbag import (
    SHARD_OUTPUT_PATH_ENVIRONMENT_VARIABLE,
    SHARD_SPEC_PATH_ENVIRONMENT_VARIABLE,
)


def test_main_scopes_timeout_to_parse(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Restore the original import timeout before encoding the shard.

    Parameters:
        tmp_path: pathlib.Path holding the shard input and output files.
        monkeypatch: pytest.MonkeyPatch replacing the child parse boundaries.
    """
    name = "AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"
    monkeypatch.setenv(name, "123")
    spec_path = tmp_path / "spec.json"
    spec_path.write_text("{}", encoding="utf-8")
    output_path = tmp_path / "output.json"
    monkeypatch.setenv(SHARD_SPEC_PATH_ENVIRONMENT_VARIABLE, str(spec_path))
    monkeypatch.setenv(SHARD_OUTPUT_PATH_ENVIRONMENT_VARIABLE, str(output_path))
    spec = SimpleNamespace(
        sys_path=(),
        dagbag_import_timeout=42.0,
        needs_comms=False,
        dag_folder=str(tmp_path),
        file_paths=(),
    )
    monkeypatch.setattr(parallel_dagbag_child, "shard_from_payload", lambda _payload: spec)
    monkeypatch.setattr(
        parallel_dagbag_child,
        "_state_from_environment",
        lambda **_kwargs: SimpleNamespace(root=tmp_path),
    )
    monkeypatch.setattr(
        parallel_dagbag_child, "record_secrets_lookups", lambda _folder: contextlib.nullcontext([])
    )

    def parse(*_args: object, **_kwargs: object) -> tuple[object, list[object]]:
        """Check the timeout observed during the actual parse boundary.

        Parameters:
            _args: tuple[object, ...] containing positional parse arguments.
            _kwargs: dict[str, object] containing keyword parse arguments.

        Returns:
            tuple[object, list[object]] containing an empty Dag bag and stats.
        """
        assert os.environ[name] == "42.0"
        return SimpleNamespace(dags={}, import_errors={}), []

    def encode(*_args: object) -> dict[str, object]:
        """Check the timeout observed during encoding.

        Parameters:
            _args: tuple[object, ...] containing shard data.

        Returns:
            dict[str, object] containing an empty output payload.
        """
        assert os.environ[name] == "123"
        return {}

    monkeypatch.setattr(parallel_dagbag_child, "build_partial_dag_bag", parse)
    monkeypatch.setattr(parallel_dagbag_child, "encode_shard", encode)
    assert parallel_dagbag_child.main() == parallel_dagbag_child._EXIT_OK
    assert os.environ[name] == "123"


def test_main_fails_without_required_environment_variables(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exit with failure and name the missing variables on stderr.

    Written directly to `sys.stderr`, not logged: `_log_tail` in `parallel_dagbag.py`
    reads exactly this process's redirected stdout/stderr as its one diagnostic channel
    on failure, and this runs before any Airflow import could configure logging.
    """

    monkeypatch.delenv(SHARD_SPEC_PATH_ENVIRONMENT_VARIABLE, raising=False)
    monkeypatch.delenv(SHARD_OUTPUT_PATH_ENVIRONMENT_VARIABLE, raising=False)

    assert parallel_dagbag_child.main() == parallel_dagbag_child._EXIT_FAILURE
    assert SHARD_SPEC_PATH_ENVIRONMENT_VARIABLE in capsys.readouterr().err


def test_main_fails_when_shard_processing_raises(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exit with failure and write the exception to stderr when building the payload raises."""

    output_path = tmp_path / "output.json"
    spec_path = tmp_path / "spec.json"
    spec_path.write_text("not valid json", encoding="utf-8")
    monkeypatch.setenv(SHARD_SPEC_PATH_ENVIRONMENT_VARIABLE, str(spec_path))
    monkeypatch.setenv(SHARD_OUTPUT_PATH_ENVIRONMENT_VARIABLE, str(output_path))

    assert parallel_dagbag_child.main() == parallel_dagbag_child._EXIT_FAILURE
    assert not output_path.exists()
    assert "Dag bag fan-out shard failed" in capsys.readouterr().err
