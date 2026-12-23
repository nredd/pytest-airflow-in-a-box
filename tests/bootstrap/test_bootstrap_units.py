"""Unit tests for bootstrap validation and error paths."""

from __future__ import annotations

import base64
import json
import os
import shutil
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from pytest_airflow_in_a_box import bootstrap
from pytest_airflow_in_a_box.airflow_cfg import sqlite_url
from pytest_airflow_in_a_box.bootstrap import (
    STATE_ENVIRONMENT_VARIABLE,
    STATE_KEY,
    WORKER_INPUT_KEY,
    BootstrapState,
    configure_node,
    get_bootstrap_state,
    validate_configure,
)


def _artifact_state(root: Path, *, owner_pid: int = 1234) -> BootstrapState:
    """Create a state whose artifacts genuinely exist below one root.

    Every optional field defaults to unset (`""`); tests exercising a populated value
    use `dataclasses.replace` on the returned state, matching the existing convention
    for `family` elsewhere in this module.

    Parameters:
        root: pathlib.Path receiving the run artifact layout.
        owner_pid: int identifying the pretend controller process.

    Returns:
        BootstrapState whose file-existence validation passes.
    """

    (root / "dags").mkdir(parents=True)
    (root / "logs").mkdir()
    (root / "plugins").mkdir()
    (root / "config").mkdir()
    (root / "simple_auth_manager_passwords.json").write_text("{}\n", encoding="utf-8")
    (root / "airflow.cfg").write_text("", encoding="utf-8")
    (root / "config" / "airflow_local_settings.py").write_text("", encoding="utf-8")
    return BootstrapState(
        version=bootstrap.STATE_VERSION,
        owner_pid=owner_pid,
        root=root,
        dags_folder=root / "dags",
        logs_folder=root / "logs",
        database_path=root / "airflow.db",
        password_file=root / "simple_auth_manager_passwords.json",
        config_path=root / "airflow.cfg",
        plugins_folder=root / "plugins",
        jwt_secret="secret",
        fernet_key="fernet",
        storage_reason="explicit",
        network_storage=False,
        sql_alchemy_conn=sqlite_url(root / "airflow.db"),
        db_backend="sqlite",
        family="apache-airflow-core",
        executor="",
        xcom_backend="",
        secrets_backend="",
        secrets_backend_kwargs="",
    )


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        ({"key": 7}, "`key` must be a non-empty string"),
        ({"key": ""}, "`key` must be a non-empty string"),
        ({}, "`key` must be a non-empty string"),
    ],
)
def test_require_string_rejects_bad_values(payload: dict[str, object], match: str) -> None:
    """Reject absent, empty, and non-string fields."""

    with pytest.raises(ValueError, match=match):
        bootstrap._require_string(payload, "key")


@pytest.mark.parametrize("payload", [{"key": "7"}, {"key": True}, {}])
def test_require_int_rejects_bad_values(payload: dict[str, object]) -> None:
    """Reject absent, boolean, and non-integer fields."""

    with pytest.raises(ValueError, match="`key` must be an integer"):
        bootstrap._require_int(payload, "key")


@pytest.mark.parametrize("payload", [{"key": 1}, {"key": "true"}, {}])
def test_require_bool_rejects_bad_values(payload: dict[str, object]) -> None:
    """Reject absent and non-boolean fields."""

    with pytest.raises(ValueError, match="`key` must be a boolean"):
        bootstrap._require_bool(payload, "key")


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"key": "configured"}, "configured"),
        ({"key": ""}, ""),
        ({}, ""),
    ],
)
def test_optional_string_accepts_valid_empty_and_absent(
    payload: dict[str, object], expected: str
) -> None:
    """Return the configured value, the empty string, or the unset default."""

    assert bootstrap._optional_string(payload, "key") == expected


def test_optional_string_rejects_non_string_values() -> None:
    """Reject a present field that is not a string."""

    with pytest.raises(ValueError, match="`key` must be a string"):
        bootstrap._optional_string({"key": 7}, "key")


@pytest.mark.parametrize(
    ("mutate", "match"),
    [
        (lambda _payload: "not a dict", "must be a JSON object with string keys"),
        (lambda payload: {**payload, 7: "x"}, "must be a JSON object with string keys"),
        (
            lambda payload: {k: v for k, v in payload.items() if k != "root"},
            "missing or unexpected",
        ),
        (lambda payload: {**payload, "extra": 1}, "missing or unexpected"),
        (lambda payload: {**payload, "version": 99}, "Unsupported bootstrap state version"),
        (
            lambda payload: {**payload, "family": "apache-hadoop"},
            "`family` must be a supported family",
        ),
        (
            lambda payload: {**payload, "dags_folder": "relative/dags"},
            "paths must be absolute",
        ),
        (
            lambda payload: {**payload, "dags_folder": str(Path(payload["root"]).parent / "dags")},
            "direct children of the run root",
        ),
        (
            lambda payload: {**payload, "executor": 7},
            "`executor` must be a string",
        ),
    ],
)
def test_state_from_payload_rejects_malformed_payloads(
    tmp_path: Path,
    mutate: Any,
    match: str,
) -> None:
    """Reject structurally invalid payload shapes with named reasons."""

    payload = _artifact_state(tmp_path / "run").to_payload()

    with pytest.raises(ValueError, match=match):
        bootstrap._state_from_payload(mutate(dict(payload)), validate_files=False)


def test_v2_environment_swaps_the_auth_surface(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Env-pin the webserver secret and executor and no 3.x auth keys on the 2.x family.

    The executor pin is load-bearing: 2.x's `unit_test_mode` overlays `unit_tests.cfg`
    (`executor = LocalExecutor`), which the `ready_to_reschedule` dependency rejects
    against SQLite, and only environment variables outrank that overlay.

    Parameters:
        tmp_path: pathlib.Path providing isolated run roots.
        monkeypatch: pytest.MonkeyPatch isolating the ambient executor variable.
    """

    monkeypatch.delenv("AIRFLOW__CORE__EXECUTOR", raising=False)
    state = replace(_artifact_state(tmp_path / "run"), family=bootstrap.AirflowFamily.V2.value)

    variables = bootstrap._environment(state)

    assert variables["AIRFLOW__WEBSERVER__SECRET_KEY"] == state.jwt_secret
    assert variables["AIRFLOW__CORE__EXECUTOR"] == "SequentialExecutor"
    assert "AIRFLOW__CORE__AUTH_MANAGER" not in variables
    assert "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS" not in variables
    assert "AIRFLOW__API_AUTH__JWT_SECRET" not in variables
    v3_variables = bootstrap._environment(_artifact_state(tmp_path / "run3"))
    assert "AIRFLOW__WEBSERVER__SECRET_KEY" not in v3_variables
    assert "AIRFLOW__CORE__EXECUTOR" not in v3_variables
    assert "AIRFLOW__CORE__AUTH_MANAGER" in v3_variables


def test_v2_environment_defers_to_an_ambient_executor_choice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leave a deliberate ambient `AIRFLOW__CORE__EXECUTOR` in charge on 2.x.

    A consumer running the 2.x tier against Postgres may legitimately want
    `LocalExecutor`; the pin is a safe default, not a mandate, and `--airflow-doctor`
    flags an incompatible choice instead of the plugin silently overriding it.

    Parameters:
        tmp_path: pathlib.Path providing an isolated run root.
        monkeypatch: pytest.MonkeyPatch setting the ambient executor variable.
    """

    monkeypatch.setenv("AIRFLOW__CORE__EXECUTOR", "LocalExecutor")
    state = replace(_artifact_state(tmp_path / "run"), family=bootstrap.AirflowFamily.V2.value)

    variables = bootstrap._environment(state)

    assert "AIRFLOW__CORE__EXECUTOR" not in variables


def test_install_environment_owns_the_other_family_surface(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Evict ambient variables of the family this run does not use.

    `_install_environment` mutates `os.environ` directly, and this suite runs inside
    the plugin's own bootstrapped session, so the complete owned surface is snapshotted
    and restored manually -- monkeypatch only tracks names it set itself.
    """

    owned = (*bootstrap._environment_names(), bootstrap.STATE_ENVIRONMENT_VARIABLE)
    original = {name: os.environ.get(name) for name in owned}
    monkeypatch.setenv("AIRFLOW__CORE__AUTH_MANAGER", "ambient.AuthManager")
    monkeypatch.setenv("AIRFLOW__API_AUTH__JWT_SECRET", "ambient-secret")
    monkeypatch.setenv("AIRFLOW__CORE__EXECUTOR", "ambient.Executor")
    state = replace(_artifact_state(tmp_path / "run"), family=bootstrap.AirflowFamily.V2.value)

    try:
        bootstrap._install_environment(state)

        assert "AIRFLOW__CORE__AUTH_MANAGER" not in os.environ
        assert "AIRFLOW__API_AUTH__JWT_SECRET" not in os.environ
        # The ambient executor is deliberate consumer configuration, not owned surface.
        assert os.environ["AIRFLOW__CORE__EXECUTOR"] == "ambient.Executor"
        assert os.environ["AIRFLOW__WEBSERVER__SECRET_KEY"] == state.jwt_secret
    finally:
        for name, value in original.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def test_state_from_environment_requires_the_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse to run a worker that inherited no bootstrap state."""

    monkeypatch.delenv(STATE_ENVIRONMENT_VARIABLE, raising=False)

    with pytest.raises(pytest.UsageError, match="did not inherit bootstrap state"):
        bootstrap._state_from_environment("local xdist worker")


def test_argument_value_requires_a_following_value() -> None:
    """Reject a trailing option with no value argument."""

    with pytest.raises(pytest.UsageError, match="`--airflow-home` requires a value"):
        bootstrap._argument_value(["--airflow-home"], "--airflow-home")


def test_allow_network_rejects_non_boolean_ini() -> None:
    """Reject a malformed `allow_network_airflow_home` ini value."""

    config: Any = SimpleNamespace(getini=lambda _name: "yes")

    with pytest.raises(pytest.UsageError, match="must be a boolean"):
        bootstrap._allow_network(config, [])


def test_owner_state_wraps_storage_selection_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wrap storage-selection failures in one actionable usage error."""

    def explode(**_kwargs: Any) -> Any:
        raise ValueError("no storage for you")

    monkeypatch.setattr(bootstrap, "locate_storage", explode)
    ini_values = {
        "airflow_home": "",
        "allow_network_airflow_home": False,
        "airflow_db_backend": "sqlite",
        "airflow_local_settings": "",
        "airflow_plugins_folder": "",
        "airflow_executor": "",
        "airflow_xcom_backend": "",
        "airflow_secrets_backend": "",
        "airflow_secrets_backend_kwargs": "",
    }
    config: Any = SimpleNamespace(
        getini=lambda name: ini_values[name], add_cleanup=lambda _callback: None
    )

    with pytest.raises(pytest.UsageError, match="Could not create isolated Airflow storage"):
        bootstrap._owner_state(config, [])


def test_owner_state_cleans_up_after_provisioning_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Remove the partial run directory and restore environment on failure."""

    base = tmp_path / "base"
    base.mkdir()
    cleanups: list[Any] = []

    def fail_write(*_args: Any, **_kwargs: Any) -> None:
        raise ValueError("config write failed")

    monkeypatch.setattr(bootstrap, "write_airflow_config", fail_write)
    monkeypatch.setenv("AIRFLOW_HOME", "pre-existing-value")
    config: Any = SimpleNamespace(
        getini=lambda name: {
            "airflow_home": str(base),
            "allow_network_airflow_home": False,
            "airflow_db_backend": "sqlite",
            "airflow_local_settings": "",
            "airflow_plugins_folder": "",
            "airflow_executor": "",
            "airflow_xcom_backend": "",
            "airflow_secrets_backend": "",
            "airflow_secrets_backend_kwargs": "",
        }[name],
        add_cleanup=cleanups.append,
    )

    with pytest.raises(pytest.UsageError, match="Could not provision isolated Airflow storage"):
        bootstrap._owner_state(config, [])

    assert list(base.iterdir()) == []
    assert os.environ["AIRFLOW_HOME"] == "pre-existing-value"
    assert len(cleanups) == 1
    cleanups[0]()


def test_owner_state_cleans_up_after_a_provisioner_usage_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Remove the partial run directory when the provisioner raises its own usage error.

    `PostgresProvisioner.start` reports an absent Docker daemon or a failed image pull as
    a `pytest.UsageError`, which subclasses neither `OSError` nor `ValueError`. Left
    uncaught it skipped cleanup entirely and leaked one fully provisioned run root per
    failed `--airflow-db-backend=postgres` attempt. The provisioner's own message must
    survive unwrapped, because it is the actionable one.

    Parameters:
        tmp_path: Path providing an explicit storage base.
        monkeypatch: pytest.MonkeyPatch replacing the provisioner selection seam.
    """

    base = tmp_path / "base"
    base.mkdir()
    cleanups: list[Any] = []

    class ExplodingProvisioner:
        """Fail the way the Postgres provisioner fails when Docker is unreachable."""

        def start(self, *, database_path: Path, database_name: str) -> str:
            """Raise the provisioner's own actionable usage error.

            Parameters:
                database_path: pathlib.Path selecting the SQLite file location.
                database_name: str naming a per-run server-side database.

            Returns:
                str containing the provisioned SQLAlchemy URL; never returned.

            Raises:
                pytest.UsageError: Always, standing in for an unreachable Docker daemon.
            """

            del database_path, database_name
            raise pytest.UsageError("Docker daemon is unreachable (fake probe)")

        def stop(self) -> None:
            """Release nothing; this provisioner never started anything."""

    monkeypatch.setattr(bootstrap, "select_provisioner", lambda _backend: ExplodingProvisioner())
    config: Any = SimpleNamespace(
        getini=lambda name: {
            "airflow_home": str(base),
            "allow_network_airflow_home": False,
            "airflow_db_backend": "sqlite",
            "airflow_local_settings": "",
            "airflow_plugins_folder": "",
            "airflow_executor": "",
            "airflow_xcom_backend": "",
            "airflow_secrets_backend": "",
            "airflow_secrets_backend_kwargs": "",
        }[name],
        add_cleanup=cleanups.append,
    )

    with pytest.raises(pytest.UsageError, match="Docker daemon is unreachable"):
        bootstrap._owner_state(config, [])

    assert list(base.iterdir()) == []
    assert len(cleanups) == 1


def _drift_config(policy: str = "error") -> Any:
    """Create a configuration double answering only the drift-policy ini option.

    Parameters:
        policy: str containing the `airflow_worker_env_drift` ini value.

    Returns:
        Any duck-typed as the `pytest.Config` slice `load_initial_state` reads.
    """

    return SimpleNamespace(getini=lambda _name: policy, stash=pytest.Stash())


def _inherit(
    state: BootstrapState,
    monkeypatch: pytest.MonkeyPatch,
    *,
    role_variable: str = bootstrap.XDIST_WORKER_ENVIRONMENT_VARIABLE,
    role_value: str = "gw0",
) -> None:
    """Install the environment a worker-shaped child inherits from its controller.

    Parameters:
        state: BootstrapState the pretend controller exported.
        monkeypatch: pytest.MonkeyPatch installing the inherited environment.
        role_variable: str naming the variable marking this process's role.
        role_value: str identifying this process within its role.
    """

    monkeypatch.delenv(bootstrap.XDIST_WORKER_ENVIRONMENT_VARIABLE, raising=False)
    monkeypatch.delenv(bootstrap.ISOLATED_WORKER_ENVIRONMENT_VARIABLE, raising=False)
    monkeypatch.setenv(role_variable, role_value)
    monkeypatch.setenv(
        STATE_ENVIRONMENT_VARIABLE,
        json.dumps(state.to_payload(), sort_keys=True, separators=(",", ":")),
    )
    for name, value in bootstrap._environment(state).items():
        monkeypatch.setenv(name, value)
    # The early-import guard fires first in-process; the worker path under test
    # begins after it.
    monkeypatch.delitem(sys.modules, "airflow", raising=False)


def test_worker_environment_mismatch_fails_loudly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Name every mismatched variable when the worker environment disagrees."""

    state = _artifact_state(tmp_path / "run")
    _inherit(state, monkeypatch)
    monkeypatch.setenv("AIRFLOW_HOME", "/somewhere/else")

    config: Any = _drift_config()

    with pytest.raises(pytest.UsageError, match="disagrees with state: `AIRFLOW_HOME`"):
        bootstrap.load_initial_state(config, [])


def test_worker_executor_drift_without_an_override_fails_loudly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Report an executor change that no ``airflow_config`` line declares.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the mismatched environment.
    """

    state = replace(_artifact_state(tmp_path / "run"), executor="LocalExecutor")
    _inherit(state, monkeypatch)
    monkeypatch.setenv("AIRFLOW__CORE__EXECUTOR", "CeleryExecutor")

    ini: dict[str, object] = {"airflow_config": [], "airflow_worker_env_drift": "error"}
    config: Any = SimpleNamespace(getini=ini.__getitem__, stash=pytest.Stash())

    with pytest.raises(pytest.UsageError, match="disagrees with state: `AIRFLOW__CORE__EXECUTOR`"):
        bootstrap.load_initial_state(config, [])


def test_worker_environment_mismatch_on_plugins_folder_fails_loudly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Name a plugins-folder disagreement between inherited state and environment."""

    state = _artifact_state(tmp_path / "run")
    _inherit(state, monkeypatch)
    monkeypatch.setenv("AIRFLOW__CORE__PLUGINS_FOLDER", "/somewhere/else")

    config: Any = _drift_config()

    with pytest.raises(
        pytest.UsageError, match="disagrees with state: `AIRFLOW__CORE__PLUGINS_FOLDER`"
    ):
        bootstrap.load_initial_state(config, [])


def test_isolated_child_inherits_state_through_the_environment(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Take the inherit path when only the isolated-worker variable is set.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the inherited environment.
    """

    state = _artifact_state(tmp_path / "run")
    _inherit(
        state,
        monkeypatch,
        role_variable=bootstrap.ISOLATED_WORKER_ENVIRONMENT_VARIABLE,
        role_value="iso-1234abcd",
    )

    config: Any = SimpleNamespace()

    assert bootstrap.load_initial_state(config, []) == state


def test_isolated_child_environment_mismatch_names_the_role(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Attribute an environment disagreement to the isolated child, not xdist.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the mismatched environment.
    """

    state = _artifact_state(tmp_path / "run")
    _inherit(
        state,
        monkeypatch,
        role_variable=bootstrap.ISOLATED_WORKER_ENVIRONMENT_VARIABLE,
        role_value="iso-1234abcd",
    )
    monkeypatch.setenv("AIRFLOW_HOME", "/somewhere/else")

    config: Any = _drift_config()

    with pytest.raises(
        pytest.UsageError, match="for the isolated child disagrees with state: `AIRFLOW_HOME`"
    ):
        bootstrap.load_initial_state(config, [])


def test_worker_environment_mismatch_diagnoses_a_foreign_mutator(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Point at the likely cause and the escape hatch, not just the variable list.

    A conftest-imported plugin that writes `AIRFLOW__*` at module scope mutates the
    controller after bootstrap exported its state, so every worker inherits the result
    and aborts. The variable names alone never lead anyone to that.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the mismatched environment.

    References:
        https://github.com/nredd/pytest-airflow-in-a-box/issues/241
    """

    state = _artifact_state(tmp_path / "run")
    _inherit(state, monkeypatch)
    monkeypatch.setenv("AIRFLOW__CORE__FERNET_KEY", "not-this-run-s-key")

    with pytest.raises(pytest.UsageError) as failure:
        bootstrap.load_initial_state(_drift_config(), [])

    message = str(failure.value)
    assert "another pytest plugin or conftest likely mutated `AIRFLOW__*`" in message
    assert "module-scope `os.environ` write" in message
    assert f"`{bootstrap.WORKER_ENV_DRIFT_INI} = repair`" in message


def test_worker_environment_mismatch_names_every_variable_sorted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """List multiple drifted variables in one message, sorted.

    A foreign mutator rewrites a whole family of variables at once, so the single-name
    rendering is the exception rather than the rule.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the mismatched environment.
    """

    state = _artifact_state(tmp_path / "run")
    _inherit(state, monkeypatch)
    monkeypatch.setenv("AIRFLOW__CORE__PLUGINS_FOLDER", "/somewhere/else")
    monkeypatch.setenv("AIRFLOW_HOME", "/somewhere/else")

    with pytest.raises(pytest.UsageError) as failure:
        bootstrap.load_initial_state(_drift_config(), [])

    assert "disagrees with state: `AIRFLOW_HOME`, `AIRFLOW__CORE__PLUGINS_FOLDER` --" in str(
        failure.value
    )


def test_worker_environment_drift_counts_an_absent_variable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Treat a scrubbed variable as drift, not only a rewritten one.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the mismatched environment.
    """

    state = _artifact_state(tmp_path / "run")
    _inherit(state, monkeypatch)
    monkeypatch.delenv("AIRFLOW__CORE__FERNET_KEY")

    with pytest.raises(
        pytest.UsageError, match="disagrees with state: `AIRFLOW__CORE__FERNET_KEY`"
    ):
        bootstrap.load_initial_state(_drift_config(), [])


def test_repair_policy_reinstalls_the_run_environment_on_a_worker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Put a drifted worker back into the state its controller had at the same point.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the mismatched environment.
    """

    state = _artifact_state(tmp_path / "run")
    _inherit(state, monkeypatch)
    monkeypatch.setenv("AIRFLOW_HOME", "/somewhere/else")
    monkeypatch.setenv("AIRFLOW__CORE__FERNET_KEY", "not-this-run-s-key")
    config = _drift_config("repair")

    assert bootstrap.load_initial_state(config, []) == state

    expected = bootstrap._environment(state)
    assert {name: os.environ.get(name) for name in expected} == expected
    assert config.stash[bootstrap.WORKER_ENV_REPAIRED_KEY] == (
        "AIRFLOW_HOME",
        "AIRFLOW__CORE__FERNET_KEY",
    )


def test_repair_policy_covers_the_isolated_child(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repair the isolated child too; it inherits the same clobbered controller env.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the mismatched environment.
    """

    state = _artifact_state(tmp_path / "run")
    _inherit(
        state,
        monkeypatch,
        role_variable=bootstrap.ISOLATED_WORKER_ENVIRONMENT_VARIABLE,
        role_value="iso-1234abcd",
    )
    monkeypatch.setenv("AIRFLOW_HOME", "/somewhere/else")
    config = _drift_config("repair")

    assert bootstrap.load_initial_state(config, []) == state

    assert os.environ["AIRFLOW_HOME"] == str(state.root)
    assert config.stash[bootstrap.WORKER_ENV_REPAIRED_KEY] == ("AIRFLOW_HOME",)


def test_repair_policy_leaves_an_undrifted_worker_alone(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stash nothing when the inherited environment agrees, so nothing warns later.

    Parameters:
        tmp_path: pathlib.Path receiving the run artifact layout.
        monkeypatch: pytest.MonkeyPatch installing the inherited environment.
    """

    state = _artifact_state(tmp_path / "run")
    _inherit(state, monkeypatch)
    config = _drift_config("repair")

    assert bootstrap.load_initial_state(config, []) == state

    assert bootstrap.WORKER_ENV_REPAIRED_KEY not in config.stash


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("error", bootstrap.WorkerEnvDriftPolicy.ERROR),
        ("repair", bootstrap.WorkerEnvDriftPolicy.REPAIR),
        ("", bootstrap.WorkerEnvDriftPolicy.ERROR),
    ],
)
def test_worker_env_drift_policy_reads_the_ini_option(
    value: str,
    expected: bootstrap.WorkerEnvDriftPolicy,
) -> None:
    """Resolve every accepted value, treating an empty option as the default.

    Parameters:
        value: str containing the raw ini value.
        expected: bootstrap.WorkerEnvDriftPolicy the value resolves to.
    """

    assert bootstrap._worker_env_drift_policy(_drift_config(value)) is expected


@pytest.mark.parametrize("value", ["maybe", ["repair"], None])
def test_worker_env_drift_policy_rejects_an_unsupported_value(value: object) -> None:
    """Reject an unknown policy and a non-string ini value with one message.

    A `pyproject.toml` `[tool.pytest.ini_options]` table can supply a list directly,
    which never resolves to a policy either.

    Parameters:
        value: object containing the raw ini value.
    """

    config: Any = SimpleNamespace(getini=lambda _name: value)

    with pytest.raises(
        pytest.UsageError,
        match=f"Ini option `{bootstrap.WORKER_ENV_DRIFT_INI}` must be `error` or `repair`",
    ):
        bootstrap._worker_env_drift_policy(config)


def test_repair_warning_names_the_repaired_variables() -> None:
    """Warn at configure time with the variables and the ownership caveat."""

    warnings: list[tuple[Warning, int]] = []
    config: Any = SimpleNamespace(
        stash=pytest.Stash(),
        issue_config_time_warning=lambda warning, stacklevel: warnings.append(
            (warning, stacklevel)
        ),
    )
    config.stash[bootstrap.WORKER_ENV_REPAIRED_KEY] = ("AIRFLOW_HOME", "AIRFLOW__CORE__FERNET_KEY")

    bootstrap.warn_if_worker_env_repaired(config)

    assert len(warnings) == 1
    warning, stacklevel = warnings[0]
    assert isinstance(warning, bootstrap.WorkerEnvironmentDriftWarning)
    assert stacklevel == 2
    message = str(warning)
    assert "Re-installed 2 inherited Airflow variable(s)" in message
    assert "`AIRFLOW_HOME`, `AIRFLOW__CORE__FERNET_KEY`" in message
    assert "isolation past bootstrap is your harness's responsibility" in message


@pytest.mark.parametrize("repaired", [None, ()])
def test_repair_warning_is_silent_without_a_repair(repaired: tuple[str, ...] | None) -> None:
    """Stay silent on a controller and on a worker that needed no repair.

    Parameters:
        repaired: tuple[str, ...] | None containing the stashed names, or `None` to
            leave the key unset entirely.
    """

    warnings: list[Warning] = []
    config: Any = SimpleNamespace(
        stash=pytest.Stash(),
        issue_config_time_warning=lambda warning, _stacklevel: warnings.append(warning),
    )
    if repaired is not None:
        config.stash[bootstrap.WORKER_ENV_REPAIRED_KEY] = repaired

    bootstrap.warn_if_worker_env_repaired(config)

    assert warnings == []


def test_environment_always_sets_the_plugins_folder(tmp_path: Path) -> None:
    """Env-pin the plugins folder unconditionally, matching the dags folder."""

    state = _artifact_state(tmp_path / "run")

    variables = bootstrap._environment(state)

    assert variables["AIRFLOW__CORE__PLUGINS_FOLDER"] == str(state.plugins_folder)


def test_configured_executor_overrides_the_v2_default_and_ambient_value(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Let an ini-configured executor win over both the 2.x default and an ambient value.

    Unlike the automatic `SequentialExecutor` pin, an `airflow_executor` ini value is a
    deliberate project fact and is not expected to defer to an ambient override.
    """

    monkeypatch.setenv("AIRFLOW__CORE__EXECUTOR", "AmbientExecutor")
    state = replace(
        _artifact_state(tmp_path / "run"),
        family=bootstrap.AirflowFamily.V2.value,
        executor="ConfiguredExecutor",
    )

    variables = bootstrap._environment(state)

    assert variables["AIRFLOW__CORE__EXECUTOR"] == "ConfiguredExecutor"


def test_cleanup_restores_an_ambient_executor_a_configured_value_overwrote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Restore an ambient `AIRFLOW__CORE__EXECUTOR` that a configured executor overwrote.

    `AIRFLOW__CORE__EXECUTOR` is deliberately excluded from `_environment_names()`'s scrub
    set so an ambient 3.x choice survives bootstrap unscrubbed, but a configured
    `state.executor` still overwrites it via `_install_environment`'s unconditional
    `os.environ.update`. Regression test: `_owner_state`'s `original_environment` snapshot
    must capture this name too, even though it stays out of the scrub set, or `cleanup()`
    has no pre-bootstrap value to restore it from.
    """

    monkeypatch.setenv("AIRFLOW__CORE__EXECUTOR", "AmbientExecutor")
    base = tmp_path / "base"
    base.mkdir()
    ini_values = {
        "airflow_home": str(base),
        "allow_network_airflow_home": False,
        "airflow_db_backend": "sqlite",
        "airflow_local_settings": "",
        "airflow_plugins_folder": "",
        "airflow_executor": "ConfiguredExecutor",
        "airflow_xcom_backend": "",
        "airflow_secrets_backend": "",
        "airflow_secrets_backend_kwargs": "",
    }
    cleanups: list[Any] = []
    config: Any = SimpleNamespace(
        getini=lambda name: ini_values[name], add_cleanup=cleanups.append
    )

    bootstrap._owner_state(config, [])

    assert os.environ["AIRFLOW__CORE__EXECUTOR"] == "ConfiguredExecutor"
    assert len(cleanups) == 1

    cleanups[0](retain=False)

    assert os.environ["AIRFLOW__CORE__EXECUTOR"] == "AmbientExecutor"


@pytest.mark.parametrize(
    ("replacements", "env_name"),
    [
        ({"executor": "configured-value"}, "AIRFLOW__CORE__EXECUTOR"),
        ({"xcom_backend": "configured-value"}, "AIRFLOW__CORE__XCOM_BACKEND"),
        ({"secrets_backend": "configured-value"}, "AIRFLOW__SECRETS__BACKEND"),
        (
            {"secrets_backend": "backend-value", "secrets_backend_kwargs": "configured-value"},
            "AIRFLOW__SECRETS__BACKEND_KWARGS",
        ),
    ],
)
def test_environment_sets_each_optional_value_when_configured(
    tmp_path: Path, replacements: dict[str, str], env_name: str
) -> None:
    """Env-pin each optional field's variable when its state field is configured.

    `secrets_backend_kwargs` also configures `secrets_backend`: the two are nested (see
    `test_environment_drops_kwargs_without_a_configured_backend`), so kwargs alone would
    not reach the environment at all.
    """

    state = replace(_artifact_state(tmp_path / "run"), **replacements)

    variables = bootstrap._environment(state)

    assert variables[env_name] == "configured-value"


def test_environment_drops_kwargs_without_a_configured_backend(tmp_path: Path) -> None:
    """Omit `AIRFLOW__SECRETS__BACKEND_KWARGS` when no backend is configured.

    Regression test: nested under `state.secrets_backend`, matching
    `write_airflow_config`'s own `[secrets]` section, which is written only when a
    backend is configured -- a stray kwargs value with no backend must not leak into the
    environment either, since that channel outranks the config file.
    """

    state = replace(_artifact_state(tmp_path / "run"), secrets_backend_kwargs="stray-value")

    variables = bootstrap._environment(state)

    assert "AIRFLOW__SECRETS__BACKEND_KWARGS" not in variables
    assert "AIRFLOW__SECRETS__BACKEND" not in variables


@pytest.mark.parametrize(
    "env_name",
    [
        "AIRFLOW__CORE__XCOM_BACKEND",
        "AIRFLOW__SECRETS__BACKEND",
        "AIRFLOW__SECRETS__BACKEND_KWARGS",
    ],
)
def test_environment_omits_each_optional_value_when_unset(tmp_path: Path, env_name: str) -> None:
    """Omit each optional variable when its state field stays unset.

    `AIRFLOW__CORE__EXECUTOR`'s own unset case is already covered by
    `test_v2_environment_swaps_the_auth_surface` (V3) and
    `test_v2_environment_defers_to_an_ambient_executor_choice` (V2 with an ambient
    value), so it is not repeated here.
    """

    variables = bootstrap._environment(_artifact_state(tmp_path / "run"))

    assert env_name not in variables


def test_install_environment_owns_the_optional_backend_variables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Evict a stale xcom/secrets backend variable when the current run no longer sets it."""

    owned = (*bootstrap._environment_names(), bootstrap.STATE_ENVIRONMENT_VARIABLE)
    original = {name: os.environ.get(name) for name in owned}
    monkeypatch.setenv("AIRFLOW__CORE__XCOM_BACKEND", "stale.XCom")
    monkeypatch.setenv("AIRFLOW__SECRETS__BACKEND", "stale.Backend")
    monkeypatch.setenv("AIRFLOW__SECRETS__BACKEND_KWARGS", "stale-kwargs")
    state = _artifact_state(tmp_path / "run")

    try:
        bootstrap._install_environment(state)

        assert "AIRFLOW__CORE__XCOM_BACKEND" not in os.environ
        assert "AIRFLOW__SECRETS__BACKEND" not in os.environ
        assert "AIRFLOW__SECRETS__BACKEND_KWARGS" not in os.environ
    finally:
        for name, value in original.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def test_ini_string_treats_a_malformed_value_as_unset() -> None:
    """Treat a non-string ini value (possible from a `pyproject.toml` table) as unset."""

    config: Any = SimpleNamespace(getini=lambda _name: 7)

    assert bootstrap._ini_string(config, "airflow_executor") == ""


def test_plugins_source_returns_none_when_unconfigured() -> None:
    """Resolve no source directory when the ini is left at its default."""

    config: Any = SimpleNamespace(getini=lambda _name: "")

    assert bootstrap._plugins_source(config) is None


def test_plugins_source_resolves_a_configured_path(tmp_path: Path) -> None:
    """Resolve an absolute configured ini value as-is."""

    config: Any = SimpleNamespace(getini=lambda _name: str(tmp_path / "shared-plugins"))

    assert bootstrap._plugins_source(config) == tmp_path / "shared-plugins"


def test_plugins_source_resolves_a_relative_path_against_the_rootpath(tmp_path: Path) -> None:
    """Anchor a relative ini value to `config.rootpath`, not the process CWD.

    Matches the convention already used by `airflow_dags_folder`,
    `airflow_collect_dags_folder`, `airflow_environments`, and `airflow_dag_snapshot_dir`.
    A CWD-relative resolution would silently vary with the invocation directory and,
    since a relative symlink target resolves relative to the symlink's own directory
    rather than the CWD, would create dangling links pointing nowhere near the source.
    """

    config: Any = SimpleNamespace(
        getini=lambda _name: "shared-plugins", rootpath=tmp_path / "project"
    )

    assert bootstrap._plugins_source(config) == tmp_path / "project" / "shared-plugins"


def test_populate_plugins_folder_with_no_source_creates_an_empty_directory(
    tmp_path: Path,
) -> None:
    """Create an empty plugins directory when no source is configured."""

    plugins_folder = tmp_path / "plugins"

    bootstrap._populate_plugins_folder(plugins_folder, None)

    assert plugins_folder.is_dir()
    assert list(plugins_folder.iterdir()) == []


def test_populate_plugins_folder_symlinks_each_source_entry(tmp_path: Path) -> None:
    """Symlink every top-level entry of a present source directory individually."""

    source = tmp_path / "source"
    source.mkdir()
    (source / "a_plugin.py").write_text("VALUE = 1\n", encoding="utf-8")
    (source / "a_package").mkdir()
    (source / "a_package" / "__init__.py").write_text("", encoding="utf-8")
    plugins_folder = tmp_path / "plugins"

    bootstrap._populate_plugins_folder(plugins_folder, source)

    linked_file = plugins_folder / "a_plugin.py"
    linked_dir = plugins_folder / "a_package"
    assert linked_file.is_symlink()
    assert linked_file.resolve() == (source / "a_plugin.py").resolve()
    assert linked_dir.is_symlink()
    assert linked_dir.is_dir()
    # A live symlink, not a stale copy: editing the source is visible through the link.
    (source / "a_plugin.py").write_text("VALUE = 2\n", encoding="utf-8")
    assert linked_file.read_text(encoding="utf-8") == "VALUE = 2\n"


def test_populate_plugins_folder_rejects_a_missing_source(tmp_path: Path) -> None:
    """Reject a configured source directory that does not exist."""

    plugins_folder = tmp_path / "plugins"
    missing = tmp_path / "does-not-exist"

    with pytest.raises(pytest.UsageError, match="must name a directory"):
        bootstrap._populate_plugins_folder(plugins_folder, missing)


def test_populate_plugins_folder_rejects_a_non_directory_source(tmp_path: Path) -> None:
    """Reject a configured source path that names a file, not a directory."""

    plugins_folder = tmp_path / "plugins"
    source_file = tmp_path / "not-a-directory.py"
    source_file.write_text("", encoding="utf-8")

    with pytest.raises(pytest.UsageError, match="must name a directory"):
        bootstrap._populate_plugins_folder(plugins_folder, source_file)


def test_get_bootstrap_state_requires_stashed_state() -> None:
    """Report unavailable bootstrap state as a usage error."""

    config: Any = SimpleNamespace(stash=pytest.Stash())

    with pytest.raises(pytest.UsageError, match="bootstrap state is unavailable"):
        get_bootstrap_state(config)


def test_configure_node_rejects_remote_gateways(tmp_path: Path) -> None:
    """Refuse to send state to a non-popen execnet gateway."""

    state = _artifact_state(tmp_path / "run")
    stash = pytest.Stash()
    stash[STATE_KEY] = state
    node: Any = SimpleNamespace(
        gateway=SimpleNamespace(spec=SimpleNamespace(popen=None)),
        config=SimpleNamespace(stash=stash),
        workerinput={},
    )

    with pytest.raises(pytest.UsageError, match="Remote xdist gateways are unsupported"):
        configure_node(node)


def test_local_controller_handoff_validates_on_the_worker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Send controller state through the inherited environment and worker input.

    Parameters:
        tmp_path: pathlib.Path receiving the controller's run artifacts.
        monkeypatch: pytest.MonkeyPatch installing the simulated worker environment.
    """

    state = _artifact_state(tmp_path / "run")
    controller_stash = pytest.Stash()
    controller_stash[STATE_KEY] = state
    workerinput: dict[str, object] = {}
    node: Any = SimpleNamespace(
        gateway=SimpleNamespace(spec=SimpleNamespace(popen=True)),
        config=SimpleNamespace(stash=controller_stash),
        workerinput=workerinput,
    )

    configure_node(node)

    assert workerinput == {WORKER_INPUT_KEY: state.to_payload()}
    for name in bootstrap._environment_names():
        monkeypatch.setenv(name, os.environ.get(name, ""))
    bootstrap._install_environment(state)
    monkeypatch.setenv(bootstrap.XDIST_WORKER_ENVIRONMENT_VARIABLE, "gw0")
    monkeypatch.delitem(sys.modules, "airflow", raising=False)

    def reject_owner_state(_config: pytest.Config, _args: list[str]) -> BootstrapState:
        """Reject accidental worker-side state provisioning.

        Parameters:
            _config: pytest.Config that must remain unused.
            _args: list[str] that must remain unused.

        Raises:
            AssertionError: Always, because workers must inherit controller state.
        """

        raise AssertionError("an xdist worker must not provision controller state")

    monkeypatch.setattr(bootstrap, "_owner_state", reject_owner_state)
    early_config: Any = SimpleNamespace()

    inherited_state = bootstrap.load_initial_state(early_config, [])

    worker_stash = pytest.Stash()
    worker_stash[STATE_KEY] = inherited_state
    worker_config: Any = SimpleNamespace(stash=worker_stash, workerinput=workerinput)

    validate_configure(worker_config)
    assert inherited_state == state


def test_validate_configure_rejects_malformed_workerinput(tmp_path: Path) -> None:
    """Wrap workerinput payload validation failures with context."""

    state = _artifact_state(tmp_path / "run")
    stash = pytest.Stash()
    stash[STATE_KEY] = state
    config: Any = SimpleNamespace(stash=stash, workerinput={WORKER_INPUT_KEY: {"nope": 1}})

    with pytest.raises(pytest.UsageError, match="Invalid controller bootstrap state"):
        validate_configure(config)


def test_validate_configure_rejects_state_disagreement(tmp_path: Path) -> None:
    """Reject workerinput state that differs from the inherited state."""

    state = _artifact_state(tmp_path / "run")
    other = _artifact_state(tmp_path / "other-run", owner_pid=4321)
    stash = pytest.Stash()
    stash[STATE_KEY] = state
    config: Any = SimpleNamespace(
        stash=stash,
        workerinput={WORKER_INPUT_KEY: other.to_payload()},
    )

    with pytest.raises(pytest.UsageError, match="differs from inherited state"):
        validate_configure(config)


def test_validate_configure_owner_accepts_its_own_local_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Run the collision guard for the owner/serial path, unlike an xdist worker.

    This test suite is itself collected under a real bootstrapped `AIRFLOW_HOME`, and
    some earlier test in the same session has almost certainly already triggered a real
    `import airflow`, caching `sys.modules["airflow_local_settings"]` -- `find_spec`
    returns that cached entry regardless of `sys.path`, so it must be cleared first for
    this test's own `sys.path.insert` to actually take effect.
    """

    state = _artifact_state(tmp_path / "run")
    monkeypatch.syspath_prepend(str(state.root / "config"))
    monkeypatch.delitem(sys.modules, "airflow_local_settings", raising=False)
    stash = pytest.Stash()
    stash[STATE_KEY] = state
    config: Any = SimpleNamespace(
        stash=stash, getini=lambda name: {"airflow_local_settings": ""}[name]
    )

    validate_configure(config)


def test_validate_configure_owner_rejects_a_local_settings_collision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail loudly for the owner/serial path when a foreign module would win."""

    state = _artifact_state(tmp_path / "run")
    decoy_dir = tmp_path / "decoy"
    decoy_dir.mkdir()
    (decoy_dir / "airflow_local_settings.py").write_text("", encoding="utf-8")
    monkeypatch.syspath_prepend(str(decoy_dir))
    monkeypatch.delitem(sys.modules, "airflow_local_settings", raising=False)
    stash = pytest.Stash()
    stash[STATE_KEY] = state
    config: Any = SimpleNamespace(
        stash=stash, getini=lambda name: {"airflow_local_settings": ""}[name]
    )

    with pytest.raises(pytest.UsageError, match="resolves to"):
        validate_configure(config)


def test_validate_configure_owner_resolves_a_configured_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Resolve a configured cluster-policy module for the owner/serial path."""

    state = _artifact_state(tmp_path / "run")
    monkeypatch.syspath_prepend(str(state.root / "config"))
    monkeypatch.delitem(sys.modules, "airflow_local_settings", raising=False)
    package_dir = tmp_path / "userpkg"
    package_dir.mkdir()
    (package_dir / "policy_mod.py").write_text("VALUE = 1\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(package_dir))
    stash = pytest.Stash()
    stash[STATE_KEY] = state
    config: Any = SimpleNamespace(
        stash=stash, getini=lambda name: {"airflow_local_settings": "policy_mod"}[name]
    )

    validate_configure(config)


def test_validate_configure_owner_rejects_an_unresolvable_configured_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail loudly for the owner/serial path when the configured module cannot resolve."""

    state = _artifact_state(tmp_path / "run")
    monkeypatch.syspath_prepend(str(state.root / "config"))
    monkeypatch.delitem(sys.modules, "airflow_local_settings", raising=False)
    stash = pytest.Stash()
    stash[STATE_KEY] = state
    config: Any = SimpleNamespace(
        stash=stash,
        getini=lambda name: {"airflow_local_settings": "definitely_not_a_real_module_xyz"}[name],
    )

    with pytest.raises(pytest.UsageError, match="names a module that cannot be imported"):
        validate_configure(config)


def test_allow_network_honors_the_command_line_flag() -> None:
    """Accept the explicit command-line opt-in without reading ini state."""

    config: Any = SimpleNamespace()

    assert bootstrap._allow_network(config, ["--allow-network-airflow-home"]) is True


def test_db_backend_defaults_to_sqlite() -> None:
    """Default to the SQLite backend when neither flag nor ini is set."""

    config: Any = SimpleNamespace(getini=lambda _name: "")

    assert bootstrap._db_backend(config, []) is bootstrap.DbBackend.SQLITE


def test_db_backend_reads_the_command_line_flag() -> None:
    """Prefer the command-line backend over the ini default."""

    config: Any = SimpleNamespace(getini=lambda _name: "sqlite")

    backend = bootstrap._db_backend(config, ["--airflow-db-backend=postgres"])

    assert backend is bootstrap.DbBackend.POSTGRES


def test_db_backend_reads_the_ini_value() -> None:
    """Fall back to the ini backend when no command-line flag is present."""

    config: Any = SimpleNamespace(getini=lambda _name: "postgres")

    assert bootstrap._db_backend(config, []) is bootstrap.DbBackend.POSTGRES


def test_db_backend_rejects_an_unsupported_value() -> None:
    """Reject an unsupported backend string with a usage error."""

    config: Any = SimpleNamespace(getini=lambda _name: "")

    with pytest.raises(pytest.UsageError, match="must be `sqlite` or `postgres`"):
        bootstrap._db_backend(config, ["--airflow-db-backend=mysql"])


def test_state_from_payload_skips_file_validation_when_asked(tmp_path: Path) -> None:
    """Rebuild state from a payload without touching the filesystem."""

    state = _artifact_state(tmp_path / "run")
    shutil.rmtree(tmp_path / "run")

    rebuilt = bootstrap._state_from_payload(state.to_payload(), validate_files=False)

    assert rebuilt == state


def test_state_from_payload_rejects_a_missing_plugins_folder_in_isolation(
    tmp_path: Path,
) -> None:
    """Reject a payload whose plugins folder alone is missing.

    Every other staleness test trips an earlier condition in the `or` chain first (a
    missing root, dags folder, or logs folder), so this isolates `plugins_folder`'s own
    `.is_dir()` check -- otherwise a future refactor that drops or miscopies it could
    pass the existing suite silently.
    """

    state = _artifact_state(tmp_path / "run")
    shutil.rmtree(state.plugins_folder)

    with pytest.raises(ValueError, match="Bootstrap state is stale"):
        bootstrap._state_from_payload(state.to_payload(), validate_files=True)


def test_state_from_payload_round_trips_a_postgres_backend(tmp_path: Path) -> None:
    """Preserve a Postgres URL and backend through a payload round-trip."""

    root = tmp_path / "run"
    postgres_url = "postgresql+psycopg2://user:pass@localhost:5432/airflow_test_abc"
    state = _artifact_state(root)
    postgres_state = replace(state, sql_alchemy_conn=postgres_url, db_backend="postgres")

    rebuilt = bootstrap._state_from_payload(postgres_state.to_payload(), validate_files=False)

    assert rebuilt.db_backend == "postgres"
    assert rebuilt.sql_alchemy_conn == postgres_url


def test_state_from_payload_rejects_an_unknown_backend(tmp_path: Path) -> None:
    """Reject a payload whose `db_backend` is not a supported value."""

    payload = _artifact_state(tmp_path / "run").to_payload()
    payload["db_backend"] = "mysql"

    with pytest.raises(ValueError, match="`db_backend` must be a supported backend"):
        bootstrap._state_from_payload(payload, validate_files=False)


def test_state_from_payload_rejects_sqlite_url_disagreement(tmp_path: Path) -> None:
    """Reject a SQLite state whose URL disagrees with its database path."""

    payload = _artifact_state(tmp_path / "run").to_payload()
    payload["sql_alchemy_conn"] = "sqlite:////somewhere/else.db"

    with pytest.raises(ValueError, match="URL disagrees with the database path"):
        bootstrap._state_from_payload(payload, validate_files=False)


def test_install_environment_removes_an_inherited_sqlite_pool_toggle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prevent an inherited pool override from changing SQLite's default behavior."""

    state = _artifact_state(tmp_path / "run")
    for name in bootstrap._environment_names():
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(bootstrap.SQL_ALCHEMY_POOL_ENABLED_ENVIRONMENT_VARIABLE, "False")

    bootstrap._install_environment(state)

    assert bootstrap.SQL_ALCHEMY_POOL_ENABLED_ENVIRONMENT_VARIABLE not in os.environ
    assert os.environ[bootstrap.SQL_ALCHEMY_CONN_ENVIRONMENT_VARIABLE] == state.sql_alchemy_conn


def test_install_environment_disables_pooling_for_postgres(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Select NullPool for Postgres by disabling Airflow connection pooling."""

    state = _artifact_state(tmp_path / "run")
    postgres_url = "postgresql+psycopg2://user:pass@localhost:5432/airflow_test_abc"
    postgres_state = replace(state, sql_alchemy_conn=postgres_url, db_backend="postgres")

    for name in bootstrap._environment_names():
        monkeypatch.delenv(name, raising=False)
    bootstrap._install_environment(postgres_state)

    assert os.environ[bootstrap.SQL_ALCHEMY_CONN_ENVIRONMENT_VARIABLE] == postgres_url
    assert os.environ[bootstrap.SQL_ALCHEMY_POOL_ENABLED_ENVIRONMENT_VARIABLE] == "False"


def test_generate_fernet_key_is_a_distinct_valid_key() -> None:
    """Generate a decodable 32-byte Fernet key that differs per call."""

    first = bootstrap.generate_fernet_key()
    second = bootstrap.generate_fernet_key()

    assert first != second
    assert len(base64.urlsafe_b64decode(first)) == 32


def test_install_environment_pins_one_fernet_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pin the run's Fernet key so every Airflow process decrypts the same rows.

    Airflow's `unit_test_mode` generates a fresh random key per process, so
    without this the `api_client` server subprocess cannot read an encrypted
    connection password written by the pytest process.
    """

    state = _artifact_state(tmp_path / "run")
    for name in bootstrap._environment_names():
        monkeypatch.delenv(name, raising=False)

    bootstrap._install_environment(state)

    assert "AIRFLOW__CORE__FERNET_KEY" in bootstrap._environment_names()
    assert os.environ["AIRFLOW__CORE__FERNET_KEY"] == state.fernet_key
