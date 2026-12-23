"""Bootstrap isolated Airflow state before consumer conftests are imported.

References:
    https://docs.pytest.org/en/stable/reference/reference.html#pytest-load-initial-conftests
    https://docs.pytest.org/en/stable/reference/reference.html#stash
    https://pytest-xdist.readthedocs.io/en/stable/how-to.html
"""

from __future__ import annotations

import base64
import json
import os
import secrets
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, runtime_checkable

import pytest

from pytest_airflow_in_a_box._airflow_home import (
    announce_retained_root,
    mark_root_retained,
    prune_retained_roots,
    retain_airflow_home,
    retention_count,
)
from pytest_airflow_in_a_box._compat.capabilities import AirflowFamily, installed_family
from pytest_airflow_in_a_box.airflow_cfg import (
    SIMPLE_AUTH_MANAGER,
    sqlite_url,
    write_airflow_config,
)
from pytest_airflow_in_a_box.storage import (
    check_local_settings_collision,
    local_settings_path,
    locate_storage,
    resolve_local_settings_module,
    validate_local_settings_module_shape,
    write_local_settings,
)
from pytest_airflow_in_a_box.storage.locate import StrEnum
from pytest_airflow_in_a_box.storage.provision import DbBackend, select_provisioner

STATE_VERSION = 5
STATE_ENVIRONMENT_VARIABLE = "PYTEST_AIRFLOW_IN_A_BOX_BOOTSTRAP_STATE"
WORKER_INPUT_KEY = "pytest_airflow_in_a_box_bootstrap_state"
XDIST_WORKER_ENVIRONMENT_VARIABLE = "PYTEST_XDIST_WORKER"
ISOLATED_WORKER_ENVIRONMENT_VARIABLE = "PYTEST_AIRFLOW_IN_A_BOX_ISOLATED_WORKER"
PASSWORDS = '{"admin": "admin"}\n'
SQL_ALCHEMY_CONN_ENVIRONMENT_VARIABLE = "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"
SQL_ALCHEMY_POOL_ENABLED_ENVIRONMENT_VARIABLE = "AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED"
EXECUTOR_ENVIRONMENT_VARIABLE = "AIRFLOW__CORE__EXECUTOR"
WORKER_ENV_DRIFT_INI = "airflow_worker_env_drift"

JsonPrimitive = str | int | bool
StatePayload = dict[str, JsonPrimitive]


class WorkerEnvDriftPolicy(StrEnum):
    """Response to an inherited Airflow environment that disagrees with bootstrap state."""

    ERROR = "error"
    REPAIR = "repair"


class WorkerEnvironmentDriftWarning(RuntimeWarning):
    """Warn that a worker-shaped process re-installed drifted Airflow variables."""


@dataclass(frozen=True)
class BootstrapState:
    """Immutable state shared by one controller and its local workers.

    Parameters:
        version: int identifying the serialized state schema.
        owner_pid: int identifying the controller process.
        root: pathlib.Path containing this run's isolated Airflow home.
        dags_folder: pathlib.Path containing test Dag files.
        logs_folder: pathlib.Path receiving Airflow logs.
        database_path: pathlib.Path reserved for the SQLite metadata database.
        password_file: pathlib.Path containing SimpleAuthManager passwords.
        config_path: pathlib.Path containing ``airflow.cfg``.
        plugins_folder: pathlib.Path containing symlinked or empty plugin sources.
        jwt_secret: str shared by all Airflow processes in this run.
        fernet_key: str shared by all Airflow processes encrypting metadata.
        storage_reason: str describing why the storage base was selected.
        network_storage: bool indicating network filesystem semantics.
        sql_alchemy_conn: str containing the metadata database SQLAlchemy URL.
        db_backend: str naming the selected metadata database backend.
        family: str naming the Airflow distribution family (`AirflowFamily` value); on
            2.x the `jwt_secret` doubles as the webserver secret key.
        executor: str naming the configured `core.executor`, or `""` when unset.
        xcom_backend: str naming the configured `core.xcom_backend`, or `""` when unset.
        secrets_backend: str naming the configured `secrets.backend`, or `""` when unset.
        secrets_backend_kwargs: str containing the configured `secrets.backend_kwargs`,
            or `""` when unset.
    """

    version: int
    owner_pid: int
    root: Path
    dags_folder: Path
    logs_folder: Path
    database_path: Path
    password_file: Path
    config_path: Path
    plugins_folder: Path
    jwt_secret: str
    fernet_key: str
    storage_reason: str
    network_storage: bool
    sql_alchemy_conn: str
    db_backend: str
    family: str
    executor: str
    xcom_backend: str
    secrets_backend: str
    secrets_backend_kwargs: str

    def to_payload(self) -> StatePayload:
        """Serialize state to JSON-compatible primitives.

        Returns:
            StatePayload containing every state field.
        """

        return {
            "version": self.version,
            "owner_pid": self.owner_pid,
            "root": str(self.root),
            "dags_folder": str(self.dags_folder),
            "logs_folder": str(self.logs_folder),
            "database_path": str(self.database_path),
            "password_file": str(self.password_file),
            "config_path": str(self.config_path),
            "plugins_folder": str(self.plugins_folder),
            "jwt_secret": self.jwt_secret,
            "fernet_key": self.fernet_key,
            "storage_reason": self.storage_reason,
            "network_storage": self.network_storage,
            "sql_alchemy_conn": self.sql_alchemy_conn,
            "db_backend": self.db_backend,
            "family": self.family,
            "executor": self.executor,
            "xcom_backend": self.xcom_backend,
            "secrets_backend": self.secrets_backend,
            "secrets_backend_kwargs": self.secrets_backend_kwargs,
        }


STATE_KEY = pytest.StashKey[BootstrapState]()
WORKER_ENV_REPAIRED_KEY = pytest.StashKey[tuple[str, ...]]()


@runtime_checkable
class XdistWorkerConfig(Protocol):
    """Typed xdist extension attached to worker ``pytest.Config`` objects."""

    workerinput: dict[str, object]


class XdistGatewaySpec(Protocol):
    """Subset of an execnet gateway specification used by the plugin."""

    popen: bool | None


class XdistGateway(Protocol):
    """Subset of an execnet gateway used by the plugin."""

    spec: XdistGatewaySpec


class XdistNode(Protocol):
    """Typed subset of an xdist worker controller."""

    config: pytest.Config
    gateway: XdistGateway
    workerinput: dict[str, object]


def _require_string(payload: dict[str, object], key: str) -> str:
    """Read one required string from a decoded state payload.

    Parameters:
        payload: dict[str, object] containing decoded state.
        key: str naming the required field.

    Returns:
        str containing the field value.

    Raises:
        ValueError: The field is absent or is not a non-empty string.
    """

    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"Bootstrap state field `{key}` must be a non-empty string")
    return value


def _require_int(payload: dict[str, object], key: str) -> int:
    """Read one required non-boolean integer from a decoded state payload.

    Parameters:
        payload: dict[str, object] containing decoded state.
        key: str naming the required field.

    Returns:
        int containing the field value.

    Raises:
        ValueError: The field is absent or is not an integer.
    """

    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"Bootstrap state field `{key}` must be an integer")
    return value


def _require_bool(payload: dict[str, object], key: str) -> bool:
    """Read one required boolean from a decoded state payload.

    Parameters:
        payload: dict[str, object] containing decoded state.
        key: str naming the required field.

    Returns:
        bool containing the field value.

    Raises:
        ValueError: The field is absent or is not a boolean.
    """

    value = payload.get(key)
    if not isinstance(value, bool):
        raise ValueError(f"Bootstrap state field `{key}` must be a boolean")
    return value


def _optional_string(payload: dict[str, object], key: str) -> str:
    """Read one optional string from a decoded state payload, defaulting to unset.

    Unlike `_require_string`, an absent field is not an error: it means the underlying
    ini was never configured, and `""` is the in-band value for "unset" throughout
    `BootstrapState`'s optional fields.

    Parameters:
        payload: dict[str, object] containing decoded state.
        key: str naming the optional field.

    Returns:
        str containing the field value, or `""` when the field is absent.

    Raises:
        ValueError: The field is present and is not a string.
    """

    if key not in payload:
        return ""
    value = payload[key]
    if not isinstance(value, str):
        raise ValueError(f"Bootstrap state field `{key}` must be a string")
    return value


def _state_from_payload(value: object, *, validate_files: bool) -> BootstrapState:
    """Validate and construct state from decoded JSON-compatible data.

    Parameters:
        value: object containing a candidate state mapping.
        validate_files: bool requiring all bootstrap artifacts to exist.

    Returns:
        BootstrapState containing validated state.

    Raises:
        ValueError: The payload is malformed, incompatible, or stale.
    """

    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ValueError("Bootstrap state must be a JSON object with string keys")
    payload: dict[str, object] = value
    expected_keys = {
        "version",
        "owner_pid",
        "root",
        "dags_folder",
        "logs_folder",
        "database_path",
        "password_file",
        "config_path",
        "plugins_folder",
        "jwt_secret",
        "fernet_key",
        "storage_reason",
        "network_storage",
        "sql_alchemy_conn",
        "db_backend",
        "family",
        "executor",
        "xcom_backend",
        "secrets_backend",
        "secrets_backend_kwargs",
    }
    if set(payload) != expected_keys:
        raise ValueError("Bootstrap state has missing or unexpected fields")

    version = _require_int(payload, "version")
    if version != STATE_VERSION:
        raise ValueError(f"Unsupported bootstrap state version: '{version}'")
    root = Path(_require_string(payload, "root"))
    path_values = {
        "dags_folder": Path(_require_string(payload, "dags_folder")),
        "logs_folder": Path(_require_string(payload, "logs_folder")),
        "database_path": Path(_require_string(payload, "database_path")),
        "password_file": Path(_require_string(payload, "password_file")),
        "config_path": Path(_require_string(payload, "config_path")),
        "plugins_folder": Path(_require_string(payload, "plugins_folder")),
    }
    if not root.is_absolute() or any(not path.is_absolute() for path in path_values.values()):
        raise ValueError("Bootstrap state paths must be absolute")
    if any(path.parent != root for path in path_values.values()):
        raise ValueError("Bootstrap state paths must be direct children of the run root")

    sql_alchemy_conn = _require_string(payload, "sql_alchemy_conn")
    backend_value = _require_string(payload, "db_backend")
    try:
        backend = DbBackend(backend_value)
    except ValueError as error:
        raise ValueError(
            f"Bootstrap state field `db_backend` must be a supported backend: '{backend_value}'"
        ) from error
    if backend is DbBackend.SQLITE and sql_alchemy_conn != sqlite_url(
        path_values["database_path"]
    ):
        raise ValueError("SQLite bootstrap state URL disagrees with the database path")

    family_value = _require_string(payload, "family")
    try:
        AirflowFamily(family_value)
    except ValueError as error:
        raise ValueError(
            f"Bootstrap state field `family` must be a supported family: '{family_value}'"
        ) from error

    state = BootstrapState(
        version=version,
        owner_pid=_require_int(payload, "owner_pid"),
        root=root,
        dags_folder=path_values["dags_folder"],
        logs_folder=path_values["logs_folder"],
        database_path=path_values["database_path"],
        password_file=path_values["password_file"],
        config_path=path_values["config_path"],
        plugins_folder=path_values["plugins_folder"],
        jwt_secret=_require_string(payload, "jwt_secret"),
        fernet_key=_require_string(payload, "fernet_key"),
        storage_reason=_require_string(payload, "storage_reason"),
        network_storage=_require_bool(payload, "network_storage"),
        sql_alchemy_conn=sql_alchemy_conn,
        db_backend=str(backend),
        family=family_value,
        executor=_optional_string(payload, "executor"),
        xcom_backend=_optional_string(payload, "xcom_backend"),
        secrets_backend=_optional_string(payload, "secrets_backend"),
        secrets_backend_kwargs=_optional_string(payload, "secrets_backend_kwargs"),
    )
    if validate_files:
        stale = (
            not state.root.is_dir()
            or not state.dags_folder.is_dir()
            or not state.logs_folder.is_dir()
            or not state.plugins_folder.is_dir()
            or not state.password_file.is_file()
            or not state.config_path.is_file()
            or not local_settings_path(state.root).is_file()
        )
        if stale:
            raise ValueError(
                f"Bootstrap state is stale; artifacts are missing below '{state.root}'"
            )
    return state


def _state_from_environment(role: str) -> BootstrapState:
    """Load inherited worker state from the process environment.

    Parameters:
        role: str naming the inheriting process kind (`local xdist worker` or
            `isolated child`) for error messages.

    Returns:
        BootstrapState containing validated inherited state.

    Raises:
        pytest.UsageError: The environment state is absent, malformed, or stale.
    """

    serialized = os.environ.get(STATE_ENVIRONMENT_VARIABLE)
    if serialized is None:
        raise pytest.UsageError(
            f"The {role} did not inherit bootstrap state; remote xdist gateways and "
            "hand-set worker environment variables are unsupported"
        )
    try:
        decoded: object = json.loads(serialized)
        return _state_from_payload(decoded, validate_files=True)
    except (json.JSONDecodeError, ValueError) as error:
        raise pytest.UsageError(f"Invalid inherited Airflow bootstrap state: {error}") from error


def generate_fernet_key() -> str:
    """Generate one Fernet key without importing Airflow or `cryptography`.

    Airflow's ``unit_test_mode`` generates a fresh random Fernet key in every
    process, so encrypted metadata written by one process is undecryptable in
    another. Pinning one key per run root keeps seeded connection passwords and
    Variable values readable from the ``api_client`` server subprocess.

    Returns:
        str containing a url-safe base64-encoded 32-byte Fernet key.
    """

    return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")


def _environment(state: BootstrapState) -> dict[str, str]:
    """Build the minimum pre-import Airflow environment.

    Every setting the plugin owns on 2.x MUST live here, not only in the written
    `airflow.cfg`: 2.x's `unit_test_mode` short-circuits `initialize_config()` to its
    internal `unit_tests.cfg` template and never reads `AIRFLOW_CONFIG`, so environment
    variables are the only channel that outranks the overlay.

    Parameters:
        state: BootstrapState containing run paths and secrets.

    Returns:
        dict[str, str] containing environment variable assignments.
    """

    variables = {
        "AIRFLOW_HOME": str(state.root),
        "AIRFLOW_CONFIG": str(state.config_path),
        "AIRFLOW__CORE__DAGS_FOLDER": str(state.dags_folder),
        "AIRFLOW__CORE__PLUGINS_FOLDER": str(state.plugins_folder),
        "AIRFLOW__CORE__UNIT_TEST_MODE": "True",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        # `airflow_cfg.py` also pins this in the written `airflow.cfg`, for 3.x (which
        # reads `AIRFLOW_CONFIG` directly); on 2.x that file-based pin alone is inert
        # per this function's own docstring, so it must be repeated here too.
        "AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT": "False",
        SQL_ALCHEMY_CONN_ENVIRONMENT_VARIABLE: state.sql_alchemy_conn,
        "AIRFLOW__LOGGING__BASE_LOG_FOLDER": str(state.logs_folder),
        "AIRFLOW__CORE__FERNET_KEY": state.fernet_key,
    }
    if state.family == AirflowFamily.V2.value:
        variables["AIRFLOW__WEBSERVER__SECRET_KEY"] = state.jwt_secret
        # 2.x's `unit_tests.cfg` overlay hard-codes `executor = LocalExecutor`, which the
        # `ready_to_reschedule` dependency rejects against SQLite for poke- and
        # reschedule-mode sensors alike. `SequentialExecutor` is single-threaded, valid
        # for every backend, and matches the storage ladder's SQLite-by-default posture.
        # An ambient `AIRFLOW__CORE__EXECUTOR` is deliberate consumer configuration and
        # wins over the pin (`--airflow-doctor` flags an incompatible choice);
        # `airflow_config` overrides win over both for a single test.
        if EXECUTOR_ENVIRONMENT_VARIABLE not in os.environ:
            variables[EXECUTOR_ENVIRONMENT_VARIABLE] = "SequentialExecutor"
    else:
        variables["AIRFLOW__CORE__AUTH_MANAGER"] = SIMPLE_AUTH_MANAGER
        variables["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS"] = "admin:admin"
        variables["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"] = str(state.password_file)
        variables["AIRFLOW__API_AUTH__JWT_SECRET"] = state.jwt_secret
    if state.db_backend == DbBackend.POSTGRES:
        variables[SQL_ALCHEMY_POOL_ENABLED_ENVIRONMENT_VARIABLE] = "False"
    # Independent of the family branch above: an ini-configured value is a deliberate
    # project fact and wins over both the 2.x `SequentialExecutor` convenience default
    # and (via `_install_environment`'s unconditional `os.environ.update`) any ambient
    # value, unlike the ambient-wins carve-out the default itself respects.
    if state.executor:
        variables[EXECUTOR_ENVIRONMENT_VARIABLE] = state.executor
    if state.xcom_backend:
        variables["AIRFLOW__CORE__XCOM_BACKEND"] = state.xcom_backend
    if state.secrets_backend:
        variables["AIRFLOW__SECRETS__BACKEND"] = state.secrets_backend
        # Nested, not independent: matches `write_airflow_config`'s own `[secrets]`
        # section, which is written only when a backend is configured. A stray kwargs
        # value with no backend must not leak here either, or the env-var channel (which
        # outranks the config file) would contradict the file it is meant to agree with.
        if state.secrets_backend_kwargs:
            variables["AIRFLOW__SECRETS__BACKEND_KWARGS"] = state.secrets_backend_kwargs
    return variables


def _install_environment(state: BootstrapState) -> None:
    """Install pre-import Airflow settings into the process environment.

    Parameters:
        state: BootstrapState containing run paths and secrets.
    """

    variables = _environment(state)
    os.environ.update(variables)
    # Own the complete family-independent surface: any owned name this state does not
    # set (the other family's auth variables, the SQLite-only pool flag) must not leak
    # in from the ambient shell environment.
    for name in _environment_names():
        if name not in variables and name != STATE_ENVIRONMENT_VARIABLE:
            os.environ.pop(name, None)
    os.environ[STATE_ENVIRONMENT_VARIABLE] = json.dumps(
        state.to_payload(), sort_keys=True, separators=(",", ":")
    )


def _argument_value(args: list[str], option: str) -> str | None:
    """Read the final value of one registered command-line option.

    Parameters:
        args: list[str] containing pytest command-line arguments.
        option: str containing the long option name.

    Returns:
        str | None containing the supplied option value.

    Raises:
        pytest.UsageError: The option has no following value.
    """

    value: str | None = None
    for index, argument in enumerate(args):
        if argument.startswith(f"{option}="):
            value = argument.partition("=")[2]
        elif argument == option:
            if index + 1 >= len(args):
                raise pytest.UsageError(f"Option `{option}` requires a value")
            value = args[index + 1]
    return value


def _option_path(config: pytest.Config, args: list[str]) -> Path | None:
    """Resolve the command-line or ini explicit Airflow storage base.

    Parameters:
        config: pytest.Config containing parsed startup options.
        args: list[str] containing pytest command-line arguments.

    Returns:
        pathlib.Path | None containing the explicit base.
    """

    command_line = _argument_value(args, "--airflow-home")
    ini_value: object = config.getini("airflow_home")
    value = command_line if command_line else ini_value
    if not isinstance(value, str) or not value:
        return None
    return Path(value)


def _allow_network(config: pytest.Config, args: list[str]) -> bool:
    """Resolve the command-line or ini network-storage opt-in.

    Parameters:
        config: pytest.Config containing parsed startup options.
        args: list[str] containing pytest command-line arguments.

    Returns:
        bool indicating whether explicit network storage is accepted.
    """

    if "--allow-network-airflow-home" in args:
        return True
    ini_value: object = config.getini("allow_network_airflow_home")
    if not isinstance(ini_value, bool):
        raise pytest.UsageError("Ini option `allow_network_airflow_home` must be a boolean")
    return ini_value


def _db_backend(config: pytest.Config, args: list[str]) -> DbBackend:
    """Resolve the command-line or ini metadata database backend.

    Parameters:
        config: pytest.Config containing parsed startup options.
        args: list[str] containing pytest command-line arguments.

    Returns:
        DbBackend selecting the metadata database backend.

    Raises:
        pytest.UsageError: The selected backend is not a supported value.
    """

    command_line = _argument_value(args, "--airflow-db-backend")
    ini_value: object = config.getini("airflow_db_backend")
    value = command_line if command_line else ini_value
    if not isinstance(value, str) or not value:
        return DbBackend.SQLITE
    try:
        return DbBackend(value)
    except ValueError as error:
        raise pytest.UsageError(
            f"Ini/option `airflow_db_backend` must be `sqlite` or `postgres`: '{value}'"
        ) from error


def _worker_env_drift_policy(config: pytest.Config) -> WorkerEnvDriftPolicy:
    """Resolve what a worker-shaped process does about a drifted inherited environment.

    Ini-only by design: this selects a mode a project adopts deliberately for every run,
    not a one-off local escape, and the value has to reach an xdist worker, which parses
    the same configuration file rather than the controller's command line.

    Parameters:
        config: pytest.Config containing parsed ini values.

    Returns:
        WorkerEnvDriftPolicy selecting the response to environment drift.

    Raises:
        pytest.UsageError: The configured value is not a supported policy.
    """

    value: object = config.getini(WORKER_ENV_DRIFT_INI)
    if isinstance(value, str) and not value:
        return WorkerEnvDriftPolicy.ERROR
    try:
        return WorkerEnvDriftPolicy(value)
    except ValueError as error:
        raise pytest.UsageError(
            f"Ini option `{WORKER_ENV_DRIFT_INI}` must be `error` or `repair`: '{value}'"
        ) from error


def _local_settings_module(config: pytest.Config) -> str | None:
    """Read and shape-validate the ini-configured cluster-policy module, if any.

    Only the syntactic shape is checked here: bootstrap runs before pytest has loaded
    any conftest, so a legitimate project-root module is not yet importable and cannot
    be resolved yet (see ``resolve_local_settings_module``, called later from
    ``validate_configure``).

    Parameters:
        config: pytest.Config containing parsed startup options.

    Returns:
        str | None containing a shape-validated dotted module path.

    Raises:
        pytest.UsageError: The configured value is not shaped like a dotted module path.
    """

    value = _ini_string(config, "airflow_local_settings")
    if not value:
        return None
    validate_local_settings_module_shape(value)
    return value


def _ini_string(config: pytest.Config, name: str) -> str:
    """Read one plain string ini value, defaulting to the empty string.

    Every ini this reads is declared with `addini(..., default="")` and no `type=`, so
    a `.ini`/`setup.cfg`/`tox.ini` source always yields a string; a `pyproject.toml`
    `[tool.pytest.ini_options]` table can still supply a non-string value directly, so
    the malformed case is real and, matching ``_local_settings_module``'s own use of
    this helper, is treated as unset rather than rejected.

    Parameters:
        config: pytest.Config containing parsed ini values.
        name: str naming a string-typed ini option.

    Returns:
        str containing the ini value, or `""` when unset or malformed.
    """

    value: object = config.getini(name)
    return value if isinstance(value, str) else ""


def _plugins_source(config: pytest.Config) -> Path | None:
    """Resolve the ini-configured user plugins directory, if any.

    A relative value is anchored to ``config.rootpath``, matching normal pytest
    configuration-file semantics and the same convention already used by
    ``airflow_dags_folder``, ``airflow_collect_dags_folder``, ``airflow_environments``,
    and ``airflow_dag_snapshot_dir`` -- not to the process's current working directory,
    which would otherwise silently vary with the invocation directory and, since a
    relative symlink target resolves relative to the symlink's own directory rather than
    the CWD, would create dangling links pointing nowhere near the configured source.

    Parameters:
        config: pytest.Config containing parsed startup options.

    Returns:
        pathlib.Path | None containing the configured source directory.
    """

    value = _ini_string(config, "airflow_plugins_folder")
    if not value:
        return None
    path = Path(value)
    return path if path.is_absolute() else config.rootpath / path


def _populate_plugins_folder(plugins_folder: Path, source: Path | None) -> None:
    """Create the run's plugins directory, optionally linking in a user directory's entries.

    Each entry of ``source`` is symlinked individually rather than symlinking
    ``plugins_folder`` itself to ``source``: edits to an existing entry stay live either
    way, but linking per-entry also lets the user add or remove plugin sources between
    runs without this plugin's own listing going stale.

    Parameters:
        plugins_folder: pathlib.Path receiving the run's plugins directory.
        source: pathlib.Path | None naming a user plugins directory to link from.

    Raises:
        pytest.UsageError: The configured source does not exist or is not a directory.
    """

    plugins_folder.mkdir()
    if source is None:
        return
    if not source.is_dir():
        raise pytest.UsageError(f"Ini `airflow_plugins_folder` must name a directory: '{source}'")
    for entry in source.iterdir():
        (plugins_folder / entry.name).symlink_to(entry, target_is_directory=entry.is_dir())


def _candidate_path(args: list[str]) -> Path | None:
    """Resolve pytest's temporary-storage candidate without constructing fixtures.

    Parameters:
        args: list[str] containing pytest command-line arguments.

    Returns:
        pathlib.Path | None containing a caller-selected candidate.
    """

    basetemp = _argument_value(args, "--basetemp")
    if basetemp:
        return Path(basetemp).parent
    tmpdir = os.environ.get("TMPDIR")
    return Path(tmpdir) if tmpdir else None


def _owner_state(config: pytest.Config, args: list[str]) -> BootstrapState:
    """Create controller-owned storage, configuration, and cleanup.

    Parameters:
        config: pytest.Config receiving owner cleanup registration.
        args: list[str] containing pytest command-line arguments.

    Returns:
        BootstrapState containing the new run state.

    Raises:
        pytest.UsageError: Storage selection or artifact creation fails.
    """

    backend = _db_backend(config, args)
    user_module = _local_settings_module(config)
    plugins_source = _plugins_source(config)
    executor = _ini_string(config, "airflow_executor")
    xcom_backend = _ini_string(config, "airflow_xcom_backend")
    secrets_backend = _ini_string(config, "airflow_secrets_backend")
    secrets_backend_kwargs = _ini_string(config, "airflow_secrets_backend_kwargs")
    provisioner = select_provisioner(backend)
    try:
        location = locate_storage(
            explicit=_option_path(config, args),
            candidate=_candidate_path(args),
            allow_network=_allow_network(config, args),
        )
    except (FileNotFoundError, OSError, ValueError) as error:
        raise pytest.UsageError(f"Could not create isolated Airflow storage: {error}") from error

    root = location.path
    # `AIRFLOW__CORE__EXECUTOR` is deliberately absent from `_environment_names()` (see
    # that function's docstring) so an ambient value survives bootstrap unscrubbed -- but
    # an ini-configured `state.executor` above still overwrites it via
    # `_install_environment`'s unconditional `os.environ.update`. Its pre-bootstrap value
    # must be snapshotted here regardless, or `cleanup()` below has nothing to restore it
    # from, even though the name stays out of the scrub set.
    environment_names = set(_environment_names())
    original_environment = {
        name: os.environ.get(name) for name in (*environment_names, EXECUTOR_ENVIRONMENT_VARIABLE)
    }
    cleaned = False

    def cleanup(retain: bool | None = None) -> None:
        """Restore the environment and remove the plugin-created run directory.

        ``provisioner.stop()`` runs unconditionally on every retention policy: a kept
        run directory must never imply a surviving testcontainers Postgres container.
        Only the ``rmtree`` is conditional.

        The registered ``config.add_cleanup`` callback is invoked with no arguments and
        has no view of the session outcome, so the decision is read back off the config
        stash that ``plugin.pytest_configure`` and ``plugin.pytest_sessionfinish`` wrote
        (see ``_airflow_home.retain_airflow_home``). The provisioning-failure path below
        passes the decision explicitly instead.

        A kept directory is announced on ``stderr`` unless a terminal summary already
        named it, because this callback also runs on the paths where the session died
        before either terminal channel could report anything.

        Parameters:
            retain: bool | None keeping the run directory on disk when true, or
                ``None`` to resolve the configured retention policy.
        """

        nonlocal cleaned
        if cleaned:
            return
        cleaned = True
        if retain is None:
            retain = retain_airflow_home(config)
        try:
            provisioner.stop()
        finally:
            for name, value in original_environment.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
            if retain:
                # Announced first so its "N other retained roots" count reads the
                # pre-existing siblings only -- `root` itself is not yet marked, which
                # keeps this line's count consistent with `terminal_summary`'s, computed
                # earlier from the same unmarked state. Pruning runs last, after marking,
                # so it always keeps this run's own root (the newest by construction).
                announce_retained_root(config, root, str(location.reason))
                mark_root_retained(root)
                prune_retained_roots(root.parent, keep=retention_count(config))
            else:
                shutil.rmtree(root, ignore_errors=True)

    config.add_cleanup(cleanup)
    try:
        dags_folder = root / "dags"
        logs_folder = root / "logs"
        plugins_folder = root / "plugins"
        database_path = root / "airflow.db"
        password_file = root / "simple_auth_manager_passwords.json"
        config_path = root / "airflow.cfg"
        settings_path = local_settings_path(root)
        dags_folder.mkdir()
        logs_folder.mkdir()
        _populate_plugins_folder(plugins_folder, plugins_source)
        password_file.write_text(PASSWORDS, encoding="utf-8")
        password_file.chmod(0o600)
        write_local_settings(settings_path, user_module=user_module)
        database_name = f"airflow_test_{secrets.token_hex(8)}"
        sql_alchemy_conn = provisioner.start(
            database_path=database_path, database_name=database_name
        )
        # Best-effort classification on purpose: bootstrap must never import Airflow,
        # and `resolve_capabilities()` remains the authority that rejects corrupt or
        # Airflow-free environments once a test actually needs Airflow.
        family = installed_family() or AirflowFamily.V3
        state = BootstrapState(
            version=STATE_VERSION,
            owner_pid=os.getpid(),
            root=root,
            dags_folder=dags_folder,
            logs_folder=logs_folder,
            database_path=database_path,
            password_file=password_file,
            config_path=config_path,
            plugins_folder=plugins_folder,
            jwt_secret=secrets.token_urlsafe(48),
            fernet_key=generate_fernet_key(),
            storage_reason=str(location.reason),
            network_storage=location.network,
            sql_alchemy_conn=sql_alchemy_conn,
            db_backend=str(backend),
            family=family.value,
            executor=executor,
            xcom_backend=xcom_backend,
            secrets_backend=secrets_backend,
            secrets_backend_kwargs=secrets_backend_kwargs,
        )
        write_airflow_config(
            config_path,
            dags_folder=dags_folder,
            logs_folder=logs_folder,
            sql_alchemy_conn=sql_alchemy_conn,
            password_file=password_file,
            jwt_secret=state.jwt_secret,
            fernet_key=state.fernet_key,
            family=family,
            plugins_folder=plugins_folder,
            executor=executor,
            xcom_backend=xcom_backend,
            secrets_backend=secrets_backend,
            secrets_backend_kwargs=secrets_backend_kwargs,
        )
    except pytest.UsageError:
        # `PostgresProvisioner.start` raises this directly with its own actionable
        # message (absent Docker daemon, a failed image pull), so it must not be
        # rewrapped -- but it still has to clean up, and `pytest.UsageError` is not a
        # subclass of either type below.
        cleanup(retain=False)
        raise
    except (OSError, ValueError) as error:
        # Never retained, whatever the policy says: this is a half-provisioned root, not
        # a failed test run, and the session dies here before any header or terminal
        # summary could tell the user where the leftovers went.
        cleanup(retain=False)
        raise pytest.UsageError(
            f"Could not provision isolated Airflow storage: {error}"
        ) from error
    _install_environment(state)
    return state


def _environment_names() -> tuple[str, ...]:
    """List every environment variable owned during bootstrap.

    `AIRFLOW__CORE__EXECUTOR` is deliberately NOT owned: the V2 branch sets it (so the
    assignment overwrites any ambient value there), but on 3.x an ambient executor
    choice is legitimate consumer configuration and must survive bootstrap unscrubbed;
    the same holds for an ini-configured `state.executor`, which reuses this name. The
    other three optional-field variables have no such ambient-survival precedent to
    respect, so they ARE owned: a prior run's `airflow_xcom_backend` (etc.) must not
    leak into a run whose ini no longer configures it.

    Returns:
        tuple[str, ...] containing Airflow and handoff variable names.
    """

    return (
        "AIRFLOW_HOME",
        "AIRFLOW_CONFIG",
        "AIRFLOW__CORE__DAGS_FOLDER",
        "AIRFLOW__CORE__PLUGINS_FOLDER",
        "AIRFLOW__CORE__UNIT_TEST_MODE",
        "AIRFLOW__CORE__LOAD_EXAMPLES",
        "AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT",
        "AIRFLOW__CORE__AUTH_MANAGER",
        "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS",
        "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE",
        SQL_ALCHEMY_CONN_ENVIRONMENT_VARIABLE,
        SQL_ALCHEMY_POOL_ENABLED_ENVIRONMENT_VARIABLE,
        "AIRFLOW__CORE__XCOM_BACKEND",
        "AIRFLOW__SECRETS__BACKEND",
        "AIRFLOW__SECRETS__BACKEND_KWARGS",
        "AIRFLOW__LOGGING__BASE_LOG_FOLDER",
        "AIRFLOW__API_AUTH__JWT_SECRET",
        "AIRFLOW__WEBSERVER__SECRET_KEY",
        "AIRFLOW__CORE__FERNET_KEY",
        STATE_ENVIRONMENT_VARIABLE,
    )


def _repair_worker_environment(
    config: pytest.Config,
    expected_environment: dict[str, str],
    mismatched: list[str],
) -> None:
    """Re-install this run's Airflow variables over a drifted inherited environment.

    What this promises, precisely: the process is put back into the state its controller
    was in at the *same* point in its own lifecycle -- bootstrap finished, no conftest
    imported yet. It does not promise that the drift stays repaired. Whatever mutated the
    environment on the controller almost always does so in this process too (an import-time
    ``os.environ`` write in a conftest-loaded plugin runs once per process), so the
    variables are clobbered again a moment later, exactly as they are on the controller.

    That symmetry is the whole point of the mode: a parallel run ends up behaving like the
    serial run that already worked, rather than aborting every worker. This plugin owns the
    environment through bootstrap and makes no claim over it afterwards, so a consumer
    opting in is accepting that their own harness, not this one, decides what Airflow reads.

    Parameters:
        config: pytest.Config whose stash carries the repaired names to `pytest_configure`.
        expected_environment: dict[str, str] containing this run's Airflow variables.
        mismatched: list[str] naming the drifted variables, sorted.
    """

    os.environ.update(expected_environment)
    config.stash[WORKER_ENV_REPAIRED_KEY] = tuple(mismatched)


def warn_if_worker_env_repaired(config: pytest.Config) -> None:
    """Warn once, at configure time, that a drifted inherited environment was repaired.

    A bare ``warnings.warn`` from a plugin hook is not captured by pytest's warnings
    machinery, and the repair itself happens during the initial parse, long before a
    warnings context exists; ``issue_config_time_warning`` is the documented seam, and
    xdist relays the resulting ``pytest_warning_recorded`` from the worker that repaired
    to the controller's summary.

    Parameters:
        config: pytest.Config for the active test session.
    """

    repaired = config.stash.get(WORKER_ENV_REPAIRED_KEY, ())
    if not repaired:
        return
    names = ", ".join(f"`{name}`" for name in repaired)
    config.issue_config_time_warning(
        WorkerEnvironmentDriftWarning(
            f"Re-installed {len(repaired)} inherited Airflow variable(s) something had already "
            f"mutated: {names}. `{WORKER_ENV_DRIFT_INI} = repair` keeps the run alive, but "
            "whatever mutated them will mutate them again in this process; isolation past "
            "bootstrap is your harness's responsibility."
        ),
        2,
    )


def load_initial_state(config: pytest.Config, args: list[str]) -> BootstrapState:
    """Create owner state or load state inherited by a worker-shaped child process.

    Two process kinds inherit rather than bootstrap: a local xdist worker, and the
    one-shot child an `airflow_isolated` batch spawns -- structurally an xdist worker
    of one, reusing the identical environment channel (see `isolated.py`).

    Drift between the inherited environment and the inherited state is normally fatal,
    because it means something outside this plugin now owns variables the run depends on.
    The `airflow_worker_env_drift` ini option selects the other answer -- see
    ``_repair_worker_environment`` for what coexistence actually promises.

    Parameters:
        config: pytest.Config active during initial conftest loading.
        args: list[str] containing pytest command-line arguments.

    Returns:
        BootstrapState containing this process's run state.

    Raises:
        pytest.UsageError: Airflow was imported too early, state is invalid, or the
            inherited environment drifted under the default `error` policy.
    """

    if "airflow" in sys.modules:
        raise pytest.UsageError(
            "Airflow was imported before pytest-airflow-in-a-box could configure it. Remove the "
            "early import or disable the importing pytest plugin."
        )
    if os.environ.get(XDIST_WORKER_ENVIRONMENT_VARIABLE):
        role = "local xdist worker"
    elif os.environ.get(ISOLATED_WORKER_ENVIRONMENT_VARIABLE):
        role = "isolated child"
    else:
        return _owner_state(config, args)
    state = _state_from_environment(role)
    expected_environment = _environment(state)
    mismatched = sorted(
        name for name, value in expected_environment.items() if os.environ.get(name) != value
    )
    if EXECUTOR_ENVIRONMENT_VARIABLE in mismatched:
        # Deferred: `ini_config` imports this module.
        from pytest_airflow_in_a_box.ini_config import parse_ini_overrides

        # The controller applied `airflow_config` on top of bootstrap, and the executor is
        # the one variable both set, so inheriting the declared override is not drift.
        declared = parse_ini_overrides(config).get(("core", "executor"))
        if declared is not None and os.environ.get(EXECUTOR_ENVIRONMENT_VARIABLE) == declared:
            mismatched.remove(EXECUTOR_ENVIRONMENT_VARIABLE)
    if mismatched:
        # Resolved only on the drift path: a healthy run must not be aborted by a
        # malformed value for an option that would never have been consulted.
        if _worker_env_drift_policy(config) is WorkerEnvDriftPolicy.REPAIR:
            _repair_worker_environment(config, expected_environment, mismatched)
        else:
            names = ", ".join(f"`{name}`" for name in mismatched)
            raise pytest.UsageError(
                f"Inherited Airflow environment for the {role} disagrees with state: {names} -- "
                "another pytest plugin or conftest likely mutated `AIRFLOW__*` after bootstrap "
                "exported it, and a module-scope `os.environ` write is the usual suspect. Set "
                f"the `{WORKER_ENV_DRIFT_INI} = repair` ini option to re-install this run's "
                "values and continue."
            )
    return state


def get_bootstrap_state(config: pytest.Config) -> BootstrapState:
    """Return typed bootstrap state stored on a pytest configuration.

    Parameters:
        config: pytest.Config containing plugin state.

    Returns:
        BootstrapState containing the active run state.

    Raises:
        pytest.UsageError: Bootstrap state is unavailable.
    """

    try:
        return config.stash[STATE_KEY]
    except KeyError as error:
        raise pytest.UsageError("Airflow bootstrap state is unavailable") from error


def configure_node(node: XdistNode) -> None:
    """Validate a local popen gateway and send primitive state to its worker.

    Parameters:
        node: XdistNode representing one worker controller.

    Raises:
        pytest.UsageError: The worker uses a remote gateway.
    """

    if node.gateway.spec.popen is not True:
        raise pytest.UsageError(
            "Remote xdist gateways are unsupported; use local popen workers: "
            f"'{node.gateway.spec}'"
        )
    node.workerinput[WORKER_INPUT_KEY] = get_bootstrap_state(node.config).to_payload()


def validate_configure(config: pytest.Config) -> None:
    """Finalize local-settings checks, then validate workerinput against inherited state.

    The collision guard and ini-configured module resolution run here rather than during
    bootstrap: pytest has not loaded any conftest yet at bootstrap time (bootstrap runs
    from ``pytest_load_initial_conftests``, which fires before pytest's own conftest
    loading -- see ``bootstrap.load_initial_state``), so a project-root module is not
    yet on ``sys.path`` and would be missed or wrongly rejected. By ``pytest_configure``,
    which is where this runs, pytest's own conftest loading has already made the project
    importable. Owner-only: an xdist worker inherits the controller's already-validated
    state and never bootstraps its own.

    Parameters:
        config: pytest.Config containing stashed and optional xdist state.

    Raises:
        pytest.UsageError: A foreign `airflow_local_settings` module would resolve ahead
            of this run's own, the configured module cannot be resolved, or worker state
            is absent, malformed, stale, or inconsistent.
    """

    state = get_bootstrap_state(config)
    if not isinstance(config, XdistWorkerConfig):
        check_local_settings_collision(local_settings_path(state.root))
        user_module: object = config.getini("airflow_local_settings")
        if isinstance(user_module, str) and user_module:
            resolve_local_settings_module(user_module)
        return
    payload = config.workerinput.get(WORKER_INPUT_KEY)
    try:
        worker_state = _state_from_payload(payload, validate_files=True)
    except ValueError as error:
        raise pytest.UsageError(
            f"Invalid controller bootstrap state in workerinput: {error}"
        ) from error
    if worker_state != state:
        raise pytest.UsageError("xdist workerinput bootstrap state differs from inherited state")


__all__ = (
    "ISOLATED_WORKER_ENVIRONMENT_VARIABLE",
    "STATE_ENVIRONMENT_VARIABLE",
    "WORKER_ENV_DRIFT_INI",
    "BootstrapState",
    "WorkerEnvDriftPolicy",
    "WorkerEnvironmentDriftWarning",
    "configure_node",
    "get_bootstrap_state",
    "load_initial_state",
    "validate_configure",
    "warn_if_worker_env_repaired",
)
