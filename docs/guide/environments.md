# Environment, state, API, and xdist

`painbox` isolates Apache Airflow before your `conftest.py` or tests import `airflow`. Every session receives a dedicated `AIRFLOW_HOME`, a disposable metadata database, and per-run encryption and auth secrets, then tears them down when pytest exits.

This guide covers how to configure that environment, seed state, choose a metadata database, capture logs, call the live Airflow 3 REST API, and run tests in parallel with `pytest-xdist`. For exhaustive option, fixture, and API tables, see [CLI and INI options](../reference/cli-and-ini.md), [Fixtures](../reference/fixtures.md), and [Python API and matchers](../reference/python-api.md).

## Isolated `AIRFLOW_HOME`

Before pytest loads consumer `conftest.py` files (`pytest_load_initial_conftests`), `painbox` creates a fresh `painbox-*` directory containing `airflow.cfg`, `config/airflow_local_settings.py`, `dags/`, `logs/`, `plugins/`, `simple_auth_manager_passwords.json`, and (on SQLite) `airflow.db`, and exports the corresponding `AIRFLOW_HOME` and `AIRFLOW__*` environment variables. A session header line reports the resolved root, storage rung, and database backend:

```text
painbox: AIRFLOW_HOME=/dev/shm/painbox-a1b2c3 (storage: shared-memory, db: sqlite)
```

### Storage location ladder

SQLite locks poorly on network filesystems, so `painbox` picks the first writable verified-local base in this order:

1. **Explicit override (`explicit`)** -- `--airflow-home=PATH` or `airflow_home = PATH` in pytest config. Fails if the directory does not exist, is not writable, or sits on a network or unknown filesystem (pass `--allow-network-airflow-home` or `allow_network_airflow_home = true` to accept network storage explicitly).
2. **Caller temp (`caller-temp`)** -- the parent of `--basetemp` when passed, otherwise `$TMPDIR`.
3. **Shared memory (`shared-memory`)** -- `/dev/shm` on non-Windows hosts when it is a writable `tmpfs` with at least `512 MiB` free.
4. **System temp (`system-temp`)** -- `tempfile.gettempdir()` when it resolves to a verified local filesystem.
5. **Network fallback (`writable-fallback`)** -- if no verified local candidate exists, `painbox` falls back to a writable network or unknown candidate and emits `StorageFallbackWarning`.

### Failure retention

By default, `painbox` removes the isolated `AIRFLOW_HOME` on clean runs (`OK` and `NO_TESTS_COLLECTED`) and retains it when a started session fails, is interrupted, or hits an internal error. Retained directories are marked with a `.retained` sentinel and announced in the terminal summary (or on `stderr` if pytest exits before the summary hook).

Retention is controlled by two paired CLI/INI settings:

- `--airflow-home-retention` / `airflow_home_retention_policy` -- `failed` (default), `all`, or `none`.
- `--airflow-home-retention-count` / `airflow_home_retention_count` -- positive integer cap on retained roots per storage base (default: `3`). Older `.retained` directories owned by the current user are pruned automatically without touching in-flight runs.

On Linux, when a failed run lands on `/dev/shm`, `painbox` warns that the retained directory consumes RAM until pruned or removed; pass `--airflow-home=/tmp` to place retained runs on disk instead. Note that retention only preserves the `AIRFLOW_HOME` directory -- a Postgres container provisioned via `--airflow-db-backend=postgres` is still stopped unconditionally on teardown.

## Overriding Airflow configuration

Choose the narrowest scope that matches when Airflow reads the option:

### 1. Process-wide pre-import INI (`airflow_config`)

Use the `airflow_config` INI line list in `pyproject.toml` for repository-wide defaults and import-time backends that must be set before any `conftest.py` or Dag file imports `airflow`:

```toml
[tool.pytest.ini_options]
airflow_config = [
    "core.dag_ignore_file_syntax = glob",
    "core.executor = LocalExecutor",
    "core.xcom_backend = my_project.xcom.CustomXComBackend",
    "secrets.backend = my_project.secrets.CustomSecretsBackend",
    "secrets.backend_kwargs = {\"prefix\": \"ci\"}",
]
```

Each line follows `section.key = value` and is exported as `AIRFLOW__SECTION__KEY` immediately after bootstrap on both the controller and xdist workers, then restored on shutdown. Early backends (`core.executor`, `core.xcom_backend`, `secrets.backend`, `secrets.backend_kwargs`) are intentionally permitted here; bootstrap-owned variables (the 14 `AIRFLOW__*` variables `painbox` manages for isolation) are rejected. See [CLI and INI options](../reference/cli-and-ini.md) for the exact line grammar, the 14-variable denylist, and the smoke-mode `core.dagbag_import_timeout` rule.

### 2. Session-wide fixture (`airflow_configure`)

Use the session-scoped `airflow_configure` fixture when an override depends on runtime values that a static INI file cannot express (for example, a directory from `tmp_path_factory` or a dynamically allocated port):

```python
from pathlib import Path

import pytest

from painbox.types import AirflowConfigure


@pytest.fixture(scope="session", autouse=True)
def configure_audit_dir(
    airflow_configure: AirflowConfigure,
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    audit_dir = tmp_path_factory.mktemp("audit")
    airflow_configure(
        overrides={("core", "parallelism"): "8"},
        env={"AUDIT_OUTPUT_DIR": str(audit_dir)},
        refresh_settings=False,
    )
    return audit_dir
```

Every call pushes onto a session-lifetime `ExitStack` and unwinds in LIFO order at session teardown. Pass `refresh_settings=True` (default `False`) only when overriding options cached on `airflow.settings` at import time (such as `core.dags_folder` or `core.plugins_folder`).

Because `dag_bag` parses once per worker process and caches the result, an `autouse=True` session fixture in a subdirectory `conftest.py` will not precede a `dag_bag` parse triggered by an earlier test outside that directory. For configuration that must unconditionally precede every Dag parse, use the `airflow_config` INI option.

### 3. Per-test context manager and decorator (`airflow_config`)

For a single test, import `airflow_config` from `painbox.config`. It works as both a context manager and a decorator, accepts `overrides` (`Mapping[tuple[str, str], str | None]`), `env` (`Mapping[str, str | None]`), and `refresh_settings: bool = False`, and restores every variable exactly on exit (deleting names that were previously absent):

```python
import os

from airflow.configuration import conf

from painbox.config import airflow_config


@airflow_config(
    {("core", "default_task_retries"): "3"},
    env={"FEATURE_FLAG": "enabled", "UNWANTED_VAR": None},
)
def test_retries_and_env() -> None:
    assert conf.getint("core", "default_task_retries") == 3
    assert os.environ["FEATURE_FLAG"] == "enabled"
    assert "UNWANTED_VAR" not in os.environ


def test_context_manager_unset_falls_back() -> None:
    with airflow_config({("core", "parallelism"): None}):
        assert conf.getint("core", "parallelism") > 0
```

Passing `None` as a value removes that environment variable for the duration of the block so Airflow falls back to `airflow.cfg` and its own defaults. Names in `env` must not start with `AIRFLOW__`; pass Airflow options through `overrides`.

### 4. Composing cluster policies (`airflow_local_settings`)

`painbox` generates `AIRFLOW_HOME/config/airflow_local_settings.py` to install its SQLite engine tuning. If your repository has a bare `airflow_local_settings.py` on `sys.path` (such as at the repository root), `painbox` fails loudly at configure time rather than silently losing its engine tuning.

To run your own cluster policies alongside `painbox`'s tuning, place them in a regular importable module and point the `airflow_local_settings` INI option at its dotted module path:

```toml
[tool.pytest.ini_options]
airflow_local_settings = "my_project.cluster_policies"
```

`painbox` composes your module's `__all__` (or every non-dunder attribute when `__all__` is absent) into its generated `airflow_local_settings.py` while keeping `create_metadata_engine` protected. For per-test policies on Airflow 3, prefer `airflow_components.policy(...)` as described in [Custom components and plugins](custom-components.md).

## Seeding Variables and Connections

For DB-free task tests with `run_task`, `render_task`, or `task_context`, pass `variables=` and `connections=` directly to the fixture call (see [Testing tasks and Dags](fidelity-ladder.md)). For database-backed tests, use `airflow_variables` and `airflow_connections`:

```python
from airflow.sdk import Connection, Variable

from painbox.types import AirflowConnections, AirflowVariables


def test_seeded_metastore_rows(
    airflow_variables: AirflowVariables,
    airflow_connections: AirflowConnections,
    airflow_parse_secrets: None,
) -> None:
    airflow_variables({"pipeline_env": "staging"})
    airflow_connections(
        {
            "warehouse_db": {
                "conn_type": "postgres",
                "host": "127.0.0.1",
                "port": 5432,
                "schema": "analytics",
                "extra": '{"sslmode": "disable"}',
            }
        }
    )

    assert Variable.get("pipeline_env") == "staging"
    conn = Connection.get("warehouse_db")
    assert conn.host == "127.0.0.1"
```

On Airflow 2.x, import `Variable` from `airflow.models.variable` and `Connection` from `airflow.models.connection` (calling `Connection.get_connection_from_secrets("warehouse_db")`).

Key guarantees and constraints:

- **Committed rows, owned teardown.** Both fixtures commit real ORM rows so every reader in the process (operators, hooks, Airflow's metastore backend, and the `api_client` subprocess) sees them. Teardown deletes only the exact `(id, key)` or `(id, conn_id)` pairs that test inserted.
- **Refuses collisions and env shadowing.** Seeding fails loudly if a row with the same key or `conn_id` already exists in the metastore, or if `AIRFLOW_VAR_<KEY>` / `AIRFLOW_CONN_<CONN_ID>` is set in `os.environ` (because Airflow's environment secrets backend outranks the metastore). See [Fixtures](../reference/fixtures.md) for the exact 8 supported `CONNECTION_FIELDS` (`conn_type`, `description`, `extra`, `host`, `login`, `password`, `port`, `schema`).
- **Environment overrides as an alternative.** When you want a cheap, process-local override without touching the database, set `AIRFLOW_VAR_*` or `AIRFLOW_CONN_*` via `painbox.config.airflow_config(env={...})` (not the `airflow_config` INI option, which only exports `AIRFLOW__SECTION__KEY` configuration variables) instead of seeding metastore rows.
- **`airflow_parse_secrets` outside Dag parses.** On Airflow 3, `dag_bag`, `dag_corpus`, and the smoke catalog automatically install a parse-time metastore shim for top-level `Variable.get` / `Connection.get` calls (governed by `--airflow-parse-secrets=metastore|off`, default `metastore`). Request `airflow_parse_secrets` when calling `Variable.get` or `Connection.get` directly in a test body or inside `with dag_maker(...)`. It is a no-op on Airflow 2 and under `--airflow-parse-secrets=off`.
- **Avoid the `dag_bag` setup-order trap.** `dag_bag` is session-scoped while `airflow_variables` and `airflow_connections` are function-scoped. Pytest instantiates session-scoped fixtures before function-scoped ones, so seeding inside a test that also requests `dag_bag` happens *after* `dag_bag` has already parsed the Dag folder. If top-level Dag code requires Variables or Connections at parse time, either export `AIRFLOW_VAR_*` / `AIRFLOW_CONN_*` in the shell before pytest starts, or call `airflow_configure(env={"AIRFLOW_VAR_...": ..., "AIRFLOW_CONN_...": ...})` inside a session-scoped `autouse=True` fixture in your root `conftest.py` (which runs ahead of `dag_bag`). Do not use the `airflow_config` INI option for this (it only accepts `section.key = value` -> `AIRFLOW__SECTION__KEY`), and do not use the per-test `painbox.config.airflow_config` context manager/decorator (which runs too late for session-scoped `dag_bag`).

## Metadata databases

### Lazy initialization

`painbox` never imports Airflow or runs database migrations unless a collected test requires the metadata database (by requesting a database-backed fixture or carrying `@pytest.mark.db_test` or `@pytest.mark.api_test`). `pytest --collect-only`, pure unit tests, and DB-free `run_task` / `render_task` / `task_context` suites never touch SQLite.

### SQLite (default) vs Postgres

By default, `painbox` runs against a WAL-tuned SQLite file inside `AIRFLOW_HOME` (`journal_mode = WAL`, `synchronous = OFF`, `temp_store = MEMORY`, `busy_timeout = 30000`, `page_size = 8192`, with host-scaled `mmap_size` and `cache_size`).

To exercise real Postgres behavior -- including foreign-key enforcement and Postgres-specific SQL -- install the `postgres` extra (published on PyPI as `pytest-airflow-in-a-box`) with a running Docker daemon:

```console
uv add --dev "pytest-airflow-in-a-box[airflow3,postgres]"
pytest --airflow-db-backend=postgres
```

Or configure `airflow_db_backend = "postgres"` in `pyproject.toml`. `painbox` starts one disposable `postgres:16-alpine` container per session via `testcontainers`, disables SQLAlchemy connection pooling (`AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED=False`), shares the URL with xdist workers, and stops the container unconditionally on teardown.

### Rollback `session` vs `clear_db`

- **`session` fixture** -- yields a SQLAlchemy `Session` against the isolated metastore and rolls back uncommitted changes at teardown. Safe for parallel tests.
- **`clear_db` helper** -- `from painbox.db import TableGroup, clear_db` deletes rows across requested table groups (or all 13 `TableGroup`s when `tables=None`), automatically including transitively dependent groups (for example, clearing `TableGroup.RUNS` also clears deadlines and task instances, and clearing `TableGroup.BACKFILL` clears `RUNS` first). `clear_db` is **serial-only**: never call it while parallel xdist workers share the database; use `dag_maker` and `run_dag` for per-Dag cleanup under xdist.

```python
from painbox.db import TableGroup, clear_db


def reset_runs_and_xcoms() -> None:
    clear_db(tables=[TableGroup.RUNS, TableGroup.XCOM])
```

## Capturing task logs

On Airflow 3, Task SDK execution and core components emit structured log events through `structlog`, which does not route through Python's stdlib root logging handlers -- so pytest's built-in `caplog` fixture silently misses those events. Use `cap_structlog` on Airflow 3 instead:

```python
import structlog
from airflow.sdk import task

from painbox.logging import StructlogCapture
from painbox.types import DagMaker


def test_task_emits_structured_log(
    cap_structlog: StructlogCapture,
    dag_maker: DagMaker,
) -> None:
    with dag_maker():

        @task
        def process_batch() -> None:
            structlog.get_logger("etl").warning("batch_truncated", rows=42)

        process_batch()

    dag_maker.run_ti("process_batch")

    assert "batch_truncated" in cap_structlog
    assert {"event": "batch_truncated", "rows": 42, "log_level": "warning"} in cap_structlog
    assert "batch_truncated" in cap_structlog.text
```

`cap_structlog` intercepts mid-test `structlog.configure()` / `configure_once()` calls so Airflow reconfiguration cannot drop the capture processor, and restores the original configuration on teardown. Note that loggers already bound and cached before the fixture starts keep their old processor chain.

On Airflow 2, tasks log through stdlib `logging`, not `structlog`: `cap_structlog` fails with an explanatory message directing you to pytest's built-in `caplog` fixture. (`painbox` also intercepts `logging.config.dictConfig` throughout every session so Airflow's logging setup never detaches pytest's own `caplog` or `--log-file` handlers.)

## Live REST API server (Airflow 3)

`painbox` provides a lazy, session-scoped, per-process Airflow 3 REST API server (`airflow api-server --apps core,execution --workers 1` over `uvicorn`) through `api_server_url`, `api_client`, and `@pytest.mark.api_test`.

Whenever a test requests `api_client` or `api_server_url` or carries `@pytest.mark.api_test`, the autouse `api_base_url` fixture starts the server (if not already running in that process) and temporarily exports `AIRFLOW__API__BASE_URL` for the duration of that test so application code reading `conf.get("api", "base_url")` discovers the live loopback endpoint. Tests without API fixtures or `@pytest.mark.api_test` never start a server.

```python
import pytest
from airflow.configuration import conf
from airflow.providers.standard.operators.empty import EmptyOperator

from painbox.fixtures.api import AirflowApiClient
from painbox.types import DagMaker


@pytest.mark.api_test
def test_dag_visible_over_rest_api(
    api_client: AirflowApiClient,
    api_server_url: str,
    dag_maker: DagMaker,
) -> None:
    with dag_maker(dag_id="orders_api_check"):
        EmptyOperator(task_id="load")

    assert conf.get("api", "base_url") == api_server_url

    response = api_client.get("/api/v2/dags/orders_api_check")
    assert response.status == 200
    assert response.body["dag_id"] == "orders_api_check"
```

`api_client` authenticates automatically against `SimpleAuthManager` (`admin` / `admin`) and returns `ApiResponse(status, body)` for `get`, `post`, `patch`, `delete`, and `request` without raising on HTTP 4xx/5xx statuses. Because `painbox` pins one `AIRFLOW__CORE__FERNET_KEY` per run root, the API server subprocess can decrypt Variables and Connections seeded via `airflow_variables` and `airflow_connections`.

> **Warning:** Do not wrap the first use of `api_client` or `api_server_url` inside `painbox.config.airflow_config(...)`. The API server is a session-scoped subprocess that snapshots `os.environ` at launch, so any temporary override active during that first launch leaks into the server for the rest of the session, and overrides entered *after* launch never reach it.

## Parallel runs with `pytest-xdist`

Install `pytest-xdist` (or the `xdist` extra) and run with `--dist loadgroup`:

```console
pytest -n auto --dist loadgroup
```

### Why `--dist loadgroup` is required

Plain `-n auto` defaults to `--dist load`, where `pytest.mark.xdist_group` markers are inert. Passing `--dist loadgroup` enables two mechanisms:

1. **Smoke, `dag_corpus`, and `dag_bag` co-location.** Under `--dist loadgroup`, `painbox` automatically groups all surviving `dag_corpus` consumers with the smoke catalog (`painbox::dag-corpus`), or groups the smoke catalog with one ungrouped `dag_bag` consumer (`painbox::dag-bag`), or groups the catalog with itself (`painbox::smoke-catalog-fallback`) so the Dag folder is parsed once instead of on every worker. Running `-n auto` without `--dist loadgroup` when both smoke checks and `dag_bag` consumers are present emits `SmokeColocationWarning`.
2. **Contention avoidance for shared identifiers.** All xdist workers share one isolated metadata database. Any tests that reuse the same explicit `dag_id` (including `run_dag` on the same corpus Dag or [`create_task_instance`](../reference/fixtures.md#create_task_instance) with its default `dag_id="dag"`) or the same seeded Variable/Connection key will collide across workers unless you give them unique identifiers or pin them to the same worker:

```python
import pytest

from painbox.types import CreateTaskInstance


@pytest.mark.xdist_group("shared_default_dag")
def test_default_task_instance_one(create_task_instance: CreateTaskInstance) -> None:
    ti = create_task_instance()
    assert ti.dag_id == "dag"


@pytest.mark.xdist_group("shared_default_dag")
def test_default_task_instance_two(create_task_instance: CreateTaskInstance) -> None:
    ti = create_task_instance(state="running")
    assert ti.state == "running"
```

Remote xdist gateways are unsupported -- `painbox` requires local `popen` workers so every worker shares the controller's `AIRFLOW_HOME` and database.

### Automatic per-worker artifact scoping

Under `pytest-xdist` and [`@pytest.mark.airflow_isolated`](../reference/markers.md#airflow_isolated-arguments-and-batching-contract), `painbox` automatically suffixes shared `--log-file`, `COVERAGE_FILE`, and isolated-child `--junit-xml` destinations so parallel workers and child processes do not clobber one another's outputs. See [CLI and INI options](../reference/cli-and-ini.md#companion-pytest-flags) for the exact per-artifact rewrite rules.

### Handling inherited environment drift (`airflow_worker_env_drift`)

Every xdist worker and [`airflow_isolated`](../reference/markers.md#airflow_isolated-arguments-and-batching-contract) child verifies that its inherited `AIRFLOW__*` variables still match the controller's bootstrap state. If another pytest plugin or top-level `conftest.py` mutated `AIRFLOW__*` in `os.environ` after bootstrap, the worker aborts with a `pytest.UsageError` naming the drifted variables (`airflow_worker_env_drift = "error"`, the default).

If you cannot remove the third-party mutation and want parallel runs to match your serial run's behavior, opt into repair mode in `pyproject.toml`:

```toml
[tool.pytest.ini_options]
airflow_worker_env_drift = "repair"
```

Under `repair`, the worker re-installs `painbox`'s bootstrap variables before conftest loading and emits `WorkerEnvironmentDriftWarning` once at configure time. Note that whatever mutated `os.environ` in the controller will normally run again in the worker after bootstrap, so isolation past bootstrap becomes your harness's responsibility.
