# Doctor and troubleshooting

## `--airflow-doctor`

Run `pytest --airflow-doctor` to print a copy-pasteable Markdown diagnostics report and exit `0` without collecting or running tests. It works even when Airflow is missing or incompatible, rendering the exact `INCOMPATIBLE:` reason instead of crashing.

Example output captured on Airflow `3.4.1` / Python `3.14.11`:

```markdown
# painbox diagnostics

## Storage
- Reason: `caller-temp`
- Network filesystem: `False`

## AIRFLOW_HOME and database
- `AIRFLOW_HOME`: `/tmp/painbox-h18s5n2r`
- Backend tier: `sqlite`
- Database URL scheme: `sqlite`

## Airflow config overrides
- No `airflow_config` overrides are declared

## Versions and capabilities
- `painbox`: `0.13.1`
- `pytest`: `9.2.0`
- Python: `3.14.11`
- Apache Airflow: `3.4.1`
- Capability `release`: `3.4.1`
- Capability `family`: `apache-airflow-core`
- Capability `dag_bag_location`: `airflow.dag_processing.dagbag`
- Capability `dag_bag_supports_include_examples`: `False`
- Capability `task_instance_runner`: `airflow.sdk.definitions.dag._run_task`
- Capability `refresh_from_task_supports_dag_run`: `True`
- Capability `startup_details_supports_sentry`: `True`
- Capability `runtime_task_instance_supports_queue`: `True`
- Capability `has_task_sdk`: `True`
- Capability `uses_structlog`: `True`
- Capability `has_dag_versioning`: `True`
- Capability `dagrun_interface`: `logical_date`
- Capability `api_surface`: `airflow api-server`
- Capability `timezone_location`: `airflow.sdk.timezone`
- Capability `secrets_resolution`: `airflow.sdk.execution_time.task_runner.SUPERVISOR_COMMS`
- Capability `max_python`: `unprobed on this family`
- Capability `dag_requires_start_date`: `False`
- Capability `asset_unique_key_location`: `airflow.serialization.definitions.assets`
- Capability `executor_contract`: `3.3`
- Capability `sdk_listener_manager_available`: `True`
- Capability `task_instance_mutation_hook_supports_dag_run`: `True`
- Capability `task_instance_storage`: `per-attempt`
- Capability `mapped_expansion`: `TaskInstance.expand_mapped_task`
- Capability `plugins_manager`: `cached-functions`
- Capability `shared_module_loading`: `duplicated`
- Capability `certification`: `certified`

## Executor
- `core.executor`: `LocalExecutor`

## Migration-strict
- `--airflow-migration-strict`: disabled

## Worker environment drift
- `airflow_worker_env_drift`: `error`

## Dag coverage
- Dag folder: `/tmp/painbox-h18s5n2r/dags` (bootstrap scratch fallback -- neither `--dag-folder` nor `airflow_dags_folder` is configured)
- `pytest-cov`: installed but inactive -- no `--cov` was given, so Dag files are not measured. Pass `--cov=<dag folder> --cov-report=term-missing`

## Per-test selection
- `pytest-testmon`: not requested (or disabled by `--no-testmon`)

## API server
- Not started: this diagnostic run did not request the `api_server_url` fixture. The API server is a lazy, per-process, session-scoped subprocess with no state before a test requests it.
```

### What each section reports

| Section | Checks and special notices |
| --- | --- |
| **Storage** | Reports the storage-ladder rung (`explicit`, `caller-temp`, `shared-memory`, `system-temp`, or `writable-fallback`) and whether network filesystem semantics were detected or assumed. |
| **AIRFLOW_HOME and database** | Reports the disposable `AIRFLOW_HOME`, backend tier (`sqlite` or `postgres`), and URL scheme only (the full SQLAlchemy URL is omitted so Postgres credentials never leak). Note: `--airflow-doctor` discards its own `AIRFLOW_HOME` under the default `failed` policy unless `--airflow-home-retention=all` is passed. |
| **Airflow config overrides** | Lists every `section.key = value` declared in `airflow_config` INI. **Credential redaction**: Any key whose name contains `password`, `secret`, `key`, `token`, `conn`, `url`, or `kwargs` (including `secrets.backend_kwargs`) prints `<redacted, N characters>` instead of the raw value. |
| **Versions and capabilities** | Prints `painbox`, `pytest`, Python, and Airflow versions plus all 26 `AirflowCapabilities` fields. On an uncertified `3.x >= 3.1.0` release (`certification: probed`), appends a `DEGRADED:` notice naming the last certified release and explaining generic sandbox fallback. On an unusable environment, prints `INCOMPATIBLE:` with the full `AirflowCompatibilityError` remedy. |
| **Executor** | Resolves `core.executor` after bootstrap. On Airflow **2.x + SQLite**, flags `INCOMPATIBLE:` when the primary executor is not `SequentialExecutor` or `DebugExecutor` (unless `_AIRFLOW__SKIP_DATABASE_EXECUTOR_COMPATIBILITY_CHECK=1` is set), because Airflow 2.x's `ready_to_reschedule` sensor dependency rejects multi-threaded executors against SQLite. |
| **Migration-strict** | Reports whether `--airflow-migration-strict` is enabled, and flags when it is a no-op off the Airflow 2.x family. |
| **Worker environment drift** | Reports `airflow_worker_env_drift` (`error` or `repair`, warning under `repair` that isolation past bootstrap is not guaranteed). |
| **Dag coverage** | Resolves the effective Dag folder and checks `pytest-cov` without importing it. Flags `NOT MEASURABLE:` when the Dag folder is still the bootstrap scratch fallback, `NOT COVERED:` when the configured Dag folder lies outside every `--cov` source, or warns when `pytest-cov` is absent, inactive, or disabled via `--no-cov`. |
| **Per-test selection** | Checks `pytest-testmon` activation flags. When testmon is requested, prints `SELECTION NOT TRUSTED:` warning that non-function-scoped fixtures (`dag_bag`, `dag_corpus`, and custom session/module fixtures) attribute execution only to the first consumer and can silently under-select tests. |
| **API server** | Confirms no live API server was launched by the diagnostic run (the server starts lazily per worker process only when requested). |

---

## Troubleshooting

### 1. `pytest-xdist` collisions, warnings, and refusals

- **Duplicate `dag_id` raises `ValueError` under `-n`**: On `pytest-xdist` workers, every worker shares one metadata database. Re-using an explicit `dag_id` across tests (including `create_task_instance`'s default `dag_id="dag"` or `run_dag` exercising the same Dag from `dag_bag`) raises `ValueError` or races on teardown.
  - **Fix**: Omit `dag_id` on `dag_maker()` to get a unique derived ID, pass distinct explicit IDs, or mark colliding tests with `@pytest.mark.xdist_group("my_dag")` and run with `--dist loadgroup`.
- **`SmokeColocationWarning` during parallel runs**: Passing `-n auto` without `--dist loadgroup` uses `--dist load`, where `xdist_group` is inert, causing `dag_bag` and `--airflow-smoke` to parse the Dag folder twice. The same warning fires under `--dist loadgroup` if every `dag_bag` or `dag_corpus` consumer already carries an explicit `xdist_group` or is deselected by `-m`.
  - **Fix**: Run `pytest -n auto --dist loadgroup` and leave at least one `dag_bag` / `dag_corpus` consumer ungrouped, or silence with `-W ignore::painbox.smoke.SmokeColocationWarning`.
- **`airflow_isolated` refused under `-n`**: `Marker airflow_isolated is unsupported under pytest-xdist; run marked tests without -n`.
  - **Fix**: Run isolated tests serially in a separate invocation (`pytest -m airflow_isolated`) and exclude them from the parallel pass (`pytest -n auto --dist loadgroup -m "not airflow_isolated"`).
- **Inherited environment drift (`pytest.UsageError` or `WorkerEnvironmentDriftWarning`)**: Another pytest plugin or conftest mutated bootstrap-owned `AIRFLOW__*` variables at import time after bootstrap ran on the controller, so workers inherit mismatched values.
  - **Fix**: Remove the module-scope `os.environ` write and move static settings into the `airflow_config` INI option (see [CLI and INI options](cli-and-ini.md)). If a third-party plugin you cannot change mutates `AIRFLOW__*`, set `airflow_worker_env_drift = "repair"` in `pyproject.toml`; workers will re-install bootstrap values and emit `WorkerEnvironmentDriftWarning`.

### 2. Empty `caplog` on Airflow 3 tasks

- **Symptom**: `caplog.text` or `caplog.records` is empty after executing a task or operator on Airflow 3.
- **Cause**: Airflow 3 emits task and runtime logs through `structlog` rather than Python's stdlib `logging`.
- **Fix**: Request the `cap_structlog` fixture instead (see [Fixtures](fixtures.md#cap_structlog)). Keep using `caplog` on Airflow 2.x (where `cap_structlog` is unavailable).

### 3. Early Airflow import or `airflow_local_settings.py` collision

- **Early import error (`Airflow was imported before painbox could configure it`)**: Something imported `airflow` before `pytest_load_initial_conftests` finished setting `AIRFLOW_HOME` and `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`.
  - **Fix**: Remove top-level `import airflow` statements from plugins loaded ahead of `painbox` (or disable the offending plugin with `-p no:<name>`).
- **Foreign `airflow_local_settings.py` collision (`airflow_local_settings resolves to ...`)**: pytest prepends the project root to `sys.path`, while Airflow appends `<AIRFLOW_HOME>/config` to the end. A project-root `airflow_local_settings.py` would shadow `painbox`'s generated engine-tuning module.
  - **Fix**: Rename or move the project file to a regular package module (for example `myproject/cluster_policies.py`) and point `airflow_local_settings = "myproject.cluster_policies"` in `pyproject.toml`. `painbox` composes your module's exports into its generated `airflow_local_settings.py` while keeping `create_metadata_engine` intact. For per-test policies, use `airflow_components.policy(...)` instead.

### 4. Network filesystem SQLite refusal or `StorageFallbackWarning`

- **Refusal (`Explicit storage path is on a network or unknown filesystem`)**: `--airflow-home` / `airflow_home` points to NFS, CIFS/SMB, 9P, FUSE/sshfs, or an unverified mount where SQLite WAL locking can corrupt the database.
  - **Fix**: Point `--airflow-home` to a local disk or tmpfs directory (such as `/tmp` or `/dev/shm`), or pass `--allow-network-airflow-home` / `allow_network_airflow_home = true` if you accept the risk (or switch to `--airflow-db-backend=postgres`).
- **`StorageFallbackWarning` (`UNSAFE STORAGE FALLBACK`)**: None of the automatic storage-ladder candidates (`--basetemp`/`TMPDIR`, `/dev/shm` with >= 512 MiB free, or `tempfile.gettempdir()`) resolved to a verified writable local filesystem.
  - **Fix**: Set `TMPDIR` or pass `--airflow-home=/path/to/local/dir` pointing to a writable local filesystem. See [Environment, state, API, and xdist](../guide/environments.md) for the full storage ladder.

### 5. Parse-time secrets failing outside `dag_bag` / `dag_corpus`, or fixture-scope ordering

- **Top-level `Variable.get()` / `Connection.get()` fails inside a test or `dag_maker`**: `dag_bag` and `dag_corpus` automatically install the Task SDK parse-time `SUPERVISOR_COMMS` shim during parsing, but calls made directly inside a test body or `with dag_maker(...)` block run outside a `DagBag` parse.
  - **Fix**: Seed the rows with `airflow_variables` / `airflow_connections` and request the `airflow_parse_secrets` fixture (making sure `--airflow-parse-secrets` is not set to `off`).
- **Session-scoped `dag_bag` does not see function-scoped `airflow_variables`**: `dag_bag` is `scope="session"` and parses once before any function-scoped fixture runs, so `airflow_variables` / `airflow_connections` (which are `scope="function"`) run too late to affect a `dag_bag` parse.
  - **Fix**: Move `Variable.get()` / `Connection.get()` lookups out of top-level Dag code into task execution (which `--airflow-smoke`'s `test_no_top_level_variable_access` enforces), or provide parse-time values before `dag_bag` parses -- see [Environment, state, API, and xdist](../guide/environments.md#seeding-variables-and-connections) for exporting `AIRFLOW_VAR_*` / `AIRFLOW_CONN_*` before pytest starts or calling `airflow_configure(env={...})` in a root `conftest.py` session `autouse=True` fixture.

### 6. Airflow `3.4.1` + SQLAlchemy `2.1` `MissingGreenlet` traceback at exit

- **Symptom**: After pytest finishes cleanly (exit status `0`) on Airflow `3.4.1` paired with SQLAlchemy `2.1.x`, Python prints a traceback during interpreter shutdown:

  ```text
  Error in atexit._run_exitfuncs:
  ...
  sqlalchemy.exc.MissingGreenlet: greenlet_spawn has not been called; can't call await_() here. Was IO attempted in an unexpected place?
  ```

- **Cause**: Upstream Airflow's `atexit` handler (`airflow.settings.dispose_orm`) calls `async_engine.sync_engine.dispose()` synchronously during interpreter shutdown; SQLAlchemy `2.1` requires an active greenlet context when disposing async engine connections.
- **Impact and workaround**: The traceback occurs after pytest has already finished and does not change the test outcome or exit code. Pin `sqlalchemy<2.1` (for example via Apache Airflow's constraints file for `3.4.1`) if you need silent shutdown output.
