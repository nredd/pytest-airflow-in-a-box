# CLI and INI options

`painbox` registers its command-line options under the `painbox` pytest option group (`pytest --help`). Where a CLI flag and an INI option are paired, the CLI flag always takes precedence over the INI value. Relative INI paths (`airflow_dags_folder`, `airflow_plugins_folder`) resolve against `config.rootpath`, while a relative `--dag-folder` resolves against the invocation working directory. Prefer `--flag=PATH` syntax (with `=`) for path-valued options pointing outside `rootdir` so pytest's pre-plugin positional path heuristic does not mistake the space-separated path for a test target and hoist `rootdir`.

## All CLI flags and INI options

| CLI flag | INI option | Type / values | Default | Description |
| --- | --- | --- | --- | --- |
| `--dag-folder=PATH` | `airflow_dags_folder` | path string | `<airflow_home>/dags` (empty scratch) | Directory parsed by `dag_bag`, `dag_corpus`, `airflow_dags_folder`, and `--airflow-smoke`. |
| `--airflow-home=PATH` | `airflow_home` | path string | auto (storage ladder) | Base directory under which the disposable `painbox-*` run directory is created. |
| `--allow-network-airflow-home` | `allow_network_airflow_home` | bool | `false` | Allow an explicit `--airflow-home` / `airflow_home` path on a network or unknown filesystem. |
| `--airflow-home-retention=POLICY` | `airflow_home_retention_policy` | `all`, `failed`, `none` | `failed` | Which runs keep the isolated `AIRFLOW_HOME` on disk after teardown. Note the paired INI name ends in `_policy`. |
| `--airflow-home-retention-count=N` | `airflow_home_retention_count` | positive int | `3` | Maximum retained `painbox-*` directories kept per storage base for the current UID; older marked roots are pruned. |
| `--airflow-db-backend=BACKEND` | `airflow_db_backend` | `sqlite`, `postgres` | `sqlite` | Metadata database backend (`postgres` requires the `postgres` extra and Docker). |
| `--airflow-executor-timeout=SECONDS` | `airflow_executor_timeout` | positive float | `300` | Per-task-instance settle timeout in seconds for `run_dag(executor=...)`. |
| `--airflow-parse-secrets=POLICY` | `airflow_parse_secrets` | `metastore`, `off` | `metastore` | Whether top-level `Variable` and `Connection` lookups during Dag parsing resolve against the metadata database (`metastore`) or stay disabled (`off`, keeping `dag_corpus` DB-free). |
| `--airflow-smoke` | `airflow_smoke` | bool | `false` | Enable the bundled zero-boilerplate `smoke` test catalog. |
| `--airflow-migration-strict` | `airflow_migration_strict` | bool | `false` | Promote `RemovedInAirflow3Warning` and `AirflowProviderDeprecationWarning` to runtest-phase errors on Airflow 2.x; emits `MigrationStrictNoOpWarning` off 2.x. |
| `--airflow-baseline-allow-incomplete` | `airflow_baseline_allow_incomplete` | bool | `false` | Accept a `--airflow-baseline` or `--airflow-baseline-xfail` artifact with `complete: false`. |
| `--airflow-doctor` | -- | flag | `false` | Print the one-shot `# painbox diagnostics` report to stdout and exit `0` without collecting or running tests. |
| `--airflow-record=PATH` | -- | path string | unset | Write a schema-version-1 migration outcome artifact JSON file to `PATH` at session finish. |
| `--airflow-baseline=PATH` | -- | path string | unset | Compare live session outcomes against the recorded artifact at `PATH` and print a seven-bucket migration diff summary. |
| `--airflow-baseline-select=MODE` | -- | `passing`, `failing`, `new` | unset | Collect only items matching `MODE` in the baseline artifact. Requires `--airflow-baseline`. |
| `--airflow-baseline-xfail=PATH` | -- | path string | unset | Non-strict `xfail`-mark known regressions (passed in baseline, failed/errored/xfailed in prior-live artifact at `PATH`). Requires `--airflow-baseline`. |
| -- | `airflow_config` | linelist (`section.key = value`) | `[]` | Process-wide Airflow configuration overrides applied during `pytest_load_initial_conftests` (before any consumer conftest imports). See [`airflow_config` INI grammar](#airflow_config-ini-grammar). |
| -- | `airflow_local_settings` | dotted module path | `""` | Dotted module path composed into the generated `airflow_local_settings.py` (preserving `create_metadata_engine`). Validated for syntax at bootstrap and resolved at `pytest_configure`. |
| -- | `airflow_plugins_folder` | path string | `""` | Directory whose top-level entries are symlinked into the run's `plugins/` folder. Must name an existing directory. |
| -- | `airflow_worker_env_drift` | `error`, `repair` | `error` | Response when an xdist worker or `airflow_isolated` child inherits mutated bootstrap `AIRFLOW__*` variables (`repair` re-installs bootstrap values and emits `WorkerEnvironmentDriftWarning`). |
| -- | `airflow_default_filterwarnings` | linelist | 4 bootstrap filters (`DEFAULT_FILTERWARNINGS`) | Warning filters covering the plugin's bootstrap stack: `ignore:No path_separator found in configuration:DeprecationWarning`, `ignore::DeprecationWarning:flask_appbuilder`, `ignore::DeprecationWarning:flask_sqlalchemy`, and `ignore:.*HTTP_422_UNPROCESSABLE_ENTITY.*:DeprecationWarning:starlette`. Prepended ahead of user `filterwarnings`; redefining (even to `[]`) replaces the defaults wholesale. |
| -- | `airflow_dag_parse_timeout` | finite positive float | `"30"` | Per-file Dag parse timeout in seconds; sets `AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT` during smoke/corpus parses and scales smoke item timeouts. |
| -- | `airflow_dag_parse_slowpoke_ratio` | float in `(0, 1]` | `"0.75"` | Fraction of `airflow_dag_parse_timeout` above which a Dag file triggers `SlowDagParseWarning`. |
| -- | `airflow_smoke_disable` | linelist | `[]` | Bundled smoke check names to drop from the catalog (must be a subset of the 7 names in `SMOKE_CATALOG`). |
| -- | `airflow_pools` | linelist (`name = slots`) | `[]` | Pools seeded idempotently before `test_pool_references_exist` runs (`slots` must be a positive integer). |
| -- | `airflow_forbid_top_level_variable_access` | bool | `true` | Enable `test_no_top_level_variable_access` when the smoke catalog is active. |
| -- | `airflow_forbid_top_level_io` | bool | `true` | Enable `test_no_top_level_io` when the smoke catalog is active. |
| -- | `airflow_top_level_io_modules` | linelist | `[]` (uses 19 defaults) | Module prefixes flagged by `test_no_top_level_io`. A non-empty list replaces `DEFAULT_TOP_LEVEL_IO_MODULES` wholesale. |
| -- | `airflow_forbid_catchup` | bool | `false` | Enable `test_forbid_catchup` when the smoke catalog is active. |

## `airflow_config` INI grammar

Declare repo-wide Airflow defaults in `pyproject.toml` (or `pytest.ini`):

```toml
[tool.pytest.ini_options]
airflow_config = [
    "core.executor = LocalExecutor",
    "core.xcom_backend = mypkg.xcom.CustomXComBackend",
    "secrets.backend = mypkg.secrets.CustomSecretsBackend",
    'secrets.backend_kwargs = {"prefix": "test"}',
]
```

Rules:

- **Line format**: `section.key = value`, all on one line (JSON values included). Split on the first `=` for the value and the last `.` for `(section, key)`. Section, key, and value are stripped; an empty value sets `""`.
- **Variable resolution**: Each pair maps to `AIRFLOW__<SECTION>__<KEY>` (dots in `section` become `_`), matching `painbox.config.env_var_name`. Duplicate resolved variable names raise `pytest.UsageError`. Error messages report line numbers and never quote values so credentials do not leak into logs.
- **Allowed early backends**: `core.executor`, `core.xcom_backend`, `secrets.backend`, and `secrets.backend_kwargs` are explicitly permitted here so they take effect before any consumer conftest imports Airflow.
- **Smoke conflict**: Declaring `core.dagbag_import_timeout` while `--airflow-smoke` / `airflow_smoke = true` is active raises `pytest.UsageError` at `pytest_configure`; configure `airflow_dag_parse_timeout` instead.
- **Bootstrap-owned denylist (14 variables)**: Setting any of the 14 `AIRFLOW__*` variables owned by bootstrap (`painbox.ini_config.owned_env_names()`) is rejected with `pytest.UsageError`:
  - `AIRFLOW__API_AUTH__JWT_SECRET`
  - `AIRFLOW__CORE__AUTH_MANAGER`
  - `AIRFLOW__CORE__DAGS_FOLDER` (use `airflow_dags_folder` / `--dag-folder`)
  - `AIRFLOW__CORE__FERNET_KEY`
  - `AIRFLOW__CORE__LOAD_EXAMPLES`
  - `AIRFLOW__CORE__PLUGINS_FOLDER` (use `airflow_plugins_folder`)
  - `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE`
  - `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS`
  - `AIRFLOW__CORE__UNIT_TEST_MODE`
  - `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` (use `airflow_db_backend` / `--airflow-db-backend`)
  - `AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED` (use `airflow_db_backend` / `--airflow-db-backend`)
  - `AIRFLOW__LOGGING__BASE_LOG_FOLDER` (use `airflow_home` / `--airflow-home`)
  - `AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT`
  - `AIRFLOW__WEBSERVER__SECRET_KEY`

## Bundled `--airflow-smoke` check catalog

When `--airflow-smoke` (or `airflow_smoke = true`) is enabled and in scope (arg-less runs, directory positionals, or an explicit `-m` expression mentioning `smoke` that matches a real item; explicit file or node-ID positionals drop the catalog unless `-m` opts in), `painbox` synthesizes items from `painbox.smoke.SMOKE_CATALOG`. Every catalog item carries the `smoke` and `timeout` markers plus any check-specific marks below:

| Check ID | Extra marks | Default when smoke enabled | Controlling INI options | What it checks |
| --- | --- | --- | --- | --- |
| `test_dag_bag_integrity` | `db_test` | On | `airflow_dag_parse_timeout`, `airflow_dag_parse_slowpoke_ratio`, `airflow_smoke_disable` | Fails on any `import_errors` or any file exceeding `airflow_dag_parse_timeout`; warns (`SlowDagParseWarning`) above `ratio * timeout`. |
| `test_dag_serialization_roundtrip` | -- | On | `airflow_smoke_disable` | Deserializes every serialized Dag via `SerializedDAG.deserialize_dag(...)` and logs a slowest-first timing table. |
| `test_schedule_sanity` | -- | On | `airflow_smoke_disable` | Calls `timetable.next_dagrun_info(...)` on every scheduled Dag (and reports serialization failures itself if `test_dag_serialization_roundtrip` is disabled). |
| `test_pool_references_exist` | `db_test` | On | `airflow_pools`, `airflow_smoke_disable` | Idempotently seeds pools from `airflow_pools` and verifies every task's `pool` exists in the metadata database. |
| `test_no_top_level_variable_access` | -- | On | `airflow_forbid_top_level_variable_access`, `airflow_smoke_disable` | Merges AST scan (`find_secrets_lookups`) and runtime parse-time lookup interception to catch import-time `Variable`/`Connection` fetches. |
| `test_no_top_level_io` | -- | On | `airflow_forbid_top_level_io`, `airflow_top_level_io_modules`, `airflow_smoke_disable` | AST scan (`find_io_calls`) flagging import-time calls into configured I/O module prefixes. |
| `test_forbid_catchup` | -- | Off | `airflow_forbid_catchup`, `airflow_smoke_disable` | Fails any scheduled Dag with `catchup=True` (unscheduled Dags are skipped). |

**Per-file recording items**: When recording or diffing is active (`--airflow-record`, `--airflow-baseline`, `--airflow-baseline-select`, or `--airflow-baseline-xfail`) and `test_dag_bag_integrity` is not listed in `airflow_smoke_disable`, `painbox` also synthesizes one `<relpath>::smoke::dag-import` item (marked `smoke`, `timeout`, `db_test`) per `.py` or `.zip` file under the Dag folder so migration diffs attribute import errors per file.

## Companion pytest flags

- **`-n auto --dist loadgroup`**: Recommended `pytest-xdist` invocation. `loadgroup` activates `xdist_group` scheduling so `painbox` can co-locate the smoke catalog with `dag_corpus` / `dag_bag` consumers and so user-marked `@pytest.mark.xdist_group` tests stay serialized on one worker. Plain `-n auto` uses `--dist load`, where `xdist_group` is inert and triggers `SmokeColocationWarning` if `dag_bag` and `--airflow-smoke` run together.
- **`--collect-only`**: Guaranteed DB-free. `pytest_collection_finish` skips eager database initialization under `--collect-only`, so listing tests never imports Airflow or runs migrations.
- **Worker-scoped report artifacts** (`painbox.reporting.configure_reporting`):
  - `--log-file` (or `log_file` INI): Automatically rewritten on xdist workers and `airflow_isolated` children to `<stem>.<worker><suffix>` (for example `pytest.gw0.log`) so workers do not clobber one log file.
  - `--junit-xml`: Left to pytest's own `junitxml` plugin on xdist workers (which already skips worker writes), and rewritten to `<stem>.<worker><suffix>` inside `airflow_isolated` children so a child does not overwrite the parent's XML report.
  - `COVERAGE_FILE`: When set in the environment and `pytest-cov` (`_cov`) is not loaded, rewritten on xdist workers and isolated children to `<COVERAGE_FILE>.<worker>` for later `coverage combine`.
