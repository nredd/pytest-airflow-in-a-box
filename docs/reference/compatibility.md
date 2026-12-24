# Installation and compatibility

`painbox` is published on PyPI under the distribution name `pytest-airflow-in-a-box` and imported in Python as `painbox`. It registers itself with pytest via the `pytest11` entry point `painbox = "painbox.plugin"`.

## Runtime floors

| Requirement | Supported range | Notes |
| --- | --- | --- |
| Python | `3.11` -- `3.14` | Airflow 2.x imposes tighter per-release ceilings (`<= 3.11` on `2.7.3` and `2.8.4`; `<= 3.12` on `2.9.3`, `2.10.5`, and `2.11.2`). |
| `pytest` | `>=8` | Tested from `pytest==8.0.0` through current `9.x`. On Airflow 2.x, pin `pytest>=8,<9` during the second install pass. |
| `pytest-timeout` | `>=2.4` | Base dependency; used by the bundled smoke catalog. |
| `sqlalchemy` | `>=1.4.36,<3` | Base dependency; spans Airflow 2.x (`1.4.x`) and Airflow 3.x (`2.x`). |
| `packaging` | `>=22` | Base dependency; used for PEP 440 version parsing. |
| Operating system | POSIX only | Linux (glibc and Alpine musl), macOS, and WSL2. Native Windows is unsupported (both Apache Airflow and `painbox`'s `fcntl.flock` cross-process coordination require POSIX). |

## Base dependencies and optional extras

`apache-airflow` is intentionally omitted from base dependencies (the `pytest-django` pattern). Both the Airflow 2.x monolith (`apache-airflow`) and the Airflow 3.x core (`apache-airflow-core`) install the `airflow` Python package into the same namespace, so a base dependency on Airflow 3.x would silently corrupt an Airflow 2.x environment. Installing the bare distribution without Airflow loads cleanly and stays inert until a test actually requests an Airflow-backed fixture or `--airflow-doctor` is invoked.

| Extra | Packages | Purpose |
| --- | --- | --- |
| `airflow3` | `apache-airflow>=3.1,<4`, `apache-airflow-providers-sqlite>=4.1,<5` | Installs Airflow 3.x plus the SQLite provider used by the default metadata database backend. |
| `airflow2` | `apache-airflow>=2.7,<3; python_version < '3.13'` | Installs the Airflow 2.x monolith for migration and 2.x consumer suites. Mutually exclusive with `airflow3`. |
| `postgres` | `asyncpg>=0.29,<1`, `psycopg2-binary>=2.9,<3`, `testcontainers>=4.15,<5` | Enables `--airflow-db-backend=postgres` via disposable Docker Postgres containers. |
| `xdist` | `pytest-xdist>=3.8` | Enables parallel test execution (`-n auto --dist loadgroup`). |

In `uv` workspaces, `airflow2` and `airflow3` are declared conflicting extras and cannot be resolved into the same virtual environment.

## Constrained installation

For reproducible local and CI environments, install Airflow against Apache Airflow's official constraints file for your exact Airflow and Python versions. See [CI and GitHub Action](../guide/ci.md) for the bundled GitHub Action.

### Airflow 3 (single-pass install)

```bash
AIRFLOW_VERSION=3.4.1
PYTHON_VERSION=3.12
CONSTRAINTS="https://github.com/apache/airflow/raw/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

uv pip install \
  --constraint "${CONSTRAINTS}" \
  "pytest-airflow-in-a-box[airflow3]" \
  "apache-airflow-core==${AIRFLOW_VERSION}" \
  "apache-airflow-providers-sqlite>=4.1,<5"
```

Or add the extra directly to a project managed by `uv` or `pip`:

```bash
uv add --dev "pytest-airflow-in-a-box[airflow3]"
# or
pip install "pytest-airflow-in-a-box[airflow3]"
```

### Airflow 2 (two-pass install)

Airflow 2.x constraints files pin `pytest` as low as `7.4.4`, below `painbox`'s `pytest>=8` floor. Install Airflow under its constraints file first, then install `painbox` with an explicit `pytest>=8,<9` ceiling:

```bash
AIRFLOW_VERSION=2.11.2
PYTHON_VERSION=3.12
CONSTRAINTS="https://github.com/apache/airflow/raw/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

uv pip install \
  --constraint "${CONSTRAINTS}" \
  "apache-airflow==${AIRFLOW_VERSION}"

uv pip install \
  "pytest-airflow-in-a-box[airflow2]" \
  "pytest>=8,<9"
```

## Certified Airflow releases

Every certified release is probed against a verified contract table in `painbox` and exercised in CI. For upstream provenance of private symbols probed across releases, see [`PROVENANCE.md`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/docs/PROVENANCE.md).

### Airflow 3 (`apache-airflow-core`) -- 16 certified releases

| Airflow release | CI-exercised Python | Notes |
| --- | --- | --- |
| `3.1.0` | `3.11` | |
| `3.1.1` | `3.11` | |
| `3.1.2` | `3.11` | |
| `3.1.3` | `3.12` | |
| `3.1.5` | `3.13` | `3.1.4` is uncertified and resolves on the `PROBED` tier. |
| `3.1.6` | `3.11` | |
| `3.1.7` | `3.11` | |
| `3.1.8` | `3.11`, `3.12` | |
| `3.2.0` | `3.13` | Task SDK listener manager and `airflow.dag_processing.dagbag` split. |
| `3.2.1` | `3.13` | First release honoring `create_metadata_engine` override reliably. |
| `3.2.2` | `3.12` | |
| `3.3.0` | `3.12`, `3.14` | Exercised on Linux x86_64, Linux ARM64, Alpine musl, macOS, Postgres, serial (`3.14`), and `pytest==8.0.0`. |
| `3.3.1` | `3.13` | |
| `3.3.2` | `3.13` | |
| `3.4.0` | `3.12` | Per-attempt `TaskInstance` storage and `TaskInstance.expand_mapped_task`. |
| `3.4.1` | `3.14` | |

### Airflow 2 (`apache-airflow`) -- 5 certified releases

| Airflow release | Max Python ceiling | CI-exercised Python | Notes |
| --- | --- | --- | --- |
| `2.7.3` | `3.11` | `3.11` | `DAG` requires `start_date` even without a schedule; `evaluate_asset_schedules` unavailable (`< 2.10.0`). |
| `2.8.4` | `3.11` | `3.11` | `evaluate_asset_schedules` unavailable (`< 2.10.0`). |
| `2.9.3` | `3.12` | `3.11` | `evaluate_asset_schedules` unavailable (`< 2.10.0`). |
| `2.10.5` | `3.12` | `3.11` | Supports `evaluate_asset_schedules` (`>= 2.10.0`). |
| `2.11.2` | `3.12` | `3.12` | Exercised both serially and under `-n 2`; primary target for `--airflow-migration-strict`. |

## Certification tiers and compatibility checks

`painbox` classifies the installed Airflow distribution into one of two `CertificationTier` values (see `painbox.components.CertificationTier` in [Python API and matchers](python-api.md)):

- `CertificationTier.CERTIFIED` (`"certified"`): The installed release has a certified contract row. Every runtime capability probe is byte-verified against that row, and any drift raises `AirflowCompatibilityError`.
- `CertificationTier.PROBED` (`"probed"`): Applies only to Airflow `3.x >= 3.1.0` releases without a certified row (such as a brand-new upstream release or a gap release like `3.1.4`). Capabilities are observed by live probing, required structural symbols are still enforced, and the component sandbox degrades to generic snapshot/restore for uncertified caches. `painbox` emits `UncertifiedAirflowWarning` once at configure time and appends a `DEGRADED:` notice to `--airflow-doctor` output. Airflow 2.x is a closed set with no `PROBED` tier.

### Hard-fail compatibility conditions

When database initialization or capability resolution runs, `painbox` raises `AirflowCompatibilityError` (surfaced by the plugin as `pytest.UsageError` so pytest prints a single `ERROR:` line rather than an `INTERNALERROR` traceback) under any of these conditions:

1. **No Airflow installed**: Neither `apache-airflow-core` nor `apache-airflow` is present in package metadata.
2. **Broken installation**: `apache-airflow` (`>= 3.0`) is installed without `apache-airflow-core`, or package dist-info metadata is unreadable.
3. **Dual-family corruption**: A non-3.x or unparseable `apache-airflow` distribution coexists with `apache-airflow-core`. Because both write into the `airflow` package directory, pip cannot detect the file-level overwrite. Recreate the environment cleanly. For a verified Airflow source checkout exposing a dev-fallback version on `apache-airflow`, set `PAINBOX_SKIP_CORRUPTION_CHECK=1` to bypass this guard.
4. **Unsupported release or major**: `apache-airflow-core` is below `3.1.0` or outside major `3`, or `apache-airflow` on the 2.x family is not one of the 5 certified releases.
5. **Python exceeds Airflow 2.x ceiling**: Running Python is newer than `3.11` on `2.7.3`/`2.8.4` or newer than `3.12` on `2.9.3`/`2.10.5`/`2.11.2`.
6. **Missing or drifted internal symbols**: A required Airflow symbol is absent, non-callable, missing required fields/parameters, or (on `CertificationTier.CERTIFIED`) a live probe disagrees with the certified contract row.

## Airflow 3 vs Airflow 2 feature matrix

| Feature / surface | Airflow 3 (`3.1.0`+) | Airflow 2 (`2.7.3`--`2.11.2`) | Notes |
| --- | --- | --- | --- |
| `dag_maker` | Supported | Supported | Yields `airflow.sdk.DAG` on 3.x and `airflow.models.dag.DAG` on 2.x. `bundle_name` and `bundle_version` are ignored on 2.x; `run_after` and explicit `logical_date=None` raise `ValueError` on 2.x. |
| `run_dag` (in-process) | Supported | Supported | `run_after` and explicit `logical_date=None` raise `ValueError` on 2.x. |
| `run_dag(executor=...)` | Supported | Unavailable (`pytest.fail`) | Requires AIP-72 workloads and the Task Execution API. |
| `create_task_instance` | Supported | Supported | `run_after` and explicit `logical_date=None` raise `ValueError` on 2.x. |
| `testing_dag_bundle` | Supported | Unavailable (`pytest.fail`) | Airflow 2.x has no `dag_bundle` table. |
| `run_task` | Supported | Unavailable (`pytest.fail`) | Task SDK DB-free runner; use `dag_maker.run_ti` on 2.x. |
| `render_task` | Supported | Unavailable (`pytest.fail`) | Task SDK renderer; use `dag_maker.run_ti` + `RenderedTaskInstanceFields` on 2.x. |
| `task_context` | Supported | Unavailable (`pytest.fail`) | Task SDK context; use `dag_maker.run_ti` + `TaskInstance.get_template_context` on 2.x. |
| `dag_bag` | Supported | Supported | Uses `airflow.dag_processing.dagbag.DagBag` on 3.2+ and `airflow.models.dagbag.DagBag` on 3.1/2.x. |
| `dag_corpus` | Supported | Supported | Same cross-worker cache on both families. |
| `session` | Supported | Supported | Rollback-isolated SQLAlchemy session. |
| `airflow_variables`, `airflow_connections` | Supported | Supported | Committed and paired-key deleted on teardown. |
| `airflow_parse_secrets` | Supported | No-op | Airflow 2.x reads the metastore directly without a supervisor shim. |
| `airflow_components` | Supported | Unavailable (`pytest.fail`) | On `3.1.x`, pass `listener(..., task=False)` because `airflow.sdk.listener` arrived in `3.2.0`. |
| `api_client`, `api_server_url`, `api_base_url` | Supported | Unavailable (`pytest.fail`) | Starts `airflow api-server`; 2.x has no `api-server` command. |
| `cap_structlog` | Supported | Unavailable (`pytest.fail`) | Airflow 2.x logs through stdlib `logging`; use pytest's `caplog`. |
| `airflow_home`, `airflow_dags_folder`, `airflow_configure` | Supported | Supported | Pre-import/session helpers; no Airflow family restriction. |
| `evaluate_asset_schedules` | Supported | `>= 2.10.0` only | Evaluates `Asset` schedules on 3.x and `Dataset` schedules on `2.10.5`/`2.11.2`. Raises `ValueError` on `2.7.3`/`2.8.4`/`2.9.3`. |
| `check_component` | All 9 kinds | `TIMETABLE` only | Non-timetable checks return no problems on 2.x. |
| `clear_db` & `TableGroup` | Supported | Supported | Resolves family-appropriate table models. |
| `airflow_config` & `airflow_config` INI | Supported | Supported | Uses `AIRFLOW__SECTION__KEY` env vars, which outrank 2.x's `unit_tests.cfg` overlay. |
| `--airflow-smoke` | Supported | Supported | Runs all enabled catalog checks on both families. |
| `--airflow-migration-strict` | No-op + warning | Supported | Emits `MigrationStrictNoOpWarning` off 2.x; promotes 2->3 deprecations to errors on 2.x. |
| `--airflow-record` / `--airflow-baseline*` | Supported | Supported | Core workflow for 2.x -> 3.x migration diffing (see [Airflow 2 to 3 migration](../guide/migration.md)). |
| `airflow_isolated` | Supported | Supported | Spawns one-shot child pytest process per `(module, payload)` batch. |
| `--airflow-db-backend=postgres` | Supported | Supported | Requires the `postgres` extra and a reachable Docker daemon. |
| `--airflow-doctor` | Supported | Supported | Also flags 2.x SQLite + multi-threaded `core.executor` conflicts. |
