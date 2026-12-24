# Markers

`painbox` registers **9** pytest markers in `painbox.markers.MARKER_DESCRIPTIONS` during `pytest_configure`, so every marker works cleanly under `--strict-markers`.

## Marker catalog

| Marker | Arguments | Hook / runtime action |
| --- | --- | --- |
| `airflow_isolated` | Keyword-only: `entry_points`, `environment`, `name`, `timeout` | Batches identically marked items per test module and runs each batch in a one-shot child pytest process (`sys.executable -m pytest`) with a synthetic `dist-info` on `PYTHONPATH` and `AIRFLOW__*` overrides, replaying phase reports back into the parent session. Refused on `pytest-xdist` workers (`pytest.UsageError`). |
| `api_test` | None | Triggers metadata database initialization (`DATABASE_MARKER_NAMES`) and activates the autouse `api_base_url` fixture, lazily starting `api_server_url` and exporting `AIRFLOW__API__BASE_URL` for the test. Airflow 3.x only. |
| `compat` | None | Selection label only (`-m compat`) for tests exercising the public contract across certified runtimes. **No plugin hook action.** |
| `db_test` | None | Triggers lazy metadata database initialization (`DATABASE_MARKER_NAMES`) even when the test requests no database fixture directly. |
| `need_serialized_dag` | Optional single positional `bool` (`need_serialized_dag` or `need_serialized_dag(True/False)`) | **Validated compatibility no-op on `dag_maker`.** Every Dag already serializes at persistence, so the flag does not change behavior, but `dag_maker` calls `read_bool_marker` and raises `pytest.UsageError` on keyword arguments, >1 positional argument, or non-boolean values. |
| `postgres` | None | Selection label only (`-m postgres`) for tests targeting `--airflow-db-backend=postgres`. **No plugin hook action.** |
| `requires_airflow2` | None | Skips the test via `pytest.skip` unless the installed Airflow family is Airflow 2.x (`apache-airflow`). Classified from package metadata without importing Airflow; skipped in Airflow-free environments. |
| `requires_airflow3` | None | Skips the test via `pytest.skip` unless the installed Airflow family is Airflow 3.x (`apache-airflow-core`). Classified from package metadata without importing Airflow; skipped in Airflow-free environments. |
| `smoke` | None | Applied automatically to every item synthesized by `--airflow-smoke` (`SMOKE_CATALOG` and per-file `dag-import` items). Mentioning `smoke` in `-m` opts the catalog into scope even when explicit file/node-ID positionals are passed. |

## `airflow_isolated` arguments and batching contract

```python
@pytest.mark.airflow_isolated(
    entry_points={"airflow.plugins": ["my_plugin = mypkg.plugins:MyPlugin"]},
    environment={"AIRFLOW__CORE__XCOM_BACKEND": "mypkg.xcom.CustomXComBackend"},
    name="my-test-provider",
    timeout=120,
)
def test_packaged_plugin() -> None: ...
```

All four arguments are **keyword-only** (positional or unknown keyword arguments raise `pytest.UsageError` at `pytest_collection_finish`). At least one of `entry_points` or `environment` must be provided; a bare `@pytest.mark.airflow_isolated` raises `pytest.UsageError`.

| Keyword | Type | Default | Validation and behavior |
| --- | --- | --- | --- |
| `entry_points` | `dict[str, str \| list[str] \| tuple[str, ...]] \| None` | `None` | Maps entry-point group names (matching `^[A-Za-z0-9][A-Za-z0-9._-]*$`) to one or more `name = module:attr` lines with no internal whitespace in `name` or target. Written into a synthetic `<name>-0.0.0.dist-info/entry_points.txt` prepended to the child's `PYTHONPATH`. |
| `environment` | `dict[str, str] \| None` | `None` | Maps `AIRFLOW__*` environment variable names to `str` values. Keys colliding with bootstrap-owned variables or `airflow_config` INI declarations are rejected with `pytest.UsageError`. |
| `name` | `str \| None` | `None` (derived `painbox-isolated-<sha256_8>`) | Synthetic distribution name matching PEP 508 (`^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?$`), normalized per PEP 503 (`[-_.]+` -> `-`, lowercased). |
| `timeout` | `int \| float \| None` | `300.0` | Positive number of seconds (`bool` rejected) bounding the child pytest process. On expiration, the entire child process group is killed (`SIGKILL`) and every batched item fails with the child log path. |

**Batching and child environment**:

- Tests in the same module sharing an identical normalized payload run in one child process (`sys.executable -m pytest -p no:xdist -p painbox.isolated_child -o addopts= -q <nodeids>`).
- The child inherits the parent's `BootstrapState` (`AIRFLOW_HOME`, metadata DB, Fernet key, JWT secret) and effective `airflow_config` INI lines, while `PYTEST_XDIST_WORKER` and `PYTEST_ADDOPTS` are scrubbed.
- Under `pytest-xdist`, marked items are refused at `pytest_runtest_setup` with `pytest.UsageError` unless gated out first by `requires_airflow2` / `requires_airflow3`.

## Runtime hook execution order

`painbox` processes markers across pytest's lifecycle in this exact order:

1. **`pytest_configure` (`tryfirst=True`)**: Registers all 9 marker descriptions (`register_markers`).
2. **`pytest_collection_modifyitems` (`tryfirst=True`)**:
   - Appends `--airflow-smoke` items (each marked `smoke`, `timeout`, and check-specific marks such as `db_test`), respecting `-m` expressions mentioning `smoke`.
   - Applies `--airflow-baseline-select` deselection and `--airflow-baseline-xfail` non-strict `xfail` marking.
   - Co-locates `dag_corpus`, `dag_bag`, and `smoke` items under `--dist loadgroup` via `pytest.mark.xdist_group` (leaving any item that already carries an explicit `xdist_group` untouched).
3. **`pytest_collection_finish`**:
   - Applies `--airflow-migration-strict` runtest-phase warning filters.
   - Validates all surviving `airflow_isolated` markers and computes per-module batches (`store_batches`), aborting early on malformed payloads.
   - On single-process, non-`--collect-only` runs, eagerly initializes the metadata database if any surviving item carries `db_test` or `api_test` (or requests a database fixture) and is not skipped by `requires_airflow2` / `requires_airflow3`.
4. **`pytest_runtest_protocol` (`tryfirst=True`)**: Intercepts `airflow_isolated` items on the parent process, runs the batch child on first member, replays serialized `TestReport`s through parent hooks, and runs `teardown_exact(nextitem)`.
5. **`pytest_runtest_setup`**:
   - Enforces `requires_airflow2` / `requires_airflow3` (`apply_family_gate`) first so skipped tests never import Airflow or trip xdist refusals.
   - Refuses `airflow_isolated` on xdist workers (`apply_xdist_refusal`).
   - Lazily initializes the metadata database for `db_test` / `api_test` / database-fixture items (primary path on xdist workers).
6. **Fixture setup**:
   - `api_base_url` (`autouse=True`) inspects `api_test` (and `api_client` / `api_server_url` in `fixturenames`) to decide whether to start `api_server_url` and export `AIRFLOW__API__BASE_URL`.
   - `dag_maker` reads and validates `need_serialized_dag`.
7. **`pytest_runtest_makereport` (`wrapper=True`)**: When recording/diffing is active, stashes `painbox_gated` in `report.user_properties` from `would_family_gate(item)` so family-gated skips classify accurately in `--airflow-record` / `--airflow-baseline` artifacts (see [Airflow 2 to 3 migration](../guide/migration.md)).
