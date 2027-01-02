# Fixtures

`painbox` registers **21** public pytest fixtures exported from `painbox.fixtures.__all__`. All fixtures stay lazy with respect to Apache Airflow: sessions that never request an Airflow-backed fixture or database marker never import Airflow or initialize a metadata database.

For guidance on choosing the right execution tier, see [Testing tasks and Dags](../guide/fidelity-ladder.md). For typing protocols, see `painbox.types` in [Python API and matchers](python-api.md).

## Quick lookup index

| Fixture | Scope | Autouse | Triggers DB init? | Starts API server? | Airflow 2.x |
| --- | --- | --- | --- | --- | --- |
| `airflow_components` | function | No | No | No | No |
| `airflow_configure` | session | No | No | No | Yes |
| `airflow_connections` | function | No | Yes | No | Yes |
| `airflow_dags_folder` | session | No | No | No | Yes |
| `airflow_home` | session | No | No | No | Yes |
| `airflow_parse_secrets` | function | No | Yes | No | No-op |
| `airflow_variables` | function | No | Yes | No | Yes |
| `api_base_url` | function | Yes | Only when active | Only when active | No (when active) |
| `api_client` | session | No | Yes | Yes | No |
| `api_server_url` | session | No | Yes | Yes | No |
| `cap_structlog` | function | No | No | No | No |
| `create_task_instance` | function | No | Yes | No | Yes |
| `dag_bag` | session | No | Yes | No | Yes |
| `dag_corpus` | session | No | Only if parse-secrets `metastore` | No | Yes |
| `dag_maker` | function | No | Yes | No | Yes |
| `render_task` | function | No | No | No | No |
| `run_dag` | function | No | Yes | Only with `executor=` | In-process only |
| `run_task` | function | No | No | No | No |
| `session` | function | No | Yes | No | Yes |
| `task_context` | function | No | No | No | No |
| `testing_dag_bundle` | function | No | Yes | No | No |

Fixtures listed as triggering DB init belong to `painbox.fixtures.DATABASE_FIXTURE_NAMES` (11 fixtures: `airflow_connections`, `airflow_parse_secrets`, `airflow_variables`, `api_client`, `api_server_url`, `create_task_instance`, `dag_bag`, `dag_maker`, `run_dag`, `session`, `testing_dag_bundle`). On single-process runs, database initialization happens once at `pytest_collection_finish`; on `pytest-xdist` workers, it runs on first database test setup.

---

## Dag authoring and DB-backed execution

### `dag_maker`

Function-scoped factory (`painbox.types.DagMaker`) for building, persisting, and executing isolated Airflow Dags. Every persisted Dag and its owned rows are deleted in reverse creation order at fixture teardown (`DagCleanupError` aggregates teardown failures).

#### Context manager call signature

```python
dag_maker(
    dag_id: str | None = None,
    *,
    serialized: bool | None = None,
    session: Session | None = None,
    bundle_name: str | None = None,
    bundle_version: str | None = None,
    **dag_kwargs: Any,
) -> AbstractContextManager[DAG]
```

- `dag_id`: Explicit Dag ID (1--250 chars matching `^[\w.-]+$`), or `None` to derive a deterministic, bounded, xdist-safe identifier from `(nodeid, worker, invocation)`.
- `serialized`: Accepted for upstream compatibility (`bool | None`, validated for type). Every Dag serializes on context exit, so `serialized` and `@pytest.mark.need_serialized_dag` do not change behavior (see [Upstream `tests_common` compatibility](#upstream-tests_common-compatibility)).
- `session`: Optional SQLAlchemy `Session` borrowed for metadata writes and exposed as `dag_maker.session`. Never closed by the fixture, but persistence commits on it (including anything the caller staged). When `None`, `dag_maker` opens and closes its own session.
- `bundle_name`: Overrides the derived `painbox-<sha256>` bundle row name on Airflow 3.x (ignored on 2.x). Passing a shared name opts out of per-Dag bundle isolation under xdist.
- `bundle_version`: Recorded on persisted Airflow 3.x metadata rows (`str | None`; ignored on 2.x).
- `**dag_kwargs`: Forwarded to the authoring `DAG` constructor (`airflow.sdk.DAG` on 3.x, `airflow.models.dag.DAG` on 2.x).
- **`start_date` default ladder**: When `"start_date"` is absent from `dag_kwargs`, `dag_maker` checks `default_args["start_date"]`, then the test module's `DEFAULT_DATE` (if it is a `datetime`), and finally `DEFAULT_START_DATE` (`datetime(2016, 1, 1, tzinfo=UTC)`). Passing an explicit `start_date=None` opts out of injection entirely.
- **Custom timetables**: If `schedule` contains an unregistered custom `Timetable` instance, `dag_maker` lazily requests `airflow_components` and registers it with a lenient schedule-registration gate (blocking only `timetable-local-qualname` and logging other conformance issues as warnings).
- **`dag_id` reuse rules**:
  - **Serial runs**: Re-using an explicit `dag_id` that this same process persisted earlier replaces its leftover metadata. Existing rows this process never wrote raise `ValueError`.
  - **`pytest-xdist` workers**: Any collision on an existing `dag_id` raises `ValueError` on context entry because another worker's live registration cannot be distinguished from stale rows. Group colliding tests with `@pytest.mark.xdist_group` under `--dist loadgroup`.
- **Exceptions**: Raises `TypeError` for invalid argument types (`dag_id`, `serialized`, `session`, `bundle_name`, `bundle_version`, or a custom timetable class instead of an instance), `ValueError` for invalid `dag_id`, empty `bundle_name`, or disallowed `dag_id` collision, and `RuntimeError` if a context is re-entered or exited before entry.

#### Properties and methods

| Member | Type / Signature | Behavior |
| --- | --- | --- |
| `.dag` | `DAG` | Latest mutable authoring Dag. Raises `RuntimeError` before the first call. |
| `.session` | `Session` | Latest metadata session (owned or borrowed). Raises `RuntimeError` before entering a context. |
| `.start_date` | `datetime \| None` | Resolved default `start_date` for the latest call, or `None` before the first call or after `start_date=None`. |
| `.serialized_dag` | `SerializedDag \| None` | Latest persisted scheduler Dag (`dag_id`, `task_ids`, `timetable`, `get_task()`), or `None` before the first successful context exit or while inside an open context. |
| `.dag_model` | `DagModelRow` | Live `DagModel` ORM row attached to `.session` (`dag_id`, `is_paused`, `next_dagrun`, `next_dagrun_create_after`, `next_dagrun_data_interval_start`, `next_dagrun_data_interval_end`). Raises `RuntimeError` if no Dag is persisted. |
| `.timetable` | `SchedulerTimetable` | Persisted scheduler Dag's timetable (exposes `infer_manual_data_interval(*, run_after)` on every certified release, including 3.2+ where SDK authoring timetables dropped scheduling methods). Raises `RuntimeError` if no Dag is persisted. |
| `.sync_dagbag_to_db()` | `() -> SerializedDag` | Re-persists the current authoring Dag after in-test mutation, commits `.session`, refreshes `.serialized_dag`, and returns it. Creates a new `DagVersion` on 3.x. |
| `.create_dagrun(...)` | `(*, run_id=None, logical_date=UNSET, run_after=None, start_date=None, **dag_run_kwargs) -> DagRun` | Creates a persisted `DagRun`. When `run_id` is omitted, defaults to `"test"` (if `run_type` is omitted) or a timetable-generated ID (if `run_type` is supplied); a second bare call on one Dag collides on `(dag_id, "test")`. Omitted `logical_date` defaults to `.start_date` (manual) or the timetable's first automated date (non-manual), falling back to `.start_date` then current UTC. Explicit `logical_date=None` and `run_after` are Airflow 3.x only and raise `ValueError` on 2.x. |
| `.create_ti(...)` | `(task_id: str, dag_run: DagRun \| None = None, *, dag_run_kwargs: dict[str, Any] \| None = None, map_index: int = -1) -> TaskInstance` | Selects and refreshes one `TaskInstance` (expanding mapped instances when `map_index >= 0`). Raises `ValueError` if both `dag_run` and `dag_run_kwargs` are given. |
| `.run_ti(...)` | `(task_id: str, dag_run: DagRun \| None = None, *, dag_run_kwargs=None, map_index: int = -1, ignore_depends_on_past: bool = False, ignore_task_deps: bool = False, ignore_ti_state: bool = False, mark_success: bool = False, run_triggerer: bool = False, trigger_timeout: float = 10.0, session: Session \| None = None) -> TaskInstance` | Creates and runs one task instance via `painbox.taskinstance.run_task_instance`. Optional `session` (including `scoped_session` proxies) routes to the execution step only. Raises `TypeError` for invalid `session`. |
| `.run(...)` | `(dag_run: DagRun \| None = None, *, dag_run_kwargs=None, run_triggerer: bool = False, trigger_timeout: float = 10.0) -> DagRunResult` | Executes every task instance of one owned `DagRun` in topological order and returns an inert `DagRunResult`. Raises `ValueError` if both `dag_run` and `dag_run_kwargs` are given, or if `dag_run` is not owned by the current Dag. |

### `run_dag`

Function-scoped runner (`painbox.types.RunDag`) that adopts an externally authored `DAG` (typically from `dag_bag`), persists it under its real `dag.dag_id`, creates a manual `DagRun`, executes all task instances, and cleans up persisted rows at teardown.

```python
run_dag(
    dag: DAG,
    *,
    run_id: str | None = None,
    logical_date: datetime | UnsetType | None = UNSET,
    run_after: datetime | None = None,
    start_date: datetime | None = None,
    dag_run_kwargs: dict[str, Any] | None = None,
    executor: str | type | object | None = None,
    run_triggerer: bool = False,
    trigger_timeout: float = 10.0,
) -> DagRunResult
```

- **Default `run_id` and dates**: When `run_id` is `None`, generates a unique bounded manual ID of the form `manual__painbox-<dag_id_prefix>-<sha256_16>`. Omitted `logical_date`, `run_after` (3.x), and `start_date` default to current UTC. Explicit `logical_date=None` and `run_after` raise `ValueError` on Airflow 2.x.
- **`executor=` constraints** (Airflow 3.x only):
  - Accepts an alias registered via `airflow_components.executor`, a dotted import path, a `BaseExecutor` subclass, or a `BaseExecutor` instance.
  - Cannot be combined with `run_triggerer=True` (raises `ValueError`).
  - `dag` must be defined in a file inside the configured Dag folder (`--dag-folder` / `airflow_dags_folder`) so task worker subprocesses can re-import it (`ExecutorRunError` otherwise).
  - Lazily starts `api_server_url` to serve the Task Execution API, dispatches instances one at a time in dependency order, and bounds each instance with `--airflow-executor-timeout` (`airflow_executor_timeout`, default `300` s).
  - `result.errors` carries only what the executor attached to a failure; full worker tracebacks live under `<airflow_home>/logs/`.
- **xdist note**: Because the real `dag.dag_id` is preserved, concurrent xdist tests running the same `dag_id` can race; group them with `@pytest.mark.xdist_group` under `--dist loadgroup`.
- **Exceptions**: `ValueError`, `ExecutorRunError`, `ComponentContractError`, `DagRunDriveError`, `DagCleanupError` (on teardown).

### `create_task_instance`

Function-scoped factory (`painbox.types.CreateTaskInstance`) mirroring upstream `tests_common.pytest_plugin.create_task_instance`, composed over `dag_maker`.

```python
create_task_instance(
    logical_date: datetime | UnsetType | None = UNSET,
    execution_date: datetime | UnsetType | None = UNSET,
    run_after: datetime | None = None,
    dagrun_state: str | None = None,
    state: str | None = None,
    run_id: str | None = None,
    run_type: str | None = None,
    data_interval: Any | None = None,
    external_executor_id: str | None = None,
    dag_id: str = "dag",
    task_id: str = "op1",
    task_display_name: str | None = None,
    max_active_tis_per_dag: int = 16,
    max_active_tis_per_dagrun: int | None = None,
    pool: str = "default_pool",
    executor_config: dict[str, Any] | None = None,
    trigger_rule: str = "all_done",
    on_success_callback: Callable[..., object] | None = None,
    on_execute_callback: Callable[..., object] | None = None,
    on_failure_callback: Callable[..., object] | None = None,
    on_retry_callback: Callable[..., object] | None = None,
    on_skipped_callback: Callable[..., object] | None = None,
    inlets: Any | None = None,
    outlets: Any | None = None,
    email: str | None = None,
    map_index: int = -1,
    hostname: str | None = None,
    pid: int | None = None,
    last_heartbeat_at: datetime | None = None,
    task: Any | None = None,
    start_from_trigger: bool = False,
    start_trigger_args: Any | None = None,
    **dag_kwargs: Any,
) -> TaskInstance
```

- Authors a single-operator Dag (an `EmptyOperator` with `task_id`, or the supplied `task`), persists it, creates a `DagRun` (forwarding `dagrun_state` even when `None`, leaving Airflow's `queued` default), sets the `TaskInstance` attributes, commits `dag_maker.session`, and returns the refreshed ORM `TaskInstance`.
- **`execution_date` alias**: Passing a non-`None` `execution_date` maps to `logical_date` and emits a `DeprecationWarning`. Passing both `logical_date` and `execution_date` raises `ValueError`. `execution_date=None` is treated as unset (only `logical_date=None` requests a logical-date-less run on 3.x).
- Default `dag_id="dag"` collides across concurrent xdist workers on the shared database; pass unique `dag_id` values or group tests with `@pytest.mark.xdist_group`.

### `testing_dag_bundle`

Function-scoped fixture returning `None`. **Airflow 3.x only** (`pytest.fail` on 2.x). Initializes the database if needed and idempotently inserts the shared `"testing"` `DagBundleModel` row (race-safe under xdist). The row is deliberately never deleted on teardown so concurrent xdist workers cannot lose a live `DagModel.bundle_name` foreign-key target during the disposable database's lifetime.

---

## DB-free in-process Task SDK execution (Airflow 3.x only)

All three fixtures (`run_task`, `render_task`, `task_context`) fail fast via `pytest.fail` on Airflow 2.x, require no metadata database, and run safely in parallel under `pytest-xdist`. An unbound operator is bound in place to a synthetic `DAG(dag_id=..., schedule=None)` whose ID defaults to a deterministic, xdist-safe identifier and whose `fileloc` is stamped with the test module's path (so `template_ext` files resolve relative to the test module). A bound operator is never rebound; passing a conflicting explicit `dag_id` on a task previously auto-bound to a synthetic Dag raises `ValueError`. All three default `run_id` to `"in-process-test"` and reset Airflow's `SecretCache` around each call.

Shared parameter shapes across `run_task`, `render_task`, and `task_context`:

| Parameter | Type / default | Behavior |
| --- | --- | --- |
| `dag_id` | `str \| None = None` | Overrides the Dag ID and names the synthetic Dag auto-bound to an unbound task; `None` reads `task.dag.dag_id` or derives a deterministic per-test ID. Empty string raises `ValueError`. |
| `run_id` | `str = "in-process-test"` | Non-empty manual run identifier (`ValueError` if empty). |
| `logical_date` | `datetime \| None = None` | Pins `logical_date`, `data_interval_start`, `data_interval_end`, and `run_after` on the synthetic `DagRun`; `None` uses current UTC. |
| `params` | `dict[str, Any] \| None = None` | Delivered as the synthetic `DagRun`'s `conf` and validated against declared Dag params. |
| `xcoms` | `dict[str, Any] \| None = None` | Seeds in-memory XCom values keyed by XCom key (for example `"return_value"` or a custom key); supervisor `SetXCom` / `GetXCom` / `DeleteXCom` / `GetXComCount` / `GetXComSequenceSlice` messages read and update this dict. |
| `variables` | `dict[str, str] \| None = None` | Seeds Variable values by key. Unseeded lookups receive a `VARIABLE_NOT_FOUND` supervisor `ErrorResponse` carrying a seeding hint. |
| `connections` | `dict[str, dict[str, Any]] \| None = None` | Seeds connection field dicts by `conn_id` (`conn_type` defaults to `"generic"`; omitted nullable model fields are filled with `None` for 3.3.1+ model validation). Unseeded lookups receive `CONNECTION_NOT_FOUND`. |
| `map_index` | `int = -1` | Selects the mapped task index (`-1` for unmapped tasks). |
| `try_number` | `int = 1` | Selects the synthetic attempt number (must be `>= 1`; `should_retry` is `try_number <= int(task.retries or 0)`). |
| `run_callbacks` | `bool = False` (`run_task` only) | When `True`, dispatches task callbacks and listeners through `task_runner.finalize` after execution. |
| `context_overrides` | `dict[str, Any] \| None = None` (`render_task`, `task_context` only) | Merged into the synthesized template context before template rendering. |
| `render` | `bool = True` (`task_context` only) | Pre-renders template fields like a real run. Pass `False` for operators that call `context["ti"].render_templates()` inside `execute()` themselves; `render=False` raises `ValueError` for mapped operators (Airflow unmaps inside `render_template_fields`). |

### `run_task`

Function-scoped factory (`painbox.types.RunTask`) driving the Task SDK runner against an in-memory `FakeSupervisorComms`.

```python
run_task(
    task: Any,
    *,
    dag_id: str | None = None,
    run_id: str = "in-process-test",
    logical_date: datetime | None = None,
    params: dict[str, Any] | None = None,
    xcoms: dict[str, Any] | None = None,
    variables: dict[str, str] | None = None,
    connections: dict[str, dict[str, Any]] | None = None,
    map_index: int = -1,
    try_number: int = 1,
    run_callbacks: bool = False,
) -> TaskRunResult
```

Returns a frozen `TaskRunResult` with attributes:

- `.state`: Terminal `TaskInstanceState`.
- `.msg`: Final supervisor message, or `None`.
- `.error`: Exception raised by the task, or `None`.
- `.xcoms`: `dict[str, Any]` of XCom values present after execution (keyed by XCom key, e.g. `"return_value"`).
- `.sent`: `tuple[Any, ...]` of every supervisor message in send order.

### `render_task`

Function-scoped factory (`painbox.types.RenderTask`) rendering template fields without executing the operator.

```python
render_task(
    task: Any,
    *,
    dag_id: str | None = None,
    run_id: str = "in-process-test",
    logical_date: datetime | None = None,
    params: dict[str, Any] | None = None,
    xcoms: dict[str, Any] | None = None,
    variables: dict[str, str] | None = None,
    connections: dict[str, dict[str, Any]] | None = None,
    map_index: int = -1,
    try_number: int = 1,
    context_overrides: dict[str, Any] | None = None,
) -> Any
```

Returns a rendered `prepare_for_execution()` copy of `task` (or the concrete unmapped instance for a mapped operator). The caller's original `task` is never mutated by rendering (only auto-binding an unbound task to a synthetic Dag mutates it); always inspect the returned object.

### `task_context`

Function-scoped factory (`painbox.types.TaskContext`) opening a Task SDK template context for hand-driven `execute()` / `post_execute()` testing.

```python
task_context(
    task: Any,
    *,
    dag_id: str | None = None,
    run_id: str = "in-process-test",
    logical_date: datetime | None = None,
    params: dict[str, Any] | None = None,
    xcoms: dict[str, Any] | None = None,
    variables: dict[str, str] | None = None,
    connections: dict[str, dict[str, Any]] | None = None,
    map_index: int = -1,
    try_number: int = 1,
    context_overrides: dict[str, Any] | None = None,
    render: bool = True,
) -> AbstractContextManager[TaskContextHandle]
```

Yields a `TaskContextHandle` with attributes:

- `.ti`: Real `RuntimeTaskInstance` backing `context["ti"]`.
- `.context`: Synthesized Task SDK template context mapping.
- `.task`: `prepare_for_execution()` operator copy to drive (always drive this copy rather than the original; for rendered mapped operators, tracks Airflow's swap to the concrete unmapped instance).
- `.xcoms`: Snapshot `dict[str, Any]` of XComs held by the fake supervisor (readable after exiting the `with` block).
- `.sent`: Snapshot `tuple[Any, ...]` of supervisor messages in send order (readable after exit).

---

## Dag parsing and corpus inspection

### `dag_corpus`

Session-scoped fixture returning a `painbox.dagcorpus.DagCorpus` (built once per run and shared across local xdist workers via a `fcntl.flock`-guarded JSON artifact in `airflow_home`).

- **DB-free under `--airflow-parse-secrets=off`**: Unlike `dag_bag`, `dag_corpus` is not in `DATABASE_FIXTURE_NAMES`. Its builder initializes the metadata database only when parse-time secrets resolution is active (`--airflow-parse-secrets=metastore`).
- **Immutability contract**: `corpus.dags` and `corpus.import_errors` are read-only `MappingProxyType` views (mutation raises `TypeError`). **Warning**: `CorpusDag.serialized` is a plain `dict` shared by reference across every consumer in the worker process (including bundled smoke checks) -- treat it as strictly read-only and copy before mutating.
- **Always serialized**: However the fixture is requested, every `CorpusDag` carries its serialization outcome. The smoke catalog skips serialization when neither `test_dag_serialization_roundtrip` nor `test_schedule_sanity` is selected (`airflow_smoke_disable`, `-k`, `-m`) and no selected test takes `dag_corpus` as an argument or through `usefixtures`. The worker that parsed then keeps the live parsed Dags, so a later `request.getfixturevalue("dag_corpus")` serializes them without reparsing; it releases them only once it holds a serialized corpus itself, so they can stay until the session ends even after another worker built one. An xdist worker that did not parse, and asks first, parses for itself and supplies only the serialization results. If it finds other Dag IDs or Dag metadata, for example because a test in that worker already imported a helper module that defines Dags, the request fails with a `pytest.UsageError` naming the missing, extra and changed Dags: declare `dag_corpus` as a test argument instead.
- **xdist co-location**: Under `--dist loadgroup`, all surviving ungrouped `dag_corpus` consumers and the bundled smoke catalog are grouped into `painbox::dag-corpus`.

### `dag_bag`

Session-scoped fixture returning a live Airflow `DagBag` parsed from the configured Dag folder (`--dag-folder`, then `airflow_dags_folder`, then `<airflow_home>/dags`), cached per worker process.

- Initializes the metadata database and installs the configured parse-time secrets shim (`--airflow-parse-secrets`).
- Shared with the bundled smoke catalog when `--airflow-smoke` is active and `dag_bag` runs first in the process; treat the returned `DagBag` as read-only when smoke checks are enabled.
- Under `--dist loadgroup`, `painbox` anchors the smoke catalog onto one ungrouped `dag_bag` consumer (`painbox::dag-bag`) when no `dag_corpus` group claimed it.

---

## Database, seeding, and parse-time secrets

### `session`

Function-scoped fixture yielding a SQLAlchemy `Session` connected to the isolated metadata database (`airflow.utils.session.create_session()`). Teardown calls `database_session.rollback()`, discarding uncommitted changes. Changes explicitly committed inside a test persist in the shared metadata database until cleaned up.

### `airflow_variables`

Function-scoped seeder (`painbox.types.AirflowVariables`) committing Airflow `Variable` rows for one test and deleting only the rows it inserted (matched by `(id, key)` pairs in chunks of 200 for SQLite safety) on teardown.

```python
airflow_variables(variables: Mapping[str, str]) -> None
```

- Validates the entire batch before writing: `variables` must be a `Mapping` of non-empty strings (`<= 250` chars) to `str` values (`TypeError` / `ValueError`).
- Refuses to overwrite existing database rows (`ValueError`) and refuses to seed any key shadowed by `AIRFLOW_VAR_<KEY>` in `os.environ` (`ValueError`).
- May be called multiple times in one test; rows accumulate and are deleted together on teardown (`SeedPersistenceError` / `SeedCleanupError` on DB errors).

### `airflow_connections`

Function-scoped seeder (`painbox.types.AirflowConnections`) committing Airflow `Connection` rows for one test and deleting only the rows it inserted (matched by `(id, conn_id)` pairs) on teardown.

```python
airflow_connections(connections: Mapping[str, Mapping[str, Any]]) -> None
```

- Supports exactly **8** flat `CONNECTION_FIELDS`: `conn_type` (defaults to `"generic"`, must be non-empty `str`), `description`, `extra` (must be a JSON-object string, e.g. `'{"region": "us-east-1"}'`), `host`, `login`, `password`, `port` (`int | None`, rejecting `bool`), and `schema`.
- **Rejects `uri`** with an explicit `ValueError` directing you to pass flat fields.
- Validates `conn_id` (`<= 250` chars matching `^[\w#!()\-.:/\\]+$`), refuses to overwrite existing rows (`ValueError`), and refuses to seed any ID shadowed by `AIRFLOW_CONN_<CONN_ID>` in `os.environ` (`ValueError`).

### `airflow_parse_secrets`

Function-scoped fixture yielding `None`. Installs the Task SDK parse-time `SUPERVISOR_COMMS` shim for the entire test body so top-level `Variable.get()` and `Connection.get()` calls outside `dag_bag`/`dag_corpus` (for example inside a `with dag_maker(...)` block) resolve from the metadata database.

- Queries the metadata database per lookup, so rows committed via `airflow_variables`/`airflow_connections` while the fixture is active are immediately visible.
- A no-op on Airflow 2.x (which reads the metastore directly) and under `--airflow-parse-secrets=off`.

---

## Custom components

### `airflow_components`

Function-scoped sandbox (`painbox.types.ComponentRegistry`). **Airflow 3.x only** (`pytest.fail` on 2.x). Snapshots Airflow's global component registries, `sys.modules`, `airflow.settings`, `airflow.macros`, `task_instance_mutation_hook.is_noop`, secrets backend list, executor loader, listener managers, and policy plugin manager on entry, and restores every snapshot on teardown (running all restore steps even if an earlier step raises).

Every registration method runs `painbox.components.check_component` first and raises `ComponentContractError` on conformance failures or `ComponentSandboxError` on sandbox/registration errors.

| Method | Exact signature | Behavior |
| --- | --- | --- |
| `plugin` | `(component: object) -> None` | Validates and registers an `AirflowPlugin` subclass/instance into every plugins-manager half on the installed release. |
| `listener` | `(component: object, *, core: bool = True, task: bool = True) -> None` | Validates (filtering manager-scope problems mooted by requested scope) and registers with core and/or Task SDK listener managers. **Airflow `3.1.x` rule**: `airflow.sdk.listener` does not exist on `3.1.x`; pass `task=False` or `ComponentSandboxError` is raised. Raises `ComponentSandboxError` if both `core` and `task` are `False`. |
| `policy` | `(**hooks: Callable[..., object]) -> None` | Builds and registers a pluggy policy plugin keyed by hookspec name (`task_policy`, `dag_policy`, `task_instance_mutation_hook`, `pod_mutation_hook`, `get_airflow_context_vars`, `get_dagbag_import_timeout`). Automatically flips `task_instance_mutation_hook.is_noop = False` when registering that hook. Raises `ComponentSandboxError` when called with no kwargs. |
| `secrets_backend` | `(component: object, *, first: bool = True) -> None` | Validates and inserts a `BaseSecretsBackend` subclass/instance at the front (`first=True`) or back (`first=False`) of the secrets search path. |
| `executor` | `(component: object, *, alias: str = "test") -> str` | Validates and registers a module-scope `BaseExecutor` subclass under `alias`, returning `alias`. Raises `ComponentSandboxError` if the class is not defined at module scope. |
| `timetable` | `(component: object) -> None` | Validates and registers a module-scope `Timetable` class (or instance's class) via a synthesized throwaway plugin. |
| `priority_weight_strategy` | `(component: object) -> None` | Validates and registers a module-scope `PriorityWeightStrategy` class (or instance's class) via a synthesized throwaway plugin. |
| `serialization_round_trip` | `(component: object) -> None` | Registers a live `Timetable` instance via strict checks, then runs `decode_timetable(encode_timetable(...))` and raises `ComponentContractError` (`timetable-round-trip-mismatch`) on class, payload, or `__eq__` asymmetry. Raises `ComponentSandboxError` if passed a bare class. |
| `round_trip` | `(component: object) -> None` | Auto-classifies `component` as exactly one of plugin, listener, executor, secrets backend, timetable, or priority weight strategy and registers it with default kwargs (setting `task` automatically from Task SDK listener availability so `3.1.x` listeners succeed core-only). Excludes policies, XCom backends, and notifiers; raises `ComponentSandboxError` on 0 or >1 matches. |

---

## Live REST API server and logging

### `api_server_url`

Session-scoped fixture yielding a loopback `str` base URL (`http://127.0.0.1:<port>`). **Airflow 3.x only** (`pytest.fail` on 2.x). Starts one `airflow api-server --apps core,execution --workers 1` subprocess per worker process using `uvicorn`, retries ephemeral port bind races up to 5 times (`API_SERVER_BIND_RETRIES`), polls `/api/v2/version` up to 120 s (`API_SERVER_STARTUP_TIMEOUT_SECONDS`), and terminates the subprocess group (`SIGTERM` then `SIGKILL` after 15 s) on teardown. Raises `ApiServerError` on startup failure.

### `api_client`

Session-scoped fixture returning an authenticated `painbox.fixtures.api.AirflowApiClient` carrying a `SimpleAuthManager` JWT bearer token fetched from `/auth/token` using `admin` / `admin`. **Airflow 3.x only**.

- Attributes: `.base_url: str`, `.token: str | None`.
- Methods:
  - `.request(method: str, path: str, *, json_body: dict[str, Any] | None = None, params: dict[str, str] | None = None) -> ApiResponse`
  - `.get(path: str, *, params: dict[str, str] | None = None) -> ApiResponse`
  - `.post(path: str, *, json_body: dict[str, Any] | None = None) -> ApiResponse`
  - `.patch(path: str, *, json_body: dict[str, Any] | None = None) -> ApiResponse`
  - `.delete(path: str) -> ApiResponse`
- `ApiResponse(status: int, body: Any)`: HTTP error status codes are returned as `ApiResponse` values rather than raised; connection failures raise `ApiServerError`, and relative paths raise `ValueError`.

### `api_base_url`

Function-scoped **`autouse=True`** fixture yielding `str | None`.

- **Activation condition**: Activates only when the test carries `@pytest.mark.api_test` or its fixture closure includes `api_client` or `api_server_url`. When active, lazily starts `api_server_url` and exports `AIRFLOW__API__BASE_URL` for the duration of the test, restoring the environment afterward.
- On every other test, yields `None` and starts nothing. Requesting `api_base_url` explicitly by itself does not activate the server.

### `cap_structlog`

Function-scoped fixture yielding a `painbox.logging.StructlogCapture`. **Airflow 3.x only** (`pytest.fail` on 2.x; use pytest's builtin `caplog` on 2.x). Intercepts mid-test `structlog.configure` / `configure_once` calls and disables `cache_logger_on_first_use` while active, restoring structlog configuration on teardown.

- `.entries: list[dict[str, Any]]`: Captured event dictionaries, each augmented with `"log_level"` set to the invoked logger method name.
- `.text: str`: Newline-joined event names for substring checks.
- Membership (`in`): `"event_name" in cap_structlog` matches `entry.get("event") == "event_name"`; `{"event": "msg", "log_level": "info"} in cap_structlog` checks dict subset match (`target.items() <= entry.items()`). Passing any other type raises `TypeError`.

---

## Paths and session configuration

### `airflow_home`

Session-scoped fixture returning `pathlib.Path` for this run's isolated `AIRFLOW_HOME` directory (shared across xdist workers; disposed on clean exit under the default retention policy). Does not import Airflow or touch the metadata database.

### `airflow_dags_folder`

Session-scoped fixture returning `pathlib.Path` for the resolved Dag folder (`--dag-folder` -> `airflow_dags_folder` resolved against `config.rootpath` -> `<airflow_home>/dags` scratch fallback). Does not import Airflow or touch the metadata database.

### `airflow_configure`

Session-scoped fixture yielding `painbox.types.AirflowConfigure`:

```python
airflow_configure(
    overrides: Mapping[tuple[str, str], str | None] | None = None,
    *,
    env: Mapping[str, str | None] | None = None,
    refresh_settings: bool = False,
) -> None
```

Enters `painbox.config.airflow_config(...)` onto a session-lifetime `ExitStack`, unwinding LIFO at session teardown. Use this for runtime-computed values (such as paths from `tmp_path_factory` or fixture-allocated ports); for static defaults that must precede every Dag parse, use the `airflow_config` INI option instead (see [CLI and INI options](cli-and-ini.md)). Do not call `airflow_configure` to change settings an already-started `api_server_url` subprocess needs.

---

## Upstream `tests_common` compatibility

Tests ported from Apache Airflow's internal `tests_common` suite can move onto `painbox` with a small mechanical rewrite for scheduler-side methods that moved off the authoring `DAG` in Airflow 3.2+:

| Upstream `tests_common` call | `painbox` replacement |
| --- | --- |
| `dag.create_dagrun(...)` | `dag_maker.create_dagrun(...)` |
| `dag.timetable.infer_manual_data_interval(...)` (and other scheduling methods) | `dag_maker.timetable.infer_manual_data_interval(...)` |
| `dag.clear(...)` | `dag_maker.serialized_dag.clear(...)` |
| `dag.partial_subset(...)` | `dag_maker.serialized_dag.partial_subset(...)` |
| `dag.set_task_instance_state(...)` | `dag_maker.serialized_dag.set_task_instance_state(...)` |

Deliberate deviations from upstream `tests_common`:

- **Explicit `start_date=None` opt-out**: Passing `dag_maker(..., start_date=None)` disables default `start_date` injection instead of silently replacing `None` with `2016-01-01`.
- **Always-authoring context, always-serialized persistence**: `with dag_maker(...) as dag:` always yields the mutable authoring `DAG` and always serializes at context exit. `serialized=` and `@pytest.mark.need_serialized_dag` are accepted no-ops; scheduler state is exposed on `dag_maker.serialized_dag`, `dag_maker.dag_model`, `dag_maker.timetable`, and `dag_maker.sync_dagbag_to_db()`.
- **`create_task_instance` return shape**: Returns the plain ORM `TaskInstance` with `ti.task` set to the authoring operator (no custom `ti.run()` monkeypatch wrapper; use `dag_maker.run_ti(...)` or `run_task(...)` to execute).
- **`testing_dag_bundle` teardown**: Leaves the shared `"testing"` `DagBundleModel` row in place for the disposable database's lifetime instead of performing refcount-guarded deletion, preventing xdist teardown races.
- **Per-Dag cleanup instead of full DB wipes**: `dag_maker` deletes only the rows it created so parallel `pytest-xdist` workers can share one metadata database. For serial full-table resets, call `painbox.db.clear_db()`.
- **Single config helper**: `painbox.config.airflow_config` replaces upstream's `conf_vars`, `env_vars`, and `create_fresh_airflow_config` with one environment-backed context manager and decorator.
