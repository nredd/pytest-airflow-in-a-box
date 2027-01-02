# Python API and matchers

All public Python modules live under `painbox`. Top-level `import painbox` resolves submodules lazily via PEP 562 `__getattr__`, keeping plugin startup import-light and pre-bootstrap safe.

## `painbox`

Top-level package exports and lazy submodule loader.

- `painbox.__version__` (`str`): Installed `painbox` package version, exported in `painbox.__all__`.
- Lazy submodule lookup (`painbox.__getattr__`): Accessing any public submodule off `painbox` (for example, `painbox.matchers`) imports it on first access via PEP 562, keeping `import painbox` import-light and pre-bootstrap safe. Underscore-prefixed private names and unknown attributes raise `AttributeError`.

## `painbox.matchers`

Rich-equality matchers for `DagRunResult` and `render_task` assertions.

| Export | Signature / type | Behavior |
| --- | --- | --- |
| `ANY` | `_AnyValue` sentinel | Matches any XCom or field value, including `None`. |
| `TaskOutcome` | `TaskOutcome(state: str \| None, *, xcom: Any = ANY, error_type: type[BaseException] \| None = None)` | Compares `.state` (accepting `TaskInstanceState` enums or strings), `.xcom`, and `isinstance(.error, error_type)` against a `TaskResult`. Raises `TypeError` / `ValueError` for invalid arguments. |
| `succeeded` | `succeeded(xcom: Any = ANY) -> TaskOutcome` | Shorthand for `TaskOutcome("success", xcom=xcom)`. |
| `failed` | `failed(error_type: type[BaseException] \| None = None) -> TaskOutcome` | Shorthand for `TaskOutcome("failed", error_type=error_type)`. |
| `skipped` | `skipped() -> TaskOutcome` | Shorthand for `TaskOutcome("skipped")`. |
| `deferred` | `deferred() -> TaskOutcome` | Shorthand for `TaskOutcome("deferred")`. |
| `upstream_failed` | `upstream_failed() -> TaskOutcome` | Shorthand for `TaskOutcome("upstream_failed")`. |
| `not_run` | `not_run() -> TaskOutcome` | Shorthand for `TaskOutcome(None)` (unrun tasks blocked by deferred/retrying upstreams). |
| `RenderedFields` | `RenderedFields(**fields: Any)` | Compares named attributes on a rendered operator (`ANY` accepts any present attribute). Raises `ValueError` if called with no fields. |
| `rendered` | `rendered(**fields: Any) -> RenderedFields` | Factory returning `RenderedFields(**fields)`. |

**Left-hand `==` rule for `rendered(...)`**: Always put `rendered(...)` on the **left** side of `==`:

```python
from painbox.matchers import rendered

assert rendered(bash_command="echo 2026-01-01") == render_task(op)
```

Airflow's `BaseOperator.__eq__` returns `False` instead of `NotImplemented` for foreign types, so `render_task(op) == rendered(...)` never calls `RenderedFields.__eq__`.

## `painbox.results`

Inert, Airflow-free snapshots returned by `dag_maker.run()`, `run_dag()`, `execute_dag_run()`, and `execute_dag_run_via_executor()`. Safe to inspect and compare after fixtures close.

### `TaskResult`

Frozen dataclass representing one settled or unrun task instance:

- Fields: `task_id: str`, `map_index: int` (`-1` when unmapped), `state: Any`, `xcom: Any`, `error: BaseException | None`, `ti: Any` (refreshed ORM `TaskInstance`).
- Property `.key -> str`: `task_key(self.task_id, self.map_index)`.

### `DagRunResult`

Frozen dataclass (`eq=False`) representing one executed `DagRun`:

- Fields: `dag_run: Any`, `dag_id: str`, `run_id: str`, `state: Any`, `success: bool`, `tasks: tuple[TaskResult, ...]`, `executed: tuple[str, ...]`.
- Properties:
  - `.order -> list[str]`: Task keys in actual execution order (excludes unrun/skipped instances).
  - `.states -> dict[str, Any]`: `{task_key: state}` for every task instance.
  - `.xcoms -> dict[str, Any]`: Non-`None` `return_value` XComs keyed by plain `task_id` (mapped tasks produce a `list` ordered by `map_index`; tasks whose values are all `None` are omitted).
  - `.errors -> dict[str, BaseException]`: Captured exceptions keyed by task key.
  - `.tis -> tuple[Any, ...]`: Refreshed ORM `TaskInstance` objects in graph order.
- Indexing (`result[key]`): Accepts `"task_id"` for unmapped tasks or `("task_id", map_index)` for mapped instances. Raises `KeyError` when absent or when addressing a mapped task by bare `task_id`.
- Equality (`result == {...}`): Compares against any `Mapping` keyed by task keys (`"task_id"`, `"task_id[0]"`) or `(task_id, map_index)` tuples. Keys must match the exact set of task instances in the run.
- Helpers:
  - `task_key(task_id: str, map_index: int) -> str`: Returns `task_id` when `map_index < 0`, else `f"{task_id}[{map_index}]"`.
  - `assertrepr_compare(op: str, left: object, right: object) -> list[str] | None`: Hooked via `pytest_assertrepr_compare` to render per-task diffs for failed `DagRunResult == Mapping` assertions.

## `painbox.dag`

`get_dag_serializer()` returns the installed Airflow release's serializer class, exposing
`serialize_dag(dag)` and `deserialize_dag(payload)` across the supported Airflow 2.x
and 3.x compatibility tiers.

## `painbox.taskinstance`

Direct task-instance, trigger, and Dag-run execution helpers.

- `DEFAULT_TRIGGER_TIMEOUT: float = 10.0`
- `DEFAULT_EXECUTOR_TIMEOUT: float = 300.0`

```python
run_task_in_process(
    task: Any,
    *,
    dag_id: str | None = None,
    fileloc: str | None = None,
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

The fixture-free form of [`run_task`](../guide/fidelity-ladder.md), for code that cannot request a fixture, such as a spawned child process. It returns a `painbox.types.TaskRunResult`. An unbound `task` is bound in place to a synthetic Dag named by `dag_id`, which is then required. Airflow 3 only: on 2.x it raises `AirflowCompatibilityError`.

Airflow's Task SDK runner may replace the process's `SIGTERM` handler, and the handler is not restored. Test `SIGTERM` -> `on_kill()` behaviour in a spawned process, and own its timeout and cleanup there.

```python
run_trigger(trigger: Any, *, timeout: float = 10.0) -> Any
```

Drives an Airflow `BaseTrigger` in an isolated asyncio loop until it yields its first `TriggerEvent` (raising `TriggerExecutionError` on timeout, completion without yielding, or error).

```python
run_task_instance(
    ti: TaskInstance,
    task: Operator | None = None,
    *,
    ignore_depends_on_past: bool = False,
    ignore_task_deps: bool = False,
    ignore_ti_state: bool = False,
    mark_success: bool = False,
    run_triggerer: bool = False,
    trigger_timeout: float = 10.0,
    session: Session | None = None,
) -> TaskInstance
```

Executes one persisted `TaskInstance` across Airflow 2.x and 3.x, resolving `task` from the explicit argument, `ti.task`, the authoring-Dag registry, or `ti.get_dagrun().get_dag()` (`TaskResolutionError` on failure). When `run_triggerer=True`, drives persisted deferrals through `run_trigger` and resumes execution. Returns the refreshed `TaskInstance`.

```python
execute_dag_run(
    dag_run: DagRun,
    dag: Any,
    *,
    session: Session | None = None,
    run_triggerer: bool = False,
    trigger_timeout: float = 10.0,
) -> DagRunResult
```

Drives every task instance of `dag_run` in dependency-safe topological order in-process (handling dynamic task mapping expansion and trigger rules) and returns `DagRunResult`. On Airflow 3.x this includes plain operators inside mapped task groups (also nested ones whose inputs are independent; Airflow itself rejects expanding over an enclosing group's value, and `.expand()` on an operator inside a mapped group), and a mapped task expands once Airflow's scheduler dependencies are met, so a skipped mapping source settles it `skipped` and a failed one `upstream_failed`. Airflow checks only the closest group's mapping source, so with nested groups a skipped source of an outer group can settle an `all_done` task `upstream_failed`. As under Airflow's scheduler, a satisfied `one_success` rule also settles it `upstream_failed` while its mapping source still awaits a retry. On 2.x only mapped operators expand.

```python
execute_dag_run_via_executor(
    dag_run: DagRun,
    dag: Any,
    *,
    executor: object,
    api_server_url: str,
    dags_folder: Path,
    bundle_name: str,
    session: Session,
    timeout: float = 300.0,
) -> DagRunResult
```

Airflow 3.x only. Dispatches each instance of `dag_run` one at a time through `executor` against the Task Execution API at `api_server_url`, returning `DagRunResult` (raising `ExecutorRunError` on resolution, timeout, or lifecycle failures).

```python
ordered_task_instances(
    dag_run: DagRun,
    dag: Any,
    *,
    session: Session | None = None,
) -> list[TaskInstance]
```

Returns `dag_run`'s task instances sorted in Dag topological order and then by `map_index`.

## `painbox.assets`

```python
evaluate_asset_schedules(
    dag_ids: str | Collection[str] | None = None,
    *,
    session: Session | None = None,
) -> tuple[DagRun, ...]
```

Evaluates pending `Asset` (Airflow 3.x) or `Dataset` (Airflow `>= 2.10.0` only; raises `ValueError` on `2.7.3`--`2.9.3`) schedule conditions and creates `QUEUED` consumer `DagRun` rows with `consumed_asset_events` / `consumed_dataset_events` attached, clearing satisfied queue rows.

- `session` is required (`ValueError` when omitted).
- Passing `dag_ids=None` sweeps every Dag with pending queue rows database-wide (serial-only; not safe under parallel xdist workers).
- Rejects non-asset-scheduled Dags, unpersisted `dag_id`s, and `AssetAlias` / `DatasetAlias` schedules with `ValueError`.
- Chain returned `DagRun` objects into `painbox.taskinstance.execute_dag_run(...)` to execute them.

## `painbox.fixtures.api`

Typed REST API client and response types backing `api_client` and `api_server_url` (Airflow 3.x only).

- `ApiResponse(status: int, body: Any)` (frozen dataclass): Holds the HTTP `status` code and decoded JSON `body` (or raw UTF-8 text when non-JSON, or `None` when empty). HTTP 4xx/5xx responses are returned as `ApiResponse` values rather than raised.
- `AirflowApiClient(base_url: str, *, token: str | None = None)`:
  - Attributes: `.base_url: str` (trailing `/` stripped; raises `ValueError` if not an HTTP URL), `.token: str | None` (sent as `Authorization: Bearer <token>` when set).
  - `.request(method: str, path: str, *, json_body: dict[str, Any] | None = None, params: dict[str, str] | None = None) -> ApiResponse`: Sends one JSON request to `path` (must start with `/`, otherwise raises `ValueError`; unreachable servers raise `ApiServerError`).
  - Convenience methods: `.get(path, *, params=None)`, `.post(path, *, json_body=None)`, `.patch(path, *, json_body=None)`, `.delete(path)`.
- `fetch_access_token(base_url: str, *, username: str = "admin", password: str = "admin") -> str`: Fetches a `SimpleAuthManager` JWT from `/auth/token` (raising `ApiServerError` on failure).

## `painbox.config`

Pre-import-safe environment-backed configuration overrides.

- `ENV_VAR_PREFIX: str = "AIRFLOW__"`
- `env_var_name(section: str, key: str) -> str`: Converts `(section, key)` to `AIRFLOW__<SECTION>__<KEY>` (replacing `.` in `section` with `_` and uppercasing). Raises `pytest.UsageError` on invalid characters or `__` inside `section`/`key`.
- `airflow_config(overrides: Mapping[tuple[str, str], str | None] | None = None, *, env: Mapping[str, str | None] | None = None, refresh_settings: bool = False)`: Context manager and decorator. Applies `overrides` via `AIRFLOW__*` and plain variables via `env` (rejecting `AIRFLOW__*` keys in `env`), deleting keys mapped to `None` and restoring exact prior state (including deleting newly added keys) on exit. Set `refresh_settings=True` to recompute `airflow.settings` globals (`DAGS_FOLDER`, `PLUGINS_FOLDER`, `SQL_ALCHEMY_CONN`) on entry and exit.

## `painbox.db`

Serial-only registry-driven metadata database cleanup. Do **not** call `clear_db()` while parallel `pytest-xdist` workers share the database; use `dag_maker`'s per-Dag cleanup there.

```python
clear_db(*, tables: Collection[TableGroup] | None = None) -> None
```

Pass `tables=None` to clear all 13 `TableGroup` groups. Passing a non-empty collection clears the requested groups plus every transitively dependent group (because tuned SQLite does not enforce foreign keys). Clearing `TableGroup.CONNECTIONS` automatically recreates Airflow's default connections. Raises `TypeError` for non-`TableGroup` entries, `ValueError` for an empty collection, and `DatabaseCleanupError` if a model cannot be resolved or deleted.

### `TableGroup` members and transitive FK expansion

| `TableGroup` member | Value | Transitive groups cleared (in deletion order) |
| --- | --- | --- |
| `TableGroup.ASSETS` | `"assets"` | `assets` |
| `TableGroup.BACKFILL` | `"backfill"` | `xcom`, `task_instances`, `deadlines`, `runs`, `backfill` |
| `TableGroup.BUNDLES` | `"bundles"` | `xcom`, `task_instances`, `deadlines`, `runs`, `serialized_dags`, `dags`, `bundles` |
| `TableGroup.CONNECTIONS` | `"connections"` | `connections` (recreates default connections) |
| `TableGroup.DAGS` | `"dags"` | `xcom`, `task_instances`, `deadlines`, `runs`, `serialized_dags`, `dags` |
| `TableGroup.DEADLINES` | `"deadlines"` | `deadlines` |
| `TableGroup.LOGS` | `"logs"` | `logs` |
| `TableGroup.RUNS` | `"runs"` | `xcom`, `task_instances`, `deadlines`, `runs` |
| `TableGroup.SERIALIZED_DAGS` | `"serialized_dags"` | `xcom`, `task_instances`, `deadlines`, `runs`, `serialized_dags` |
| `TableGroup.TASK_INSTANCES` | `"task_instances"` | `xcom`, `task_instances` |
| `TableGroup.TRIGGERS` | `"triggers"` | `xcom`, `task_instances`, `triggers` |
| `TableGroup.VARIABLES` | `"variables"` | `variables` |
| `TableGroup.XCOM` | `"xcom"` | `xcom` |

## `painbox.dagcorpus`

Portable, cross-process Dag corpus backing the `dag_corpus` fixture and `--airflow-smoke`.

- `CorpusTask(task_id: str, owner: str, pool: str)` (frozen)
- `CorpusDagFileStat(file: str, duration: timedelta, dag_num: int, task_num: int)` (frozen)
- `SecretsLookup(kind: str, key: str, file: str | None, line: int | None)` (frozen)
- `CorpusDag(dag_id: str, tags: frozenset[str], tasks: tuple[CorpusTask, ...], can_be_scheduled: bool, catchup: bool, fileloc: str, serialized: dict[str, Any] | None, serialization_error: str | None, serialization_seconds: float)` (frozen; treat `serialized` as read-only)
- `DagCorpus(dags: Mapping[str, CorpusDag], import_errors: Mapping[str, str], dagbag_stats: tuple[CorpusDagFileStat, ...], runtime_lookups: tuple[SecretsLookup, ...] | None, producer_pid: int, producer_worker: str)` (frozen; `dags` and `import_errors` are `MappingProxyType`)
- `get_dag_corpus(session: pytest.Session, config: pytest.Config) -> DagCorpus`: Loads and caches the shared, fully serialized corpus for the active worker session. Raises `pytest.UsageError` in a run that [skips serialization](fixtures.md#dag_corpus), except for a call made during collection, before the selection is final, which is served a serialized corpus unless only the unserialized one already exists.
- `dags_under(corpus: DagCorpus, dag_folder: str | Path, subdir: str | Path) -> Mapping[str, CorpusDag]`: Pure in-memory filter returning a read-only `MappingProxyType` of Dags whose resolved `fileloc` lies under `Path(dag_folder) / subdir`.

## `painbox.components`

Static conformance checks for custom Airflow components (never instantiates classes or touches the database).

```python
check_component(component: object, *, kind: ComponentKind | None = None) -> ComponentReport
```

On Airflow 2.x, only `ComponentKind.TIMETABLE` runs static checks; the 8 Airflow 3-only kinds return `ComponentReport(..., problems=())` (`report.ok == True`).

- `ComponentKind` (`StrEnum`, 9 members): `TIMETABLE` (`"timetable"`), `LISTENER` (`"listener"`), `EXECUTOR` (`"executor"`), `XCOM` (`"xcom"`), `WEIGHT_STRATEGY` (`"weight-strategy"`), `NOTIFIER` (`"notifier"`), `SECRETS_BACKEND` (`"secrets-backend"`), `POLICY` (`"policy"`), `PLUGIN` (`"plugin"`).
- `CertificationTier` (`StrEnum`): `CERTIFIED` (`"certified"`), `PROBED` (`"probed"`).
- `ComponentProblem(code: str, message: str, hint: str)` (frozen).
- `ComponentReport(component_name: str, problems: tuple[ComponentProblem, ...], certification: CertificationTier | None = None)`:
  - `.ok -> bool`: `True` when `problems` is empty.
  - `.summary() -> str`: Formatted summary (includes a `PROBED`-tier note when uncertified).
  - `.raise_for_problems() -> None`: Raises `ComponentContractError(self.summary())` when not `.ok`.

### Complete `ComponentProblem.code` reference (22 codes)

| Code | Kind | Trigger condition |
| --- | --- | --- |
| `timetable-local-qualname` | `timetable` | Class `__qualname__` contains `<locals>` (defined inside a function/method); cannot resolve by qualname. |
| `timetable-missing-protocol-method` | `timetable` | Does not override `infer_manual_data_interval` or `next_dagrun_info` (plus `get_partition_mapper` and `iter_partition_dagrun_infos` when `partitioned=True`). |
| `timetable-serialize-pair-incomplete` | `timetable` | User class overrides only one of `serialize` / `deserialize`. |
| `timetable-serialize-not-json` | `timetable` | Live instance's `serialize()` does not return a JSON-serializable `dict` (skipped on bare classes). |
| `timetable-round-trip-mismatch` | `timetable` | Emitted by `airflow_components.serialization_round_trip()` when `decode_timetable(encode_timetable(...))` returns a different class, a different `serialize()` payload, or compares unequal under a custom `__eq__`. |
| `listener-no-matching-hookspec` | `listener` | `@hookimpl` method matches no hookspec in either `airflow.listeners.listener` or `airflow.sdk.listener`. |
| `listener-unknown-argument` | `listener` | `@hookimpl` method declares a required positional/keyword parameter absent from its hookspec. |
| `listener-core-manager-only` | `listener` | `@hookimpl` hookspec exists only in `airflow.listeners.listener` (unreachable if registered only with `airflow.sdk.listener`; muted by `listener(..., core=True)`). |
| `listener-sdk-manager-only` | `listener` | `@hookimpl` hookspec exists only in `airflow.sdk.listener` (unreachable if registered only with `airflow.listeners.listener`; muted by `listener(..., task=True)`). |
| `executor-missing-override` | `executor` | `BaseExecutor` subclass does not override `sync`, `_process_workloads`, or `end`. |
| `executor-stale-attribute` | `executor` | Sets removed 2.x attribute `is_single_threaded`, `supports_pickling`, `change_sensitivity`, or `execute_async`. |
| `executor-flag-wrong-type` | `executor` | Sets `supports_sentry` / `sentry_integration` with the wrong name or wrong value type (`bool` on 3.1, `str` on 3.2+) for the resolved `ExecutorContract`. |
| `xcom-orm-deserialize-removed` | `xcom` | Defines `orm_deserialize_value`, removed in Airflow 3. |
| `xcom-backend-signature` | `xcom` | Not a `BaseXCom` subclass, or `serialize_value` / `deserialize_value` fails `inspect.signature(...).bind(...)` against `BaseXCom.set()` / `get_one()` call shapes. |
| `weight-strategy-abstract` | `weight-strategy` | `PriorityWeightStrategy` subclass still has unimplemented `__abstractmethods__`. |
| `weight-strategy-hash-of-none` | `weight-strategy` | Effective `__hash__` is `None` (unhashable) or inherits Airflow 3.2+'s `hash(None)` base implementation. |
| `notifier-missing-notify` | `notifier` | `BaseNotifier` subclass does not override synchronous `notify`. |
| `notifier-template-fields-unresolvable` | `notifier` | Live instance's `template_fields` raises on access, is a bare `str`, is not iterable, or names an attribute missing/raising on the instance (skipped on bare classes). |
| `secrets-backend-raises-on-miss` | `secrets-backend` | User override of `get_conn_value`, `get_connection`, `get_variable`, or `get_config` carries a return annotation that does not admit `None`. |
| `policy-unknown-hookspec` | `policy` | `@hookimpl` method matches no hookspec in `airflow.policies`. |
| `policy-argument-name-mismatch` | `policy` | `@hookimpl` method declares a required parameter not accepted by its `airflow.policies` hookspec on the installed release (e.g., `dag_run` on `task_instance_mutation_hook` before Airflow 3.3). |
| `plugin-name-missing` | `plugin` | `AirflowPlugin` does not define a truthy `name` class attribute. |

## `painbox.artifact` and `painbox.baseline`

Schema and pure comparison engine for `--airflow-record` / `--airflow-baseline*`.

### `painbox.artifact`

- `ARTIFACT_SCHEMA_VERSION: int = 1`
- `UNKNOWN: str = "unknown"`
- `Outcome` (`StrEnum`): `PASSED` (`"passed"`), `FAILED` (`"failed"`), `ERROR` (`"error"`), `SKIPPED` (`"skipped"`), `XFAILED` (`"xfailed"`), `XPASSED` (`"xpassed"`).
- `OutcomeEntry` (`TypedDict`): `outcome: str`, `phase: str | None` (`"setup"` or `"teardown"` iff `outcome == "error"`, else `None`), `gated: bool`, `duration: float`.
- `Artifact` (`TypedDict`): `schema_version: int`, `plugin_version: str`, `airflow_version: str`, `airflow_family: str`, `python_version: str`, `pytest_version: str`, `created_at: str`, `complete: bool`, `outcomes: dict[str, OutcomeEntry]`.
- `load_artifact(path: Path) -> Artifact`: Reads and strictly validates schema version 1 JSON (raises `pytest.UsageError` on invalid files).
- `write_artifact(path: Path, artifact: Artifact) -> None`: Writes indented, key-sorted JSON (creating parent directories; raises `pytest.UsageError` on `OSError`).

### `painbox.baseline`

- `SELECTORS: tuple[str, ...] = ("passing", "failing", "new")`
- `CategoryBuckets` (`TypedDict`): Seven sorted `tuple[str, ...]` buckets: `missing`, `new`, `gated`, `still_passing`, `broken_on_both`, `regression`, `fixed`.
- `compute_categories(baseline: Artifact, live: Artifact) -> CategoryBuckets`: Pure seven-bucket comparison over two loaded `Artifact` objects.

## `painbox.antipatterns`

Pure `ast` import-time anti-pattern scanners backing `--airflow-smoke`. Skips function/lambda bodies (while still inspecting decorators and default values) and skips `if __name__ == "__main__":` and `if TYPE_CHECKING:` bodies.

- `AntipatternFinding(line: int, end_line: int, snippet: str)` (frozen).
- `parse_dag_module(path: Path) -> tuple[ast.Module, str] | None`: Returns `None` on unreadable or syntactically invalid files.
- `find_secrets_lookups(module: ast.Module, source: str) -> list[AntipatternFinding]`: Flags top-level `Variable.get`, `Variable.get_variable_from_secrets`, `Connection.get`, `Connection.get_connection_from_secrets`, `*.get_connection_from_secrets`, and `<*Hook>.get_connection`.
- `find_io_calls(module: ast.Module, source: str, io_modules: tuple[str, ...]) -> list[AntipatternFinding]`: Flags top-level calls resolving through module imports to any prefix in `io_modules`.
- `DEFAULT_TOP_LEVEL_IO_MODULES` (19 module prefixes):
  `MySQLdb`, `boto3`, `botocore`, `ftplib`, `google.cloud`, `http.client`, `httpx`, `psycopg2`, `pymongo`, `pymysql`, `redis`, `requests`, `smtplib`, `snowflake.connector`, `socket`, `sqlalchemy.create_engine`, `sqlalchemy.engine.create_engine`, `urllib.request`, `urllib3`.

## `painbox.types`

Typing protocols and sentinels for annotating test signatures:

- Sentinel: `UNSET` (instance of `UnsetType`), used by `dag_maker.create_dagrun`, `create_task_instance`, and `run_dag` to distinguish omitted `logical_date` from explicit `logical_date=None`.
- Fixture and handle `Protocol`s: `AirflowConfigure`, `AirflowConnections`, `AirflowVariables`, `ComponentRegistry`, `CreateTaskInstance`, `DagMaker`, `DagModelRow`, `RenderTask`, `RunDag`, `RunTask`, `SchedulerTimetable`, `SerializedDag`, `TaskContext`, `TaskContextHandle`, `TaskRunResult`.
- Re-exported runtime types: `CorpusDag`, `CorpusDagFileStat`, `CorpusTask`, `DagCorpus`, `StructlogCapture`.

## Public warnings and exceptions

| Name | Module | Base class | When raised or emitted |
| --- | --- | --- | --- |
| `ApiServerError` | `painbox.fixtures.api` | `RuntimeError` | Live `airflow api-server` fails to start, bind, authenticate, or respond to an HTTP request. |
| `ComponentContractError` | `painbox.components` | `Exception` | `ComponentReport.raise_for_problems()` or `airflow_components.*` rejects a component with conformance problems. |
| `ComponentSandboxError` | `painbox.components` | `Exception` | Invalid registration call in `airflow_components` (e.g., `listener(task=True)` on 3.1.x, empty `policy()`, non-module-scope executor, bare class passed to `serialization_round_trip()`, or ambiguous `round_trip()`). |
| `DagRunDriveError` | `painbox.taskinstance` | `RuntimeError` | Base class for plugin-contract failures while driving a `DagRun` (re-raised rather than stored in `TaskResult.error`). |
| `DatabaseCleanupError` | `painbox.db` | `RuntimeError` | `clear_db()` fails to resolve or delete a target table group. |
| `ExecutorRunError` | `painbox.taskinstance` | `DagRunDriveError` | `run_dag(executor=...)` / `execute_dag_run_via_executor` cannot resolve, start, locate the Dag file for, or settle an executor within timeout. |
| `SmokeCheckFailure` | `painbox.smoke` | `Exception` | A bundled `--airflow-smoke` check fails (formatted without pytest-internal tracebacks). |
| `TaskResolutionError` | `painbox.taskinstance` | `DagRunDriveError` | `run_task_instance` cannot resolve the executable operator or persisted scheduler task for a `TaskInstance`. |
| `TriggerExecutionError` | `painbox.taskinstance` | `DagRunDriveError` | `run_trigger` times out, raises, or finishes without yielding a `TriggerEvent`. |
| `MigrationStrictNoOpWarning` | `painbox.migration_strict` | `UserWarning` | `--airflow-migration-strict` / `airflow_migration_strict` is enabled off the Airflow 2.x family. |
| `SlowDagParseWarning` | `painbox.smoke` | `RuntimeWarning` | A Dag file parse duration exceeds `airflow_dag_parse_slowpoke_ratio * airflow_dag_parse_timeout`. |
| `SmokeColocationWarning` | `painbox.smoke` | `RuntimeWarning` | Under `pytest-xdist`, the smoke catalog cannot share a worker with `dag_bag` / `dag_corpus` (missing `--dist loadgroup` or all consumers pre-grouped/deselected). |
| `StorageFallbackWarning` | `painbox.storage.locate` (and `painbox.storage`) | `RuntimeWarning` | No verified local filesystem is writable, so storage falls back to a network or unknown filesystem. |
| `UncertifiedAirflowWarning` | `painbox.certification` | `RuntimeWarning` | Installed Airflow `3.x >= 3.1.0` release has no certified contract row (`CertificationTier.PROBED`). |
| `WorkerEnvironmentDriftWarning` | `painbox.bootstrap` | `RuntimeWarning` | An xdist worker or `airflow_isolated` child repaired drifted bootstrap `AIRFLOW__*` variables under `airflow_worker_env_drift = repair`. |

### Internal runtime errors

These internal `RuntimeError` subclasses are surfaced at runtime by compatibility operations and are not public import paths. `AirflowCompatibilityError` is translated to `pytest.UsageError` at database initialization; catch `RuntimeError` or `pytest.UsageError` in tests.

| Name | Base class | When raised |
| --- | --- | --- |
| `AirflowCompatibilityError` | `RuntimeError` | Installed Airflow release, Python ceiling, or internal symbols are unsupported or drifted; translated to `pytest.UsageError` at database initialization (see [Installation and compatibility](compatibility.md#hard-fail-compatibility-conditions)). |
| `DagCleanupError` | `RuntimeError` | `dag_maker` or `run_dag` teardown fails to remove one or more fixture-owned Dag metadata rows (aggregates cleanup failures). |
| `DagPersistenceError` | `RuntimeError` | `dag_maker` or `run_dag` fails to create, serialize, or persist fixture-owned Dag or bundle metadata. |
| `DagRunCreationError` | `RuntimeError` | `dag_maker.create_dagrun` or `run_dag` fails to create or verify persisted `DagRun` metadata. |
| `SeedCleanupError` | `RuntimeError` | `airflow_variables` or `airflow_connections` teardown fails to delete fixture-owned metadata rows. |
| `SeedPersistenceError` | `RuntimeError` | `airflow_variables`, `airflow_connections`, or parse-time metastore lookup fails to obtain a session or commit seeded rows. |
| `TaskInstanceCreationError` | `RuntimeError` | `dag_maker.create_ti` or `create_task_instance` fails to select, expand, or refresh task-instance metadata. |

## Low-level plugin and plumbing modules

The remaining public submodules under `painbox` implement pytest hooks, bootstrap plumbing, and internal orchestration:

| Module | Role |
| --- | --- |
| `painbox.airflow_cfg` | Writes deterministic `airflow.cfg` (`write_airflow_config`, `sqlite_url`, `SIMPLE_AUTH_MANAGER`). |
| `painbox.bootstrap` | Pre-conftest isolated `AIRFLOW_HOME` creation, xdist state handoff (`BootstrapState`, `get_bootstrap_state`), and worker environment drift policy. |
| `painbox.certification` | Configure-time `PROBED`-tier warning (`warn_if_airflow_uncertified`) and canary probe report (`certification_probe_report`). |
| `painbox.defaults` | Default bootstrap `filterwarnings` registration and replay (`DEFAULT_FILTERWARNINGS`, `apply_filterwarnings`). |
| `painbox.doctor` | Renders the `--airflow-doctor` Markdown diagnostics report (`render_doctor_report`). |
| `painbox.ini_config` | Parses, validates, and applies the `airflow_config` INI option (`owned_env_names`, `parse_ini_overrides`, `apply_ini_overrides`). |
| `painbox.isolated` | Batching, synthetic `dist-info` builder, and child-process protocol for `@pytest.mark.airflow_isolated`. |
| `painbox.isolated_child` | Child-side pytest plugin (`-p painbox.isolated_child`) writing serialized JSON report envelopes. |
| `painbox.logging` | `StructlogCapture`, `ensure_handlers`, and stdlib `dictConfig` handler preservation. |
| `painbox.markers` | Marker registration, boolean marker reader (`read_bool_marker`), and family gates (`apply_family_gate`, `would_family_gate`). |
| `painbox.migration_strict` | Runtest-phase 2->3 deprecation error promotion (`MIGRATION_STRICT_FILTERWARNINGS`, `migration_strict_enabled`). |
| `painbox.parse_secrets` | Resolves `--airflow-parse-secrets` / `airflow_parse_secrets` (`ParseSecretsPolicy`, `parse_time_comms`). |
| `painbox.plugin` | `pytest11` entry point wiring all hooks and re-exporting all 21 fixtures. |
| `painbox.record` | Per-nodeid outcome accumulator and `--airflow-record` JSON writer. |
| `painbox.reporting` | Per-worker and isolated-child scoping for `--log-file`, `--junit-xml`, and `COVERAGE_FILE`. |
| `painbox.smoke` | Bundled `SMOKE_CATALOG` collector, check implementations, and `SmokeContext`. |
| `painbox.storage` | Storage-ladder selection (`locate`), SQLite WAL/pragma engine tuning and `airflow_local_settings.py` generation (`sqlite`), Postgres testcontainers backend (`postgres`), and provisioner selection (`provision`). |
