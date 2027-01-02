# Testing tasks and Dags

`painbox` organizes Airflow testing into a six-rung Fidelity Ladder. Stay on the lowest rung that exercises the real Airflow behavior you care about -- DB-free template and operator tests finish in milliseconds, while persisted runs and executor dispatch cost progressively more.

| Rung | Fixture / helper | What runs | DB / API cost | Task exceptions | Airflow 2.x |
| --- | --- | --- | --- | --- | --- |
| 1. Templates and context | `render_task`, `task_context` | Jinja rendering, `RuntimeTaskInstance` template context, hand-driven `execute()` | None | Raised directly by your `execute()` call | No (Airflow 3 only) |
| 2. Single operator in-process | `run_task` | Task SDK `task_runner.run` with in-memory supervisor comms | None | Captured in `result.error` | No (Airflow 3 only) |
| 3. Triggers and deferrals | `run_trigger`; `run_triggerer=True` | Async `BaseTrigger.run()` + `cleanup()`; full defer -> trigger -> `execute_complete` handoff | None (`run_trigger`) / Metadata DB (`run_triggerer=True`) | `run_trigger` and `run_ti` re-raise; whole-Dag runs capture task errors in `result.errors` (`TriggerExecutionError` propagates) | Yes |
| 4. Single persisted `TaskInstance` | `dag_maker.run_ti` | Real ORM `TaskInstance`, dependency gates, DB XComs, retry attempts, mapped expansion | Metadata DB | Re-raised | Yes |
| 5. Whole `DagRun` in-process | `dag_maker.run`, `run_dag`, `evaluate_asset_schedules` + `execute_dag_run` | Full graph walk, trigger rules, dynamic mapping, cross-Dag asset/dataset scheduling | Metadata DB | Captured in `result.errors` (`DagRunDriveError` propagates) | Yes (`evaluate_asset_schedules` requires 2.10+) |
| 6. Whole `DagRun` via `BaseExecutor` | `run_dag(dag, executor=...)` | Real `BaseExecutor`, supervised worker subprocesses, Task Execution API | Metadata DB + live Execution API | Captured in `result.errors` if the executor attaches one; full traceback in worker log (`ExecutorRunError` propagates) | No (Airflow 3 only) |

Task-body exceptions in whole-Dag runs are captured in `result.errors`, while harness and plugin-contract failures (`DagRunDriveError` and its subclasses `TaskResolutionError`, `TriggerExecutionError`, and `ExecutorRunError`) propagate immediately so infrastructure bugs never look like expected task failures. For exhaustive parameter signatures, return types, and exception contracts, see [Fixtures](../reference/fixtures.md) and [Python API and matchers](../reference/python-api.md#public-warnings-and-exceptions).

## Rung 1 -- Templates and task context (no DB, Airflow 3)

Use `render_task` to assert Jinja template rendering without executing the operator or touching the metadata database. It renders onto a `prepare_for_execution()` copy (or the concrete unmapped instance for a mapped task) so your original operator is not mutated by rendering; auto-binding an unbound task to a synthetic Dag is the one side effect.

```python
from datetime import UTC, datetime

from airflow.sdk import BaseOperator
from painbox.matchers import rendered


class WarehouseQueryOperator(BaseOperator):
    template_fields = ("sql", "table")

    def __init__(self, *, sql: str, table: str, **kwargs):
        super().__init__(**kwargs)
        self.sql = sql
        self.table = table

    def execute(self, context):
        return self.sql


def test_warehouse_query_templates(render_task):
    op = WarehouseQueryOperator(
        task_id="load_daily",
        sql="SELECT * FROM raw_{{ params.region }} WHERE ds = '{{ ds }}'",
        table="{{ var.value.target_schema }}.orders_{{ ds_nodash }}",
    )

    assert rendered(
        sql="SELECT * FROM raw_eu WHERE ds = '2025-07-01'",
        table="analytics.orders_20250701",
    ) == render_task(
        op,
        logical_date=datetime(2025, 7, 1, tzinfo=UTC),
        params={"region": "eu"},
        variables={"target_schema": "analytics"},
    )
```

Always place `rendered(...)` on the **left** side of `==`. Airflow's `BaseOperator.__eq__` returns `False` instead of `NotImplemented` for foreign types, so Python never invokes `RenderedFields.__eq__` when the operator is on the left.

When you want to hand-drive `execute()` or `post_execute()` yourself and inspect the raw return value, open a `task_context` block. Always drive `handle.task` (the prepared execution-time copy, which tracks Airflow's swap to the concrete unmapped instance for mapped tasks) rather than the original operator:

```python
from datetime import UTC, datetime

from airflow.sdk import BaseOperator


class DeferredTemplateOperator(BaseOperator):
    template_fields = ("message",)

    def __init__(self, *, message: str, **kwargs):
        super().__init__(**kwargs)
        self.message = message

    def execute(self, context):
        context["ti"].render_templates()
        context["ti"].xcom_push(key="greeting", value=self.message)
        return self.message


def test_hand_driven_execute_with_late_render(task_context):
    op = DeferredTemplateOperator(task_id="greet", message="hello {{ ds }}")

    with task_context(
        op,
        logical_date=datetime(2025, 7, 1, tzinfo=UTC),
        render=False,
    ) as handle:
        value = handle.task.execute(handle.context)

    assert value == "hello 2025-07-01"
    assert handle.xcoms["greeting"] == "hello 2025-07-01"
```

Two details to remember about `task_context` and `render_task`:

- Pass `render=False` to `task_context` for operators that call `context["ti"].render_templates()` inside `execute()` themselves (`render=False` is rejected on mapped operators because Airflow unmaps them during rendering).
- For unbound tasks, `painbox` stamps the consumer test module's path as the synthetic Dag's `fileloc`, so `template_ext` files (such as `.sql` files) resolve relative to the test module directory.

## Rung 2 -- Single operator in-process (no DB, Airflow 3)

Use `run_task` to execute a single operator through Airflow 3's Task SDK `task_runner.run` backed by an in-memory fake supervisor. Seed `xcoms`, `variables`, `connections`, `params`, and `try_number` per call; pass `run_callbacks=True` when you want `task_runner.finalize` to dispatch task callbacks and listeners:

```python
from datetime import UTC, datetime

from airflow.sdk import BaseOperator, Connection, Variable
from airflow.utils.state import TaskInstanceState


class SyncCustomerOperator(BaseOperator):
    template_fields = ("region",)

    def __init__(self, *, region: str, **kwargs):
        super().__init__(**kwargs)
        self.region = region

    def execute(self, context):
        conn = Connection.get("crm_api")
        prefix = Variable.get("tenant_prefix")
        upstream = context["ti"].xcom_pull(key="batch_id")
        if context["ti"].try_number == 1:
            raise RuntimeError("transient rate limit")
        return f"{prefix}:{conn.host}:{self.region}:{upstream}"


def test_run_task_captures_retry_and_runs_callbacks(run_task):
    seen_callbacks: list[str] = []
    op = SyncCustomerOperator(
        task_id="sync_customer",
        region="{{ params.region }}",
        retries=2,
        on_retry_callback=lambda ctx: seen_callbacks.append("retry"),
        on_success_callback=lambda ctx: seen_callbacks.append("success"),
    )
    seeded = {
        "logical_date": datetime(2025, 7, 1, tzinfo=UTC),
        "params": {"region": "us"},
        "xcoms": {"batch_id": "b-42"},
        "variables": {"tenant_prefix": "acme"},
        "connections": {"crm_api": {"conn_type": "http", "host": "api.example.test"}},
        "run_callbacks": True,
    }

    first = run_task(op, try_number=1, **seeded)
    assert first.state == TaskInstanceState.UP_FOR_RETRY
    assert isinstance(first.error, RuntimeError)
    assert seen_callbacks == ["retry"]

    second = run_task(op, try_number=2, **seeded)
    assert second.state == TaskInstanceState.SUCCESS
    assert second.error is None
    assert second.xcoms["return_value"] == "acme:api.example.test:us:b-42"
    assert seen_callbacks == ["retry", "success"]
```

Outside a test function, such as in a spawned child process for a `SIGTERM` -> `on_kill()` test, call [`painbox.taskinstance.run_task_in_process`](../reference/python-api.md#painboxtaskinstance) instead.

`run_task` never re-raises task exceptions: it captures the exception in `result.error` and computes `result.state` from `try_number` vs `task.retries` (`UP_FOR_RETRY` while `try_number <= task.retries`, `FAILED` once retries are exhausted).

## Rung 3 -- Custom triggers and deferrable operators (2.x and 3.x)

Test triggers in two layers: unit-test the async trigger itself with zero database cost, then verify the full defer -> trigger -> `execute_complete` handoff against a persisted `TaskInstance` or `DagRun`.

### DB-free async trigger unit test

`painbox.taskinstance.run_trigger` drives `trigger.run()` on a private event loop until the first `TriggerEvent`, always awaits `trigger.cleanup()`, and raises `TriggerExecutionError` on timeout or an empty generator:

```python
import asyncio
from collections.abc import AsyncIterator
from typing import Any

from airflow.triggers.base import BaseTrigger, TriggerEvent
from painbox.taskinstance import run_trigger


class ReadyFlagTrigger(BaseTrigger):
    def __init__(self, batch_id: str):
        super().__init__()
        self.batch_id = batch_id
        self.cleaned_up = False

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            f"{type(self).__module__}.{type(self).__qualname__}",
            {"batch_id": self.batch_id},
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        await asyncio.sleep(0)
        yield TriggerEvent({"batch_id": self.batch_id, "status": "ready"})

    async def cleanup(self) -> None:
        self.cleaned_up = True


def test_trigger_yields_ready_event():
    trigger = ReadyFlagTrigger(batch_id="batch-7")

    event = run_trigger(trigger, timeout=5.0)

    assert event.payload == {"batch_id": "batch-7", "status": "ready"}
    assert trigger.cleaned_up is True
```

### Full defer -> trigger -> `execute_complete` handoff

Pass `run_triggerer=True` (and optionally `trigger_timeout`, defaulting to `10.0` seconds) to `dag_maker.run_ti`, `dag_maker.run`, or `run_dag`. When a task calls `self.defer(...)`, `painbox` instantiates the persisted trigger from its serialized classpath and kwargs, drives it to its first `TriggerEvent`, submits the event, and resumes the operator's `execute_complete`:

```python
import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

from airflow.sdk import BaseOperator
from airflow.triggers.base import BaseTrigger, TriggerEvent
from airflow.utils.state import TaskInstanceState
from painbox.matchers import succeeded


class ReadyFlagTrigger(BaseTrigger):
    def __init__(self, batch_id: str):
        super().__init__()
        self.batch_id = batch_id

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            f"{type(self).__module__}.{type(self).__qualname__}",
            {"batch_id": self.batch_id},
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        await asyncio.sleep(0)
        yield TriggerEvent({"batch_id": self.batch_id, "status": "ready"})


class WaitForBatchOperator(BaseOperator):
    def __init__(self, *, batch_id: str, **kwargs):
        super().__init__(**kwargs)
        self.batch_id = batch_id

    def execute(self, context):
        self.defer(
            trigger=ReadyFlagTrigger(batch_id=self.batch_id),
            method_name="execute_complete",
        )

    def execute_complete(self, context, event=None):
        return f"{event['batch_id']}:{event['status']}"


def test_deferrable_operator_resumes_to_success(dag_maker):
    with dag_maker():
        WaitForBatchOperator(task_id="wait_batch", batch_id="batch-7")

    # Single task instance (re-raises trigger and execute_complete errors)
    ti = dag_maker.run_ti("wait_batch", run_triggerer=True, trigger_timeout=5.0)
    assert ti.state == TaskInstanceState.SUCCESS

    # Whole DagRun (collects task errors in result.errors; TriggerExecutionError propagates)
    dag_run = dag_maker.create_dagrun(
        run_id="second-run",
        logical_date=datetime(2016, 1, 2, tzinfo=UTC),
    )
    result = dag_maker.run(dag_run, run_triggerer=True, trigger_timeout=5.0)
    assert result == {"wait_batch": succeeded("batch-7:ready")}
```

Notice two details in the example above:

- `dag_maker.create_dagrun(...)` creates an explicit persisted `DagRun` for the second run. Because `dag_maker` defaults `start_date` to `2016-01-01` UTC and the first `run_ti` call already created the default `"test"` run on `2016-01-01`, the second run supplies a distinct `run_id` and `logical_date=datetime(2016, 1, 2, tzinfo=UTC)`.
- Error handling splits by layer: `dag_maker.run_ti(..., run_triggerer=True)` re-raises both trigger failures and exceptions raised inside `execute_complete`, while whole-Dag runs (`dag_maker.run` and `run_dag`) record task-body exceptions (including `execute_complete` failures) in `result.errors` and propagate `TriggerExecutionError` as a harness failure. On Airflow 2.x, import `BaseOperator` from `airflow.models.baseoperator`.

## Rung 4 -- Single persisted `TaskInstance` (DB, 2.x and 3.x)

Use `dag_maker.run_ti` when you need a real persisted ORM `TaskInstance` with Airflow's dependency checks (`ignore_ti_state`, `ignore_task_deps`, `ignore_depends_on_past`, `mark_success`), real DB-backed XComs, or explicit multi-attempt retry driving. Unlike `run_task` and `dag_maker.run`, `dag_maker.run_ti` re-raises task exceptions directly:

```python
import pytest
from airflow.sdk import task
from airflow.utils.state import TaskInstanceState


def test_retry_loop_persists_across_attempts(dag_maker):
    attempts: list[int] = []

    with dag_maker():

        @task(retries=1)
        def flaky(ti=None) -> str:
            attempts.append(ti.try_number)
            if ti.try_number == 1:
                raise RuntimeError("first attempt failed")
            return "recovered"

        flaky()

    dag_run = dag_maker.create_dagrun()

    with pytest.raises(RuntimeError, match="first attempt failed"):
        dag_maker.run_ti("flaky", dag_run)

    ti = dag_maker.run_ti(
        "flaky",
        dag_run,
        ignore_ti_state=True,
        ignore_task_deps=True,
    )
    assert ti.state == TaskInstanceState.SUCCESS
    assert attempts == [1, 2]
```

Passing `ignore_ti_state=True` bypasses the `up_for_retry` state gate and `ignore_task_deps=True` bypasses the default retry-delay window (alternatively set `retry_delay=timedelta(0)` on the task).

To drive a single mapped task instance, run the upstream first so Airflow has its XCom, then pass `map_index`:

```python
from airflow.sdk import task
from airflow.utils.state import TaskInstanceState


def test_single_mapped_instance(dag_maker):
    with dag_maker():

        @task
        def items() -> list[int]:
            return [10, 20, 30]

        @task
        def double(value: int) -> int:
            return value * 2

        double.expand(value=items())

    dag_run = dag_maker.create_dagrun()
    dag_maker.run_ti("items", dag_run)

    ti = dag_maker.run_ti("double", dag_run, map_index=1)
    assert ti.state == TaskInstanceState.SUCCESS
    assert ti.xcom_pull(task_ids="double", map_indexes=1) == 40
```

When an operator talks to an external database or object store, decide whether to stub the hook with `monkeypatch` or seed a real connection via `airflow_connections` pointing at a disposable SQLite file or `tmp_path` directory (see [Environment, state, API, and xdist](environments.md)). Pointing a hook at a disposable local SQLite file exercises real SQL generation and query execution without external infrastructure.

## Rung 5 -- Whole `DagRun` in-process (DB, 2.x and 3.x)

Two fixtures drive a full persisted `DagRun` in topological order and return an inert `DagRunResult` snapshot:

- **`dag_maker.run(...)`** runs a Dag authored inline in the test. `dag_maker` resolves an omitted `start_date` via the deterministic ladder `default_args["start_date"]` -> module `DEFAULT_DATE` -> `2016-01-01` UTC, and defaults `run_id` to `"test"` when `run_type` is omitted (pass an explicit `run_id` and distinct `logical_date` for a second run of the same Dag).
- **`run_dag(dag, ...)`** adopts an externally authored Dag (typically pulled from `dag_bag`), keeps its real `dag_id`, generates a collision-safe `manual__painbox-...` `run_id`, and defaults `logical_date`, `run_after`, and `start_date` to current UTC.

Compare `DagRunResult` directly against a dict of `painbox.matchers` (`succeeded`, `failed`, `skipped`, `deferred`, `upstream_failed`, `not_run`, `ANY`). On failure, `painbox` renders a per-task diff showing every mismatch:

```python
from airflow.sdk import task
from painbox.matchers import failed, skipped, succeeded, upstream_failed


def test_dag_run_captures_failure_and_propagates_states(dag_maker):
    with dag_maker():

        @task
        def load() -> int:
            return 10

        @task
        def explode(value: int) -> int:
            raise ValueError(f"bad value: {value}")

        @task
        def downstream(value: int) -> int:
            return value + 1

        @task(trigger_rule="all_done")
        def cleanup() -> str:
            return "cleaned"

        @task.short_circuit
        def gate() -> bool:
            return False

        @task
        def gated_task() -> str:
            return "never"

        loaded = load()
        downstream(explode(loaded)) >> cleanup()
        gate() >> gated_task()

    result = dag_maker.run()

    assert result == {
        "load": succeeded(10),
        "explode": failed(ValueError),
        "downstream": upstream_failed(),
        "cleanup": succeeded("cleaned"),
        "gate": succeeded(),
        "gated_task": skipped(),
    }
    assert isinstance(result.errors["explode"], ValueError)
```

For mapped tasks, address individual instances in the expected dict using either `("task_id", index)` tuples or `"task_id[index]"` keys; `result.xcoms["task_id"]` returns the mapped values as a list in `map_index` order.

### Single-attempt `up_for_retry` rule

Whole-Dag execution (`dag_maker.run`, `run_dag`, `execute_dag_run`) runs each task instance **at most once**. If a task with `retries > 0` raises, it settles in `up_for_retry`, blocked downstreams never run (`not_run()`), the `DagRun` stays non-terminal, and `painbox` logs a warning naming the stranded instances. Use `dag_maker.run_ti` (Rung 4) to drive explicit retry loops, or set `retries=0` when testing terminal failure propagation in a whole-Dag run.

### Cross-Dag asset and dataset scheduling

When a producer Dag emits an `Asset` outlet (Airflow 3) or `Dataset` outlet (Airflow 2.10+), persist `consumer_dag` **before** executing `producer_run` so Airflow records the consumer's asset subscription before the producer emits its outlet event. Drive both runs with `painbox.taskinstance.execute_dag_run(..., session=dag_maker.session)` and call `painbox.assets.evaluate_asset_schedules(..., session=dag_maker.session)` in between so all three steps share the same session and transaction state:

```python
from airflow.sdk import Asset, task
from painbox.assets import evaluate_asset_schedules
from painbox.matchers import succeeded
from painbox.taskinstance import execute_dag_run


def test_producer_triggers_asset_scheduled_consumer(dag_maker):
    orders_asset = Asset("s3://warehouse/orders")

    with dag_maker("orders_producer") as producer_dag:

        @task(outlets=[orders_asset])
        def publish() -> str:
            return "written"

        publish()

    producer_run = dag_maker.create_dagrun(run_id="prod-1")

    with dag_maker("orders_consumer", schedule=[orders_asset]) as consumer_dag:

        @task
        def aggregate() -> str:
            return "aggregated"

        aggregate()

    producer_result = execute_dag_run(
        producer_run,
        producer_dag,
        session=dag_maker.session,
    )
    assert producer_result.success

    triggered_runs = evaluate_asset_schedules(
        consumer_dag.dag_id,
        session=dag_maker.session,
    )
    assert len(triggered_runs) == 1

    consumer_result = execute_dag_run(
        triggered_runs[0],
        consumer_dag,
        session=dag_maker.session,
    )
    assert consumer_result == {"aggregate": succeeded("aggregated")}
```

`evaluate_asset_schedules` requires `session=...`, accepts a single `dag_id`, a collection of `dag_id`s, or `None` (serial-only database-wide sweep), and rejects `AssetAlias` / `DatasetAlias` schedules and Airflow releases older than 2.10. On Airflow 2.10+, import `Dataset` from `airflow.datasets` instead of `Asset`.

## Rung 6 -- Whole `DagRun` via a real `BaseExecutor` (DB + live Execution API, Airflow 3)

Pass `executor=...` to `run_dag` to dispatch every task instance through a real Airflow 3 `BaseExecutor` and supervised worker subprocesses reporting back to a lazily started Task Execution API server. `executor` accepts a registered alias (such as `"LocalExecutor"` or an alias registered via `airflow_components.executor` in [Custom components and plugins](custom-components.md)), a dotted import path, a `BaseExecutor` subclass, or an executor instance. Full worker logs for executor runs are written under the session's [`airflow_home`](../reference/fixtures.md#airflow_home) directory (`airflow_home / "logs"`):

```python
from painbox.matchers import succeeded


def test_orders_dag_runs_via_local_executor(dag_bag, run_dag):
    dag = dag_bag.get_dag("orders")
    assert dag is not None

    result = run_dag(dag, executor="LocalExecutor")

    assert result.success
    assert result == {
        "extract": succeeded([12, 18, 25]),
        "total": succeeded(55),
    }
```

Keep these constraints in mind for executor-driven runs:

- **Airflow 3 only**: relies on AIP-72 `ExecuteTask` workloads and the Task Execution API.
- **File inside `airflow_dags_folder`**: `dag.fileloc` must live inside the configured Dag folder (`airflow_dags_folder` or `--dag-folder`), because each worker subprocess re-imports the Dag file from a `LocalDagBundle`. Inline `dag_maker` Dags do not qualify.
- **Incompatible with `run_triggerer=True`**: passing both raises `ValueError`; deferring tasks settle as `deferred`.
- **Per-instance timeout and serial dispatch**: tasks are dispatched one at a time in dependency-safe order (executor concurrency is not exercised), with each instance bounded by `--airflow-executor-timeout` / `airflow_executor_timeout` (default `300` seconds; see [CLI and INI options](../reference/cli-and-ini.md)).
- **Worker tracebacks**: `result.errors` carries only what the executor attaches; full worker tracebacks live under [`airflow_home`](../reference/fixtures.md#airflow_home)` / "logs"`.

To validate and run a custom `BaseExecutor` subclass, see [Custom components and plugins](custom-components.md).

## Process-state restoration across in-process runs

Every in-process render, context, and execution call (`render_task`, `task_context`, `run_task`, `dag_maker.run_ti`, `dag_maker.run`, `run_dag`, and `execute_dag_run`) runs inside a process-state guard that snapshots and restores the working directory (`cwd`, via an open directory descriptor) and `os.environ` on exit, including when a task raises. Session-wide, `painbox` also intercepts `logging.config.dictConfig` so Airflow's logging configuration cannot drop pytest's root handlers (`caplog`, live logs, or `--log-file`).

Mutations to arbitrary Python module globals, `sys.path`, or custom logging handlers are not rolled back automatically. Use `monkeypatch` for module-level stubs, or `@pytest.mark.airflow_isolated` (see [Environment, state, API, and xdist](environments.md) and [Markers](../reference/markers.md)) when a test needs a fresh Python process.
