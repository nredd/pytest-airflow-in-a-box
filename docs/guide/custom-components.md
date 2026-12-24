# Custom components and plugins

Custom Airflow extensions -- timetables, listeners, executors, XCom backends, priority weight strategies, notifiers, secrets backends, cluster policies, and plugins -- often carry little or no enforcement at class-definition time. `Timetable` is a `typing.Protocol`, `BaseExecutor` is not an ABC, and listeners or policy hooks have no base class at all, so shape bugs frequently ship unnoticed until a scheduler, Dag processor, or worker hits them.

`painbox` tests custom components in four stages, from zero-cost static checks up to real entry-point discovery. For exhaustive problem-code, fixture, and marker tables, see [Python API and matchers](../reference/python-api.md), [Fixtures](../reference/fixtures.md), and [Markers](../reference/markers.md).

## Stage 1 -- Static contract checks

`check_component` runs pure, additive static conformance checks against a class or instance without bootstrapping Airflow, touching the metadata database, or constructing the class. It never raises on the checked component itself; call `report.raise_for_problems()` or assert `report.ok` to turn findings into test failures.

On Airflow 2.x, only `ComponentKind.TIMETABLE` runs static checks; the 8 Airflow 3-only kinds return `report.ok == True` with no problems.

`ComponentKind` covers all 9 custom component kinds:

| `ComponentKind` | Value | Airflow support |
| --- | --- | --- |
| `ComponentKind.TIMETABLE` | `"timetable"` | Airflow 2.x and 3.x |
| `ComponentKind.LISTENER` | `"listener"` | Airflow 3.x |
| `ComponentKind.EXECUTOR` | `"executor"` | Airflow 3.x |
| `ComponentKind.XCOM` | `"xcom"` | Airflow 3.x |
| `ComponentKind.WEIGHT_STRATEGY` | `"weight-strategy"` | Airflow 3.x |
| `ComponentKind.NOTIFIER` | `"notifier"` | Airflow 3.x |
| `ComponentKind.SECRETS_BACKEND` | `"secrets-backend"` | Airflow 3.x |
| `ComponentKind.POLICY` | `"policy"` | Airflow 3.x |
| `ComponentKind.PLUGIN` | `"plugin"` | Airflow 3.x |

```python
from typing import Any

from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable
from pendulum import DateTime

from painbox.components import ComponentKind, check_component


class HourlyOffsetTimetable(Timetable):
    def __init__(self, hours: int = 1) -> None:
        self.hours = hours

    def infer_manual_data_interval(self, *, run_after: DateTime) -> DataInterval:
        return DataInterval(start=run_after.subtract(hours=self.hours), end=run_after)

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        del last_automated_data_interval, restriction
        return None

    def serialize(self) -> dict[str, Any]:
        return {"hours": self.hours}

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> "HourlyOffsetTimetable":
        return cls(hours=data["hours"])


def test_timetable_contract() -> None:
    # Auto-classified by base class, or pass kind= explicitly for duck-typed components.
    report = check_component(HourlyOffsetTimetable(hours=2), kind=ComponentKind.TIMETABLE)
    report.raise_for_problems()
```

### Class vs instance checks

Because `check_component` never calls `__init__`, two checks only run when you pass an already-built instance rather than a bare class:

- `timetable-serialize-not-json` -- invokes `instance.serialize()` and verifies it returns a JSON-serializable `dict`.
- `notifier-template-fields-unresolvable` -- verifies that every entry in `instance.template_fields` resolves as an attribute on the instance (and catches missing-comma string mistakes like `("message")`).

Every other check works on both bare classes and instances. See [Python API and matchers](../reference/python-api.md) for all 22 `ComponentProblem.code` entries (21 static checks plus `timetable-round-trip-mismatch`).

## Stage 2 -- In-process runtime sandbox (`airflow_components`)

On Airflow 3, the function-scoped `airflow_components` fixture registers custom components into Airflow's live registries for one test and automatically restores every cache and registry at teardown. Every registration method runs `check_component` first and raises `ComponentContractError` on conformance problems (or `ComponentSandboxError` on sandbox-level misuse). For components that auto-classify unambiguously (a single plugin, listener, executor, secrets backend, timetable, or priority weight strategy), [`airflow_components.round_trip`](../reference/fixtures.md#airflow_components) validates and registers the component with default arguments in one call.

At teardown, `airflow_components` restores all 10 Airflow global caches and registries automatically, isolating each restore step so one failure never skips the remaining cleanups:

1. `ExecutorLoader` caches and alias mappings.
2. `secrets_backend_list`.
3. `task_instance_mutation_hook.is_noop`.
4. Core `ListenerManager` plugins.
5. Task SDK `ListenerManager` plugins (Airflow 3.2+).
6. `airflow.policies` pluggy manager plugins.
7. `sys.modules` entries loaded from the run's `plugins/` folder.
8. Core, Task SDK, and shared module-loading `plugins_manager` caches.
9. `airflow.macros` module attributes.
10. `airflow.settings` module attributes.

### Plugins

```python
from airflow.plugins_manager import AirflowPlugin, get_plugin_info

from painbox.types import ComponentRegistry


class AuditPlugin(AirflowPlugin):
    name = "audit_plugin"


def test_plugin_registration(airflow_components: ComponentRegistry) -> None:
    airflow_components.plugin(AuditPlugin)

    names = [entry["name"] for entry in get_plugin_info()]
    assert "audit_plugin" in names
```

### Listeners

Airflow 3.2+ splits listener hookspecs across two managers: the core manager (`airflow.listeners.listener`) handles lifecycle, task instance, DagRun, asset, and import-error hooks, while the Task SDK manager (`airflow.sdk.listener`) handles lifecycle and task-instance hooks. `airflow_components.listener(component, core=True, task=True)` registers with both by default and filters manager-scope findings to the managers you requested.

On Airflow 3.1.x, the Task SDK listener manager does not exist yet -- pass `task=False` (or use `airflow_components.round_trip(listener)`, which detects SDK listener availability automatically):

```python
from typing import Any

from airflow.listeners import hookimpl
from airflow.listeners.listener import get_listener_manager

from painbox.types import ComponentRegistry


class TaskRecorder:
    def __init__(self) -> None:
        self.succeeded: list[str] = []

    @hookimpl
    def on_task_instance_success(self, previous_state: Any, task_instance: Any) -> None:
        del previous_state
        self.succeeded.append(task_instance.task_id)


def test_listener_registers_core(airflow_components: ComponentRegistry) -> None:
    recorder = TaskRecorder()
    # Pass task=False for Airflow 3.1 compatibility, or omit on 3.2+ to register on both.
    airflow_components.listener(recorder, core=True, task=False)

    assert recorder in get_listener_manager().pm.get_plugins()
```

### Cluster policies

`airflow_components.policy(**hooks)` registers hookspec-named callables (`task_policy`, `dag_policy`, `task_instance_mutation_hook`, `pod_mutation_hook`, `get_airflow_context_vars`, `get_dagbag_import_timeout`) directly into Airflow's policy manager without writing `airflow_local_settings.py`. When you register `task_instance_mutation_hook`, `painbox` also flips `task_instance_mutation_hook.is_noop` to `False` (otherwise Airflow short-circuits and never invokes it) and restores the flag at teardown. Use [`dag_maker.create_ti`](../reference/fixtures.md#dag_maker) to create and inspect a persisted `TaskInstance` after the mutation hook runs:

```python
from typing import Any

from airflow.providers.standard.operators.empty import EmptyOperator

from painbox.types import ComponentRegistry, DagMaker


def test_task_instance_mutation_hook(
    airflow_components: ComponentRegistry,
    dag_maker: DagMaker,
) -> None:
    def route_to_gpu(task_instance: Any) -> None:
        task_instance.queue = "gpu"

    airflow_components.policy(task_instance_mutation_hook=route_to_gpu)

    with dag_maker():
        EmptyOperator(task_id="train")

    ti = dag_maker.create_ti("train")
    assert ti.queue == "gpu"
```

### Secrets backends

`airflow_components.secrets_backend(component, first=True)` inserts a `BaseSecretsBackend` subclass or instance at the front (`first=True`) or back (`first=False`) of core's `airflow.configuration.secrets_backend_list`, which Airflow queries through `Variable.get_variable_from_secrets` and `BaseHook.get_connection` on core:

```python
from airflow.models.variable import Variable
from airflow.secrets.base_secrets import BaseSecretsBackend

from painbox.types import ComponentRegistry


class StaticSecretsBackend(BaseSecretsBackend):
    def get_variable(self, key: str) -> str | None:
        return {"api_mode": "sandbox"}.get(key)


def test_custom_secrets_backend(airflow_components: ComponentRegistry) -> None:
    airflow_components.secrets_backend(StaticSecretsBackend(), first=True)

    assert Variable.get_variable_from_secrets("api_mode") == "sandbox"
```

### Priority weight strategies

Airflow 3's Dag serializer rejects any custom `PriorityWeightStrategy` not registered with the plugins manager. Register the class via `airflow_components.priority_weight_strategy(...)` before authoring the Dag, then inspect [`dag_maker.serialized_dag`](../reference/fixtures.md#dag_maker) to verify the deserialized scheduler-side task carries your strategy:

```python
from typing import Any

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.task.priority_strategy import PriorityWeightStrategy

from painbox.types import ComponentRegistry, DagMaker


class ConstantWeightStrategy(PriorityWeightStrategy):
    def get_weight(self, ti: Any) -> int:
        del ti
        return 42

    def __eq__(self, other: object) -> bool:
        return type(other) is type(self)

    def __hash__(self) -> int:
        return hash(type(self).__qualname__)


def test_priority_weight_strategy(
    airflow_components: ComponentRegistry,
    dag_maker: DagMaker,
) -> None:
    airflow_components.priority_weight_strategy(ConstantWeightStrategy)

    with dag_maker():
        EmptyOperator(task_id="weighted", weight_rule=ConstantWeightStrategy())

    assert dag_maker.serialized_dag is not None
    weight_rule = dag_maker.serialized_dag.get_task("weighted").weight_rule
    assert type(weight_rule) is ConstantWeightStrategy
```

### Custom executors end-to-end

On Airflow 3, a custom `BaseExecutor` overrides `sync`, `_process_workloads`, and `end` (plus `terminate` for completeness) and executes each `ExecuteTask` workload through `BaseExecutor.run_workload` on Airflow 3.3+ (falling back to `airflow.sdk.execution_time.supervisor.supervise` on 3.1-3.2). Define the executor at module scope in an importable module, register it under an alias with `airflow_components.executor`, and drive a Dag from `dag_bag` end-to-end via `run_dag(dag, executor=alias)`:

```python
# my_project/executors.py
from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from airflow.executors.base_executor import BaseExecutor


def _run_workload(workload: Any) -> None:
    runner = getattr(BaseExecutor, "run_workload", None)
    if runner is not None:
        runner(workload)
        return

    from airflow.configuration import conf
    from airflow.sdk.execution_time.supervisor import supervise

    base_url = conf.get("api", "base_url", fallback="/")
    if base_url.startswith("/"):
        base_url = f"http://localhost:8080{base_url}"
    supervise(
        ti=workload.ti,
        dag_rel_path=workload.dag_rel_path,
        bundle_info=workload.bundle_info,
        token=workload.token,
        server=conf.get(
            "core",
            "execution_api_server_url",
            fallback=f"{base_url.rstrip('/')}/execution/",
        ),
        log_path=workload.log_path,
    )


class SerialExecutor(BaseExecutor):
    is_local = True

    def sync(self) -> None:
        pass

    def _process_workloads(self, workload_items: Sequence[Any]) -> None:
        for workload in workload_items:
            key = (
                self.get_workload_key(workload)
                if hasattr(self, "get_workload_key")
                else workload.ti.key
            )
            queues = getattr(self, "executor_queues", None)
            if queues is not None:
                queues[workload.type].pop(key, None)
            else:
                self.queued_tasks.pop(key, None)
            try:
                _run_workload(workload)
            except Exception as error:
                self.fail(key, error)
            else:
                self.success(key)

    def end(self) -> None:
        pass

    def terminate(self) -> None:
        pass
```

```python
# tests/test_serial_executor.py
from typing import Any

from my_project.executors import SerialExecutor
from painbox.types import ComponentRegistry, RunDag


def test_serial_executor_runs_dag(
    dag_bag: Any,
    run_dag: RunDag,
    airflow_components: ComponentRegistry,
) -> None:
    alias = airflow_components.executor(SerialExecutor, alias="serial")

    result = run_dag(dag_bag.dags["daily_orders"], executor=alias)

    assert result.success
    assert result.states == {"extract": "success", "load": "success"}
```

Because executor workers re-import the Dag file in a subprocess and report back to the lazy `api_server_url` Task Execution API, `dag` must live inside the configured Dag folder (`dag_bag`), not inline inside `dag_maker`. Control the per-task settle timeout with `--airflow-executor-timeout` / `airflow_executor_timeout` (default `300` seconds).

## Stage 3 -- Custom timetables end-to-end

Test custom timetables in three layers across Airflow 2.x and 3.x:

1. **Pure unit tests (2.x and 3.x, DB-free).** `next_dagrun_info` and `infer_manual_data_interval` are pure methods on `DataInterval` and `TimeRestriction` -- call them directly with no fixture or registration.
2. **Serialization round trip (3.x).** Call `airflow_components.serialization_round_trip(instance)` to register the timetable, run `decode_timetable(encode_timetable(instance))`, and verify class identity, `serialize()` payload symmetry, and `__eq__` equality (raising `ComponentContractError` with `timetable-round-trip-mismatch` on any discrepancy). Pass an instance, not a bare class.
3. **Authoring and scheduling with `dag_maker` (2.x and 3.x).** On Airflow 3, passing `schedule=MyTimetable(...)` to `dag_maker(...)` automatically registers the timetable through the component sandbox if Airflow's timetable lookup does not already resolve it. On Airflow 2, register the timetable first via `airflow_plugins_folder` or an `airflow.plugins` entry point (using `@pytest.mark.airflow_isolated` or an installed plugin). In both families, the class **must be defined at module scope** (no `<locals>` in `__qualname__`), because Airflow resolves custom timetables by qualified name during deserialization.

On Airflow 3.2+, the authoring `DAG.timetable` returned by `with dag_maker(...) as dag:` moved into the Task SDK and no longer exposes scheduling methods like `infer_manual_data_interval`. Use `dag_maker.timetable` instead -- it always returns the persisted scheduler-side timetable on every certified Airflow 2.x and 3.x release:

```python
from datetime import UTC, datetime
from typing import Any

import pendulum
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable

try:
    from airflow.providers.standard.operators.empty import EmptyOperator
except ModuleNotFoundError:
    from airflow.operators.empty import EmptyOperator

from painbox.types import ComponentRegistry, DagMaker


class FixedWindowTimetable(Timetable):
    def __init__(self, hours: int = 2) -> None:
        self.hours = hours

    def infer_manual_data_interval(self, *, run_after: pendulum.DateTime) -> DataInterval:
        return DataInterval(start=run_after.subtract(hours=self.hours), end=run_after)

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        del last_automated_data_interval, restriction
        return None

    def serialize(self) -> dict[str, Any]:
        return {"hours": self.hours}

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> "FixedWindowTimetable":
        return cls(hours=data["hours"])


def test_timetable_unit_logic() -> None:
    tt = FixedWindowTimetable(hours=2)
    run_after = pendulum.datetime(2026, 1, 15, 6, 0, tz="UTC")
    interval = tt.infer_manual_data_interval(run_after=run_after)
    assert interval == DataInterval(
        start=pendulum.datetime(2026, 1, 15, 4, 0, tz="UTC"),
        end=run_after,
    )


def test_timetable_round_trip(airflow_components: ComponentRegistry) -> None:
    airflow_components.serialization_round_trip(FixedWindowTimetable(hours=3))


def test_timetable_in_dag_maker(dag_maker: DagMaker) -> None:
    with dag_maker(schedule=FixedWindowTimetable(hours=2)):
        EmptyOperator(task_id="work")

    run_after = pendulum.instance(datetime(2026, 1, 15, 6, 0, tzinfo=UTC))
    interval = dag_maker.timetable.infer_manual_data_interval(run_after=run_after)
    assert (interval.end - interval.start).total_seconds() == 7200
```

## Stage 4 -- Process-wide wiring and entry-point discovery

In-process sandboxing cannot cover two real deployment paths: import-time configuration that Airflow binds once per process (such as `core.xcom_backend`), and setuptools entry-point discovery (which reads installed `dist-info` metadata through cached `importlib.metadata` lookups). Use the right process-wide mechanism for each:

- **Import-time `core.xcom_backend` (`airflow_config` INI).** `airflow.sdk.execution_time.xcom` resolves `core.xcom_backend` at module import time. Declare `"core.xcom_backend = my_project.xcom.CustomXComBackend"` in the `airflow_config` INI option (see [Environment, state, API, and xdist](environments.md)) so it is exported before Airflow is imported.
- **Drop-in plugins directory (`airflow_plugins_folder` INI).** Point `airflow_plugins_folder = "plugins"` in `pyproject.toml` to symlink every entry of your project's `plugins/` directory into `AIRFLOW_HOME/plugins/` before Airflow starts.
- **Real setuptools entry-point discovery (`@pytest.mark.airflow_isolated`).** Use `@pytest.mark.airflow_isolated(entry_points=..., environment=...)` to test packaging wiring for `apache_airflow_provider` (with a live `ProvidersManager`), `airflow.plugins`, `airflow.policy`, or per-test `AIRFLOW__*` overrides that must apply before Airflow is imported:

```python
import pytest


@pytest.mark.airflow_isolated(
    entry_points={
        "apache_airflow_provider": "provider_info = my_provider:get_provider_info",
    },
    name="my-provider",
)
def test_provider_discovered_by_providers_manager() -> None:
    from airflow.providers_manager import ProvidersManager

    manager = ProvidersManager()
    assert "my-provider" in manager.providers
    assert manager.providers["my-provider"].version == "0.0.0"
```

`painbox` writes a synthetic `<name>-0.0.0.dist-info` directory, prepends it to `PYTHONPATH`, and spawns a one-shot child pytest process that inherits the parent's `AIRFLOW_HOME` and metadata database, then replays the child's test reports into the parent session.

Two operational constraints apply:

- **Per-module batching.** All tests in the same module with an identical `airflow_isolated` payload share a single child process, so process-spawn cost scales with distinct isolation payloads rather than individual tests.
- **Serial execution only.** `airflow_isolated` is refused on `pytest-xdist` workers (`pytest.UsageError`); run isolated discovery tests in a separate serial pytest invocation without `-n`.

See [Markers](../reference/markers.md) for the full `airflow_isolated` keyword contract (`entry_points`, `environment`, `name`, `timeout`).
