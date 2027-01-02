"""Test task-run compatibility branches without executing Airflow workers."""

from __future__ import annotations

import asyncio
import re
import sys
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from airflow.sdk import DAG, TaskGroup, task, task_group
from airflow.utils.state import TaskInstanceState

from painbox._compat import taskrun
from painbox._compat.capabilities import (
    AirflowFamily,
    TaskInstanceRunner,
    TaskInstanceStorage,
)
from painbox.taskinstance import (
    DEFAULT_TRIGGER_TIMEOUT,
    TaskResolutionError,
    TriggerExecutionError,
    execute_dag_run,
    ordered_task_instances,
    run_task_instance,
    run_trigger,
)


class _Session:
    """Record transaction and identity-map lifecycle operations."""

    def __init__(self, lookup_result: Any = None) -> None:
        """Initialize lifecycle counters.

        Parameters:
            lookup_result: Any returned by the persisted-instance identity query
                (`_run_sdk_task_instance` selects the fresh row itself since Airflow
                3.2.0's `TaskInstance.get_task_instance` dropped `dag_id` from its
                filter), or None for tests that never reach the runner.
        """

        self.commits = 0
        self.expirations = 0
        self.lookup_result = lookup_result

    def commit(self) -> None:
        """Record one commit."""

        self.commits += 1

    def expire_all(self) -> None:
        """Record one identity-map expiration."""

        self.expirations += 1

    def execute(self, query: Any) -> Any:
        """Serve the identity query with the preset persisted-row result.

        Parameters:
            query: Any containing the SQLAlchemy select (unused by the fake).

        Returns:
            Any exposing `scalar_one_or_none` like a SQLAlchemy result.
        """

        del query
        return SimpleNamespace(scalar_one_or_none=lambda: self.lookup_result)


class _TaskInstance:
    """Expose the task-instance behavior required by both runner branches."""

    dag_id = "compat_dag"
    run_id = "compat_run"
    task_id = "compat_task"
    map_index = -1

    def __init__(self) -> None:
        """Initialize recorded calls and representative state."""

        self.task: Any = None
        self.run_kwargs: dict[str, Any] | None = None
        self.check_kwargs: dict[str, Any] | None = None
        self.refreshes = 0
        self.state: Any = None
        self.try_number = 0
        self.next_method: str | None = None
        self.start_date: Any = "previously started"

    def refresh_from_task(self, task: Any, **kwargs: Any) -> None:
        """Attach a task while accepting release-specific keywords."""

        del kwargs
        self.task = task

    def run(self, **kwargs: Any) -> None:
        """Record legacy execution arguments."""

        self.run_kwargs = kwargs

    def refresh_from_db(self, **kwargs: Any) -> None:
        """Record a persisted-state refresh."""

        del kwargs
        self.refreshes += 1

    def check_and_change_state_before_execution(self, **kwargs: Any) -> bool:
        """Record dependency arguments and permit execution."""

        self.check_kwargs = kwargs
        return True

    def set_state(self, state: Any, **kwargs: Any) -> bool:
        """Record one state transition."""

        del kwargs
        self.state = state
        return True


class _EmptyTrigger:
    """Complete without emitting a trigger event."""

    cleaned = False

    async def run(self):
        if False:
            yield None

    async def cleanup(self) -> None:
        type(self).cleaned = True


class _EventTrigger:
    """Emit one event, then record cleanup."""

    def __init__(self, value: int) -> None:
        """Store the payload yielded by ``run``."""

        self.value = value
        self.cleaned = False

    async def run(self):
        """Yield one payload, then a second the caller must never observe."""

        yield {"value": self.value}
        yield {"value": None}

    async def cleanup(self) -> None:
        """Record cleanup."""

        self.cleaned = True


class _SilentTrigger:
    """Await far longer than any test timeout without emitting an event."""

    def __init__(self) -> None:
        """Initialize the cleanup flag."""

        self.cleaned = False

    async def run(self):
        """Sleep, then yield an event no caller waits for."""

        await asyncio.sleep(30)
        yield {"value": "late"}

    async def cleanup(self) -> None:
        """Record cleanup."""

        self.cleaned = True


class _SyncRunTrigger:
    """Return a plain value from ``run`` instead of an async iterator."""

    def run(self) -> None:
        """Return a non-iterable value."""

        return

    async def cleanup(self) -> None:
        """Do nothing."""


def _capabilities(
    runner: TaskInstanceRunner,
    *,
    dag_run_refresh: bool = False,
) -> SimpleNamespace:
    """Build the capability fields consumed by the task-run shim.

    Parameters:
        runner: TaskInstanceRunner selecting the tested branch.
        dag_run_refresh: bool indicating DagRun-aware task refresh support.

    Returns:
        types.SimpleNamespace containing the required capability values.
    """

    return SimpleNamespace(
        family=(AirflowFamily.V2 if runner is TaskInstanceRunner.LEGACY_RUN else AirflowFamily.V3),
        task_instance_runner=runner,
        refresh_from_task_supports_dag_run=dag_run_refresh,
        task_instance_storage=TaskInstanceStorage.SINGLE_ROW,
    )


def test_legacy_runner_forwards_every_flag_and_refreshes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Forward the complete 3.1 call contract by keyword and return the original TI."""

    ti: Any = _TaskInstance()
    task: Any = object()
    session: Any = _Session()
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.LEGACY_RUN),
    )

    result = run_task_instance(
        ti,
        task,
        ignore_depends_on_past=True,
        ignore_task_deps=True,
        ignore_ti_state=True,
        mark_success=True,
        session=session,
    )

    assert result is ti
    assert ti.task is task
    assert ti.run_kwargs == {
        "ignore_depends_on_past": True,
        "ignore_task_deps": True,
        "ignore_ti_state": True,
        "mark_success": True,
        "session": session,
    }
    assert session.expirations == 1
    assert ti.refreshes == 1


def test_legacy_runner_resolves_attached_task_without_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use the TI's attached task and refresh through Airflow's implicit session."""

    ti: Any = _TaskInstance()
    attached_task: Any = object()
    ti.task = attached_task
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.LEGACY_RUN),
    )

    result = run_task_instance(ti)

    assert result is ti
    assert ti.task is attached_task
    assert ti.refreshes == 1


def test_runner_resolves_task_from_persisted_dagrun(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resolve an omitted task from persisted DagRun metadata when none is attached."""

    ti: Any = _TaskInstance()
    persisted_task: Any = object()
    scheduler_dag = SimpleNamespace(get_task=lambda _task_id: persisted_task)
    ti.get_dagrun = lambda: SimpleNamespace(get_dag=lambda: scheduler_dag)
    monkeypatch.setattr(taskrun, "lookup_authoring_dag", lambda _dag_id: None)
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.LEGACY_RUN),
    )

    result = run_task_instance(ti)

    assert result is ti
    assert ti.task is persisted_task


def test_resolve_task_prefers_registered_authoring_dag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resolve a detached instance through the registered authoring Dag."""

    ti: Any = _TaskInstance()
    registered_task: Any = object()
    authoring_dag = SimpleNamespace(
        task_dict={"compat_task": registered_task},
        get_task=lambda _task_id: registered_task,
    )
    ti.get_dagrun = lambda **_kwargs: pytest.fail("DagRun fallback must not run")
    monkeypatch.setattr(taskrun, "lookup_authoring_dag", lambda _dag_id: authoring_dag)
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.LEGACY_RUN),
    )

    result = run_task_instance(ti)

    assert result is ti
    assert ti.task is registered_task


def test_resolve_task_falls_back_when_task_absent_from_registered_dag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use the DagRun fallback when the registered Dag lacks the task identifier."""

    ti: Any = _TaskInstance()
    persisted_task: Any = object()
    scheduler_dag = SimpleNamespace(get_task=lambda _task_id: persisted_task)
    ti.get_dagrun = lambda: SimpleNamespace(get_dag=lambda: scheduler_dag)
    monkeypatch.setattr(
        taskrun,
        "lookup_authoring_dag",
        lambda _dag_id: SimpleNamespace(task_dict={}),
    )
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.LEGACY_RUN),
    )

    result = run_task_instance(ti)

    assert result is ti
    assert ti.task is persisted_task


def _prepare_sdk_runner(
    monkeypatch: pytest.MonkeyPatch,
    result: Any,
    *,
    dag_run_refresh: bool = False,
) -> list[tuple[Any, Any]]:
    """Install deterministic Airflow 3.2+ task-run internals.

    The persisted-instance lookup is served by `_Session.lookup_result`, not patched
    here: `_run_sdk_task_instance` queries the full identity itself since Airflow
    3.2.0's `TaskInstance.get_task_instance` dropped `dag_id` from its filter.

    Parameters:
        monkeypatch: pytest.MonkeyPatch applying replacements.
        result: Any returned by Airflow's private task runner.
        dag_run_refresh: bool selecting the Airflow 3.3 refresh signature.

    Returns:
        list[tuple[Any, Any]] recording private runner invocations.
    """

    calls: list[tuple[Any, Any]] = []
    dag_run = object()
    scheduler_task = object()
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(
            TaskInstanceRunner.SDK_RUN_TASK,
            dag_run_refresh=dag_run_refresh,
        ),
    )
    monkeypatch.setattr(
        taskrun, "_scheduler_task", lambda _instance, _session: (dag_run, scheduler_task)
    )

    def run_task(*, ti: Any, task: Any) -> Any:
        """Record and return one private runner result."""

        calls.append((ti, task))
        return result

    from airflow.sdk.definitions import dag as sdk_dag

    monkeypatch.setattr(sdk_dag, "_run_task", run_task)
    return calls


def test_sdk_runner_checks_dependencies_and_refreshes_original(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Apply every supported dependency flag before private Task SDK execution."""

    ti: Any = _TaskInstance()
    session: Any = _Session()
    task: Any = object()
    calls = _prepare_sdk_runner(monkeypatch, SimpleNamespace(error=None), dag_run_refresh=True)

    result = run_task_instance(
        ti,
        task,
        ignore_depends_on_past=True,
        ignore_task_deps=True,
        ignore_ti_state=True,
        session=session,
    )

    assert result is ti
    assert ti.check_kwargs == {
        "ignore_depends_on_past": True,
        "ignore_task_deps": True,
        "ignore_ti_state": True,
        "mark_success": False,
        "session": session,
    }
    assert calls == [(ti, task)]
    assert session.commits == 2
    assert session.expirations == 1
    assert ti.refreshes == 1


@pytest.mark.parametrize(
    ("state", "next_method"),
    [
        (TaskInstanceState.SCHEDULED, None),
        (TaskInstanceState.QUEUED, None),
        (TaskInstanceState.RUNNING, None),
        (TaskInstanceState.DEFERRED, None),
        (TaskInstanceState.UP_FOR_RESCHEDULE, None),
        (None, "execute_complete"),
    ],
)
def test_continuing_attempt_preserves_its_counter(
    monkeypatch: pytest.MonkeyPatch, state: Any, next_method: str | None
) -> None:
    """Preserve counters already assigned by scheduling or a prior execution.

    Parameters:
        monkeypatch: pytest.MonkeyPatch installing Airflow runner doubles.
        state: Any containing the instance's pre-execution state.
        next_method: str | None identifying a deferred continuation.
    """

    ti: Any = _TaskInstance()
    ti.state = state
    ti.next_method = next_method
    ti.try_number = 4
    session: Any = _Session()
    _prepare_sdk_runner(monkeypatch, SimpleNamespace(error=None))

    task: Any = object()
    run_task_instance(ti, task, session=session)

    assert ti.try_number == 4


def test_never_started_successor_keeps_its_attempt_number(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the number an Airflow 3.4 retry or clear already assigned to its new row.

    Parameters:
        monkeypatch: pytest.MonkeyPatch installing Airflow runner doubles.
    """

    ti: Any = _TaskInstance()
    ti.try_number = 2
    ti.start_date = None
    session: Any = _Session()
    _prepare_sdk_runner(monkeypatch, SimpleNamespace(error=None))
    capabilities = _capabilities(TaskInstanceRunner.SDK_RUN_TASK)
    capabilities.task_instance_storage = TaskInstanceStorage.PER_ATTEMPT
    monkeypatch.setattr(taskrun, "resolve_capabilities", lambda: capabilities)

    task: Any = object()
    run_task_instance(ti, task, session=session)

    assert ti.try_number == 2


@pytest.mark.parametrize("raises", [False, True])
def test_airflow31_advances_attempt_between_gate_and_raw_execution(
    monkeypatch: pytest.MonkeyPatch, raises: bool
) -> None:
    """Apply scheduler counters before Airflow 3.1's raw entry point too.

    Parameters:
        monkeypatch: pytest.MonkeyPatch installing Airflow runner doubles.
        raises: bool selecting an execution failure to exercise refresh cleanup.
    """

    ti: Any = _TaskInstance()
    session: Any = _Session()
    _prepare_sdk_runner(monkeypatch, SimpleNamespace(error=None))
    capabilities = _capabilities(TaskInstanceRunner.LEGACY_RUN)
    capabilities.family = AirflowFamily.V3
    monkeypatch.setattr(taskrun, "resolve_capabilities", lambda: capabilities)
    attempts = []

    def raw_run() -> None:
        """Observe the task-visible counter before optionally failing."""

        attempts.append(ti.try_number)
        if raises:
            raise ValueError("raw execution failed")

    ti._run_raw_task = raw_run
    task: Any = object()
    if raises:
        with pytest.raises(ValueError, match="raw execution failed"):
            run_task_instance(ti, task, session=session)
    else:
        assert run_task_instance(ti, task, session=session) is ti

    assert attempts == [1]
    assert ti.refreshes == 1


def test_sdk_mark_success_skips_private_runner(monkeypatch: pytest.MonkeyPatch) -> None:
    """Set persisted success without invoking authored task code."""

    ti: Any = _TaskInstance()
    session: Any = _Session()
    task: Any = object()
    calls = _prepare_sdk_runner(monkeypatch, SimpleNamespace(error=None))

    result = run_task_instance(ti, task, mark_success=True, session=session)

    assert result is ti
    assert calls == []
    assert ti.state == TaskInstanceState.SUCCESS
    assert session.commits == 2
    assert session.expirations == 1


def test_sdk_runner_rejects_detached_task_instance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Require a metadata session before Execution API-backed task execution."""

    from sqlalchemy import orm

    ti: Any = _TaskInstance()
    task: Any = object()
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.SDK_RUN_TASK),
    )
    monkeypatch.setattr(orm, "object_session", lambda _instance: None)

    with pytest.raises(RuntimeError, match="requires a persisted task instance"):
        run_task_instance(ti, task)


@pytest.mark.parametrize("failure_point", ["session", "dag_run", "scheduler_dag"])
def test_scheduler_task_resolution_errors_are_actionable(
    monkeypatch: pytest.MonkeyPatch,
    failure_point: str,
) -> None:
    """Retain each missing persisted scheduler resource as the domain-error cause."""

    from airflow.models.serialized_dag import SerializedDagModel

    ti: Any = _TaskInstance()
    if failure_point == "session":
        session: Any = None
    else:
        dag_run = None if failure_point == "dag_run" else object()
        session = SimpleNamespace(scalar=lambda _query: dag_run)
    scheduler_dag = None if failure_point == "scheduler_dag" else object()

    def get_dag(_dag_id: str, *, session: Any) -> Any:
        """Return or omit representative serialized Dag metadata."""

        del session
        return scheduler_dag

    monkeypatch.setattr(
        SerializedDagModel,
        "get_dag",
        staticmethod(get_dag),
    )
    resolved_session: Any = session

    with pytest.raises(TaskResolutionError, match="scheduler task") as caught:
        taskrun._scheduler_task(ti, resolved_session)

    assert isinstance(caught.value.__cause__, RuntimeError)


def test_sdk_dependency_rejection_returns_refreshed_original(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return without execution when Airflow's dependency gate rejects the TI."""

    ti: Any = _TaskInstance()
    ti.check_and_change_state_before_execution = lambda **_kwargs: False
    session: Any = _Session()
    task: Any = object()
    calls = _prepare_sdk_runner(monkeypatch, SimpleNamespace(error=None))

    result = run_task_instance(ti, task, session=session)

    assert result is ti
    assert calls == []
    assert ti.try_number == 0
    assert session.expirations == 1
    assert ti.refreshes == 1


def test_sdk_no_result_raises_after_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report an absent private result only after refreshing persisted side effects."""

    ti: Any = _TaskInstance()
    session: Any = _Session()
    task: Any = object()
    _prepare_sdk_runner(monkeypatch, None)

    with pytest.raises(RuntimeError, match="failed to finish with a result"):
        run_task_instance(ti, task, session=session)

    assert session.expirations == 1
    assert ti.refreshes == 1


def test_sdk_result_error_is_propagated_after_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    """Raise Airflow's original task error after refreshing the caller-owned TI."""

    ti: Any = _TaskInstance()
    session: Any = _Session()
    task: Any = object()
    failure = ValueError("task failed")
    _prepare_sdk_runner(monkeypatch, SimpleNamespace(error=failure))

    with pytest.raises(ValueError, match="task failed") as caught:
        run_task_instance(ti, task, session=session)

    assert caught.value is failure
    assert session.expirations == 1
    assert ti.refreshes == 1


def test_run_triggerer_returns_a_non_deferred_task(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave a terminal task alone when trigger execution was requested."""

    ti: Any = _TaskInstance()
    ti.state = TaskInstanceState.SUCCESS
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.LEGACY_RUN),
    )

    task: Any = object()
    result = run_task_instance(ti, task, run_triggerer=True)

    assert result is ti


def test_legacy_run_triggerer_resumes_a_deferred_task(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resume through the legacy runner after submitting one trigger event."""

    ti: Any = _TaskInstance()
    states = iter([TaskInstanceState.DEFERRED, TaskInstanceState.SUCCESS])

    def run(**kwargs: Any) -> None:
        ti.run_kwargs = kwargs
        ti.state = next(states)

    ti.run = run
    resumed: list[Any] = []
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.LEGACY_RUN),
    )
    monkeypatch.setattr(
        taskrun,
        "_resume_deferred_task_instance",
        lambda instance, session, *, trigger_timeout: resumed.append(
            (instance, session, trigger_timeout)
        ),
    )
    session: Any = _Session()

    task: Any = object()
    result = run_task_instance(ti, task, run_triggerer=True, session=session)

    assert result.state == TaskInstanceState.SUCCESS
    assert resumed == [(ti, session, DEFAULT_TRIGGER_TIMEOUT)]
    assert ti.run_kwargs["ignore_ti_state"] is True


def test_resume_deferred_requires_a_session() -> None:
    """Reject trigger execution detached from persisted metadata."""

    ti: Any = _TaskInstance()
    with pytest.raises(RuntimeError, match="requires a persisted task instance session"):
        taskrun._resume_deferred_task_instance(ti, None)


def test_resume_deferred_requires_a_trigger(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report a deferred task whose trigger relationship is missing."""

    ti: Any = _TaskInstance()
    ti.trigger_id = None
    session: Any = _Session()
    legacy_module: Any = ModuleType("airflow.utils.module_loading")
    legacy_module.import_string = lambda _path: None
    monkeypatch.setitem(sys.modules, "airflow.sdk._shared.module_loading", None)
    monkeypatch.setitem(sys.modules, "airflow.utils.module_loading", legacy_module)

    with pytest.raises(RuntimeError, match="has no persisted trigger"):
        taskrun._resume_deferred_task_instance(ti, session)


def test_resume_deferred_requires_the_trigger_row() -> None:
    """Report a trigger identifier with no metadata row."""

    ti: Any = _TaskInstance()
    ti.trigger_id = 7
    session: Any = SimpleNamespace(
        expire_all=lambda: None,
        get=lambda _model, _identity: None,
    )

    with pytest.raises(RuntimeError, match="trigger '7' is absent"):
        taskrun._resume_deferred_task_instance(ti, session)


def test_resume_deferred_requires_one_event() -> None:
    """Report a trigger that finishes without yielding an event."""

    ti: Any = _TaskInstance()
    ti.trigger_id = 8
    row = SimpleNamespace(classpath=f"{__name__}._EmptyTrigger", kwargs={})
    session: Any = SimpleNamespace(
        expire_all=lambda: None,
        get=lambda _model, _identity: row,
    )
    _EmptyTrigger.cleaned = False

    with pytest.raises(RuntimeError, match="completed without an event"):
        taskrun._resume_deferred_task_instance(ti, session)

    assert _EmptyTrigger.cleaned is True


def test_run_trigger_returns_the_first_event() -> None:
    """Stop at the first event and clean the trigger up."""

    trigger = _EventTrigger(42)

    event = run_trigger(trigger)

    assert event == {"value": 42}
    assert trigger.cleaned is True


def test_run_trigger_reports_a_trigger_without_events() -> None:
    """Name a trigger whose generator completes without yielding."""

    _EmptyTrigger.cleaned = False

    with pytest.raises(TriggerExecutionError, match="completed without an event"):
        run_trigger(_EmptyTrigger())

    assert _EmptyTrigger.cleaned is True


def test_run_trigger_reports_a_timeout() -> None:
    """Bound a trigger that never emits and retain the timeout cause."""

    trigger = _SilentTrigger()
    expected = re.escape("yielded no event within '0.01' seconds")

    with pytest.raises(TriggerExecutionError, match=expected) as caught:
        run_trigger(trigger, timeout=0.01)

    assert isinstance(caught.value.__cause__, asyncio.TimeoutError)
    assert trigger.cleaned is True


def test_run_trigger_rejects_a_non_positive_timeout() -> None:
    """Reject a timeout that can never admit an event."""

    with pytest.raises(ValueError, match="`timeout` must be positive, got '0'"):
        run_trigger(_EventTrigger(1), timeout=0)


def test_run_trigger_rejects_a_non_trigger() -> None:
    """Name the trigger methods a supplied object is missing."""

    with pytest.raises(TypeError, match="lacks 'run', 'cleanup'"):
        run_trigger(object())


def test_run_trigger_rejects_a_synchronous_run() -> None:
    """Reject a ``run`` that does not return an async iterator."""

    with pytest.raises(TypeError, match="did not return an async iterator"):
        run_trigger(_SyncRunTrigger())


def test_resume_deferred_forwards_the_trigger_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pass the caller's trigger timeout through to ``run_trigger``."""

    ti: Any = _TaskInstance()
    ti.trigger_id = 9
    row = SimpleNamespace(classpath=f"{__name__}._EventTrigger", kwargs={"value": 7})
    submitted: list[Any] = []
    trigger_module: Any = SimpleNamespace(
        Trigger=SimpleNamespace(
            submit_event=lambda trigger_id, event, session: submitted.append(
                (trigger_id, event, session)
            )
        )
    )
    monkeypatch.setitem(sys.modules, "airflow.models.trigger", trigger_module)
    timeouts: list[float] = []

    def fake_run_trigger(trigger: Any, *, timeout: float) -> Any:
        timeouts.append(timeout)
        return {"value": trigger.value}

    monkeypatch.setattr(taskrun, "run_trigger", fake_run_trigger)
    session: Any = SimpleNamespace(
        commit=lambda: None,
        expire_all=lambda: None,
        get=lambda _model, _identity: row,
    )

    taskrun._resume_deferred_task_instance(ti, session, trigger_timeout=1.5)

    assert timeouts == [1.5]
    assert submitted == [(9, {"value": 7}, session)]


def test_missing_task_resolution_retains_cause(monkeypatch: pytest.MonkeyPatch) -> None:
    """Name missing task metadata, hint at the fix, and retain the Airflow lookup failure."""

    ti: Any = _TaskInstance()
    failure = LookupError("missing DagRun")

    def fail_lookup(**kwargs: Any) -> None:
        """Raise the representative persisted-task lookup failure."""

        del kwargs
        raise failure

    ti.get_dagrun = fail_lookup
    monkeypatch.setattr(taskrun, "lookup_authoring_dag", lambda _dag_id: None)

    with pytest.raises(TaskResolutionError, match="compat_task") as caught:
        run_task_instance(ti)

    assert caught.value.__cause__ is failure
    assert "pass `task=dag.get_task('compat_task')`" in str(caught.value)


def test_ordered_task_instances_sorts_graph_then_map_index() -> None:
    """Keep mapped instances adjacent and ascending within topological rank."""

    task_instances = [
        SimpleNamespace(task_id="a_downstream", map_index=-1),
        SimpleNamespace(task_id="z_upstream", map_index=2),
        SimpleNamespace(task_id="z_upstream", map_index=0),
        SimpleNamespace(task_id="z_upstream", map_index=1),
    ]
    dag_run: Any = SimpleNamespace(
        run_id="ordered",
        get_task_instances=lambda **_kwargs: task_instances,
    )
    dag = SimpleNamespace(
        dag_id="ordered_dag",
        topological_sort=lambda: [
            SimpleNamespace(task_id="z_upstream"),
            SimpleNamespace(task_id="a_downstream"),
        ],
    )

    assert [(ti.task_id, ti.map_index) for ti in ordered_task_instances(dag_run, dag)] == [
        ("z_upstream", 0),
        ("z_upstream", 1),
        ("z_upstream", 2),
        ("a_downstream", -1),
    ]


def test_ordered_task_instances_rejects_unknown_task_ids() -> None:
    """Report every fetched task ID absent from the supplied Dag graph."""

    dag_run: Any = SimpleNamespace(
        run_id="unknown_tasks",
        get_task_instances=lambda **_kwargs: [
            SimpleNamespace(task_id="missing_b", map_index=-1),
            SimpleNamespace(task_id="missing_a", map_index=-1),
        ],
    )
    dag = SimpleNamespace(
        dag_id="known_dag",
        topological_sort=lambda: [SimpleNamespace(task_id="known")],
    )

    session: Any = object()
    with pytest.raises(ValueError, match="'missing_a', 'missing_b'"):
        ordered_task_instances(dag_run, dag, session=session)


class _ExecutionTaskInstance:
    """Expose the instance surface ``execute_dag_run`` reads and mutates."""

    def __init__(
        self,
        task_id: str,
        map_index: int = -1,
        state: Any = None,
        xcom: Any = None,
    ) -> None:
        """Store identity, state, and the value ``xcom_pull`` returns.

        Parameters:
            task_id: str identifying the task.
            map_index: int identifying the mapped instance, or ``-1`` when unmapped.
            state: Any containing the initial persisted state.
            xcom: Any returned by ``xcom_pull``.
        """

        self.task_id = task_id
        self.map_index = map_index
        self.state = state
        self.xcom = xcom
        self.pull_kwargs: dict[str, Any] | None = None

    def xcom_pull(self, **kwargs: Any) -> Any:
        """Record the pull arguments and return the stored value.

        Parameters:
            kwargs: Any containing the pull keyword arguments.

        Returns:
            Any containing the stored xcom value.
        """

        self.pull_kwargs = kwargs
        return self.xcom


class _ExecutionDagRun:
    """Expose the DagRun surface ``execute_dag_run`` drives, with a scripted settle."""

    def __init__(self, tis: list[_ExecutionTaskInstance], settle: Any = None) -> None:
        """Store the mutable instance list and the per-``update_state`` script.

        Parameters:
            tis: list[_ExecutionTaskInstance] returned by ``get_task_instances``.
            settle: Any called with this run on every ``update_state``.
        """

        self.dag_id = "execute_dag"
        self.run_id = "execute_run"
        self.state: Any = "running"
        self.tis = tis
        self.update_calls = 0
        self._settle = settle

    def get_task_instances(self, **kwargs: Any) -> list[_ExecutionTaskInstance]:
        """Return the current instance list.

        Parameters:
            kwargs: Any containing an optional session.

        Returns:
            list[_ExecutionTaskInstance] currently owned by the run.
        """

        del kwargs
        return list(self.tis)

    def update_state(self, **kwargs: Any) -> None:
        """Record one settle pass and apply the scripted state changes.

        Parameters:
            kwargs: Any containing the settle keyword arguments.
        """

        del kwargs
        self.update_calls += 1
        if self._settle is not None:
            self._settle(self)


class _ExecutionSession:
    """Record identity-map and transaction operations."""

    def __init__(self) -> None:
        """Initialize lifecycle counters."""

        self.expirations = 0
        self.rollbacks = 0
        self.commits = 0

    def expire_all(self) -> None:
        """Record one identity-map expiration."""

        self.expirations += 1

    def rollback(self) -> None:
        """Record one transaction rollback."""

        self.rollbacks += 1

    def commit(self) -> None:
        """Record one transaction commit."""

        self.commits += 1


def _execution_dag(monkeypatch: pytest.MonkeyPatch, *tasks: SimpleNamespace) -> SimpleNamespace:
    """Build one Dag fake exposing graph order and task lookup.

    The same fakes stand in for the persisted scheduler tasks.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the persisted-task lookup.
        tasks: SimpleNamespace entries carrying ``task_id`` and ``get_needs_expansion``.

    Returns:
        types.SimpleNamespace exposing ``topological_sort`` and ``get_task``.
    """

    by_id = {task.task_id: task for task in tasks}
    monkeypatch.setattr(
        taskrun,
        "_scheduler_task",
        lambda ti, _session: (SimpleNamespace(), by_id[ti.task_id]),
    )
    return SimpleNamespace(
        dag_id="execute_dag",
        topological_sort=lambda: list(by_id.values()),
        get_task=lambda task_id: by_id[task_id],
    )


@pytest.mark.parametrize("with_session", [False, True])
def test_drive_dag_run_runs_every_instance_and_snapshots(
    monkeypatch: pytest.MonkeyPatch, with_session: bool
) -> None:
    """Run and snapshot instances with an explicit or Airflow-managed session.

    Parameters:
        monkeypatch: pytest.MonkeyPatch isolating task-body execution.
        with_session: bool selecting an explicit transaction-owning session.
    """

    upstream = _ExecutionTaskInstance("produce", xcom=21)
    downstream = _ExecutionTaskInstance("consume", xcom=42)
    dag_run: Any = _ExecutionDagRun(
        [downstream, upstream],
        settle=lambda run: setattr(run, "state", "success"),
    )
    dag = _execution_dag(
        monkeypatch,
        SimpleNamespace(task_id="produce", get_needs_expansion=lambda: False),
        SimpleNamespace(task_id="consume", get_needs_expansion=lambda: False),
    )
    session: Any = _ExecutionSession() if with_session else None
    executed: list[str] = []

    def fake_run(ti: Any, task: Any, **kwargs: Any) -> Any:
        del kwargs
        executed.append(str(task.task_id))
        ti.state = "success"
        return ti

    monkeypatch.setattr(taskrun, "dependencies_met", lambda *_args, **_kwargs: True)

    result = taskrun.drive_dag_run(dag_run, dag, session, fake_run)

    assert result.success
    assert executed == ["produce", "consume"]
    assert result.order == ["produce", "consume"]
    assert result.states == {"produce": "success", "consume": "success"}
    assert result.xcoms == {"produce": 21, "consume": 42}
    assert result.errors == {}
    if with_session:
        assert session.expirations == 1
        assert session.commits == 1
    assert dag_run.update_calls == 1
    assert upstream.pull_kwargs == {
        "task_ids": "produce",
        **({"session": session} if with_session else {}),
    }


def test_execute_dag_run_captures_failures_and_leaves_blocked_instances(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Capture a raising body, keep going, and let settle mark blocked instances."""

    boom = _ExecutionTaskInstance("boom")
    consume = _ExecutionTaskInstance("consume")

    def settle(run: Any) -> None:
        consume.state = "upstream_failed"
        run.state = "failed"

    dag_run: Any = _ExecutionDagRun([boom, consume], settle=settle)
    dag = _execution_dag(
        monkeypatch,
        SimpleNamespace(task_id="boom", get_needs_expansion=lambda: False),
        SimpleNamespace(task_id="consume", get_needs_expansion=lambda: False),
    )

    def fake_run(ti: Any, task: Any, **kwargs: Any) -> Any:
        del task, kwargs
        if ti.task_id == "boom":
            ti.state = "failed"
            raise ValueError("nope")
        return ti  # Unmet dependencies: the instance keeps its `None` state.

    monkeypatch.setattr(taskrun, "dependencies_met", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(taskrun, "run_task_instance", fake_run)

    session: Any = _ExecutionSession()
    result = execute_dag_run(dag_run, dag, session=session)

    assert not result.success
    assert result.order == ["boom"]
    assert result.states == {"boom": "failed", "consume": "upstream_failed"}
    assert isinstance(result.errors["boom"], ValueError)
    assert consume.pull_kwargs == {"task_ids": "consume", "session": session}


def test_execute_dag_run_never_reruns_presettled_instances(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Record a pre-settled instance without executing it."""

    skipped_ti = _ExecutionTaskInstance("branch_dropped", state="skipped")
    dag_run: Any = _ExecutionDagRun([skipped_ti])
    dag = _execution_dag(
        monkeypatch, SimpleNamespace(task_id="branch_dropped", get_needs_expansion=lambda: False)
    )

    def fail_run(ti: Any, task: Any, **kwargs: Any) -> Any:
        del ti, task, kwargs
        raise AssertionError("pre-settled instances must not run")

    monkeypatch.setattr(taskrun, "run_task_instance", fail_run)

    session: Any = _ExecutionSession()
    result = execute_dag_run(dag_run, dag, session=session)

    assert result.order == []
    assert result.states == {"branch_dropped": "skipped"}
    assert not result.success


def test_execute_dag_run_expands_mapped_placeholders(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Replace one mapped placeholder mid-run and execute every expanded instance."""

    placeholder = _ExecutionTaskInstance("double")
    dag_run: Any = _ExecutionDagRun(
        [placeholder],
        settle=lambda run: setattr(run, "state", "success"),
    )
    dag = _execution_dag(
        monkeypatch,
        SimpleNamespace(
            task_id="double", get_needs_expansion=lambda: True, upstream_task_ids=set()
        ),
    )
    session: Any = _ExecutionSession()
    expanded = [
        _ExecutionTaskInstance("double", map_index=0, xcom=10),
        _ExecutionTaskInstance("double", map_index=1, xcom=20),
    ]

    def fake_expand(run: Any, task_id: str, expand_session: Any, scheduler_task: Any) -> bool:
        """Replace the placeholder with two instances.

        Parameters:
            run: Any containing the fake DagRun.
            task_id: str naming the mapped task.
            expand_session: Any containing the fake session.
            scheduler_task: Any containing the persisted task.

        Returns:
            bool reporting success.
        """

        del task_id, expand_session
        assert scheduler_task is dag.get_task("double")
        run.tis = expanded
        return True

    def fake_run(ti: Any, task: Any, **kwargs: Any) -> Any:
        del task, kwargs
        ti.state = "success"
        return ti

    monkeypatch.setattr(taskrun, "_try_expand_mapped_task", fake_expand)
    monkeypatch.setattr(taskrun, "dependencies_met", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(taskrun, "run_task_instance", fake_run)

    result = execute_dag_run(dag_run, dag, session=session)

    assert result.states == {"double[0]": "success", "double[1]": "success"}
    assert result.xcoms == {"double": [10, 20]}
    assert result.order == ["double[0]", "double[1]"]
    assert expanded[1].pull_kwargs == {"task_ids": "double", "map_indexes": 1, "session": session}


def test_execute_dag_run_leaves_unexpandable_placeholders_to_settle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Record a placeholder whose expansion failed without executing it."""

    placeholder = _ExecutionTaskInstance("double")
    dag_run: Any = _ExecutionDagRun(
        [placeholder],
        settle=lambda _run: setattr(placeholder, "state", "upstream_failed"),
    )
    dag = _execution_dag(
        monkeypatch,
        SimpleNamespace(
            task_id="double", get_needs_expansion=lambda: True, upstream_task_ids=set()
        ),
    )
    session: Any = _ExecutionSession()

    def fail_run(ti: Any, task: Any, **kwargs: Any) -> Any:
        del ti, task, kwargs
        raise AssertionError("unexpandable placeholders must not run")

    monkeypatch.setattr(taskrun, "dependencies_met", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(taskrun, "_try_expand_mapped_task", lambda *_args: False)
    monkeypatch.setattr(taskrun, "run_task_instance", fail_run)

    result = execute_dag_run(dag_run, dag, session=session)

    assert result.order == []
    assert result.states == {"double": "upstream_failed"}


def test_execute_dag_run_waits_for_upstreams_before_expanding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Leave a 2.x mapped placeholder untouched while a direct upstream is unsettled.

    Parameters:
        monkeypatch: pytest.MonkeyPatch selecting the 2.x family and failing expansion.
    """

    producer = _ExecutionTaskInstance("produce")
    placeholder = _ExecutionTaskInstance("double")
    dag_run: Any = _ExecutionDagRun([producer, placeholder])
    dag = _execution_dag(
        monkeypatch,
        SimpleNamespace(task_id="produce", get_needs_expansion=lambda: False),
        SimpleNamespace(
            task_id="double", get_needs_expansion=lambda: True, upstream_task_ids={"produce"}
        ),
    )
    session: Any = _ExecutionSession()

    monkeypatch.setattr(
        taskrun, "resolve_capabilities", lambda: SimpleNamespace(family=AirflowFamily.V2)
    )
    monkeypatch.setattr(taskrun, "task_is_mapped", lambda task: task.get_needs_expansion())

    def fake_run(ti: Any, task: Any, **kwargs: Any) -> Any:
        del task, kwargs
        ti.state = "deferred"
        return ti

    def fail_expand(*args: Any) -> bool:
        del args
        raise AssertionError("expansion must wait for settled upstreams")

    monkeypatch.setattr(taskrun, "dependencies_met", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(taskrun, "run_task_instance", fake_run)
    monkeypatch.setattr(taskrun, "_try_expand_mapped_task", fail_expand)

    result = execute_dag_run(dag_run, dag, session=session)

    assert result.states == {"produce": "deferred", "double": None}
    assert result.order == ["produce"]
    assert not result.success


def test_execute_dag_run_on_v2_expands_from_the_authoring_task_without_a_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the 2.x path free of persisted lookups and pre-expansion dependency checks.

    Parameters:
        monkeypatch: pytest.MonkeyPatch selecting the 2.x family and failing either step.
    """

    placeholder = _ExecutionTaskInstance("double")
    dag_run: Any = _ExecutionDagRun([placeholder])
    authoring = SimpleNamespace(task_id="double", upstream_task_ids=set())
    dag = _execution_dag(monkeypatch, authoring)

    def unexpected(*_args: Any, **_kwargs: Any) -> Any:
        """Fail on any 3.x-only step.

        Parameters:
            *_args: Any ignored.
            **_kwargs: Any ignored.

        Raises:
            AssertionError: Always.
        """

        raise AssertionError("2.x expansion must not consult the persisted task")

    calls: list[Any] = []
    monkeypatch.setattr(
        taskrun, "resolve_capabilities", lambda: SimpleNamespace(family=AirflowFamily.V2)
    )
    monkeypatch.setattr(taskrun, "task_is_mapped", lambda task: task is authoring)
    monkeypatch.setattr(taskrun, "_scheduler_task", unexpected)
    monkeypatch.setattr(taskrun, "dependencies_met", unexpected)
    monkeypatch.setattr(
        taskrun, "_try_expand_mapped_task", lambda *args: bool(calls.append(args[3]))
    )

    session: Any = _ExecutionSession()
    execute_dag_run(dag_run, dag, session=session)

    assert calls == [None]


def test_execute_dag_run_propagates_plugin_contract_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Surface task-resolution failures instead of recording them as Dag outcomes."""

    dag_run: Any = _ExecutionDagRun([_ExecutionTaskInstance("orphan")])
    dag = _execution_dag(
        monkeypatch, SimpleNamespace(task_id="orphan", get_needs_expansion=lambda: False)
    )

    def fail_run(ti: Any, task: Any, **kwargs: Any) -> Any:
        del ti, task, kwargs
        raise TaskResolutionError("no executable task")

    monkeypatch.setattr(taskrun, "dependencies_met", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(taskrun, "run_task_instance", fail_run)

    session: Any = _ExecutionSession()
    with pytest.raises(TaskResolutionError, match="no executable task"):
        execute_dag_run(dag_run, dag, session=session)


def test_try_expand_mapped_task_requires_a_session() -> None:
    """Refuse mapped expansion without a metadata session."""

    dag_run: Any = SimpleNamespace(dag_id="execute_dag", run_id="execute_run")

    with pytest.raises(ValueError, match="requires a metadata `session`"):
        taskrun._try_expand_mapped_task(dag_run, "double", None)


def test_try_expand_mapped_task_reports_a_missing_scheduler_dag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Roll back and report failure when the persisted scheduler Dag is absent."""

    from airflow.models.serialized_dag import SerializedDagModel

    monkeypatch.setattr(
        SerializedDagModel,
        "get_dag",
        classmethod(lambda *_args, **_kwargs: None),
    )
    dag_run: Any = SimpleNamespace(dag_id="execute_dag", run_id="execute_run")
    session: Any = _ExecutionSession()

    assert taskrun._try_expand_mapped_task(dag_run, "double", session) is False
    assert session.rollbacks == 1


def test_try_expand_mapped_task_expands_the_scheduler_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expand through the persisted scheduler Dag's task."""

    from airflow.models.serialized_dag import SerializedDagModel

    scheduler_task = object()
    scheduler_dag = SimpleNamespace(get_task=lambda _task_id: scheduler_task)
    monkeypatch.setattr(
        SerializedDagModel,
        "get_dag",
        classmethod(lambda *_args, **_kwargs: scheduler_dag),
    )
    calls: list[tuple[Any, str, Any]] = []
    monkeypatch.setattr(
        taskrun,
        "expand_mapped_task_instances",
        lambda task, run_id, session: calls.append((task, run_id, session)),
    )
    dag_run: Any = SimpleNamespace(dag_id="execute_dag", run_id="execute_run")
    session: Any = _ExecutionSession()

    assert taskrun._try_expand_mapped_task(dag_run, "double", session) is True
    assert calls == [(scheduler_task, "execute_run", session)]
    assert session.rollbacks == 0


def test_settle_dag_run_bounds_states_that_never_stabilize(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stop settling after the bounded pass count when states keep changing.

    Parameters:
        monkeypatch: pytest.MonkeyPatch standing in for the persisted lookup.
    """

    wobble = _ExecutionTaskInstance("wobble")
    dag_run: Any = _ExecutionDagRun(
        [wobble],
        settle=lambda run: setattr(wobble, "state", run.update_calls),
    )
    dag = _execution_dag(
        monkeypatch, SimpleNamespace(task_id="wobble", get_needs_expansion=lambda: False)
    )

    taskrun._settle_dag_run(dag_run, dag, None)

    assert dag_run.update_calls == 3


@pytest.mark.parametrize("dag_run_refresh", [True, False], ids=["3.3-shape", "3.1-shape"])
@pytest.mark.parametrize("settled_state", [None, "skipped", "upstream_failed"])
def test_dependencies_met_refreshes_through_the_certified_signature(
    monkeypatch: pytest.MonkeyPatch, dag_run_refresh: bool, settled_state: str | None
) -> None:
    """Refresh from the persisted task through whichever signature the release carries.

    Airflow 3.3 takes the owning DagRun so mutation hooks can see it; 3.1 does not accept
    the argument at all. Only one shape is reachable on any installed release, so the
    other is covered here with a capability double rather than an extra CI leg.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the capability probe and the refresh.
        dag_run_refresh: bool selecting the certified refresh signature.
        settled_state: str | None set by dependency evaluation despite a passing status.
    """

    dag_run = object()
    scheduler_task = object()
    refreshes: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(
            TaskInstanceRunner.SDK_RUN_TASK,
            dag_run_refresh=dag_run_refresh,
        ),
    )
    monkeypatch.setattr(
        taskrun, "_scheduler_task", lambda _instance, _session: (dag_run, scheduler_task)
    )
    monkeypatch.setattr(
        taskrun,
        "_refresh_from_task",
        lambda *args: refreshes.append(args),
    )
    session: Any = _Session()
    ti: Any = SimpleNamespace(state=None)

    def evaluate_dependencies(**_kwargs: Any) -> bool:
        """Model older Airflow returning true after a trigger-rule state change."""

        ti.state = settled_state
        return True

    ti.are_dependencies_met = evaluate_dependencies

    assert taskrun.dependencies_met(ti, session=session) is (settled_state is None)
    assert refreshes == [
        ((ti, scheduler_task, dag_run) if dag_run_refresh else (ti, scheduler_task))
    ]
    assert session.commits == 1


def test_dependencies_met_without_a_session_commits_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Skip the commit when there is no session to commit, and still answer.

    `flag_upstream_failed` writes through a session when one exists; with none supplied
    there is nothing staged and nothing to flush.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the capability probe and the refresh.
    """

    monkeypatch.setattr(
        taskrun,
        "resolve_capabilities",
        lambda: _capabilities(TaskInstanceRunner.SDK_RUN_TASK, dag_run_refresh=True),
    )
    monkeypatch.setattr(
        taskrun, "_scheduler_task", lambda _instance, _session: (object(), object())
    )
    monkeypatch.setattr(taskrun, "_refresh_from_task", lambda *_args: None)
    ti: Any = SimpleNamespace(are_dependencies_met=lambda **_kwargs: False)

    assert taskrun.dependencies_met(ti, session=None) is False


@pytest.mark.db_test
def test_persisted_dag_decides_whether_a_task_is_mapped(dag_maker: Any) -> None:
    """Expand what was persisted even when the authoring task no longer looks mapped.

    Parameters:
        dag_maker: Any persisting and running the Dag.
    """

    with dag_maker(dag_id="compat_persisted_mapping") as dag:

        @task
        def tick(value: int) -> int:
            """Echo one value.

            Parameters:
                value: int to echo.

            Returns:
                int containing the value.
            """

            return value

        @task
        def produce() -> list[int]:
            """Produce the mapping inputs.

            Returns:
                list[int] containing the mapping inputs.
            """

            return [10, 20]

        @task_group
        def group(value: int) -> None:
            """Wire the mapped group.

            Parameters:
                value: int received per index.
            """

            tick(value)

        group.expand(value=produce())

    # Swap the live task for one in an unmapped group; the persisted Dag keeps the mapping.
    with DAG(dag_id="compat_persisted_mapping", schedule=None) as twin, TaskGroup("group"):

        @task(task_id="tick")
        def replacement() -> int:
            """Stand in for the live task.

            Returns:
                int containing a constant.
            """

            return 2

        replacement()
    dag.task_dict["group.tick"] = twin.get_task("group.tick")
    result = dag_maker.run()

    # Only the expansion is asserted: dispatch still uses the swapped authoring task.
    assert set(result.states) == {"produce", "group.tick[0]", "group.tick[1]"}
