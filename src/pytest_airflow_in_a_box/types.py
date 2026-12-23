"""Public typing contracts for pytest-airflow-in-a-box fixtures.

References:
    https://docs.python.org/3/library/typing.html#typing.Protocol
    https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, Protocol

from pytest_airflow_in_a_box._compat.dag import UNSET, UnsetType
from pytest_airflow_in_a_box._compat.taskrun import DEFAULT_TRIGGER_TIMEOUT
from pytest_airflow_in_a_box.config import ConfigOverrides, EnvOverrides
from pytest_airflow_in_a_box.dagcorpus import CorpusDag, CorpusDagFileStat, CorpusTask, DagCorpus
from pytest_airflow_in_a_box.logging import StructlogCapture

if TYPE_CHECKING:
    from datetime import datetime

    from airflow.models.dagrun import DagRun
    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk import DAG
    from sqlalchemy.orm import Session

    from pytest_airflow_in_a_box.results import DagRunResult


class AirflowVariables(Protocol):
    """Seed fixture-owned Airflow Variable rows for one database-backed test."""

    def __call__(self, variables: Mapping[str, str]) -> None:
        """Commit one batch of Variables, removed when the test finishes.

        Parameters:
            variables: Mapping[str, str] containing Variable values by key.

        Raises:
            TypeError: The batch, a key, or a value has the wrong type.
            ValueError: A key is malformed, already present in the metadata
                database, or shadowed by an ``AIRFLOW_VAR_*`` variable.
        """


class AirflowConfigure(Protocol):
    """Apply Airflow configuration overrides for the remainder of the test session."""

    def __call__(
        self,
        overrides: ConfigOverrides | None = None,
        *,
        env: EnvOverrides | None = None,
        refresh_settings: bool = False,
    ) -> None:
        """Apply one batch of overrides, restored at session teardown.

        Parameters:
            overrides: ConfigOverrides | None mapping ``(section, key)`` pairs to
                replacement values, where ``None`` requests the option's absence.
            env: EnvOverrides | None mapping plain variable names to replacement
                values, where ``None`` requests the variable's absence.
            refresh_settings: bool recomputing the ``airflow.settings``
                configuration globals after applying and after restoring.

        Raises:
            pytest.UsageError: An argument, name, or value is malformed.
        """


class AirflowConnections(Protocol):
    """Seed fixture-owned Airflow Connection rows for one database-backed test."""

    def __call__(self, connections: Mapping[str, Mapping[str, Any]]) -> None:
        """Commit one batch of Connections, removed when the test finishes.

        Fields are the flat shape ``run_task(connections=...)`` takes, so
        ``conn_type`` defaults to ``generic`` and ``extra`` is a JSON object
        string.

        Parameters:
            connections: Mapping[str, Mapping[str, Any]] containing connection
                fields by connection id.

        Raises:
            TypeError: The batch, a connection id, or a field has the wrong type.
            ValueError: A connection id or field is malformed, already present in
                the metadata database, or shadowed by an ``AIRFLOW_CONN_*``
                variable.
        """


class SerializedDag(Protocol):
    """Public structural view of a persisted scheduler Dag."""

    dag_id: str

    @property
    def task_ids(self) -> list[str]:
        """Return the task identifiers present in the persisted Dag."""

    @property
    def timetable(self) -> SchedulerTimetable:
        """Return the scheduler-side timetable driving this Dag's runs."""

    def get_task(self, task_id: str) -> Any:
        """Return the task with the requested identifier."""


class DagModelRow(Protocol):
    """Public structural view of one persisted ``DagModel`` metadata row.

    The concrete object is the live ORM row attached to ``dag_maker.session``:
    reads observe committed scheduler metadata, and mutations are visible to
    Airflow. Only the attributes present on every certified family are part of
    the contract.
    """

    dag_id: str
    is_paused: bool
    next_dagrun: datetime | None
    next_dagrun_create_after: datetime | None
    next_dagrun_data_interval_start: datetime | None
    next_dagrun_data_interval_end: datetime | None


class SchedulerTimetable(Protocol):
    """Public structural view of a persisted scheduler-side timetable.

    The concrete object is the timetable attached to ``dag_maker``'s persisted
    scheduler Dag. On the Airflow 3.2+ releases that split authoring timetables
    into the task SDK, the *authoring* Dag's timetable no longer carries the
    scheduling methods -- this handle always does, on every certified release.
    Only the method upstream test suites reach for is part of the contract; the
    concrete object additionally exposes the installed release's full timetable
    surface.
    """

    def infer_manual_data_interval(self, *, run_after: Any) -> Any:
        """Infer the data interval a manual run triggered at ``run_after`` covers.

        Parameters:
            run_after: Any containing the manual trigger time as a timezone-aware
                datetime, keyword-only exactly as on Airflow's ``Timetable``. Typed
                ``Any`` because Airflow's own signatures narrow it to pendulum's
                ``DateTime``, which plain ``datetime`` inputs satisfy at runtime.

        Returns:
            Any containing Airflow's ``DataInterval`` for the manual run.
        """


class DagMaker(Protocol):
    """Build and persist isolated Airflow Dags for one pytest test.

    Calling the fixture returns a context manager. The context always yields the mutable
    authoring Dag object -- ``airflow.sdk.DAG`` on the 3.x family,
    ``airflow.models.dag.DAG`` on the certified 2.x family -- so operators and decorated
    tasks can be defined naturally. Metadata is persisted only after a successful context
    exit, and every Dag is serialized as part of persistence: ``serialized_dag``,
    ``dag_model``, ``timetable``, and ``sync_dagbag_to_db`` expose the scheduler-side
    state after exit without changing what the context yields (see ``docs/adr/0002``);
    no mutable proxy or task execution behavior is implied. Metadata remains available
    until the function-scoped fixture is finalized.
    """

    @property
    def dag(self) -> DAG:
        """Return the most recently created mutable authoring Dag."""

    @property
    def session(self) -> Session:
        """Return the metadata session for the active or most recently persisted Dag.

        When the context was created with an explicit ``session=``, that borrowed
        session is returned.
        """

    @property
    def start_date(self) -> datetime | None:
        """Return the latest Dag's resolved default ``start_date``.

        Resolved by upstream ``tests_common``'s ladder at ``dag_maker(...)`` time --
        explicit kwarg, then ``default_args["start_date"]``, then the consumer test
        module's ``DEFAULT_DATE``, then the ``2016-01-01`` UTC epoch (see
        docs/adr/0003). ``None`` before the first call, or after an explicit
        ``start_date=None`` opt-out.
        """

    @property
    def serialized_dag(self) -> SerializedDag | None:
        """Return the latest persisted scheduler Dag.

        ``None`` only while no Dag has been persisted yet -- inside an open context,
        or before the factory's first successful context exit.
        """

    @property
    def dag_model(self) -> DagModelRow:
        """Return the live ``DagModel`` metadata row for the latest persisted Dag.

        Raises:
            RuntimeError: No successful Dag context has been persisted.
        """

    @property
    def timetable(self) -> SchedulerTimetable:
        """Return the latest persisted scheduler Dag's timetable.

        The migration target for upstream's
        ``dag.timetable.infer_manual_data_interval(...)`` pattern: on Airflow
        3.2+ the yielded authoring Dag's timetable lost the scheduling methods,
        while this handle carries them on every certified release.

        Raises:
            RuntimeError: No successful Dag context has been persisted.
        """

    def sync_dagbag_to_db(self) -> SerializedDag:
        """Re-persist the current authoring Dag's scheduler metadata.

        The upstream ``tests_common`` mutate-then-resync shape: after the test body
        mutates ``dag``, re-run the persistence sequence so metadata rows reflect the
        mutation, then refresh and return ``serialized_dag``. Commits the metadata
        session -- on a borrowed ``session=`` that also commits anything the caller
        had staged. On the Airflow 3.x family each resync records a new DagVersion;
        DagRuns created before the resync keep the version they were created with.

        Returns:
            SerializedDag reloaded from the re-committed metadata.

        Raises:
            RuntimeError: No successful Dag context has been persisted.
        """

    def __call__(
        self,
        dag_id: str | None = None,
        *,
        serialized: bool | None = None,
        session: Session | None = None,
        bundle_name: str | None = None,
        bundle_version: str | None = None,
        **dag_kwargs: Any,
    ) -> AbstractContextManager[DAG]:
        """Create one context manager accepting authoring ``DAG`` keyword arguments.

        The ``session``, ``bundle_name``, and ``bundle_version`` keywords mirror
        upstream ``tests_common``'s ``dag_maker`` harness contract: they route to the
        persistence layer and are never forwarded to the ``DAG`` constructor.

        When ``dag_kwargs`` carries no ``start_date`` key, one is injected by
        upstream ``tests_common``'s ladder -- ``default_args["start_date"]``, then
        the consumer test module's ``DEFAULT_DATE``, then the ``2016-01-01`` UTC
        epoch -- and exposed as ``start_date`` (docs/adr/0003). An explicit
        ``start_date=None`` opts out of injection entirely, a deliberate deviation
        from upstream, which silently replaces it.

        Parameters:
            dag_id: str | None containing an explicit bounded identifier, or ``None`` for a
                deterministic test- and worker-specific identifier. On a serial run,
                re-using an explicit identifier this process itself persisted earlier
                -- within one test or by a previous test whose cleanup leaked --
                replaces the leftover metadata, matching upstream ``tests_common``
                semantics. Everything else raises ``ValueError`` on context entry: an
                identifier whose metadata this process never wrote, and any collision
                at all on a ``pytest-xdist`` worker, where a leftover is
                indistinguishable from another worker's live registration
                (``pytest.mark.xdist_group`` remains the cross-worker mitigation).
            serialized: bool | None accepted for upstream ``tests_common`` contract
                compatibility. Every Dag is serialized as part of persistence, so the
                flag (and the ``need_serialized_dag`` marker it overrides) no longer
                changes behavior.
            session: sqlalchemy.orm.Session | None used for all of this context's
                metadata writes and exposed as ``session``, or ``None`` to open a
                fixture-owned one. A supplied session is never closed by the fixture,
                but persistence commits on it -- including anything the caller had
                staged, so combining it with the rollback-isolated ``session`` fixture
                narrows that fixture's everything-rolls-back guarantee.
            bundle_name: str | None overriding the derived per-Dag bundle row name.
                Supplying one opts out of the unique-name xdist mitigation and shares
                the row's ownership semantics with every Dag using it. Ignored by the
                2.x family, which predates bundles.
            bundle_version: str | None recorded on persisted 3.x metadata rows, or
                ``None`` for unversioned. Ignored by the 2.x family.
            dag_kwargs: Any containing keyword arguments forwarded to the installed
                family's authoring ``DAG`` constructor.

        Returns:
            contextlib.AbstractContextManager[airflow.sdk.DAG] yielding the mutable
            authoring Dag (the 2.x ``airflow.models.dag.DAG`` on that family).
        """

    def create_dagrun(
        self,
        *,
        run_id: str | None = None,
        logical_date: datetime | UnsetType | None = UNSET,
        run_after: datetime | None = None,
        start_date: datetime | None = None,
        **dag_run_kwargs: Any,
    ) -> DagRun:
        """Create and own one persisted running manual DagRun.

        Omitted ``run_id`` and ``logical_date`` follow upstream ``tests_common``'s
        deterministic defaults (docs/adr/0003): ``run_id`` is ``test`` when no
        ``run_type`` was passed and the timetable-generated id when one was, and
        ``logical_date`` is the Dag's resolved ``start_date`` for manual runs or the
        timetable's first automated date for explicit non-manual run types --
        degrading to ``start_date`` and then the current UTC date when the timetable
        schedules nothing. A second bare call on one Dag collides on
        ``(dag_id, "test")`` and fails loudly, exactly as upstream does.

        Parameters:
            run_id: str | None containing an explicit identifier, or ``None`` for
                upstream's default ladder.
            logical_date: datetime.datetime | UnsetType | None overriding the default
                logical date. An explicit ``None`` requests a run with no logical
                date at all (the shape asset-triggered runs take) -- Airflow 3.x only,
                and no ``data_interval`` is inferred for it; the 2.x family cannot
                express one and raises ``ValueError``.
            run_after: datetime.datetime | None overriding the run-after date
                (defaulted to the resolved data interval's end, then the current UTC
                date). Airflow 3.x only -- the 2.x family has no run-after concept,
                and passing it there raises ``ValueError`` rather than silently
                changing run semantics.
            start_date: datetime.datetime | None overriding the run's start date
                (defaulted to the Dag's resolved ``start_date``, then the current
                UTC date).
            dag_run_kwargs: Any forwarded to Airflow's scheduler Dag creation method.

        Raises:
            ValueError: ``run_after`` or an explicit ``logical_date=None`` was passed
                on the Airflow 2.x family, ``dag_run_kwargs`` sets a key
                ``create_dagrun`` already supplies from its own parameters (e.g.
                ``session``, ``execution_date``) -- see the message for the exact
                remedy -- or ``dag_run_kwargs["run_type"]`` names no ``DagRunType``
                member.
        """

    def create_ti(
        self,
        task_id: str,
        dag_run: DagRun | None = None,
        *,
        dag_run_kwargs: dict[str, Any] | None = None,
        map_index: int = -1,
    ) -> TaskInstance:
        """Select and refresh one task instance, creating its DagRun when omitted."""

    def run_ti(
        self,
        task_id: str,
        dag_run: DagRun | None = None,
        *,
        dag_run_kwargs: dict[str, Any] | None = None,
        map_index: int = -1,
        ignore_depends_on_past: bool = False,
        ignore_task_deps: bool = False,
        ignore_ti_state: bool = False,
        mark_success: bool = False,
        run_triggerer: bool = False,
        trigger_timeout: float = DEFAULT_TRIGGER_TIMEOUT,
        session: Session | None = None,
    ) -> TaskInstance:
        """Create and execute one task instance through the compatibility shim.

        ``session`` mirrors upstream ``tests_common``'s ``run_ti(session=...)``
        contract: it routes to the task-execution step only (``None`` keeps the
        factory's own metadata session), while DagRun creation and task-instance
        selection stay on ``dag_maker.session`` exactly as upstream's do. A
        ``scoped_session`` proxy (the shape of ``airflow.settings.Session``) is
        accepted at runtime too.
        """

    def run(
        self,
        dag_run: DagRun | None = None,
        *,
        dag_run_kwargs: dict[str, Any] | None = None,
        run_triggerer: bool = False,
        trigger_timeout: float = DEFAULT_TRIGGER_TIMEOUT,
    ) -> DagRunResult:
        """Execute every task instance of one DagRun and return an inert snapshot.

        Parameters:
            dag_run: airflow.models.dagrun.DagRun | None created by this factory,
                or ``None`` to create one.
            dag_run_kwargs: dict[str, Any] | None used when creating an omitted DagRun.
            run_triggerer: bool running persisted trigger events and resuming deferrals.
            trigger_timeout: float seconds allowed for each trigger's first event.

        Returns:
            pytest_airflow_in_a_box.results.DagRunResult containing the settled outcome.
        """


class CreateDummyDag(Protocol):
    """Author one single-``EmptyOperator`` Dag and, by default, a scheduled DagRun.

    Mirrors upstream Airflow's ``tests_common.pytest_plugin.create_dummy_dag`` fixture
    -- same name, parameters, and defaults -- so upstream-style tests call it the same
    way (documented deviations live in the task-execution guide).
    Composition over ``dag_maker``: the Dag, DagModel, and DagRun rows are owned and
    cleaned up exactly as ``dag_maker``'s are. Use ``dag_maker`` directly when the
    DagRun or the Dag's task graph needs to be anything but this single operator.
    """

    def __call__(
        self,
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
        email: str | None = None,
        with_dagrun_type: str | None = "scheduled",
        **dag_kwargs: Any,
    ) -> tuple[DAG, Any]:
        """Author the Dag, persist it, and create its DagRun when requested.

        Parameters:
            dag_id: str identifying the Dag. The upstream-parity default ``"dag"``
                contends across concurrent tests on one metadata database exactly like
                any repeated ``dag_id`` -- keep such tests on one ``pytest-xdist``
                worker (``pytest.mark.xdist_group``) or pass explicit identifiers.
            task_id: str identifying the single ``EmptyOperator``.
            task_display_name: str | None containing the operator's display name.
            max_active_tis_per_dag: int limiting concurrent instances per Dag.
            max_active_tis_per_dagrun: int | None limiting concurrent instances per run.
            pool: str naming the operator's pool.
            executor_config: dict[str, Any] | None forwarded to the operator.
            trigger_rule: str selecting the operator's trigger rule.
            on_success_callback: Callable[..., object] | None operator success callback.
            on_execute_callback: Callable[..., object] | None operator execute callback.
            on_failure_callback: Callable[..., object] | None operator failure callback.
            on_retry_callback: Callable[..., object] | None operator retry callback.
            email: str | None containing the operator's notification address.
            with_dagrun_type: str | None selecting the created DagRun's run type, or
                ``None`` to skip DagRun creation entirely.
            dag_kwargs: Any forwarded to the authoring ``DAG`` constructor -- operator
                arguments beyond the ones above go through ``default_args``.

        Returns:
            tuple[airflow.sdk.DAG, Any] containing the persisted authoring Dag and its
            single ``EmptyOperator``.
        """


class CreateTaskInstance(Protocol):
    """Create one TaskInstance, with its Dag and DagRun rows, in a single call.

    Mirrors upstream Airflow's ``tests_common.pytest_plugin.create_task_instance``
    fixture -- same name, parameters, and defaults -- so upstream-style tests run
    unchanged. Composition over ``dag_maker``: one ``EmptyOperator`` Dag (or the
    supplied ``task``) is authored, persisted, and given a DagRun whose single task
    instance is returned. Two deliberate deviations from upstream: the return value is
    the plain ORM ``TaskInstance`` (no ``ti.run()`` wrapper -- use ``dag_maker.run_ti``
    or ``run_task`` to execute), and ``ti.task`` carries the authoring operator rather
    than its serialized counterpart.
    """

    def __call__(
        self,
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
    ) -> TaskInstance:
        """Author, persist, run-create, and return one refreshed task instance.

        Parameters:
            logical_date: datetime.datetime | UnsetType | None. Omission defaults to the
                Dag's start date for manual runs, or the timetable's first date for
                automated runs, falling back to the start date then current UTC. An
                explicit ``None`` requests a run with no logical date on Airflow 3.x;
                the 2.x family raises ``ValueError``.
            execution_date: datetime.datetime | UnsetType | None accepted as the
                Airflow 2 spelling of ``logical_date``, exactly as upstream
                ``tests_common`` preserves it: the value becomes the DagRun's
                logical date and a ``DeprecationWarning`` is emitted. Passing both
                spellings raises ``ValueError``. An explicit ``None`` means "not
                supplied" -- no Airflow 2 run can lack an execution date, so only
                ``logical_date=None`` requests a logical-date-less run.
            run_after: datetime.datetime | None overriding the DagRun's current UTC
                run-after date. Airflow 3.x only.
            dagrun_state: str | None assigned to the DagRun's state, forwarded even
                when ``None`` exactly as upstream does -- Airflow then leaves its
                column default (``queued``).
            state: str | None assigned to the task instance's state.
            run_id: str | None containing an explicit run identifier. ``None`` uses
                ``test`` when ``run_type`` is omitted, or a timetable-generated id when
                it is supplied.
            run_type: str | None overriding the DagRun's run type; ``None`` keeps the
                fixture default (``manual``).
            data_interval: Any | None containing an explicit DagRun data interval.
            external_executor_id: str | None assigned to the task instance.
            dag_id: str identifying the Dag. The upstream-parity default ``"dag"``
                contends across concurrent tests on one metadata database exactly like
                any repeated ``dag_id`` -- keep such tests on one ``pytest-xdist``
                worker (``pytest.mark.xdist_group``) or pass explicit identifiers.
            task_id: str identifying the single ``EmptyOperator`` -- ignored when
                ``task`` supplies its own identifier.
            task_display_name: str | None containing the operator's display name.
            max_active_tis_per_dag: int limiting concurrent instances per Dag.
            max_active_tis_per_dagrun: int | None limiting concurrent instances per run.
            pool: str naming the operator's pool.
            executor_config: dict[str, Any] | None forwarded to the operator.
            trigger_rule: str selecting the operator's trigger rule.
            on_success_callback: Callable[..., object] | None operator success callback.
            on_execute_callback: Callable[..., object] | None operator execute callback.
            on_failure_callback: Callable[..., object] | None operator failure callback.
            on_retry_callback: Callable[..., object] | None operator retry callback.
            on_skipped_callback: Callable[..., object] | None operator skipped callback.
            inlets: Any | None containing the operator's inlets.
            outlets: Any | None containing the operator's outlets.
            email: str | None containing the operator's notification address.
            map_index: int assigned to the task instance.
            hostname: str | None assigned to the task instance (``""`` when ``None``).
            pid: int | None assigned to the task instance.
            last_heartbeat_at: datetime.datetime | None assigned to the task instance.
            task: Any | None containing an already-constructed operator to bind into
                the Dag instead of building an ``EmptyOperator``.
            start_from_trigger: bool assigned to the operator.
            start_trigger_args: Any | None assigned to the operator.
            **dag_kwargs: Any forwarded to the authoring ``DAG`` constructor.

        Returns:
            airflow.models.taskinstance.TaskInstance refreshed from its authoring task.

        Raises:
            ValueError: ``run_after`` or an explicit ``logical_date=None`` was passed
                on the Airflow 2.x family, or both ``logical_date`` and
                ``execution_date`` were passed.
        """


class RunDag(Protocol):
    """Persist and execute one externally-authored Dag through a full DagRun.

    Unlike ``DagMaker``, which always builds its own Dag, ``RunDag`` adopts a Dag the
    caller already authored elsewhere -- typically one pulled from ``dag_bag`` -- and
    drives it through the same persist/create/execute pipeline, keyed on the Dag's own
    ``dag_id`` rather than a synthetic one. Because the real ``dag_id`` is preserved, two
    tests exercising the same ``dag_id`` concurrently on different ``pytest-xdist`` workers
    can race on the shared metadata database -- not always cleanly: the loser may raise
    before persisting, or the two workers may silently share one bundle row and have
    whichever tears down first delete metadata the other's still-running test depends on.
    Keep such tests on the same worker (e.g. via ``pytest.mark.xdist_group``) or accept that
    they run serially. On a serial run, adopting a ``dag_id`` this process itself
    persisted earlier replaces the leftover metadata instead of raising; metadata this
    process never wrote, and any collision on a ``pytest-xdist`` worker, is refused.
    Metadata is cleaned up when the function-scoped fixture is finalized.
    """

    def __call__(
        self,
        dag: DAG,
        *,
        run_id: str | None = None,
        logical_date: datetime | UnsetType | None = UNSET,
        run_after: datetime | None = None,
        start_date: datetime | None = None,
        dag_run_kwargs: dict[str, Any] | None = None,
        executor: str | type | object | None = None,
        run_triggerer: bool = False,
        trigger_timeout: float = DEFAULT_TRIGGER_TIMEOUT,
    ) -> DagRunResult:
        """Persist ``dag``, create a manual DagRun, and execute every task instance.

        Parameters:
            dag: airflow.sdk.DAG containing the completed, externally-authored task graph
                (the 2.x ``airflow.models.dag.DAG`` on that family).
            run_id: str | None containing an explicit identifier, or ``None`` for a
                derived one.
            logical_date: datetime.datetime | UnsetType | None overriding the current
                UTC logical date. An explicit ``None`` requests a run with no logical
                date at all (the shape asset-triggered runs take) -- Airflow 3.x only,
                and no ``data_interval`` is inferred for it; the 2.x family cannot
                express one and raises ``ValueError``.
            run_after: datetime.datetime | None overriding the current UTC run-after
                date. Airflow 3.x only -- the 2.x family has no run-after concept, and
                passing it there raises ``ValueError`` rather than silently changing run
                semantics.
            start_date: datetime.datetime | None overriding the current UTC start date.
            dag_run_kwargs: dict[str, Any] | None forwarded to Airflow's scheduler Dag
                creation method.
            executor: str | type | object | None selecting an executor to run the tasks
                through, instead of running them in this process. Accepts an alias
                registered via ``airflow_components.executor``, a dotted import path, a
                ``BaseExecutor`` subclass, or an instance. Airflow 3.x only, and it
                changes three things worth knowing about, all inherent to tasks running
                in another process:

                * ``dag`` must be defined in a file inside the folder ``dag_bag``
                  parses, because each task is re-imported from that file in a worker
                  subprocess. A ``dag_maker`` Dag lives in a test body and cannot
                  qualify.
                * ``result.errors`` carries only what the executor itself attached to a
                  failure. The task's traceback is in the worker's log under the run's
                  logs folder; ``result.states`` stays authoritative either way.
                * Instances are dispatched one at a time, in dependency-safe order, so
                  an executor's own concurrency is not exercised.

                Starting the live api-server the workers report to happens lazily on the
                first executor-driven call, exactly as ``api_client`` starts it.
            run_triggerer: bool running persisted trigger events and resuming deferrals.
                Cannot be combined with ``executor``.
            trigger_timeout: float seconds allowed for each trigger's first event.

        Returns:
            pytest_airflow_in_a_box.results.DagRunResult containing the settled outcome.

        Raises:
            ValueError: ``dag.dag_id`` already has persisted metadata this process
                never wrote (metadata this process itself persisted earlier is
                replaced instead), ``run_after`` or
                an explicit ``logical_date=None`` was passed on the Airflow 2.x family,
                ``run_triggerer`` was combined with ``executor``, or ``dag_run_kwargs``
                sets a key this method already supplies from its own parameters (e.g.
                ``session``, ``execution_date``) -- see the message for the exact
                remedy.
            ExecutorRunError: ``executor`` cannot be resolved, started, or driven to a
                result within ``--airflow-executor-timeout``, or ``dag`` is not defined
                in a file inside the Dag folder.
            ComponentContractError: ``executor``'s class shape is broken in a way that
                would fail mid-run.
        """


class TaskRunResult(Protocol):
    """Outcome of one DB-free in-process task execution."""

    @property
    def state(self) -> Any:
        """Return the terminal ``TaskInstanceState``."""

    @property
    def msg(self) -> Any | None:
        """Return the final supervisor message, when produced."""

    @property
    def error(self) -> BaseException | None:
        """Return the exception raised by the task, when it failed."""

    @property
    def xcoms(self) -> dict[str, Any]:
        """Return XCom values present after execution."""

    @property
    def sent(self) -> tuple[Any, ...]:
        """Return every supervisor message in send order."""


class RenderTask(Protocol):
    """Render one operator's template fields in process without a metadata database."""

    def __call__(
        self,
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
    ) -> Any:
        """Render one operator's template fields with seeded fake supervisor state.

        Parameters:
            task: Any containing the Airflow operator or bound TaskFlow task.
            dag_id: str | None overriding a bound Dag's identifier or naming
                the synthetic Dag auto-created and bound in place when the
                task is unbound, or ``None`` to read the bound Dag -- deriving
                a deterministic per-test, xdist-safe identifier when there is
                none.
            run_id: str identifying the synthetic manual run.
            logical_date: datetime | None pinning the run's logical date.
            params: dict[str, Any] | None overriding declared Dag params.
            xcoms: dict[str, Any] | None seeding XCom values by key.
            variables: dict[str, str] | None seeding Variable values by key.
            connections: dict[str, dict[str, Any]] | None seeding connection
                fields by connection id.
            map_index: int selecting the mapped task index.
            try_number: int selecting the synthetic task attempt number.
            context_overrides: dict[str, Any] | None merged into the
                synthesized template context before rendering.

        Returns:
            Any containing the rendered operator: a `prepare_for_execution()` copy
            of `task` for a plain operator, or the concrete unmapped instance for a
            mapped one. Never the exact `task` object passed in -- rendering never
            mutates the original (binding an unbound task in place to a synthetic
            Dag is the one side effect), so always use the return value.
        """


class TaskContextHandle(Protocol):
    """Live handle over one installed in-process task context."""

    @property
    def ti(self) -> Any:
        """Return the real ``RuntimeTaskInstance`` behind ``context["ti"]``."""

    @property
    def context(self) -> Any:
        """Return the synthesized Task SDK template context mapping."""

    @property
    def task(self) -> Any:
        """Return the execution-time operator copy to drive.

        Always drive this copy, never the operator passed in -- for a mapped
        operator this tracks Airflow's own swap to the concrete unmapped instance.
        """

    @property
    def xcoms(self) -> dict[str, Any]:
        """Return a snapshot of XCom values held by the fake supervisor."""

    @property
    def sent(self) -> tuple[Any, ...]:
        """Return a snapshot of every supervisor message in send order."""


class TaskContext(Protocol):
    """Open one Task SDK template context in process without a metadata database."""

    def __call__(
        self,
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
    ) -> AbstractContextManager[TaskContextHandle]:
        """Open one template context with seeded fake supervisor state.

        Parameters:
            task: Any containing the Airflow operator or bound TaskFlow task.
            dag_id: str | None overriding a bound Dag's identifier or naming
                the synthetic Dag auto-created and bound in place when the
                task is unbound, or ``None`` to read the bound Dag -- deriving
                a deterministic per-test, xdist-safe identifier when there is
                none.
            run_id: str identifying the synthetic manual run.
            logical_date: datetime | None pinning the run's logical date.
            params: dict[str, Any] | None overriding declared Dag params.
            xcoms: dict[str, Any] | None seeding XCom values by key.
            variables: dict[str, str] | None seeding Variable values by key.
            connections: dict[str, dict[str, Any]] | None seeding connection
                fields by connection id.
            map_index: int selecting the mapped task index.
            try_number: int selecting the synthetic task attempt number.
            context_overrides: dict[str, Any] | None merged into the
                synthesized template context before rendering.
            render: bool pre-rendering template fields like a real run. Pass
                ``False`` for operators that call
                ``context["ti"].render_templates()`` inside ``execute()``.

        Returns:
            contextlib.AbstractContextManager[TaskContextHandle] yielding the
            handle. The fake supervisor stays installed only inside the ``with``
            block; the handle's ``xcoms``/``sent`` snapshots remain readable
            after exit.
        """


class RunTask(Protocol):
    """Execute one operator in process without a metadata database."""

    def __call__(
        self,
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
    ) -> TaskRunResult:
        """Execute one operator with seeded fake supervisor state.

        Parameters:
            task: Any containing the Airflow operator or bound TaskFlow task.
            dag_id: str | None overriding a bound Dag's identifier or naming
                the synthetic Dag auto-created and bound in place when the
                task is unbound, or ``None`` to read the bound Dag -- deriving
                a deterministic per-test, xdist-safe identifier when there is
                none.
            run_id: str identifying the synthetic manual run.
            logical_date: datetime | None pinning the run's logical date.
            params: dict[str, Any] | None overriding declared Dag params.
            xcoms: dict[str, Any] | None seeding XCom values by key.
            variables: dict[str, str] | None seeding Variable values by key.
            connections: dict[str, dict[str, Any]] | None seeding connection
                fields by connection id.
            map_index: int selecting the mapped task index.
            try_number: int selecting the synthetic task attempt number.
            run_callbacks: bool dispatching task callbacks and listeners after
                execution.

        Returns:
            TaskRunResult containing terminal state, error, and XCom values.
        """


class ComponentRegistry(Protocol):
    """Register a custom Airflow component for one test, reverting it afterward.

    Every method runs ``pytest_airflow_in_a_box.components.check_component`` first and
    raises ``ComponentContractError`` on any conformance problem, so a broken component
    is never silently registered and left to be wondered about later. A problem with the
    registration itself rather than the component -- an unsupported dual-registration
    request, an executor class with no importable module path, an unknown policy
    hookspec name, or similar -- raises
    ``pytest_airflow_in_a_box.components.ComponentSandboxError`` instead.
    """

    def plugin(self, component: object) -> None:
        """Register one Airflow plugin into every plugins-manager half this release has.

        Parameters:
            component: object containing an ``AirflowPlugin`` subclass or instance.
        """

    def listener(self, component: object, *, core: bool = True, task: bool = True) -> None:
        """Register one listener with the core and/or Task SDK listener manager.

        The conformance check's manager-scope findings are filtered by the requested
        scope: a hookimpl whose hookspec exists on only one manager (core-only
        ``on_dag_run_success``, for example) is accepted whenever that manager is among
        the requested ones, and refused only when it could never fire -- registered
        exclusively with the manager that lacks its hookspec.

        Parameters:
            component: object containing a listener class or instance carrying at least
                one ``@hookimpl``-decorated method.
            core: bool registering with the core ``ListenerManager``.
            task: bool registering with the Task SDK ``ListenerManager``.

        Raises:
            ComponentSandboxError: Neither ``core`` nor ``task`` is True, or ``task=True``
                on a release with no Task SDK listener manager (Airflow 3.1.x).
        """

    def policy(self, **hooks: Callable[..., object]) -> None:
        """Build and register one cluster-policy plugin from hookspec-named callables.

        Registers directly with Airflow's policy plugin manager and never writes an
        ``airflow_local_settings.py`` file, so per-test policies are fully decoupled
        from the ``airflow_local_settings`` collision guard. A registered
        ``task_instance_mutation_hook`` additionally flips the
        ``task_instance_mutation_hook.is_noop`` dispatch gate to False for the test
        (reverted at teardown) -- Airflow short-circuits on that flag, so the hookimpl
        would otherwise register but never fire.

        Parameters:
            hooks: Callable[..., object] values keyed by hookspec name (``task_policy``,
                ``dag_policy``, ``task_instance_mutation_hook``, ``pod_mutation_hook``,
                ``get_airflow_context_vars``, ``get_dagbag_import_timeout``).

        Raises:
            ComponentSandboxError: ``hooks`` is empty.
        """

    def secrets_backend(self, component: object, *, first: bool = True) -> None:
        """Insert one secrets backend into the search path.

        Parameters:
            component: object containing a ``BaseSecretsBackend`` subclass or instance.
            first: bool inserting at the front of the search path when True (checked
                before every other configured backend), the back when False.
        """

    def executor(self, component: object, *, alias: str = "test") -> str:
        """Register one executor class under an alias, resolvable by name.

        Parameters:
            component: object containing a ``BaseExecutor`` subclass, defined at module
                scope somewhere importable -- Airflow resolves it later by dotted import
                path.
            alias: str naming the alias to register the executor under.

        Returns:
            str containing ``alias``, unchanged, for resolving through
            ``ExecutorLoader.load_executor(alias)`` /
            ``ExecutorLoader.lookup_executor_name_by_str(alias)`` within the same
            test. No configuration surface can select the alias -- see the
            custom-components guide.

        Raises:
            ComponentSandboxError: ``component`` is not defined at module scope.
        """

    def timetable(self, component: object) -> None:
        """Register one custom timetable class through a synthesized throwaway plugin.

        Builds a throwaway ``AirflowPlugin`` subclass carrying the class in its
        ``timetables`` attribute and registers it, which is exactly what makes
        Airflow's serialization round trip work: ``encode_timetable`` refuses an
        unregistered custom timetable outright on 3.1.x, and ``decode_timetable``
        resolves the class by qualname through the plugins manager on every certified
        3.x release. Only a module-scope class can register -- Airflow later resolves
        it by dotted import path, and the ``timetable-local-qualname`` conformance
        check enforces that up front. Registering the same class twice is harmless;
        the qualname-keyed lookup mapping dedupes.

        Timetable LOGIC needs none of this: ``next_dagrun_info`` and
        ``infer_manual_data_interval`` are pure functions of a ``DataInterval`` and a
        ``TimeRestriction``, callable directly with no registration, no fixture, and
        no metadata database. Register only for the serialization path.

        Parameters:
            component: object containing a ``Timetable`` subclass or instance;
                an instance registers its class.
        """

    def priority_weight_strategy(self, component: object) -> None:
        """Register one priority weight strategy class through a synthesized plugin.

        Builds a throwaway ``AirflowPlugin`` subclass carrying the class in its
        ``priority_weight_strategies`` attribute and registers it, which is what lets
        Dag serialization accept the strategy at all --
        ``_encode_priority_weight_strategy`` refuses any custom strategy the plugins
        manager cannot resolve by qualname, on every certified 3.x release. Only a
        module-scope class can register, and deserialization re-instantiates it with
        no arguments, so state must live on the class (upstream's own documented
        contract).

        Parameters:
            component: object containing a ``PriorityWeightStrategy`` subclass or
                instance; an instance registers its class.
        """

    def serialization_round_trip(self, component: object) -> None:
        """Register one timetable instance, then assert it survives encode/decode.

        Registers via ``timetable()`` first, then runs
        ``decode_timetable(encode_timetable(...))`` and raises on any asymmetry: the
        decoded instance reconstructing as a different class, reconstructing with a
        different ``serialize()`` payload than the original produced, or (when the
        class defines its own ``__eq__``) comparing unequal to the original. One call
        covers "not registered", serialize/deserialize asymmetry, and equality
        problems in a single assertion.

        Parameters:
            component: object containing the ``Timetable`` instance to round-trip.

        Raises:
            ComponentSandboxError: ``component`` is a class -- encoding needs a live
                instance.
            ComponentContractError: The class fails a timetable conformance check, or
                the round trip reconstructs asymmetrically
                (``timetable-round-trip-mismatch``).
        """

    def round_trip(self, component: object) -> None:
        """Classify one component and register it with the matching method's defaults.

        Classifies ``component`` as exactly one of plugin, listener, executor,
        secrets backend, timetable, or priority weight strategy -- the same classification
        ``pytest_airflow_in_a_box.components.check_component`` uses for auto-detection
        -- and calls that method with its default keyword arguments, except a
        listener's ``task`` flag, which follows the installed release's Task SDK
        availability so a 3.1.x install (no Task SDK listener manager at all)
        round-trips core-only rather than raising. Not a substitute for ``policy()``,
        which has no bare-component form to classify.

        Parameters:
            component: object containing the component to classify and register.

        Raises:
            ComponentSandboxError: ``component`` matches zero or more than one
                registrable kind.
        """


__all__ = (
    "UNSET",
    "AirflowConfigure",
    "AirflowConnections",
    "AirflowVariables",
    "ComponentRegistry",
    "CorpusDag",
    "CorpusDagFileStat",
    "CorpusTask",
    "CreateDummyDag",
    "CreateTaskInstance",
    "DagCorpus",
    "DagMaker",
    "DagModelRow",
    "RenderTask",
    "RunDag",
    "RunTask",
    "SchedulerTimetable",
    "SerializedDag",
    "StructlogCapture",
    "TaskContext",
    "TaskContextHandle",
    "TaskRunResult",
    "UnsetType",
)
