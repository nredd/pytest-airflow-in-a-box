"""Public task-instance execution and ordering helpers.

`execute_dag_run` runs every task in this process; `execute_dag_run_via_executor` hands
each one to a real executor and its supervised task workers. Both return the same
`DagRunResult` and share one driver, so their ordering, mapped-expansion, and settling
semantics are identical by construction.

References:
    https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html
    https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from painbox._compat.capabilities import AirflowCompatibilityError, v2_gate_message
from painbox._compat.executor import (
    DEFAULT_EXECUTOR_TIMEOUT,
    ExecutorRunError,
    execute_dag_run_via_executor,
)
from painbox._compat.in_process import DEFAULT_RUN_ID, FakeSupervisorComms
from painbox._compat.in_process import run_task_in_process as _run_task_in_process
from painbox._compat.taskrun import (
    DEFAULT_TRIGGER_TIMEOUT,
    DagRunDriveError,
    TaskResolutionError,
    TriggerExecutionError,
    execute_dag_run,
    ordered_task_instances,
    run_task_instance,
    run_trigger,
)

if TYPE_CHECKING:
    from datetime import datetime

    from painbox.types import TaskRunResult

__all__ = (
    "DEFAULT_EXECUTOR_TIMEOUT",
    "DEFAULT_TRIGGER_TIMEOUT",
    "DagRunDriveError",
    "ExecutorRunError",
    "TaskResolutionError",
    "TriggerExecutionError",
    "execute_dag_run",
    "execute_dag_run_via_executor",
    "ordered_task_instances",
    "run_task_in_process",
    "run_task_instance",
    "run_trigger",
)


def run_task_in_process(
    task: Any,
    *,
    dag_id: str | None = None,
    fileloc: str | None = None,
    run_id: str = DEFAULT_RUN_ID,
    logical_date: datetime | None = None,
    params: dict[str, Any] | None = None,
    xcoms: dict[str, Any] | None = None,
    variables: dict[str, str] | None = None,
    connections: dict[str, dict[str, Any]] | None = None,
    map_index: int = -1,
    try_number: int = 1,
    run_callbacks: bool = False,
) -> TaskRunResult:
    """Execute one operator in process with seeded fake supervisor state.

    The public, fixture-free form of `run_task`, for example for a spawned child
    process. Airflow's Task SDK runner may replace the process's SIGTERM handler and
    it is not restored afterwards, so run signal tests in a spawned process.

    Parameters:
        task: Any containing the Airflow operator or bound TaskFlow task.
        dag_id: str | None overriding the Dag identifier and naming the
            synthetic Dag auto-bound in place to an unbound task, or ``None``
            to read it from the task's bound Dag.
        fileloc: str | None naming the consumer test module, stamped on the
            synthetic Dag so ``template_ext`` files resolve next to the test,
            or ``None`` to keep Airflow's own default.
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

    Raises:
        TypeError: The task does not expose a string ``task_id``.
        ValueError: The Dag identifier, run id, or attempt number is invalid.
        AirflowCompatibilityError: The installed Airflow lacks the Task SDK (2.x) or
            is unsupported.
    """

    message = v2_gate_message(
        "run_task_in_process",
        "it drives the Task SDK in-process runner, which 2.x predates. Use "
        "`run_task_instance` for DB-backed execution instead.",
    )
    if message is not None:
        raise AirflowCompatibilityError(message)
    comms = FakeSupervisorComms(xcoms=xcoms, variables=variables, connections=connections)
    return _run_task_in_process(
        task,
        dag_id=dag_id,
        fileloc=fileloc,
        run_id=run_id,
        logical_date=logical_date,
        params=params,
        comms=comms,
        map_index=map_index,
        try_number=try_number,
        run_callbacks=run_callbacks,
    )
