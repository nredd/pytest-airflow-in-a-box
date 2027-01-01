"""Exercise TaskFlow, mapping, branching, and task groups.

`DAG` and `task` resolve dynamically ON PURPOSE: `DAG` moved from
`airflow.models` (2.x) to `airflow.sdk` (3.x), and TaskFlow's `task` decorator
moved from `airflow.decorators` (2.x, still importable on 3.x) to `airflow.sdk`.
`ordered_task_instances`/`run_task_instance` are family-branched in
`_compat.taskrun`, so only the DB-free tests need the Task SDK's `run_task` runner
and carry `requires_airflow3`.
"""

from __future__ import annotations

from importlib import import_module
from importlib.metadata import version
from typing import Any

import pytest
from airflow.utils.state import DagRunState, TaskInstanceState
from packaging.version import Version

from painbox.dag import get_dag_serializer
from painbox.types import DagMaker, RunTask

pytestmark = pytest.mark.compat


# Shared with the six sibling contract modules; see `tests/enduser/_authoring.py`.
_resolve = import_module("_authoring")._resolve


DAG = _resolve("airflow.sdk", "airflow.models").DAG
task = _resolve("airflow.sdk", "airflow.decorators").task


def test_public_dag_serializer_round_trip() -> None:
    """Resolve the installed Airflow serializer through the public interface."""

    with DAG(dag_id="compat_serializer", schedule=None) as dag:
        pass
    serializer = get_dag_serializer()
    restored = serializer.deserialize_dag(serializer.serialize_dag(dag))
    assert restored.dag_id == dag.dag_id


@pytest.mark.db_test
def test_multiple_outputs_persist_per_key_xcoms(dag_maker: DagMaker) -> None:
    """Persist each mapping key and the complete TaskFlow return value."""

    with dag_maker(dag_id="compat_multiple_outputs"):

        @task(multiple_outputs=True)
        def split() -> dict[str, int]:
            return {"left": 20, "right": 22}

        split()

    ti = dag_maker.run_ti("split")

    assert ti.xcom_pull(task_ids="split", key="left", session=dag_maker.session) == 20
    assert ti.xcom_pull(task_ids="split", key="right", session=dag_maker.session) == 22


@pytest.mark.requires_airflow3
def test_multiple_outputs_work_without_metadata(run_task: RunTask) -> None:
    """Emit per-key XComs through the DB-free Task SDK runner."""

    with DAG(dag_id="compat_multiple_outputs_free", schedule=None) as dag:

        @task(multiple_outputs=True)
        def split() -> dict[str, int]:
            return {"left": 20, "right": 22}

        split()

    result = run_task(dag.get_task("split"))

    assert result.xcoms["left"] == 20
    assert result.xcoms["right"] == 22


@pytest.mark.requires_airflow3
def test_standalone_task_runs_without_a_dag(run_task: RunTask) -> None:
    """Execute a bare `@task` with no Dag, mirroring the README example.

    Calling a decorated function outside any Dag returns an XComArg whose `.operator` is
    unbound; `run_task` binds it to a synthetic per-test Dag and executes DB-free. The
    README's "Testing a standalone task" snippet must keep working exactly as published.
    """

    @task
    def add(x: int, y: int) -> int:
        return x + y

    result = run_task(add(1, 2).operator)

    assert result.xcoms["return_value"] == 3


@pytest.mark.db_test
def test_branch_task_skips_the_unselected_path(dag_maker: DagMaker) -> None:
    """Apply TaskFlow branch skip state through persisted execution."""

    with dag_maker(dag_id="compat_branch"):

        @task.branch
        def choose() -> str:
            return "chosen"

        @task
        def chosen() -> None:
            pass

        @task
        def rejected() -> None:
            pass

        choose() >> [chosen(), rejected()]

    dag_run = dag_maker.create_dagrun()
    dag_maker.run_ti("choose", dag_run)

    assert dag_maker.create_ti("chosen", dag_run).state is None
    assert dag_maker.create_ti("rejected", dag_run).state == TaskInstanceState.SKIPPED


@pytest.mark.db_test
def test_literal_dynamic_mapping_selects_map_index(dag_maker: DagMaker) -> None:
    """Expand a literal and execute one requested mapped instance."""

    with dag_maker(dag_id="compat_literal_mapping"):

        @task
        def double(value: int) -> int:
            return value * 2

        double.expand(value=[10, 20, 30])

    dag_run = dag_maker.create_dagrun()
    ti = dag_maker.run_ti("double", dag_run, map_index=1)

    assert ti.xcom_pull(task_ids="double", map_indexes=1, session=dag_maker.session) == 40


@pytest.mark.db_test
def test_xcom_dynamic_mapping_selects_map_index(dag_maker: DagMaker) -> None:
    """Expand over an upstream XCom after its producer succeeds."""

    with dag_maker(dag_id="compat_xcom_mapping"):

        @task
        def produce() -> list[int]:
            return [7, 8, 9]

        @task
        def double(value: int) -> int:
            return value * 2

        double.expand(value=produce())

    dag_run = dag_maker.create_dagrun()
    dag_maker.run_ti("produce", dag_run)
    ti = dag_maker.run_ti("double", dag_run, map_index=2)

    assert ti.xcom_pull(task_ids="double", map_indexes=2, session=dag_maker.session) == 18


@pytest.mark.db_test
def test_nested_task_group_ids_survive_persistence(dag_maker: DagMaker) -> None:
    """Address nested group tasks by their fully qualified identifiers."""

    TaskGroup = _resolve("airflow.sdk", "airflow.utils.task_group").TaskGroup

    with dag_maker(dag_id="compat_task_groups"), TaskGroup("outer"), TaskGroup("inner"):

        @task
        def grouped() -> int:
            return 42

        grouped()

    ti = dag_maker.run_ti("outer.inner.grouped")

    assert ti.state == TaskInstanceState.SUCCESS
    assert ti.xcom_pull(task_ids="outer.inner.grouped", session=dag_maker.session) == 42


@pytest.mark.db_test
@pytest.mark.parametrize("nested", [False, True])
def test_mapped_group_expands_plain_tasks(dag_maker: DagMaker, nested: bool) -> None:
    """Expand ordinary operators inside mapped groups, including nested groups.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
        nested: bool indicating whether the operator is nested in another group.
    """

    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    TaskGroup = _resolve("airflow.sdk", "airflow.utils.task_group").TaskGroup

    with dag_maker(dag_id=f"compat_mapped_group_{nested}"):

        @task_group
        def group(value: int) -> None:
            """Create the grouped consumer.

            Parameters:
                value: int containing the mapped value.
            """

            @task
            def consume(value: int) -> int:
                """Double a mapped value.

                Parameters:
                    value: int containing the mapped value.

                Returns:
                    int containing twice the input.
                """

                return value * 2

            if nested:
                with TaskGroup("inner"):
                    consume(value)
            else:
                consume(value)

        group.expand(value=[10, 20])

    result = dag_maker.run()
    task_id = "group.inner.consume" if nested else "group.consume"
    assert result.success
    assert result.xcoms == {task_id: [20, 40]}


@pytest.mark.db_test
@pytest.mark.parametrize("nested", [False, True])
def test_mapped_group_expands_upstream_values(dag_maker: DagMaker, nested: bool) -> None:
    """Expand plain grouped operators after their upstream XCom is available.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
        nested: bool indicating whether the operator is nested in another group.
    """

    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    TaskGroup = _resolve("airflow.sdk", "airflow.utils.task_group").TaskGroup
    with dag_maker(dag_id=f"compat_mapped_group_xcom_{nested}"):

        @task
        def produce() -> list[int]:
            """Produce mapping inputs.

            Returns:
                list[int] containing the mapping inputs.
            """

            return [10, 20]

        @task_group
        def group(value: int) -> None:
            """Create the grouped consumer.

            Parameters:
                value: int containing the mapped value.
            """

            @task
            def consume(value: int) -> int:
                """Double a mapped value.

                Parameters:
                    value: int containing the mapped value.

                Returns:
                    int containing twice the input.
                """

                return value * 2

            if nested:
                with TaskGroup("inner"):
                    consume(value)
            else:
                consume(value)

        group.expand(value=produce())

    task_id = "group.inner.consume" if nested else "group.consume"
    dag_run = dag_maker.create_dagrun()
    instances = dag_run.get_task_instances(session=dag_maker.session)
    assert [ti.map_index for ti in instances if ti.task_id == task_id] == [-1]
    result = dag_maker.run(dag_run)
    assert result.success
    assert result.xcoms[task_id] == [20, 40]


@pytest.mark.db_test
@pytest.mark.parametrize("grouped", [False, True])
@pytest.mark.parametrize("source_failed", [False, True])
@pytest.mark.parametrize("trigger_rule", ["all_success", "all_done"])
def test_skipped_mapping_source_skips_consumer(
    dag_maker: DagMaker, grouped: bool, source_failed: bool, trigger_rule: str
) -> None:
    """Propagate a missing mapping source without dispatching its consumer.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
        grouped: bool selecting a plain operator inside a mapped group.
        source_failed: bool selecting failure instead of skip.
        trigger_rule: str selecting the consumer's Airflow trigger rule.
    """

    AirflowSkipException = _resolve(
        "airflow.sdk.exceptions", "airflow.exceptions"
    ).AirflowSkipException
    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    with dag_maker(dag_id=f"compat_mapping_source_{grouped}_{source_failed}_{trigger_rule}"):

        @task
        def produce() -> list[int]:
            """Skip when reached, or return a mapping value.

            Returns:
                list[int] containing the mapping value.

            Raises:
                AirflowSkipException: The skipped-source case was selected.
            """

            if source_failed:
                return [1]
            raise AirflowSkipException("skipped")

        @task
        def fail_upstream() -> None:
            """Fail before the mapping source runs.

            Raises:
                ValueError: Always, to leave the source upstream-failed.
            """

            raise ValueError("failed")

        @task(trigger_rule=trigger_rule)
        def consume(value: int) -> int:
            """Return one mapped value.

            Parameters:
                value: int containing the mapped value.

            Returns:
                int containing the value.
            """

            return value

        source = produce()
        if source_failed:
            fail_upstream() >> source

        if grouped:

            @task_group
            def group(value: int) -> None:
                """Create a grouped consumer.

                Parameters:
                    value: int containing the mapped value.
                """

                consume(value)

            group.expand(value=source)
        else:
            consume.expand(value=source)

    result = dag_maker.run()
    task_id = "group.consume" if grouped else "consume"
    if source_failed:
        assert str(result.states["produce"]) == "upstream_failed"
    legacy_missing_input = (
        Version(version("apache-airflow")) < Version("2.9") and trigger_rule == "all_done"
    )
    failed = source_failed or legacy_missing_input
    assert str(result.states[task_id]) == ("upstream_failed" if failed else "skipped")
    assert result.success is not failed


@pytest.mark.db_test
def test_complete_taskflow_dag_reaches_success(dag_maker: DagMaker) -> None:
    """Execute all task instances through `dag_maker.run` and finish the DagRun."""

    with dag_maker(dag_id="compat_complete_dag"):

        @task
        def produce() -> int:
            return 21

        @task
        def consume(value: int) -> int:
            return value * 2

        produced: Any = produce()
        consume(produced)

    result = dag_maker.run()

    assert result.success
    assert result.dag_run.state == DagRunState.SUCCESS
    assert result.xcoms == {"produce": 21, "consume": 42}
