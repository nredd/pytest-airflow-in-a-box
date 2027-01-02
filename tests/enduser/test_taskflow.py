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
from typing import Any

import pytest
from airflow.utils.state import DagRunState, TaskInstanceState

from painbox.dag import get_dag_serializer
from painbox.types import DagMaker, RunTask

pytestmark = pytest.mark.compat


# Shared with the six sibling contract modules; see `tests/enduser/_authoring.py`.
_resolve = import_module("_authoring")._resolve
_resolve_exception = import_module("_authoring")._resolve_exception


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
def test_direct_expansion_over_upstream_values_runs(dag_maker: DagMaker) -> None:
    """Expand and run a directly mapped task whose inputs arrive through XCom.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
    """

    with dag_maker(dag_id="compat_direct_expansion"):

        @task
        def produce() -> list[int]:
            """Produce the mapping inputs.

            Returns:
                list[int] containing the mapping inputs.
            """

            return [10, 20]

        @task
        def double(value: int) -> int:
            """Double one value.

            Parameters:
                value: int to double.

            Returns:
                int containing twice the value.
            """

            return value * 2

        double.expand(value=produce())

    result = dag_maker.run()

    assert result.success
    assert result.xcoms == {"produce": [10, 20], "double": [20, 40]}


@pytest.mark.db_test
@pytest.mark.requires_airflow3
@pytest.mark.parametrize("from_xcom", [False, True])
@pytest.mark.parametrize("nested", [False, True])
def test_mapped_group_expands_plain_tasks(
    dag_maker: DagMaker, from_xcom: bool, nested: bool
) -> None:
    """Expand plain operators inside a mapped group, also through a plain subgroup.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
        from_xcom: bool selecting upstream XCom inputs over literal ones.
        nested: bool nesting the operators in a plain (unmapped) subgroup.
    """

    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    TaskGroup = _resolve("airflow.sdk", "airflow.utils.task_group").TaskGroup
    with dag_maker(dag_id=f"compat_mapped_group_{from_xcom}_{nested}"):

        @task
        def produce() -> list[int]:
            """Produce the mapping inputs.

            Returns:
                list[int] containing the mapping inputs.
            """

            return [10, 20]

        @task
        def double(value: int) -> int:
            """Double one value.

            Parameters:
                value: int to double.

            Returns:
                int containing twice the value.
            """

            return value * 2

        @task
        def increment(value: int) -> int:
            """Add one.

            Parameters:
                value: int to increment.

            Returns:
                int containing the successor.
            """

            return value + 1

        @task
        def total(values: list[int]) -> int:
            """Sum the group's outputs.

            Parameters:
                values: list[int] to add.

            Returns:
                int containing the sum.
            """

            return sum(values)

        @task_group
        def group(value: int) -> Any:
            """Wire the mapped group.

            Parameters:
                value: int received per index.

            Returns:
                Any containing the group's output reference.
            """

            if nested:
                with TaskGroup("inner"):
                    return increment(double(value))
            return increment(double(value))

        total(group.expand(value=produce() if from_xcom else [10, 20]))

    result = dag_maker.run()

    prefix = "group.inner" if nested else "group"
    assert result.success
    assert result.xcoms[f"{prefix}.double"] == [20, 40]
    assert result.xcoms[f"{prefix}.increment"] == [21, 41]
    assert result.xcoms["total"] == 62


@pytest.mark.db_test
@pytest.mark.requires_airflow3
def test_mapped_group_instance_runs_alone(dag_maker: DagMaker) -> None:
    """Select and run one expanded instance of a plain operator in a mapped group.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
    """

    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    with dag_maker(dag_id="compat_mapped_group_run_ti"):

        @task
        def produce() -> list[int]:
            """Produce the mapping inputs.

            Returns:
                list[int] containing the mapping inputs.
            """

            return [10, 20]

        @task
        def double(value: int) -> int:
            """Double one value.

            Parameters:
                value: int to double.

            Returns:
                int containing twice the value.
            """

            return value * 2

        @task_group
        def group(value: int) -> None:
            """Wire the mapped group.

            Parameters:
                value: int received per index.
            """

            double(value)

        group.expand(value=produce())

    dag_run = dag_maker.create_dagrun()
    dag_maker.run_ti("produce", dag_run)
    ti = dag_maker.run_ti("group.double", dag_run, map_index=1)

    assert ti.xcom_pull(task_ids="group.double", map_indexes=1, session=dag_maker.session) == 40


@pytest.mark.db_test
@pytest.mark.requires_airflow3
@pytest.mark.parametrize("trigger_rule", ["all_success", "all_done"])
@pytest.mark.parametrize(
    ("source", "expected"), [("skipped", "skipped"), ("failed", "upstream_failed")]
)
@pytest.mark.parametrize("grouped", [False, True])
def test_unsuccessful_mapping_source_never_expands(
    dag_maker: DagMaker, grouped: bool, source: str, expected: str, trigger_rule: str
) -> None:
    """Settle a mapped consumer from its source's outcome, as the scheduler does.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
        grouped: bool selecting a plain operator in a mapped group over `.expand()`.
        source: str selecting how the mapping source ends.
        expected: str containing the consumer's expected state.
        trigger_rule: str selecting the consumer's trigger rule.
    """

    AirflowSkipException = _resolve_exception("AirflowSkipException")
    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    with dag_maker(dag_id=f"compat_mapping_source_{grouped}_{source}_{trigger_rule}"):

        @task
        def produce() -> list[int]:
            """End without mapping inputs.

            Returns:
                list[int] that is never returned.

            Raises:
                Exception: Always.
            """

            if source == "skipped":
                raise AirflowSkipException("no inputs")
            raise ValueError("no inputs")

        @task(trigger_rule=trigger_rule)
        def consume(value: int) -> int:
            """Echo one value.

            Parameters:
                value: int to echo.

            Returns:
                int containing the value.
            """

            return value

        @task_group
        def group(value: int) -> None:
            """Wire the mapped group.

            Parameters:
                value: int received per index.
            """

            consume(value)

        (group if grouped else consume).expand(value=produce())

    result = dag_maker.run()

    task_id = "group.consume" if grouped else "consume"
    assert result.states[task_id] == expected
    assert result.order == ["produce"]


@pytest.mark.db_test
@pytest.mark.requires_airflow3
def test_mapped_group_index_runs_while_a_sibling_awaits_retry(dag_maker: DagMaker) -> None:
    """Run one index of a mapped group chain while another index is not finished.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
    """

    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    with dag_maker(dag_id="compat_mapped_group_retry"):

        @task
        def produce() -> list[int]:
            """Produce the mapping inputs.

            Returns:
                list[int] containing the mapping inputs.
            """

            return [1, 2]

        @task(retries=1)
        def first(value: int) -> int:
            """Fail the first index.

            Parameters:
                value: int to pass on.

            Returns:
                int containing the value.

            Raises:
                ValueError: The value is one.
            """

            if value == 1:
                raise ValueError("retry me")
            return value

        @task
        def second(value: int) -> int:
            """Echo one value.

            Parameters:
                value: int to echo.

            Returns:
                int containing the value.
            """

            return value

        @task_group
        def group(value: int) -> None:
            """Wire the mapped group.

            Parameters:
                value: int received per index.
            """

            second(first(value))

        group.expand(value=produce())

    result = dag_maker.run()

    assert result.states["group.first[0]"] == "up_for_retry"
    assert result.states["group.second[0]"] is None
    assert result.states["group.second[1]"] == "success"


@pytest.mark.db_test
@pytest.mark.requires_airflow3
@pytest.mark.parametrize("trigger_rule", ["all_success", "all_done"])
def test_unfinished_mapping_source_leaves_the_consumer_unexpanded(
    dag_maker: DagMaker, trigger_rule: str
) -> None:
    """Keep a grouped consumer waiting while its mapping source awaits a retry.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
        trigger_rule: str selecting the consumer's trigger rule.
    """

    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    with dag_maker(dag_id=f"compat_unfinished_source_{trigger_rule}"):

        @task(retries=1)
        def produce() -> list[int]:
            """End without mapping inputs.

            Returns:
                list[int] that is never returned.

            Raises:
                Exception: Always.
            """

            raise ValueError("retry me")

        @task(trigger_rule=trigger_rule)
        def consume(value: int) -> int:
            """Echo one value.

            Parameters:
                value: int to echo.

            Returns:
                int containing the value.
            """

            return value

        @task_group
        def group(value: int) -> None:
            """Wire the mapped group.

            Parameters:
                value: int received per index.
            """

            consume(value)

        group.expand(value=produce())

    result = dag_maker.run()

    assert result.states == {"produce": "up_for_retry", "group.consume": None}


@pytest.mark.db_test
@pytest.mark.requires_airflow3
@pytest.mark.parametrize("grouped", [False, True])
@pytest.mark.parametrize(
    ("rule", "expected"),
    [("one_success", "upstream_failed"), ("all_success", None), ("all_done", None)],
)
def test_consumer_of_a_source_awaiting_retry_follows_its_trigger_rule(
    dag_maker: DagMaker, grouped: bool, rule: str, expected: str | None
) -> None:
    """Follow the scheduler for a consumer whose mapping source has not finished.

    A met `one_success` makes Airflow expand the consumer, find no mapping inputs
    and mark it `upstream_failed`, so a downstream failure branch runs. Unmet
    rules leave it pending.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
        grouped: bool selecting a plain operator in a mapped group over `.expand()`.
        rule: str naming the consumer's trigger rule.
        expected: str | None holding the consumer state, None while pending.
    """

    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    with dag_maker(dag_id=f"compat_waiting_source_{grouped}_{rule}"):

        @task(retries=1)
        def produce() -> list[int]:
            """End without mapping inputs.

            Returns:
                list[int] that is never returned.

            Raises:
                ValueError: Always.
            """

            raise ValueError("retry me")

        @task
        def other() -> None:
            """Succeed beside the mapping source."""

        @task(trigger_rule=rule)
        def consume(value: int) -> None:
            """Accept one value.

            Parameters:
                value: int received per index.
            """

        @task(trigger_rule="one_failed")
        def alarm() -> None:
            """Stand for a failure branch."""

        @task_group
        def group(value: int) -> None:
            """Wire the mapped group.

            Parameters:
                value: int received per index.
            """

            consume(value)

        source = produce()
        mapped = (group if grouped else consume).expand(value=source)
        other() >> mapped >> alarm()

    result = dag_maker.run()

    task_id = "group.consume" if grouped else "consume"
    assert result.states["produce"] == "up_for_retry"
    assert result.states[task_id] == expected
    assert ("alarm" in result.order) is (expected == "upstream_failed")


@pytest.mark.db_test
@pytest.mark.requires_airflow3
@pytest.mark.parametrize("from_xcom", [False, True])
def test_nested_mapped_groups_run_every_combination(dag_maker: DagMaker, from_xcom: bool) -> None:
    """Expand a plain operator through two mapped groups with independent inputs.

    Parameters:
        dag_maker: DagMaker providing the persisted Dag and runner.
        from_xcom: bool selecting an XCom-backed outer input.
    """

    task_group = _resolve("airflow.sdk", "airflow.decorators").task_group
    with dag_maker(dag_id=f"compat_nested_mapped_{from_xcom}"):

        @task
        def produce() -> list[int]:
            """Produce the outer mapping inputs.

            Returns:
                list[int] containing the outer inputs.
            """

            return [1, 2]

        @task
        def consume(value: int) -> int:
            """Echo one value.

            Parameters:
                value: int received per index.

            Returns:
                int containing the input.
            """

            return value

        @task_group
        def inner(value: int) -> None:
            """Wire the inner mapped group.

            Parameters:
                value: int received per inner index.
            """

            consume(value)

        @task_group
        def outer(value: int) -> None:
            """Wire the outer mapped group.

            Parameters:
                value: int received per outer index.
            """

            del value  # Airflow rejects expanding the inner group over it.
            inner.expand(value=[10, 20, 30])

        outer.expand(value=produce() if from_xcom else [1, 2])

    result = dag_maker.run()

    assert result.success, result.errors
    assert {key for key in result.states if key.startswith("outer.")} == {
        f"outer.inner.consume[{index}]" for index in range(6)
    }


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
