"""Exercise representative custom operator unit tests.

`DAG`/`BaseOperator` and the exception types resolve dynamically ON PURPOSE:
`DAG`/`BaseOperator` moved from `airflow.models` (2.x) to `airflow.sdk` (3.x), and
`AirflowException`/`AirflowSkipException` moved from `airflow.exceptions` (2.x,
still importable on 3.x) to `airflow.sdk.exceptions`. `RenderedTaskInstanceFields`
is unchanged across families and stays a static import. Only the DB-free tests
need the Task SDK's `run_task` runner, so they alone carry `requires_airflow3`.
"""

from __future__ import annotations

import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
from pathlib import Path
from textwrap import dedent
from typing import Any, ClassVar

import pytest
from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.utils.state import TaskInstanceState

from painbox.matchers import rendered
from painbox.taskinstance import run_task_in_process
from painbox.types import DagMaker, RenderTask, RunTask

pytestmark = pytest.mark.compat


# Shared with the six sibling contract modules; see `tests/enduser/_authoring.py`.
_resolve = import_module("_authoring")._resolve
_resolve_exception = import_module("_authoring")._resolve_exception

_authoring = _resolve("airflow.sdk", "airflow.models")
DAG = _authoring.DAG
BaseOperator = _authoring.BaseOperator
AirflowException = _resolve_exception("AirflowException")
AirflowSkipException = _resolve_exception("AirflowSkipException")


@pytest.mark.requires_airflow3
def test_public_runner_in_spawned_process_handles_sigterm(tmp_path: Path) -> None:
    """Run a task in a fresh process and observe its SIGTERM cleanup and failure.

    Parameters:
        tmp_path: Path holding child-process synchronization files.
    """

    script = dedent("""
import signal
import sys
from pathlib import Path
from airflow.sdk import BaseOperator
from painbox.taskinstance import run_task_in_process

ready, killed, result = map(Path, sys.argv[1:])
class Operator(BaseOperator):
    def execute(self, context: object) -> None:
        ready.touch()
        signal.pause()
    def on_kill(self) -> None:
        killed.touch()
        raise RuntimeError("terminated")

outcome = run_task_in_process(Operator(task_id="signal"), dag_id="signal_test")
result.write_text(str(outcome.state))
""")
    ready, killed, result = (tmp_path / name for name in ("ready", "killed", "result"))
    process = subprocess.Popen(
        [sys.executable, "-c", script, str(ready), str(killed), str(result)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 30
        while not ready.exists() and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.05)
        assert ready.exists(), "child did not reach operator execution"
        process.send_signal(signal.SIGTERM)
        _, stderr = process.communicate(timeout=30)
        assert process.returncode == 0, stderr
        assert killed.exists()
        assert result.read_text().lower().endswith("failed")
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


class ContextOperator(BaseOperator):
    """Return high-churn runtime context values."""

    def execute(self, context: Any) -> dict[str, Any]:
        return {
            "ds": context["ds"],
            "data_interval_start": context["data_interval_start"].isoformat(),
            "try_number": context["ti"].try_number,
        }


class TemplateOperator(BaseOperator):
    """Render nested and file-backed template fields."""

    template_fields = ("payload", "query")
    template_ext = (".sql",)

    def __init__(self, *, payload: Any, query: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.payload = payload
        self.query = query

    def execute(self, context: Any) -> dict[str, Any]:
        del context
        return {"payload": self.payload, "query": self.query}


class HookOrderOperator(BaseOperator):
    """Record lifecycle hook ordering."""

    calls: ClassVar[list[str]] = []

    def pre_execute(self, context: Any) -> None:
        del context
        self.calls.append("pre")

    def execute(self, context: Any) -> str:
        del context
        self.calls.append("execute")
        return "value"

    def post_execute(self, context: Any, result: Any = None) -> None:
        del context, result
        self.calls.append("post")


class RaiseOperator(BaseOperator):
    """Raise an Airflow or plain exception."""

    def __init__(self, *, airflow_error: bool, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.airflow_error = airflow_error

    def execute(self, context: Any) -> None:
        del context
        if self.airflow_error:
            raise AirflowException("airflow failure")
        raise ValueError("plain failure")


class SkipOperator(BaseOperator):
    """Skip itself through Airflow's public task exception."""

    def execute(self, context: Any) -> None:
        del context
        raise AirflowSkipException("not applicable")


@pytest.mark.requires_airflow3
def test_public_runner_accepts_seeded_variables() -> None:
    """Use public seeding arguments without a fixture or private imports."""

    Variable = _resolve("airflow.sdk", "airflow.models").Variable

    class VariableOperator(BaseOperator):
        """Read one seeded Variable."""

        def execute(self, context: Any) -> str:
            """Return the seeded value.

            Parameters:
                context: Any containing task context.

            Returns:
                str containing the Variable value.
            """

            del context
            return str(Variable.get("message"))

    result = run_task_in_process(
        VariableOperator(task_id="read"), dag_id="public_seed", variables={"message": "hello"}
    )
    assert result.xcoms["return_value"] == "hello"


@pytest.mark.requires_airflow3
@pytest.mark.parametrize("fails", [False, True])
def test_public_runner_restores_sigterm_handler(fails: bool) -> None:
    """Restore the caller's SIGTERM handler after successful and failed tasks.

    Parameters:
        fails: bool selecting an operator that raises during execution.
    """

    previous = signal.getsignal(signal.SIGTERM)
    operator = (
        RaiseOperator(task_id="fail", airflow_error=False)
        if fails
        else HookOrderOperator(task_id="success")
    )
    try:
        result = run_task_in_process(operator, dag_id=f"signal_restore_{fails}")
        assert result.state == (TaskInstanceState.FAILED if fails else TaskInstanceState.SUCCESS)
        assert signal.getsignal(signal.SIGTERM) == previous
    finally:
        signal.signal(signal.SIGTERM, previous)


@pytest.mark.requires_airflow3
def test_public_runner_rejects_unrestorable_sigterm(monkeypatch: pytest.MonkeyPatch) -> None:
    """Refuse to overwrite a native handler Python cannot restore.

    Parameters:
        monkeypatch: pytest.MonkeyPatch simulating a handler installed outside Python.
    """

    operator = HookOrderOperator(task_id="native")
    monkeypatch.setattr(signal, "getsignal", lambda _sig: None)
    with pytest.raises(RuntimeError, match="Cannot restore a SIGTERM handler"):
        run_task_in_process(operator, dag_id="native_handler")
    assert not operator.has_dag()


@pytest.mark.requires_airflow3
def test_public_runner_preserves_sdk_thread_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Propagate an SDK error without trying to install a handler from a worker thread.

    Parameters:
        monkeypatch: pytest.MonkeyPatch installing the simulated SDK runner.
    """

    def fail(*_args: Any) -> None:
        """Raise as Airflow does when signal registration fails in a worker thread.

        Parameters:
            *_args: Any containing SDK runner arguments.

        Raises:
            ValueError: The simulated signal registration failure.
        """

        raise ValueError("signal registration failed")

    monkeypatch.setattr(import_module("airflow.sdk.execution_time.task_runner"), "run", fail)
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        pytest.raises(ValueError, match="signal registration failed"),
    ):
        pool.submit(
            run_task_in_process, HookOrderOperator(task_id="thread"), dag_id="thread_runner"
        ).result()


@pytest.mark.requires_airflow3
def test_public_runner_preserves_unchanged_sigterm(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave an unchanged SIGTERM handler alone after a successful SDK run.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the SDK runner.
    """
    runner = import_module("airflow.sdk.execution_time.task_runner")
    previous = signal.getsignal(signal.SIGTERM)
    monkeypatch.setattr(runner, "run", lambda *_args: (TaskInstanceState.SUCCESS, None, None))
    result = run_task_in_process(
        HookOrderOperator(task_id="unchanged"), dag_id="unchanged_handler", run_callbacks=False
    )
    assert result.state == TaskInstanceState.SUCCESS
    assert signal.getsignal(signal.SIGTERM) == previous


@pytest.mark.requires_airflow3
@pytest.mark.parametrize("installs_handler", [False, True])
def test_public_runner_restores_sigterm_after_runner_error(
    monkeypatch: pytest.MonkeyPatch, installs_handler: bool
) -> None:
    """Preserve the handler even when the SDK runner itself raises.

    Parameters:
        monkeypatch: pytest.MonkeyPatch installing a failing SDK runner.
        installs_handler: bool indicating whether the SDK changed the handler first.
    """

    runner = import_module("airflow.sdk.execution_time.task_runner")
    previous = signal.getsignal(signal.SIGTERM)

    def fail(*_args: Any) -> None:
        """Optionally install a handler and raise before returning a result.

        Parameters:
            *_args: Any containing SDK runner arguments.

        Raises:
            RuntimeError: The simulated SDK failure.
        """

        if installs_handler:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise RuntimeError("runner failed")

    monkeypatch.setattr(runner, "run", fail)
    try:
        with pytest.raises(RuntimeError, match="runner failed"):
            run_task_in_process(HookOrderOperator(task_id="error"), dag_id="runner_error")
        assert signal.getsignal(signal.SIGTERM) == previous
    finally:
        signal.signal(signal.SIGTERM, previous)


@pytest.mark.db_test
def test_custom_operator_reads_runtime_context(dag_maker: DagMaker) -> None:
    """Read macros, data interval, and attempt number through the DB runner."""

    with dag_maker(dag_id="compat_operator_context"):
        ContextOperator(task_id="inspect")

    ti = dag_maker.run_ti("inspect")
    value = ti.xcom_pull(task_ids="inspect", session=dag_maker.session)

    assert ti.state == TaskInstanceState.SUCCESS
    assert value["ds"] in value["data_interval_start"]
    assert value["try_number"] >= 0


@pytest.mark.requires_airflow3
def test_db_free_context_uses_requested_attempt(run_task: RunTask) -> None:
    """Populate logical interval and attempt context without metadata."""

    with DAG(dag_id="compat_operator_context_free", schedule=None) as dag:
        ContextOperator(task_id="inspect", retries=2)

    result = run_task(dag.get_task("inspect"), try_number=2)

    assert result.xcoms["return_value"]["try_number"] == 2
    assert (
        result.xcoms["return_value"]["ds"] in result.xcoms["return_value"]["data_interval_start"]
    )


@pytest.mark.requires_airflow3
def test_nested_and_file_templates_render(run_task: RunTask, tmp_path: Path) -> None:
    """Render dict/list values and a template-extension file without metadata."""

    (tmp_path / "query.sql").write_text("SELECT {{ params.value }}", encoding="utf-8")
    with DAG(
        dag_id="compat_operator_templates", schedule=None, template_searchpath=[str(tmp_path)]
    ) as dag:
        TemplateOperator(
            task_id="render",
            payload={"items": ["{{ params.value }}"]},
            query="query.sql",
        )

    result = run_task(dag.get_task("render"), params={"value": "42"})

    assert result.xcoms["return_value"] == {
        "payload": {"items": ["42"]},
        "query": "SELECT 42",
    }


@pytest.mark.requires_airflow3
def test_render_task_resolves_template_fields_without_running(
    render_task: RenderTask, tmp_path: Path
) -> None:
    """Resolve nested and file-backed template fields without executing the operator."""

    (tmp_path / "query.sql").write_text("SELECT {{ params.value }}", encoding="utf-8")
    with DAG(
        dag_id="compat_render_task_templates",
        schedule=None,
        template_searchpath=[str(tmp_path)],
    ) as dag:
        TemplateOperator(
            task_id="render",
            payload={"items": ["{{ params.value }}"]},
            query="query.sql",
        )

    rendered_operator = render_task(dag.get_task("render"), params={"value": "42"})

    assert rendered(payload={"items": ["42"]}, query="SELECT 42") == rendered_operator


@pytest.mark.requires_airflow3
def test_render_task_resolves_a_mapped_operator_to_its_concrete_instance(
    render_task: RenderTask,
) -> None:
    """Render one mapped index onto the concrete unmapped instance Airflow produces."""

    with DAG(dag_id="compat_render_task_mapped", schedule=None) as dag:
        TemplateOperator.partial(task_id="render", query="SELECT 1").expand(
            payload=[{"items": ["{{ 1 + 1 }}"]}, {"items": ["{{ 2 + 2 }}"]}]
        )
    mapped_operator = dag.get_task("render")

    rendered_operator = render_task(mapped_operator, map_index=1)

    assert rendered_operator is not mapped_operator
    assert rendered(payload={"items": ["4"]}) == rendered_operator


@pytest.mark.db_test
def test_rendered_template_fields_are_queryable_after_a_run(
    dag_maker: DagMaker, tmp_path: Path
) -> None:
    """Read a task's persisted rendered fields instead of its XCom result."""

    (tmp_path / "query.sql").write_text("SELECT {{ params.value }}", encoding="utf-8")
    with dag_maker(
        dag_id="compat_operator_template_context",
        template_searchpath=[str(tmp_path)],
        params={"value": "42"},
    ):
        TemplateOperator(
            task_id="render",
            payload={"items": ["{{ params.value }}"]},
            query="query.sql",
        )

    dag_run = dag_maker.create_dagrun()
    ti = dag_maker.run_ti("render", dag_run)

    rendered = RenderedTaskInstanceFields.get_templated_fields(ti, session=dag_maker.session)

    assert rendered == {"payload": {"items": ["42"]}, "query": "SELECT 42"}


@pytest.mark.requires_airflow3
def test_run_task_executes_operator_without_a_dag(run_task: RunTask) -> None:
    """Run an operator never bound to any Dag, with no `dag=DAG(...)` boilerplate."""

    operator = TemplateOperator(task_id="my_task", payload="{{ dag.dag_id }}", query="SELECT 1")

    result = run_task(operator)

    assert result.state == TaskInstanceState.SUCCESS
    assert result.xcoms["return_value"]["payload"] == operator.dag.dag_id


@pytest.mark.requires_airflow3
def test_run_task_without_a_dag_ignores_an_active_task_group(run_task: RunTask) -> None:
    """Keep an auto-bound task out of an unrelated Dag's open TaskGroup context."""

    from airflow.sdk import TaskGroup

    operator = TemplateOperator(task_id="my_task", payload="{{ dag.dag_id }}", query="SELECT 1")
    with DAG(dag_id="compat_outer_group", schedule=None) as outer, TaskGroup("grp"):
        result = run_task(operator)

    assert result.state == TaskInstanceState.SUCCESS
    assert list(operator.dag.task_dict) == ["my_task"]
    assert list(outer.task_dict) == []


@pytest.mark.requires_airflow3
def test_operator_lifecycle_hooks_run_in_order(run_task: RunTask) -> None:
    """Invoke pre-execute, execute, and post-execute in author order."""

    HookOrderOperator.calls = []
    with DAG(dag_id="compat_operator_hooks", schedule=None) as dag:
        HookOrderOperator(task_id="record")

    result = run_task(dag.get_task("record"))

    assert result.state == TaskInstanceState.SUCCESS
    assert HookOrderOperator.calls == ["pre", "execute", "post"]


def test_custom_operator_constructs_without_metadata() -> None:
    """Construct a custom operator with no Dag or metadata fixtures."""

    operator = ContextOperator(task_id="standalone")

    assert operator.task_id == "standalone"
    assert operator.retries == 0


@pytest.mark.requires_airflow3
@pytest.mark.parametrize(
    ("airflow_error", "error_type"), [(True, AirflowException), (False, ValueError)]
)
def test_operator_exception_types_reach_failed_state(
    run_task: RunTask,
    airflow_error: bool,
    error_type: type[Exception],
) -> None:
    """Preserve framework and user exceptions while producing state parity."""

    with DAG(dag_id=f"compat_exception_{airflow_error}", schedule=None) as dag:
        RaiseOperator(task_id="fail", airflow_error=airflow_error)

    result = run_task(dag.get_task("fail"))

    assert result.state == TaskInstanceState.FAILED
    assert isinstance(result.error, error_type)


@pytest.mark.db_test
@pytest.mark.parametrize(
    ("airflow_error", "error_type"), [(True, AirflowException), (False, ValueError)]
)
def test_operator_exception_types_match_persisted_state(
    dag_maker: DagMaker,
    airflow_error: bool,
    error_type: type[Exception],
) -> None:
    """Preserve each exception and FAILED state through persisted execution."""

    with dag_maker(dag_id=f"compat_db_exception_{airflow_error}"):
        RaiseOperator(task_id="fail", airflow_error=airflow_error)
    dag_run = dag_maker.create_dagrun()

    with pytest.raises(error_type):
        dag_maker.run_ti("fail", dag_run)

    assert dag_maker.create_ti("fail", dag_run).state == TaskInstanceState.FAILED


@pytest.mark.db_test
def test_skip_exception_reaches_persisted_skipped_state(dag_maker: DagMaker) -> None:
    """Translate a task-authored skip into persisted SKIPPED state."""

    with dag_maker(dag_id="compat_skip_exception"):
        SkipOperator(task_id="skip")

    ti = dag_maker.run_ti("skip")

    assert ti.state == TaskInstanceState.SKIPPED
