# Quickstart

Get from an empty environment to a passing Airflow test suite in three steps.

## Install

`painbox` is published on PyPI as `pytest-airflow-in-a-box`. Install it with the `airflow3` extra:

```bash
uv add --dev "pytest-airflow-in-a-box[airflow3]"
```

Or with `pip`:

```bash
pip install "pytest-airflow-in-a-box[airflow3]"
```

For reproducible constraints-pinned installs, Airflow 2.x installation, the `postgres` and `xdist` extras, and the certified Airflow and Python version matrix, see [Installation and compatibility](reference/compatibility.md#constrained-installation).

## Step 1 -- Your first passing test (zero repo setup)

Drop this file into any empty directory -- no `conftest.py`, no `airflow.cfg`, and no manual database setup required:

```python
# test_routing.py
from airflow.sdk import task
from painbox.matchers import skipped, succeeded


def test_branch_routes_high_value_order(dag_maker):
    with dag_maker():

        @task.branch
        def route(amount: int) -> str:
            return "fast_track" if amount >= 100 else "standard"

        @task
        def fast_track() -> str:
            return "priority"

        @task
        def standard() -> str:
            return "regular"

        @task(trigger_rule="none_failed_min_one_success")
        def dispatch(ti=None) -> str:
            return ti.xcom_pull(task_ids="fast_track") or ti.xcom_pull(task_ids="standard")

        branch = route(250)
        fast = fast_track()
        normal = standard()
        branch >> [fast, normal] >> dispatch()

    result = dag_maker.run()

    assert result == {
        "route": succeeded(),
        "fast_track": succeeded("priority"),
        "standard": skipped(),
        "dispatch": succeeded("priority"),
    }
    assert result.xcoms["dispatch"] == "priority"
    assert result.order == ["route", "fast_track", "dispatch"]
```

Run it with plain `pytest`:

```bash
pytest test_routing.py
```

`painbox` provisions a disposable `AIRFLOW_HOME` on local storage, initializes SQLite on first DB-backed test, persists the Dag, runs every task instance in dependency order, and removes the temporary directory when the run passes. On Airflow 2.x, replace `from airflow.sdk import task` with `from airflow.decorators import task`.

## Step 2 -- Test an existing `dags/` folder

Point `painbox` at your Dag directory in `pyproject.toml`:

```toml
[tool.pytest.ini_options]
airflow_dags_folder = "dags"
```

Suppose your repository contains a Dag file at `dags/orders.py`:

```python
# dags/orders.py
from datetime import UTC, datetime

from airflow.sdk import DAG, task


with DAG(
    dag_id="orders",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "commerce"},
    tags=["commerce"],
):

    @task
    def extract() -> list[int]:
        return [12, 18, 25]

    @task
    def total(amounts: list[int]) -> int:
        return sum(amounts)

    total(extract())
```

Run the bundled smoke catalog against `dags/` without writing a single smoke test -- it checks Dag import integrity, serialization round trips, schedule sanity, pool references, and import-time secret or I/O anti-patterns across every file in your Dag folder (see [Smoke checks and Dag policies](guide/smoke-and-corpus.md)):

```bash
pytest --airflow-smoke
```

Then write an end-to-end test in `tests/test_orders.py` that loads the real Dag from `dag_bag` and executes it with `run_dag`:

```python
# tests/test_orders.py
from painbox.matchers import succeeded


def test_orders_dag_runs_end_to_end(dag_bag, run_dag):
    assert not dag_bag.import_errors
    dag = dag_bag.get_dag("orders")
    assert dag is not None

    result = run_dag(dag)

    assert result.success
    assert result == {
        "extract": succeeded([12, 18, 25]),
        "total": succeeded(55),
    }
    assert result.xcoms["total"] == 55
```

Run your test suite:

```bash
pytest
```

## Step 3 -- Fast DB-free inner loop (Airflow 3)

When iterating on Jinja templates or a single operator on Airflow 3, skip the metadata database completely with `render_task` and `run_task`:

```python
# tests/test_billing_operator.py
from datetime import UTC, datetime

from airflow.sdk import BaseOperator, Variable
from airflow.utils.state import TaskInstanceState
from painbox.matchers import rendered


class ExportReportOperator(BaseOperator):
    template_fields = ("query",)

    def __init__(self, *, query: str, **kwargs):
        super().__init__(**kwargs)
        self.query = query

    def execute(self, context):
        bucket = Variable.get("export_bucket")
        return f"s3://{bucket}/{self.query}"


def test_query_template_renders(render_task):
    op = ExportReportOperator(
        task_id="export",
        query="SELECT * FROM orders WHERE ds = '{{ ds }}'",
    )

    assert rendered(
        query="SELECT * FROM orders WHERE ds = '2025-06-15'",
    ) == render_task(op, logical_date=datetime(2025, 6, 15, tzinfo=UTC))


def test_operator_executes_without_database(run_task):
    op = ExportReportOperator(
        task_id="export",
        query="orders-{{ ds }}",
    )

    result = run_task(
        op,
        logical_date=datetime(2025, 6, 15, tzinfo=UTC),
        variables={"export_bucket": "analytics-prod"},
    )

    assert result.state == TaskInstanceState.SUCCESS
    assert result.xcoms["return_value"] == "s3://analytics-prod/orders-2025-06-15"
```

Put `rendered(...)` on the **left** side of `==`: Airflow's `BaseOperator.__eq__` returns `False` instead of `NotImplemented` for non-operator objects, so putting the operator on the left prevents the matcher from running.

Notice also how `.xcoms` is keyed differently between single-task and whole-Dag results: `run_task` returns `TaskRunResult.xcoms` keyed by XCom key (for example `"return_value"`), while `dag_maker.run` and `run_dag` return `DagRunResult.xcoms` keyed by `task_id`.

## Next steps

- Pick the right execution tier for every test in [Testing tasks and Dags](guide/fidelity-ladder.md).
- Configure bundled smoke checks and write repo-wide Dag policies in [Smoke checks and Dag policies](guide/smoke-and-corpus.md).
- Seed metastore `Variables` and `Connections`, tune storage, or switch to Postgres in [Environment, state, API, and xdist](guide/environments.md).
- Run `painbox` in GitHub Actions with JUnit XML and debug log reports in [CI and GitHub Action](guide/ci.md).
- Look up every fixture, option, and helper in [Fixtures](reference/fixtures.md) and [CLI and INI options](reference/cli-and-ini.md).
