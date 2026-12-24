<p align="center">
  <img src="https://raw.githubusercontent.com/nredd/pytest-airflow-in-a-box/main/assets/plugin.png" alt="painbox logo" width="160">
</p>

# painbox

Pytest infrastructure for testing Apache Airflow Dags without a live deployment. Published on PyPI as `pytest-airflow-in-a-box`, imported in Python as `painbox`.

[![CI](https://github.com/nredd/pytest-airflow-in-a-box/actions/workflows/ci.yml/badge.svg)](https://github.com/nredd/pytest-airflow-in-a-box/actions/workflows/ci.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/nredd/pytest-airflow-in-a-box/badges/coverage.json)](https://github.com/nredd/pytest-airflow-in-a-box/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/pytest-airflow-in-a-box?logo=pypi&logoColor=white&cacheSeconds=300)](https://pypi.org/project/pytest-airflow-in-a-box/)
[![Python versions](https://img.shields.io/pypi/pyversions/pytest-airflow-in-a-box?logo=python&logoColor=white&cacheSeconds=300)](https://pypi.org/project/pytest-airflow-in-a-box/)
[![License](https://img.shields.io/pypi/l/pytest-airflow-in-a-box?cacheSeconds=3600)](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/LICENSE)
[![Docs](https://img.shields.io/badge/docs-mkdocs-blue?logo=materialformkdocs&logoColor=white)](https://nredd.github.io/pytest-airflow-in-a-box/)
[![Airflow](https://img.shields.io/badge/airflow-3.1--3.4%20%7C%202.7--2.11-017CEE?logo=apacheairflow&logoColor=white)](https://nredd.github.io/pytest-airflow-in-a-box/reference/compatibility/#certified-airflow-releases)

If your Dags are 100% stock operators wiring external systems, a `DagBag` import check plus plain unit tests of your Python callables (or Airflow's own `dag.test()`) is usually enough. Reach for `painbox` when you need to test real Airflow semantics -- branching, trigger rules, dynamic mapping, deferrable triggers, custom components, REST API callers, or an Airflow 2 -> 3 migration -- without Docker Compose or fragile `conftest.py` state.

## Install

```console
uv add --dev "pytest-airflow-in-a-box[airflow3]"
```

Or with `pip`:

```console
pip install "pytest-airflow-in-a-box[airflow3]"
```

See [Installation and compatibility](https://nredd.github.io/pytest-airflow-in-a-box/reference/compatibility/) for Apache Airflow constraints pinning, the `airflow2` migration bridge, disposable Postgres (`postgres`), and `pytest-xdist` (`xdist`).

## Quickstart

### 1. Self-contained TaskFlow Dag (zero repo setup)

```python
from airflow.sdk import task
from painbox.matchers import skipped, succeeded


def test_branch_routing(dag_maker):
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

        route(250) >> [fast_track(), standard()] >> dispatch()

    result = dag_maker.run()

    assert result == {
        "route": succeeded(),
        "fast_track": succeeded("priority"),
        "standard": skipped(),
        "dispatch": succeeded("priority"),
    }
    assert result.order == ["route", "fast_track", "dispatch"]
```

### 2. Run a real Dag from `dags/`

```python
from painbox.matchers import succeeded


def test_orders_dag_from_repo(dag_bag, run_dag):
    assert not dag_bag.import_errors
    dag = dag_bag.get_dag("orders")
    assert dag is not None

    result = run_dag(dag)

    assert result.success
    assert result == {
        "extract": succeeded([12, 18, 25]),
        "total": succeeded(55),
    }
    assert result.order == ["extract", "total"]
```

```console
pytest --dag-folder=dags
```

Walk through DB-free rendering (`render_task`, `run_task`) and zero-boilerplate smoke checks (`--airflow-smoke`) in the [Quickstart](https://nredd.github.io/pytest-airflow-in-a-box/quickstart/).

## What ships

### The six-rung fidelity ladder

Pick the lowest rung that exercises the Airflow behavior under test:

| Rung | Job | Fixture / helper | DB / API cost |
| --- | --- | --- | --- |
| 1 | Template rendering and hand-driven context | `render_task`, `task_context` | None (Airflow 3) |
| 2 | Single operator execution in-process | `run_task` | None (Airflow 3) |
| 3 | Async triggers and deferrable handoffs | `run_trigger`; `run_triggerer=True` | None (trigger) / Metadata DB (handoff) |
| 4 | Single persisted `TaskInstance` and retries | `dag_maker.run_ti` | Metadata DB |
| 5 | Whole `DagRun` and asset/dataset schedules | `dag_maker.run`, `run_dag`, `evaluate_asset_schedules` | Metadata DB |
| 6 | Whole `DagRun` via a real `BaseExecutor` | `run_dag(dag, executor=...)` | Metadata DB + live Execution API (Airflow 3) |

### Corpus, environment, component, and API tools

- **Smoke checks and Dag policies**: `--airflow-smoke`, `dag_corpus`, and `dag_bag` (shared corpus; optional DB).
- **Environment seeding, logs, and REST API**: `airflow_variables`, `airflow_connections`, `airflow_configure`, `cap_structlog`, and `api_client` / `api_server_url`.
- **Custom components and migration**: `check_component`, `airflow_components`, `@pytest.mark.airflow_isolated`, `--airflow-migration-strict`, `--airflow-record`, and `--airflow-baseline`.

Full walkthrough: [Testing tasks and Dags](https://nredd.github.io/pytest-airflow-in-a-box/guide/fidelity-ladder/).

## GitHub Actions

Use `nredd/pytest-airflow-in-a-box/action@v0` to provision a constraints-pinned Airflow environment and collect JUnit XML and debug log reports:

```yaml
name: Airflow tests

on: [pull_request]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - id: airflow
        uses: nredd/pytest-airflow-in-a-box/action@v0
        with:
          airflow-version: "3.4.1"
          python-version: "3.12"
          report-dir: ${{ github.workspace }}/reports
      - run: ${{ steps.airflow.outputs.python-path }} -m pytest -v
```

See [CI and GitHub Action](https://nredd.github.io/pytest-airflow-in-a-box/guide/ci/) for version matrices, `extra: airflow2`, artifact uploads, and generic Linux/macOS CI recipes.

## Requirements

- **Python**: `3.11`--`3.14`, `pytest>=8`
- **Apache Airflow**: [16 certified Airflow 3.1--3.4 releases, plus runtime-probed support for other `3.x >= 3.1.0` releases](https://nredd.github.io/pytest-airflow-in-a-box/reference/compatibility/#certification-tiers-and-compatibility-checks), or the 5 certified `2.7`--`2.11` migration-bridge releases (`2.7.3`, `2.8.4`, `2.9.3`, `2.10.5`, `2.11.2`)
- **Platform**: POSIX (Linux, macOS, WSL2). Native Windows is unsupported.

After installing, run `pytest --airflow-doctor` to inspect your environment, detected capabilities, and storage configuration.

## Documentation

Browse the [documentation site](https://nredd.github.io/pytest-airflow-in-a-box/):

- [Quickstart](https://nredd.github.io/pytest-airflow-in-a-box/quickstart/) -- first passing tests in three steps
- [Testing tasks and Dags](https://nredd.github.io/pytest-airflow-in-a-box/guide/fidelity-ladder/) -- all six rungs from `render_task` to `BaseExecutor`
- [Smoke checks and Dag policies](https://nredd.github.io/pytest-airflow-in-a-box/guide/smoke-and-corpus/) -- `--airflow-smoke`, `dag_corpus`, and coverage
- [Environment, state, API, and xdist](https://nredd.github.io/pytest-airflow-in-a-box/guide/environments/) -- isolated `AIRFLOW_HOME`, seeding, Postgres, `cap_structlog`, REST API, and parallel runs
- [Custom components and plugins](https://nredd.github.io/pytest-airflow-in-a-box/guide/custom-components/) -- `check_component`, `airflow_components`, timetables, and `airflow_isolated`
- [CI and GitHub Action](https://nredd.github.io/pytest-airflow-in-a-box/guide/ci/) -- composite Action inputs/outputs and generic CI recipes
- [Airflow 2 to 3 migration](https://nredd.github.io/pytest-airflow-in-a-box/guide/migration/) -- `--airflow-migration-strict`, `--airflow-record`, and `--airflow-baseline`
- Reference: [Installation and compatibility](https://nredd.github.io/pytest-airflow-in-a-box/reference/compatibility/) | [Fixtures](https://nredd.github.io/pytest-airflow-in-a-box/reference/fixtures/) | [CLI and INI options](https://nredd.github.io/pytest-airflow-in-a-box/reference/cli-and-ini/) | [Markers](https://nredd.github.io/pytest-airflow-in-a-box/reference/markers/) | [Python API and matchers](https://nredd.github.io/pytest-airflow-in-a-box/reference/python-api/) | [Doctor and troubleshooting](https://nredd.github.io/pytest-airflow-in-a-box/reference/diagnostics/)

Contributing, local gates, and repository internals: [`CONTRIBUTING.md`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/.github/CONTRIBUTING.md).

## License

Apache License 2.0. See [`LICENSE`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/LICENSE), [`NOTICE`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/NOTICE), and [`PROVENANCE.md`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/docs/PROVENANCE.md).
