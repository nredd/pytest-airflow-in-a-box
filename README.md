<p align="center">
  <img src="https://raw.githubusercontent.com/nredd/pytest-airflow-in-a-box/main/assets/plugin.png" alt="pytest-airflow-in-a-box logo" width="160">
</p>

# pytest-airflow-in-a-box

[![CI](https://github.com/nredd/pytest-airflow-in-a-box/actions/workflows/ci.yml/badge.svg)](https://github.com/nredd/pytest-airflow-in-a-box/actions/workflows/ci.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/nredd/pytest-airflow-in-a-box/badges/coverage.json)](https://github.com/nredd/pytest-airflow-in-a-box/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/pytest-airflow-in-a-box?logo=pypi&logoColor=white&cacheSeconds=300)](https://pypi.org/project/pytest-airflow-in-a-box/)
[![Python versions](https://img.shields.io/pypi/pyversions/pytest-airflow-in-a-box?logo=python&logoColor=white&cacheSeconds=300)](https://pypi.org/project/pytest-airflow-in-a-box/)
[![License](https://img.shields.io/pypi/l/pytest-airflow-in-a-box?cacheSeconds=3600)](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/LICENSE)
[![Docs](https://img.shields.io/badge/docs-mkdocs-blue?logo=materialformkdocs&logoColor=white)](https://nredd.github.io/pytest-airflow-in-a-box/)
[![Airflow](https://img.shields.io/badge/airflow-3.1--3.4%20%7C%202.7--2.11-017CEE?logo=apacheairflow&logoColor=white)](https://nredd.github.io/pytest-airflow-in-a-box/#supported-versions)

<!-- readme-sync:start:pitch -->
Your Dag files import. Your task callables pass. Production still breaks.

> Did you *verify* the `DAG`?

Import and callable tests do not exercise trigger rules, branch skips, rendered templates,
connection resolution, or operator serialization. `pytest-airflow-in-a-box` tests those seams
in `pytest`, before deployment -- no scheduler, webserver, or live Airflow environment required.
<!-- readme-sync:end:pitch -->

For teams that own Airflow behavior: Dags in a repository, custom operators, hooks, sensors,
connection types, live REST API integrations, or an Airflow 2-to-3 migration. If your repo is
100% stock operators, `dag.test()` plus a `DagBag` import test is enough; the full list is on the
[documentation site](https://nredd.github.io/pytest-airflow-in-a-box/).

Already have a `DagBag` import test and a pile of `task.function(...)` calls? Here is
[exactly where they stop](https://nredd.github.io/pytest-airflow-in-a-box/guide/testing-scope/#the-failures-worth-catching),
and [why not `dag.test()`, `DebugExecutor`, or your own `conftest.py`](https://nredd.github.io/pytest-airflow-in-a-box/guide/testing-scope/#why-not-dagtest).

## Quickstart

```python
def test_my_dag(dag_bag, run_dag):
    dag = dag_bag.dags["my_dag_id"]

    result = run_dag(dag)

    assert result.success
    assert result.xcoms["load"] == 42
    assert result.order == ["extract", "load"]
```

```console
pytest --dag-folder=dags
```

`run_dag` proves your *real file*, under its real `dag_id`, actually finishes in the states
you expect. `dag_bag` parses the folder once per worker process, `result.xcoms` captures task
return values, and `result.order` records execution order rather than graph topology. In-test
Dags (`dag_maker`), single operators without a database (`run_task`), and matchers are in the
[Quickstart](https://nredd.github.io/pytest-airflow-in-a-box/quickstart/).

## Installation

```console
uv add --dev "pytest-airflow-in-a-box[airflow3]"
```

The plugin does not depend on Airflow directly: the Airflow 2.x monolith (`apache-airflow`) and
the 3.x core (`apache-airflow-core`) both install the `airflow` package, so a hard plugin pin
would corrupt whichever family you did not choose. The `airflow3` extra pins
`apache-airflow>=3.1,<4`, matching the dependency restriction in `pyproject.toml`. Projects that already pin Airflow themselves -- for example through
Airflow's published constraints files -- install the plugin bare. Every extra and common
combination is listed under
[Dependencies and extras](https://nredd.github.io/pytest-airflow-in-a-box/reference/dependencies/).

## GitHub Action

`nredd/pytest-airflow-in-a-box/action@v0` provisions a constraints-pinned Airflow environment;
your workflow still runs pytest.

<!-- readme-sync:start:action-example -->
```yaml
name: Airflow tests

on: [pull_request]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - uses: nredd/pytest-airflow-in-a-box/action@v0
        id: airflow-env
        with:
          airflow-version: "3.3.1"
          python-version: "3.13"
      - run: ${{ steps.airflow-env.outputs.python-path }} -m pytest
```
<!-- readme-sync:end:action-example -->

The action does not run tests, cache packages, upload artifacts, or start Docker. See
[GitHub Actions and reports](https://nredd.github.io/pytest-airflow-in-a-box/guide/ci/github-action/)
for every input and output, report uploads, version matrices, and pinning.

## Requirements

- CPython 3.11 through 3.14, pytest 8 or newer
- Apache Airflow 3.1 or newer, below 4; or a certified Airflow 2 release from 2.7 through 2.11
- Linux or macOS. Airflow has no native Windows support -- use WSL2

Which Airflow and Python combinations are actually exercised in CI, and what the 2.x tier does
and does not cover, are stated once in
[Compatibility and certification](https://nredd.github.io/pytest-airflow-in-a-box/internals/compat-layer/#supported-and-certified).
After installing, `pytest --airflow-doctor` tells you whether your own pin works.

## What ships

Typed fixtures, grouped by the job:

| Job | Reach for |
| --- | --- |
| Run one operator with no database | `run_task`, `render_task`, `task_context` (3.x only) |
| Run a real `DagRun` and assert on it | `dag_maker`, `run_dag`, `dag_bag` |
| Give the run its environment | `airflow_home`, `airflow_configure`, `airflow_variables`, `airflow_connections` |
| Register a custom component for one test | `airflow_components` (3.x only) |
| Assert on what a task logged | `cap_structlog` (3.x only) |
| Check every Dag at once | `dag_corpus` |
| Talk to a live Airflow API | `api_client`, `api_server_url` (3.x only) |

Every fixture, its return type, and its scope:
[Fixtures](https://nredd.github.io/pytest-airflow-in-a-box/reference/fixtures/). Markers are
listed in [Markers](https://nredd.github.io/pytest-airflow-in-a-box/reference/markers/).

Also in the box: corpus smoke checks (`--airflow-smoke`), a disposable metadata database, an
isolated `AIRFLOW_HOME`, report artifacts that survive `-n auto`, a
[GitHub Action](https://nredd.github.io/pytest-airflow-in-a-box/guide/ci/github-action/), and
Airflow 2-to-3 migration recording and comparison tools.

## Documentation

The [documentation site](https://nredd.github.io/pytest-airflow-in-a-box/) follows the reader,
one deep link per stage:

- [Whose fail is it anyway?](https://nredd.github.io/pytest-airflow-in-a-box/guide/testing-scope/) -- what earns a test
- [The fidelity ladder](https://nredd.github.io/pytest-airflow-in-a-box/guide/ladder/) -- which rung to stand on, and what each one costs
- [Smoke Tests](https://nredd.github.io/pytest-airflow-in-a-box/guide/smoke-tests/) -- properties of the whole corpus
- [Checking components](https://nredd.github.io/pytest-airflow-in-a-box/guide/custom-components/) -- validate Airflow extension points before registration
- [Airflow 2->3 Migration](https://nredd.github.io/pytest-airflow-in-a-box/guide/migration/) -- arrive migrating, leave with a suite
- [Under the hood](https://nredd.github.io/pytest-airflow-in-a-box/internals/compat-layer/) -- what `_compat/` absorbs, and why

Contributing, the local gate, and running CI with `act`:
[`CONTRIBUTING.md`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/.github/CONTRIBUTING.md) and
[Developing this plugin](https://nredd.github.io/pytest-airflow-in-a-box/development/).

## License

Apache License 2.0. See [`LICENSE`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/LICENSE),
[`NOTICE`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/NOTICE), and [`PROVENANCE.md`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/docs/PROVENANCE.md).
