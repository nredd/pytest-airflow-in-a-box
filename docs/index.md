# painbox

`painbox` is a `pytest` plugin for testing real Apache Airflow tasks, Dags, custom components, and REST API callers without Docker Compose, Breeze, or fragile hand-rolled `conftest.py` boilerplate. Every test runs against isolated local storage and real Airflow semantics -- from DB-free template rendering and single-operator runs up to full `DagRun` execution, deferrable triggers, `BaseExecutor` dispatch, and repo-wide smoke checks.

## When you need `painbox` (and when you don't)

Reach for `painbox` when your tests depend on real Airflow behavior:

- Custom operators, sensors, hooks, triggers, or timetables.
- TaskFlow branching, trigger-rule skip and `upstream_failed` propagation, or dynamic task mapping.
- Retry transitions, deferral and `execute_complete` handoffs, or cross-Dag `Asset`/`Dataset` scheduling.
- Custom Airflow plugins, `airflow_local_settings` policies, or `BaseExecutor` subclasses.
- Clients talking to Airflow's REST API, or verifying a Dag repo across an Airflow 2 -> 3 migration.

Skip `painbox` if your Dags are pure wiring of stock operators against external systems: a `DagBag` import check plus plain unit tests of your Python callables (or Airflow's own `dag.test()`) is usually enough.

## How `painbox` works

- **Lazy Airflow import and lazy DB init**: `painbox.plugin` stays import-light. Non-Airflow tests, `--collect-only`, and Airflow 3 DB-free fixtures (`render_task`, `task_context`, `run_task`, `run_trigger`) never initialize the metadata database; non-Airflow sessions do not import Airflow at all.
- **Disposable `AIRFLOW_HOME` on fast local storage**: Before consumer `conftest.py` files load, `painbox` creates an isolated run root on verified local storage (preferring `--airflow-home` / `airflow_home`, then `--basetemp` / `TMPDIR`, then Linux `/dev/shm` tmpfs, then system temp; rejecting network filesystems by default) and removes it after clean runs.
- **Deterministic configuration and fast SQLite (or Postgres)**: Each run writes deterministic `airflow.cfg` settings and per-run encryption/auth secrets, configures a tuned SQLite metadata database out of the box, and supports `--airflow-db-backend=postgres` to provision a disposable Postgres container via Testcontainers instead. See [Environment, state, API, and xdist](guide/environments.md) for the storage ladder, retention policy, and database configuration.
- **`pytest-xdist` isolation**: Local xdist workers inherit the controller's bootstrap state automatically, get worker-salted deterministic `dag_id`s and per-Dag bundle names from `dag_maker`, share a cross-worker `DagCorpus` cache, and co-locate `dag_corpus` / `dag_bag` consumers with the bundled smoke catalog under `--dist loadgroup`.

## What ships

### The six-rung fidelity ladder

Pick the lowest rung that exercises the Airflow behavior under test:

| Rung | Job | Tool / fixture | DB / API cost | Guide / Reference |
| --- | --- | --- | --- | --- |
| 1 | Template rendering and hand-driven context | `render_task`, `task_context` | None (Airflow 3) | [Testing tasks and Dags](guide/fidelity-ladder.md) / [Fixtures](reference/fixtures.md) |
| 2 | Single operator execution in-process | `run_task` | None (Airflow 3) | [Testing tasks and Dags](guide/fidelity-ladder.md) / [Fixtures](reference/fixtures.md) |
| 3 | Async triggers and deferrable operators | `run_trigger`; `run_triggerer=True` | None (trigger) / Metadata DB (handoff) | [Testing tasks and Dags](guide/fidelity-ladder.md) / [Python API and matchers](reference/python-api.md) |
| 4 | Single persisted `TaskInstance` and retries | `dag_maker.run_ti` | Metadata DB | [Testing tasks and Dags](guide/fidelity-ladder.md) / [Fixtures](reference/fixtures.md) |
| 5 | Whole `DagRun` and asset/dataset schedules | `dag_maker.run`, `run_dag`, `evaluate_asset_schedules` | Metadata DB | [Testing tasks and Dags](guide/fidelity-ladder.md) / [Python API and matchers](reference/python-api.md) |
| 6 | Whole `DagRun` via a real `BaseExecutor` | `run_dag(dag, executor=...)` | Metadata DB + live Execution API (Airflow 3) | [Testing tasks and Dags](guide/fidelity-ladder.md) / [Custom components and plugins](guide/custom-components.md) |

### Corpus, environment, component, and API tools

| Area | Tool / fixture | Guide / Reference |
| --- | --- | --- |
| Repo-wide smoke checks and Dag policies | `--airflow-smoke`, `dag_corpus`, `dag_bag` | [Smoke checks and Dag policies](guide/smoke-and-corpus.md) / [CLI and INI options](reference/cli-and-ini.md) |
| Environment seeding, logs, and REST API | `airflow_variables`, `airflow_connections`, `cap_structlog`, `api_client`, `api_server_url` | [Environment, state, API, and xdist](guide/environments.md) / [Fixtures](reference/fixtures.md) |
| Custom components, plugins, and migration | `check_component`, `airflow_components`, `airflow_isolated`, `--airflow-migration-strict`, `--airflow-record`, `--airflow-baseline` | [Custom components and plugins](guide/custom-components.md) / [Airflow 2 to 3 migration](guide/migration.md) |

## Next steps

- Start with the [Quickstart](quickstart.md) to install `painbox` and run your first passing test.
- Learn each rung in [Testing tasks and Dags](guide/fidelity-ladder.md) and repo-wide checks in [Smoke checks and Dag policies](guide/smoke-and-corpus.md).
- Configure storage, Postgres, secrets, and xdist in [Environment, state, API, and xdist](guide/environments.md), test custom plugins and executors in [Custom components and plugins](guide/custom-components.md), wire up GitHub Actions in [CI and GitHub Action](guide/ci.md), or plan a 2 -> 3 upgrade in [Airflow 2 to 3 migration](guide/migration.md).
- Browse the reference contracts: [Installation and compatibility](reference/compatibility.md), [Fixtures](reference/fixtures.md), [CLI and INI options](reference/cli-and-ini.md), [Markers](reference/markers.md), [Python API and matchers](reference/python-api.md), and [Doctor and troubleshooting](reference/diagnostics.md).

---

`painbox` is licensed under the Apache License 2.0. See [LICENSE](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/LICENSE), [NOTICE](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/NOTICE), and [docs/PROVENANCE.md](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/docs/PROVENANCE.md) for third-party attribution.
