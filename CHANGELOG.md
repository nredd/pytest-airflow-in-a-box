# Changelog

All notable changes to this project will be documented in this file. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

<!-- towncrier release notes start -->

## [0.15.0] - 2027-01-02

### Added

- Expose `painbox.dag.get_dag_serializer` across supported Airflow releases.
  ([#442](https://github.com/nredd/pytest-airflow-in-a-box/issues/442)).

### Fixed

- Count smoke catalog items in pytest's collection summary, so deselecting them no longer reports a negative selected count. They now pass through pytest's normal collector and item collection hooks; node IDs are unchanged.
  ([#443](https://github.com/nredd/pytest-airflow-in-a-box/issues/443)).
- Skip Dag serialization in `--airflow-smoke` when smoke checks are selected, none of them reads serialized Dags and no selected test declares `dag_corpus`, for example with `test_dag_serialization_roundtrip` and `test_schedule_sanity` both in `airflow_smoke_disable`. In such a run `request.getfixturevalue("dag_corpus")` and `get_dag_corpus` raise a `pytest.UsageError`; declare `dag_corpus` as a test argument instead.
  ([#444](https://github.com/nredd/pytest-airflow-in-a-box/issues/444)).

## [0.14.0] - 2026-12-24

### Added

- Certify Apache Airflow 3.3.2, 3.4.0 and 3.4.1 (#389, #351). On 3.4, database cleanup, mapped expansion and retry attempt numbers follow the new per-attempt storage.
  ([#397](https://github.com/nredd/pytest-airflow-in-a-box/issues/397)).

### Changed

- Promote XCom return-value and task-order assertions in the README Quickstart.
  ([#342](https://github.com/nredd/pytest-airflow-in-a-box/issues/342)).
- Upgrade development tools, GitHub Actions and locked transitive dependencies while preserving the certified Airflow versions and runtime dependency ranges.
  ([#349](https://github.com/nredd/pytest-airflow-in-a-box/issues/349)).
- Warn in `--airflow-doctor` when testmon is requested about non-function-scoped fixture dependency attribution, and document why `dag_bag`/`dag_corpus` consumers must stay out of per-test selection runs.
  ([#371](https://github.com/nredd/pytest-airflow-in-a-box/issues/371)).
- Bump `ruff` to 0.17.8, `ty` to 1.5.0, `uv`/`uv-build` to 0.14.0, `pytest-xdist` to 3.9.0 and `prek` to 0.6.1. The GitHub Action's `uv-version` input now defaults to `0.14.0`.
  ([#401](https://github.com/nredd/pytest-airflow-in-a-box/issues/401)).
- Update the development lock to Airflow 3.4.1, dnspython 2.9.2 and sqlparse 0.6.1. The lock is not distributed to end users; users can still install affected Airflow versions through the package's supported dependency ranges, including the `airflow2` extra. The lock retains Airflow 2.11.2 and advisory-matching FAB provider, Flask and Flask-AppBuilder versions for that extra.
  ([#408](https://github.com/nredd/pytest-airflow-in-a-box/issues/408)).
- Skip metadata database initialization during collection-only runs and defer SQLAlchemy imports until needed.
  ([#409](https://github.com/nredd/pytest-airflow-in-a-box/issues/409)).
- Consolidate the GitHub workflows into `ci.yml`, `release.yml` and `canary.yml`.
  ([#423](https://github.com/nredd/pytest-airflow-in-a-box/issues/423)).
- Move `PROVENANCE.md` to `docs/`, move the contributing and security policies to `.github/`, drop the code of conduct, and document the Airflow 3.4.1 + SQLAlchemy 2.1 `MissingGreenlet` exit traceback.
  ([#424](https://github.com/nredd/pytest-airflow-in-a-box/issues/424)).
- Make `painbox` (`src/painbox/`) the sole Python package, `pytest11` entry point, CLI option group, and internal namespace shipped by the `pytest-airflow-in-a-box` distribution, removing `pytest_airflow_in_a_box`.
  ([#431](https://github.com/nredd/pytest-airflow-in-a-box/issues/431)).
- Prepare releases on pull-request branches and publish via tag and GitHub Release without a personal access token.
  ([#436](https://github.com/nredd/pytest-airflow-in-a-box/issues/436)).

### Removed

- Remove the `airflow_serialization_sample_size` and `airflow_serialization_sample_seed` ini options; every Dag is now checked. Setting either is a usage error for one release.
  ([#406](https://github.com/nredd/pytest-airflow-in-a-box/issues/406)).
- Drop support for Python 3.10; Python 3.11 or newer is now required.
  ([#414](https://github.com/nredd/pytest-airflow-in-a-box/issues/414)).
- Removed the per-file Dag collector: `--collect-dag-folder`, `airflow_collect_dags_folder`, `PYTEST_DAG_CASES`, and the `collection` module. A leftover `airflow_collect_dags_folder` is a usage error for one release. Migrate to `--airflow-smoke --dag-folder=PATH`; validate pinned params in an ordinary parametrized test over the `dag_bag` fixture.
  Removed the plugin's pytest default overrides (`--tb=short`, `-ra`, `--durations=20`, `tmp_path_retention_policy = failed`, errors on `PytestCollectionWarning`/`PytestUnraisableExceptionWarning`). To keep them, set `addopts`, `tmp_path_retention_policy` and `filterwarnings` in your own pytest config. The Flask/Starlette ignores moved into `airflow_default_filterwarnings`; redefining that option now replaces them too.
  Removed the `environment` marker and `airflow_environments`. A leftover marker errors the test and a leftover ini key is a usage error. Migrate to `@pytest.mark.skipif(not Path("/path/to/sentinel").exists(), reason="...")`.
  Removed `--airflow-report-dir` and `airflow_report_dir`. Use pytest's `--junit-xml=DIR/pytest.xml --log-file=DIR/pytest.log --log-file-level=DEBUG`; a leftover ini key only warns and writes nothing. The action's `report-dir` input now appends those flags, which override `log_file`/`log_file_level` ini settings. `report-dir` requires pytest's `logging` and `junitxml` plugins; do not disable them with `-p no:`.
  Re-record `--airflow-record` baselines: older artifacts lack the per-file `<dag file>::smoke::dag-import` IDs, so a newly broken Dag file shows as `new` instead of a regression.
  ([#415](https://github.com/nredd/pytest-airflow-in-a-box/issues/415)).
- Removed `test_dag_serialization_snapshot`, `airflow_dag_snapshot_dir` and `--airflow-smoke-update`. Compare `dag_corpus` serialization in your own test instead. Leftover settings are a usage error for one release. Generate or refresh the snapshots explicitly with `UPDATE_SNAPSHOTS=1 pytest`, then commit them; a missing snapshot fails. Recipe:

  ```python
  import json
  import os
  from pathlib import Path

  RUN_DEPENDENT = {"_processor_dags_folder", "fileloc", "relative_fileloc"}


  def test_dag_serialization_snapshot(dag_corpus):
      for dag_id, dag in dag_corpus.dags.items():
          assert dag.serialization_error is None, dag.serialization_error
          current = {k: v for k, v in dag.serialized.items() if k not in RUN_DEPENDENT}
          text = json.dumps(current, indent=2, sort_keys=True) + "\n"
          snapshot = Path(__file__).parent / "snapshots" / f"{dag_id}.json"
          if os.environ.get("UPDATE_SNAPSHOTS"):
              snapshot.parent.mkdir(exist_ok=True)
              snapshot.write_text(text)
          assert snapshot.exists(), f"missing {snapshot}, run with UPDATE_SNAPSHOTS=1"
          assert snapshot.read_text() == text
  ```

  Removed `test_dag_id_pattern`, `test_required_dag_tags`, `test_forbid_default_owner` and `test_no_unbounded_expand`, their ini keys, and `CorpusTask.is_mapped`, `mapped_over_runtime_data` and `max_active_tis_per_dag` (`DAG_CORPUS_VERSION` is 3). Own the policy instead. The mapped-task test is stricter than the removed check: it requires a cap on literal expansions too.

  ```python
  import re


  def test_dag_policies(dag_corpus):
      for dag_id, dag in dag_corpus.dags.items():
          assert re.search(r"^[a-z0-9_]+$", dag_id), dag_id
          assert {"team-a"} <= dag.tags, dag_id
          for task in dag.tasks:
              assert task.owner != "airflow", f"{dag_id}.{task.task_id}"


  def test_mapped_tasks_are_capped(dag_bag):
      for dag_id, dag in dag_bag.dags.items():
          for task in dag.tasks:
              if getattr(task, "partial_kwargs", None) is not None:  # only mapped tasks
                  cap = task.partial_kwargs.get("max_active_tis_per_dag")
                  assert cap is not None, f"{dag_id}.{task.task_id}"
  ```

  Removed `test_no_runtime_varying_dag_args` and `airflow_forbid_runtime_varying_dag_args`. Airflow 3.2+ ships the same checker:

  ```python
  from pathlib import Path

  import pytest


  def test_no_runtime_varying_dag_args():
      checker = pytest.importorskip("airflow.utils.dag_version_inflation_checker")
      for path in (Path(__file__).parent.parent / "dags").rglob("*.py"):
          result = checker.check_dag_file_stability(path)
          assert not result.warnings, f"{path}: {result.format_warnings()}"
  ```

  Removed Dag bag fan-out: `--airflow-dag-bag-fanout`, `airflow_dag_bag_fanout` and its `_workers`, `_min_files` and `_timeout` options, plus `_compat.build_partial_dag_bag` and `list_dag_file_paths`. No replacement, delete the settings. The corpus is now always one parse per run, shared across xdist workers with `-n auto --dist loadgroup`.
  ([#416](https://github.com/nredd/pytest-airflow-in-a-box/issues/416)).
- Remove the `airflow-migration-diff` provisioning command. Record and compare outcomes in two independently provisioned Airflow environments instead.
  ([#417](https://github.com/nredd/pytest-airflow-in-a-box/issues/417)).
- Remove `conf_vars`; use `airflow_config` instead. Remove `TestContextFilter` and its automatic test-name and worker-ID log fields; pytest logging handler restoration remains supported.
  ([#418](https://github.com/nredd/pytest-airflow-in-a-box/issues/418)).
- Remove the `create_dummy_dag` fixture and the `CreateDummyDag` protocol; use `dag_maker` instead.
  ([#419](https://github.com/nredd/pytest-airflow-in-a-box/issues/419)).
- Remove provider package validation from `check_component`; use `airflow_isolated` with `ProvidersManager` to test real provider discovery instead.
  ([#420](https://github.com/nredd/pytest-airflow-in-a-box/issues/420)).
- Remove the `airflow_executor`, `airflow_xcom_backend`, `airflow_secrets_backend`, and `airflow_secrets_backend_kwargs` ini options; declare `core.executor`, `core.xcom_backend`, `secrets.backend`, and `secrets.backend_kwargs` in `airflow_config`, which no longer rejects the last three. Setting a removed option is a usage error for one release, and `--airflow-doctor` redacts `secrets.backend_kwargs`. An `airflow_isolated(environment=...)` name that is also declared in `airflow_config` is now a usage error. Before:

  ```ini
  [pytest]
  airflow_executor = LocalExecutor
  airflow_xcom_backend = airflow.sdk.bases.xcom.BaseXCom
  airflow_secrets_backend = airflow.secrets.local_filesystem.LocalFilesystemBackend
  airflow_secrets_backend_kwargs = {"variables_file_path": "variables.json"}
  ```

  After:

  ```ini
  [pytest]
  airflow_config =
      core.executor = LocalExecutor
      core.xcom_backend = airflow.sdk.bases.xcom.BaseXCom
      secrets.backend = airflow.secrets.local_filesystem.LocalFilesystemBackend
      secrets.backend_kwargs = {"variables_file_path": "variables.json"}
  ```
  ([#421](https://github.com/nredd/pytest-airflow-in-a-box/issues/421)).

### Fixed

- The release publish job's CI-green check now waits for CI to complete, instead of failing outright if CI has not finished yet.
  ([#340](https://github.com/nredd/pytest-airflow-in-a-box/issues/340)).
- Start Airflow 3 task-visible attempt counters at one when `dag_maker.run()` or `run_ti()` begins execution. Preserve attempt history on retries and keep deferral/resumption on the same attempt without changing unexecuted DagRuns or requiring manual counter updates.
  ([#353](https://github.com/nredd/pytest-airflow-in-a-box/issues/353)).
- Propagate trigger-rule skips and upstream failures before dispatch in whole-DagRun execution, so runnable downstream tasks settle in one call without counting blocked tasks as executed.
  ([#359](https://github.com/nredd/pytest-airflow-in-a-box/issues/359)).
- Anchor smoke catalog node IDs and report locations to the installed Python source file so `pytest-testmon` can fingerprint them without crashing on the project directory. Use the full collected node ID for `--deselect`, or disable checks with `airflow_smoke_disable`.
  ([#369](https://github.com/nredd/pytest-airflow-in-a-box/issues/369)).
- Restore the caller's working directory and environment after each in-process task run, including failures and callbacks, and when leaving `task_context` or `render_task`. Task mutations no longer leak into downstream tasks or later tests.
  ([#372](https://github.com/nredd/pytest-airflow-in-a-box/issues/372)).
- Tie each API server to its owning pytest worker with Linux parent-death protection, and terminate its isolated process group on teardown so server descendants do not outlive the session.
  ([#376](https://github.com/nredd/pytest-airflow-in-a-box/issues/376)).
- Support pytest 9.2: preserve xdist loadgroup scheduling with structured node IDs, retain actionable migration-strict ini errors, and isolate nested plugin tests from unrelated AnyIO deprecations.
  ([#384](https://github.com/nredd/pytest-airflow-in-a-box/issues/384)).
- Isolate Airflow's secrets cache between in-process task fixture calls, and correct `create_task_instance` default documentation.
  ([#402](https://github.com/nredd/pytest-airflow-in-a-box/issues/402)).
- Fix release and changelog gates, action report verification, and report paths containing apostrophes.
  ([#404](https://github.com/nredd/pytest-airflow-in-a-box/issues/404)).
- Always serialize the shared Dag corpus, including dynamically requested fixtures. Scope the import-timeout override to corpus and smoke-enabled `dag_bag` parsing, and reject non-finite `airflow_dag_parse_timeout` values.
  ([#406](https://github.com/nredd/pytest-airflow-in-a-box/issues/406)).
- Bound the events `evaluate_asset_schedules` attaches to a consumer DagRun at its previous asset/dataset-triggered run, matching the Airflow scheduler, so a repeated evaluation normally consumes only newer events. Equal timestamps (for example under a frozen clock) resolve as the scheduler resolves them.
  ([#410](https://github.com/nredd/pytest-airflow-in-a-box/issues/410)).
- Avoid raising an import error when the Airflow listener marker is unavailable during component checks.
  ([#411](https://github.com/nredd/pytest-airflow-in-a-box/issues/411)).
- `--airflow-baseline` reports a newly broken Dag file as a regression even when another file was already broken: recording runs add one `<dag file>::smoke::dag-import` item per Dag file.
  ([#415](https://github.com/nredd/pytest-airflow-in-a-box/issues/415)).
- Record and compare smoke catalog checks as `smoke::<check>` in migration artifacts, so a baseline recorded in one environment matches another, including artifacts from 0.13.1. Collected node IDs are unchanged. An `@` in the virtualenv path no longer collapses recorded outcomes, and the Dag folder is walked for item timeouts once per session.
  ([#425](https://github.com/nredd/pytest-airflow-in-a-box/issues/425)).
- Stop the Postgres backend from reporting a healthy Docker daemon as unavailable when Docker CLI plugins are slow to start.
  ([#427](https://github.com/nredd/pytest-airflow-in-a-box/issues/427)).

## [0.13.1] - 2026-08-31

### Fixed

- Keep the README, PyPI project description, documentation pitch, and GitHub Action example synchronized.
  ([#337](https://github.com/nredd/pytest-airflow-in-a-box/issues/337)).
- `cut-release.yml`'s wait for CI to go green no longer times out before the compat matrix finishes on a busy runner queue.

## [0.13.0] - 2026-08-28

### Changed

- Default `airflow_forbid_catchup` and `airflow_forbid_unbounded_expand` to `false`. Both are
  now opt-in, like the bundled catalog's other policy checks, instead of binding every consumer
  to a stance on `catchup`/`expand()` conventions their team may not share.
- Restore the original manifesto wording on the `why/` docs page, drop the internal
  `vision.md` design doc now that the restructure it planned has shipped, and fix
  genuinely broken or obtuse sentences across the docs site.
- Restructure the docs navigation into browser-height form: merge the `DagBag` gap, why-not,
  compatibility, corpus, and environment pages into their canonical homes; add
  `guide/migration.md`, `reference/ini-options.md`, `reference/dependencies.md`,
  `reference/migration.md`, `reference/smoke.md`, and `internals/test-environments.md`; and run
  per-page editorial passes for scope, duplication, and voice.

### Removed

- Remove the `test_no_duplicate_dag_ids` and `test_dag_parse_budget` bundled `--airflow-smoke`
  checks. Both duplicated data `test_dag_bag_integrity` already reports -- a duplicate `dag_id`
  collision already surfaces as an ordinary import error, and the parse-budget threshold
  re-walked the same per-file parse durations as the existing slowpoke-ratio warning.

### Fixed

- Stop per-Dag and per-seed cleanup deleting another xdist worker's rows. `dag_run.id`,
  `variable.id`, and `connection.id` are plain `Integer` primary keys with no
  `sqlite_autoincrement`, so SQLite reuses the value once the highest row is deleted, and
  every worker shares one metadata database -- an id a fixture owned could name a stranger's
  live row by teardown. Cleanup now re-checks `dag_id` on every `DagRun` it deletes and
  matches seeded rows on their natural key as well as their id.
  ([#325](https://github.com/nredd/pytest-airflow-in-a-box/issues/325)).
- Give the bundled smoke catalog a plugin-owned fallback `xdist_group` under `--dist loadgroup` when no `dag_corpus`/`dag_bag` consumer is available to anchor it, so a smoke-only run no longer retains one full serialized DagCorpus per worker. A smoke-only `-n auto --dist loadgroup` run now executes the whole catalog on a single worker instead of spreading it in parallel, trading some wall-clock time for the bounded memory.
  ([#327](https://github.com/nredd/pytest-airflow-in-a-box/issues/327)).
- Shorten the `action.yml` `description` below GitHub Marketplace's 125-character listing
  limit, which was silently blocking the "Publish this Action" eligibility check.

### Security

- Document in `SECURITY.md` that Dependabot alerts against the `airflow2` extra's
  EOL `apache-airflow==2.11.2` resolution (and its unpatchable `flask`/`flask-appbuilder`/
  `apache-airflow-providers-fab` pins) are dismissed as tolerable risk, since this plugin
  only runs Airflow's webserver as an ephemeral local test harness.

## [0.12.0] - 2026-08-26

### Added

- Guard the Markdown mirrors of plugin surface with `tests/test_docs_sync.py`: exported fixtures against `docs/reference/fixtures.md`, registered markers against `docs/reference/markers.md`, and `README.md`'s Quickstart against `docs/quickstart.md`.
  ([#284](https://github.com/nredd/pytest-airflow-in-a-box/issues/284)).

### Changed

- Restructure the docs site from a flat 22-page `Guide` into 11 job-named sections following the reader story: why test, how to test, what to test, what ships, how deep it goes. Adds `guide/ladder.md`, `why/`, `internals/`, and `guide/migration/`; merges `reference/defaults.md` into `guide/configuration.md`.
  ([#284](https://github.com/nredd/pytest-airflow-in-a-box/issues/284)).
- Trim `README.md` from ~400 lines to ~105: drop the fixtures and markers mirror tables, the GitHub Action reference, and the full compatibility matrix in favour of one deep link per reader stage. Removes the false claim that CI exercises every listed Airflow/Python combination.
  ([#296](https://github.com/nredd/pytest-airflow-in-a-box/issues/296)).

### Fixed

- Re-export `StructlogCapture` from `pytest_airflow_in_a_box.types`, so `cap_structlog`'s return type is a public typed contract like every other fixture's.
  ([#313](https://github.com/nredd/pytest-airflow-in-a-box/issues/313)).

## [0.11.1] - 2026-08-25

### Added

- `dag_maker.timetable` exposes the persisted scheduler Dag's timetable (typed as the structural `SchedulerTimetable` protocol) -- the migration target for upstream's `dag.timetable.infer_manual_data_interval(...)` pattern, which Airflow 3.2+ removed from the yielded authoring Dag's timetable -- and `dag_maker.run_ti` accepts upstream `tests_common`'s `session=` keyword, routed to the task-execution step. The task-execution guide gains a migration table for scheduler-side Dag calls on the yield (`clear`, `partial_subset`, `set_task_instance_state`, direct `create_dagrun`), reaffirmed wontfix as Dag attributes in the amended ADR 0002.
  ([#261](https://github.com/nredd/pytest-airflow-in-a-box/issues/261)).
- `dag_corpus` fixture: the same portable, fan-out-eligible `DagCorpus` the bundled `--airflow-smoke` catalog builds, exposed for repository-defined whole-corpus checks. Under `--dist loadgroup`, every surviving `dag_corpus` consumer joins the bundled catalog's shared xdist group.
  ([#277](https://github.com/nredd/pytest-airflow-in-a-box/issues/277)).
- `dagcorpus.dags_under` filters a `dag_corpus`/`DagCorpus` down to Dags whose file lives under one subdirectory of the configured Dag folder, mirroring `_compat/executor.py::relative_dag_path`'s resolve-then-check-containment approach so relative and absolute `subdir` inputs normalize to the same result.
  ([#279](https://github.com/nredd/pytest-airflow-in-a-box/issues/279)).
- Add the `get-it-merged` agent skill: land parallel PRs as a serialized merge train under strict required status checks, running CI only on the head-of-train and canceling runs that a later rebase would invalidate.
- Name standing agent skills (`tdd`, `codebase-design`, `diagnosing-bugs`, `code-review`, `ship-issue`) in `AGENTS.md`'s Agent skills section, with a delegation rule to name the applicable skill explicitly when spawning a subagent.
- Vendor Matt Pocock's engineering and productivity agent skills (MIT) into `skills/mattpocock/`, alongside this project's own `skills/redd/get-it-merged` and `skills/redd/ship-issue`, with `.claude/skills/` and `.agents/skills/` symlinking into it so every clone of the repo has these skills available without a global install.

### Changed

- `dag_maker` now follows upstream `tests_common`'s deterministic run defaults (ADR 0003): every Dag gets a default `start_date` (explicit kwarg > `default_args` > the test module's `DEFAULT_DATE` > `2016-01-01` UTC, exposed as `dag_maker.start_date`, with an explicit `start_date=None` opting out); a bare `create_dagrun()` gets `run_id="test"` and `logical_date=start_date` instead of a hashed id and `utcnow()`, so upstream-shaped run lookups find it and 2016-vintage `start_date`/`end_date` windows keep their task instances; and an explicit `run_type=` switches to the timetable-generated run id, the `next_dagrun_info`-derived logical date, and automated `data_interval` inference. BREAKING: a second bare `create_dagrun()` on one Dag now collides loudly on `(dag_id, "test")` exactly as upstream does, and two runs sharing the default logical date collide on `(dag_id, logical_date)` -- pass explicit `run_id`s and distinct `logical_date`s for multi-run tests. `run_dag` keeps its derived ids and current-UTC dating.
  ([#259](https://github.com/nredd/pytest-airflow-in-a-box/issues/259)).
- On a serial run, re-registering a `dag_id` the plugin itself persisted earlier in the same process now replaces the leftover metadata instead of raising `ValueError: Dag metadata already exists` -- upstream suites freely re-create short ids (`dag`, `test1`) across and within tests. The error is kept for metadata the process never wrote (foreign rows) and for any collision on a `pytest-xdist` worker, where a leftover is indistinguishable from another worker's live registration -- `pytest.mark.xdist_group` remains the cross-worker mitigation.
  ([#262](https://github.com/nredd/pytest-airflow-in-a-box/issues/262)).

### Fixed

- `dag_maker` fixture teardown now clears `Backfill`/`BackfillDagRun` rows -- and the
  DagRuns Airflow's Backfill machinery created for them -- even when the test created the
  backfills directly instead of through the fixture, instead of raising
  `sqlite3.IntegrityError: FOREIGN KEY constraint failed` on the dag_id-scoped `Backfill`
  delete (follow-up to the fixture-owned-row fix from
  [#240](https://github.com/nredd/pytest-airflow-in-a-box/issues/240); Airflow 3.x only,
  where backfill tables exist).
  ([#258](https://github.com/nredd/pytest-airflow-in-a-box/issues/258)).
- Keep the task instances `create_dagrun` refreshes alive for the fixture's lifetime: the refresh now targets the `dag_run.task_instances` relationship (upstream `tests_common`'s shape) and pins every refreshed instance on the persistence record. Previously the refresh targeted a transient query result the session's weak identity map dropped at the next garbage collection -- and the relationship collection alone still died at the `session.expire_all()` every task execution performs -- so later lookups rehydrated fresh rows with `ti.task = None`.
  ([#259](https://github.com/nredd/pytest-airflow-in-a-box/issues/259)).
- `create_task_instance(execution_date=...)` -- the Airflow 2 spelling 2.x-era upstream suites use -- no longer leaks into the authoring `DAG` constructor as a `TypeError`; it maps onto `logical_date` with a `DeprecationWarning`, exactly as upstream `tests_common` preserves it, and passing both spellings raises `ValueError`.
  ([#261](https://github.com/nredd/pytest-airflow-in-a-box/issues/261)).
- Roll back a borrowed `dag_maker(session=...)` session before teardown cleanup opens its fresh session, releasing any uncommitted write transaction. A test that flushed on the borrowed session without committing used to leave its SQLite connection idle in a write transaction across `dag_maker`'s finalizer, so cleanup's own deletes blocked for the full `busy_timeout` and then failed deterministically with `DagCleanupError` (`database is locked`).
  ([#263](https://github.com/nredd/pytest-airflow-in-a-box/issues/263)).
- `dag_maker` fixture teardown now clears DagRuns Airflow itself created for the
  fixture's Dag outside the fixture -- `dag.test()`'s manual run and the Backfill
  machinery's runs -- so their task instances no longer fail the `dag_version` delete
  with `sqlite3.IntegrityError: FOREIGN KEY constraint failed`
  (issue #266; `task_instance.dag_version_id` is the one `ondelete="RESTRICT"` foreign
  key into `dag_version`; sibling of the backfill-row fix from #258; Airflow 3.x only,
  where Dag versions exist).
  ([#266](https://github.com/nredd/pytest-airflow-in-a-box/issues/266)).
- Scope \`test_cleanup_dag_clears_a_referencing_backfill_dag_run\`'s leftover-row assertions to the test's own \`dag_id\`/run id so concurrent xdist workers' backfill rows no longer flake it ([#275](https://github.com/nredd/pytest-airflow-in-a-box/issues/275)).
  ([#275](https://github.com/nredd/pytest-airflow-in-a-box/issues/275)).

## [0.11.0] - 2026-08-23

### Added

- Add upstream `tests_common` parity fixtures: `create_task_instance` (one call: a `TaskInstance` with its Dag and DagRun rows), `create_dummy_dag` (a persisted single-`EmptyOperator` Dag plus a scheduled DagRun), and `testing_dag_bundle` (the shared `testing` Dag bundle row upstream core tests write against, 3.x only). Same names, parameters, and defaults as upstream, so upstream-style tests call them the same way; the deliberate deviations are documented in the task-execution guide.
  ([#237](https://github.com/nredd/pytest-airflow-in-a-box/issues/237)).
- `dag_maker` now exposes the scheduler-side handles upstream `tests_common` tests rely on: `dag_model` returns the live `DagModel` row (typed as the new `DagModelRow` protocol) and `sync_dagbag_to_db()` re-persists the current authoring Dag after mutation and returns the refreshed `serialized_dag`. The yield stays the authoring Dag by design -- see `docs/adr/0002`.
  ([#238](https://github.com/nredd/pytest-airflow-in-a-box/issues/238)).
- Accept and route upstream `tests_common`'s `dag_maker` harness keywords -- `session`,
  `bundle_name`, and `bundle_version` -- instead of forwarding them to `DAG.__init__`. A
  supplied `session` is used (and never closed) for all of the context's metadata writes and
  returned by `dag_maker.session`; `bundle_name` overrides the derived per-Dag bundle row;
  `bundle_version` is recorded on persisted 3.x metadata and ignored on the 2.x family.
  ([#238](https://github.com/nredd/pytest-airflow-in-a-box/issues/238)).
- Add the `airflow_worker_env_drift` ini option (`error`, the default, or `repair`) for coexisting
  with a pytest plugin or conftest that writes `AIRFLOW__*` at import time. Under `repair`, an xdist
  worker or `airflow_isolated` child that inherits a rewritten environment re-installs this run's
  variables and continues, warning once with the names it repaired, instead of aborting -- which
  made every worker crash and the run execute nothing. The repair puts the process into the state
  its controller was in at the same point in its own lifecycle; it does not stop the foreign write
  from happening again in that process, so isolation past bootstrap stays the consumer's
  responsibility. `--airflow-doctor` reports the configured policy.
  ([#241](https://github.com/nredd/pytest-airflow-in-a-box/issues/241)).
- Warn with `SmokeColocationWarning` when the bundled smoke catalog cannot be put on the same xdist worker as a `dag_bag` consumer, naming the reason and the extra full Dag parse it costs. Covers a run distributing without `--dist loadgroup` (the default `-n auto` case, where `xdist_group` is inert), and a `loadgroup` run in which every consumer is ineligible because each already carries its own `xdist_group` or each is about to be deselected by `-m`. A run with no `dag_bag` consumer at all stays silent, since the catalog then owns the only Dag parse in the run.
  ([#242](https://github.com/nredd/pytest-airflow-in-a-box/issues/242)).
- Fan the smoke catalog's Dag parse out across subprocess workers on large corpora
  (`airflow_dag_bag_fanout`, opt-in). A single walk of the true configured Dag folder
  discovers every file once, so `.airflowignore` resolution stays identical to a serial
  parse; only the expensive import work is distributed. Falls back to the existing
  single-process parse on any fan-out failure, and stays off (serializing every Dag) when
  `airflow_serialization_sample_size` is nonzero. Does not change the `dag_bag` fixture,
  whose public contract is the real Airflow `DagBag` class and cannot cross a process
  boundary.
  ([#243](https://github.com/nredd/pytest-airflow-in-a-box/issues/243)).
- Add a full markers reference table to the README, mirroring the existing Fixtures table.

### Changed

- Rewrite the bundled smoke catalog as data instead of 14 hand-synced `pytest.Item`
  subclasses: `SmokeCheck` + `SMOKE_CATALOG` + a generic `_CatalogItem` replace the per-check
  classes, `SmokeCollector.collect()`'s if-chain, and the hand-maintained
  `_SMOKE_ITEM_NAMES`/`_SMOKE_ITEM_MARK_SETS` tables, which are now derived. Move the smoke
  catalog's `addini`/`addoption` registrations out of `plugin.py` into
  `smoke.register_options()`, matching the `register_options(parser)` idiom already used by
  `_airflow_home`, `record`, and `baseline`. The same 14 checks collect in the same order
  under the same `airflow_smoke_disable`/ini gating; the one observable change is that a
  failing check's terminal output no longer carries a pytest-internal traceback for the 12
  checks that previously lacked their own `repr_failure` override -- `_CatalogItem` now
  renders every check's `SmokeCheckFailure` the same way `DagBagIntegrityItem` and
  `DagSerializationRoundtripItem` already did.
  ([#232](https://github.com/nredd/pytest-airflow-in-a-box/issues/232)).
- `dag_maker.create_dagrun` and `run_dag` now distinguish an omitted `logical_date` (still the current UTC date) from an explicit `logical_date=None`, which creates a 3.x run with no logical date at all (the shape asset-triggered runs take) and raises `ValueError` on the 2.x family. The omission default is exposed as `pytest_airflow_in_a_box.types.UNSET`.
  ([#237](https://github.com/nredd/pytest-airflow-in-a-box/issues/237)).
- `dag_maker.serialized_dag` is now always populated after a successful context exit. The `serialized=` keyword and the `need_serialized_dag` marker are still accepted but no longer change behavior -- they were pure exposure gates over a row persistence always wrote, so a suite can no longer assert "not serialized" via `serialized_dag is None` after exit.
  ([#238](https://github.com/nredd/pytest-airflow-in-a-box/issues/238)).
- Diagnose the likely cause in the inherited-environment drift error instead of only listing the
  mismatched variables: another pytest plugin or conftest mutating `AIRFLOW__*` after bootstrap
  exported its state, with a module-scope `os.environ` write named as the usual suspect, and the
  `airflow_worker_env_drift` escape hatch named as the alternative.
  ([#241](https://github.com/nredd/pytest-airflow-in-a-box/issues/241)).
- Bound retained `AIRFLOW_HOME` roots to the `N` most recently retained per storage base
  and owning user (`airflow_home_retention_count` ini / `--airflow-home-retention-count`,
  default `3`), mirroring pytest's own `tmp_path_retention_count`. Pruning only ever
  removes a directory that finished and was itself retained, so an in-progress run -- this
  process's own, or another invocation sharing the same base -- is never a candidate,
  and neither is a directory another user retained on a shared base like `/dev/shm`. The
  retained-root announce and terminal-summary lines now also report how many other
  retained roots will still exist once this run's own cleanup finishes, so accumulation is
  visible well before it grows unbounded.
  ([#244](https://github.com/nredd/pytest-airflow-in-a-box/issues/244)).
- Bump the `python-development` dependency group (`prek`, `ruff`, `towncrier`, `ty`, `uv`,
  `uv-build`) and regenerate `uv.lock` to match; `ruff`'s `required-version` pin moves to
  `0.16.3` alongside it.

### Removed

- Remove the 14 public `smoke.py` `pytest.Item` subclasses (`DagBagIntegrityItem`,
  `DagSerializationRoundtripItem`, `NoDuplicateDagIdsItem`, `ScheduleSanityItem`,
  `PoolReferencesExistItem`, `TopLevelVariableAccessItem`, `TopLevelIOItem`,
  `DagParseBudgetItem`, `ForbidCatchupItem`, `UnboundedExpandItem`, `DagIdPatternItem`,
  `RequiredDagTagsItem`, `ForbidDefaultOwnerItem`, `SerializedDagSnapshotItem`), and the
  `smoke._smoke_dag_bag` alias of `smoke._smoke_corpus`. Collapsed into the generic
  `_CatalogItem` driven by `SMOKE_CATALOG`; nothing outside `smoke.py`/`tests/test_smoke.py`
  imported these names. No deprecation aliases, matching this repo's existing hard-rename
  convention.
  ([#232](https://github.com/nredd/pytest-airflow-in-a-box/issues/232)).

### Fixed

- `create_dagrun`/`run_dag`'s `dag_run_kwargs` now raises a clear `ValueError` when it sets a
  key (`session`, `run_id`, `start_date`, and the family-specific `logical_date`/`run_after`
  or `execution_date`) that pytest-airflow-in-a-box already supplies, instead of an opaque
  `TypeError` three frames deep inside Airflow's own `create_dagrun`.
  ([#239](https://github.com/nredd/pytest-airflow-in-a-box/issues/239)).
- `clear_db` and `dag_maker` fixture teardown now clear `Backfill`/`BackfillDagRun` rows in
  FK-safe order instead of raising `sqlite3.IntegrityError: FOREIGN KEY constraint failed`.
  `BackfillDagRun` clears alongside its `DagRun`, and the new `TableGroup.BACKFILL` clears
  the `Backfill` row that DagRun's own `backfill_id` references (Airflow 3.x only, where
  backfill tables exist).
  ([#240](https://github.com/nredd/pytest-airflow-in-a-box/issues/240)).
- `scripts/check_changelog_fragment.py` now also skips `towncrier check` for commits
  authored by `dependabot[bot]`. The check previously flagged any branch with no new
  fragment regardless of which files changed, so a Dependabot workflow-file or lockfile-only
  bump failed a check meant to gate `src`/`tests` changes, blocking auto-merge.

## [0.10.0] - 2026-08-21

### Added

- `run_dag(dag, executor=...)` drives a real DagRun through a user-supplied Airflow
  executor: workloads queued through `queue_workload`, heartbeats pumped, and task bodies
  executing in supervised worker subprocesses that report to a live Task Execution API.
  `executor=` accepts an alias registered through `airflow_components.executor`, a dotted
  import path, a `BaseExecutor` subclass, or an instance -- so the runtime component
  sandbox and the executor now compose, which nothing could do before. This is the gap
  upstream cannot close from a test process: `dag.test(use_executor=True)` queues real
  workloads but has no `/execution` API to point them at
  ([apache/airflow#59074](https://github.com/apache/airflow/issues/59074)), and this plugin
  already ships a live api-server. Nothing here is built on `dag.test`, which is mid-move
  upstream ([#61803](https://github.com/apache/airflow/issues/61803),
  [#54658](https://github.com/apache/airflow/issues/54658)). The result is the same
  `DagRunResult`, sharing one driver with the in-process path so ordering, mapped-task
  expansion, and settling semantics are identical by construction. Three differences are
  inherent to running tasks in another process and are documented rather than papered over:
  the Dag must be a real file inside the folder `dag_bag` parses (a `dag_maker` Dag is
  refused by name, before any metadata is written, because no worker subprocess could
  re-import it), `result.errors` carries only what the executor itself attached to a failure,
  and instances are dispatched one at a time so an executor's own concurrency is not
  exercised. `--airflow-executor-timeout` and the `airflow_executor_timeout` ini option bound
  how long one instance may take to settle, defaulting to 300 seconds, and a stuck instance
  fails the run by name instead of hanging. Airflow 3.x only: workloads and the Task
  Execution API are AIP-72 machinery, so on 2.x `executor=` fails with an actionable error.
  Also exported from `pytest_airflow_in_a_box.taskinstance` for callers driving their own
  DagRun: `execute_dag_run_via_executor`, `ExecutorRunError`, `DagRunDriveError`, and
  `DEFAULT_EXECUTOR_TIMEOUT`.
  ([#116](https://github.com/nredd/pytest-airflow-in-a-box/issues/116)).
- Add a full fixtures reference (`docs/reference/fixtures.md` plus a README table) and README/guide examples of testing a standalone `@task` through `run_task` without authoring a Dag, backed by an end-user contract test.
  ([#224](https://github.com/nredd/pytest-airflow-in-a-box/issues/224)).
- Add a restricted `workflow_dispatch` job (`cut-release.yml`) that bumps the version, builds the changelog, tags, and creates the GitHub release in one gated run, replacing the fully manual `make release` flow.
  ([#226](https://github.com/nredd/pytest-airflow-in-a-box/issues/226)).

### Changed

- The isolated api-server now runs with `--apps core,execution` instead of `--apps core`, so
  it serves the Task Execution API at `/execution` alongside the public `/api/v2`. Both apps
  share one dag bag inside the same process, so this costs no extra worker; it is what lets a
  real executor's task workers report back. No existing `/api/v2` behaviour changes.
  ([#116](https://github.com/nredd/pytest-airflow-in-a-box/issues/116)).
- BREAKING: rename `full_dag_bag` -> `dag_bag`, `airflow_home_path` -> `airflow_home`, and `airflow_dags_folder_path` -> `airflow_dags_folder`, with no deprecation aliases. The `xdist_group` shared with the smoke catalog is now `pytest-airflow-in-a-box::dag-bag` (visible as a nodeid suffix under `--dist loadgroup`), and the package module formerly named `airflow_home` is private (`_airflow_home`) so the fixture name stays available. A consumer conftest that defines its own `dag_bag` fixture now overrides the plugin's.
  ([#224](https://github.com/nredd/pytest-airflow-in-a-box/issues/224)).
- BREAKING: `check_component` now requires a custom executor to override `BaseExecutor.end`,
  in addition to `sync` and `_process_workloads`. Its default raises `NotImplementedError`
  unconditionally, and an executor missing it previously passed `executor-missing-override`
  clean, only to fail at teardown. This also gates `run_dag(dag, executor=...)` and
  `airflow_components.executor(...)`, both of which run `check_component` as a preflight: an
  executor that previously ran successfully through either while missing `end` now fails
  before a single task is dispatched.
  ([#231](https://github.com/nredd/pytest-airflow-in-a-box/issues/231)).

## [0.9.0] - 2026-08-21

### Added

- Add the `airflow_local_settings` ini option to compose run-wide Airflow cluster policies without editing the generated file.
  ([#109](https://github.com/nredd/pytest-airflow-in-a-box/issues/109)).
- Add `check_component` for pure static conformance checks on custom timetables, listeners, and executors, catching shape bugs (a locally defined timetable, a listener hookimpl matching no hookspec or reachable from only one manager, a stale or wrong-type executor attribute) before they reach a scheduler.
  ([#110](https://github.com/nredd/pytest-airflow-in-a-box/issues/110)).
- Extend `check_component` to XCom backends, weight strategies, notifiers, secrets backends, policies, plugins, and providers, catching shape bugs (a removed `orm_deserialize_value`, an XCom backend override that cannot accept its real call shape, an unresolved abstract weight strategy or one that never overrides `__hash__`, a notifier missing `notify` or naming an unresolvable `template_fields` entry, a secrets backend getter that cannot return `None` on a miss, a policy hookimpl matching no hookspec or declaring an argument its hookspec does not accept, a plugin missing `name`, and a provider whose info dict fails schema validation, disagrees with its own distribution's name, or is never discovered at all for lack of an entry point) before they reach a scheduler, worker, or the Dag processor.
  ([#111](https://github.com/nredd/pytest-airflow-in-a-box/issues/111)).
- Add a `plugins/` directory to the generated `AIRFLOW_HOME`, plus the `airflow_plugins_folder`, `airflow_executor`, `airflow_xcom_backend`, `airflow_secrets_backend`, and `airflow_secrets_backend_kwargs` ini options, so a run can carry a plugins folder, an executor, an XCom backend, and a secrets backend, all fixed in `airflow.cfg` and the pre-import environment before the first Airflow import.
  ([#112](https://github.com/nredd/pytest-airflow-in-a-box/issues/112)).
- Add the `airflow_components` fixture yielding a `ComponentRegistry` that registers a custom plugin, listener, policy, secrets backend, or executor for one test and reverts every Airflow global registry it touched afterward, with every registration method running `check_component` first and raising on any conformance problem.
  ([#113](https://github.com/nredd/pytest-airflow-in-a-box/issues/113)).
- Add `timetable`, `priority_weight_strategy`, and `serialization_round_trip` methods to the `airflow_components` registry, teach `round_trip` to classify both new kinds, and make `dag_maker(schedule=...)` register a custom Airflow 3 timetable automatically before serialization so the `SerializedDagModel` round trip works without any plugin wiring.
  ([#114](https://github.com/nredd/pytest-airflow-in-a-box/issues/114)).
- Add the `airflow_isolated` marker, which runs marked tests in a one-shot child pytest process with a synthetic entry-point distribution on `PYTHONPATH` and `AIRFLOW__*` overrides applied before the first Airflow import, so `airflow.plugins`, `apache_airflow_provider`, and `airflow.policy` entry points -- and import-time-bound settings like a custom XCom backend -- are exercised through Airflow's real `importlib.metadata` discovery instead of monkeypatched caches; identically-marked module-mates share one child invocation.
  ([#115](https://github.com/nredd/pytest-airflow-in-a-box/issues/115)).
- Add the DB-free `task_context` fixture, opening a real Task SDK `RuntimeTaskInstance`-backed template context for hand-driven `execute()`/`post_execute()` testing.
  ([#191](https://github.com/nredd/pytest-airflow-in-a-box/issues/191)).
- `run_task`, `render_task`, and `task_context` now accept an operator that is not bound to any Dag: the fixture auto-creates and binds a synthetic `airflow.sdk.DAG` in place, named by an explicit `dag_id=` or a deterministic per-test, xdist-safe identifier, removing the `dag=DAG(...)` boilerplate DB-free tests previously required.
  ([#192](https://github.com/nredd/pytest-airflow-in-a-box/issues/192)).
- Add the `airflow_config` ini option for repo-wide Airflow configuration, applied as `AIRFLOW__SECTION__KEY` variables during pytest's initial parse -- before any consumer conftest is imported, and therefore before the first `full_dag_bag` parse. Lines are `section.key = value`; options this plugin's bootstrap owns (`database.sql_alchemy_conn`, `core.dags_folder`, and the rest of the isolation surface) are rejected with an error naming the supported knob instead, and `--airflow-doctor` echoes whatever is declared, redacting any value whose option name reads as a credential. `core.dagbag_import_timeout` is additionally rejected when the bundled smoke catalog is enabled, because the catalog pins that same variable from `airflow_dag_parse_timeout`.

  Add the session-scoped `airflow_configure` fixture, yielding a callable that applies `airflow_config` overrides for the rest of the session and restores them at teardown -- the supported form of the `scope="session", autouse=True` wrapper consumer repos were hand-rolling. Prefer the `airflow_config` ini option for anything that must precede the first Dag parse.

  Add the `airflow_home_path` and `airflow_dags_folder_path` fixtures, returning this run's isolated `AIRFLOW_HOME` and the Dag directory `full_dag_bag` parses, so consumer repos no longer import `pytest_airflow_in_a_box.bootstrap` internals to reach paths the plugin already resolves.
  ([#202](https://github.com/nredd/pytest-airflow-in-a-box/issues/202)).
- Suppress alembic's `path_separator` `DeprecationWarning` emitted from the plugin's own metadata-database bootstrap through the new `airflow_default_filterwarnings` ini option; redefining the option (even to an empty value) replaces the default filter list wholesale.
  ([#206](https://github.com/nredd/pytest-airflow-in-a-box/issues/206)).

### Changed

- Scaffold `docs/agents/` config (issue tracker, triage labels, domain docs) and an `## Agent skills` section in `AGENTS.md` for coding-agent tooling.
  ([#199](https://github.com/nredd/pytest-airflow-in-a-box/issues/199)).
- Flip release certification to probe-and-degrade: an uncertified Airflow 3.x release at or
  above the certified floor now resolves capabilities by live probing (`CertificationTier.PROBED`)
  instead of hard-failing, the component sandbox snapshots/clears unknown plugins-manager caches
  generically, and the degraded tier is surfaced via a once-per-session `UncertifiedAirflowWarning`,
  a `DEGRADED:` bullet in `--airflow-doctor`, and the new `ComponentReport.certification` field.
  The weekly canary now runs an explicit certification probe so a new upstream release files
  re-certification work before users hit the degraded tier.
  ([#212](https://github.com/nredd/pytest-airflow-in-a-box/issues/212)).
- Render the `--airflow-smoke` parse and serialization report tables with an owned plain-text renderer instead of Airflow's unstable `airflow.cli.simple_table.AirflowConsole` CLI internal. Row content, sort order, and log lines are unchanged; long paths are no longer wrapped to a fixed console width, and an empty report renders its header row instead of `No data found`.
  ([#213](https://github.com/nredd/pytest-airflow-in-a-box/issues/213)).
- Route the remaining runtime Airflow-internal imports outside `_compat` -- `airflow.utils.session.create_session`, `airflow.models.pool.Pool`, `airflow.configuration.conf`, `airflow.settings.configure_vars`, and `airflow.timetables.base.TimeRestriction` -- through deferred-import seams in `_compat`, and add a seam-guard test that fails on any new runtime `airflow` import outside `_compat`.
  ([#213](https://github.com/nredd/pytest-airflow-in-a-box/issues/213)).
- Deepen `v2_gate_message` into `require_v3(surface, detail)`, which performs the 2.x refusal
  itself (`pytest.fail(..., pytrace=False)`), and migrate all six gated fixtures to it. The
  remaining version decisions move into `_compat/capabilities.py`: the SQLite engine-override
  reliability boundary is now `sqlite_engine_override_reliable()` (reliable since Airflow 3.2.1,
  extrapolating to uncertified releases), and the migration CLI's supported-Python range is now
  `MIN_V3_PYTHON`/`MAX_V3_PYTHON` beside `MIN_V2_PYTHON`.
  ([#214](https://github.com/nredd/pytest-airflow-in-a-box/issues/214)).
- Unify the internals shared by the two component installation channels: both plugins-manager
  cache-invalidation surfaces (`clear_plugins_manager_caches`, `invalidate_component_lookup_caches`)
  now route through one private `_drop_caches` mechanic, the three timetable registration policies
  (strict `airflow_components.timetable`, the lenient `dag_maker(schedule=...)` gate, and
  `serialization_round_trip`) fold into one `_gate_and_register_timetable` implementation driven by
  policy data, and the precedence contract between the component ini options, the `airflow_config`
  overrides, and the `airflow_components` sandbox is now documented ("How the two channels compose"
  plus "Hazards at the sandbox seam" in the custom-components guide) and pinned by interaction tests:
  ini-seeded executors, secrets backends, plugins-folder plugins, and plugins-folder listeners all
  survive sandbox finalize, a sandbox-registered secrets backend stays visible through upstream's
  `ensure_secrets_loaded()` heuristic, and an `airflow_config` `core.executor` line outranks the
  `airflow_executor` ini.
  ([#215](https://github.com/nredd/pytest-airflow-in-a-box/issues/215)).
- Move `pytest-xdist` from a required runtime dependency to the new `xdist` optional extra (`pip install "pytest-airflow-in-a-box[xdist]"`).
  ([#217](https://github.com/nredd/pytest-airflow-in-a-box/issues/217)).
- Run the compat CI matrix under `-n auto --dist loadgroup` by default instead of serially, and add a `make test-xdist` target so contributors can reproduce that configuration locally. `make test` stays serial because the coverage gate depends on it.

### Fixed

- Guard against a foreign `airflow_local_settings` module silently shadowing the generated one and dropping SQLite engine tuning.
  ([#109](https://github.com/nredd/pytest-airflow-in-a-box/issues/109)).
- Harden `test_failed_context_body_does_not_persist_metadata` to raise a sentinel exception instead of `RuntimeError`, so an entry-path `DagPersistenceError` can no longer be masked as a `pytest.raises` regex mismatch.
  ([#153](https://github.com/nredd/pytest-airflow-in-a-box/issues/153)).
- Tolerate the Airflow 2.x `dag_code.fileloc_hash` UNIQUE-constraint race between
  pytest-xdist workers sharing one metadata database: the 2.x Dag metadata sync now rolls
  back and retries a concurrent-writer `IntegrityError` naming `dag_code`, and Dag cleanup
  no longer deletes the shared per-file `dag_code` row (which re-armed the race on every
  teardown). Other constraint violations, sessions carrying staged user state, and the 3.x
  family deliberately keep no retry.
  ([#157](https://github.com/nredd/pytest-airflow-in-a-box/issues/157)).
- Retry the Airflow constraints download in CI on transient network failures instead of
  failing the leg outright.
  ([#201](https://github.com/nredd/pytest-airflow-in-a-box/issues/201)).
- The SQLite engine-override version check now compares release tuples instead of string
  prefixes, so a future Airflow 3.10.x on the probed tier is no longer misclassified as
  override-unreliable by `startswith("3.1.")` and no longer gets the legacy listener installed
  on top of the working `create_metadata_engine` override.
  ([#214](https://github.com/nredd/pytest-airflow-in-a-box/issues/214)).
- Fix the custom-components guide's executor alias documentation: `airflow_config(executor=...)` is
  not a real signature, and no configuration surface can select a sandbox executor alias at all --
  the `airflow_executor` ini is resolved before the first Airflow import, when no alias exists yet,
  and a `core.executor` override is silently ignored because `ExecutorLoader` has already memoized
  its config parse by the time the alias exists. The alias resolves through
  `ExecutorLoader.load_executor(alias)` / `ExecutorLoader.lookup_executor_name_by_str(alias)`.
  ([#215](https://github.com/nredd/pytest-airflow-in-a-box/issues/215)).

## [0.8.0] - 2026-08-17

### Added

- `--airflow-parse-secrets` and the `airflow_parse_secrets` ini option select the parse-time
  resolution policy, `metastore` (default) or `off`; `off` leaves Airflow's own resolution
  in place for tests that assert the un-shimmed behavior
  ([#117](https://github.com/nredd/pytest-airflow-in-a-box/issues/117)).
- `Variable.get()` and `BaseHook.get_connection()` written at Dag *top level* now resolve
  from the rows `airflow_variables` / `airflow_connections` commit, instead of failing with
  `ImportError: cannot import name 'SUPERVISOR_COMMS'` on Airflow 3.1 or missing silently
  on 3.2+. Airflow 3 routes both lookups through a supervisor the test process does not
  have, so the plugin installs one for the duration of every parse it runs --
  `full_dag_bag`, the `--collect-dag-folder` import items, and the smoke catalog's corpus
  build. Lookups are lazy, so a Dag folder that never reads a Variable or Connection never
  opens the database. Airflow 2.x reads the metastore directly at parse time and is
  unaffected. Upstream has had this open since 2025
  ([apache/airflow#51816](https://github.com/apache/airflow/issues/51816),
  [#48554](https://github.com/apache/airflow/issues/48554)) and
  [PR #61630](https://github.com/apache/airflow/pull/61630) states plainly that it does not
  fix the root cause
  ([#117](https://github.com/nredd/pytest-airflow-in-a-box/issues/117)).
- `airflow_parse_secrets` fixture, resolving the same top-level lookups for a whole test
  rather than for one parse -- for a `Variable.get()` inside a `with dag_maker(...)` block
  or in the test body, where no Dag file is being parsed
  ([#117](https://github.com/nredd/pytest-airflow-in-a-box/issues/117)).
- A DB-free `render_task` fixture (and matching `_compat.render_task_in_process`) rendering
  one operator's `template_fields` through the Task SDK's public `render_template_fields`,
  plus a `rendered(...)` matcher for one-expression assertions -- the documented replacement
  for `TaskInstance.render_templates()`, which Airflow 3.2+ removed
  ([#118](https://github.com/nredd/pytest-airflow-in-a-box/issues/118)).
- Five Dag anti-pattern smoke checks, on by default whenever the catalog is enabled, each
  with an ini to disable or tune it: `test_no_top_level_variable_access` (AST scan plus
  runtime interception of `Variable`/`Connection` lookups during the corpus `DagBag` fill),
  `test_no_top_level_io` (import-resolved calls into known I/O modules, list configurable
  via `airflow_top_level_io_modules`), `test_dag_parse_budget` (relative-to-median parse
  budget, `airflow_dag_parse_budget_ratio`, floored at one second), `test_forbid_catchup`,
  and `test_no_unbounded_expand` (mapped tasks expanding over runtime data without
  `max_active_tis_per_dag`)
  ([#119](https://github.com/nredd/pytest-airflow-in-a-box/issues/119)).
- A "Concurrent local runs" note in `docs/development.md` documenting pytest's shared-tmpdir
  garbage-collector race that can exit a session non-zero despite an all-passed summary, why this
  plugin's `tmp_path_retention_policy = "failed"` default makes it likelier than a bare pytest
  install, and the `tmp_path_retention_policy=all` / `PYTEST_DEBUG_TEMPROOT` / `TMPDIR`
  workarounds (the last two with their `AIRFLOW_HOME` storage-ladder tradeoffs)
  ([#158](https://github.com/nredd/pytest-airflow-in-a-box/issues/158)).
- `airflow_smoke_disable` ini option to persistently drop any bundled smoke item from the
  catalog; disabling every serialization-backed item skips calling the Airflow DAG serializer
  entirely while building the corpus
  ([#162](https://github.com/nredd/pytest-airflow-in-a-box/issues/162)).
- A `run_dag` fixture drives a Dag pulled from `full_dag_bag` (or otherwise authored outside
  `dag_maker`) through a full DagRun and returns the same `DagRunResult` snapshot
  `dag_maker.run()` does, so a Dag already living in your `dags/` folder can be executed
  without adopting `dag_maker`'s inline-authoring shape
  ([#164](https://github.com/nredd/pytest-airflow-in-a-box/issues/164)).
- A "What a dagbag + callable test misses" section in `docs/guide/cookbook.md`, running one
  realistic multi-task `ingest` Dag through `dag_maker` to show task relations (trigger rules,
  branching, cross-task xcom), asset-triggered cross-Dag relations, depends-on-past/backfill
  DagRun sequences, and retry behavior (`up_for_retry`, `try_number`) that a dagbag-import-plus
  callable test cannot reach. Linked from README's `Why not...` section
  ([#165](https://github.com/nredd/pytest-airflow-in-a-box/issues/165)).
- Added `pytest_airflow_in_a_box.assets.evaluate_asset_schedules`, evaluating a consumer Dag's
  `AssetTriggeredTimetable`/`DatasetTriggeredTimetable` condition against queued asset/dataset
  events in the isolated metadata database and creating its `QUEUED` `DagRun` with
  `consumed_asset_events`/`consumed_dataset_events` attached. Closes the cross-Dag asset-triggering
  gap `dag_maker`/`full_dag_bag` left as static-only wiring assertions, on both the Airflow 3
  `Asset` and certified 2.x `Dataset` spellings
  ([#166](https://github.com/nredd/pytest-airflow-in-a-box/issues/166)).
- A "Retry behavior" recipe in `docs/guide/cookbook.md` covering `fail -> up_for_retry ->
  succeed` state-math progression: asserting `try_number` and `retry_delay` at the
  `TaskInstance` level and the user's `on_retry_callback` firing, without a wall-clock wait
  ([#167](https://github.com/nredd/pytest-airflow-in-a-box/issues/167)).
- A `docs/guide/testing-scope.md` page ("What to test") drawing the scope line between the
  Airflow code you wrote -- Dags, plus custom operators, hooks, sensors, decorators, and
  connection types -- and the Airflow mechanisms Airflow's own suite already covers, with both
  bounds named: mechanism tests below, provider/core development above (Breeze and
  `tests_common` territory), and the one legitimate exception -- a pre-upgrade regression suite
  pinned before a version bump. Restates the same scope in the `README.md`/`docs/index.md`
  intros
  ([#168](https://github.com/nredd/pytest-airflow-in-a-box/issues/168)).

### Changed

- The generated test `airflow.cfg` now pins `[scheduler] catchup_by_default = False` on both
  families, so an effective `dag.catchup` no longer flips with the installed family (2.x
  defaults it to `True`) for a value the Dag never set
  ([#119](https://github.com/nredd/pytest-airflow-in-a-box/issues/119)).
- The shared smoke corpus artifact schema is now version 2, carrying per-Dag `catchup` and
  `fileloc`, per-task mapping metadata, and recorded runtime secrets lookups; mixed-version
  workers reject stale artifacts loudly
  ([#119](https://github.com/nredd/pytest-airflow-in-a-box/issues/119)).
- The README quickstart, `docs/index.md`, and `docs/guide/task-execution.md` now lead with
  loading an existing Dag via `full_dag_bag` + `run_dag`; the inline `dag_maker` example moves
  to a clearly labeled secondary "adhoc Dag" path
  ([#164](https://github.com/nredd/pytest-airflow-in-a-box/issues/164)).
- The `docs/index.md` requirements bullet no longer reads "Apache Airflow 3.1 or newer, below 4",
  which contradicted the certified 2.7-2.11 tier documented in the same section and the
  `airflow2` extra; it now names both floors
  ([#168](https://github.com/nredd/pytest-airflow-in-a-box/issues/168)).

### Fixed

- The bundled smoke catalog no longer parses the Dag folder a second time, in parallel,
  when a `full_dag_bag` consumer lands on a different `pytest-xdist` worker under
  `--dist loadgroup`. When both are present in the run and would survive an active `-m`
  expression, the plugin now puts the catalog and one `full_dag_bag` consumer into a
  shared `xdist_group`, forcing `--dist loadgroup` to schedule them onto the same worker
  so the existing process-local `DagBag` cache has a chance to be reused instead of two
  workers each paying a full parse concurrently. An item that already carries its own
  explicit `xdist_group` is left untouched, and only one consumer is ever grouped, so a
  suite with many `full_dag_bag` consumers does not have all of their execution
  serialized onto a single worker just to save one parse
  ([#163](https://github.com/nredd/pytest-airflow-in-a-box/issues/163)).

### Security

- Bump the transitive `sqlparse` dependency to 0.6.0, fixing quadratic-CPU denial-of-service
  issues in the lexer, token grouping, and `format(sql, reindent=True)`
  (CVE-2026-59893, CVE-2026-54284, CVE-2026-71491), plus unescaped backslashes in the
  `python`/`php` output formatters that could break out of the generated string literal
  (CVE-2026-59894).
  ([#179](https://github.com/nredd/pytest-airflow-in-a-box/issues/179)).

## [0.7.2] - 2026-08-15

### Changed

- README intro now names the certified Airflow 2.7-2.11 compatibility tier alongside
  Airflow 3, matching the badge and `Requirements` table
  ([#160](https://github.com/nredd/pytest-airflow-in-a-box/pull/160)).

## [0.7.1] - 2026-08-15

### Fixed

- `pytest -p no:logging` under xdist no longer aborts every worker with
  `AttributeError: 'Namespace' object has no attribute 'log_file'`, nor the
  `KeyError: <WorkerController gw0>` that xdist's controller raises downstream over a node
  that never came up. `configure_reporting` now guards its `log_file` lookup the way the
  sibling `configure_report_dir` already did, so a disabled `logging` plugin leaves nothing
  to scope instead of crashing. Serial runs were never affected -- worker scoping returns
  early off the controller, so only workers reached the lookup. `-p no:junitxml` was
  already safe: `xmlpath` is only ever written behind its own `hasattr` guard
  ([#151](https://github.com/nredd/pytest-airflow-in-a-box/issues/151)).
- `make release` no longer pushes a tag it failed to create. The recipe now opens with
  `set -eu` and chains `git tag`, `git push`, and the success banner with `&&`, so a
  re-run against an already-existing tag stops at `git tag` instead of pushing whatever
  that tag already pointed at and then printing "Tag vX.Y.Z pushed."
  ([#152](https://github.com/nredd/pytest-airflow-in-a-box/issues/152)).

## [0.7.0] - 2026-08-15

### Added

- A "Dag coverage" guide page documenting how Dag-repo authors measure their own Dag
  files (`--cov=dags`), why the in-process `SourceFileLoader` parse makes it work, the
  `--cov=src`-only footgun, the two Dag folder options plus the scratch fallback to
  never feed to `--cov`, `relative_files = true` for CI merging, and the xdist
  per-worker data-file story
  ([#138](https://github.com/nredd/pytest-airflow-in-a-box/issues/138)).
- `--airflow-doctor` now prints a "Dag coverage" section: the resolved Dag and
  collection folders, whether `pytest-cov` is installed and active (detected without
  importing it), and whether the Dag folder sits inside a configured `--cov` source,
  with a copy-pasteable fix when it does not
  ([#138](https://github.com/nredd/pytest-airflow-in-a-box/issues/138)).
- Every run now names its isolated `AIRFLOW_HOME` in the pytest session header, along with the
  storage-ladder rung that chose the base and the metadata database backend, e.g.
  `pytest-airflow-in-a-box: AIRFLOW_HOME=/dev/shm/pytest-airflow-in-a-box-8f2a1c (storage:
  shared-memory, db: sqlite)`
  ([#140](https://github.com/nredd/pytest-airflow-in-a-box/issues/140)).
- `--airflow-home-retention` and the `airflow_home_retention_policy` ini option keep the isolated
  run directory after a session -- `all`, `failed`, or `none`, defaulting to `failed` to match
  the house `tmp_path_retention_policy`. A retained directory is reported again in the terminal
  summary, with an extra warning when it sits on RAM-backed `/dev/shm`, and on `stderr` from
  cleanup when the session died before either terminal channel could run. A session that started
  and died before pytest could record an outcome counts as failed, so a crash retains rather than
  discards; an invocation that never started a session at all (`pytest --help`, an argparse usage
  error, an abort during `pytest_configure`, `--airflow-doctor`, or a run that collected no
  tests) does not, since nothing ever touched the directory. The metadata database provisioner
  still stops on every policy, so a retained run never leaks a testcontainers Postgres container
  ([#140](https://github.com/nredd/pytest-airflow-in-a-box/issues/140)).
- `--airflow-report-dir=PATH` (ini: `airflow_report_dir`) derives pytest's own report
  destinations inside PATH: `pytest.log` at `--log-file-level=DEBUG` and `pytest.xml` in the
  stock `xunit2` family. Opt-in and inert when unset, every derived destination yields to an
  explicit `--log-file` / `--log-file-level` / `--log-level` / `--junit-xml`, and the log file
  is scoped per `pytest-xdist` worker like any other. `action/action.yml` gains a matching
  `report-dir` input (creates the directory, appends the flag to `PYTEST_ADDOPTS`, skipping
  the append when the installed plugin version predates the option) plus a `report-dir`
  output, and every CI pytest invocation now archives its reports with `if: always()`
  ([#137](https://github.com/nredd/pytest-airflow-in-a-box/issues/137)).
- The `Coverage` job now writes the full per-module `Stmts`/`Miss`/`Branch`/`BrPart`/`Cover`
  table -- not just the `TOTAL` row that `skip_covered = true` leaves on a green build -- to
  the run's job summary, viewable in the GitHub Actions web UI without downloading an
  artifact. The PR coverage comment stays a short `TOTAL` line by default, with the same
  table one click away in a collapsed `<details>` section and a link to the run's summary
  page ([#148](https://github.com/nredd/pytest-airflow-in-a-box/issues/148)).
- Certified Airflow 2.7.3 and 2.8.4, reaching the 2.x tier back across the whole 2.x era
  -- 24 alembic revisions and the FAB auth-manager package extraction below the previous
  floor. Both run the consumer contract (`tests/enduser`) on CPython 3.11 in the compat
  matrix, and the `airflow2` extra floor drops to `apache-airflow>=2.7,<3`
  ([#139](https://github.com/nredd/pytest-airflow-in-a-box/issues/139)).
- `AirflowCapabilities.max_python` carries each certified release's own Python ceiling,
  so the 2.x guard rejects, for example, 2.7.3 on CPython 3.12 (for which Airflow
  publishes no constraints file) instead of letting it fail opaquely later
  ([#139](https://github.com/nredd/pytest-airflow-in-a-box/issues/139)).
- `AirflowCapabilities.dag_requires_start_date` gates a `dag_maker` shim that supplies an
  implicit `start_date` on releases below 2.8, whose `DAG.add_task` rejects a Dag when
  neither it nor its tasks carry one even with no schedule declared. The injection is
  scoped to exactly the case 2.8 stopped rejecting, so a scheduled Dag without a
  `start_date` still raises on every certified release
  ([#139](https://github.com/nredd/pytest-airflow-in-a-box/issues/139)).

### Fixed

- A metadata-database provisioner failure no longer leaks the half-provisioned run directory.
  `PostgresProvisioner.start` reports an unreachable Docker daemon or a failed image pull as a
  `pytest.UsageError`, which the bootstrap cleanup path did not catch, so every failed
  `--airflow-db-backend=postgres` attempt left a full run root behind
  ([#140](https://github.com/nredd/pytest-airflow-in-a-box/issues/140)).
- `_register_v2_orm_models` now falls back to the in-tree
  `airflow.auth.managers.fab.models` when `airflow.providers.fab.auth_manager.models` is
  absent. Below Airflow 2.9 the FAB auth-manager models had not yet been extracted into
  `apache-airflow-providers-fab`, so the provider-only import failed unconditionally and
  the shim degraded to an INFO log, leaving `ab_user` unregistered in any process that
  did not itself migrate -- an xdist worker that loses the `ensure_database` race and
  then flushes a `TaskInstanceNote`
  ([#139](https://github.com/nredd/pytest-airflow-in-a-box/issues/139)).
- `airflow-migration-diff` defaults `--python-airflow2` from the requested
  `--airflow2-version`'s own ceiling rather than the family-wide one, so
  `--airflow2-version 2.7.3` on a CPython 3.12 host provisions 3.11
  ([#139](https://github.com/nredd/pytest-airflow-in-a-box/issues/139)).
- Flip the `action.yml` symlink direction so the repo root holds the real composite-action
  manifest and `action/action.yml` symlinks back to it, instead of the other way around.
  GitHub Marketplace's publish-eligibility check reads the root `action.yml` as a raw git
  blob and doesn't follow symlinks, so a `120000` symlink blob there kept the "Publish this
  Action to the GitHub Marketplace" banner from ever appearing even though the Contents API
  and the Actions runner both resolved it fine
  ([#142](https://github.com/nredd/pytest-airflow-in-a-box/issues/142)).

## [0.6.0] - 2026-08-15

### Added

- A composite GitHub Action (`action/action.yml`) wrapping constraints-pinned `uv` +
  Airflow + plugin setup for Dag repos' own CI, matrix-ready and installing the
  published PyPI package rather than an editable checkout; both the `airflow3` and
  `airflow2` extras are supported
  ([#38](https://github.com/nredd/pytest-airflow-in-a-box/issues/38)).
- `release.yml` now moves a `v<major>` tag (e.g. `v0`) to the latest published release on
  that major line, and a root-level `action.yml` symlinks to `action/action.yml` so the
  repo satisfies GitHub Marketplace's root-manifest requirement
  ([#132](https://github.com/nredd/pytest-airflow-in-a-box/issues/132)).

### Fixed

- `make release` and `release.yml`'s tag-version check no longer false-positive when `uv`
  colorizes `uv version --short` output (e.g. forced-color env vars); both now pass
  `--color never` ([#126](https://github.com/nredd/pytest-airflow-in-a-box/issues/126)).
- `-m smoke` combined with an explicit file or node-ID positional (e.g.
  `pytest test_foo.py -m smoke --airflow-smoke`) no longer silently selects nothing: an
  explicit `-m` expression that would select a smoke item now overrides the positional
  scoping that otherwise drops the bundled catalog
  ([#133](https://github.com/nredd/pytest-airflow-in-a-box/issues/133)).

## [0.5.0] - 2026-08-14

### Added

- Migration outcome diff: `--airflow-record=PATH` writes a versioned JSON artifact of
  per-test outcomes at session finish, `--airflow-baseline=PATH` compares live outcomes
  against a prior recording (seven categories: still-passing, broken-on-both,
  regression, fixed, gated, new, missing), `--airflow-baseline-select` filters
  collection by baseline outcome, and `--airflow-baseline-xfail=PATH` non-strict
  xfail-marks known regressions during the migration
  ([#42](https://github.com/nredd/pytest-airflow-in-a-box/issues/42)).
- The Airflow 2.x compatibility tier ([#25](https://github.com/nredd/pytest-airflow-in-a-box/issues/25)),
  certified against 2.9.3, 2.10.5, and 2.11.2 on CPython 3.10-3.12
  ([#41](https://github.com/nredd/pytest-airflow-in-a-box/issues/41)): `dag_maker` (2.x
  `execution_date` interface, no bundles/DAG versioning), `dag_maker.run()` whole-DagRun
  execution with family-aware mapped-task expansion (2.x `MappedOperator` predates the
  `is_mapped` attribute, so detection is class-based there),
  `run_ti`/`run_task_instance`, `full_dag_bag`, `clear_db` (renamed `dataset*` tables,
  `BaseXCom`), seeding, params validation via `airflow.models.param`, and the bundled
  smoke checks all run on both families; `run_task`, `cap_structlog`, and the REST API
  fixtures fail on 2.x with actionable errors naming the 2.x alternative.
- `requires_airflow2` / `requires_airflow3` markers, auto-skipped on the other family,
  plus three 2.x CI legs (two-pass constraints install) running the end-user consumer
  contract; the 2.x-collectable surface is widened below
  ([#83](https://github.com/nredd/pytest-airflow-in-a-box/issues/83)).
- The bundled Dag corpus authors through a small dynamic resolver so the same files
  parse on both Airflow families ([#86](https://github.com/nredd/pytest-airflow-in-a-box/issues/86)).
- `--airflow-doctor` now reports the resolved `core.executor` and flags a 2.x SQLite run
  whose configuration overrides the plugin's `SequentialExecutor` default with a
  multi-threaded executor, which Airflow's `ready_to_reschedule` dependency rejects
  ([#105](https://github.com/nredd/pytest-airflow-in-a-box/issues/105)).
- Certified Airflow 3.3.1, which the `airflow3` extra now resolves fresh (the new
  extra-resolving CI smoke leg caught the drift on its first run). 3.3.1 regenerated
  the Task SDK comms models with every None-able field required-without-default, so the
  DB-free runner now sends explicit `None` for the declared `DagRun` fields
  (`end_date`, the new `partition_key`) and `FakeSupervisorComms` completes seeded
  `ConnectionResult` payloads the same way, keyed by validation alias.
- `--airflow-migration-strict` / `airflow_migration_strict` ini option: on the Airflow 2.x
  family, promotes `RemovedInAirflow3Warning` and `AirflowProviderDeprecationWarning` to
  test-phase errors, turning a 2.11 run into a forecast of 3.x breakage with no 3.x
  environment needed; a no-op (warned once) off 2.x
  ([#43](https://github.com/nredd/pytest-airflow-in-a-box/issues/43)). Fixing this also
  closed a latent bug independent of the new flag: `ensure_database` now runs under its own
  default-filter warnings context unconditionally, because on an `xdist` worker it executes
  from inside the runtest phase's own warning context, where any consumer `error::` filter
  covering a warning Airflow's own bootstrap happens to raise could already turn database
  initialization into a misleading `AirflowCompatibilityError` on that worker's first test.
- `airflow-migration-diff`, a console script that `uv`-provisions a disposable Airflow 2.x
  environment and a disposable Airflow 3.x environment, records outcomes on each with
  `--airflow-record`/`--airflow-baseline`, and prints the categorized migration diff; exit
  code 0 means no regressions, 1 means at least one was found, and 2 means the orchestrator
  itself failed. Categorization is `--airflow-record`'s own `compute_categories`, not a
  reimplementation ([#44](https://github.com/nredd/pytest-airflow-in-a-box/issues/44)).

### Changed

- Controller-to-worker `pytest-xdist` bootstrap handoff now has focused happy-path unit coverage
  in every leg of the full Airflow/Python compatibility matrix, complementing the live
  nested-worker scenarios added by [#45](https://github.com/nredd/pytest-airflow-in-a-box/issues/45)
  ([#102](https://github.com/nredd/pytest-airflow-in-a-box/issues/102)).
- BREAKING: Airflow is no longer a base dependency. The Airflow 2.x monolith and the 3.x
  core both install the `airflow` package, so the previous hard `apache-airflow-core>=3.1,<4`
  pin would silently corrupt any Airflow 2.x environment the plugin was installed into --
  the packaging prerequisite for the planned 2.x compatibility tier, superseding the 0.2.0
  note that 2.x support would require a parallel implementation
  ([#25](https://github.com/nredd/pytest-airflow-in-a-box/issues/25)). Install the new
  `airflow3` extra (`apache-airflow>=3.1,<4` plus the sqlite provider) for the previous
  behavior, or keep pinning Airflow yourself. `sqlalchemy>=1.4.36,<3` and `packaging>=22`
  are newly direct base dependencies (previously transitive via Airflow): the storage
  layer imports `sqlalchemy` at plugin load and the capability probe parses versions
  with `packaging`. An `airflow2` extra (`apache-airflow>=2.9,<3`, resolving only on
  Python <= 3.12) ships ahead of the tier. Requesting both Airflow extras fails at
  resolution for pip and uv alike because the version ranges are disjoint; this repo's
  own `[tool.uv] conflicts` table additionally keeps the two extras lockable here (it is
  not wheel metadata and does not travel to consumers).
- The capability seam, bootstrap, config writer, storage ladder, and DB cleanup registry
  are family-aware (`AirflowFamily`, `BootstrapState.family`, bootstrap state version 4)
  ahead of the 2.x fixture tier ([#25](https://github.com/nredd/pytest-airflow-in-a-box/issues/25)).
  On the 2.x family bootstrap env-pins `AIRFLOW__CORE__EXECUTOR=SequentialExecutor`:
  Airflow 2.x's `unit_test_mode` overlays its internal `unit_tests.cfg` (which hard-codes
  `LocalExecutor`) over any written `airflow.cfg`, and the `ready_to_reschedule`
  dependency rejects that combination with SQLite for poke- and reschedule-mode sensors
  alike; environment variables are the one channel that outranks the overlay, and
  `airflow_config` overrides still win for tests that need another executor.
- The first test that needs the metadata database now distinguishes the possible Airflow
  installation states with actionable single-line errors (`pytest.UsageError`, not an
  `INTERNALERROR` traceback; under `pytest-xdist` the same message renders as per-test
  setup errors instead of crashed workers): no Airflow at all, Airflow 2.x without the tier that
  supports it, an `apache-airflow` meta-package without `apache-airflow-core`, and the
  corrupt case of `apache-airflow<3` coexisting with `apache-airflow-core`. Runs without
  Airflow-facing tests remain untouched, and `--airflow-doctor` renders the same
  diagnosis ([#25](https://github.com/nredd/pytest-airflow-in-a-box/issues/25)).
- The corpus `_resolve()` dynamic-import helper moves out of the 9 Dag files that each
  copy-pasted it into a shared `tests/dags/_family.py`, reached the same way `provider.py`
  already reaches `provider_package` (`sys.path` insertion plus `import_module`) since
  DagBag imports every corpus file as a standalone module
  ([#86](https://github.com/nredd/pytest-airflow-in-a-box/issues/86)).
- Eight of the eleven 3.x-only `tests/enduser/` contract modules -- including the
  whole-DagRun `dag_maker.run()` contract in `test_dag_run_result.py` -- now author
  dynamically through a shared `tests/enduser/_authoring.py` resolver and collect on the
  2.x family too, gating only the tests that touch a genuinely 3.x-only surface (the
  Task SDK's `run_task` runner) with `requires_airflow3` instead of the whole module;
  `test_assets.py`, `test_rest_api_compat.py`, and `test_structlog_events.py` stay
  `collect_ignore`'d, since Asset ORM persistence, the REST API server, and structlog
  capture have no 2.x equivalent
  ([#83](https://github.com/nredd/pytest-airflow-in-a-box/issues/83)).

### Fixed

- `_free_port` no longer hands two `pytest-xdist` workers the same loopback port for their
  isolated Airflow API servers: a subprocess that loses the bind race now retries with a
  freshly probed port (bounded to `API_SERVER_BIND_RETRIES` attempts) instead of leaving both
  workers pointed at one server
  ([#103](https://github.com/nredd/pytest-airflow-in-a-box/issues/103)).

## [0.4.0] - 2026-08-12

### Added

- `dag_maker.run()`, executing every task instance of one DagRun in dependency order
  (creating the DagRun when omitted, expanding mapped tasks mid-run, resuming deferrals with
  `run_triggerer=True`) and returning an inert `DagRunResult` snapshot with `states`, `xcoms`,
  `errors`, `order`, per-task `result["task_id"]` access, and an aligned per-task `repr`. Task
  failures are captured scheduler-shaped: downstreams settle `upstream_failed` and the DagRun
  state keeps Airflow's leaf-task semantics. The engine is public as
  `pytest_airflow_in_a_box.taskinstance.execute_dag_run`
  ([#90](https://github.com/nredd/pytest-airflow-in-a-box/issues/90)).
- `pytest_airflow_in_a_box.matchers` with `succeeded`, `failed`, `skipped`, `deferred`,
  `upstream_failed`, and `not_run` outcome matchers, `DagRunResult` equality against plain mappings for
  one-expression bulk assertions (`assert result == {"answer": succeeded(42)}`), and a
  `pytest_assertrepr_compare` hook rendering a per-task diff on mismatch
  ([#90](https://github.com/nredd/pytest-airflow-in-a-box/issues/90)).
- Ini option `airflow_pools`, seeding consumer-defined pools as `name = slots` lines before
  `test_pool_references_exist` runs, so a task's custom pool no longer needs private bootstrap
  code or deselecting the item. Seeding is idempotent, so the item stays safe under
  `pytest-xdist --dist each` and test reruns
  ([#70](https://github.com/nredd/pytest-airflow-in-a-box/issues/70)).
- A `docs/guide/cookbook.md` page with recipes for SQL operators against mocked connections,
  mocking custom hooks with `unittest.mock`, asserting rendered templates, `PYTEST_DAG_CASES`,
  deferrable operators, and asset outlet/consumer testing; four are adapted from a real test in
  `tests/enduser/` and two cross-reference existing guide pages
  ([#33](https://github.com/nredd/pytest-airflow-in-a-box/issues/33)).

### Fixed

- `airflow_dags_folder` ini values now resolve relative paths against `config.rootpath`
  instead of the process working directory, matching normal pytest configuration-file
  semantics; the `--dag-folder` CLI option remains relative to the invocation directory
  ([#71](https://github.com/nredd/pytest-airflow-in-a-box/issues/71)).
- `test_clear_db_triggers_clears_referencing_task_instances` and
  `test_clear_db_scoped_selection_leaves_other_groups` (`tests/test_db.py`) are now
  serial-only, matching their sibling whole-database-reset tests. Both call `clear_db`,
  an unscoped delete against the one metadata database every xdist worker shares; running
  either concurrently with another worker could delete a task instance a different worker
  had just persisted, surfacing as a flaky `ServerResponseError` /
  `RuntimeError: task failed to finish with a result` under `-n 4`
  ([#78](https://github.com/nredd/pytest-airflow-in-a-box/issues/78)).
- The bundled `--airflow-smoke` catalog no longer reparses the configured Dag folder from
  scratch when a `full_dag_bag` consumer already parsed it in the same worker process (the
  catalog is always collected last, so this is the common case). `full_dag_bag` caches its
  live `DagBag` on the session, and the smoke corpus builder reuses it when present instead
  of parsing again -- one full-corpus parse per process instead of one per consumer, with
  the catalog's configured `airflow_dag_parse_timeout` still applied either way. A `DagBag`
  shared this way should be treated as read-only, since mutating it is now visible to the
  smoke catalog's checks too
  ([#85](https://github.com/nredd/pytest-airflow-in-a-box/issues/85)).

## [0.3.0] - 2026-08-10

### Added

- Ini options `airflow_serialization_sample_size` and `airflow_serialization_sample_seed`,
  bounding the serialization-backed smoke checks to a deterministic hash-selected sample of the
  Dag corpus; the default (`0`) stays exhaustive
  ([#53](https://github.com/nredd/pytest-airflow-in-a-box/issues/53)).
- `test_dag_serialization_roundtrip` logs a slowest-first per-Dag serialization timing table,
  streams per-Dag progress at INFO, and carries a corpus-scaled `pytest-timeout` deadline so a
  pathological Dag is named before an outer CI timeout
  ([#53](https://github.com/nredd/pytest-airflow-in-a-box/issues/53)).

### Changed

- `test_dag_serialization_roundtrip`, `test_schedule_sanity`, and
  `test_dag_serialization_snapshot` share one run-scoped serialized-Dag cache instead of each check
  or worker serializing the whole corpus independently; `--airflow-smoke-update` now rejects a
  configured sampling ini rather than silently regenerating a snapshot subset
  ([#53](https://github.com/nredd/pytest-airflow-in-a-box/issues/53)).

### Fixed

- Bundled smoke items remain independently schedulable across `pytest-xdist` workers while sharing
  one worker-elected, serialized Dag corpus, avoiding a full Dag-folder parse in every participating
  process without turning the `smoke` marker into a scheduling constraint
  ([#55](https://github.com/nredd/pytest-airflow-in-a-box/issues/55)).
- `run_task_instance` resolves the task for a `dag_maker`-persisted Dag even when the task
  instance was queried through a separate consumer session (e.g. the `session` fixture),
  via a process-local registry of authoring Dags registered at persist time and removed at
  fixture cleanup. The terminal `TaskResolutionError` now also hints at passing
  `task=dag.get_task(...)` ([#56](https://github.com/nredd/pytest-airflow-in-a-box/issues/56)).
- Synthetic smoke items no longer bypass explicit pytest selection: file and node-ID
  positionals (`pytest tests/test_x.py::test_one`) drop the bundled catalog, while directory
  positionals, bare runs, and `testpaths`-driven runs keep it. `-k`/`-m`/`--deselect` continue
  to apply to smoke items as usual
  ([#54](https://github.com/nredd/pytest-airflow-in-a-box/issues/54)).
- The `api_test` marker now activates the isolated REST API server on its own, and every
  activated test -- marked or requesting `api_client`/`api_server_url` -- gets the selected URL
  published as `AIRFLOW__API__BASE_URL` for its duration, so application code can discover the
  endpoint through `conf.get("api", "base_url")`. The environment is restored exactly after each
  test via the new autouse `api_base_url` fixture
  ([#57](https://github.com/nredd/pytest-airflow-in-a-box/issues/57)).
- `tests/enduser/test_parallel_collection.py` passes `--dag-folder`/`--collect-dag-folder` in
  `--option=value` form instead of as separate argv entries, so a node-ID positional no longer
  lets pytest 8.0.0's rootdir determination treat the Dag folder path as an ambiguous
  positional and walk collection up to `/`
  ([#66](https://github.com/nredd/pytest-airflow-in-a-box/issues/66)).

## [0.2.0] - 2026-08-09

### Added

- Bundled catalog of zero-boilerplate smoke checks against the configured Dag folder,
  synthesized with no files written. Opt in with `--airflow-smoke` or the `airflow_smoke` ini
  option; every item carries the `smoke` marker so `-m smoke` / `-m "not smoke"` select exactly
  the bundled catalog. Items: `test_dag_bag_integrity` (fails on import errors and per-file
  parse timeouts via `airflow_dag_parse_timeout`, warns with `SlowDagParseWarning` on files
  above `airflow_dag_parse_slowpoke_ratio` of the timeout, and logs a slowest-first
  parse-timing table), `test_dag_serialization_roundtrip`, `test_no_duplicate_dag_ids`,
  `test_schedule_sanity`, and `test_pool_references_exist` (`db_test`), plus policy checks
  that appear only when their ini is configured: `airflow_dag_id_pattern`,
  `airflow_required_dag_tags`, and `airflow_forbid_default_owner`
  ([#10](https://github.com/nredd/pytest-airflow-in-a-box/issues/10)).
- `test_dag_serialization_snapshot`, a 9th bundled smoke item diffing each Dag's serialized
  structure (topology, schedule, params, task attrs) against a committed snapshot file, with
  run-dependent fields normalized away so diffs stay stable across machines and checkouts.
  Opt in with the new `airflow_dag_snapshot_dir` ini option; regenerate snapshots with
  `--airflow-smoke-update` ([#34](https://github.com/nredd/pytest-airflow-in-a-box/issues/34)).
- CLI option `--airflow-doctor`, which prints a one-shot, copy-pasteable diagnostics report --
  the storage ladder decision, resolved `AIRFLOW_HOME`/database URL scheme/backend tier, plugin/
  pytest/Python/Airflow versions plus the resolved capability table, and API server state -- then
  exits without collecting or running tests
  ([#37](https://github.com/nredd/pytest-airflow-in-a-box/issues/37)).
- Postgres metadata database backend, provisioned per session via testcontainers and shared by all
  `xdist` workers. Opt in with the new `postgres` extra plus a running Docker daemon; a missing
  extra or daemon fails loudly instead of silently skipping.
- CLI option `--airflow-db-backend` and ini option `airflow_db_backend` (`sqlite` or `postgres`)
  to select the metadata database backend.
- `postgres` marker for tests requiring a provisioned Postgres metadata database.
- `config` module with `airflow_config()`, one context manager -- usable as a decorator -- that
  overrides Airflow configuration options and plain environment variables through a single code
  path, restoring every name exactly on exit including names that were previously absent. A `None`
  value makes a name absent for the duration of the context. Opt-in `refresh_settings=True`
  recomputes the `airflow.settings` configuration globals.
- `config.env_var_name()` and `config.ENV_VAR_PREFIX`, which reproduce Airflow's
  `AIRFLOW__SECTION__KEY` name mangling without importing Airflow.
- `airflow_variables` and `airflow_connections` fixtures seeding committed Variable and Connection
  rows for database-backed tests, taking the same field shapes `run_task(variables=...)` and
  `run_task(connections=...)` take. Each row the fixture inserted is deleted on teardown, an
  existing row is never overwritten, and an identifier already shadowed by an
  `AIRFLOW_VAR_*`/`AIRFLOW_CONN_*` variable fails loudly rather than being silently outranked by
  Airflow's environment secrets backend
  ([#35](https://github.com/nredd/pytest-airflow-in-a-box/issues/35)).

- Consumer-style compatibility coverage for operators, TaskFlow mapping and branching, hooks,
  connections, provider SQL, sensors, deferral, callbacks, retries, assets, provider-shaped
  packages, Dag collection, and REST API CRUD.
- On-demand mapped task-instance expansion through `dag_maker.create_ti` and `run_ti`.
- Inline persisted-trigger execution and deferred-task resumption through
  `dag_maker.run_ti(..., run_triggerer=True)`.
- `taskinstance.run_trigger(trigger, *, timeout=...)`, which drives one trigger's async `run()` to
  its first `TriggerEvent` on a private event loop with no triggerer job, DagRun, or metadata
  database, always running `cleanup()`. A trigger that never fires raises the new
  `TriggerExecutionError` rather than hanging the suite
  ([#36](https://github.com/nredd/pytest-airflow-in-a-box/issues/36)).
- `trigger_timeout` on `run_ti` and `run_task_instance`, bounding the persisted trigger's first
  event when `run_triggerer=True`. Defaults to `taskinstance.DEFAULT_TRIGGER_TIMEOUT`.
- Synthetic attempt selection and retry callback behavior through `run_task(..., try_number=...)`.
- Widened the certified compatibility matrix to cover every non-yanked patch release
  across the 3.1.x and 3.2.x lines: `3.1.1`, `3.1.2`, `3.1.3`, `3.1.5`, `3.1.6`, `3.1.7`,
  and `3.2.1`. Each was verified to expose an identical private-API surface to its
  bracketing certified release before being added ([#15](https://github.com/nredd/pytest-airflow-in-a-box/issues/15)).
- Split the CI compat matrix into a reusable `.github/workflows/compat.yml` workflow so
  branch-protection rules can require one stable `Coverage` check regardless of how many
  Airflow/Python legs the matrix grows to.

### Deprecated

- `config.conf_vars()`, an alias provided under the name public Airflow documentation teaches. It
  emits a `DeprecationWarning`; use `config.airflow_config()` instead.

### Fixed

- `cap_structlog` now keeps capturing across mid-test `structlog.configure()` /
  `structlog.configure_once()` calls -- Airflow reconfigures structlog in several startup
  paths, which previously replaced the processor chain and silently dropped the capture.
  The fixture intercepts configuration while active and re-inserts its capture processor
  into the new chain; teardown restores the exact original callables, nested-safe
  ([#9](https://github.com/nredd/pytest-airflow-in-a-box/issues/9)).
- Pinned one Fernet key per run root as `AIRFLOW__CORE__FERNET_KEY`. Airflow's `unit_test_mode`
  generates a fresh random key in every process, so an encrypted connection password or Variable
  value written by the pytest process was undecryptable in the `api_client` server subprocess.

### Changed

- Widened the supported pytest range from 9.1+ to 8+, with the exact 8.0.0 floor exercised in CI.
  `pytest-timeout` remains a required dependency because it bounds the complete bundled Dag
  integrity smoke item in addition to Airflow's per-file parse timeout.
- Metadata database initialization is now lazy: it moved from session start to the first test
  that requires the database (a `db_test`/`api_test` marker or a database-backed plugin fixture),
  coordinated across `pytest-xdist` workers by an advisory lock plus ready sentinel in the run
  root so exactly one process migrates. Runs without Airflow-facing tests no longer import
  Airflow or create the database; disable the plugin with `-p no:pytest_airflow_in_a_box`
  ([#26](https://github.com/nredd/pytest-airflow-in-a-box/issues/26)).
- DB-free task context now includes a logical data interval and accepts active asset
  inlet/outlet validation.
- Airflow 2.x remains unsupported: it predates the Task SDK, DAG bundles/versions, and the
  `airflow.sdk` authoring package this plugin's compatibility layer depends on, and ships
  under a different distribution name (`apache-airflow` rather than `apache-airflow-core`).
  Supporting it would require a parallel, DB-backed `_compat` implementation rather than an
  incremental addition to the current one.

## [0.1.2] - 2026-08-07

### Added

- `pytest11` autoregistration via a single installable package -- no `conftest.py` wiring required.
- Isolated bootstrap: a disposable, per-run Airflow metadata database and `AIRFLOW_HOME`, with
  automatic network-filesystem detection so state never lands on NFS/SMB by accident.
- Fixtures: `session`, `dag_maker`, `full_dag_bag`, `run_task`, `cap_structlog`, `api_server_url`,
  `api_client`.
- Markers: `db_test`, `api_test`, `compat`, `need_serialized_dag`, `environment`.
- CLI options: `--airflow-home`, `--allow-network-airflow-home`, `--collect-dag-folder`.
- Ini options: `airflow_home`, `airflow_dags_folder`, `airflow_collect_dags_folder`,
  `airflow_environments`, `allow_network_airflow_home`.
- Opt-in Dag-file collection as import-check test items, deduplicated against pytest's default
  Python test discovery.
- Modules: `db`, `taskinstance`, `types`, `collection`, `logging`, `reporting`.
- `pytest-xdist` support, including worker-suffixed report artifacts and coordinated database
  setup/teardown across workers.
- Zero-ini defaults: sane `--tb`/`-ra`/`--durations`/`tmp_path` retention and warning-filter
  behavior out of the box, always overridable by explicit user configuration.
- Verified support matrix across supported Python and Apache Airflow versions (see README).

[Unreleased]: https://github.com/nredd/pytest-airflow-in-a-box/compare/v0.8.0...HEAD
[0.8.0]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.8.0
[0.7.2]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.7.2
[0.7.1]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.7.1
[0.7.0]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.7.0
[0.6.0]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.6.0
[0.5.0]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.5.0
[0.4.0]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.4.0
[0.3.0]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.3.0
[0.2.0]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.2.0
[0.1.2]: https://github.com/nredd/pytest-airflow-in-a-box/releases/tag/v0.1.2
