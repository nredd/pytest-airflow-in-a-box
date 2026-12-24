# Migrating from Airflow 2 to Airflow 3

`painbox` supports both certified Airflow 2 releases (`2.7.3`, `2.8.4`, `2.9.3`, `2.10.5`, `2.11.2`) and Airflow 3 (`3.1+`) so one Dag test suite can stay green throughout an Airflow 2 -> 3 migration. Rather than porting blindly in a single branch, work through three incremental stages: static lint, runtime deprecation gating on Airflow 2, and automated two-environment outcome diffing between Airflow 2 and Airflow 3.

For exhaustive flag definitions and programmatic APIs, see [CLI and INI options](../reference/cli-and-ini.md), [Markers](../reference/markers.md), and [Python API and matchers](../reference/python-api.md).

## Set up dual virtual environments

Keep two side-by-side virtual environments in your Dag repository -- `.venv-af2` for your current Airflow 2 target (for example `2.11.2`) and `.venv-af3` for your Airflow 3 target (for example `3.4.1`). Follow the single-pass Airflow 3 and two-pass Airflow 2 constrained installation commands in [Installation and compatibility](../reference/compatibility.md#constrained-installation), passing `--python .venv-af2/bin/python` and `--python .venv-af3/bin/python` respectively, and install your Dag repository's own provider and operator requirements into each environment as needed.

## Stage 1 -- Static lint pass

Start with `ruff`'s Airflow 3 migration rules before running any tests:

```console
ruff check --select AIR301,AIR302 dags/ tests/
```

`AIR301` flags symbols removed in Airflow 3 and `AIR302` flags moved imports and deprecated signatures. Fixing these mechanically eliminates the bulk of import-time breakage before you ever run Airflow 3.

## Stage 2 -- Runtime deprecation gate on Airflow 2

While still running on Airflow 2 (especially `2.11.2`, which emits `RemovedInAirflow3Warning` across removed APIs), enable migration-strict mode:

```console
.venv-af2/bin/pytest --airflow-migration-strict
```

You can also enable it persistently in `pyproject.toml` with `airflow_migration_strict = true`.

`--airflow-migration-strict` prepends `error::airflow.exceptions.RemovedInAirflow3Warning` and `error::airflow.exceptions.AirflowProviderDeprecationWarning` to pytest's `filterwarnings` during the **runtest phase only** (after collection and database bootstrap finish, so Airflow's own import-time deprecations do not abort startup). Plain `DeprecationWarning` is intentionally excluded so unrelated third-party deprecations do not create noise.

Off the Airflow 2.x family (for example, when running the same command in `.venv-af3`), `--airflow-migration-strict` is a no-op and emits `MigrationStrictNoOpWarning` once at configure time.

## Stage 3 -- Two-environment outcome diff

Once your Airflow 2 suite is clean, record a baseline artifact in `.venv-af2` and compare live Airflow 3 runs against it in `.venv-af3`:

```console
# 1. Record the Airflow 2 baseline
.venv-af2/bin/pytest --airflow-smoke --airflow-record=baseline-af2.json

# 2. Compare Airflow 3 against that baseline
.venv-af3/bin/pytest --airflow-smoke --airflow-baseline=baseline-af2.json
```

### Per-file Dag import attribution with `--airflow-smoke`

In a plain smoke run, `test_dag_bag_integrity` reports a single pass/fail outcome across your entire Dag folder -- once one Dag file fails to import on Airflow 3, a second broken file would be hidden behind the same failing node ID.

Whenever `--airflow-record` or `--airflow-baseline` is active alongside `--airflow-smoke` (and `test_dag_bag_integrity` is not disabled), `painbox` automatically synthesizes one `<relpath>::smoke::dag-import` item per `.py` and `.zip` file in your Dag folder, anchored relative to your repository root (for example, `dags/orders.py::smoke::dag-import`). Because the relative path matches across `.venv-af2` and `.venv-af3`, every newly broken Dag file shows up individually in the `regression` bucket.

### Gating family-specific tests

Some tests intentionally target Airflow 2-only or Airflow 3-only APIs (such as `run_task`, `cap_structlog`, or legacy Airflow 2 plugins). Mark them with `@pytest.mark.requires_airflow2` or `@pytest.mark.requires_airflow3`:

```python
import pytest
from airflow.utils.state import TaskInstanceState

from painbox.types import RunTask


@pytest.mark.requires_airflow3
def test_task_sdk_runner(run_task: RunTask) -> None:
    from airflow.providers.standard.operators.empty import EmptyOperator

    result = run_task(EmptyOperator(task_id="noop"))
    assert result.state == TaskInstanceState.SUCCESS
```

`painbox` records a semantic `gated` flag on each outcome entry. Tests gated on either side land in the `gated` bucket rather than polluting `regression` or `fixed`.

### Iterating and keeping CI green while burning down regressions

Use three companion options on top of `--airflow-baseline`:

- **Focus on regressions or fixes (`--airflow-baseline-select`).** Pass `--airflow-baseline-select=passing` to run only tests that passed on Airflow 2 (every possible regression), `--airflow-baseline-select=failing` to rerun tests that failed on Airflow 2 (candidates for `fixed`), or `--airflow-baseline-select=new` to run only newly added tests:

  ```console
  .venv-af3/bin/pytest --airflow-smoke \
    --airflow-baseline=baseline-af2.json \
    --airflow-baseline-select=passing
  ```

- **Track known regressions as non-strict `xfail` (`--airflow-baseline-xfail`).** Record your initial Airflow 3 run to `prior-af3.json`, then pass it to `--airflow-baseline-xfail`:

  ```console
  .venv-af3/bin/pytest --airflow-smoke --airflow-record=prior-af3.json
  .venv-af3/bin/pytest --airflow-smoke \
    --airflow-baseline=baseline-af2.json \
    --airflow-baseline-xfail=prior-af3.json
  ```

  Any test that passed in `baseline-af2.json` and failed, errored, or xfailed in `prior-af3.json` is automatically marked `@pytest.mark.xfail(strict=False)` (unless it already carries a user `xfail` marker). New regressions still fail the build immediately; when a known regression starts passing (`XPASS`), the terminal summary prints it and prompts you to re-record `prior-af3.json`.

- **Allowing incomplete artifacts (`--airflow-baseline-allow-incomplete`).** If a recording session was interrupted (`KeyboardInterrupt`) or hit an `INTERNAL_ERROR`, `painbox` stamps `complete: false` in the JSON artifact and refuses to compare against it by default. Pass `--airflow-baseline-allow-incomplete` (or set `airflow_baseline_allow_incomplete = true` in pytest config) to accept an incomplete baseline or prior-live artifact explicitly.

### Keep `@pytest.mark.parametrize` IDs stable

Outcome comparison matches node IDs strictly by exact string -- there is no fuzzy matching (only xdist `@group` suffixes are stripped and bundled smoke catalog checks are normalized to `smoke::<check>`). Always supply deterministic string `ids=` on parametrized tests whose inputs are objects, datetimes, or paths whose default repr could differ between Airflow 2 and Airflow 3:

```python
import pytest


@pytest.mark.parametrize(
    ("schedule", "expected_cron"),
    [
        pytest.param("@daily", "0 0 * * *", id="daily"),
        pytest.param("@hourly", "0 * * * *", id="hourly"),
    ],
)
def test_schedule_presets(schedule: str, expected_cron: str) -> None:
    assert schedule and expected_cron
```

Without stable IDs, a renamed node ID appears as a `missing` + `new` pair rather than matching across runs.

## The seven comparison buckets

`--airflow-baseline` (and `painbox.baseline.compute_categories`) classifies every node ID across the baseline and live artifacts into one of seven mutually exclusive buckets. Each recorded `outcome` projects to **pass** (`passed`, `xpassed`), **fail** (`failed`, `error`, `xfailed`), or **neutral** (non-gated `skipped`):

| Bucket | Meaning |
| --- | --- |
| `regression` | Passed in the baseline and failed, errored, or xfailed live (neither side family-gated). |
| `fixed` | Failed, errored, or xfailed in the baseline and passed live (neither side family-gated). |
| `broken_on_both` | Failed on both sides, or failed on one side and neutral (`skipped`) on the other. |
| `still_passing` | Passed on both sides, neutral on both sides, or passed on one side and neutral on the other. |
| `gated` | Present in both artifacts and family-gated (`requires_airflow2` / `requires_airflow3`) on the baseline side, the live side, or both. Takes priority over pass/fail projection. |
| `missing` | Present in the baseline artifact but not collected in the live run. |
| `new` | Collected in the live run but absent from the baseline artifact. |

## Schema-v1 JSON artifact overview

`--airflow-record=PATH` writes indented, key-sorted JSON conforming to `schema_version: 1`:

```json
{
  "airflow_family": "apache-airflow",
  "airflow_version": "2.11.2",
  "complete": true,
  "created_at": "2026-06-01T12:00:00+00:00",
  "outcomes": {
    "dags/orders.py::smoke::dag-import": {
      "duration": 0.041,
      "gated": false,
      "outcome": "passed",
      "phase": null
    },
    "tests/test_orders.py::test_transform": {
      "duration": 0.128,
      "gated": false,
      "outcome": "error",
      "phase": "setup"
    }
  },
  "plugin_version": "0.13.1",
  "pytest_version": "8.3.5",
  "python_version": "3.12.9",
  "schema_version": 1
}
```

Each entry under `outcomes` records:

- `outcome` -- one of `passed`, `failed`, `error`, `skipped`, `xfailed`, `xpassed`.
- `phase` -- `"setup"` or `"teardown"` if and only if `outcome` is `"error"`, otherwise `null` (call-phase exceptions are always `"failed"`).
- `gated` -- `true` when `requires_airflow2` or `requires_airflow3` gated the test in the recording environment.
- `duration` -- sum of phase durations in seconds.

For programmatic loading, writing, and diffing of artifacts in custom CI scripts, see `painbox.artifact` (`Artifact`, `Outcome`, `OutcomeEntry`, `load_artifact`, `write_artifact`) and `painbox.baseline` (`CategoryBuckets`, `compute_categories`) in [Python API and matchers](../reference/python-api.md).
