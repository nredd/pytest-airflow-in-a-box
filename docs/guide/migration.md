# Airflow 2->3 Migration

Move the suite in three passes, from static checks to a real cross-family comparison:

1. Find removed imports and symbols with Ruff.
2. Turn executed Airflow 2 deprecations into failures.
3. Record the passing 2.x contract and compare it on 3.x.

Keep both families green while you migrate. Remove the family gates, baseline artifacts, and
migration-only assertions after cutover.

## Start with ruff

Enable rules for APIs removed from Airflow 3:

```toml
[tool.ruff.lint]
extend-select = ["AIR301", "AIR302"]
```

Ruff finds removed APIs in source that tests never execute. It cannot find runtime deprecations
from Airflow or providers.

Delay `AIR311` and `AIR312` until cutover: their replacements may not import on Airflow 2, and
`AIR311` has safe fixes that `ruff check --fix` will apply. To inventory those findings without
rewriting the dual-family branch, run them in a non-gating job and disable their fixes:

```toml
[tool.ruff.lint]
extend-select = ["AIR301", "AIR302", "AIR311", "AIR312"]
unfixable = ["AIR311", "AIR312"]
```

Family markers control whether a test runs; they cannot protect a module whose import already
uses a 3.x-only path.

## Migration-strict mode

Run the Airflow 2 leg with:

```console
pytest --airflow-migration-strict
```

This turns `RemovedInAirflow3Warning` and `AirflowProviderDeprecationWarning` raised during tests
into failures. Collection warnings remain nonfatal because Airflow 2 emits the same categories
while importing. Plain `DeprecationWarning` is not promoted.

Use pytest's normal warning filters for a migration you have deliberately deferred:

```ini
[pytest]
filterwarnings =
    ignore:known message:airflow.exceptions.RemovedInAirflow3Warning
```

The option emits `MigrationStrictNoOpWarning` when it is a no-op on Airflow 3 or when Airflow is
absent. Prefer Airflow 2.11 for this pass because it contains the final 2.x deprecation signals.

## Diffing outcomes across the upgrade

Provision independent environments from the project root. This example uses Python 3.12,
Airflow 2.11.2 and 3.3.0, `uv`, and this plugin's local checkout. Substitute your project's
plugin dependency if the checkout is not the project under test. This example selects a
small shared test module from the checkout; replace that path with your own cross-family
suite and install its other dependencies in both environments.

```console
work_dir="$(mktemp -d)"
uv venv --python 3.12 "$work_dir/airflow2"
uv pip install --python "$work_dir/airflow2/bin/python" 'apache-airflow==2.11.2' --constraint 'https://raw.githubusercontent.com/apache/airflow/constraints-2.11.2/constraints-3.12.txt'
uv pip install --python "$work_dir/airflow2/bin/python" -e '.[airflow2]'
uv venv --python 3.12 "$work_dir/airflow3"
uv pip install --python "$work_dir/airflow3/bin/python" 'apache-airflow==3.3.0' --constraint 'https://raw.githubusercontent.com/apache/airflow/constraints-3.3.0/constraints-3.12.txt'
uv pip install --python "$work_dir/airflow3/bin/python" -e '.[airflow3]'
"$work_dir/airflow2/bin/python" -m pytest tests/enduser/test_migration_diff_compat.py --airflow-record="$work_dir/baseline.json"
"$work_dir/airflow2/bin/python" -c 'from pathlib import Path; from pytest_airflow_in_a_box.artifact import load_artifact; import sys; sys.exit(0 if load_artifact(Path(sys.argv[1]))["complete"] else "Incomplete baseline")' "$work_dir/baseline.json" && \
"$work_dir/airflow3/bin/python" -m pytest tests/enduser/test_migration_diff_compat.py --airflow-baseline="$work_dir/baseline.json" --airflow-record="$work_dir/live.json"
```

The separate plugin install allows its pytest requirement to supersede Airflow's constraints.
The fresh directory ensures neither artifact is left over from a previous run. Before comparing,
verify that the baseline exists, is valid, and has `complete: true`, as the command above does;
stop if that check fails. Run both pytest commands from the same directory with the same test
selection. Pytest's exit status still reflects test failures; inspect the comparison summary
and artifacts independently. Retain any artifacts you need before removing the temporary directory.

The comparison distinguishes regressions from failures that already existed, fixes, family-
gated tests, and added or missing node IDs. Node IDs match exactly, so give parametrized tests
stable `ids=` values.

Use `--airflow-baseline-select=passing` for the normal repair loop: it runs only tests that
passed in the baseline, where every failure is a possible regression. If migration CI must stay
green temporarily, add `--airflow-baseline-xfail=prior-live.json`; known regressions become
non-strict xfails and repaired tests surface as XPASS. A test's own xfail marker still wins.

Commit or retain the baseline where both environments can read it. Do not trust an interrupted
recording by default: incomplete artifacts are rejected unless you opt in explicitly. The
[migration artifact reference](../reference/migration.md) defines the file schema, comparison
categories, selectors, and incomplete-artifact controls.

Tests marked `requires_airflow2` or `requires_airflow3` are classified as gated rather than
regressions. In CI, provision one environment per job and pass the baseline artifact from the
2.x job to the 3.x job. See [GitHub Actions and reports](ci/github-action.md) for action inputs
and report artifacts.
