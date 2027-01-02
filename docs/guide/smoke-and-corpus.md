# Smoke checks and Dag policies

Every Dag repository benefits from two layers of corpus-wide protection: `painbox`'s bundled zero-boilerplate smoke catalog, and small repo-specific policy tests written against `dag_corpus` or `dag_bag`.

## Enabling the bundled smoke catalog

Opt into the bundled catalog on the CLI with `--airflow-smoke`, or permanently in `pyproject.toml`:

```toml
[tool.pytest.ini_options]
airflow_dags_folder = "dags"
airflow_smoke = true
```

When disabled (the default), the catalog adds zero collection cost. When enabled, `painbox` synthesizes up to seven `smoke`-marked tests covering your configured Dag folder: import/parse integrity (`test_dag_bag_integrity`), serialization round-trip (`test_dag_serialization_roundtrip`), timetable schedule sanity (`test_schedule_sanity`), metastore pool validation (`test_pool_references_exist`), import-time secret-lookup detection (`test_no_top_level_variable_access`), import-time network/DB I/O detection (`test_no_top_level_io`), and opt-in catchup rejection (`test_forbid_catchup`).

Smoke items are collected like any other test: they run the collector and item collection hooks and count towards pytest's collection summary.

See [CLI and INI options](../reference/cli-and-ini.md#bundled-airflow-smoke-check-catalog) for the complete check table, extra markers, defaults, and controlling INI options.

### Seeding pools, tuning parse budgets, and disabling checks

Configure pools, parse timeouts, and per-check opt-outs directly in `pyproject.toml` (numeric INI options are string-typed in pytest):

```toml
[tool.pytest.ini_options]
airflow_dags_folder = "dags"
airflow_smoke = true
airflow_pools = [
    "warehouse = 8",
    "external_api = 4",
]
airflow_dag_parse_timeout = "15"
airflow_dag_parse_slowpoke_ratio = "0.75"
airflow_forbid_catchup = true
airflow_smoke_disable = [
    "test_no_top_level_io",
]
```

- **`airflow_pools`**: each `name = slots` line is seeded idempotently before `test_pool_references_exist` checks tasks, so `pytest-xdist` workers and reruns never collide on duplicate seeds (a conflicting slot count for an already-seeded pool still fails loudly).
- **Parse timeouts and `SlowDagParseWarning`**: `airflow_dag_parse_timeout` (default `30` seconds) sets both Airflow's `DAGBAG_IMPORT_TIMEOUT` during the parse and the hard per-file failure limit. Any file slower than `airflow_dag_parse_slowpoke_ratio` of that limit (default `0.75`) emits `painbox.smoke.SlowDagParseWarning`.
- **`airflow_smoke_disable`**: drops named catalog checks from collection while still validating their ini configuration.

### Positional and marker scoping

Running `pytest` with no positional arguments or with a directory positional (`pytest tests/`) keeps the session-level smoke catalog in scope. Passing an explicit test file or node ID (`pytest tests/test_orders.py`) drops the catalog automatically so inner-loop test runs stay fast.

To run only the smoke catalog -- or to force it back in alongside a positional path -- pass a `-m` expression that names `smoke`:

```bash
pytest --airflow-smoke -m smoke
```

### Parse-time secrets policy (`--airflow-parse-secrets`)

By default (`--airflow-parse-secrets=metastore`, or `airflow_parse_secrets = "metastore"`), `painbox` resolves top-level `Variable` and `Connection` lookups against the isolated metadata database during Dag parsing, which initializes SQLite or Postgres on first parse.

If your Dags follow Airflow best practices and perform no import-time metastore lookups, pass `--airflow-parse-secrets=off` (or set `airflow_parse_secrets = "off"`). That keeps `dag_corpus`-only policy tests DB-free. A `pytest --airflow-smoke --airflow-parse-secrets=off` run stays DB-free only when the two [`db_test`](../reference/markers.md)-marked catalog checks (`test_dag_bag_integrity` and `test_pool_references_exist`) are deselected (`pytest --airflow-smoke --airflow-parse-secrets=off -m "smoke and not db_test"`) or disabled via `airflow_smoke_disable`. See [Environment, state, API, and xdist](environments.md) for seeding metastore secrets when `metastore` mode is active.

## Writing repo-specific whole-corpus policies

Request the session-scoped `dag_corpus` fixture to enforce your own organization-wide standards across every Dag usually without paying for a second parse. `dag_corpus` shares the `DagCorpus` snapshot that backs the bundled smoke catalog: one worker parses and serializes the Dag folder into a flock-guarded JSON artifact, every local xdist worker reuses it, and `--dist loadgroup` automatically co-locates `dag_corpus` consumers with the smoke catalog onto one worker.

### Team tags, naming, and owner policy

Use `painbox.dagcorpus.dags_under` alongside the session-scoped [`airflow_dags_folder`](../reference/fixtures.md#airflow_dags_folder) fixture (which returns the resolved `Path` to your Dag directory) to scope a policy to a subdirectory of `dags/`:

```python
import re

from painbox.dagcorpus import dags_under

DAG_ID_PATTERN = re.compile(r"^[a-z][a-z0-9_]+$")


def test_every_dag_has_valid_id_tags_and_owner(dag_corpus):
    assert not dag_corpus.import_errors
    failures: list[str] = []

    for dag_id, dag in sorted(dag_corpus.dags.items()):
        if not DAG_ID_PATTERN.fullmatch(dag_id):
            failures.append(f"{dag_id}: dag_id must be lowercase snake_case")
        if not dag.tags:
            failures.append(f"{dag_id}: must declare at least one tag")
        for task in dag.tasks:
            if task.owner == "airflow":
                failures.append(f"{dag_id}.{task.task_id}: replace default 'airflow' owner")

    assert not failures, "\n".join(failures)


def test_billing_dags_carry_billing_tag(dag_corpus, airflow_dags_folder):
    billing_dags = dags_under(dag_corpus, airflow_dags_folder, "billing")

    for dag_id, dag in sorted(billing_dags.items()):
        assert "billing" in dag.tags, f"{dag_id} under billing/ is missing the 'billing' tag"
```

### Serialized Dag JSON snapshot testing

Each `CorpusDag` exposes `dag.serialized` -- the JSON-decoded output of Airflow's Dag serializer (`dict[str, Any] | None`) -- so you can assert structural invariants or compare against committed snapshot files without re-serializing:

```python
import json


def test_serialized_dag_json_is_deterministic(dag_corpus):
    assert dag_corpus.dags
    for dag_id, dag in sorted(dag_corpus.dags.items()):
        assert dag.serialization_error is None, f"{dag_id}: {dag.serialization_error}"
        assert dag.serialized is not None
        encoded = json.dumps(dag.serialized, sort_keys=True)
        assert dag_id in encoded
```

Running the catalog without its serialization checks? Declare `dag_corpus` as a test argument: a [dynamic request raises](../reference/fixtures.md#dag_corpus) there.

Treat `dag.serialized` as read-only: it is a plain `dict` shared by reference across every consumer of `dag_corpus` in the same worker process, including the bundled smoke catalog.

### Dag version inflation checking (Airflow 3.2+)

Airflow 3.2+ ships `airflow.utils.dag_version_inflation_checker` to catch runtime-varying expressions (such as `datetime.now()` or `uuid4()`) inside Dag and task constructors that inflate Dag versions on every parse. Gate the test with [`@pytest.mark.requires_airflow3`](../reference/markers.md) and import the checker lazily inside the test body with `pytest.importorskip(...)` so collection succeeds on Airflow 2.x and Airflow 3.1.x:

```python
import pytest


@pytest.mark.requires_airflow3
def test_no_runtime_varying_dag_args(dag_corpus):
    checker = pytest.importorskip("airflow.utils.dag_version_inflation_checker")
    seen_files = sorted({dag.fileloc for dag in dag_corpus.dags.values() if dag.fileloc})
    failures: list[str] = []

    for fileloc in seen_files:
        result = checker.check_dag_file_stability(fileloc)
        formatted = result.format_warnings()
        if formatted:
            failures.append(f"{fileloc}:\n{formatted}")

    assert not failures, "\n\n".join(failures)
```

### Choosing `dag_corpus` vs `dag_bag`

- **Prefer `dag_corpus`** for read-only metadata, tags, owners, pools, schedules (`can_be_scheduled`, `catchup`), file paths (`fileloc`), parse statistics (`dagbag_stats`), and serialized JSON checks. It avoids unconditionally initializing the metadata database (DB-free under `--airflow-parse-secrets=off`) and shares one parse across xdist workers.
- **Request `dag_bag`** when a test needs live Airflow `DAG` or operator objects -- for example, passing a Dag to `run_dag`, inspecting custom operator attributes, or checking `partial_kwargs` on dynamically mapped operators that are not projected into `CorpusTask`. Under `--dist loadgroup`, `painbox` co-locates one eligible `dag_bag` consumer with the smoke catalog so the live parse is reused instead of parsing twice.

For the full `DagCorpus` and `CorpusDag` data contracts, see [Python API and matchers](../reference/python-api.md) and [Fixtures](../reference/fixtures.md).

## Coverage and incremental test runners

### Measuring real Dag coverage

Pass `--cov=dags` (pointing at your configured `airflow_dags_folder`) alongside any helper package such as `--cov=src`:

```bash
pytest --cov=dags --cov=src --cov-report=term-missing
```

Measuring `--cov=src` alone misses code inside `dags/` modules, because Airflow loads Dag files directly from `airflow_dags_folder` rather than importing them from an installed `src` package.

### Keep cached `dag_bag` and `dag_corpus` suites out of `pytest-testmon`

`dag_bag` and `dag_corpus` parse the Dag folder once per worker session and cache the result (and `dag_corpus` loads a shared JSON artifact across workers). `pytest-testmon` builds a per-test line-coverage dependency graph: it attributes the entire Dag folder's import execution solely to whichever test populated the session cache first, and sees no import lines at all for tests reading a pre-built corpus artifact.

Exclude smoke, `dag_corpus`, and `dag_bag` tests when running incrementally with `pytest-testmon` (for example with `-m "not smoke"` and a dedicated marker on corpus/bag policy modules), and run those suites unconditionally in full CI checks.
