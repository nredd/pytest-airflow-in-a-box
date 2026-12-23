# Smoke Tests

One-Dag tests cannot detect failures that belong to the *set*: duplicate IDs, import-time I/O,
or a broken serialization. Choose the corpus-wide tool by the result you need:

| Tool | Question | Enable |
| --- | --- | --- |
| Smoke catalog | Does the corpus follow our policies? | `--airflow-smoke` |
| `pytest-cov` | Which Dag lines did the suite execute? | `--cov=dags` |

The catalog shares one portable `DagCorpus` across its checks. See the
[catalog reference](../reference/smoke.md) for every check, option, and scaling control.

## Turn on the catalog

```console
pytest --airflow-smoke --dag-folder=dags/
```

For a repository default, set `airflow_smoke = true` and `airflow_dags_folder = dags/`.
The catalog checks imports and duplicate IDs, serialization, scheduling, pools, top-level
secrets or I/O. An opt-in policy covers catchup. Disable policies your repository does not share.

Each enabled check is a separate `<installed-smoke.py>::smoke::<check-name>` test and JUnit
row, anchored to the plugin's installed source file for file-fingerprinting plugins. The default
catalog initializes the metadata database lazily for its integrity and pool checks; it never
starts the REST API.

Every item carries the `smoke` marker. Bare and directory runs include the catalog; file and
node-ID runs exclude it unless `-m` selects `smoke`. The
[selection reference](../reference/smoke.md#selection-and-configuration) covers filtering and
disabling.

## Dag coverage

```console
pytest --cov=dags --cov=src --cov-report=term-missing
```

Coverage needs no plugin machinery. It attributes executed lines to their real filenames, and
in-process runners measure task bodies too.

The exception is `run_dag(..., executor=...)`: its worker subprocess is outside the plugin's
coverage setup. Cover the body through an in-process rung and keep the executor test for what it
uniquely proves -- re-import and Task Execution API transport. To measure Python
subprocesses as well, coverage 7.10+ supports this configuration (also usable by executor
workers):

```toml
[tool.coverage.run]
patch = ["subprocess"]
```

For `.coveragerc`, use `[run]` with `patch = subprocess`. Subprocess coverage alone does
not make child imports visible to pytest-testmon.

The classic false green is `--cov=src` alone: 100% then measures nothing under `dags/`.
`pytest --airflow-doctor` detects a configured Dag folder outside every coverage source.

## Writing your own corpus check

`dag_corpus` exposes the same read-only, process-portable metadata used by the catalog:

```python
def test_every_dag_has_an_owner_tag(dag_corpus):
    for dag_id, dag in dag_corpus.dags.items():
        assert dag.tags, f"{dag_id} has no tags"
```

Use it for repository-specific rules over tags, task shape, schedules, or serialized structure;
use `dag_bag` when the test needs live Airflow objects. To filter one subtree without reparsing,
import `dags_under` from `pytest_airflow_in_a_box.dagcorpus`.

The shared corpus serializes every Dag because the builder cannot predict which fields a test
will inspect. Under xdist, prefer `-n auto --dist loadgroup` so corpus consumers share one
worker. See
[performance and parallelism](../reference/smoke.md#performance-and-parallelism).
