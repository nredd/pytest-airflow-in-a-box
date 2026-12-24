# CI and GitHub Action

Run your `painbox` test suite in CI against exact, constraints-pinned Apache Airflow releases. This guide covers the official composite GitHub Action (`nredd/pytest-airflow-in-a-box/action@v0`) and a generic Linux/macOS CI recipe for any runner.

For the full list of certified Airflow and Python versions and manual constrained installation commands, see [Installation and compatibility](../reference/compatibility.md). For parallel execution and artifact scoping details, see [Environment, state, API, and xdist](environments.md).

## Using the GitHub Action

`nredd/pytest-airflow-in-a-box/action@v0` provisions a `uv`-managed virtual environment (`.venv-painbox`) pinned to Apache Airflow's official constraints file and installs `painbox` (published on PyPI as `pytest-airflow-in-a-box`) from PyPI.

### Minimal single-version workflow

```yaml
name: Tests

on:
  pull_request:
  push:
    branches: [main]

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
      - run: ${{ steps.airflow.outputs.python-path }} -m pytest -v
```

### Airflow x Python matrix with custom requirements and reports

Use a matrix of certified Airflow and Python pairs, install your Dag repository's extra providers or operators via `requirements-file`, and enable `report-dir` to collect JUnit XML and debug logs even when tests fail:

```yaml
name: Airflow Matrix

on:
  pull_request:
  push:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    strategy:
      fail-fast: false
      matrix:
        include:
          - airflow-version: "3.1.8"
            python-version: "3.11"
            extra: airflow3
          - airflow-version: "3.2.2"
            python-version: "3.12"
            extra: airflow3
          - airflow-version: "3.3.2"
            python-version: "3.13"
            extra: airflow3
          - airflow-version: "3.4.1"
            python-version: "3.14"
            extra: airflow3
          - airflow-version: "2.11.2"
            python-version: "3.12"
            extra: airflow2
    steps:
      - uses: actions/checkout@v4
      - id: airflow
        uses: nredd/pytest-airflow-in-a-box/action@v0
        with:
          airflow-version: ${{ matrix.airflow-version }}
          python-version: ${{ matrix.python-version }}
          extra: ${{ matrix.extra }}
          # plugin-version: "0.13.1"  # Optional: pin an exact PyPI release
          requirements-file: requirements-dags.txt
          report-dir: ${{ github.workspace }}/reports
      - name: Run tests
        run: ${{ steps.airflow.outputs.python-path }} -m pytest -v
      - name: Upload test reports
        if: always()
        uses: actions/upload-artifact@v4
        with:
          name: reports-${{ matrix.airflow-version }}-py${{ matrix.python-version }}
          path: ${{ github.workspace }}/reports
          retention-days: 7
          if-no-files-found: warn
```

Key details in this workflow:

- **`report-dir` and `PYTEST_ADDOPTS`.** When `report-dir` is set, the action creates the directory and appends `--junit-xml=<dir>/pytest.xml`, `--log-file=<dir>/pytest.log`, and `--log-file-level=DEBUG` (properly shell-quoted) to `PYTEST_ADDOPTS` in `GITHUB_ENV`. A plain `pytest` invocation picks them up automatically. Pass a literal path (such as `${{ github.workspace }}/reports`) to `actions/upload-artifact` with `if: always()` and `if-no-files-found: warn` -- if provisioning fails, `steps.airflow.outputs.report-dir` is empty and referencing it directly would fail the upload step.
- **Keep `logging` and `junitxml` enabled.** Because `report-dir` injects `--junit-xml` and `--log-file` into `PYTEST_ADDOPTS`, do not pass `-p no:logging` or `-p no:junitxml` to pytest, or pytest will reject those flags.
- **`extra: airflow2` two-pass install.** When `extra` is `airflow2`, the action runs the two-pass constrained install described in [Installation and compatibility](../reference/compatibility.md#airflow-2-two-pass-install). On `airflow3`, everything installs in one constraints-pinned pass.
- **Pinning for reproducibility and security.** Set `plugin-version` to pin an exact `painbox` release instead of floating on the latest PyPI version, and pin the action itself to a full commit SHA (for example, `uses: nredd/pytest-airflow-in-a-box/action@<40-char-sha> # v0`) when your repository requires immutable action references.

## Action inputs and outputs

Derived directly from `action.yml`:

### Inputs

| Input | Required | Default | Description |
| --- | --- | --- | --- |
| `airflow-version` | Yes | -- | Exact Apache Airflow release in `X.Y.Z` format (for example, `"3.4.1"`). |
| `python-version` | Yes | -- | Python version in `X.Y` format (for example, `"3.12"`). |
| `extra` | No | `"airflow3"` | `painbox` extra to install: `"airflow3"` or `"airflow2"`. |
| `plugin-version` | No | `""` | Exact `painbox` release to install from PyPI. Defaults to the latest release when omitted. |
| `uv-version` | No | `"0.14.0"` | `uv` version to install and use for environment provisioning. |
| `working-directory` | No | `"."` | Directory where `.venv-painbox` is created and where relative `requirements-file` and `report-dir` paths resolve. |
| `requirements-file` | No | `""` | Optional path (relative to `working-directory`) to a requirements file installed into `.venv-painbox` after the primary install. |
| `report-dir` | No | `""` | Optional directory (relative to `working-directory`, or absolute) for `pytest.log` and `pytest.xml`. Appends `--junit-xml`, `--log-file`, and `--log-file-level=DEBUG` to `PYTEST_ADDOPTS`. Requires pytest's `logging` and `junitxml` plugins to stay enabled. |

### Outputs

| Output | Description |
| --- | --- |
| `python-path` | Absolute path to the provisioned virtual environment's Python interpreter (`<venv-path>/bin/python`). |
| `venv-path` | Absolute path to the provisioned `.venv-painbox` directory, for invoking console scripts directly. |
| `report-dir` | Absolute path to the report artifact directory, or empty when the `report-dir` input was not set. |

## Generic Linux and macOS CI recipe

On GitLab CI, Buildkite, CircleCI, Jenkins, or any shell-based runner without GitHub Actions, create a virtual environment with `uv venv`, install `pytest-airflow-in-a-box[airflow3,xdist]` (or `[airflow2,xdist]`) using the constrained install commands in [Installation and compatibility](../reference/compatibility.md#constrained-installation), install any repository requirements (`-r requirements-dags.txt`), and run pytest with parallel grouping and report flags:

```sh
set -eu

.venv-ci/bin/pytest -v \
  -n auto --dist loadgroup \
  --junit-xml=reports/pytest.xml \
  --log-file=reports/pytest.log \
  --log-file-level=DEBUG
```

### Adding a Postgres metadata database leg

SQLite catches the vast majority of Dag and task regressions quickly. To add a dedicated Postgres leg on any runner with a reachable Docker daemon, include the `postgres` extra alongside your constrained install (for example `"pytest-airflow-in-a-box[airflow3,postgres,xdist]"`) and pass `--airflow-db-backend=postgres`:

```sh
.venv-ci/bin/pytest -v \
  --airflow-db-backend=postgres \
  -n auto --dist loadgroup
```

`painbox` provisions one disposable `postgres:16-alpine` container via `testcontainers` for the controller and shares its connection URL with every local xdist worker, stopping the container automatically at teardown.
