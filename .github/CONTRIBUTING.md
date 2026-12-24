# Contributing to `painbox`

This repository (`nredd/pytest-airflow-in-a-box`) ships the canonical `painbox` Python package under `src/painbox/` (published on PyPI as `pytest-airflow-in-a-box`).

## Setup

Use Python 3.11 or newer and install the locked development environment and git hooks:

```console
make install
```

`make install` runs `uv sync` and `uv run prek install`, which registers the pre-commit and pre-push hooks that gate every commit. Running checks manually (`make lint`, etc.) does not replace installing the hooks -- install them first.

For the disposable Postgres backend extra, run:

```console
make install-postgres
```

The default `dev` dependency group carries Airflow 3.x. To experiment against an Airflow 2.x resolution instead (the `airflow2` extra intentionally conflicts with the default `dev` group in `pyproject.toml`):

```console
uv sync --no-default-groups --extra airflow2
```

## Before opening a pull request

Run the full local gate and repository hooks:

```console
make all
uv run prek run --all-files
```

`make all` runs `format`, `lint`, `type`, `test`, `lock`, `build`, and `docs-build` (`mkdocs build --strict`). Run `make help` to list every Makefile target.

Contributor standards:

- Changes require tests, complete type annotations, and updated documentation for public behavior.
- Fix type and lint failures at the source. Inline suppression directives (`noqa`, `type: ignore`, `ty: ignore`, `pylint: disable`) are rejected by `prek` hooks and `ty` configuration (`respect-type-ignore-comments = false`).
- Keep `src/painbox/plugin.py` import-light -- never import `airflow` at module scope outside `TYPE_CHECKING`.

## The coverage gate

`make test` enforces 100% branch coverage (`fail_under = 100` in `[tool.coverage.report]`), checked locally and in CI as the union across the compatibility matrix:

- **Subprocess measurement.** Many tests invoke the plugin via `pytester.runpytest_subprocess`. `[tool.coverage.run]` sets `patch = ["subprocess"]` and `parallel = true`, and `make test` runs `COVERAGE_FILE=$(CURDIR)/.coverage uv run coverage run -m pytest -v`, `uv run coverage combine`, and `uv run coverage report`. Plain `uv run pytest` skips subprocess coverage and undercounts -- use `make test` for the real gate.
- **Parallel CI parity.** Run `make test-xdist` (`uv run pytest -n auto --dist loadgroup`) before pushing to catch xdist-only contention. That target omits the coverage gate because `SERIAL_ONLY` tests skip themselves on xdist workers.
- **Platform probe doubles.** OS-specific branches (such as `ctypes.CDLL` calls in `src/painbox/storage/locate.py`) are covered by fake platform doubles (`_FakeLinuxLibc` / `_FakeDarwinLibc` in `tests/storage/test_locate.py`) rather than platform-gated coverage exclusions. Follow that pattern for new OS-specific code.

## Reproducing CI locally

Run the Linux GitHub Actions workflow locally with [act](https://nektosact.com/):

```console
act pull_request
```

`act` cannot reproduce native macOS, ARM Linux, or Alpine/musl legs in `.github/workflows/ci.yml`; those require a real pull request.

### Concurrent local runs (`pytest-current` symlink race)

Running two test suites from this repository at the same time (for example, across two worktrees) can occasionally exit non-zero even when every test passed:

```text
FileNotFoundError: .../pytest-current
```

This race comes from pytest cleaning up its dangling `pytest-current` symlink under the shared `pytest-of-<user>/` directory, made more frequent by this repository's `tmp_path_retention_policy = "failed"` setting. `painbox`'s own isolated `AIRFLOW_HOME` is unaffected (it uses a per-session `mkdtemp` outside `pytest-of-<user>/`).

Avoid the race with either option:

- `uv run pytest -o tmp_path_retention_policy=all` removes the precondition at no extra setup cost.
- `PYTEST_DEBUG_TEMPROOT=<dir>` relocates pytest's `pytest-of-<user>/` root without touching `TMPDIR` (unlike setting `TMPDIR` or `--basetemp`, which redirects `painbox`'s `AIRFLOW_HOME` storage ladder onto the `caller-temp` rung).

## The `_compat/` architecture

All runtime dependence on Apache Airflow internals lives behind `src/painbox/_compat/`. Outside that subpackage, shipped source files may only import `airflow` under `if TYPE_CHECKING:`.

### AST seam enforcement

`tests/compat/test_seam.py` walks every `.py` file under `src/painbox/` outside `_compat/` with `ast` and fails on any runtime `airflow` import -- including plain imports, imports inside function bodies or `except` blocks, and literal dynamic `import_module("airflow...")` / `__import__("airflow...")` calls. `_KNOWN_LEAKS` is empty; keep it empty.

### Capabilities, certification, and probes

`src/painbox/_compat/capabilities.py` lazily probes the installed Airflow environment (never comparing raw version strings to guess behavior) using four patterns: resolving required module attributes, inspecting callable parameter signatures, inspecting Pydantic model fields, and mapping known layouts onto closed enums. The result is cached once per process as an immutable `AirflowCapabilities` value.

Certification combines two layers:

- **`_CERTIFIED_CAPABILITIES`** -- hand-maintained contract rows for every certified Airflow release (`3.1.0`-`3.4.1` and the closed 2.x bridge tier `2.7.3`, `2.8.4`, `2.9.3`, `2.10.5`, `2.11.2`). On a certified release, live probes are verified against that row and any mismatch raises `AirflowCompatibilityError`.
- **`_REQUIRED_SYMBOLS_BY_FAMILY`** -- verifies every additional private symbol `painbox` relies on for the installed family.

Uncertified Airflow 3 releases at or above `MIN_V3_RELEASE` (`3.1.0`) resolve on the `CertificationTier.PROBED` tier (emitting `UncertifiedAirflowWarning` and reporting `DEGRADED` in `--airflow-doctor`) rather than hard-failing.

### Weekly Airflow canary

`.github/workflows/canary.yml` runs weekly (and on `workflow_dispatch`): it resolves the newest `apache-airflow-core>=3.1,<4` release, runs `-m compat`, and then runs `painbox.certification.certification_probe_report()`, which intentionally fails on any uncertified release and opens or updates a `ci`-labeled issue with the resolved package list so certification lands before users hit the degraded tier.

### Adapted upstream code and provenance

When adapting upstream Airflow implementation details or verifying certified contracts against a new release, record the exact upstream files, commits, or wheel versions in [`docs/PROVENANCE.md`](https://github.com/nredd/pytest-airflow-in-a-box/blob/main/docs/PROVENANCE.md).

## Adding a consumer-contract test (`tests/enduser/`)

`tests/enduser/` is the consumer contract executed across the full CI compatibility matrix (Airflow 3.1-3.4 across Python 3.11-3.14 on Linux, macOS, ARM Linux, Alpine/musl, and Postgres, plus the Airflow 2.7-2.11 legs on Linux/SQLite -- see `.github/workflows/ci.yml`).

When adding a test to `tests/enduser/`:

- Set `pytestmark = pytest.mark.compat` at module level (add `pytest.mark.requires_airflow3` for Airflow 3-only surfaces, and `@pytest.mark.db_test` where DB access is needed).
- Drive real Dags, operators, sensors, or providers through `painbox`'s public fixtures (`run_task`, `dag_maker`, `run_dag`, `dag_bag`, `airflow_components`, etc.) rather than internal helpers. For real setuptools entry-point discovery, follow `tests/enduser/test_isolated_discovery.py` with `@pytest.mark.airflow_isolated`.
- Keep every test xdist-safe: use unique `dag_id`s and never call `clear_db()` inside parallelized tests. Verify with `make test-xdist`.
- If a test requires an Airflow internal not yet wrapped, add the shim under `src/painbox/_compat/` with a corresponding probe in `src/painbox/_compat/capabilities.py` first.

## Pytest compatibility

Maintain support for `pytest>=8` alongside the newest pytest releases. Pytest 9.2 uses structured node IDs while `pytest-xdist` 3.8 still writes legacy `_nodeid` grouping suffixes; `src/painbox/_pytest_compat.py` reconciles those writes after collection hooks (covered by `tests/enduser/test_parallel_collection.py`). Nested `pytester` runs disable AnyIO's unrelated pytest plugin so its import-time deprecations do not contaminate exact warning assertions.

## Good first issues and security

- Issues labeled [`good first issue`](https://github.com/nredd/pytest-airflow-in-a-box/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22) are scoped for first-time contributors.
- Report security issues through [`SECURITY.md`](SECURITY.md), not a public issue.
