"""Unit and subprocess tests for `plugin`-module error rendering.

References:
    https://docs.pytest.org/en/stable/reference/reference.html#pytest.UsageError
"""

from __future__ import annotations

import json
from pathlib import Path
from textwrap import dedent
from types import SimpleNamespace
from typing import Any

import pytest

from painbox import plugin, smoke
from painbox._compat import AirflowCompatibilityError
from painbox.bootstrap import XDIST_WORKER_ENVIRONMENT_VARIABLE
from painbox.fixtures.dagbag import DAG_BAG_XDIST_GROUP
from painbox.fixtures.dagcorpus import DAG_CORPUS_XDIST_GROUP


def test_smoke_collection_count_includes_deselected_items(pytester: pytest.Pytester) -> None:
    """Keep the collection summary nonnegative when every smoke item is deselected.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    pytester.makepyfile("def test_regular(): pass")
    result = pytester.runpytest_subprocess(
        "--collect-only",
        "--airflow-smoke",
        "--dag-folder",
        str(dag_folder),
        "-m",
        "smoke",
        "-k",
        "does_not_match",
    )
    assert result.ret == pytest.ExitCode.NO_TESTS_COLLECTED
    output = result.stdout.str()
    assert "-6 selected" not in output
    assert "7 deselected / 0 selected" in output


@pytest.mark.parametrize(("keyword", "selected"), [("nomatch", 0), ("schedule_sanity", 1)])
def test_smoke_collectors_emit_normal_hooks(
    pytester: pytest.Pytester, keyword: str, selected: int
) -> None:
    """Report catalog and file items through pytest's collector and item hooks.

    Parameters:
        pytester: pytest.Pytester running a consumer suite.
        keyword: str selecting all or part of the catalog.
        selected: int containing the expected final selected count.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "example.py").write_text("", encoding="utf-8")
    pytester.makepyfile("def test_regular(): pass")
    pytester.makeconftest("""
import json
from pathlib import Path
items, reports = [], []
def pytest_itemcollected(item):
    items.append(item.nodeid)
def pytest_collectreport(report):
    reports.append(report.nodeid)
def pytest_sessionfinish(session):
    Path("events.json").write_text(json.dumps({"items": items, "reports": reports,
                                              "selected": session.testscollected}))
""")
    result = pytester.runpytest_subprocess(
        "--collect-only",
        "--airflow-smoke",
        "--dag-folder",
        str(dag_folder),
        "--airflow-record",
        "record.json",
        "-m",
        "smoke",
        "-k",
        keyword,
    )
    assert result.ret == (pytest.ExitCode.OK if selected else pytest.ExitCode.NO_TESTS_COLLECTED)
    events = json.loads((pytester.path / "events.json").read_text(encoding="utf-8"))
    assert events["selected"] == selected
    assert any(node.endswith("::smoke::dag-import") for node in events["items"])
    assert any(node.endswith("::smoke::test_schedule_sanity") for node in events["items"])
    assert any(node.endswith("example.py::smoke") for node in events["reports"])
    assert any(node.endswith("smoke.py::smoke") for node in events["reports"])
    assert "painbox-smoke" not in events["reports"]


def test_malformed_parse_timeout_stays_a_usage_error(pytester: pytest.Pytester) -> None:
    """Report it before collecting the catalog would turn it into a collection error.

    Parameters:
        pytester: pytest.Pytester running the catalog with a malformed ini value.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    pytester.makepyfile("def test_regular(): pass")
    result = pytester.runpytest_subprocess(
        "--airflow-smoke", "--dag-folder", str(dag_folder), "-o", "airflow_dag_parse_timeout=nope"
    )
    assert result.ret == pytest.ExitCode.USAGE_ERROR
    result.stderr.fnmatch_lines(["*`airflow_dag_parse_timeout` must be a number*"])


def test_parse_timeout_is_not_read_when_every_check_is_disabled(
    pytester: pytest.Pytester,
) -> None:
    """Leave a run without catalog items as it was.

    Parameters:
        pytester: pytest.Pytester running a fully disabled catalog.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    pytester.makepyfile("def test_regular(): pass")
    disabled = "".join(f"\n    {name}" for name in sorted(smoke._SMOKE_ITEM_NAMES))
    pytester.makeini(
        f"[pytest]\nairflow_dag_parse_timeout = nope\nairflow_smoke_disable ={disabled}\n"
    )
    result = pytester.runpytest_subprocess("--airflow-smoke", "--dag-folder", str(dag_folder))
    result.assert_outcomes(passed=1)


def test_database_incompatibility_renders_as_usage_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Render `AirflowCompatibilityError` as a single actionable usage error.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the database initialization seam.
        tmp_path: Path providing a throwaway bootstrap root.
    """

    failure = AirflowCompatibilityError("Apache Airflow 2.x is installed")

    def broken_database(root: Path) -> None:
        """Raise the representative installation failure."""

        del root
        raise failure

    monkeypatch.setattr(plugin, "ensure_database", broken_database)
    config: Any = SimpleNamespace(stash=pytest.Stash())

    with pytest.raises(pytest.UsageError, match=r"Airflow 2\.x is installed") as caught:
        plugin._ensure_database_or_usage_error(config, tmp_path)

    assert caught.value.__cause__ is failure


_BROKEN_INSTALLATION_CONFTEST = """
    import painbox.plugin as plugin
    from painbox._compat import AirflowCompatibilityError

    def _broken_database(root):
        raise AirflowCompatibilityError(
            "No Airflow distribution is installed (fake probe)"
        )

    plugin.ensure_database = _broken_database
"""

_DATABASE_SUITE = """
    import pytest

    pytestmark = pytest.mark.db_test

    def test_first() -> None:
        assert True

    def test_second() -> None:
        assert True
"""


def test_incompatibility_renders_one_error_line_in_process(
    pytester: pytest.Pytester,
) -> None:
    """Abort a single-process run with one actionable `ERROR:` line, not a traceback.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    pytester.makeconftest(_BROKEN_INSTALLATION_CONFTEST)
    pytester.makepyfile(test_broken=_DATABASE_SUITE)

    result = pytester.runpytest_subprocess()

    assert result.ret == pytest.ExitCode.USAGE_ERROR
    output = result.stdout.str() + result.stderr.str()
    assert "No Airflow distribution is installed (fake probe)" in output
    assert "INTERNALERROR" not in output


def test_incompatibility_renders_per_test_errors_under_xdist(
    pytester: pytest.Pytester,
) -> None:
    """Report the installation problem per test on xdist workers, never a crashed node.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    pytester.makeconftest(_BROKEN_INSTALLATION_CONFTEST)
    pytester.makepyfile(test_broken=_DATABASE_SUITE)

    result = pytester.runpytest_subprocess("-n", "2", "--tb=short")

    result.assert_outcomes(errors=2)
    output = result.stdout.str() + result.stderr.str()
    assert "No Airflow distribution is installed (fake probe)" in output
    assert "INTERNALERROR" not in output
    assert "crashed" not in output


_FAKE_WARNING_ENSURE_DATABASE_CONFTEST = """
    import warnings

    import painbox.plugin as plugin


    class FakeAirflowImportWarning(UserWarning):
        pass


    def _fake_ensure_database(root):
        warnings.warn(
            FakeAirflowImportWarning("simulated Airflow import-time warning")
        )


    plugin.ensure_database = _fake_ensure_database
"""

_ERROR_ON_USER_WARNING_INI = "[pytest]\nfilterwarnings =\n    error::UserWarning\n"


def test_ensure_database_warning_does_not_fail_first_test_under_xdist(
    pytester: pytest.Pytester,
) -> None:
    """Suppress a warning `ensure_database` raises, even under a user `error::` filter.

    Regression test for a latent bug (#43): on an xdist worker, the eager
    `pytest_collection_finish` database initialization is skipped, so
    `_ensure_database_or_usage_error` runs from the `pytest_runtest_setup` safety net
    instead -- inside the runtest phase's own warning context. A warning raised there
    under an active `error::` filter turned into an exception unrelated to
    `AirflowCompatibilityError`, so it went unhandled and failed the worker's first
    test with a misleading error. `_ensure_database_or_usage_error` now wraps the
    `ensure_database` call in its own default-filter warnings context, unconditionally,
    so both workers' first test passes here even with a real user `error::UserWarning`
    filter active.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    pytester.makeconftest(_FAKE_WARNING_ENSURE_DATABASE_CONFTEST)
    pytester.makeini(_ERROR_ON_USER_WARNING_INI)
    pytester.makepyfile(test_warned=_DATABASE_SUITE)

    result = pytester.runpytest_subprocess("-n", "2")

    result.assert_outcomes(passed=2)
    output = result.stdout.str() + result.stderr.str()
    assert "INTERNALERROR" not in output
    assert "crashed" not in output


_XDIST_GROUP_REPORTING_CONFTEST = """
    import json
    import os
    from pathlib import Path

    import pytest

    RECORD_DIR = Path({record_dir!r})


    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(items):
        # Every worker under real `-n` distribution collects independently and would
        # otherwise race on this write; each sees the same full pre-distribution item
        # list, so recording once from the controller/gw0 (matching
        # `plugin._warns_for_this_process`'s own election) loses no signal.
        worker = os.environ.get("PYTEST_XDIST_WORKER")
        if worker not in (None, "gw0"):
            return
        record = {{}}
        for item in items:
            marker = item.get_closest_marker("xdist_group")
            record[item.nodeid] = marker.kwargs.get("name") if marker else None
        (RECORD_DIR / "groups.json").write_text(json.dumps(record), encoding="utf-8")
"""

_COLOCATION_DAG = """
    from airflow.sdk import DAG, task

    with DAG(dag_id="colocate_dag", schedule=None, tags=["team-a"]) as dag:
        @task
        def work():
            pass

        work()
"""


def test_smoke_catalog_and_dag_bag_consumers_share_one_xdist_group(
    pytester: pytest.Pytester,
) -> None:
    """Group the smoke catalog with one `dag_bag` consumer, leaving the rest alone.

    Regression test for issue #163: under `--dist loadgroup`, an ungrouped smoke item
    could land on a different `pytest-xdist` worker than a `dag_bag` consumer, so
    the Dag folder was parsed twice, concurrently.
    `plugin._colocate_smoke_catalog_with_dag_bag` now forces every synthesized
    smoke item and exactly one `dag_bag` consumer onto the shared
    `DAG_BAG_XDIST_GROUP` -- not every consumer, so a suite with many of them does
    not have all their execution serialized onto a single worker just to save one
    parse -- and never chooses or overwrites an item that already carries its own
    explicit `xdist_group`.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))
    pytester.makepyfile(
        """
        import pytest

        def test_consumer(dag_bag):
            pass

        def test_second_consumer(dag_bag):
            pass

        @pytest.mark.xdist_group(name="user-group")
        def test_pre_grouped(dag_bag):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q", "--dist=loadgroup", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=9)
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    smoke_groups = {name: group for name, group in groups.items() if "::smoke::" in name}
    assert smoke_groups
    assert all(group == DAG_BAG_XDIST_GROUP for group in smoke_groups.values())
    consumer_group = next(
        group for name, group in groups.items() if name.endswith("::test_consumer")
    )
    second_consumer_group = next(
        group for name, group in groups.items() if name.endswith("::test_second_consumer")
    )
    pre_grouped_group = next(
        group for name, group in groups.items() if name.endswith("::test_pre_grouped")
    )
    assert consumer_group == DAG_BAG_XDIST_GROUP
    assert second_consumer_group is None
    assert pre_grouped_group == "user-group"


def test_colocation_skips_a_dag_bag_consumer_dropped_by_mark_expression(
    pytester: pytest.Pytester,
) -> None:
    """Do not group the catalog with a `dag_bag` consumer that `-m` will deselect.

    Regression test for issue #163: this plugin's collection hook is `tryfirst`, so it
    runs before `_pytest.mark`'s own `-m`/`-k` deselection (normal priority). Deciding
    co-location without predicting that would group the catalog with a consumer that
    never actually runs in this session -- a pointless `DAG_BAG_XDIST_GROUP` grouping,
    since the deselected consumer's `LIVE_DAG_BAG_KEY` cache is never actually built.
    `-m smoke` is also this plugin's own documented way to run just the catalog
    (`docs/guide/smoke-tests.md`), making this exact combination a realistic case, not
    a corner one. The deselected consumer is not itself in `groups.json` (`-m`
    deselection runs before this test's own reporting hook, at normal priority,
    dropping it from `items` first), so the only groups left to check are the smoke
    catalog's own -- which now fall back to `SMOKE_CATALOG_FALLBACK_XDIST_GROUP`
    (issue #327) rather than staying ungrouped.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))
    pytester.makepyfile(
        """
        def test_consumer(dag_bag):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q",
        "--dist=loadgroup",
        "--airflow-smoke",
        "--dag-folder",
        str(dag_folder),
        "-m",
        "smoke",
    )

    result.assert_outcomes(passed=6)
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    assert groups
    assert all(group == smoke.SMOKE_CATALOG_FALLBACK_XDIST_GROUP for group in groups.values())


def test_colocation_is_a_noop_without_the_xdist_plugin(pytester: pytest.Pytester) -> None:
    """Do not add an unregistered `xdist_group` marker when `xdist` itself is disabled.

    Regression test for issue #163: `xdist_group` is only a known marker because
    `xdist.plugin.pytest_configure` registers it. `-p no:xdist` is an ordinary way to
    force a serial run (the `dev` dependency group installs `pytest-xdist`, so it is
    always importable in this suite but not always loaded), and previously this hook
    still tried to add the marker unconditionally, aborting the run with
    `Failed: 'xdist_group' not found in \\`markers\\` configuration option` under
    `--strict-markers`.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makepyfile(
        """
        def test_consumer(dag_bag):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q",
        "-p",
        "no:xdist",
        "--strict-markers",
        "--airflow-smoke",
        "--dag-folder",
        str(dag_folder),
    )

    result.assert_outcomes(passed=7)
    output = result.stdout.str() + result.stderr.str()
    assert "INTERNALERROR" not in output


def test_colocation_fails_open_on_an_unparsable_mark_expression(pytester: pytest.Pytester) -> None:
    """Predict `-m` survival optimistically when the expression itself cannot be parsed.

    A malformed `-m` expression is invalid regardless of this plugin -- pytest's own
    `-m` handling raises a clear `UsageError` for it right after this collection hook
    returns, so `_survives_markexpr` failing open (treating the item as surviving)
    instead of raising itself just defers to that existing, correctly-typed error
    rather than crashing collection with an unrelated traceback.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makepyfile(
        """
        def test_consumer(dag_bag):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q",
        "--dist=loadgroup",
        "--airflow-smoke",
        "--dag-folder",
        str(dag_folder),
        "-m",
        "(",
    )

    assert result.ret == pytest.ExitCode.USAGE_ERROR
    output = result.stdout.str() + result.stderr.str()
    assert "INTERNALERROR" not in output


def test_missing_anchor_warns_when_every_dag_bag_consumer_is_pre_grouped(
    pytester: pytest.Pytester,
) -> None:
    """Warn when every `dag_bag` consumer already carries its own `xdist_group`.

    Regression test for issue #242. `docs/internals/test-environments.md` and
    `_compat/seed.py` actively tell users to hand-write `xdist_group` to avoid
    metadata-database seed collisions, so a suite where *every* consumer is pre-grouped
    is a realistic outcome of following the documentation -- and it leaves the catalog
    with no eligible anchor. The pre-existing behavior was to return silently, costing
    one extra full Dag parse with no signal at all; the catalog now also falls back to
    grouping with itself (`SMOKE_CATALOG_FALLBACK_XDIST_GROUP`, issue #327), so it stays
    on one worker even though it lost its `dag_bag` anchor.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))
    pytester.makepyfile(
        """
        import pytest

        @pytest.mark.xdist_group(name="user-group")
        def test_pre_grouped(dag_bag):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q", "--dist=loadgroup", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=7)
    output = result.stdout.str() + result.stderr.str()
    assert "SmokeColocationWarning" in output
    assert "carries an explicit `xdist_group` marker" in output
    assert "adding one full Dag parse to this run" in output
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    smoke_groups = {name: group for name, group in groups.items() if "::smoke::" in name}
    assert smoke_groups
    assert all(
        group == smoke.SMOKE_CATALOG_FALLBACK_XDIST_GROUP for group in smoke_groups.values()
    )
    pre_grouped_group = next(
        group for name, group in groups.items() if name.endswith("::test_pre_grouped")
    )
    assert pre_grouped_group == "user-group"


def test_missing_anchor_warns_when_the_mark_expression_drops_every_dag_bag_consumer(
    pytester: pytest.Pytester,
) -> None:
    """Warn when `-m` is about to deselect every `dag_bag` consumer in the run.

    Companion to `test_colocation_skips_a_dag_bag_consumer_dropped_by_mark_expression`,
    which pins the *grouping* decision; this pins the diagnostic that decision now
    emits. `-m smoke` is the documented way to run just the catalog, so this is the
    case a user most easily stumbles into.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makepyfile(
        """
        def test_consumer(dag_bag):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q",
        "--dist=loadgroup",
        "--airflow-smoke",
        "--dag-folder",
        str(dag_folder),
        "-m",
        "smoke",
    )

    result.assert_outcomes(passed=6)
    output = result.stdout.str() + result.stderr.str()
    assert "SmokeColocationWarning" in output
    assert "is about to be deselected by the active `-m` expression" in output


def test_smoke_only_run_falls_back_to_one_xdist_group_under_dash_n(
    pytester: pytest.Pytester,
) -> None:
    """Group every smoke item together on a real `-n 3 --dist loadgroup` run.

    Regression test for issue #327: a smoke-only invocation (`-m smoke`, no
    `dag_bag`/`dag_corpus` consumer in the run) had no anchor to group onto, so the
    old silent-and-ungrouped branch let `--dist loadgroup` load-balance the bundled
    smoke items individually across workers -- each one independently calling
    `dagcorpus.get_dag_corpus`, which decodes and retains the full serialized corpus
    in that worker's own `session.stash`. Reproduces the reported invocation shape
    (`pytest --airflow-smoke -m smoke -n auto --dist loadgroup`) at a smaller scale
    and pins that every smoke item now shares one `xdist_group`, regardless of which
    of the `-n 3` workers ends up running it.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))

    result = pytester.runpytest_subprocess(
        "-q",
        "-n",
        "3",
        "--dist=loadgroup",
        "--airflow-smoke",
        "-m",
        "smoke",
        "--dag-folder",
        str(dag_folder),
    )

    result.assert_outcomes(passed=6)
    output = result.stdout.str() + result.stderr.str()
    assert "SmokeColocationWarning" not in output
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    smoke_groups = {name: group for name, group in groups.items() if "::smoke::" in name}
    assert smoke_groups
    assert all(
        group == smoke.SMOKE_CATALOG_FALLBACK_XDIST_GROUP for group in smoke_groups.values()
    )


def test_missing_anchor_is_silent_when_the_run_has_no_dag_bag_consumer(
    pytester: pytest.Pytester,
) -> None:
    """Stay silent, but still fall back-group, when the run has no `dag_bag` consumer.

    The branch that keeps issue #242's diagnostic from firing on every ordinary
    smoke-only run: with no consumer anywhere, there was never a live `DagBag` to
    reuse, so warning about a missed anchor would be pure noise. But the catalog still
    needs to end up on one worker -- `_group_smoke_catalog_fallback` groups every
    smoke item under `SMOKE_CATALOG_FALLBACK_XDIST_GROUP` here, closing issue #327
    (an ungrouped catalog was otherwise load-balanced item-by-item across workers,
    each one independently decoding and retaining the full serialized `DagCorpus`).

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))
    pytester.makepyfile(
        """
        def test_no_fixtures():
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q", "--dist=loadgroup", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=7)
    output = result.stdout.str() + result.stderr.str()
    assert "SmokeColocationWarning" not in output
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    smoke_groups = {name: group for name, group in groups.items() if "::smoke::" in name}
    assert smoke_groups
    assert all(
        group == smoke.SMOKE_CATALOG_FALLBACK_XDIST_GROUP for group in smoke_groups.values()
    )


def test_a_derived_fixture_consumer_still_anchors_the_smoke_catalog(
    pytester: pytest.Pytester,
) -> None:
    """Anchor the catalog on a test reaching `dag_bag` through a project fixture.

    Issue #242 reported that migrating tests off the literal `dag_bag` fixture and
    onto scoped, derived fixtures left the catalog with no anchor. It does not:
    `plugin._requires_dag_bag` reads `item.fixturenames`, which pytest assigns from
    the full fixture *closure* (`fixtureinfo.names_closure`), so a project fixture
    declaring `dag_bag` as a parameter puts `dag_bag` in every consuming test's
    closure. This pins that reported repro as *not* reproducing.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(
        _XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir))
        + """

    @pytest.fixture
    def subdir_bag(dag_bag):
        return dag_bag
"""
    )
    pytester.makepyfile(
        """
        def test_derived_consumer(subdir_bag):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q", "--dist=loadgroup", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=7)
    output = result.stdout.str() + result.stderr.str()
    assert "SmokeColocationWarning" not in output
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    smoke_groups = {name: group for name, group in groups.items() if "::smoke::" in name}
    assert smoke_groups
    assert all(group == DAG_BAG_XDIST_GROUP for group in smoke_groups.values())
    derived_group = next(
        group for name, group in groups.items() if name.endswith("::test_derived_consumer")
    )
    assert derived_group == DAG_BAG_XDIST_GROUP


def test_missing_anchor_warning_names_every_distinct_reason_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Join distinct disqualification reasons and drop repeats, preserving order.

    A suite can disqualify several consumers for the same reason; repeating it once
    per consumer would make the message scale with suite size instead of with the
    number of distinct problems. `dict.fromkeys` dedupes without sorting, so the
    message reads in the order collection actually hit the reasons.

    The worker variable is cleared because `_warn_missing_anchor` elects `gw0` to issue
    the warning: this test asserts the message shape, not the election, and would
    otherwise pass or fail on which worker xdist happened to hand it.

    Parameters:
        monkeypatch: pytest.MonkeyPatch clearing the outer run's worker identity.
    """

    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    with pytest.warns(smoke.SmokeColocationWarning) as caught:
        plugin._warn_missing_anchor(
            fixture_name=plugin.DAG_BAG_FIXTURE_NAME,
            group_name=DAG_BAG_XDIST_GROUP,
            verb="anchor",
            reasons=(
                plugin._PRE_GROUPED_ANCHOR_REASON,
                plugin._DESELECTED_ANCHOR_REASON,
                plugin._PRE_GROUPED_ANCHOR_REASON,
            ),
        )

    message = str(caught[0].message)
    assert message.count(plugin._PRE_GROUPED_ANCHOR_REASON) == 1
    assert message.count(plugin._DESELECTED_ANCHOR_REASON) == 1
    assert f"{plugin._PRE_GROUPED_ANCHOR_REASON} or {plugin._DESELECTED_ANCHOR_REASON}" in message


@pytest.mark.parametrize(
    ("worker", "loadgroup", "expected"),
    [
        (None, False, False),
        (None, True, False),
        ("gw0", False, True),
        ("gw0", True, False),
    ],
)
def test_xdist_worker_without_loadgroup_detects_a_distributing_worker(
    monkeypatch: pytest.MonkeyPatch,
    pytestconfig: pytest.Config,
    worker: str | None,
    loadgroup: bool,
    expected: bool,
) -> None:
    """Detect a distributing worker whose dist mode makes `xdist_group` inert.

    `xdist.remote.setup_config` resets a worker's `dist` option to `"no"`, keeping only
    the synthetic `loadgroup` boolean, so the worker environment variable is the only
    surviving evidence that the run is distributed at all. Both halves matter: without
    the environment variable a plain serial run would be reported as degraded, and
    without the `loadgroup` check a correctly-configured `loadgroup` worker would be.

    Parameters:
        monkeypatch: pytest.MonkeyPatch setting or clearing the xdist worker variable.
        pytestconfig: pytest.Config providing a real config to override options on.
        worker: str | None naming the simulated xdist worker, or None when serial.
        loadgroup: bool simulating xdist's surviving `loadgroup` option on a worker.
        expected: bool naming the expected detection result.
    """

    if worker is None:
        monkeypatch.delenv(XDIST_WORKER_ENVIRONMENT_VARIABLE, raising=False)
    else:
        monkeypatch.setenv(XDIST_WORKER_ENVIRONMENT_VARIABLE, worker)
    # Mirror what `xdist.remote.setup_config` leaves behind on a real worker: `dist`
    # reset to `"no"`, with the original choice surviving only as `loadgroup`.
    monkeypatch.setattr(pytestconfig.option, "dist", "no", raising=False)
    monkeypatch.setattr(pytestconfig.option, "loadgroup", loadgroup, raising=False)

    assert plugin._xdist_worker_without_loadgroup(pytestconfig) is expected


def test_smoke_catalog_and_every_dag_corpus_consumer_share_one_xdist_group(
    pytester: pytest.Pytester,
) -> None:
    """Group the smoke catalog with EVERY `dag_corpus` consumer, unlike `dag_bag`'s anchor.

    Issue #277: `_colocate_dag_corpus_consumers` deliberately groups every surviving
    `dag_corpus` consumer, not just one -- `dag_corpus` consumers are expected to be
    few, cheap, read-only metadata checks, so colocating all of them costs nothing extra
    (contrast `test_smoke_catalog_and_dag_bag_consumers_share_one_xdist_group`, which
    pins the single-anchor behavior for `dag_bag`). An item that already carries its own
    explicit `xdist_group` is still never chosen or overwritten.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))
    pytester.makepyfile(
        """
        import pytest

        def test_consumer(dag_corpus):
            pass

        def test_second_consumer(dag_corpus):
            pass

        @pytest.mark.xdist_group(name="user-group")
        def test_pre_grouped(dag_corpus):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q", "--dist=loadgroup", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=9)
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    smoke_groups = {name: group for name, group in groups.items() if "::smoke::" in name}
    assert smoke_groups
    assert all(group == DAG_CORPUS_XDIST_GROUP for group in smoke_groups.values())
    consumer_group = next(
        group for name, group in groups.items() if name.endswith("::test_consumer")
    )
    second_consumer_group = next(
        group for name, group in groups.items() if name.endswith("::test_second_consumer")
    )
    pre_grouped_group = next(
        group for name, group in groups.items() if name.endswith("::test_pre_grouped")
    )
    assert consumer_group == DAG_CORPUS_XDIST_GROUP
    assert second_consumer_group == DAG_CORPUS_XDIST_GROUP
    assert pre_grouped_group == "user-group"


def test_dag_corpus_colocation_takes_precedence_over_dag_bag_colocation(
    pytester: pytest.Pytester,
) -> None:
    """Join the smoke catalog to `DAG_CORPUS_XDIST_GROUP`, never `DAG_BAG_XDIST_GROUP`.

    Pins the precedence rule from issue #277: `pytest_collection_modifyitems` runs the
    `dag_corpus` co-location pass first, and when it groups anything, hands the
    `dag_bag` pass an empty `smoke_items` list -- so a run with both kinds of consumer
    never has the smoke catalog claimed by both groups, and the `dag_bag` pass's own
    anchor search never even runs against `test_bag_consumer` here.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))
    pytester.makepyfile(
        """
        def test_bag_consumer(dag_bag):
            pass

        def test_corpus_consumer(dag_corpus):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q", "--dist=loadgroup", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=8)
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    smoke_groups = {name: group for name, group in groups.items() if "::smoke::" in name}
    assert smoke_groups
    assert all(group == DAG_CORPUS_XDIST_GROUP for group in smoke_groups.values())
    bag_group = next(
        group for name, group in groups.items() if name.endswith("::test_bag_consumer")
    )
    corpus_group = next(
        group for name, group in groups.items() if name.endswith("::test_corpus_consumer")
    )
    assert bag_group is None
    assert corpus_group == DAG_CORPUS_XDIST_GROUP


def test_missing_dag_corpus_anchor_warns_when_every_consumer_is_pre_grouped(
    pytester: pytest.Pytester,
) -> None:
    """Warn when every `dag_corpus` consumer already carries its own `xdist_group`.

    Companion to `test_missing_anchor_warns_when_every_dag_bag_consumer_is_pre_grouped`
    for the `dag_corpus` pass: with no eligible consumer to group the catalog onto, the
    corpus builder parses the Dag folder itself, and that now costs a diagnostic instead
    of a silent extra parse. The run has no `dag_bag` consumer at all, so the
    `_colocate_smoke_catalog_with_dag_bag` pass that runs next finds no anchor either
    and falls the catalog back to grouping with itself
    (`SMOKE_CATALOG_FALLBACK_XDIST_GROUP`, issue #327) rather than leaving it
    ungrouped.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))
    pytester.makepyfile(
        """
        import pytest

        @pytest.mark.xdist_group(name="user-group")
        def test_pre_grouped(dag_corpus):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q", "--dist=loadgroup", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=7)
    output = result.stdout.str() + result.stderr.str()
    assert "SmokeColocationWarning" in output
    assert "carries an explicit `xdist_group` marker" in output
    assert "adding one full Dag parse to this run" in output
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    smoke_groups = {name: group for name, group in groups.items() if "::smoke::" in name}
    assert smoke_groups
    assert all(
        group == smoke.SMOKE_CATALOG_FALLBACK_XDIST_GROUP for group in smoke_groups.values()
    )
    pre_grouped_group = next(
        group for name, group in groups.items() if name.endswith("::test_pre_grouped")
    )
    assert pre_grouped_group == "user-group"


def test_dag_corpus_colocation_is_a_noop_without_loadgroup_dist(
    pytester: pytest.Pytester,
) -> None:
    """Leave every item ungrouped when `--dist=loadgroup` is not in effect.

    Coverage pin for `_colocate_dag_corpus_consumers`'s early return: a `dag_corpus`
    consumer exists, but a plain serial run never even scans for one.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    record_dir = pytester.path / "records"
    record_dir.mkdir()
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeconftest(_XDIST_GROUP_REPORTING_CONFTEST.format(record_dir=str(record_dir)))
    pytester.makepyfile(
        """
        def test_consumer(dag_corpus):
            pass
        """
    )

    result = pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=7)
    groups = json.loads((record_dir / "groups.json").read_text(encoding="utf-8"))
    assert all(group is None for group in groups.values())


def test_dag_corpus_request_forces_serialization_without_loadgroup_dist(
    pytester: pytest.Pytester,
) -> None:
    """Serialize every Dag for a `dag_corpus` consumer even without `--dist loadgroup`.

    Xdist co-location is optional; complete serialization does not depend on it,
    even when serialization-backed smoke checks are disabled.

    Parameters:
        pytester: pytest.Pytester running the generated suite in a subprocess.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "colocate.py").write_text(dedent(_COLOCATION_DAG), encoding="utf-8")
    pytester.makeini(
        "[pytest]\n"
        "airflow_smoke = true\n"
        "airflow_smoke_disable =\n"
        "    test_dag_serialization_roundtrip\n"
        "    test_schedule_sanity\n"
    )
    pytester.makepyfile(
        """
        def test_consumer(dag_corpus):
            dag = dag_corpus.dags["colocate_dag"]
            assert dag.serialized is not None
        """
    )

    result = pytester.runpytest_subprocess("-q", f"--dag-folder={dag_folder}")

    assert result.ret == pytest.ExitCode.OK
    output = result.stdout.str() + result.stderr.str()
    assert "INTERNALERROR" not in output


def test_missing_dag_corpus_anchor_warning_names_every_distinct_reason_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Join distinct disqualification reasons and drop repeats, preserving order.

    Mirrors `test_missing_anchor_warning_names_every_distinct_reason_once` for the
    `dag_corpus` pass's call into the shared `_warn_missing_anchor`, which reuses the
    exact same disqualification reason constants since both passes share
    `_anchor_disqualification` -- including that test's reason for clearing the worker
    variable.

    Parameters:
        monkeypatch: pytest.MonkeyPatch clearing the outer run's worker identity.
    """

    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    with pytest.warns(smoke.SmokeColocationWarning) as caught:
        plugin._warn_missing_anchor(
            fixture_name=plugin.DAG_CORPUS_FIXTURE_NAME,
            group_name=DAG_CORPUS_XDIST_GROUP,
            verb="join",
            reasons=(
                plugin._PRE_GROUPED_ANCHOR_REASON,
                plugin._DESELECTED_ANCHOR_REASON,
                plugin._PRE_GROUPED_ANCHOR_REASON,
            ),
        )

    message = str(caught[0].message)
    assert message.count(plugin._PRE_GROUPED_ANCHOR_REASON) == 1
    assert message.count(plugin._DESELECTED_ANCHOR_REASON) == 1
    assert f"{plugin._PRE_GROUPED_ANCHOR_REASON} or {plugin._DESELECTED_ANCHOR_REASON}" in message
