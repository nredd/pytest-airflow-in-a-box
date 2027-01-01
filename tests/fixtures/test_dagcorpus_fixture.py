"""Test the public, Dag corpus fixture.

References:
    https://docs.pytest.org/en/stable/how-to/fixtures.html
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Final

import pytest

from painbox import dagcorpus
from painbox.fixtures import dagcorpus as fixtures_dagcorpus


def test_dag_corpus_fixture_delegates_to_get_dag_corpus(monkeypatch: pytest.MonkeyPatch) -> None:
    """Return whatever `get_dag_corpus` resolves, called with the session and config.

    `fixtures/dagcorpus.py::dag_corpus` imports `get_dag_corpus` locally, deferred to
    avoid a circular import through this package's `__init__.py` -- so the seam to
    patch is the core `dagcorpus` module's attribute, not this fixture module's. The raw
    function runs via `__wrapped__`: a `@pytest.fixture`-decorated callable now fails
    loudly if called directly (see `tests/compat/test_v2_gates.py` for the same idiom).
    """

    calls: list[tuple[object, object]] = []
    sentinel: Any = SimpleNamespace(dags={"a": object()})

    def _fake_get_dag_corpus(session: object, config: object) -> Any:
        calls.append((session, config))
        return sentinel

    monkeypatch.setattr(dagcorpus, "get_dag_corpus", _fake_get_dag_corpus)
    session: Any = SimpleNamespace()
    request: Any = SimpleNamespace(session=session)
    pytestconfig: Any = SimpleNamespace()

    fixture_module: Any = fixtures_dagcorpus
    raw = fixture_module.dag_corpus.__wrapped__
    result = raw(request, pytestconfig)

    assert result is sentinel
    assert calls == [(session, pytestconfig)]


def test_dag_corpus_fixture_does_not_touch_bootstrap_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Never resolve bootstrap state or the database from the fixture wrapper itself.

    Regression pin contrasting with `dag_bag`'s fixture, which calls
    `ensure_database(get_bootstrap_state(pytestconfig).root)` unconditionally before
    delegating (`fixtures/dagbag.py::dag_bag`). `dag_corpus`'s builder already
    initializes the database conditionally, deep inside `_build_dag_corpus`, only when
    parse-time secrets resolution needs it -- forcing it here would make a
    `dag_corpus`-only run pay the one-time migration cost even when nothing needs it. A
    `pytestconfig` double with no `.stash` attribute makes any accidental
    `get_bootstrap_state(pytestconfig)` call raise immediately, since that helper reads
    `config.stash[STATE_KEY]`.
    """

    sentinel: Any = SimpleNamespace(dags={})
    monkeypatch.setattr(dagcorpus, "get_dag_corpus", lambda _session, _config: sentinel)
    request: Any = SimpleNamespace(session=SimpleNamespace())
    pytestconfig: Any = SimpleNamespace()  # deliberately carries no `.stash`

    fixture_module: Any = fixtures_dagcorpus
    raw = fixture_module.dag_corpus.__wrapped__
    result = raw(request, pytestconfig)

    assert result is sentinel


def test_dag_corpus_fixture_exposes_parsed_dags_tags_and_import_errors(
    pytester: pytest.Pytester,
) -> None:
    """Expose parsed Dag metadata and retained import errors.

    The `dag_corpus.dags` membership assertion is the issue's literal acceptance example.
    """

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(
        'from airflow.sdk import DAG\n\nsome_dag = DAG(dag_id="some_dag", tags=["team-a"])\n',
        encoding="utf-8",
    )
    (dag_folder / "broken.py").write_text('raise RuntimeError("nope")\n', encoding="utf-8")
    pytester.makepyfile(
        """
        def test_x(dag_corpus):
            assert "some_dag" in dag_corpus.dags
            dag = dag_corpus.dags["some_dag"]
            assert dag.tags == frozenset({"team-a"})
            assert dag.fileloc.endswith("sample.py")
            assert len(dag_corpus.import_errors) == 1
            assert next(iter(dag_corpus.import_errors)).endswith("broken.py")
        """
    )

    result = pytester.runpytest_subprocess("-q", "--dag-folder", str(dag_folder))

    result.assert_outcomes(passed=1)


_ONE_DAG: Final[str] = 'from airflow.sdk import DAG\nsome_dag = DAG(dag_id="some_dag")\n'


def _run_smoke_first(
    pytester: pytest.Pytester,
    test_source: str,
    *args: str,
    dag_source: str = _ONE_DAG,
    helper_source: str = "",
    first: tuple[str, ...] = (),
    conftest_extra: str = "",
) -> pytest.RunResult:
    """Run a test beside a smoke catalog whose serialization checks are both disabled.

    Parameters:
        pytester: pytest.Pytester owning the project.
        test_source: str containing the test module.
        args: str containing extra pytest arguments.
        dag_source: str containing the Dag file.
        helper_source: str containing `include/helper_module.py`, importable from Dags.
        first: tuple[str, ...] naming items to run first; by default the whole catalog.
        conftest_extra: str containing unindented code appended to the conftest.

    Returns:
        pytest.RunResult of the subprocess run.
    """
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(dag_source, encoding="utf-8")
    include = pytester.path / "include"
    include.mkdir()
    (include / "helper_module.py").write_text(helper_source, encoding="utf-8")
    pytester.makeini(
        "[pytest]\nairflow_smoke_disable =\n"
        "    test_dag_serialization_roundtrip\n    test_schedule_sanity\n"
    )
    pytester.makeconftest(
        f"""
        import sys
        from pathlib import Path

        import pytest

        sys.path.insert(0, str(Path(__file__).parent / "include"))

        @pytest.hookimpl(trylast=True)
        def pytest_collection_modifyitems(items):
            first = {first!r}
            if first:
                items.sort(key=lambda i: first.index(i.name) if i.name in first else len(first))
            else:
                items.sort(key=lambda i: "::smoke::" not in i.nodeid)
        """
    )
    conftest = pytester.path / "conftest.py"
    conftest.write_text(conftest.read_text(encoding="utf-8") + conftest_extra, encoding="utf-8")
    pytester.makepyfile(test_source)
    return pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder), *args
    )


def test_dynamic_corpus_request_serializes_when_smoke_serialization_is_disabled(
    pytester: pytest.Pytester,
) -> None:
    """Dynamic fixture lookup receives the same complete corpus as static lookup.

    Parameters:
        pytester: pytest.Pytester running the smoke-first fixture request.
    """
    result = _run_smoke_first(
        pytester,
        """
        def test_dynamic(request):
            from painbox.dagcorpus import DAG_CORPUS_KEY, DAG_CORPUS_METADATA_KEY

            assert DAG_CORPUS_KEY not in request.session.stash
            metadata = request.session.stash[DAG_CORPUS_METADATA_KEY]
            assert metadata.dags["some_dag"].serialized is None
            corpus = request.getfixturevalue("dag_corpus")
            assert corpus.dags["some_dag"].serialized is not None
        """,
    )
    result.assert_outcomes(passed=5)


def test_static_corpus_consumer_makes_smoke_serialize_up_front(
    pytester: pytest.Pytester,
) -> None:
    """Serialize up front when a collected test requests `dag_corpus` (issue #444).

    Parameters:
        pytester: pytest.Pytester running a smoke-first static fixture request.
    """
    result = _run_smoke_first(
        pytester,
        """
        def test_static(dag_corpus, request):
            from painbox.dagcorpus import DAG_CORPUS_METADATA_KEY

            assert DAG_CORPUS_METADATA_KEY not in request.session.stash
            assert dag_corpus.dags["some_dag"].serialized is not None
        """,
    )
    result.assert_outcomes(passed=5)


_HELPER_DAG_SOURCE: Final[str] = (
    'from airflow.sdk import DAG\n\nwith DAG(dag_id="from_helper"):\n    pass\n'
)
_HELPER_DAG_TEST: Final[str] = """
    def test_dynamic(request):
        corpus = request.getfixturevalue("dag_corpus")
        assert corpus.dags["from_helper"].serialized is not None
"""


def test_dynamic_request_keeps_a_dag_registered_by_an_imported_helper(
    pytester: pytest.Pytester,
) -> None:
    """Keep a Dag that a reparse in the same interpreter would lose (issue #444).

    Parameters:
        pytester: pytest.Pytester running a smoke-first dynamic request.
    """
    result = _run_smoke_first(
        pytester,
        _HELPER_DAG_TEST,
        dag_source="import helper_module\n",
        helper_source=_HELPER_DAG_SOURCE,
    )
    result.assert_outcomes(passed=5)


def test_dynamic_request_outside_the_producer_worker_keeps_a_helper_dag(
    pytester: pytest.Pytester,
) -> None:
    """Serve the complete corpus to the worker that did not build the metadata one.

    `--dist each` runs every item on both workers, so one of them is not the producer.

    Parameters:
        pytester: pytest.Pytester running the catalog and request on two workers.
    """
    result = _run_smoke_first(
        pytester,
        _HELPER_DAG_TEST,
        "-n",
        "2",
        "--dist",
        "each",
        dag_source="import helper_module\n",
        helper_source=_HELPER_DAG_SOURCE,
    )
    result.assert_outcomes(passed=10)


_WAIT_FOR_MARKER: Final[str] = """
import os
import time


def wait_for(name):
    marker = Path(__file__).parent / name
    deadline = time.monotonic() + 60
    while not marker.exists():
        assert time.monotonic() < deadline, f"timed out waiting for {name}"
        time.sleep(0.05)


def pytest_runtest_setup(item):
    # Hold `gw1` back so that `gw0` is the producer.
    if os.environ.get("PYTEST_XDIST_WORKER") == "gw1":
        wait_for("produced")
"""


def test_non_producer_that_imported_a_helper_fails_instead_of_losing_its_dag(
    pytester: pytest.Pytester,
) -> None:
    """Refuse to publish a serialized corpus missing Dags the catalog saw (issue #444).

    Parameters:
        pytester: pytest.Pytester running two workers, one of which pre-imports a helper.
    """
    result = _run_smoke_first(
        pytester,
        """
        import os
        from pathlib import Path

        import pytest

        from conftest import wait_for
        from painbox.bootstrap import get_bootstrap_state
        from painbox.dagcorpus import DAG_CORPUS_ARTIFACT_NAME

        def test_dynamic(request):
            root = Path(__file__).parent
            if os.environ["PYTEST_XDIST_WORKER"] == "gw0":
                (root / "produced").touch()
                wait_for("refused")
                corpus = request.getfixturevalue("dag_corpus")
                assert corpus.dags["from_helper"].serialized is not None
                return
            import helper_module

            artifact = get_bootstrap_state(request.config).root / DAG_CORPUS_ARTIFACT_NAME
            try:
                for _ in range(2):
                    with pytest.raises(
                        pytest.UsageError, match="missing.*from_helper.*test argument"
                    ):
                        request.getfixturevalue("dag_corpus")
                    assert not artifact.exists()
            finally:
                (root / "refused").touch()
        """,
        "-n",
        "2",
        "--dist",
        "each",
        dag_source="import helper_module\n",
        helper_source=_HELPER_DAG_SOURCE,
        conftest_extra=_WAIT_FOR_MARKER,
    )
    result.assert_outcomes(passed=10)


@pytest.mark.parametrize(
    "first",
    [("test_dag_bag",), ("test_dag_bag_integrity", "test_dag_bag")],
    ids=["dag-bag-before-metadata", "dag-bag-after-metadata"],
)
def test_dynamic_request_keeps_a_helper_dag_around_a_dag_bag_parse(
    pytester: pytest.Pytester, first: tuple[str, ...]
) -> None:
    """Keep the first parse's Dags whether `dag_bag` parses before or after it.

    Parameters:
        pytester: pytest.Pytester ordering a `dag_bag` test around the catalog.
        first: tuple[str, ...] naming the items to run first.
    """
    result = _run_smoke_first(
        pytester,
        """
        def test_dag_bag(dag_bag):
            pass

        def test_dynamic(request):
            corpus = request.getfixturevalue("dag_corpus")
            assert corpus.dags["from_helper"].serialized is not None
        """,
        dag_source="import helper_module\n",
        helper_source=_HELPER_DAG_SOURCE,
        first=first,
    )
    result.assert_outcomes(passed=6)


def test_dynamic_request_keeps_runtime_lookups_of_an_imported_helper(
    pytester: pytest.Pytester,
) -> None:
    """Keep failing on a lookup that a reparse could not observe again (issue #444).

    Parameters:
        pytester: pytest.Pytester running a dynamic request between two smoke items.
    """
    result = _run_smoke_first(
        pytester,
        """
        def test_dynamic(request):
            assert request.getfixturevalue("dag_corpus").dags["some_dag"].serialized
        """,
        dag_source="import helper_module\n" + _ONE_DAG,
        helper_source=(
            'from airflow.sdk import Variable\nVALUE = Variable.get("k", default="x")\n'
        ),
        first=("test_dag_bag_integrity", "test_dynamic"),
    )
    result.assert_outcomes(passed=4, failed=1)
    result.stdout.fnmatch_lines(["*fetched variable 'k'*"])


def test_dag_bag_first_restores_timeout_before_corpus_serialization(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Restore the prior timeout after a smoke-enabled `dag_bag` parse.

    Parameters:
        pytester: pytest.Pytester running a Dag-bag-first smoke session.
        monkeypatch: pytest.MonkeyPatch setting the original import timeout.
    """
    monkeypatch.setenv("AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT", "123")
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(
        "import os\nfrom airflow.sdk import DAG\n"
        'some_dag = DAG(dag_id="seen_" + os.environ["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"])\n',
        encoding="utf-8",
    )
    pytester.makeini("[pytest]\nairflow_dag_parse_timeout = 5\n")
    pytester.makepyfile(
        """
        import os

        def test_bag_then_corpus(dag_bag, request, monkeypatch):
            from painbox import dagcorpus

            assert "seen_5.0" in dag_bag.dags
            assert os.environ["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] == "123"
            serializer = dagcorpus._get_dag_serializer()

            class CheckedSerializer:
                @staticmethod
                def serialize_dag(dag):
                    assert os.environ["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] == "123"
                    return serializer.serialize_dag(dag)

            monkeypatch.setattr(dagcorpus, "_get_dag_serializer", lambda: CheckedSerializer)
            corpus = request.getfixturevalue("dag_corpus")
            assert corpus.dags["seen_5.0"].serialized is not None
            assert os.environ["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] == "123"
        """
    )
    result = pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )
    result.assert_outcomes(passed=7)


def test_corpus_restores_configured_parse_timeout(pytester: pytest.Pytester) -> None:
    """A fixture-only parse does not leak the smoke parse timeout into later tests.

    Parameters:
        pytester: pytest.Pytester running the fixture-only parse.
    """
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(
        'from airflow.sdk import DAG\nsome_dag = DAG(dag_id="some_dag")\n', encoding="utf-8"
    )
    pytester.makeini("[pytest]\nairflow_config = core.dagbag_import_timeout = 123\n")
    pytester.makepyfile(
        """
        import os

        def test_timeout(dag_corpus):
            assert dag_corpus.dags
            assert os.environ["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] == "123"
        """
    )
    result = pytester.runpytest_subprocess("-q", "--dag-folder", str(dag_folder))
    result.assert_outcomes(passed=1)


def test_dag_corpus_fixture_is_shared_within_one_worker_process(
    pytester: pytest.Pytester,
) -> None:
    """Cache the corpus once per worker process across multiple consuming tests."""

    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(
        'from airflow.sdk import DAG\n\nsome_dag = DAG(dag_id="some_dag")\n', encoding="utf-8"
    )
    pytester.makepyfile(
        """
        seen = []

        def test_one(dag_corpus):
            seen.append(dag_corpus)

        def test_two(dag_corpus):
            seen.append(dag_corpus)
            assert seen[0] is seen[1]
        """
    )

    result = pytester.runpytest_subprocess("-q", "--dag-folder", str(dag_folder))

    result.assert_outcomes(passed=2)
