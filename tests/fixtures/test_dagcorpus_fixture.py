"""Test the public, Dag corpus fixture.

References:
    https://docs.pytest.org/en/stable/how-to/fixtures.html
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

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


def test_dynamic_corpus_request_serializes_when_smoke_serialization_is_disabled(
    pytester: pytest.Pytester,
) -> None:
    """Dynamic fixture lookup receives the same complete corpus as static lookup.

    Parameters:
        pytester: pytest.Pytester running the smoke-first fixture request.
    """
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(
        'from airflow.sdk import DAG\nsome_dag = DAG(dag_id="some_dag")\n', encoding="utf-8"
    )
    pytester.makeini(
        "[pytest]\nairflow_smoke_disable =\n"
        "    test_dag_serialization_roundtrip\n    test_schedule_sanity\n"
    )
    pytester.makeconftest(
        """
        import pytest

        @pytest.hookimpl(trylast=True)
        def pytest_collection_modifyitems(items):
            items.sort(key=lambda item: "::smoke::" not in item.nodeid)
        """
    )
    pytester.makepyfile(
        """
        def test_dynamic(request):
            from painbox.dagcorpus import DAG_CORPUS_KEY, DAG_CORPUS_METADATA_KEY
            assert DAG_CORPUS_METADATA_KEY in request.session.stash
            assert DAG_CORPUS_KEY not in request.session.stash
            metadata = request.session.stash[DAG_CORPUS_METADATA_KEY]
            assert metadata.dags["some_dag"].serialized is None
            corpus = request.getfixturevalue("dag_corpus")
            assert corpus.dags["some_dag"].serialized is not None
        """
    )
    result = pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )
    result.assert_outcomes(passed=5)


def test_static_corpus_consumer_makes_smoke_serialize_in_one_parse(
    pytester: pytest.Pytester,
) -> None:
    """Serialize up front when a collected test requests `dag_corpus` (issue #444).

    Parameters:
        pytester: pytest.Pytester running a smoke-first static fixture request.
    """
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(
        'from airflow.sdk import DAG\nsome_dag = DAG(dag_id="some_dag")\n', encoding="utf-8"
    )
    pytester.makeini(
        "[pytest]\nairflow_smoke_disable =\n"
        "    test_dag_serialization_roundtrip\n    test_schedule_sanity\n"
    )
    pytester.makeconftest(
        """
        import pytest

        @pytest.hookimpl(trylast=True)
        def pytest_collection_modifyitems(items):
            items.sort(key=lambda item: "::smoke::" not in item.nodeid)
        """
    )
    pytester.makepyfile(
        """
        def test_static(dag_corpus, request):
            from painbox.dagcorpus import DAG_CORPUS_METADATA_KEY

            assert DAG_CORPUS_METADATA_KEY not in request.session.stash
            assert dag_corpus.dags["some_dag"].serialized is not None
        """
    )
    result = pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )
    result.assert_outcomes(passed=5)


def test_second_parse_keeps_runtime_lookups_of_an_imported_helper(
    pytester: pytest.Pytester,
) -> None:
    """Keep failing on a lookup that a reparse cannot observe again (issue #444).

    Parameters:
        pytester: pytest.Pytester running a dynamic request between two smoke items.
    """
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(
        'from airflow.sdk import DAG\nimport helper_settings\nsome_dag = DAG(dag_id="some_dag")\n',
        encoding="utf-8",
    )
    include = pytester.path / "include"
    include.mkdir()
    (include / "helper_settings.py").write_text(
        'from airflow.sdk import Variable\nVALUE = Variable.get("k", default="x")\n',
        encoding="utf-8",
    )
    pytester.makeini(
        "[pytest]\nairflow_smoke_disable =\n"
        "    test_dag_serialization_roundtrip\n    test_schedule_sanity\n"
    )
    pytester.makeconftest(
        """
        import sys
        from pathlib import Path

        import pytest

        sys.path.insert(0, str(Path(__file__).parent / "include"))

        @pytest.hookimpl(trylast=True)
        def pytest_collection_modifyitems(items):
            order = ["test_dag_bag_integrity", "test_dynamic"]
            items.sort(key=lambda item: order.index(item.name) if item.name in order else 2)
        """
    )
    pytester.makepyfile(
        """
        def test_dynamic(request):
            assert request.getfixturevalue("dag_corpus").dags["some_dag"].serialized
        """
    )
    result = pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder)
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
