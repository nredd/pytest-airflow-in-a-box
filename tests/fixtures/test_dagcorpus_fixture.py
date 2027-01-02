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
    first: tuple[str, ...] = (),
) -> pytest.RunResult:
    """Run tests beside a smoke catalog whose serialization checks are both disabled.

    Parameters:
        pytester: pytest.Pytester owning the project.
        test_source: str containing the test module.
        args: str containing extra pytest arguments.
        first: tuple[str, ...] naming items to run first; by default the whole catalog.

    Returns:
        pytest.RunResult of the subprocess run.
    """
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(_ONE_DAG, encoding="utf-8")
    pytester.makeini(
        "[pytest]\nairflow_smoke_disable =\n"
        "    test_dag_serialization_roundtrip\n    test_schedule_sanity\n"
    )
    pytester.makeconftest(
        f"""
        import pytest

        @pytest.hookimpl(trylast=True)
        def pytest_collection_modifyitems(items):
            first = {first!r}
            if first:
                items.sort(key=lambda i: first.index(i.name) if i.name in first else len(first))
            else:
                items.sort(key=lambda i: "::smoke::" not in i.nodeid)
        """
    )
    pytester.makepyfile(test_source)
    return pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder), *args
    )


_FORBID_SERIALIZER: Final[str] = """
    import pytest

    from painbox import dagcorpus

    dagcorpus._get_dag_serializer = lambda: pytest.fail("serializer resolved")
"""


@pytest.mark.parametrize(
    "first",
    [("test_dynamic", "test_public"), ()],
    ids=["before-the-catalog", "after-the-catalog"],
)
def test_dynamic_request_raises_in_a_run_that_skips_serialization(
    pytester: pytest.Pytester, first: tuple[str, ...]
) -> None:
    """Refuse a dynamic request whether or not smoke already built its corpus (issue #444).

    Parameters:
        pytester: pytest.Pytester running the requests around the catalog.
        first: tuple[str, ...] naming the items to run first.
    """
    pytester.makepyfile(forbid=_FORBID_SERIALIZER)
    result = _run_smoke_first(
        pytester,
        """
        import pytest

        from painbox.dagcorpus import get_dag_corpus

        pytest_plugins = ("forbid",)
        MATCH = "skips Dag serialization.*Declare `dag_corpus` as a test argument"

        def test_dynamic(request):
            with pytest.raises(pytest.UsageError, match=MATCH):
                request.getfixturevalue("dag_corpus")

        def test_public(request):
            with pytest.raises(pytest.UsageError, match=MATCH):
                get_dag_corpus(request.session, request.config)
        """,
        first=first,
    )
    result.assert_outcomes(passed=6)


def test_every_xdist_worker_raises_in_a_run_that_skips_serialization(
    pytester: pytest.Pytester,
) -> None:
    """Agree across the producer worker and the other one (issue #444).

    `--dist each` runs every item on both workers.

    Parameters:
        pytester: pytest.Pytester running the catalog and request on two workers.
    """
    pytester.makepyfile(forbid=_FORBID_SERIALIZER)
    result = _run_smoke_first(
        pytester,
        """
        import pytest

        pytest_plugins = ("forbid",)

        def test_dynamic(request):
            with pytest.raises(pytest.UsageError, match="test argument"):
                request.getfixturevalue("dag_corpus")
        """,
        "-n",
        "2",
        "--dist",
        "each",
    )
    result.assert_outcomes(passed=10)


def test_static_corpus_consumer_makes_the_whole_run_serialize(
    pytester: pytest.Pytester,
) -> None:
    """Serialize up front when a selected test declares `dag_corpus` (issue #444).

    Parameters:
        pytester: pytest.Pytester running a dynamic request ahead of a static consumer.
    """
    result = _run_smoke_first(
        pytester,
        """
        def test_dynamic(request):
            assert request.getfixturevalue("dag_corpus").dags["some_dag"].serialized

        def test_static(dag_corpus):
            assert dag_corpus.dags["some_dag"].serialized
        """,
        first=("test_dynamic",),
    )
    result.assert_outcomes(passed=6)


def test_collection_time_corpus_is_reused_by_a_run_that_skips_serialization(
    pytester: pytest.Pytester,
) -> None:
    """Keep the Dags and lookups of a parse made before the selection was final.

    A second parse in one interpreter would skip the already imported helper module.

    Parameters:
        pytester: pytest.Pytester building the corpus from `pytest_generate_tests`.
    """
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text("import helper_module\n" + _ONE_DAG, encoding="utf-8")
    (pytester.path / "helper_module.py").write_text(
        'from airflow.sdk import Variable\nVALUE = Variable.get("k", default="x")\n',
        encoding="utf-8",
    )
    pytester.makeini(
        "[pytest]\npythonpath = .\nairflow_smoke_disable =\n"
        "    test_dag_serialization_roundtrip\n    test_schedule_sanity\n"
    )
    pytester.makeconftest(
        """
        from painbox.dagcorpus import get_dag_corpus

        def pytest_generate_tests(metafunc):
            corpus = get_dag_corpus(metafunc.definition.session, metafunc.config)
            metafunc.parametrize("dag_id", sorted(corpus.dags))
        """
    )
    pytester.makepyfile("def test_one(dag_id): pass")

    result = pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder)
    )

    result.assert_outcomes(passed=4, failed=1)
    result.stdout.fnmatch_lines(["*fetched variable 'k'*"])


@pytest.mark.parametrize("args", [(), ("-k", "test_one")], ids=["all", "catalog-deselected"])
def test_corpus_call_before_the_selection_is_final_is_served(
    pytester: pytest.Pytester, args: tuple[str, ...]
) -> None:
    """Serve `modifyitems`, which sees the catalog appended but not yet deselected.

    Parameters:
        pytester: pytest.Pytester calling `get_dag_corpus` from a conftest hook.
        args: tuple[str, ...] containing the selection.
    """
    dag_folder = pytester.path / "dags"
    dag_folder.mkdir()
    (dag_folder / "sample.py").write_text(_ONE_DAG, encoding="utf-8")
    pytester.makeini(
        "[pytest]\nairflow_smoke_disable =\n"
        "    test_dag_serialization_roundtrip\n    test_schedule_sanity\n"
    )
    pytester.makeconftest(
        """
        from painbox.dagcorpus import get_dag_corpus

        def pytest_collection_modifyitems(session, config, items):
            assert get_dag_corpus(session, config).dags["some_dag"].serialized
        """
    )
    pytester.makepyfile("def test_one(): pass")

    result = pytester.runpytest_subprocess(
        "-q", "--airflow-smoke", "--dag-folder", str(dag_folder), *args
    )

    result.assert_outcomes(passed=1 if args else 5, deselected=4 if args else 0)


def test_selecting_only_dag_import_items_does_not_skip_serialization(
    pytester: pytest.Pytester,
) -> None:
    """Serve a dynamic request when only per-file import items survive beside it.

    Parameters:
        pytester: pytest.Pytester deselecting every catalog check of a recording run.
    """
    result = _run_smoke_first(
        pytester,
        """
        def test_dynamic(request):
            assert request.getfixturevalue("dag_corpus").dags["some_dag"].serialized
        """,
        "--airflow-record",
        "record.json",
        "-k",
        "dag-import or test_dynamic",
    )
    result.assert_outcomes(passed=2, deselected=4)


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
