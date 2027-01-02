"""Test the portable Dag corpus builder and its cross-process cache."""

from __future__ import annotations

import contextlib
import dataclasses
import os
from datetime import timedelta
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any

import pytest

from painbox import dagcorpus
from painbox._compat.introspection import SecretsLookup
from painbox.fixtures import dagbag


def _config(
    *,
    parse_timeout: object = "30",
    disable: object = (),
    airflow_smoke: object = None,
    ini_smoke: object = False,
    rootpath: Path = Path("/repo"),
) -> Any:
    """Create a minimal configuration double for corpus-builder tests.

    Defaults `airflow_smoke`/`ini_smoke` to disabled for a fixture-only run.

    Parameters:
        parse_timeout: object containing the ``airflow_dag_parse_timeout`` ini value.
        disable: object containing the ``airflow_smoke_disable`` ini value.
        airflow_smoke: object containing the parsed ``--airflow-smoke`` option value.
        ini_smoke: object containing the ``airflow_smoke`` ini value.
        rootpath: pathlib.Path containing the configuration double's root.

    Returns:
        types.SimpleNamespace shaped like the configuration surface under test.
    """

    ini_values = {
        "airflow_dag_parse_timeout": parse_timeout,
        "airflow_smoke_disable": list(disable) if isinstance(disable, (list, tuple)) else disable,
        "airflow_smoke": ini_smoke,
        # Parse-time secrets resolution has its own end-to-end coverage in
        # `tests/enduser/test_parse_time_secrets.py`; the corpus builder is under test
        # here, so the shim stays out of the way.
        "airflow_parse_secrets": "off",
    }
    option_values = {
        "airflow_smoke": airflow_smoke,
        "airflow_parse_secrets": None,
    }
    return SimpleNamespace(
        getoption=lambda name: option_values[name],
        getini=lambda name: ini_values[name],
        stash=pytest.Stash(),
        rootpath=rootpath,
    )


def _stat(file: str, seconds: float, *, dags: int = 1, tasks: int = 1) -> Any:
    """Create a minimal ``FileLoadStat``-shaped double for parse-statistics tests.

    Parameters:
        file: str containing the Dag file name.
        seconds: float containing the parse duration in seconds.
        dags: int containing the Dag count for the file.
        tasks: int containing the task count for the file.

    Returns:
        Any shaped like Airflow's ``FileLoadStat`` NamedTuple.
    """

    return SimpleNamespace(
        file=file,
        duration=timedelta(seconds=seconds),
        dag_num=dags,
        task_num=tasks,
        dags="[]",
        warning_num=0,
        bundle_path=None,
        bundle_name=None,
    )


def _task(task_id: str, *, owner: str = "someone", pool: str = "default_pool") -> Any:
    """Create a minimal task double exposing only what the corpus builder reads.

    Parameters:
        task_id: str identifying the task.
        owner: str naming the task's declared owner.
        pool: str naming the task's declared pool.

    Returns:
        Any shaped like the task surface under test.
    """

    return SimpleNamespace(task_id=task_id, owner=owner, pool=pool)


def _fake_recorder(lookups: list[SecretsLookup]) -> Any:
    """Create a `record_secrets_lookups` double yielding the given lookups.

    Parameters:
        lookups: list[SecretsLookup] the double reports as recorded.

    Returns:
        Any shaped like the `record_secrets_lookups` context manager factory.
    """

    @contextlib.contextmanager
    def recorder(_folder: Path) -> Any:
        """Yield the canned lookup list without patching anything.

        Parameters:
            _folder: pathlib.Path containing the unused Dag folder.

        Returns:
            Any yielding the canned lookup list.
        """

        yield lookups

    return recorder


def _sample_corpus() -> dagcorpus.DagCorpus:
    """Create one portable corpus for cache and artifact tests.

    Returns:
        painbox.dagcorpus.DagCorpus containing one Dag.
    """

    return dagcorpus.DagCorpus(
        dags=MappingProxyType(
            {
                "sample": dagcorpus.CorpusDag(
                    dag_id="sample",
                    tags=frozenset({"team-a"}),
                    tasks=(
                        dagcorpus.CorpusTask(
                            task_id="task",
                            owner="team-a",
                            pool="default_pool",
                        ),
                    ),
                    can_be_scheduled=False,
                    catchup=True,
                    fileloc="/dags/sample.py",
                    serialized={"dag_id": "sample"},
                    serialization_error=None,
                    serialization_seconds=0.1,
                )
            }
        ),
        import_errors=MappingProxyType({"broken.py": "traceback"}),
        dagbag_stats=(
            dagcorpus.CorpusDagFileStat(
                file="sample.py", duration=timedelta(seconds=0.25), dag_num=1, task_num=1
            ),
        ),
        runtime_lookups=(SecretsLookup(kind="variable", key="k", file="/dags/sample.py", line=3),),
        producer_pid=123,
        producer_worker="gw1",
    )


def _corpus_with_filelocs(filelocs: dict[str, str]) -> dagcorpus.DagCorpus:
    """Build a corpus containing one minimal Dag per entry, keyed by `dag_id`.

    Parameters:
        filelocs: dict[str, str] mapping `dag_id` to its `fileloc`.

    Returns:
        painbox.dagcorpus.DagCorpus containing one Dag per entry, with
        every other field set to a minimal placeholder value.
    """

    return dagcorpus.DagCorpus(
        dags=MappingProxyType(
            {
                dag_id: dagcorpus.CorpusDag(
                    dag_id=dag_id,
                    tags=frozenset(),
                    tasks=(),
                    can_be_scheduled=True,
                    catchup=False,
                    fileloc=fileloc,
                    serialized=None,
                    serialization_error=None,
                    serialization_seconds=0.0,
                )
                for dag_id, fileloc in filelocs.items()
            }
        ),
        import_errors=MappingProxyType({}),
        dagbag_stats=(),
        runtime_lookups=(),
        producer_pid=1,
        producer_worker="master",
    )


def test_parse_timeout_reads_default() -> None:
    """Parse the default timeout string into a float."""

    assert dagcorpus._parse_timeout(_config()) == 30.0


@pytest.mark.parametrize(
    ("value", "match"),
    [
        (7, "must be a number"),
        ("oops", "must be a number: 'oops'"),
        ("0", "must be positive"),
        ("-1", "must be positive"),
    ],
)
def test_parse_timeout_rejects_malformed_values(value: object, match: str) -> None:
    """Reject non-string, non-numeric, and non-positive timeout values."""

    with pytest.raises(pytest.UsageError, match=match):
        dagcorpus._parse_timeout(_config(parse_timeout=value))


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", "1e999"])
def test_parse_timeout_rejects_nonfinite_values(value: str) -> None:
    """Reject non-finite parse timeouts with an option-specific error.

    Parameters:
        value: str containing a non-finite timeout.
    """

    with pytest.raises(pytest.UsageError, match=r"airflow_dag_parse_timeout.*finite"):
        dagcorpus._parse_timeout(_config(parse_timeout=value))


@pytest.mark.parametrize("previous", [None, "123"])
def test_parse_timeout_override_restores_environment_on_failure(
    monkeypatch: pytest.MonkeyPatch, previous: str | None
) -> None:
    """Restore both unset and configured timeouts when parsing raises.

    Parameters:
        monkeypatch: pytest.MonkeyPatch isolating the environment.
        previous: str | None containing the original timeout, if set.
    """
    name = "AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"
    monkeypatch.delenv(name, raising=False)
    if previous is not None:
        monkeypatch.setenv(name, previous)

    def fail_during_parse() -> None:
        """Raise while the parse override is installed.

        Raises:
            RuntimeError: Always, to exercise restoration on failure.
        """
        with dagcorpus._parse_timeout_override(42):
            assert os.environ[name] == "42"
            raise RuntimeError("parse failed")

    with pytest.raises(RuntimeError, match="parse failed"):
        fail_during_parse()
    assert os.environ.get(name) == previous


def test_dag_corpus_from_payload_produces_read_only_mappings() -> None:
    """Reject mutation of a `dags`/`import_errors` decoded from a shared artifact."""

    payload = dagcorpus._dag_corpus_payload(_sample_corpus())

    corpus = dagcorpus._dag_corpus_from_payload(payload)
    dags: Any = corpus.dags
    import_errors: Any = corpus.import_errors

    with pytest.raises(TypeError):
        dags["new"] = corpus.dags["sample"]
    with pytest.raises(TypeError):
        import_errors["new.py"] = "traceback"


def test_dag_corpus_artifact_round_trips() -> None:
    """Preserve every portable field through the shared JSON representation."""

    corpus = _sample_corpus()

    assert dagcorpus._dag_corpus_from_payload(dagcorpus._dag_corpus_payload(corpus)) == corpus


def test_dag_corpus_artifact_round_trips_absent_runtime_lookups() -> None:
    """Preserve the `None` (uninstrumented) runtime-lookup marker through the artifact."""

    corpus = dataclasses.replace(_sample_corpus(), runtime_lookups=None)

    assert dagcorpus._dag_corpus_from_payload(dagcorpus._dag_corpus_payload(corpus)) == corpus


def test_dag_corpus_rejects_an_unknown_artifact_version() -> None:
    """Reject a shared artifact written by an incompatible plugin schema."""

    with pytest.raises(ValueError, match="Unsupported Dag corpus version"):
        dagcorpus._dag_corpus_from_payload({"version": -1})


def test_dag_corpus_build_extracts_portable_data(monkeypatch: pytest.MonkeyPatch) -> None:
    """Extract task metadata and retain one Dag's serialization failure.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the parse and serializer.
    """

    good = SimpleNamespace(
        tags={"team-a"},
        tasks=[_task("good")],
        timetable=SimpleNamespace(can_be_scheduled=False),
    )
    broken = SimpleNamespace(
        tags=set(),
        tasks=[_task("broken", owner="airflow", pool="custom")],
        timetable=SimpleNamespace(can_be_scheduled=True),
    )
    dag_bag = SimpleNamespace(
        dags={"good": good, "broken": broken},
        import_errors={"bad.py": "boom"},
        dagbag_stats=[_stat("dags.py", 0.5, dags=2, tasks=2)],
    )

    def serialize(dag: object) -> dict[str, Any]:
        """Check the restored timeout and serialize a test Dag.

        Parameters:
            dag: object identifying the Dag to serialize.

        Returns:
            dict[str, Any] containing the serialized test Dag.

        Raises:
            ValueError: The test Dag is intentionally broken.
        """
        assert os.environ["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] == "999"
        if dag is broken:
            raise ValueError("cannot serialize callback")
        return {"dag_id": "good"}

    monkeypatch.setenv("AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT", "999")
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw2")
    monkeypatch.setattr(dagcorpus, "_dag_folder", lambda _config: Path("dags"))

    def parse(_folder: Path, **_kwargs: object) -> object:
        """Check the scoped timeout while building the live Dag bag.

        Parameters:
            _folder: pathlib.Path containing Dag files.
            _kwargs: dict[str, object] containing parser options.

        Returns:
            object containing the test Dag bag.
        """
        assert os.environ["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] == "12.5"
        return dag_bag

    monkeypatch.setattr(dagcorpus, "build_dag_bag", parse)
    monkeypatch.setattr(dagcorpus, "record_secrets_lookups", _fake_recorder([]))
    monkeypatch.setattr(
        "painbox.dagcorpus._get_dag_serializer",
        lambda: SimpleNamespace(serialize_dag=serialize),
    )

    session: Any = SimpleNamespace(stash=pytest.Stash())
    corpus = dagcorpus._build_dag_corpus(session, _config(parse_timeout="12.5"))

    assert corpus.dags["good"].serialized == {"dag_id": "good"}
    assert corpus.dags["broken"].serialization_error == "cannot serialize callback"
    assert corpus.dags["broken"].tasks[0].pool == "custom"
    assert corpus.producer_worker == "gw2"
    assert os.environ["AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"] == "999"


def test_dag_corpus_serializes_every_dag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Serialize every Dag for a fixture-only corpus.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the parse and serializer.
    """

    dags = {
        f"dag_{i}": SimpleNamespace(
            tags=set(), tasks=[], timetable=SimpleNamespace(can_be_scheduled=True)
        )
        for i in range(8)
    }
    dag_bag = SimpleNamespace(dags=dags, import_errors={}, dagbag_stats=[])

    monkeypatch.setattr(dagcorpus, "_dag_folder", lambda _config: Path("dags"))
    monkeypatch.setattr(dagcorpus, "build_dag_bag", lambda _folder, **_kwargs: dag_bag)
    monkeypatch.setattr(dagcorpus, "record_secrets_lookups", _fake_recorder([]))
    monkeypatch.setattr(
        "painbox.dagcorpus._get_dag_serializer",
        lambda: SimpleNamespace(serialize_dag=lambda _dag: {"dag_id": "x"}),
    )

    config = _config(parse_timeout="1")
    session: Any = SimpleNamespace(stash=pytest.Stash())

    corpus = dagcorpus._build_dag_corpus(session, config)

    assert len(corpus.dags) == 8
    assert all(dag.serialized is not None for dag in corpus.dags.values())


def test_dag_corpus_build_produces_read_only_mappings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the BUILD path's read-only guarantee, not just the payload-decode path.

    Asserting against `_sample_corpus()` would not do: that helper already constructs
    `dags`/`import_errors` as `MappingProxyType`, so it would stay green even if
    `_build_dag_corpus` regressed to returning plain, mutable `dict`s. This exercises the
    real builder, as `test_dag_corpus_from_payload_produces_read_only_mappings` does for
    the decode path.
    """

    good = SimpleNamespace(tags=set(), tasks=[], timetable=SimpleNamespace(can_be_scheduled=True))
    dag_bag = SimpleNamespace(
        dags={"good": good}, import_errors={"bad.py": "boom"}, dagbag_stats=[]
    )

    monkeypatch.setattr(dagcorpus, "_dag_folder", lambda _config: Path("dags"))
    monkeypatch.setattr(dagcorpus, "build_dag_bag", lambda _folder, **_kwargs: dag_bag)
    monkeypatch.setattr(dagcorpus, "record_secrets_lookups", _fake_recorder([]))
    monkeypatch.setattr(
        "painbox.dagcorpus._get_dag_serializer",
        lambda: SimpleNamespace(serialize_dag=lambda _dag: {}),
    )

    session: Any = SimpleNamespace(stash=pytest.Stash())
    corpus = dagcorpus._build_dag_corpus(session, _config(parse_timeout="1"))

    assert isinstance(corpus.dags, MappingProxyType)
    assert isinstance(corpus.import_errors, MappingProxyType)
    dags: Any = corpus.dags
    import_errors: Any = corpus.import_errors
    with pytest.raises(TypeError):
        dags["new"] = corpus.dags["good"]
    with pytest.raises(TypeError):
        import_errors["new.py"] = "traceback"


def test_dag_corpus_build_records_runtime_secrets_lookups(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Capture deduplicated runtime secrets lookups on a fresh corpus parse."""

    lookup = SecretsLookup(kind="variable", key="k", file="/dags/a.py", line=3)
    dag_bag = SimpleNamespace(dags={}, import_errors={}, dagbag_stats=[])
    monkeypatch.setenv("AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT", "999")
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "master")
    monkeypatch.setattr(dagcorpus, "_dag_folder", lambda _config: Path("dags"))
    monkeypatch.setattr(dagcorpus, "build_dag_bag", lambda _folder, **_kwargs: dag_bag)
    monkeypatch.setattr(dagcorpus, "record_secrets_lookups", _fake_recorder([lookup, lookup]))
    monkeypatch.setattr(
        "painbox.dagcorpus._get_dag_serializer",
        lambda: SimpleNamespace(serialize_dag=lambda _dag: {}),
    )

    session: Any = SimpleNamespace(stash=pytest.Stash())
    corpus = dagcorpus._build_dag_corpus(session, _config(parse_timeout="1"))

    assert corpus.runtime_lookups == (lookup,)


def test_dag_corpus_reuses_dag_bag_parsed_by_dag_bag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reuse a DagBag already parsed by `dag_bag` in this process, per issue #85."""

    good = SimpleNamespace(
        tags=set(),
        tasks=[],
        timetable=SimpleNamespace(can_be_scheduled=True),
    )
    dag_bag = SimpleNamespace(dags={"good": good}, import_errors={}, dagbag_stats=[])
    session: Any = SimpleNamespace(stash=pytest.Stash())
    session.stash[dagbag.LIVE_DAG_BAG_KEY] = dag_bag

    def _fail_if_called(*_args: object, **_kwargs: object) -> Any:
        raise AssertionError("build_dag_bag must not run a second time in this process")

    monkeypatch.setenv("AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT", "999")
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "master")
    monkeypatch.setattr(dagcorpus, "build_dag_bag", _fail_if_called)
    monkeypatch.setattr(
        "painbox.dagcorpus._get_dag_serializer",
        lambda: SimpleNamespace(serialize_dag=lambda _dag: {}),
    )

    corpus = dagcorpus._build_dag_corpus(session, _config(parse_timeout="1"))

    assert set(corpus.dags) == {"good"}
    assert corpus.runtime_lookups is None


def test_dag_corpus_reuse_adopts_lookups_recorded_by_dag_bag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Adopt the lookups `_cached_dag_bag` recorded when reusing its DagBag."""

    good = SimpleNamespace(
        tags=set(),
        tasks=[],
        timetable=SimpleNamespace(can_be_scheduled=True),
    )
    dag_bag = SimpleNamespace(dags={"good": good}, import_errors={}, dagbag_stats=[])
    lookup = SecretsLookup(kind="variable", key="k", file=None, line=None)
    session: Any = SimpleNamespace(stash=pytest.Stash())
    session.stash[dagbag.LIVE_DAG_BAG_KEY] = dag_bag
    session.stash[dagbag.LIVE_DAG_BAG_LOOKUPS_KEY] = (lookup,)
    monkeypatch.setenv("AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT", "999")
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "master")
    monkeypatch.setattr(
        "painbox.dagcorpus._get_dag_serializer",
        lambda: SimpleNamespace(serialize_dag=lambda _dag: {}),
    )

    corpus = dagcorpus._build_dag_corpus(session, _config(parse_timeout="1"))

    assert corpus.runtime_lookups == (lookup,)


def test_dag_corpus_does_not_pin_dag_bag_when_dag_bag_never_ran(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Leave the session's live-DagBag cache empty for a corpus-only run.

    Regression test for issue #85: the shared cache exists so `dag_bag` and the
    corpus builder can hand off a parse to each other, not so the corpus builder's
    own fresh parse gets pinned on the session for the rest of a run that never touches
    `dag_bag` -- that would keep a large corpus's live Dag objects alive for nothing.
    """

    good = SimpleNamespace(tags=set(), tasks=[], timetable=SimpleNamespace(can_be_scheduled=True))
    dag_bag = SimpleNamespace(dags={"good": good}, import_errors={}, dagbag_stats=[])
    session: Any = SimpleNamespace(stash=pytest.Stash())

    monkeypatch.setenv("AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT", "999")
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "master")
    monkeypatch.setattr(dagcorpus, "_dag_folder", lambda _config: Path("dags"))
    monkeypatch.setattr(dagcorpus, "build_dag_bag", lambda _folder, **_kwargs: dag_bag)
    monkeypatch.setattr(dagcorpus, "record_secrets_lookups", _fake_recorder([]))
    monkeypatch.setattr(
        "painbox.dagcorpus._get_dag_serializer",
        lambda: SimpleNamespace(serialize_dag=lambda _dag: {}),
    )

    dagcorpus._build_dag_corpus(session, _config(parse_timeout="1"))

    assert dagbag.LIVE_DAG_BAG_KEY not in session.stash


def test_dag_corpus_is_built_once_and_cached_per_process(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Build one artifact, then load it from another process-shaped session."""

    builds: list[object] = []
    corpus = _sample_corpus()
    config = _config()
    monkeypatch.setattr(
        dagcorpus, "get_bootstrap_state", lambda _config: SimpleNamespace(root=tmp_path)
    )
    monkeypatch.setattr(
        dagcorpus,
        "_build_dag_corpus",
        lambda _session, config, **_kwargs: (builds.append(config), corpus)[1],
    )
    first_session: Any = SimpleNamespace(stash=pytest.Stash())

    assert dagcorpus.get_dag_corpus(first_session, config) is corpus
    assert dagcorpus.get_dag_corpus(first_session, config) is corpus

    second_session: Any = SimpleNamespace(stash=pytest.Stash())
    loaded = dagcorpus.get_dag_corpus(second_session, config)

    assert builds == [config]
    assert loaded == corpus
    assert loaded is not corpus


def test_dag_corpus_build_without_serialization_never_resolves_the_serializer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Build every metadata field while leaving each Dag unserialized (issue #444).

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the parse and serializer.
    """

    dag = SimpleNamespace(
        tags={"team-a"},
        tasks=[_task("only")],
        timetable=SimpleNamespace(can_be_scheduled=True),
    )
    dag_bag = SimpleNamespace(dags={"only": dag}, import_errors={}, dagbag_stats=[])
    monkeypatch.setattr(dagcorpus, "_dag_folder", lambda _config: Path("dags"))
    monkeypatch.setattr(dagcorpus, "build_dag_bag", lambda _folder, **_kwargs: dag_bag)
    monkeypatch.setattr(dagcorpus, "record_secrets_lookups", _fake_recorder([]))
    monkeypatch.setattr(
        "painbox.dagcorpus._get_dag_serializer",
        lambda: pytest.fail("the serializer must not be resolved"),
    )

    session: Any = SimpleNamespace(stash=pytest.Stash())
    corpus = dagcorpus._build_dag_corpus(session, _config(parse_timeout="1"), serialize=False)

    built = corpus.dags["only"]
    assert built.tags == frozenset({"team-a"})
    assert built.tasks[0].task_id == "only"
    assert built.serialized is None
    assert built.serialization_error is None
    assert built.serialization_seconds == 0.0


def _counting_builder(builds: list[bool]) -> Any:
    """Create a corpus builder double recording each requested `serialize` flag.

    Parameters:
        builds: list[bool] receiving one flag per build.

    Returns:
        Any containing the replacement for `dagcorpus._build_dag_corpus`.
    """

    def build(_session: object, _config: object, *, serialize: bool) -> dagcorpus.DagCorpus:
        """Record one build and return a sample corpus.

        Parameters:
            _session: object, unused.
            _config: object, unused.
            serialize: bool containing the requested serialization flag.

        Returns:
            painbox.dagcorpus.DagCorpus containing one Dag.
        """
        builds.append(serialize)
        return _sample_corpus()

    return build


def test_metadata_corpus_never_satisfies_a_serialized_request(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Rebuild for `get_dag_corpus`, in this process or another, after a metadata build.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the builder and run root.
        tmp_path: pathlib.Path containing the shared artifacts.
    """

    builds: list[bool] = []
    monkeypatch.setattr(
        dagcorpus, "get_bootstrap_state", lambda _config: SimpleNamespace(root=tmp_path)
    )
    monkeypatch.setattr(dagcorpus, "_build_dag_corpus", _counting_builder(builds))
    config = _config()
    first: Any = SimpleNamespace(stash=pytest.Stash())
    second: Any = SimpleNamespace(stash=pytest.Stash())
    third: Any = SimpleNamespace(stash=pytest.Stash())

    metadata = dagcorpus._get_metadata_corpus(first, config)
    assert dagcorpus._get_metadata_corpus(first, config) is metadata
    dagcorpus._get_metadata_corpus(second, config)
    assert builds == [False]

    serialized = dagcorpus.get_dag_corpus(first, config)
    assert builds == [False, True]
    assert dagcorpus._get_metadata_corpus(first, config) is serialized

    dagcorpus.get_dag_corpus(second, config)
    dagcorpus._get_metadata_corpus(third, config)
    assert builds == [False, True]


def _live_parse(monkeypatch: pytest.MonkeyPatch, root: Path) -> list[Path]:
    """Replace the parse with one live Dag, recording each parse.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the parse and run root.
        root: pathlib.Path containing the shared artifacts.

    Returns:
        list[pathlib.Path] receiving one Dag folder per parse.
    """

    parses: list[Path] = []
    dag = SimpleNamespace(tags=set(), tasks=[], timetable=SimpleNamespace(can_be_scheduled=True))
    dag_bag = SimpleNamespace(dags={"only": dag}, import_errors={}, dagbag_stats=[])
    monkeypatch.setattr(
        dagcorpus, "get_bootstrap_state", lambda _config: SimpleNamespace(root=root)
    )
    monkeypatch.setattr(dagcorpus, "_dag_folder", lambda _config: Path("dags"))
    monkeypatch.setattr(
        dagcorpus, "build_dag_bag", lambda folder, **_kwargs: (parses.append(folder), dag_bag)[1]
    )
    monkeypatch.setattr(dagcorpus, "parse_time_comms", lambda _config: None)
    monkeypatch.setattr(dagcorpus, "record_secrets_lookups", _fake_recorder([]))
    return parses


def _serializer(outcome: Exception | None = None) -> Any:
    """Create a serializer lookup that succeeds, or fails per Dag.

    Parameters:
        outcome: Exception | None to raise from `serialize_dag`.

    Returns:
        Any containing the replacement for `dagcorpus._get_dag_serializer`.
    """

    def serialize_dag(_dag: object) -> dict[str, Any]:
        """Serialize or fail.

        Parameters:
            _dag: object, unused.

        Returns:
            dict[str, Any] containing the serialized Dag.

        Raises:
            Exception: The configured outcome.
        """
        if outcome is not None:
            raise outcome
        return {"dag_id": "only"}

    return lambda: SimpleNamespace(serialize_dag=serialize_dag)


@pytest.mark.parametrize("outcome", [None, ValueError("cannot serialize")], ids=["ok", "fails"])
def test_serialization_on_demand_reuses_and_releases_the_parse(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, outcome: Exception | None
) -> None:
    """Serialize a metadata build from its own parse, then drop the live objects.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the parse and serializer.
        tmp_path: pathlib.Path containing the shared artifacts.
        outcome: Exception | None raised by the serializer for the Dag.
    """

    parses = _live_parse(monkeypatch, tmp_path)
    monkeypatch.setattr(dagcorpus, "_get_dag_serializer", _serializer(outcome))
    session: Any = SimpleNamespace(stash=pytest.Stash())

    dagcorpus._get_metadata_corpus(session, _config())
    assert dagcorpus._PARSE_KEY in session.stash
    corpus = dagcorpus.get_dag_corpus(session, _config())

    assert len(parses) == 1
    assert dagcorpus._PARSE_KEY not in session.stash
    assert corpus.dags["only"].serialized == (None if outcome else {"dag_id": "only"})
    assert corpus.dags["only"].serialization_error == (str(outcome) if outcome else None)


def test_serialization_on_demand_retries_without_reparsing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Keep the parse when building the serialized corpus raises.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the parse and serializer.
        tmp_path: pathlib.Path containing the shared artifacts.
    """

    parses = _live_parse(monkeypatch, tmp_path)
    session: Any = SimpleNamespace(stash=pytest.Stash())
    dagcorpus._get_metadata_corpus(session, _config())

    def broken() -> Any:
        """Fail to resolve the serializer.

        Raises:
            RuntimeError: Always.
        """
        raise RuntimeError("no serializer")

    monkeypatch.setattr(dagcorpus, "_get_dag_serializer", broken)
    with pytest.raises(RuntimeError, match="no serializer"):
        dagcorpus.get_dag_corpus(session, _config())
    monkeypatch.setattr(dagcorpus, "_get_dag_serializer", _serializer())

    assert dagcorpus.get_dag_corpus(session, _config()).dags["only"].serialized
    assert len(parses) == 1


def test_another_workers_serialized_corpus_releases_the_kept_parse(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Load a serialized corpus another worker published, dropping the live objects.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the parse and serializer.
        tmp_path: pathlib.Path containing the shared artifacts.
    """

    parses = _live_parse(monkeypatch, tmp_path)
    monkeypatch.setattr(dagcorpus, "_get_dag_serializer", _serializer())
    producer: Any = SimpleNamespace(stash=pytest.Stash())
    other: Any = SimpleNamespace(stash=pytest.Stash())

    dagcorpus._get_metadata_corpus(producer, _config())
    dagcorpus.get_dag_corpus(other, _config())
    assert len(parses) == 2
    assert dagcorpus._PARSE_KEY in producer.stash
    assert dagcorpus._PARSE_KEY not in other.stash

    assert dagcorpus.get_dag_corpus(producer, _config()).dags["only"].serialized
    assert len(parses) == 2
    assert dagcorpus._PARSE_KEY not in producer.stash


def _publish_metadata_then_serialize(
    monkeypatch: pytest.MonkeyPatch,
    root: Path,
    metadata: dagcorpus.DagCorpus,
    reparse: dagcorpus.DagCorpus,
) -> dagcorpus.DagCorpus:
    """Publish one metadata corpus, then serialize in a session without its parse.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the builder and run root.
        root: pathlib.Path containing the shared artifacts.
        metadata: painbox.dagcorpus.DagCorpus built by the producer.
        reparse: painbox.dagcorpus.DagCorpus built by the other worker.

    Returns:
        painbox.dagcorpus.DagCorpus the other worker receives.
    """

    monkeypatch.setattr(
        dagcorpus, "get_bootstrap_state", lambda _config: SimpleNamespace(root=root)
    )
    monkeypatch.setattr(
        dagcorpus,
        "_build_dag_corpus",
        lambda _session, _config, *, serialize: reparse if serialize else metadata,
    )
    producer: Any = SimpleNamespace(stash=pytest.Stash())
    other: Any = SimpleNamespace(stash=pytest.Stash())
    dagcorpus._get_metadata_corpus(producer, _config())
    return dagcorpus.get_dag_corpus(other, _config())


def test_second_parse_supplies_only_serialization_results(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Keep the metadata snapshot's observations and take the reparse's serialization.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the builder and run root.
        tmp_path: pathlib.Path containing the shared artifacts.
    """

    sample = _sample_corpus()
    metadata = dataclasses.replace(
        sample,
        dags=MappingProxyType(
            {
                "sample": dataclasses.replace(
                    sample.dags["sample"],
                    serialized=None,
                    serialization_error=None,
                    serialization_seconds=0.0,
                )
            }
        ),
    )
    reparse = dataclasses.replace(
        sample,
        dags=MappingProxyType({"sample": sample.dags["sample"]}),
        import_errors=MappingProxyType({}),
        dagbag_stats=(),
        runtime_lookups=(),
    )

    corpus = _publish_metadata_then_serialize(monkeypatch, tmp_path, metadata, reparse)

    assert corpus == sample


def test_second_parse_with_other_definitions_publishes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Refuse a reparse whose Dag keeps its ID but changes its definition.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the builder and run root.
        tmp_path: pathlib.Path containing the shared artifacts.
    """

    sample = _sample_corpus()
    reparse = dataclasses.replace(
        sample,
        dags=MappingProxyType(
            {"sample": dataclasses.replace(sample.dags["sample"], tags=frozenset({"later"}))}
        ),
    )

    with pytest.raises(pytest.UsageError, match=r"changed \['sample'\]"):
        _publish_metadata_then_serialize(monkeypatch, tmp_path, sample, reparse)

    assert not (tmp_path / dagcorpus.DAG_CORPUS_ARTIFACT_NAME).exists()


def test_second_parse_with_other_dags_publishes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Name the missing and extra Dags instead of publishing a different corpus.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the builder and run root.
        tmp_path: pathlib.Path containing the shared artifacts.
    """

    sample = _sample_corpus()
    reparse = dataclasses.replace(sample, dags=MappingProxyType({"other": sample.dags["sample"]}))

    with pytest.raises(pytest.UsageError, match=r"missing \['sample'\].*extra \['other'\]"):
        _publish_metadata_then_serialize(monkeypatch, tmp_path, sample, reparse)

    assert not (tmp_path / dagcorpus.DAG_CORPUS_ARTIFACT_NAME).exists()


def test_dags_under_filters_by_subdirectory(tmp_path: Path) -> None:
    """Keep only Dags whose file lives under the requested subdirectory.

    Uses real on-disk paths (unlike most `dags_under` tests below, which exercise the
    nonexistent-path branch of `Path.resolve()` deliberately): a real directory pins the
    common case where `resolve()` walks actual filesystem entries, not just syntax.
    """

    dag_folder = tmp_path / "dags"
    (dag_folder / "a").mkdir(parents=True)
    (dag_folder / "b").mkdir(parents=True)
    (dag_folder / "a" / "one.py").touch()
    (dag_folder / "b" / "two.py").touch()
    corpus = _corpus_with_filelocs(
        {
            "in_a": str(dag_folder / "a" / "one.py"),
            "in_b": str(dag_folder / "b" / "two.py"),
        }
    )

    result = dagcorpus.dags_under(corpus, dag_folder, "a")

    assert dict(result) == {"in_a": corpus.dags["in_a"]}


def test_dags_under_does_not_match_a_sibling_with_a_shared_prefix(tmp_path: Path) -> None:
    """Reject `dags/ab` when filtering for `dags/a`.

    Guards the reason this filter resolves and compares path *parts* via
    `Path.is_relative_to` instead of a `str.startswith` prefix check, which a naive
    reimplementation could regress to.
    """

    dag_folder = tmp_path / "dags"
    corpus = _corpus_with_filelocs(
        {
            "in_a": str(dag_folder / "a" / "one.py"),
            "in_ab": str(dag_folder / "ab" / "two.py"),
        }
    )

    result = dagcorpus.dags_under(corpus, dag_folder, "a")

    assert dict(result) == {"in_a": corpus.dags["in_a"]}


def test_dags_under_resolves_through_a_symlinked_subdirectory(tmp_path: Path) -> None:
    """Follow a symlinked directory component the same way `Path.resolve()` does.

    `resolve()` is what makes the containment check filesystem-aware rather than
    syntactic; this only exercises that when the symlink is real, unlike the
    nonexistent-path cases elsewhere in this file.
    """

    dag_folder = tmp_path / "dags"
    real_dir = tmp_path / "real_a"
    real_dir.mkdir()
    (real_dir / "one.py").touch()
    dag_folder.mkdir()
    (dag_folder / "a").symlink_to(real_dir)
    corpus = _corpus_with_filelocs({"in_a": str(dag_folder / "a" / "one.py")})

    result = dagcorpus.dags_under(corpus, dag_folder, "a")

    assert dict(result) == {"in_a": corpus.dags["in_a"]}


def test_dags_under_includes_nested_subdirectories(tmp_path: Path) -> None:
    """Keep Dags nested arbitrarily deep under the requested subdirectory."""

    dag_folder = tmp_path / "dags"
    corpus = _corpus_with_filelocs(
        {
            "shallow": str(dag_folder / "a" / "one.py"),
            "deep": str(dag_folder / "a" / "nested" / "further" / "two.py"),
            "sibling": str(dag_folder / "b" / "three.py"),
        }
    )

    result = dagcorpus.dags_under(corpus, dag_folder, "a")

    assert set(result) == {"shallow", "deep"}


def test_dags_under_returns_empty_mapping_when_nothing_matches(tmp_path: Path) -> None:
    """Match nothing when an existing, on-disk subdirectory holds no Dags.

    Distinct from `test_dags_under_subdir_absent_from_disk_still_matches_nothing` below:
    `other` is real here, so this pins the "exists but empty" case rather than the
    "does not exist at all" one.
    """

    dag_folder = tmp_path / "dags"
    (dag_folder / "other").mkdir(parents=True)
    corpus = _corpus_with_filelocs({"in_a": str(dag_folder / "a" / "one.py")})

    assert dict(dagcorpus.dags_under(corpus, dag_folder, "other")) == {}


def test_dags_under_subdir_absent_from_disk_still_matches_nothing(tmp_path: Path) -> None:
    """Stay a pure in-memory filter: a `subdir` that was never created still resolves."""

    dag_folder = tmp_path / "dags"
    assert not dag_folder.exists()
    corpus = _corpus_with_filelocs({"in_a": str(dag_folder / "a" / "one.py")})

    result = dagcorpus.dags_under(corpus, dag_folder, "nope")

    assert dict(result) == {}
    assert not dag_folder.exists()


def test_dags_under_relative_and_absolute_subdir_match(tmp_path: Path) -> None:
    """Give identical results for a relative and an equivalent absolute `subdir`."""

    dag_folder = tmp_path / "dags"
    corpus = _corpus_with_filelocs({"in_a": str(dag_folder / "a" / "one.py")})

    relative_result = dagcorpus.dags_under(corpus, dag_folder, "a")
    absolute_result = dagcorpus.dags_under(corpus, dag_folder, dag_folder / "a")

    expected = {"in_a": corpus.dags["in_a"]}
    assert dict(relative_result) == dict(absolute_result) == expected


def test_dags_under_normalizes_trailing_slash_dot_and_dotdot(tmp_path: Path) -> None:
    """Normalize a trailing slash, `.`, and `..` in `subdir` to the same result."""

    dag_folder = tmp_path / "dags"
    corpus = _corpus_with_filelocs({"in_a": str(dag_folder / "a" / "one.py")})
    expected = {"in_a": corpus.dags["in_a"]}

    assert dict(dagcorpus.dags_under(corpus, dag_folder, "a/")) == expected
    assert dict(dagcorpus.dags_under(corpus, dag_folder, "./a")) == expected
    assert dict(dagcorpus.dags_under(corpus, dag_folder, "b/../a")) == expected


@pytest.mark.parametrize("subdir", [".", ""])
def test_dags_under_dot_or_empty_subdir_returns_everything(subdir: str, tmp_path: Path) -> None:
    """Return every Dag when `subdir` names the Dag folder itself."""

    dag_folder = tmp_path / "dags"
    corpus = _corpus_with_filelocs(
        {
            "in_a": str(dag_folder / "a" / "one.py"),
            "in_b": str(dag_folder / "b" / "two.py"),
        }
    )

    assert dict(dagcorpus.dags_under(corpus, dag_folder, subdir)) == corpus.dags


def test_dags_under_ignores_fileloc_outside_dag_folder(tmp_path: Path) -> None:
    """Do not crash on a `fileloc` that lives outside `dag_folder` entirely."""

    dag_folder = tmp_path / "dags"
    outside = tmp_path / "elsewhere" / "rogue.py"
    corpus = _corpus_with_filelocs({"rogue": str(outside)})

    assert dict(dagcorpus.dags_under(corpus, dag_folder, ".")) == {}


def test_dags_under_return_value_is_read_only(tmp_path: Path) -> None:
    """Reject mutation of the returned mapping so a shared corpus stays intact."""

    dag_folder = tmp_path / "dags"
    corpus = _corpus_with_filelocs({"in_a": str(dag_folder / "a" / "one.py")})
    result = dagcorpus.dags_under(corpus, dag_folder, "a")
    mutable: Any = result

    with pytest.raises(TypeError):
        mutable["new"] = corpus.dags["in_a"]


def test_dags_under_empty_corpus_returns_empty_mapping(tmp_path: Path) -> None:
    """Return an empty mapping, without raising, for a corpus with no Dags."""

    corpus = _corpus_with_filelocs({})

    assert dict(dagcorpus.dags_under(corpus, tmp_path / "dags", ".")) == {}


class _FakeTimetable:
    """Minimal timetable double exposing only `can_be_scheduled`."""

    def __init__(self, *, can_be_scheduled: bool) -> None:
        """Create a fake timetable.

        Parameters:
            can_be_scheduled: bool controlling `can_be_scheduled`.
        """

        self.can_be_scheduled = can_be_scheduled


class _FakeTask:
    """Minimal operator double exposing only what `_encode_task` reads."""

    def __init__(self, task_id: str) -> None:
        """Create a fake operator.

        Parameters:
            task_id: str naming the task.
        """

        self.task_id = task_id
        self.owner = "airflow"
        self.pool = "default_pool"


class _FakeDag:
    """Minimal Dag double exposing only what `_encode_dag` reads."""

    def __init__(
        self, *, dag_id: str, tasks: tuple[_FakeTask, ...], catchup: bool = False
    ) -> None:
        """Create a fake parsed Dag.

        Parameters:
            dag_id: str naming the Dag.
            tasks: tuple[_FakeTask, ...] containing the Dag's tasks.
            catchup: bool controlling `catchup`.
        """

        self.dag_id = dag_id
        self.tags = frozenset({"team-a"})
        self.tasks = tasks
        self.timetable = _FakeTimetable(can_be_scheduled=True)
        self.catchup = catchup
        self.fileloc = f"/dags/{dag_id}.py"


class _FakeSerializer:
    """Serializer double returning a canned encoding or raising per Dag id."""

    def __init__(self, *, failing_dag_ids: frozenset[str] = frozenset()) -> None:
        """Create a fake serializer.

        Parameters:
            failing_dag_ids: frozenset[str] naming Dag ids whose serialization fails.
        """

        self._failing_dag_ids = failing_dag_ids

    def serialize_dag(self, dag: _FakeDag) -> dict[str, Any]:
        """Return a canned encoding, or raise for a configured failing Dag id.

        Parameters:
            dag: _FakeDag being serialized.

        Returns:
            dict[str, Any] containing a canned encoding.

        Raises:
            RuntimeError: `dag.dag_id` is in `failing_dag_ids`.
        """

        if dag.dag_id in self._failing_dag_ids:
            raise RuntimeError(f"cannot serialize '{dag.dag_id}'")
        return {"dag_id": dag.dag_id}


def test_encode_parse_includes_every_dag_task_and_stat(monkeypatch: pytest.MonkeyPatch) -> None:
    """Encode dags, tasks, stats, and lookups into the portable payload shape.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the Dag serializer.
    """

    monkeypatch.setattr(dagcorpus, "_get_dag_serializer", lambda: _FakeSerializer())
    dag = _FakeDag(dag_id="alpha", tasks=(_FakeTask("t1"),))
    stat = SimpleNamespace(
        file="alpha.py", duration=SimpleNamespace(total_seconds=lambda: 1.5), dag_num=1, task_num=1
    )
    lookup = SimpleNamespace(kind="variable", key="v", file="alpha.py", line=3)

    payload = dagcorpus._encode_parse({"alpha": dag}, {"broken.py": "boom"}, [stat], [lookup])

    assert payload["import_errors"] == {"broken.py": "boom"}
    assert payload["dagbag_stats"] == [
        {"file": "alpha.py", "duration": 1.5, "dag_num": 1, "task_num": 1}
    ]
    assert payload["runtime_lookups"] == [
        {"kind": "variable", "key": "v", "file": "alpha.py", "line": 3}
    ]
    encoded_dag = payload["dags"]["alpha"]
    assert encoded_dag["tags"] == ["team-a"]
    assert encoded_dag["tasks"] == [
        {
            "task_id": "t1",
            "owner": "airflow",
            "pool": "default_pool",
        }
    ]
    assert encoded_dag["can_be_scheduled"] is True
    assert encoded_dag["catchup"] is False
    assert encoded_dag["fileloc"] == "/dags/alpha.py"
    assert encoded_dag["serialized"] == {"dag_id": "alpha"}
    assert encoded_dag["serialization_error"] is None
    assert isinstance(encoded_dag["serialization_seconds"], float)


def test_encode_dag_records_serialization_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Record a serialization failure message instead of raising.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the Dag serializer.
        caplog: pytest.LogCaptureFixture recording the failure diagnostic.
    """

    monkeypatch.setattr(
        dagcorpus,
        "_get_dag_serializer",
        lambda: _FakeSerializer(failing_dag_ids=frozenset({"alpha"})),
    )
    dag = _FakeDag(dag_id="alpha", tasks=())

    payload = dagcorpus._encode_parse({"alpha": dag}, {}, [], [])

    encoded_dag = payload["dags"]["alpha"]
    assert encoded_dag["serialized"] is None
    assert encoded_dag["serialization_error"] == "cannot serialize 'alpha'"
    assert "failed to serialize" in caplog.text
    assert "(1/1)" in caplog.text
    assert "Serialized Dag `alpha`" not in caplog.text
