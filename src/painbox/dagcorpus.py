"""Build and process-cache the portable Dag corpus.

Shared foundation for the public `dag_corpus` fixture and the bundled `smoke.py`
catalog's corpus-wide checks. Both are built once per worker process and shared with local
xdist workers through a flock-guarded JSON artifact. `get_dag_corpus` always returns a fully
serialized corpus; `_get_metadata_corpus` skips serialization for catalog checks when nothing
collected reads it.

References:
    https://docs.pytest.org/en/stable/reference/reference.html#pytest.Session
    https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-serialization.html
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import time
from dataclasses import dataclass, replace
from datetime import timedelta
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import pytest

from painbox._compat import build_dag_bag, ensure_database
from painbox._compat.dag import _get_dag_serializer
from painbox._compat.dagbag import file_load_stats
from painbox._compat.introspection import (
    SecretsLookup,
    record_secrets_lookups,
)
from painbox.bootstrap import get_bootstrap_state
from painbox.fixtures.dagbag import (
    LIVE_DAG_BAG_KEY,
    LIVE_DAG_BAG_LOOKUPS_KEY,
    _dag_folder,
)
from painbox.parse_secrets import parse_time_comms

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping, Sequence

LOGGER = logging.getLogger(__name__)

DAG_CORPUS_KEY = pytest.StashKey["DagCorpus"]()
DAG_CORPUS_METADATA_KEY = pytest.StashKey["DagCorpus"]()
_PARSE_KEY = pytest.StashKey[tuple[Any, tuple[SecretsLookup, ...] | None]]()
DAG_CORPUS_VERSION = 3
DAG_CORPUS_ARTIFACT_NAME = ".airflow-dag-corpus.json"
DAG_CORPUS_METADATA_ARTIFACT_NAME = ".airflow-dag-corpus-metadata.json"
DAG_CORPUS_LOCK_NAME = ".airflow-dag-corpus.lock"


@dataclass(frozen=True)
class CorpusTask:
    """Task metadata needed by corpus-wide policy checks.

    Parameters:
        task_id: str containing the task identifier.
        owner: str containing the task owner.
        pool: str containing the task's pool name.
    """

    task_id: str
    owner: str
    pool: str


@dataclass(frozen=True)
class CorpusDagFileStat:
    """Portable subset of Airflow's release-specific Dag parse statistics."""

    file: str
    duration: timedelta
    dag_num: int
    task_num: int


@dataclass(frozen=True)
class CorpusDag:
    """Serialized Dag plus metadata needed without the authoring process.

    Every field but `serialized` is either a primitive or an immutable container of
    frozen dataclasses (`tags` is a `frozenset`, `tasks` a tuple of frozen `CorpusTask`s),
    so nothing about them can be mutated out from under another consumer. `serialized`
    is the one exception: a plain, unprotected `dict` (from `json.loads(json.dumps(...))`
    of the Airflow Dag serializer's output) handed by reference and shared by every
    consumer of the same cached `DagCorpus` in this worker process, including the bundled
    smoke catalog's own checks. Treat it as read-only by convention -- the same way
    `dag_bag`'s own docstring tells callers to treat the live `DagBag` it returns.
    """

    dag_id: str
    tags: frozenset[str]
    tasks: tuple[CorpusTask, ...]
    can_be_scheduled: bool
    catchup: bool
    fileloc: str
    serialized: dict[str, Any] | None
    serialization_error: str | None
    serialization_seconds: float


@dataclass(frozen=True)
class DagCorpus:
    """Cross-process representation of one parsed Dag folder.

    Shared by the public `dag_corpus` fixture and the bundled smoke catalog's corpus-wide
    checks -- both consume the exact same parse, built and cached once per worker process
    (see `get_dag_corpus`). ``runtime_lookups`` is deliberately tri-state: ``None`` means
    the producer reused a ``DagBag`` that `dag_bag` had already parsed without
    interception, so runtime secrets findings are unavailable; an empty tuple means the
    parse was observed and no lookup happened. ``dags`` and ``import_errors`` are
    read-only ``MappingProxyType`` views, not plain ``dict``s -- a consumer cannot mutate
    a shared, cached corpus out from under other consumers in the same worker process.
    That guarantee does not reach inside each ``CorpusDag`` value, though: see
    `CorpusDag`'s own docstring for the one field (``serialized``) it does not cover.
    """

    dags: Mapping[str, CorpusDag]
    import_errors: Mapping[str, str]
    dagbag_stats: tuple[CorpusDagFileStat, ...]
    runtime_lookups: tuple[SecretsLookup, ...] | None
    producer_pid: int
    producer_worker: str


def _parse_timeout(config: pytest.Config) -> float:
    """Read the per-file Dag parse timeout in seconds.

    Parameters:
        config: pytest.Config containing the ``airflow_dag_parse_timeout`` ini value.

    Returns:
        float containing the parse timeout in seconds.

    Raises:
        pytest.UsageError: The ini value is not a finite, positive number.
    """

    value: object = config.getini("airflow_dag_parse_timeout")
    if not isinstance(value, str):
        raise pytest.UsageError("Ini option `airflow_dag_parse_timeout` must be a number")
    try:
        timeout = float(value)
    except ValueError as error:
        raise pytest.UsageError(
            f"Ini option `airflow_dag_parse_timeout` must be a number: '{value}'"
        ) from error
    if not math.isfinite(timeout):
        raise pytest.UsageError(
            f"Ini option `airflow_dag_parse_timeout` must be finite: '{value}'"
        )
    if timeout <= 0:
        raise pytest.UsageError(
            f"Ini option `airflow_dag_parse_timeout` must be positive: '{value}'"
        )
    return timeout


@contextlib.contextmanager
def _parse_timeout_override(timeout: float) -> Generator[None]:
    """Install the Airflow import timeout only for the parse.

    Parameters:
        timeout: float containing the per-file import timeout in seconds.

    Yields:
        None while the timeout is installed.
    """
    name = "AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT"
    previous = os.environ.get(name)
    os.environ[name] = str(timeout)
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = previous


def _encode_task(task: Any) -> dict[str, Any]:
    """Encode one live operator's portable smoke-check metadata.

    Parameters:
        task: Any containing a live Airflow operator.

    Returns:
        dict[str, Any] containing the task's portable metadata.
    """

    return {
        "task_id": task.task_id,
        "owner": task.owner,
        "pool": task.pool,
    }


def _encode_dag(dag: Any, *, serializer: Any) -> dict[str, Any]:
    """Encode one live Dag's portable smoke-check metadata.

    Parameters:
        dag: Any containing the live parsed Dag.
        serializer: Any containing the resolved Dag serializer class, or ``None`` to leave
            the Dag unserialized.

    Returns:
        dict[str, Any] matching `dagcorpus._dag_corpus_payload`'s `dags` entry shape.
    """

    serialized: dict[str, Any] | None = None
    serialization_error: str | None = None
    serialization_seconds = 0.0
    if serializer is not None:
        started = time.perf_counter()
        try:
            encoded = serializer.serialize_dag(dag)
            serialized = json.loads(json.dumps(encoded))
        except Exception as error:
            serialization_error = str(error)
        serialization_seconds = time.perf_counter() - started
    return {
        "tags": sorted(dag.tags),
        "tasks": [_encode_task(task) for task in dag.tasks],
        "can_be_scheduled": dag.timetable.can_be_scheduled,
        "catchup": bool(getattr(dag, "catchup", False)),
        "fileloc": str(getattr(dag, "fileloc", "")),
        "serialized": serialized,
        "serialization_error": serialization_error,
        "serialization_seconds": serialization_seconds,
    }


def _encode_parse(
    dags: dict[str, Any],
    import_errors: dict[str, str],
    stats: Sequence[Any],
    runtime_lookups: Sequence[Any],
    *,
    serialize: bool = True,
) -> dict[str, Any]:
    """Project one parse's results into a JSON-compatible payload.

    Parameters:
        dags: dict[str, Any] mapping `dag_id` to a live parsed Dag.
        import_errors: dict[str, str] mapping file path to import failure message.
        stats: Sequence[Any] containing one Airflow ``FileLoadStat``-shaped entry per file.
        runtime_lookups: Sequence[Any] containing the parse's recorded
            `_compat.introspection.SecretsLookup`-shaped secrets lookups.
        serialize: bool selecting whether every Dag is also serialized.

    Returns:
        dict[str, Any] containing the portable corpus payload.
    """

    serializer = _get_dag_serializer() if serialize and dags else None
    encoded_dags = {}
    total = len(dags)
    for index, (dag_id, dag) in enumerate(sorted(dags.items()), start=1):
        encoded = _encode_dag(dag, serializer=serializer)
        encoded_dags[dag_id] = encoded
        if serializer is None:
            continue
        seconds = encoded["serialization_seconds"]
        if encoded["serialization_error"] is None:
            LOGGER.info(f"Serialized Dag `{dag_id}` in {seconds:.3f}s ({index}/{total})")
        else:
            LOGGER.warning(
                f"Dag `{dag_id}` failed to serialize after {seconds:.3f}s "
                f"({index}/{total}): {encoded['serialization_error']}"
            )
    return {
        "import_errors": dict(import_errors),
        "dagbag_stats": file_load_stats(stats),
        "runtime_lookups": [
            {"kind": lookup.kind, "key": lookup.key, "file": lookup.file, "line": lookup.line}
            for lookup in runtime_lookups
        ],
        "dags": encoded_dags,
    }


def _build_dag_corpus(
    session: pytest.Session, config: pytest.Config, *, serialize: bool = True
) -> DagCorpus:
    """Parse, and by default serialize, the configured Dag folder in the elected process.

    Sets ``AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT`` immediately before construction so Airflow
    hard-kills any single file exceeding the configured timeout; the environment variable is read
    per lookup, not cached at import, so this stays safe to set late and per-run. Reuses a
    DagBag `dag_bag` already parsed for this process, if one exists, rather than parsing
    the Dag folder a second time. The parse is kept privately on the session until
    `get_dag_corpus` holds a serialized corpus, so an unserialized build can be serialized
    later from the same objects: a second parse in one interpreter skips already imported
    helper modules, losing the Dags and secrets lookups their import produced.

    Parameters:
        session: pytest.Session used to reach a DagBag already parsed by `dag_bag`.
        config: pytest.Config containing plugin options and ini values.
        serialize: bool selecting whether every Dag is also serialized. Without it every
            ``serialized`` and ``serialization_error`` is ``None``.

    Returns:
        DagCorpus containing portable data for every consumer: the public `dag_corpus`
        fixture and the bundled smoke catalog alike.
    """

    timeout = _parse_timeout(config)
    runtime_lookups: tuple[SecretsLookup, ...] | None = None
    if _PARSE_KEY in session.stash:
        dag_bag, runtime_lookups = session.stash[_PARSE_KEY]
    elif LIVE_DAG_BAG_KEY in session.stash:
        dag_bag = session.stash[LIVE_DAG_BAG_KEY]
        # `_cached_dag_bag` records lookups during its own parse whenever the catalog is
        # enabled, so reuse normally preserves runtime findings; `None` (uninstrumented)
        # survives only for a bag parsed outside that path.
        runtime_lookups = session.stash.get(LIVE_DAG_BAG_LOOKUPS_KEY, None)
    else:
        dag_folder = _dag_folder(config)
        comms = parse_time_comms(config)
        if comms is not None:
            # Several `dag_corpus`/smoke consumers are deliberately not `db_test`, so
            # nothing has initialized the database by the time they run. A Dag with a
            # top-level Variable or Connection lookup would otherwise charge the whole
            # one-time migration to this item's parse timeout, which budgets for parsing
            # and serialization alone. `--airflow-parse-secrets=off` keeps the build
            # database-free.
            ensure_database(get_bootstrap_state(config).root)
        with _parse_timeout_override(timeout), record_secrets_lookups(dag_folder) as recorded:
            dag_bag = build_dag_bag(dag_folder, comms=comms)
        runtime_lookups = tuple(dict.fromkeys(recorded))
    session.stash[_PARSE_KEY] = (dag_bag, runtime_lookups)
    payload = _encode_parse(
        dag_bag.dags,
        dag_bag.import_errors,
        dag_bag.dagbag_stats,
        runtime_lookups or (),
        serialize=serialize,
    )
    if runtime_lookups is None:
        payload["runtime_lookups"] = None
    return _dag_corpus_from_payload(
        {
            **payload,
            "version": DAG_CORPUS_VERSION,
            "producer_pid": os.getpid(),
            "producer_worker": os.environ.get("PYTEST_XDIST_WORKER", "master"),
        }
    )


def _dag_corpus_payload(corpus: DagCorpus) -> dict[str, Any]:
    """Encode one Dag corpus as JSON-compatible primitives.

    Parameters:
        corpus: DagCorpus produced from the configured Dag folder.

    Returns:
        dict[str, Any] containing the versioned artifact payload.
    """

    return {
        "version": DAG_CORPUS_VERSION,
        "producer_pid": corpus.producer_pid,
        "producer_worker": corpus.producer_worker,
        "import_errors": dict(corpus.import_errors),
        "dagbag_stats": [
            {
                "file": stat.file,
                "duration": stat.duration.total_seconds(),
                "dag_num": stat.dag_num,
                "task_num": stat.task_num,
            }
            for stat in corpus.dagbag_stats
        ],
        "runtime_lookups": None
        if corpus.runtime_lookups is None
        else [
            {
                "kind": lookup.kind,
                "key": lookup.key,
                "file": lookup.file,
                "line": lookup.line,
            }
            for lookup in corpus.runtime_lookups
        ],
        "dags": {
            dag_id: {
                "tags": sorted(dag.tags),
                "tasks": [
                    {
                        "task_id": task.task_id,
                        "owner": task.owner,
                        "pool": task.pool,
                    }
                    for task in dag.tasks
                ],
                "can_be_scheduled": dag.can_be_scheduled,
                "catchup": dag.catchup,
                "fileloc": dag.fileloc,
                "serialized": dag.serialized,
                "serialization_error": dag.serialization_error,
                "serialization_seconds": dag.serialization_seconds,
            }
            for dag_id, dag in corpus.dags.items()
        },
    }


def _dag_corpus_from_payload(payload: dict[str, Any]) -> DagCorpus:
    """Decode one versioned Dag corpus artifact.

    Parameters:
        payload: dict[str, Any] loaded from the shared JSON artifact.

    Returns:
        DagCorpus reconstructed for the current worker.

    Raises:
        ValueError: The artifact schema version is unsupported.
    """

    version = payload.get("version")
    if version != DAG_CORPUS_VERSION:
        raise ValueError(f"Unsupported Dag corpus version: '{version}'")
    runtime_lookups = payload["runtime_lookups"]
    return DagCorpus(
        dags=MappingProxyType(
            {
                dag_id: CorpusDag(
                    dag_id=dag_id,
                    tags=frozenset(value["tags"]),
                    tasks=tuple(CorpusTask(**task) for task in value["tasks"]),
                    can_be_scheduled=value["can_be_scheduled"],
                    catchup=value["catchup"],
                    fileloc=value["fileloc"],
                    serialized=value["serialized"],
                    serialization_error=value["serialization_error"],
                    serialization_seconds=value["serialization_seconds"],
                )
                for dag_id, value in payload["dags"].items()
            }
        ),
        import_errors=MappingProxyType(dict(payload["import_errors"])),
        dagbag_stats=tuple(
            CorpusDagFileStat(
                file=stat["file"],
                duration=timedelta(seconds=stat["duration"]),
                dag_num=stat["dag_num"],
                task_num=stat["task_num"],
            )
            for stat in payload["dagbag_stats"]
        ),
        runtime_lookups=None
        if runtime_lookups is None
        else tuple(SecretsLookup(**lookup) for lookup in runtime_lookups),
        producer_pid=payload["producer_pid"],
        producer_worker=payload["producer_worker"],
    )


def _write_dag_corpus(path: Path, corpus: DagCorpus) -> None:
    """Atomically publish one complete shared Dag corpus artifact.

    Parameters:
        path: pathlib.Path naming the final artifact.
        corpus: DagCorpus to serialize.
    """

    temporary = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        temporary.write_text(
            json.dumps(_dag_corpus_payload(corpus), sort_keys=True), encoding="utf-8"
        )
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def _serialization_onto(first: DagCorpus, later: DagCorpus) -> DagCorpus:
    """Add a later parse's serialization results to the corpus smoke already read.

    Another xdist worker's interpreter may have imported a helper module before parsing,
    and so found different Dags, and a definition may depend on the worker.

    Parameters:
        first: DagCorpus holding the published unserialized snapshot.
        later: DagCorpus produced by the serializing parse.

    Returns:
        DagCorpus equal to `first` plus each Dag's serialization outcome from `later`.

    Raises:
        pytest.UsageError: The two parses found different Dag IDs or Dag metadata.
    """

    missing = sorted(first.dags.keys() - later.dags.keys())
    extra = sorted(later.dags.keys() - first.dags.keys())
    changed = sorted(
        dag_id
        for dag_id in first.dags.keys() & later.dags.keys()
        if first.dags[dag_id]
        != replace(
            later.dags[dag_id],
            serialized=first.dags[dag_id].serialized,
            serialization_error=first.dags[dag_id].serialization_error,
            serialization_seconds=first.dags[dag_id].serialization_seconds,
        )
    )
    if missing or extra or changed:
        raise pytest.UsageError(
            "`dag_corpus` cannot serialize the Dags the smoke catalog parsed, because this "
            f"process's parse differs: missing {missing}, extra {extra}, changed {changed}. "
            "Declare `dag_corpus` as a test argument so one parse serves both"
        )
    return replace(
        first,
        dags=MappingProxyType(
            {
                dag_id: replace(
                    dag,
                    serialized=later.dags[dag_id].serialized,
                    serialization_error=later.dags[dag_id].serialization_error,
                    serialization_seconds=later.dags[dag_id].serialization_seconds,
                )
                for dag_id, dag in first.dags.items()
            }
        ),
        producer_pid=later.producer_pid,
        producer_worker=later.producer_worker,
    )


def _shared_dag_corpus(
    session: pytest.Session, config: pytest.Config, *, serialize: bool = True
) -> DagCorpus:
    """Elect one process to parse Dags and share the result with local workers.

    Parameters:
        session: pytest.Session used to reach a DagBag already parsed by `dag_bag`.
        config: pytest.Config carrying the shared bootstrap run root.
        serialize: bool requiring serialized Dags. ``False`` also accepts the serialized
            artifact when one was already published.

    Returns:
        DagCorpus loaded from or published to the shared run root.

    Raises:
        pytest.UsageError: The serializing parse found Dags that differ from the
            published unserialized ones.
    """

    # Deferred because Airflow only supports POSIX platforms and the plugin's
    # import-light entry point remains useful to platform-independent tooling.
    import fcntl

    root = get_bootstrap_state(config).root
    lock_path = root / DAG_CORPUS_LOCK_NAME
    metadata_artifact = root / DAG_CORPUS_METADATA_ARTIFACT_NAME
    with lock_path.open("ab") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            artifact = root / DAG_CORPUS_ARTIFACT_NAME
            if not serialize and not artifact.is_file():
                artifact = metadata_artifact
            if artifact.is_file():
                payload = json.loads(artifact.read_text(encoding="utf-8"))
                return _dag_corpus_from_payload(payload)
            corpus = _build_dag_corpus(session, config, serialize=serialize)
            # Only a serializing build can find it: otherwise it was loaded above.
            if metadata_artifact.is_file():
                payload = json.loads(metadata_artifact.read_text(encoding="utf-8"))
                corpus = _serialization_onto(_dag_corpus_from_payload(payload), corpus)
            _write_dag_corpus(artifact, corpus)
            LOGGER.info(
                f"Worker `{corpus.producer_worker}` PID {corpus.producer_pid} "
                f"published shared Dag corpus '{artifact}'"
            )
            return corpus
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def get_dag_corpus(session: pytest.Session, config: pytest.Config) -> DagCorpus:
    """Load and process-cache the serialized Dag corpus for one worker session.

    Backs the public `dag_corpus` fixture and the bundled smoke catalog. A worker process
    parses the Dag folder for it at most once: after `_get_metadata_corpus`, the producer
    serializes the parse it kept. Another xdist worker asking first parses for itself.

    Parameters:
        session: pytest.Session used to cache the decoded corpus.
        config: pytest.Config carrying the shared bootstrap run root.

    Returns:
        DagCorpus containing every parsed Dag's portable metadata.

    Raises:
        pytest.UsageError: This worker's parse found Dags that differ from those the
            smoke catalog read.
    """

    if DAG_CORPUS_KEY not in session.stash:
        session.stash[DAG_CORPUS_KEY] = _shared_dag_corpus(session, config)
        # Nothing can need the live objects once a serialized corpus is held.
        if _PARSE_KEY in session.stash:
            del session.stash[_PARSE_KEY]
    return session.stash[DAG_CORPUS_KEY]


def _get_metadata_corpus(session: pytest.Session, config: pytest.Config) -> DagCorpus:
    """Load a corpus for a caller that never reads serialization results.

    Reuses a serialized corpus when one already exists, and otherwise builds one without
    paying for serialization. It is cached apart from `get_dag_corpus`'s, which therefore
    never hands out an unserialized corpus.

    Parameters:
        session: pytest.Session used to cache the decoded corpus.
        config: pytest.Config carrying the shared bootstrap run root.

    Returns:
        DagCorpus whose ``serialized`` fields may all be ``None``.
    """

    if DAG_CORPUS_KEY in session.stash:
        return session.stash[DAG_CORPUS_KEY]
    if DAG_CORPUS_METADATA_KEY not in session.stash:
        session.stash[DAG_CORPUS_METADATA_KEY] = _shared_dag_corpus(
            session, config, serialize=False
        )
    return session.stash[DAG_CORPUS_METADATA_KEY]


def dags_under(
    corpus: DagCorpus, dag_folder: str | Path, subdir: str | Path
) -> Mapping[str, CorpusDag]:
    """Filter a Dag corpus down to Dags whose file lives under one subdirectory.

    A pure in-memory filter over an already-built `corpus`: resolves paths (reading only
    path metadata, e.g. via `stat`, never opening or listing directory contents) and does
    not raise for a `subdir` that does not exist on disk -- that case simply matches
    nothing. Mirrors `_compat/executor.py::relative_dag_path`'s resolve-then-check-
    containment approach, so relative and absolute `subdir` inputs, and
    trailing-slash/`.`/`..` variants, all normalize to the same result.

    Parameters:
        corpus: DagCorpus to filter, typically from `get_dag_corpus` or the `dag_corpus`
            fixture.
        dag_folder: str | Path containing the Dag folder `corpus` was built from.
        subdir: str | Path containing the subdirectory to keep, relative to `dag_folder`.
            An absolute `subdir` is used as-is, matching `pathlib`'s own `/` semantics; one
            outside `dag_folder` simply matches nothing.

    Returns:
        Mapping[str, CorpusDag] containing only the Dags whose `fileloc` resolves under
        `dag_folder` joined with `subdir`, keyed by `dag_id`. Empty when nothing matches,
        including when `subdir` does not exist on disk. Read-only: mutating it raises
        `TypeError`.
    """

    base = (Path(dag_folder) / subdir).resolve()
    return MappingProxyType(
        {
            dag_id: dag
            for dag_id, dag in corpus.dags.items()
            if Path(dag.fileloc).resolve().is_relative_to(base)
        }
    )


__all__ = (
    "CorpusDag",
    "CorpusDagFileStat",
    "CorpusTask",
    "DagCorpus",
    "SecretsLookup",
    "dags_under",
    "get_dag_corpus",
)
