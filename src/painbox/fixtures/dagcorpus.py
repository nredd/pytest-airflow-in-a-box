"""Provide a session-scoped Dag corpus for repository-defined checks.

References:
    https://docs.pytest.org/en/stable/how-to/fixtures.html
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

import pytest

if TYPE_CHECKING:
    from painbox.dagcorpus import DagCorpus

DAG_CORPUS_FIXTURE_NAME: Final[str] = "dag_corpus"
DAG_CORPUS_XDIST_GROUP: Final[str] = "painbox::dag-corpus"


def requires_dag_corpus(item: pytest.Item) -> bool:
    """Report whether one collected test consumes the `dag_corpus` fixture.

    Parameters:
        item: pytest.Item inspected for `dag_corpus` fixture usage.

    Returns:
        bool reporting whether the item requires `dag_corpus`.
    """

    return DAG_CORPUS_FIXTURE_NAME in getattr(item, "fixturenames", ())


@pytest.fixture(scope="session")
def dag_corpus(request: pytest.FixtureRequest, pytestconfig: pytest.Config) -> DagCorpus:
    """Return the portable Dag corpus, once per worker process.

    Backed by the same builder and cross-process cache the bundled smoke catalog
    uses (`dagcorpus.get_dag_corpus`), so a repository-defined whole-corpus check (e.g.
    "every Dag must carry an `owner` tag") reuses cross-worker sharing for
    free instead of parsing the Dag folder itself. Unlike `dag_bag`, this fixture never
    calls `ensure_database` unconditionally: the corpus builder already initializes the
    metadata database only when parse-time secrets resolution is active
    (`parse_secrets.parse_time_comms`), matching the smoke-only path's existing cost
    profile exactly -- forcing it here would make a `dag_corpus`-only run needlessly more
    expensive than the equivalent smoke-only run.

    Prefer `dag_bag` instead when a test needs live Airflow objects (executing tasks,
    inspecting a real `DAG`/operator instance) -- `DagCorpus` is read-only portable
    metadata, not something that crosses back into the live Airflow objects `dag_bag`
    hands back. Treat every field as read-only regardless: `dags`/`import_errors` enforce
    it (`MappingProxyType`, mutation raises `TypeError`), but `CorpusDag.serialized` is a
    plain `dict` handed by reference and shared by every consumer in this worker process,
    including the bundled catalog's own checks -- mutating it is visible to all of them
    and nothing here protects against that.

    Under `--dist loadgroup`, `plugin.py` groups every surviving `dag_corpus` consumer
    plus the bundled smoke catalog onto one xdist worker (`DAG_CORPUS_XDIST_GROUP`), so
    the underlying `get_dag_corpus` cross-worker cache is populated once and reused
    rather than rebuilt per worker.

    Dynamic fixture requests also receive a fully serialized corpus, though they are not
    visible to the collection-time co-location scan, nor to the catalog's decision to skip
    serialization: after the catalog built an unserialized corpus, the first dynamic request
    serializes it on demand.

    Parameters:
        request: pytest.FixtureRequest used to reach the session-scoped corpus cache.
        pytestconfig: pytest.Config containing plugin options and bootstrap state.

    Returns:
        painbox.dagcorpus.DagCorpus containing every parsed Dag's
        portable metadata.

    Raises:
        pytest.UsageError: A dynamic request under xdist parsed the Dag folder again and
            found Dags that differ from those the smoke catalog read.
    """

    # Deferred: `dagcorpus.py` imports `fixtures.dagbag` at module level, which runs
    # this package's `__init__.py` (Python always initializes a parent package before a
    # submodule), which imports this very module -- a module-level import here would
    # cycle back into a still-initializing `dagcorpus.py`. Mirrors
    # `fixtures/dagbag.py::_cached_dag_bag`'s own deferred import of smoke internals,
    # for the same reason.
    from painbox.dagcorpus import get_dag_corpus

    return get_dag_corpus(request.session, pytestconfig)


__all__ = ("dag_corpus",)
