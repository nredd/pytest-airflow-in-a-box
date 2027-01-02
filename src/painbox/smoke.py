"""Collect an opt-in catalog of zero-boilerplate Dag smoke checks.

Every item is synthesized directly on the pytest ``Session`` and anchored to this module's
source file, so the catalog carries no collection dependency on the user's project layout.
Off unless ``airflow_smoke``/``--airflow-smoke`` is enabled; collection cost is zero when disabled.
Explicit file or node-ID positionals scope the run to those tests and drop the catalog; directory
positionals and arg-less runs keep it. An explicit ``-m`` expression that mentions ``smoke``
and would select a real smoke item overrides that positional scoping.

References:
    https://docs.pytest.org/en/stable/example/nonpython.html
    https://docs.pytest.org/en/stable/reference/reference.html#pytest.hookspec.pytest_collection_modifyitems
    https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-serialization.html
"""

from __future__ import annotations

import argparse
import copy
import logging
import os
import re
import time
import warnings
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Generic, TypeVar

import pytest

from painbox._compat.dag import _get_dag_serializer, time_restriction_type
from painbox._compat.db import create_session, get_pool_model
from painbox.antipatterns import (
    DEFAULT_TOP_LEVEL_IO_MODULES,
    find_io_calls,
    find_secrets_lookups,
    parse_dag_module,
)
from painbox.dagcorpus import (
    SERIALIZATION_SKIPPED_KEY,
    CorpusDag,
    DagCorpus,
    _get_metadata_corpus,
    _parse_timeout,
    get_dag_corpus,
)
from painbox.fixtures.dagbag import _dag_folder
from painbox.fixtures.dagcorpus import requires_dag_corpus
from painbox.record import _is_recording_active

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence

    from _pytest._code.code import TerminalRepr

LOGGER = logging.getLogger(__name__)

SMOKE_ENABLED_KEY = pytest.StashKey[bool]()
SERIALIZED_DAG_CACHE_KEY = pytest.StashKey[dict[str, "SerializedDagEntry"]]()
SERIALIZATION_TIMEOUT_FLOOR_SECONDS = 30.0

# TODO(redd): Delete these and `reject_removed_options` after one release,
# https://github.com/nredd/pytest-airflow-in-a-box/issues/406
# https://github.com/nredd/pytest-airflow-in-a-box/issues/415
# https://github.com/nredd/pytest-airflow-in-a-box/issues/416
# https://github.com/nredd/pytest-airflow-in-a-box/issues/421
_REPLACED_INI_OPTIONS: Final[dict[str, str]] = {
    "airflow_executor": "declare `core.executor` in `airflow_config`",
    "airflow_xcom_backend": "declare `core.xcom_backend` in `airflow_config`",
    "airflow_secrets_backend": "declare `secrets.backend` in `airflow_config`",
    "airflow_secrets_backend_kwargs": "declare `secrets.backend_kwargs` in `airflow_config`",
    "airflow_environments": "use `pytest.mark.skipif`",
    "airflow_collect_dags_folder": "run `--airflow-smoke --dag-folder=PATH`",
}
_REMOVED_INI_OPTIONS: Final[tuple[str, ...]] = (
    "airflow_dag_snapshot_dir",
    "airflow_dag_id_pattern",
    "airflow_required_dag_tags",
    "airflow_forbid_default_owner",
    "airflow_forbid_unbounded_expand",
    "airflow_forbid_runtime_varying_dag_args",
    "airflow_dag_bag_fanout",
    "airflow_dag_bag_fanout_workers",
    "airflow_dag_bag_fanout_min_files",
    "airflow_dag_bag_fanout_timeout",
    "airflow_serialization_sample_size",
    "airflow_serialization_sample_seed",
)
_UNSET: Final[object] = object()
_REMOVED_FLAGS: Final[tuple[str, ...]] = (
    "--airflow-smoke-update",
    "--airflow-dag-bag-fanout",
)
_REMOVED_SMOKE_ITEMS: Final[tuple[str, ...]] = (
    "test_dag_serialization_snapshot",
    "test_dag_id_pattern",
    "test_required_dag_tags",
    "test_forbid_default_owner",
    "test_no_unbounded_expand",
    "test_no_runtime_varying_dag_args",
)


@dataclass(frozen=True)
class PoolSeed:
    """One consumer-defined pool seeded before `test_pool_references_exist` runs.

    Parameters:
        name: str containing the pool name.
        slots: int containing the pool's slot capacity.
    """

    name: str
    slots: int


class SlowDagParseWarning(RuntimeWarning):
    """Warn that a Dag file's parse duration crossed the slowpoke ratio."""


class SmokeColocationWarning(RuntimeWarning):
    """Warn that the smoke catalog could not share an xdist worker with `dag_bag`."""


SMOKE_CATALOG_FALLBACK_XDIST_GROUP: Final[str] = "painbox::smoke-catalog-fallback"
"""xdist group the smoke catalog falls back to when no `dag_corpus`/`dag_bag` anchor exists.

Keeps every bundled smoke item on one `--dist loadgroup` worker even when this run has no other
consumer to anchor onto, so `dagcorpus.get_dag_corpus`'s decoded `DagCorpus` is retained by at
most one worker instead of one per worker the catalog happens to be scheduled across.
"""


class SmokeCheckFailure(Exception):
    """Report a bundled smoke check failure with a preformatted message.

    Parameters:
        message: str containing the complete failure body.

    Raises:
        ValueError: The message is empty.
    """

    def __init__(self, message: str) -> None:
        if not message:
            raise ValueError("`message` must be a non-empty failure body")
        super().__init__(message)


@dataclass(frozen=True)
class SerializedDagEntry:
    """Hold one Dag's cached serialization outcome and timing.

    Parameters:
        encoded: dict[str, Any] | None containing the ``serialize_dag`` output, or ``None`` when
            serialization failed.
        error: str | None containing the serialization failure message, or ``None`` on success.
        seconds: float containing the wall-clock duration of ``serialize_dag``.

    Raises:
        ValueError: Both or neither of ``encoded`` and ``error`` are set, or ``seconds`` is
            negative.
    """

    encoded: dict[str, Any] | None
    error: str | None
    seconds: float

    def __post_init__(self) -> None:
        """Validate that the entry records exactly one outcome and a sane duration.

        Raises:
            ValueError: Both or neither of ``encoded`` and ``error`` are set, or ``seconds`` is
                negative.
        """

        if (self.encoded is None) == (self.error is None):
            raise ValueError("Exactly one of `encoded` and `error` must be set")
        if self.seconds < 0:
            raise ValueError(f"`seconds` must be non-negative: '{self.seconds}'")

    def payload(self) -> dict[str, Any]:
        """Return the serialized payload of a successful entry.

        Returns:
            dict[str, Any] containing the ``serialize_dag`` output.

        Raises:
            ValueError: The entry records a serialization failure.
        """

        if self.encoded is None:
            raise ValueError(f"Entry records a serialization failure: '{self.error}'")
        return self.encoded


T = TypeVar("T")


def register_options(parser: pytest.Parser) -> None:
    """Register the bundled smoke catalog's command-line and ini options.

    Parameters:
        parser: pytest.Parser receiving the command-line and ini registrations.
    """

    group = parser.getgroup("painbox")
    group.addoption(
        "--airflow-smoke",
        action="store_true",
        default=None,
        dest="airflow_smoke",
        help="Enable the bundled opt-in `smoke` test catalog.",
    )
    parser.addini(
        "airflow_smoke",
        "Enable the bundled opt-in `smoke` test catalog.",
        type="bool",
        default=False,
    )
    parser.addini(
        "airflow_dag_parse_timeout",
        "Per-file Dag parse timeout in seconds for the smoke integrity test.",
        default="30",
    )
    parser.addini(
        "airflow_dag_parse_slowpoke_ratio",
        "Fraction of the parse timeout above which a file is a slowpoke.",
        default="0.75",
    )
    parser.addini(
        "airflow_smoke_disable",
        "Bundled smoke item names to drop from the catalog (e.g. `test_schedule_sanity`).",
        type="linelist",
        default=[],
    )
    parser.addini(
        "airflow_forbid_top_level_variable_access",
        "Fail Dag files that fetch Variables or Connections at import time.",
        type="bool",
        default=True,
    )
    parser.addini(
        "airflow_forbid_top_level_io",
        "Fail Dag files that call into known I/O modules at import time.",
        type="bool",
        default=True,
    )
    parser.addini(
        "airflow_top_level_io_modules",
        "Module prefixes the top-level I/O smoke check flags; replaces the built-in list.",
        type="linelist",
        default=[],
    )
    parser.addini(
        "airflow_forbid_catchup",
        "Fail Dags that enable catchup.",
        type="bool",
        default=False,
    )
    # Registered so pytest reads them from ini files and `-o` alike; see
    # `reject_removed_options`.
    for name in (*_REMOVED_INI_OPTIONS, *_REPLACED_INI_OPTIONS):
        parser.addini(name, "Removed; setting it is an error.", default=_UNSET)
    for flag in _REMOVED_FLAGS:
        group.addoption(flag, action="store_true", help=argparse.SUPPRESS)


def _ini_is_set(config: pytest.Config, name: str) -> bool:
    """Report whether a removed ini option is configured anywhere.

    Parameters:
        config: pytest.Config containing the parsed command line and ini files.
        name: str naming an ini option registered with the `_UNSET` default.

    Returns:
        bool indicating whether an ini file or `-o` sets the option.
    """

    try:
        return config.getini(name) is not _UNSET
    except (pytest.UsageError, TypeError):
        # A native TOML value of another type fails conversion, so it is set;
        # pytest 9.0 raises a bare `TypeError` there.
        return True


def reject_removed_options(config: pytest.Config) -> None:
    """Fail loudly on leftover configuration of a removed option.

    Runs whether or not the catalog is enabled, so a stale setting never silently stops
    enforcing what it used to.

    Parameters:
        config: pytest.Config containing the parsed command line and ini files.

    Raises:
        pytest.UsageError: A removed ini key, flag, or `airflow_smoke_disable` name is set.

    References:
        https://github.com/nredd/pytest-airflow-in-a-box/issues/406
        https://github.com/nredd/pytest-airflow-in-a-box/issues/415
        https://github.com/nredd/pytest-airflow-in-a-box/issues/416
        https://github.com/nredd/pytest-airflow-in-a-box/issues/421
    """

    leftovers = [
        f"ini option `{name}`" for name in _REMOVED_INI_OPTIONS if _ini_is_set(config, name)
    ]
    leftovers += [
        f"flag `{flag}`"
        for flag in _REMOVED_FLAGS
        if config.getoption(flag.lstrip("-").replace("-", "_"))
    ]
    leftovers += [
        f"ini option `{name}` ({replacement})"
        for name, replacement in _REPLACED_INI_OPTIONS.items()
        if _ini_is_set(config, name)
    ]
    disabled = config.getini("airflow_smoke_disable")
    leftovers += [
        f"`airflow_smoke_disable` name `{name}`"
        for name in _REMOVED_SMOKE_ITEMS
        if name in disabled
    ]
    if leftovers:
        raise pytest.UsageError(
            f"Delete removed configuration: {', '.join(leftovers)}; see the changelog for "
            "replacements"
        )


def _smoke_enabled(config: pytest.Config) -> bool:
    """Resolve and cache whether the bundled smoke catalog is enabled.

    Parameters:
        config: pytest.Config containing plugin options and ini values.

    Returns:
        bool indicating whether smoke items should be collected.
    """

    if SMOKE_ENABLED_KEY in config.stash:
        return config.stash[SMOKE_ENABLED_KEY]

    option_value: object = config.getoption("airflow_smoke")
    if option_value is not None:
        enabled = bool(option_value)
    else:
        ini_value: object = config.getini("airflow_smoke")
        if not isinstance(ini_value, bool):
            raise pytest.UsageError("Ini option `airflow_smoke` must be a boolean")
        enabled = ini_value
    config.stash[SMOKE_ENABLED_KEY] = enabled
    return enabled


# `_SMOKE_ITEM_NAMES` and `_SMOKE_ITEM_MARK_SETS` are derived from `SMOKE_CATALOG` near the
# bottom of this module, after every check's `run`/`enable` is defined. Both are referenced
# only from function bodies below (`_disabled_smoke_items`, `_markexpr_wants_smoke`), so the
# forward reference is safe -- neither is needed until collection time, long after the whole
# module has finished importing.

# Requires the literal `smoke` identifier somewhere in `-m`, not just an expression a real
# smoke item's marks happen to satisfy: `_SMOKE_ITEM_MARK_SETS` only carries a handful of
# generic, widely-reused names (`timeout`, `db_test`), so e.g. `-m "not slow"` or a bare
# `-m timeout` would otherwise vacuously match too (absence of an unrelated marker), silently
# pulling the whole catalog into a run explicitly scoped to one unrelated file. Mentioning
# `smoke` at all is the actual unambiguous opt-in signal.
_SMOKE_MARKEXPR_TOKEN = re.compile(r"\bsmoke\b")


def _markexpr_wants_smoke(config: pytest.Config) -> bool:
    """Report whether ``-m``/ini ``markexpr`` explicitly opts into the smoke catalog.

    An explicit ``-m`` expression mentioning ``smoke`` is unambiguous opt-in and must win
    over the file/node-ID scoping in `_smoke_in_scope`, or ``-m smoke`` (or any other
    expression a real smoke item's marks would satisfy, e.g. ``-m "smoke and timeout"``)
    combined with an explicit positional silently selects nothing. A single flat matcher
    over the union of known marker names is not enough to resolve the expression once it
    does mention ``smoke``: e.g. ``-m "smoke and not db_test"`` genuinely selects every
    smoke item that lacks ``db_test``, but a union matcher sees ``db_test`` as present
    (some other item carries it) and wrongly evaluates the expression to ``False``.
    Evaluating against each concrete mark set in `_SMOKE_ITEM_MARK_SETS` in turn avoids that.

    Parameters:
        config: pytest.Config carrying the resolved ``-m`` mark expression.

    Returns:
        bool indicating whether the expression mentions `smoke` and matches a real item.
    """

    markexpr: str = config.option.markexpr
    if not markexpr or not _SMOKE_MARKEXPR_TOKEN.search(markexpr):
        return False
    try:
        # Local import: deferred so a future pytest release relocating this private,
        # version-coupled symbol can't break collection for every plugin user -- only a run
        # that already enabled the smoke catalog (`_smoke_enabled` is true by the time
        # `_smoke_in_scope` calls this) ever reaches this branch.
        from _pytest.mark.expression import Expression

        # `Expression.compile` raises `SyntaxError` on pytest >= 9 and the private,
        # version-specific `_pytest.mark.expression.ParseError` (unrelated to `SyntaxError`)
        # on pytest 8.x, the floor this plugin supports; `.evaluate` can itself raise
        # `pytest.UsageError` for an expression form the matcher rejects. Catching broadly
        # here is safe: an unparsable/unsupported `markexpr` is handled again, correctly
        # typed, by pytest's own `-m` handling right after this `tryfirst` hook returns.
        expression = Expression.compile(markexpr)
        return any(
            expression.evaluate(
                lambda name, /, mark_set=mark_set, **kwargs: name in mark_set and not kwargs
            )
            for mark_set in _SMOKE_ITEM_MARK_SETS
        )
    except Exception:
        return False


def _smoke_in_scope(config: pytest.Config) -> bool:
    """Report whether the run's positional selection leaves the smoke catalog in scope.

    The catalog is synthesized onto the ``Session`` after ``perform_collect`` has already
    honored positional args, so node-ID and file selection must be re-applied here: explicit
    file or node-ID positionals scope the run to those tests only, while directory positionals
    (and arg-less runs, including ``testpaths``-driven ones) keep the session-level catalog.
    An explicit ``-m`` expression that would select a smoke item (see
    `_markexpr_wants_smoke`) overrides that positional scoping, since it is unambiguous
    opt-in. Keyword deselection (``-k``/``--deselect``) needs no handling -- pytest applies
    it after this plugin's ``tryfirst`` collection hook.

    Parameters:
        config: pytest.Config containing resolved positional args and invocation metadata.

    Returns:
        bool indicating whether the bundled catalog should be appended to the collection.
    """

    if _markexpr_wants_smoke(config):
        return True

    if config.args_source is not pytest.Config.ArgsSource.ARGS:
        return True

    invocation_dir = config.invocation_params.dir
    for arg in config.args:
        path_part, separator, _ = arg.partition("::")
        if separator:
            continue
        if (invocation_dir / path_part).is_dir():
            return True
    return False


def _slowpoke_ratio(config: pytest.Config) -> float:
    """Read the slowpoke warning ratio of the parse timeout.

    Parameters:
        config: pytest.Config containing the ``airflow_dag_parse_slowpoke_ratio`` ini value.

    Returns:
        float containing the ratio, in ``(0, 1]``.

    Raises:
        pytest.UsageError: The ini value is not a number in ``(0, 1]``.
    """

    value: object = config.getini("airflow_dag_parse_slowpoke_ratio")
    if not isinstance(value, str):
        raise pytest.UsageError("Ini option `airflow_dag_parse_slowpoke_ratio` must be a number")
    try:
        ratio = float(value)
    except ValueError as error:
        raise pytest.UsageError(
            f"Ini option `airflow_dag_parse_slowpoke_ratio` must be a number: '{value}'"
        ) from error
    if not (0 < ratio <= 1):
        raise pytest.UsageError(
            f"Ini option `airflow_dag_parse_slowpoke_ratio` must be in (0, 1]: '{value}'"
        )
    return ratio


def _disabled_smoke_items(config: pytest.Config) -> frozenset[str]:
    """Read the bundled smoke item names dropped from the catalog.

    Parameters:
        config: pytest.Config containing the ``airflow_smoke_disable`` ini value.

    Returns:
        frozenset[str] containing the disabled item names; empty when nothing is disabled.

    Raises:
        pytest.UsageError: The ini value is not a list of strings, or names an item outside
            `_SMOKE_ITEM_NAMES`.
    """

    lines: object = config.getini("airflow_smoke_disable")
    if not isinstance(lines, list) or any(not isinstance(line, str) for line in lines):
        raise pytest.UsageError("Ini option `airflow_smoke_disable` must be a list of names")
    disabled = frozenset(lines)
    unknown = disabled - _SMOKE_ITEM_NAMES
    if unknown:
        raise pytest.UsageError(
            f"Ini option `airflow_smoke_disable` names unknown smoke item(s): "
            f"{sorted(unknown)}; must be a subset of {sorted(_SMOKE_ITEM_NAMES)}"
        )
    return disabled


def _pool_seeds(config: pytest.Config) -> tuple[PoolSeed, ...]:
    """Read the pools seeded before `test_pool_references_exist` runs.

    Parameters:
        config: pytest.Config containing the ``airflow_pools`` ini value.

    Returns:
        tuple[PoolSeed, ...] containing the configured pools; empty when unset.

    Raises:
        pytest.UsageError: A line is malformed, a name repeats, or slots is not a
            positive integer.
    """

    lines: object = config.getini("airflow_pools")
    if not isinstance(lines, list) or any(not isinstance(line, str) for line in lines):
        raise pytest.UsageError("Ini option `airflow_pools` must be a list of lines")
    seen: set[str] = set()
    pools: list[PoolSeed] = []
    for line in lines:
        name, separator, value = (part.strip() for part in line.partition("="))
        if not separator or not name or not value:
            raise pytest.UsageError(
                f"Ini option `airflow_pools` line must be `name = slots`: '{line}'"
            )
        if name in seen:
            raise pytest.UsageError(f"Duplicate `airflow_pools` pool name: `{name}`")
        try:
            slots = int(value)
        except ValueError as error:
            raise pytest.UsageError(
                f"Ini option `airflow_pools` slots must be an integer: '{line}'"
            ) from error
        if slots <= 0:
            raise pytest.UsageError(f"Ini option `airflow_pools` slots must be positive: '{line}'")
        seen.add(name)
        pools.append(PoolSeed(name=name, slots=slots))
    return tuple(pools)


def _bool_ini(config: pytest.Config, name: str) -> bool:
    """Read one boolean ini option shared by the on/off smoke policies.

    Parameters:
        config: pytest.Config containing the ini value.
        name: str naming the registered boolean ini option.

    Returns:
        bool containing the configured value.

    Raises:
        pytest.UsageError: The ini value is not a boolean.
    """

    value: object = config.getini(name)
    if not isinstance(value, bool):
        raise pytest.UsageError(f"Ini option `{name}` must be a boolean")
    return value


def _forbid_top_level_variable_access(config: pytest.Config) -> bool:
    """Read whether import-time Variable and Connection lookups should fail.

    Parameters:
        config: pytest.Config containing the ``airflow_forbid_top_level_variable_access``
            ini value.

    Returns:
        bool indicating whether the check is active.

    Raises:
        pytest.UsageError: The ini value is not a boolean.
    """

    return _bool_ini(config, "airflow_forbid_top_level_variable_access")


def _forbid_top_level_io(config: pytest.Config) -> bool:
    """Read whether import-time calls into known I/O modules should fail.

    Parameters:
        config: pytest.Config containing the ``airflow_forbid_top_level_io`` ini value.

    Returns:
        bool indicating whether the check is active.

    Raises:
        pytest.UsageError: The ini value is not a boolean.
    """

    return _bool_ini(config, "airflow_forbid_top_level_io")


def _top_level_io_modules(config: pytest.Config) -> tuple[str, ...]:
    """Read the module prefixes the top-level I/O check flags.

    A non-empty ``airflow_top_level_io_modules`` list replaces the built-in default list
    rather than extending it, so a consumer who wants "defaults plus one" copies the list.

    Parameters:
        config: pytest.Config containing the ``airflow_top_level_io_modules`` ini value.

    Returns:
        tuple[str, ...] containing the configured prefixes, or the built-in defaults.

    Raises:
        pytest.UsageError: The ini value is not a list of non-empty module names.
    """

    lines: object = config.getini("airflow_top_level_io_modules")
    if not isinstance(lines, list) or any(not isinstance(line, str) for line in lines):
        raise pytest.UsageError(
            "Ini option `airflow_top_level_io_modules` must be a list of module names"
        )
    modules = tuple(line.strip() for line in lines)
    if any(not module for module in modules):
        raise pytest.UsageError(
            "Ini option `airflow_top_level_io_modules` must not contain empty module names"
        )
    return modules or DEFAULT_TOP_LEVEL_IO_MODULES


def _forbid_catchup(config: pytest.Config) -> bool:
    """Read whether Dags that enable ``catchup`` should fail.

    Parameters:
        config: pytest.Config containing the ``airflow_forbid_catchup`` ini value.

    Returns:
        bool indicating whether the check is active.

    Raises:
        pytest.UsageError: The ini value is not a boolean.
    """

    return _bool_ini(config, "airflow_forbid_catchup")


_CORPUS_TIMEOUT_KEY = pytest.StashKey[float]()


def _corpus_timeout(config: pytest.Config) -> float:
    """Scale the per-file parse timeout by the Dag folder's file count.

    Parameters:
        config: pytest.Config containing plugin options and ini values, and caching
            the result so the Dag folder is walked once per session.

    Returns:
        float containing the corpus-wide item timeout in seconds.
    """

    if _CORPUS_TIMEOUT_KEY not in config.stash:
        timeout = _parse_timeout(config)
        folder = _dag_folder(config)
        file_count = max(1, len(list(folder.rglob("*.py")))) if folder.is_dir() else 1
        config.stash[_CORPUS_TIMEOUT_KEY] = timeout * file_count
    return config.stash[_CORPUS_TIMEOUT_KEY]


def _serialization_timeout(config: pytest.Config) -> float:
    """Bound the serialization roundtrip item without inheriting a tiny parse timeout.

    The corpus-scaled parse deadline is the only pre-parse proxy for corpus size, but a user
    tuning ``airflow_dag_parse_timeout`` down for a fast parse check must not starve the
    serialization pass, whose cost scales with tasks rather than files.

    Parameters:
        config: pytest.Config containing plugin options and ini values.

    Returns:
        float containing the roundtrip item timeout in seconds.
    """

    return max(SERIALIZATION_TIMEOUT_FLOOR_SECONDS, _corpus_timeout(config))


def _smoke_item_timeout(config: pytest.Config) -> float:
    """Bound an item that may become the shared corpus producer.

    Parameters:
        config: pytest.Config containing plugin options and ini values.

    Returns:
        float containing the combined parse and serialization budget in seconds.
    """

    return _corpus_timeout(config) + _serialization_timeout(config)


def _serialization_skipped(session: pytest.Session) -> bool:
    """Report whether this run skips Dag serialization.

    `plugin.py` asks once, at `pytest_collection_finish`: the final selection alone decides,
    so every xdist worker and every test order agrees.

    Parameters:
        session: pytest.Session whose selected items are inspected.

    Returns:
        bool reporting that `SMOKE_CATALOG` checks are selected, none of them reads
        serialized Dags and no selected test declares `dag_corpus`. Per-file `dag-import`
        items are not `SMOKE_CATALOG` checks and do not count; they read only import errors.
    """

    catalog = [
        item
        for item in session.items
        if isinstance(item, _CatalogItem) and item.name in _SMOKE_ITEM_NAMES
    ]
    return bool(catalog) and not (
        any(item.reads_serialized for item in catalog)
        or any(requires_dag_corpus(item) for item in session.items)
    )


def _serialized_dag_cache(
    session: pytest.Session, config: pytest.Config
) -> dict[str, SerializedDagEntry]:
    """Expose the producer's serialization results to every smoke item.

    The producer of the shared corpus serialized every Dag when it published it.

    Parameters:
        session: pytest.Session used to cache the serialized corpus.
        config: pytest.Config containing plugin options and ini values.

    Returns:
        dict[str, SerializedDagEntry] mapping each ``dag_id`` to its outcome.
    """

    if SERIALIZED_DAG_CACHE_KEY in session.stash:
        return session.stash[SERIALIZED_DAG_CACHE_KEY]

    entries = {
        dag_id: SerializedDagEntry(
            encoded=dag.serialized,
            error=dag.serialization_error,
            seconds=dag.serialization_seconds,
        )
        for dag_id, dag in sorted(get_dag_corpus(session, config).dags.items())
    }

    session.stash[SERIALIZED_DAG_CACHE_KEY] = entries
    return entries


def _render_table(headers: Sequence[str], rows: Sequence[Mapping[str, str]]) -> str:
    """Render a plain-text table with fixed-width, left-justified columns.

    Owned replacement for ``airflow.cli.simple_table.AirflowConsole`` -- an unstable CLI
    internal this plugin only ever used for report rendering. The header row and its dash
    separator render even when ``rows`` is empty, so an empty report still names its columns.
    Each column is as wide as its widest content (header or cell); the separator spans every
    column's full width while header and data lines carry no trailing padding. Widths are
    measured in code points, so double-width (e.g. CJK) cells render misaligned -- accepted,
    since Dag file paths and ids are overwhelmingly ASCII.

    Parameters:
        headers: Sequence[str] naming the columns, in render order. Each header doubles as
            the key that looks its cell up in every row mapping.
        rows: Sequence[Mapping[str, str]] containing one mapping per table row, keyed by
            header name.

    Returns:
        str containing the rendered table text, terminated by a newline.
    """

    # The literal 0 is not dead: with zero rows the unpacking leaves max() a single int
    # argument, which it would reject as a non-iterable.
    widths = [max(len(header), *(len(row[header]) for row in rows), 0) for header in headers]

    def _line(cells: Iterable[str]) -> str:
        return " | ".join(
            cell.ljust(width) for cell, width in zip(cells, widths, strict=True)
        ).rstrip()

    lines = [_line(headers), "-+-".join("-" * width for width in widths)]
    lines.extend(_line(row[header] for header in headers) for row in rows)
    return "\n".join(lines) + "\n"


def _log_stats_table(dag_bag: Any, *, timeout: float, ratio: float) -> str:
    """Render and log a slowest-first table of every parsed Dag file.

    Parameters:
        dag_bag: Any containing portable Dag parse statistics.
        timeout: float containing the hard per-file parse timeout in seconds.
        ratio: float containing the slowpoke warning ratio of the timeout.

    Returns:
        str containing the rendered table text.
    """

    threshold = ratio * timeout

    def _status(seconds: float) -> str:
        if seconds > timeout:
            return f"SLOWPOKE (>{timeout:.1f}s timeout)"
        if seconds > threshold:
            return f"SLOWPOKE (>{ratio:.0%} of {timeout:.1f}s)"
        return "ok"

    rows = [
        {
            "file": stat.file,
            "dags": str(stat.dag_num),
            "tasks": str(stat.task_num),
            "duration": f"{stat.duration.total_seconds():.3f}s",
            "status": _status(stat.duration.total_seconds()),
        }
        for stat in dag_bag.dagbag_stats
    ]
    text = _render_table(("file", "dags", "tasks", "duration", "status"), rows)
    LOGGER.info(f"Dag bag parse report:\n{text}")
    return text


def _log_serialization_table(
    entries: dict[str, SerializedDagEntry],
    deserialize_seconds: dict[str, float],
    failed_ids: frozenset[str],
) -> str:
    """Render and log a slowest-first table of every serialized Dag.

    Parameters:
        entries: dict[str, SerializedDagEntry] mapping each ``dag_id`` to its serialization
            outcome and timing.
        deserialize_seconds: dict[str, float] mapping each round-tripped ``dag_id`` to its
            deserialization duration; Dags absent from the mapping render a ``-`` column.
        failed_ids: frozenset[str] containing every ``dag_id`` that failed either round-trip
            stage.

    Returns:
        str containing the rendered table text.
    """

    def _total(dag_id: str) -> float:
        return entries[dag_id].seconds + deserialize_seconds.get(dag_id, 0.0)

    def _mapper(dag_id: str) -> dict[str, str]:
        entry = entries[dag_id]
        decode = deserialize_seconds.get(dag_id)
        return {
            "dag_id": dag_id,
            "serialize": f"{entry.seconds:.3f}s",
            "deserialize": "-" if decode is None else f"{decode:.3f}s",
            "total": f"{_total(dag_id):.3f}s",
            "status": "FAILED" if dag_id in failed_ids else "ok",
        }

    rows = [_mapper(dag_id) for dag_id in sorted(entries, key=_total, reverse=True)]
    text = _render_table(("dag_id", "serialize", "deserialize", "total", "status"), rows)
    LOGGER.info(f"Dag serialization report:\n{text}")
    return text


def _run_dag_bag_integrity(context: SmokeContext, _enabled: bool) -> None:
    """Parse the configured Dag folder and enforce timeout and import-error policy.

    Parameters:
        context: SmokeContext bundling the session and config this check runs against.
        _enabled: bool, unused; `test_dag_bag_integrity` takes no configuration payload.

    Raises:
        SmokeCheckFailure: Any file failed to import or exceeded the parse timeout.
    """

    timeout = _parse_timeout(context.config)
    ratio = _slowpoke_ratio(context.config)
    dag_bag = context.corpus
    table = _log_stats_table(dag_bag, timeout=timeout, ratio=ratio)

    failures: list[str] = []
    if dag_bag.import_errors:
        for path, message in sorted(dag_bag.import_errors.items()):
            failures.append(f"Dag file import check failed: '{path}'\n{message.rstrip()}")

    slowpokes: list[str] = []
    for stat in dag_bag.dagbag_stats:
        seconds = stat.duration.total_seconds()
        if seconds > timeout:
            failures.append(
                f"Dag file '{stat.file}' took {seconds:.3f}s, exceeding the "
                f"{timeout:.1f}s parse timeout"
            )
        elif seconds > ratio * timeout:
            slowpokes.append(stat.file)

    for slowpoke in slowpokes:
        warnings.warn(
            SlowDagParseWarning(
                f"Dag file '{slowpoke}' exceeded {ratio:.0%} of the {timeout:.1f}s parse timeout"
            ),
            stacklevel=1,
        )

    if failures:
        raise SmokeCheckFailure("\n\n".join(failures) + f"\n\n{table}")


def _run_dag_file_import(context: SmokeContext, path: Path) -> None:
    """Fail when one Dag file has an import error in the shared corpus.

    Parameters:
        context: SmokeContext bundling the session and config this check runs against.
        path: pathlib.Path containing the resolved Dag file or zip archive.

    Raises:
        SmokeCheckFailure: The file, or a member of the archive, failed to import.
    """

    folder = context.dag_folder.resolve()
    failures: list[str] = []
    for key, message in sorted(context.corpus.import_errors.items()):
        candidate = (folder / key).resolve()
        if candidate == path or path in candidate.parents:
            failures.append(f"Dag file import check failed: '{key}'\n{message.rstrip()}")
    if failures:
        raise SmokeCheckFailure("\n\n".join(failures))


def _run_dag_serialization_roundtrip(context: SmokeContext, _enabled: bool) -> None:
    """Round-trip every cached serialized Dag and log a slowest-first timing table.

    Parameters:
        context: SmokeContext bundling the session and config this check runs against.
        _enabled: bool, unused; `test_dag_serialization_roundtrip` takes no payload.

    Raises:
        SmokeCheckFailure: Any Dag failed to round-trip through serialization.
    """

    entries = context.serialized_cache
    serialized_dag_class = _get_dag_serializer()
    failures: list[str] = []
    failed_ids: set[str] = set()
    deserialize_seconds: dict[str, float] = {}
    total = len(entries)
    for index, (dag_id, entry) in enumerate(sorted(entries.items()), start=1):
        if entry.error is not None:
            failures.append(
                f"Dag `{dag_id}` failed to round-trip through serialization: {entry.error}"
            )
            failed_ids.add(dag_id)
            continue
        started = time.perf_counter()
        try:
            # Deserialization mutates its input, so the shared cache gets a copy.
            serialized_dag_class.deserialize_dag(copy.deepcopy(entry.payload()))
        except Exception as error:
            deserialize_seconds[dag_id] = time.perf_counter() - started
            failures.append(f"Dag `{dag_id}` failed to round-trip through serialization: {error}")
            failed_ids.add(dag_id)
            continue
        deserialize_seconds[dag_id] = time.perf_counter() - started
        LOGGER.info(
            f"Round-tripped Dag `{dag_id}` in {deserialize_seconds[dag_id]:.3f}s ({index}/{total})"
        )
    table = _log_serialization_table(entries, deserialize_seconds, frozenset(failed_ids))
    if failures:
        raise SmokeCheckFailure("\n\n".join(failures) + f"\n\n{table}")


def _run_schedule_sanity(context: SmokeContext, _enabled: bool) -> None:
    """Compute the next scheduled run for every scheduled Dag in the serialized cache.

    Serialization failures normally belong to ``test_dag_serialization_roundtrip``; when that
    item is disabled via ``airflow_smoke_disable``, this check reports them itself, so a Dag the
    scheduler cannot serialize does not silently pass just because its usual reporter
    is gone.

    Parameters:
        context: SmokeContext bundling the session and config this check runs against.
        _enabled: bool, unused; `test_schedule_sanity` takes no payload.

    Raises:
        SmokeCheckFailure: A scheduled Dag's timetable raised while computing its next run,
            or (only when ``test_dag_serialization_roundtrip`` is disabled) a scheduled Dag
            failed to serialize.
    """

    time_restriction_class = time_restriction_type()
    dag_bag = context.corpus
    entries = context.serialized_cache
    serialized_dag_class = _get_dag_serializer()
    roundtrip_disabled = "test_dag_serialization_roundtrip" in context.disabled
    failures: list[str] = []
    for dag_id, dag in sorted(dag_bag.dags.items()):
        can_be_scheduled = (
            dag.can_be_scheduled if isinstance(dag, CorpusDag) else dag.timetable.can_be_scheduled
        )
        if not can_be_scheduled:
            continue
        entry = entries.get(dag_id)
        if entry is None:
            continue
        if entry.error is not None:
            if roundtrip_disabled:
                failures.append(f"Dag `{dag_id}` failed to serialize: {entry.error}")
            continue
        try:
            # Deserialization mutates its input, so the shared cache gets a copy.
            decoded = serialized_dag_class.deserialize_dag(copy.deepcopy(entry.payload()))
            restriction = time_restriction_class(
                earliest=decoded.start_date,
                latest=decoded.end_date,
                catchup=decoded.catchup,
            )
            decoded.timetable.next_dagrun_info(
                last_automated_data_interval=None,
                restriction=restriction,
            )
        except Exception as error:
            failures.append(f"Dag `{dag_id}` could not compute its next scheduled run: {error}")
    if failures:
        raise SmokeCheckFailure("\n\n".join(failures))


def _run_pool_references_exist(context: SmokeContext, pools: tuple[PoolSeed, ...]) -> None:
    """Seed configured pools, then resolve every task's pool against the database.

    Seeding is idempotent: a configured pool already present with the same slot
    count is treated as already seeded rather than an error, so this check stays
    safe to execute more than once against the same database -- under
    ``pytest-xdist --dist each``, every worker runs it, and a rerun tool
    may execute it again after a failure.

    Parameters:
        context: SmokeContext bundling the session and config this check runs against.
        pools: tuple[PoolSeed, ...] containing pools to seed before checking references.

    Raises:
        SmokeCheckFailure: A configured pool already exists with a different slot
            count, or a task references a pool the database does not contain.
    """

    pool_model = get_pool_model()
    dag_bag = context.corpus
    failures: list[str] = []
    with create_session() as database_session:
        existing: dict[str, int] = {
            name: slots
            for pool in pool_model.get_pools(session=database_session)
            if isinstance(name := pool.pool, str) and isinstance(slots := pool.slots, int)
        }
        conflicts = sorted(
            seed.name
            for seed in pools
            if seed.name in existing and existing[seed.name] != seed.slots
        )
        if conflicts:
            names = ", ".join(f"`{name}`" for name in conflicts)
            raise SmokeCheckFailure(
                f"`airflow_pools` cannot seed {names}; a pool with that name already "
                "exists with a different slot count. Remove it from `airflow_pools` "
                "or match its existing slots"
            )
        to_seed = [seed for seed in pools if seed.name not in existing]
        if to_seed:
            database_session.add_all(
                pool_model(pool=seed.name, slots=seed.slots, include_deferred=False)
                for seed in to_seed
            )
        known = set(existing) | {seed.name for seed in pools}
        for dag_id, dag in sorted(dag_bag.dags.items()):
            for task in dag.tasks:
                if task.pool not in known:
                    failures.append(
                        f"Dag `{dag_id}` task `{task.task_id}` references unknown pool "
                        f"`{task.pool}`"
                    )
    if failures:
        raise SmokeCheckFailure("\n\n".join(failures))


def _corpus_source_files(corpus: DagCorpus, folder: Path) -> list[tuple[str, Path]]:
    """Resolve each parsed Dag file's display name and absolute path.

    Scanning the statistics paths covers exactly the files Airflow parsed, inheriting
    ``.airflowignore`` and underscore-prefix handling for free -- but releases differ in
    what the path holds. Airflow 3.2+ records a Dag-folder-relative path, while 3.1 and
    2.x strip ``settings.DAGS_FOLDER`` (the bootstrap folder) from the front, which is a
    no-op leaving the path absolute whenever the parsed folder is a configured
    ``--dag-folder``; 3.2+ also falls back to the absolute path for files outside the
    folder. Both shapes are resolved here rather than trusted.

    Parameters:
        corpus: DagCorpus containing the parsed Dag folder's file statistics.
        folder: pathlib.Path containing the configured Dag folder.

    Returns:
        list[tuple[str, pathlib.Path]] pairing each display name with its absolute path.
    """

    pairs: list[tuple[str, Path]] = []
    for stat in corpus.dagbag_stats:
        candidate = folder / stat.file.lstrip("/")
        if not candidate.is_file():
            absolute = Path(stat.file)
            if absolute.is_file():
                candidate = absolute
        pairs.append((stat.file, candidate))
    return pairs


def _enable_top_level_variable_access(config: pytest.Config) -> bool | None:
    """Report whether the top-level Variable/Connection access check is enabled.

    Parameters:
        config: pytest.Config containing the ``airflow_forbid_top_level_variable_access``
            ini value.

    Returns:
        bool | None containing ``True`` when the policy is active, else ``None``.
    """

    return True if _forbid_top_level_variable_access(config) else None


def _run_top_level_variable_access(context: SmokeContext, _enabled: bool) -> None:
    """Merge AST and runtime secrets-lookup findings over the parsed corpus.

    The AST pass reports direct top-level calls with exact locations; the runtime pass
    adds lookups hidden behind helpers, recorded while the corpus producer (or the
    `dag_bag` parse it reuses) filled the ``DagBag``. Runtime findings deduplicate
    against AST findings by file and call span, and degrade gracefully to AST-only for
    a ``DagBag`` parsed without instrumentation.

    Parameters:
        context: SmokeContext bundling the session and config this check runs against.
        _enabled: bool, unused; `test_no_top_level_variable_access` takes no payload.

    Raises:
        SmokeCheckFailure: Any Dag file performs an import-time secrets lookup.
    """

    corpus = context.corpus
    folder = context.dag_folder
    failures: list[str] = []
    spans: dict[str, list[tuple[int, int]]] = {}
    for display, path in _corpus_source_files(corpus, folder):
        parsed = parse_dag_module(path)
        if parsed is None:
            continue
        for finding in find_secrets_lookups(*parsed):
            spans.setdefault(str(path.resolve()), []).append((finding.line, finding.end_line))
            failures.append(
                f"Dag file '{display}' line {finding.line} calls `{finding.snippet}` at "
                f"import time; secrets lookups in top-level code run on every scheduler "
                f"parse loop -- move them into task scope"
            )
    if corpus.runtime_lookups is None:
        LOGGER.info(
            "Runtime secrets interception unavailable: the shared corpus reused a "
            "DagBag parsed without instrumentation; AST findings still apply"
        )
    else:
        for lookup in corpus.runtime_lookups:
            # A frame line may fall anywhere in the call span, so runtime findings
            # deduplicate against the AST finding's whole line span.
            if (
                lookup.file is not None
                and lookup.line is not None
                and any(
                    start <= lookup.line <= end
                    for start, end in spans.get(str(Path(lookup.file).resolve()), ())
                )
            ):
                continue
            origin = "an unattributed location" if lookup.file is None else f"'{lookup.file}'"
            failures.append(
                f"Parsing the Dag folder fetched {lookup.kind} '{lookup.key}' from "
                f"{origin}; secrets lookups in top-level code run on every scheduler "
                f"parse loop -- move them into task scope"
            )
    if failures:
        raise SmokeCheckFailure("\n\n".join(failures))


def _enable_top_level_io(config: pytest.Config) -> tuple[str, ...] | None:
    """Resolve the top-level I/O check's payload, or report it disabled.

    Parameters:
        config: pytest.Config containing the ``airflow_forbid_top_level_io`` and
            ``airflow_top_level_io_modules`` values.

    Returns:
        tuple[str, ...] | None containing the configured module prefixes, or ``None`` when
        the policy is off.
    """

    if not _forbid_top_level_io(config):
        return None
    return _top_level_io_modules(config)


def _run_top_level_io(context: SmokeContext, io_modules: tuple[str, ...]) -> None:
    """Scan every parsed Dag file for import-time calls into configured I/O modules.

    Parameters:
        context: SmokeContext bundling the session and config this check runs against.
        io_modules: tuple[str, ...] containing the module prefixes to flag.

    Raises:
        SmokeCheckFailure: Any Dag file performs import-time network or database I/O.
    """

    corpus = context.corpus
    folder = context.dag_folder
    failures: list[str] = []
    for display, path in _corpus_source_files(corpus, folder):
        parsed = parse_dag_module(path)
        if parsed is None:
            continue
        for finding in find_io_calls(*parsed, io_modules):
            failures.append(
                f"Dag file '{display}' line {finding.line} calls `{finding.snippet}` at "
                f"import time; network or database I/O in top-level code runs on every "
                f"scheduler parse loop -- move it into task scope"
            )
    if failures:
        raise SmokeCheckFailure("\n\n".join(failures))


def _enable_forbid_catchup(config: pytest.Config) -> bool | None:
    """Report whether the catchup check is enabled.

    Parameters:
        config: pytest.Config containing the ``airflow_forbid_catchup`` ini value.

    Returns:
        bool | None containing ``True`` when the policy is active, else ``None``.
    """

    return True if _forbid_catchup(config) else None


def _run_forbid_catchup(context: SmokeContext, _enabled: bool) -> None:
    """Check every scheduled Dag's ``catchup`` flag.

    Unscheduled Dags are skipped: with no timetable producing runs there is nothing
    to backfill, so ``catchup=True`` is inert there rather than a production hazard.

    Parameters:
        context: SmokeContext bundling the session and config this check runs against.
        _enabled: bool, unused; `test_forbid_catchup` takes no payload.

    Raises:
        SmokeCheckFailure: A scheduled Dag enables ``catchup``.
    """

    dag_bag = context.corpus
    failures: list[str] = []
    for dag_id, dag in sorted(dag_bag.dags.items()):
        if not dag.catchup or not dag.can_be_scheduled:
            continue
        failures.append(
            f"Dag `{dag_id}` ('{dag.fileloc}') enables `catchup`; unpausing it "
            f"backfills every missed interval -- set `catchup=False` or disable "
            f"this check with `airflow_forbid_catchup = false`"
        )
    if failures:
        raise SmokeCheckFailure("\n\n".join(failures))


def _always_enabled(config: pytest.Config) -> bool | None:
    """Report an unconditional smoke check as always enabled.

    Parameters:
        config: pytest.Config, unused; satisfies the `SmokeCheck.enable` signature.

    Returns:
        bool | None always containing ``True``.
    """

    del config
    return True


@dataclass
class SmokeContext:
    """Runtime state one smoke check's `run` needs, computed lazily and cached per instance.

    Every property is computed on first access via the same functions the pre-catalog
    ``runtest`` bodies called directly, so a check that never touches e.g.
    `serialized_cache` never builds it -- unchanged from prior behavior. Overwriting a
    property directly (e.g. ``context.corpus = fake_corpus``) is the intended test seam: it
    replaces the cached value without touching `session`/`config`, no monkeypatching required.

    Parameters:
        session: pytest.Session used to reach cross-item process caches.
        config: pytest.Config containing plugin options and ini values.
    """

    session: pytest.Session
    config: pytest.Config

    @cached_property
    def corpus(self) -> DagCorpus:
        """Return the process-cached portable Dag corpus.

        It is unserialized only in a run that skips serialization.

        Returns:
            DagCorpus containing every parsed Dag's portable smoke-check data.
        """

        if self.session.stash.get(SERIALIZATION_SKIPPED_KEY, False):
            return _get_metadata_corpus(self.session, self.config)
        return get_dag_corpus(self.session, self.config)

    @cached_property
    def dag_folder(self) -> Path:
        """Return the configured Dag folder.

        Returns:
            pathlib.Path containing the resolved Dag folder.
        """

        return _dag_folder(self.config)

    @cached_property
    def serialized_cache(self) -> dict[str, SerializedDagEntry]:
        """Return the serialization outcome for every Dag.

        Returns:
            dict[str, SerializedDagEntry] mapping each ``dag_id`` to its outcome.
        """

        return _serialized_dag_cache(self.session, self.config)

    @cached_property
    def disabled(self) -> frozenset[str]:
        """Return the bundled smoke item names dropped from the catalog.

        Returns:
            frozenset[str] containing the disabled item names.
        """

        return _disabled_smoke_items(self.config)


@dataclass(frozen=True)
class SmokeCheck(Generic[T]):
    """One catalog entry: how to gate, mark, and run a single bundled smoke check.

    `enable` folds the check's own ini/CLI reading together with whatever gating condition
    (unconditional, a boolean flag, or a truthy/not-None payload check) used to live in
    `SmokeCollector.collect`'s if-chain -- returning ``None`` means the check is disabled this
    run, any other value is both "enabled" and the payload `run` receives.

    Parameters:
        name: str containing the item's collected node name (e.g. `test_forbid_catchup`).
        enable: Callable[[pytest.Config], T | None] resolving the check's payload, or ``None``
            when disabled.
        marks: frozenset[str] naming extra marks beyond the `smoke`/`timeout` pair every item
            carries (e.g. ``{"db_test"}``).
        run: Callable[[SmokeContext, T], None] executing the check; raises `SmokeCheckFailure`
            on failure.
        reads_serialized: bool declaring that `run` reads the serialized Dags, so the
            shared corpus is serialized whenever this check is selected.
    """

    name: str
    enable: Callable[[pytest.Config], T | None]
    marks: frozenset[str]
    run: Callable[[SmokeContext, T], None]
    reads_serialized: bool = False


class _CatalogItem(pytest.Item):
    """Generic pytest Item running one smoke check or per-file import check."""

    def __init__(
        self,
        *,
        name: str,
        parent: pytest.Collector,
        marks: frozenset[str],
        run: Callable[[SmokeContext, Any], None],
        payload: Any,
        reads_serialized: bool = False,
    ) -> None:
        """Create the item, apply its marks, and store its callable and resolved payload.

        Parameters:
            name: str containing the pytest item name.
            parent: pytest.Collector that collected this item.
            marks: frozenset[str] naming marks beyond the `smoke`/`timeout` pair.
            run: Callable[[SmokeContext, Any], None] executing the check.
            payload: Any containing the value handed to `run`.
            reads_serialized: bool reporting whether `run` reads the serialized Dags.
        """

        super().__init__(name=name, parent=parent)
        self.check_run = run
        self.payload = payload
        self.reads_serialized = reads_serialized
        self.add_marker(pytest.mark.smoke)
        self.add_marker(pytest.mark.timeout(_smoke_item_timeout(self.config)))
        for mark in marks:
            self.add_marker(getattr(pytest.mark, mark))

    def runtest(self) -> None:
        """Run this item's check against a freshly constructed `SmokeContext`.

        Raises:
            SmokeCheckFailure: The check failed.
        """

        self.check_run(SmokeContext(session=self.session, config=self.config), self.payload)

    def repr_failure(
        self,
        excinfo: pytest.ExceptionInfo[BaseException],
        style: object = None,
    ) -> str | TerminalRepr:
        """Format smoke check failures without a pytest-internal traceback.

        Parameters:
            excinfo: pytest.ExceptionInfo[BaseException] describing the failure.
            style: object containing an unused traceback style override.

        Returns:
            str | TerminalRepr containing the failure representation.
        """

        del style
        if isinstance(excinfo.value, SmokeCheckFailure):
            return str(excinfo.value)
        return super().repr_failure(excinfo)

    def reportinfo(self) -> tuple[str, int, str]:
        """Locate this item for terminal and junit reporting.

        Returns:
            tuple[str, int, str] containing path, line, and title.
        """

        return self.nodeid.split("::", 1)[0], 0, self.name


SMOKE_CATALOG: tuple[SmokeCheck[Any], ...] = (
    SmokeCheck(
        name="test_dag_bag_integrity",
        enable=_always_enabled,
        marks=frozenset({"db_test"}),
        run=_run_dag_bag_integrity,
    ),
    SmokeCheck(
        name="test_dag_serialization_roundtrip",
        enable=_always_enabled,
        marks=frozenset(),
        run=_run_dag_serialization_roundtrip,
        reads_serialized=True,
    ),
    SmokeCheck(
        name="test_schedule_sanity",
        enable=_always_enabled,
        marks=frozenset(),
        run=_run_schedule_sanity,
        reads_serialized=True,
    ),
    SmokeCheck(
        name="test_pool_references_exist",
        enable=_pool_seeds,
        marks=frozenset({"db_test"}),
        run=_run_pool_references_exist,
    ),
    SmokeCheck(
        name="test_no_top_level_variable_access",
        enable=_enable_top_level_variable_access,
        marks=frozenset(),
        run=_run_top_level_variable_access,
    ),
    SmokeCheck(
        name="test_no_top_level_io",
        enable=_enable_top_level_io,
        marks=frozenset(),
        run=_run_top_level_io,
    ),
    SmokeCheck(
        name="test_forbid_catchup",
        enable=_enable_forbid_catchup,
        marks=frozenset(),
        run=_run_forbid_catchup,
    ),
)

# Derived from `SMOKE_CATALOG` rather than hand-maintained. `_disabled_smoke_items` validates
# `airflow_smoke_disable` against `_SMOKE_ITEM_NAMES`; `_markexpr_wants_smoke` evaluates a
# mark expression against every concrete mark combination a real item can carry.
_SMOKE_ITEM_NAMES: frozenset[str] = frozenset(check.name for check in SMOKE_CATALOG)

_SMOKE_ITEM_MARK_SETS: frozenset[frozenset[str]] = frozenset(
    frozenset({"smoke", "timeout"} | check.marks) for check in SMOKE_CATALOG
)


class SmokeCollector(pytest.Collector):
    """Collect the bundled smoke catalog directly on the pytest session."""

    def __init__(self, **kwargs: Any) -> None:
        """Validate options before pytest converts collector failures to reports.

        Parameters:
            **kwargs: Any forwarded to the pytest collector.

        Raises:
            pytest.UsageError: A smoke catalog ini value is malformed.
        """

        super().__init__(**kwargs)
        disabled = _disabled_smoke_items(self.config)
        self.enabled_checks = []
        for check in SMOKE_CATALOG:
            payload = check.enable(self.config)
            if check.name not in disabled and payload is not None:
                self.enabled_checks.append((check, payload))
        if self.enabled_checks:
            # Every item's timeout reads the parse timeout; validate it before collection.
            _smoke_item_timeout(self.config)

    def collect(self) -> Iterator[pytest.Item]:
        """Yield one item per enabled `SMOKE_CATALOG` entry.

        Initialization validates every check, including disabled ones, before pytest
        enters the collector lifecycle so invalid configuration stays a usage error.

        Returns:
            Iterator[pytest.Item] containing the collected smoke items.
        """

        for check, payload in self.enabled_checks:
            yield _CatalogItem.from_parent(
                self,
                name=check.name,
                marks=check.marks,
                run=check.run,
                payload=payload,
                reads_serialized=check.reads_serialized,
            )


class _DagFileCollector(pytest.Collector):
    """Collect one Dag-file import check through pytest's normal lifecycle."""

    def __init__(self, *, dag_path: Path, **kwargs: Any) -> None:
        """Store the Dag file for this collector.

        Parameters:
            dag_path: Path containing the Dag file.
            **kwargs: Any forwarded to the pytest collector.
        """

        super().__init__(**kwargs)
        self.dag_path = dag_path

    def collect(self) -> Iterator[pytest.Item]:
        """Yield the Dag-file import check.

        Returns:
            Iterator[pytest.Item] containing the import check.
        """

        yield _CatalogItem.from_parent(
            self,
            name="dag-import",
            marks=frozenset({"db_test"}),
            run=_run_dag_file_import,
            payload=self.dag_path,
        )


def _candidate_dag_files(location: Path) -> list[Path]:
    """List the Python and zip files of a Dag location without importing Airflow.

    A superset of Airflow's own discovery: a file that `.airflowignore` excludes has no
    import error, so its item passes. Files only a custom Dag importer reads are not listed.

    Parameters:
        location: pathlib.Path naming a Dag directory or one Dag file; may be missing.

    Returns:
        list[pathlib.Path] containing the resolved files, sorted and unique.
    """

    if location.is_file():
        return [location.resolve()]
    visited: set[str] = set()
    found: set[Path] = set()
    for root, directories, files in os.walk(location, followlinks=True):
        real_root = os.path.realpath(root)
        if real_root in visited:
            # A symlink loop or a second route to one directory.
            directories.clear()
            continue
        visited.add(real_root)
        # `is_file` drops symlink loops, which `resolve` raises on before Python 3.13.
        found.update(
            path.resolve()
            for name in files
            if (path := Path(root, name)).suffix.lower() in {".py", ".zip"} and path.is_file()
        )
    return sorted(found)


def _dag_file_items(session: pytest.Session, config: pytest.Config) -> Iterator[pytest.Item]:
    """Yield one import item per Dag file, so migration diffs resolve each file.

    The aggregate `test_dag_bag_integrity` outcome stays failed once any file is broken,
    which would hide a second file breaking. Each nodeid is anchored to the Dag file,
    relative to the rootdir, so it matches across virtual environments.

    Parameters:
        session: pytest.Session that owns the synthetic collectors.
        config: pytest.Config containing plugin options and ini values.

    Returns:
        Iterator[pytest.Item] containing one item per discovered Dag file.
    """

    for path in _candidate_dag_files(_dag_folder(config)):
        rootpath = config.rootpath.resolve()
        relative = path.relative_to(rootpath) if path.is_relative_to(rootpath) else path
        collector = _DagFileCollector.from_parent(
            session, name="smoke", nodeid=f"{relative.as_posix()}::smoke", dag_path=path
        )
        yield from session.genitems(collector)


def collect_smoke_items(
    session: pytest.Session, config: pytest.Config, items: list[pytest.Item]
) -> None:
    """Append the bundled smoke catalog to collected items when enabled and in scope.

    Parameters:
        session: pytest.Session that owns the synthetic smoke collector.
        config: pytest.Config containing plugin options and ini values.
        items: list[pytest.Item] mutated to include enabled smoke items.

    Raises:
        pytest.UsageError: The enabled smoke options form an invalid combination.
    """

    if not _smoke_enabled(config):
        return
    disabled = _disabled_smoke_items(config)
    if not _smoke_in_scope(config):
        LOGGER.info(f"Skipping smoke catalog: positional selection {config.args} excludes it")
        return
    source = Path(__file__).resolve()
    # Keep the session's collection path so consumer conftest hooks still apply.
    collector = SmokeCollector.from_parent(
        session, name="smoke", nodeid=f"{source.as_posix()}::smoke"
    )
    items.extend(session.genitems(collector))
    if _is_recording_active(config) and "test_dag_bag_integrity" not in disabled:
        items.extend(_dag_file_items(session, config))


__all__ = (
    "SMOKE_CATALOG",
    "SMOKE_CATALOG_FALLBACK_XDIST_GROUP",
    "PoolSeed",
    "SerializedDagEntry",
    "SlowDagParseWarning",
    "SmokeCheck",
    "SmokeCheckFailure",
    "SmokeCollector",
    "SmokeColocationWarning",
    "SmokeContext",
    "collect_smoke_items",
    "register_options",
    "reject_removed_options",
)
