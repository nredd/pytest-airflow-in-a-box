"""Warning filters for the plugin's own Airflow stack.

The plugin overrides no pytest option or ini default. It only silences warnings
verifiably sourced from the stack it boots: the metadata-database initialization
alembic performs and traced third-party deprecations. Airflow's own deprecation
warnings deliberately stay visible.

The lines live in the ``airflow_default_filterwarnings`` ini option: the bootstrap
runs inside its own reset warnings context that plain ``filterwarnings`` ini lines
cannot reach, so the option's lines are both prepended into the ini list and
replayed inside that context. Prepending keeps user-supplied ``filterwarnings``
lines authoritative. Redefining the option -- even to an empty value -- replaces
the default wholesale, which is the escape hatch for warnings-as-errors suites.

References:
    https://docs.pytest.org/en/stable/reference/reference.html#ini-options-ref
    https://docs.pytest.org/en/stable/how-to/capture-warnings.html
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from warnings import _ActionKind


DEFAULT_FILTERWARNINGS: tuple[str, ...] = (
    # alembic warns with a stacklevel, so the attributed module is a caller frame
    # inside Airflow's migration utilities, never `alembic.config` -- the filter must
    # match on the message prefix alone. Inert on alembic versions predating it.
    "ignore:No path_separator found in configuration:DeprecationWarning",
    "ignore::DeprecationWarning:flask_appbuilder",
    "ignore::DeprecationWarning:flask_sqlalchemy",
    "ignore:.*HTTP_422_UNPROCESSABLE_ENTITY.*:DeprecationWarning:starlette",
)

ParsedFilter = tuple["_ActionKind", str, type[Warning], str, int]

DEFAULT_FILTERWARNINGS_KEY: pytest.StashKey[tuple[ParsedFilter, ...]] = pytest.StashKey()


def apply_filterwarnings(config: pytest.Config, lines: tuple[str, ...]) -> None:
    """Prepend the given warning filters below every user-supplied line.

    pytest applies ``filterwarnings`` ini lines in order and later lines win,
    so prepending keeps user configuration authoritative. Shared by the
    ``airflow_default_filterwarnings`` option and ``migration_strict``.

    Parameters:
        config: pytest.Config containing the ``filterwarnings`` ini value.
        lines: tuple[str, ...] containing the filter lines to prepend, in priority
            order (the first line ends up closest to the user's own lines).

    Raises:
        pytest.UsageError: The ``filterwarnings`` ini value is not a line list.
    """

    ini_lines = config.getini("filterwarnings")
    if not isinstance(ini_lines, list):
        raise pytest.UsageError("Ini option `filterwarnings` must be a list of filter lines")
    for line in reversed(lines):
        if line not in ini_lines:
            ini_lines.insert(0, line)


def register_default_filterwarnings_option(parser: pytest.Parser) -> None:
    """Register the ``airflow_default_filterwarnings`` ini option with its default.

    The default covers warnings verifiably sourced from the plugin's own bootstrap
    stack; a user redefining the option -- even to an empty value -- replaces the
    default wholesale, per linelist ini semantics.

    Parameters:
        parser: pytest.Parser receiving the registration.
    """

    parser.addini(
        "airflow_default_filterwarnings",
        "Warning filters covering the plugin's own bootstrap; redefine (even empty) to replace.",
        type="linelist",
        default=list(DEFAULT_FILTERWARNINGS),
    )


def apply_default_filterwarnings(config: pytest.Config) -> None:
    """Validate, parse, cache, and prepend the bootstrap default warning filters.

    Each line is parsed eagerly with pytest's own ini-line parser so a malformed
    value aborts the session as a usage error instead of exploding mid-bootstrap.
    The parsed filters are cached on the config stash for
    ``apply_bootstrap_warning_filters`` to replay inside the bootstrap's reset
    warnings context, and the raw lines are prepended into the ``filterwarnings``
    ini list so user-supplied lines, applied later, still win.

    Parameters:
        config: pytest.Config containing the ``airflow_default_filterwarnings``
            ini value.

    Raises:
        pytest.UsageError: The ini value is not a line list or a line does not
            parse as a warning filter.
    """

    # Local import: deferred so a future pytest release relocating this private,
    # version-coupled symbol breaks at configure time -- where the guard below
    # renders it as an actionable usage error -- instead of at plugin import.
    try:
        from _pytest.config import parse_warning_filter
    except ImportError as error:
        raise pytest.UsageError(
            f"This pytest release does not expose `_pytest.config.parse_warning_filter`, "
            f"which `airflow_default_filterwarnings` requires: {error}"
        ) from error

    lines = config.getini("airflow_default_filterwarnings")
    if not isinstance(lines, list):
        raise pytest.UsageError(
            "Ini option `airflow_default_filterwarnings` must be a list of filter lines"
        )
    parsed: list[ParsedFilter] = []
    for line in lines:
        try:
            parsed.append(parse_warning_filter(line, escape=False))
        except pytest.UsageError as error:
            raise pytest.UsageError(
                f"Ini option `airflow_default_filterwarnings` contains an invalid "
                f"filter line: {error}"
            ) from error
    config.stash[DEFAULT_FILTERWARNINGS_KEY] = tuple(parsed)
    apply_filterwarnings(config, tuple(lines))


def apply_bootstrap_warning_filters(config: pytest.Config) -> None:
    """Install the cached bootstrap default filters into the active warnings context.

    Called inside the metadata-database bootstrap's ``catch_warnings`` block after
    ``warnings.simplefilter("default")`` wipes the filter list; ``filterwarnings``
    prepends, so these win over the reset default for the block's duration. A
    missing stash entry is a no-op so duck-typed callers stay safe.

    Parameters:
        config: pytest.Config carrying the cached parsed filters on its stash.
    """

    for parsed_filter in config.stash.get(DEFAULT_FILTERWARNINGS_KEY, ()):
        warnings.filterwarnings(*parsed_filter)


__all__ = (
    "DEFAULT_FILTERWARNINGS",
    "DEFAULT_FILTERWARNINGS_KEY",
    "ParsedFilter",
    "apply_bootstrap_warning_filters",
    "apply_default_filterwarnings",
    "apply_filterwarnings",
    "register_default_filterwarnings_option",
)
