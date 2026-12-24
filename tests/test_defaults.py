"""Test the plugin's warning filters and the absence of pytest default overrides."""

from __future__ import annotations

import sys
import warnings
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from pytest_airflow_in_a_box import defaults


def test_filterwarnings_prepend_below_user_lines() -> None:
    """Insert plugin filters before user lines so later user lines win."""

    lines = ["error::DeprecationWarning:flask_appbuilder"]
    config: Any = SimpleNamespace(getini=lambda name: {"filterwarnings": lines}[name])

    defaults.apply_filterwarnings(config, defaults.DEFAULT_FILTERWARNINGS)
    defaults.apply_filterwarnings(config, defaults.DEFAULT_FILTERWARNINGS)

    assert lines == [
        *defaults.DEFAULT_FILTERWARNINGS,
        "error::DeprecationWarning:flask_appbuilder",
    ]


def test_filterwarnings_reject_non_list_ini_value() -> None:
    """Reject a malformed ``filterwarnings`` ini value."""

    config: Any = SimpleNamespace(getini=lambda name: {"filterwarnings": "oops"}[name])

    with pytest.raises(pytest.UsageError, match="`filterwarnings` must be a list"):
        defaults.apply_filterwarnings(config, defaults.DEFAULT_FILTERWARNINGS)


def test_default_filterwarnings_prepend_and_cache() -> None:
    """Cache the parsed bootstrap filters and prepend their lines idempotently."""

    lines = ["error::DeprecationWarning"]
    ini = {
        "filterwarnings": lines,
        "airflow_default_filterwarnings": list(defaults.DEFAULT_FILTERWARNINGS),
    }
    config: Any = SimpleNamespace(getini=lambda name: ini[name], stash=pytest.Stash())

    defaults.apply_default_filterwarnings(config)
    defaults.apply_default_filterwarnings(config)

    assert lines == [*defaults.DEFAULT_FILTERWARNINGS, "error::DeprecationWarning"]
    assert [parsed[1:4] for parsed in config.stash[defaults.DEFAULT_FILTERWARNINGS_KEY]] == [
        ("No path_separator found in configuration", DeprecationWarning, ""),
        ("", DeprecationWarning, "flask_appbuilder"),
        ("", DeprecationWarning, "flask_sqlalchemy"),
        (".*HTTP_422_UNPROCESSABLE_ENTITY.*", DeprecationWarning, "starlette"),
    ]


def test_default_filterwarnings_reject_non_list_ini_value() -> None:
    """Reject a malformed ``airflow_default_filterwarnings`` ini value."""

    ini = {"airflow_default_filterwarnings": "oops"}
    config: Any = SimpleNamespace(getini=lambda name: ini[name], stash=pytest.Stash())

    with pytest.raises(pytest.UsageError, match="`airflow_default_filterwarnings` must be a list"):
        defaults.apply_default_filterwarnings(config)


def test_default_filterwarnings_reject_invalid_filter_line() -> None:
    """Reject a filter line pytest's own parser cannot understand."""

    ini = {"airflow_default_filterwarnings": ["bogus::Nope"]}
    config: Any = SimpleNamespace(getini=lambda name: ini[name], stash=pytest.Stash())

    with pytest.raises(
        pytest.UsageError,
        match="`airflow_default_filterwarnings` contains an invalid filter line",
    ):
        defaults.apply_default_filterwarnings(config)


def test_default_filterwarnings_surface_a_relocated_parser_as_usage_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Render a pytest release without `parse_warning_filter` as a usage error.

    Parameters:
        monkeypatch: pytest.MonkeyPatch replacing the `_pytest.config` module entry.
    """

    ini = {"airflow_default_filterwarnings": list(defaults.DEFAULT_FILTERWARNINGS)}
    config: Any = SimpleNamespace(getini=lambda name: ini[name], stash=pytest.Stash())
    monkeypatch.setitem(sys.modules, "_pytest.config", ModuleType("_pytest.config"))

    with pytest.raises(
        pytest.UsageError, match=r"does not expose `_pytest\.config\.parse_warning_filter`"
    ):
        defaults.apply_default_filterwarnings(config)


def test_default_filterwarnings_option_registered_with_default() -> None:
    """Register the ini option as a linelist carrying the bootstrap default."""

    registered: list[tuple[str, str, str, object]] = []

    def addini(name: str, help_text: str, type: str, default: object) -> None:
        """Record one ini registration.

        Parameters:
            name: str naming the ini option.
            help_text: str describing the ini option.
            type: str naming the declared ini value type.
            default: object containing the registered default.
        """

        registered.append((name, help_text, type, default))

    parser: Any = SimpleNamespace(addini=addini)

    defaults.register_default_filterwarnings_option(parser)

    assert [(name, kind, default) for name, _help, kind, default in registered] == [
        ("airflow_default_filterwarnings", "linelist", list(defaults.DEFAULT_FILTERWARNINGS))
    ]
    assert all(help_text for _name, help_text, _kind, _default in registered)


def test_bootstrap_filters_suppress_inside_default_context() -> None:
    """Silence a cached bootstrap warning inside a reset warnings context."""

    ini = {
        "filterwarnings": [],
        "airflow_default_filterwarnings": list(defaults.DEFAULT_FILTERWARNINGS),
    }
    config: Any = SimpleNamespace(getini=lambda name: ini[name], stash=pytest.Stash())
    defaults.apply_default_filterwarnings(config)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        defaults.apply_bootstrap_warning_filters(config)
        warnings.warn(
            "No path_separator found in configuration; falling back to legacy splitting",
            DeprecationWarning,
            stacklevel=2,
        )

    assert caught == []


def test_bootstrap_filters_noop_without_stash_entry() -> None:
    """Leave the warnings context untouched when no filters were cached."""

    config: Any = SimpleNamespace(stash=pytest.Stash())

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        defaults.apply_bootstrap_warning_filters(config)
        warnings.warn(
            "No path_separator found in configuration; falling back to legacy splitting",
            DeprecationWarning,
            stacklevel=2,
        )

    assert len(caught) == 1


def test_default_filterwarnings_override_replaces_default(pytester: pytest.Pytester) -> None:
    """Replace the bootstrap default wholesale when the user redefines the option.

    Parameters:
        pytester: pytest.Pytester running the nested session.
    """

    pytester.makeini(
        "[pytest]\nairflow_default_filterwarnings =\n    ignore:custom noise:UserWarning\n"
    )
    pytester.makepyfile(
        """
        from pytest_airflow_in_a_box.defaults import DEFAULT_FILTERWARNINGS

        def test_override(request):
            lines = request.config.getini("filterwarnings")
            assert lines[0] == "ignore:custom noise:UserWarning"
            for default_line in DEFAULT_FILTERWARNINGS:
                assert default_line not in lines
        """
    )

    result = pytester.runpytest_subprocess()

    result.assert_outcomes(passed=1)


def test_default_filterwarnings_invalid_line_aborts_the_run(pytester: pytest.Pytester) -> None:
    """Abort the session with a usage error on a malformed filter line."""

    pytester.makeini("[pytest]\nairflow_default_filterwarnings =\n    bogus::Nope\n")
    pytester.makepyfile("def test_never_runs():\n    raise AssertionError\n")

    result = pytester.runpytest_subprocess()

    assert result.ret != 0
    result.stderr.fnmatch_lines(
        ["*Ini option `airflow_default_filterwarnings` contains an invalid filter line*"]
    )


def test_pytest_defaults_are_left_alone(pytester: pytest.Pytester) -> None:
    """Deliver only the warning filters through a real run with no ini file.

    Parameters:
        pytester: pytest.Pytester running the nested session.
    """

    pytester.makepyfile(
        """
        from pytest_airflow_in_a_box.defaults import DEFAULT_FILTERWARNINGS

        def test_defaults(request):
            cfg = request.config
            assert cfg.option.tbstyle == "auto"
            assert cfg.option.reportchars == "fE"
            assert cfg.option.durations is None
            assert cfg.getini("tmp_path_retention_policy") == "all"
            assert tuple(cfg.getini("filterwarnings")) == DEFAULT_FILTERWARNINGS
        """
    )

    result = pytester.runpytest_subprocess()

    result.assert_outcomes(passed=1)
