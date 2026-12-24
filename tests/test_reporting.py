"""Test report artifact destination derivation and per-worker scoping."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from pytest_airflow_in_a_box import reporting


def _config(
    *,
    workerinput: dict[str, object] | None = None,
    log_file: str | None = None,
    log_file_ini: object = None,
    xmlpath: str | None = None,
    has_cov_plugin: bool = False,
    registered: frozenset[str] = frozenset({"log_file", "xmlpath"}),
) -> Any:
    """Create a minimal configuration double for reporting tests.

    Parameters:
        workerinput: dict[str, object] | None marking the double as an xdist worker.
        log_file: str | None containing the parsed ``--log-file`` option value.
        log_file_ini: object containing the ``log_file`` ini value.
        xmlpath: str | None containing the parsed ``--junit-xml`` option value.
        has_cov_plugin: bool registering a fake pytest-cov plugin.
        registered: frozenset[str] naming the pytest settings whose owning builtin
            plugin is loaded; anything absent is omitted from both the option
            namespace and the ini mapping, as ``pytest -p no:logging`` leaves it.

    Returns:
        types.SimpleNamespace shaped like the configuration surface under test.
    """

    ini_values: dict[str, object] = {}
    options: dict[str, object] = {}
    if "log_file" in registered:
        options["log_file"] = log_file
        ini_values["log_file"] = log_file_ini
    if "xmlpath" in registered:
        options["xmlpath"] = xmlpath
    plugins = {reporting.PYTEST_COV_PLUGIN_NAME} if has_cov_plugin else set()
    config = SimpleNamespace(
        option=SimpleNamespace(**options),
        getini=lambda name: ini_values[name],
        pluginmanager=SimpleNamespace(hasplugin=lambda name: name in plugins),
    )
    if workerinput is not None:
        config.workerinput = workerinput
    return config


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        (Path("pytest.log"), Path("pytest.gw0.log")),
        (Path("logfile"), Path("logfile.gw0")),
        (Path("run.report.log"), Path("run.report.gw0.log")),
        (Path("logs/pytest.log"), Path("logs/pytest.gw0.log")),
    ],
)
def test_worker_suffixed_path_inserts_identity(path: Path, expected: Path) -> None:
    """Insert the worker identity before the final suffix only."""

    assert reporting.worker_suffixed_path(path, "gw0") == expected


def test_worker_suffixed_path_rejects_empty_worker() -> None:
    """Reject an empty worker identity before building a path."""

    with pytest.raises(ValueError, match="non-empty xdist worker identity"):
        reporting.worker_suffixed_path(Path("pytest.log"), "")


def test_worker_coverage_file_uses_parallel_naming() -> None:
    """Append the worker identity using coverage's parallel data naming."""

    assert reporting.worker_coverage_file(".coverage", "gw1") == ".coverage.gw1"


@pytest.mark.parametrize(
    ("value", "worker", "match"),
    [
        ("", "gw0", "non-empty coverage data file"),
        (".coverage", "", "non-empty xdist worker identity"),
    ],
)
def test_worker_coverage_file_rejects_empty_arguments(
    value: str,
    worker: str,
    match: str,
) -> None:
    """Reject empty data-file and worker arguments."""

    with pytest.raises(ValueError, match=match):
        reporting.worker_coverage_file(value, worker)


def test_configure_reporting_ignores_controller_configuration() -> None:
    """Leave controller and serial-run configuration untouched."""

    config = _config(log_file="pytest.log")

    reporting.configure_reporting(config)

    assert config.option.log_file == "pytest.log"


def test_configure_reporting_scopes_log_file_for_isolated_children(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rewrite the log-file destination inside an `airflow_isolated` child.

    Parameters:
        monkeypatch: pytest.MonkeyPatch installing the isolated-worker identity.
    """

    monkeypatch.setenv(reporting.ISOLATED_WORKER_ENVIRONMENT_VARIABLE, "iso-1234abcd")
    config = _config(log_file="pytest.log")

    reporting.configure_reporting(config)

    assert config.option.log_file == "pytest.iso-1234abcd.log"


def test_configure_reporting_scopes_junit_xml_for_isolated_children(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rewrite the JUnit XML destination inside an `airflow_isolated` child.

    Regression test: pytest's junitxml plugin skips writing on xdist workers but not
    in an isolated child, which would overwrite the parent's `pytest.xml` with just
    its own batch.

    Parameters:
        monkeypatch: pytest.MonkeyPatch installing the isolated-worker identity.
    """

    monkeypatch.setenv(reporting.ISOLATED_WORKER_ENVIRONMENT_VARIABLE, "iso-1234abcd")
    config = _config(xmlpath="reports/pytest.xml")

    reporting.configure_reporting(config)

    assert config.option.xmlpath == str(Path("reports/pytest.iso-1234abcd.xml"))


def test_configure_reporting_scopes_option_log_file() -> None:
    """Rewrite the parsed ``--log-file`` option on an xdist worker."""

    config = _config(workerinput={"workerid": "gw2"}, log_file="pytest.log")

    reporting.configure_reporting(config)

    assert config.option.log_file == "pytest.gw2.log"


def test_configure_reporting_promotes_ini_log_file() -> None:
    """Rewrite an ini-only ``log_file`` value into the worker's option."""

    config = _config(workerinput={"workerid": "gw0"}, log_file_ini="logs/run.log")

    reporting.configure_reporting(config)

    assert config.option.log_file == str(Path("logs/run.gw0.log"))


def test_configure_reporting_without_log_file_changes_nothing() -> None:
    """Leave the log-file option unset when neither source configures one."""

    config = _config(workerinput={"workerid": "gw0"})

    reporting.configure_reporting(config)

    assert config.option.log_file is None


def test_configure_reporting_skips_an_unregistered_log_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scope nothing for ``log_file`` on a worker whose logging plugin is disabled.

    ``pytest -p no:logging`` leaves neither the option attribute nor the ini key, so
    reading either raises instead of answering. Only workers reach the lookup, which
    is why the serial run stayed green while every worker died. Coverage scoping is
    asserted alongside to prove the guard skips one setting, not the whole function.

    References:
        https://github.com/nredd/pytest-airflow-in-a-box/issues/151
    """

    monkeypatch.setenv(reporting.COVERAGE_FILE_ENVIRONMENT_VARIABLE, ".coverage")
    config = _config(workerinput={"workerid": "gw0"}, registered=frozenset())

    reporting.configure_reporting(config)

    assert not hasattr(config.option, "log_file")
    assert reporting.os.environ[reporting.COVERAGE_FILE_ENVIRONMENT_VARIABLE] == ".coverage.gw0"


@pytest.mark.parametrize("workerid", [7, ""])
def test_configure_reporting_rejects_malformed_worker_identity(workerid: object) -> None:
    """Reject a missing or non-string xdist worker identity."""

    config = _config(workerinput={"workerid": workerid}, log_file="pytest.log")

    with pytest.raises(pytest.UsageError, match="`workerid` must be a non-empty string"):
        reporting.configure_reporting(config)


def test_configure_reporting_scopes_external_coverage_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rewrite an externally orchestrated coverage data file per worker."""

    monkeypatch.setenv(reporting.COVERAGE_FILE_ENVIRONMENT_VARIABLE, ".coverage")
    config = _config(workerinput={"workerid": "gw3"})

    reporting.configure_reporting(config)

    assert reporting.os.environ[reporting.COVERAGE_FILE_ENVIRONMENT_VARIABLE] == ".coverage.gw3"


def test_configure_reporting_defers_to_pytest_cov(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave the coverage data file alone when pytest-cov manages coverage."""

    monkeypatch.setenv(reporting.COVERAGE_FILE_ENVIRONMENT_VARIABLE, ".coverage")
    config = _config(workerinput={"workerid": "gw3"}, has_cov_plugin=True)

    reporting.configure_reporting(config)

    assert reporting.os.environ[reporting.COVERAGE_FILE_ENVIRONMENT_VARIABLE] == ".coverage"


def test_configure_reporting_without_coverage_file_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Skip coverage scoping when ``COVERAGE_FILE`` is unset."""

    monkeypatch.delenv(reporting.COVERAGE_FILE_ENVIRONMENT_VARIABLE, raising=False)
    config = _config(workerinput={"workerid": "gw3"})

    reporting.configure_reporting(config)

    assert reporting.COVERAGE_FILE_ENVIRONMENT_VARIABLE not in reporting.os.environ


@pytest.mark.parametrize(
    "disabled",
    [
        pytest.param(("logging",), id="no-logging"),
        pytest.param(("junitxml",), id="no-junitxml"),
        pytest.param(("logging", "junitxml"), id="no-logging-no-junitxml"),
    ],
)
def test_xdist_workers_survive_disabled_builtin_plugins(
    pytester: pytest.Pytester,
    disabled: tuple[str, ...],
) -> None:
    """Run every worker cleanly when a builtin reporting plugin is disabled.

    Worker scoping is the only caller that reads ``log_file`` unconditionally, so a
    disabled ``logging`` plugin used to abort each worker with an ``AttributeError``
    and leave xdist's controller raising ``KeyError`` over a node that never came up.

    Parameters:
        pytester: pytest.Pytester driving a real subprocess run.
        disabled: tuple[str, ...] naming the builtin plugins to disable.

    References:
        https://github.com/nredd/pytest-airflow-in-a-box/issues/151
    """

    pytester.makepyfile(
        test_disabled_builtins="""
        def test_one():
            assert True

        def test_two():
            assert True
        """
    )
    disable_args = [argument for name in disabled for argument in ("-p", f"no:{name}")]

    result = pytester.runpytest_subprocess(*disable_args, "-n", "2", "-q")

    result.assert_outcomes(passed=2)
    result.stdout.no_fnmatch_line("*INTERNALERROR*")


def test_xdist_workers_write_separate_log_files(pytester: pytest.Pytester) -> None:
    """Write one suffixed log file per worker in a real xdist run."""

    pytester.makepyfile(
        test_split_logs="""
        import logging

        def test_one():
            logging.getLogger("consumer").warning("from a worker")

        def test_two():
            logging.getLogger("consumer").warning("from a worker")
        """
    )

    result = pytester.runpytest_subprocess(
        "-n",
        "2",
        "--log-file=worker.log",
        "--log-file-level=WARNING",
        "-q",
    )

    result.assert_outcomes(passed=2)
    assert (pytester.path / "worker.log").is_file()
    assert (pytester.path / "worker.gw0.log").is_file()
    assert (pytester.path / "worker.gw1.log").is_file()


@pytest.mark.parametrize(
    "disabled",
    [
        pytest.param(("logging",), id="no-logging"),
        pytest.param(("junitxml",), id="no-junitxml"),
        pytest.param(("logging", "junitxml"), id="no-logging-no-junitxml"),
    ],
)
@pytest.mark.parametrize("source", ["command-line", "addopts"])
def test_action_report_flags_survive_disabled_builtin_plugins(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
    disabled: tuple[str, ...],
    source: str,
) -> None:
    """Accept the action's report flags and write only what the loaded builtins own.

    Parameters:
        pytester: pytest.Pytester driving a real subprocess run.
        monkeypatch: pytest.MonkeyPatch setting `PYTEST_ADDOPTS` as the action does.
        disabled: tuple[str, ...] naming the builtin plugins to disable.
        source: str selecting where the `-p no:` flags are supplied.
    """

    reports = pytester.path / "reports"
    reports.mkdir()
    monkeypatch.setenv(
        "PYTEST_ADDOPTS",
        f"--junit-xml={reports / 'pytest.xml'} --log-file={reports / 'pytest.log'} "
        "--log-file-level=DEBUG",
    )
    pytester.makepyfile("def test_one():\n    pass\n")
    blocks = [argument for name in disabled for argument in ("-p", f"no:{name}")]
    if source == "addopts":
        pytester.makeini(f"[pytest]\naddopts = {' '.join(blocks)}\n")
        blocks = []

    result = pytester.runpytest_subprocess(*blocks)

    result.assert_outcomes(passed=1)
    owners = {"junitxml": "pytest.xml", "logging": "pytest.log"}
    assert sorted(path.name for path in reports.iterdir()) == sorted(
        file for owner, file in owners.items() if owner not in disabled
    )


def test_registration_does_not_parse_other_plugins_required_flags(
    pytester: pytest.Pytester,
) -> None:
    """Leave another plugin's required flag to the real command-line parse.

    Parameters:
        pytester: pytest.Pytester driving a real subprocess run.
    """

    pytester.syspathinsert()
    pytester.makepyfile(
        required_flag_plugin="""
        def pytest_addoption(parser):
            parser.addoption("--needed", required=True)
        """
    )
    pytester.makepyfile(test_one="def test_one():\n    pass\n")

    result = pytester.runpytest_subprocess("-p", "required_flag_plugin", "--needed=yes")

    result.assert_outcomes(passed=1)
