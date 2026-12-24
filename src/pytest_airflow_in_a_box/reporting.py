"""Report artifact destinations: per-worker scoping.

``configure_reporting`` scopes shared destinations per xdist worker.
pytest's own ``junitxml`` plugin already skips XML writing on xdist workers, so
JUnit output needs no handling there. The stdlib-logging plugin has no such
guard: every worker opens the configured ``--log-file`` destination and the
writers race. Externally orchestrated coverage through ``COVERAGE_FILE`` has
the same collision. Both destinations are rewritten to per-worker names on
workers only; controller and serial runs are untouched.

References:
    https://docs.pytest.org/en/stable/how-to/logging.html
    https://docs.pytest.org/en/stable/how-to/output.html#creating-junitxml-format-files
    https://pytest-xdist.readthedocs.io/en/stable/how-to.html
    https://coverage.readthedocs.io/en/latest/cmd.html#data-file
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import pytest

from pytest_airflow_in_a_box.bootstrap import (
    ISOLATED_WORKER_ENVIRONMENT_VARIABLE,
    XdistWorkerConfig,
)

LOGGER = logging.getLogger(__name__)

COVERAGE_FILE_ENVIRONMENT_VARIABLE = "COVERAGE_FILE"
PYTEST_COV_PLUGIN_NAME = "_cov"
WORKER_ID_KEY = "workerid"


def register_disabled_builtin_options(parser: pytest.Parser) -> None:
    """Register inert report flags for builtin plugins disabled on the command line.

    `-p no:junitxml` or `-p no:logging` on the command line leaves their flags
    unregistered, so the `--junit-xml`/`--log-file` flags the composite action puts in
    `PYTEST_ADDOPTS` would be a usage error. A `-p no:` from ini or `PYTEST_ADDOPTS`
    keeps the builtin's own registration, which is left alone. The stand-ins use their
    own destinations, so ``log_file``/``xmlpath`` still mean "the builtin is loaded".

    Parameters:
        parser: pytest.Parser receiving the stand-in options.
    """

    registered = vars(parser.parse_known_args([]))
    group = parser.getgroup("airflow-in-a-box")
    if "xmlpath" not in registered:
        group.addoption(
            "--junit-xml", dest="airflow_ignored_xmlpath", help="Ignored: `junitxml` is disabled."
        )
    if "log_file" not in registered:
        group.addoption(
            "--log-file", dest="airflow_ignored_log_file", help="Ignored: `logging` is disabled."
        )
        group.addoption(
            "--log-file-level",
            dest="airflow_ignored_log_file_level",
            help="Ignored: `logging` is disabled.",
        )


def worker_suffixed_path(path: Path, worker: str) -> Path:
    """Insert one worker identity before the final path suffix.

    Parameters:
        path: pathlib.Path containing the shared artifact destination.
        worker: str containing the xdist worker identity.

    Returns:
        pathlib.Path containing the worker-scoped destination.

    Raises:
        ValueError: The worker identity is empty.
    """

    if not worker:
        raise ValueError("`worker` must be a non-empty xdist worker identity")
    if path.suffix:
        return path.with_name(f"{path.stem}.{worker}{path.suffix}")
    return path.with_name(f"{path.name}.{worker}")


def worker_coverage_file(value: str, worker: str) -> str:
    """Append one worker identity using coverage's parallel data-file naming.

    Parameters:
        value: str containing the configured coverage data file.
        worker: str containing the xdist worker identity.

    Returns:
        str containing the worker-scoped coverage data file.

    Raises:
        ValueError: The data file or the worker identity is empty.
    """

    if not value:
        raise ValueError("`value` must be a non-empty coverage data file")
    if not worker:
        raise ValueError("`worker` must be a non-empty xdist worker identity")
    return f"{value}.{worker}"


def _worker_identity(config: pytest.Config) -> str | None:
    """Read the validated worker identity from one configuration.

    An `airflow_isolated` child process is not an xdist worker but shares the same
    artifact-collision exposure -- its `log_file` and `COVERAGE_FILE` destinations come
    from the same inherited configuration the parent writes to -- so its environment
    identity scopes those destinations exactly like an xdist worker identity does.

    Parameters:
        config: pytest.Config possibly extended with xdist worker input.

    Returns:
        str | None containing the worker identity on xdist workers and isolated
        children.

    Raises:
        pytest.UsageError: The xdist worker identity is missing or malformed.
    """

    if not isinstance(config, XdistWorkerConfig):
        return os.environ.get(ISOLATED_WORKER_ENVIRONMENT_VARIABLE) or None
    worker = config.workerinput.get(WORKER_ID_KEY)
    if not isinstance(worker, str) or not worker:
        raise pytest.UsageError(
            f"xdist workerinput field `{WORKER_ID_KEY}` must be a non-empty string"
        )
    return worker


def _configured_value(config: pytest.Config, name: str) -> str | None:
    """Resolve one setting whose option destination and ini key share a name.

    pytest's ``log_file`` is registered as a command-line option and an ini key under
    the same name, with the parsed option winning over the ini value and either
    possibly absent.

    Callers must establish that the pair is registered at all: ``pytest
    -p no:logging`` leaves neither the option attribute nor the ini key, and
    ``getini`` raises rather than answering for an unknown key.

    Parameters:
        config: pytest.Config containing parsed options and ini values.
        name: str naming the option destination and the matching ini key.

    Returns:
        str | None containing the configured value, or ``None`` when unset.
    """

    option_value: object = getattr(config.option, name)
    if isinstance(option_value, str) and option_value:
        return option_value
    ini_value: object = config.getini(name)
    if isinstance(ini_value, str) and ini_value:
        return ini_value
    return None


def configure_reporting(config: pytest.Config) -> None:
    """Scope shared report artifacts to one xdist worker or isolated child.

    Must run before pytest's logging plugin instantiates its file handler,
    which reads the ``log_file`` option exactly once during configuration.

    ``log_file`` is only scoped when the plugin owning it is loaded: ``pytest
    -p no:logging`` registers neither the option nor the ini key, and there is no
    destination to scope. Only xdist workers reach the lookup at all, which is why
    a disabled logging plugin used to fail every worker with an ``AttributeError``
    while the serial run stayed green.

    Parameters:
        config: pytest.Config for the active test process.

    Raises:
        pytest.UsageError: xdist worker input is malformed.

    References:
        https://github.com/nredd/pytest-airflow-in-a-box/issues/151
    """

    worker = _worker_identity(config)
    if worker is None:
        return
    log_file = (
        _configured_value(config, "log_file") if hasattr(config.option, "log_file") else None
    )
    if log_file is not None:
        scoped_log = str(worker_suffixed_path(Path(log_file), worker))
        config.option.log_file = scoped_log
        LOGGER.debug(f"Scoped pytest log file to worker `{worker}`: '{scoped_log}'")
    coverage_file = os.environ.get(COVERAGE_FILE_ENVIRONMENT_VARIABLE)
    if coverage_file and not config.pluginmanager.hasplugin(PYTEST_COV_PLUGIN_NAME):
        scoped_coverage = worker_coverage_file(coverage_file, worker)
        os.environ[COVERAGE_FILE_ENVIRONMENT_VARIABLE] = scoped_coverage
        LOGGER.debug(f"Scoped coverage data file to worker `{worker}`: '{scoped_coverage}'")
    # Only an isolated child scopes the JUnit destination: pytest's own junitxml
    # plugin already skips XML writing on xdist workers, but the child is not an
    # xdist worker, so without scoping it would overwrite the parent's `pytest.xml`
    # with just its own batch.
    if (
        os.environ.get(ISOLATED_WORKER_ENVIRONMENT_VARIABLE)
        and hasattr(config.option, "xmlpath")
        and config.option.xmlpath is not None
    ):
        scoped_xml = str(worker_suffixed_path(Path(config.option.xmlpath), worker))
        config.option.xmlpath = scoped_xml
        LOGGER.debug(f"Scoped JUnit XML file to worker `{worker}`: '{scoped_xml}'")


__all__ = (
    "configure_reporting",
    "register_disabled_builtin_options",
    "worker_coverage_file",
    "worker_suffixed_path",
)
