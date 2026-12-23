"""Test package metadata and the public surface."""

from __future__ import annotations

import ast
import importlib
import subprocess
import sys
from importlib.metadata import entry_points, version
from pathlib import Path

import pytest

import pytest_airflow_in_a_box
from pytest_airflow_in_a_box import (
    __version__,
    _compat,
    artifact,
    baseline,
    collection,
    components,
    config,
    db,
    defaults,
    fixtures,
    ini_config,
    logging,
    markers,
    matchers,
    parse_secrets,
    plugin,
    record,
    reporting,
    results,
    taskinstance,
    types,
)


@pytest.mark.parametrize(
    ("member", "expected"),
    [
        (db.TableGroup.ASSETS, "TableGroup.ASSETS"),
        (components.ComponentKind.TIMETABLE, "ComponentKind.TIMETABLE"),
        (components.CertificationTier.CERTIFIED, "CertificationTier.CERTIFIED"),
        (artifact.Outcome.PASSED, "Outcome.PASSED"),
        (parse_secrets.ParseSecretsPolicy.OFF, "ParseSecretsPolicy.OFF"),
    ],
)
def test_public_string_enums_preserve_string_representation(member: object, expected: str) -> None:
    """Preserve the original Enum string representation for public string enums.

    Parameters:
        member: object containing the enum member to format.
        expected: str containing its original string representation.
    """

    assert str(member) == expected
    assert f"{member:>32}" == f"{expected:>32}"


def test_version_matches_distribution_metadata() -> None:
    """Keep the package and distribution versions synchronized."""
    assert __version__ == version("pytest-airflow-in-a-box")


def test_no_fixture_name_shadows_a_package_module() -> None:
    """Keep fixture names disjoint from module names `plugin.py` imports.

    `plugin.py` imports both package modules and fixture functions into one namespace, and
    pytest discovers fixtures as attributes of that namespace. A fixture named after an
    imported module silently replaces the module and breaks every `module.function()` call
    site with no import error to point at it. The `airflow_home` fixture exists by design;
    the module of that name is private (`_airflow_home`) exactly so the two cannot collide,
    and underscore stems are excluded below because private modules are never fixture names.

    Raises:
        AssertionError: A fixture name collides with a `pytest_airflow_in_a_box` submodule.
    """

    modules = {
        path.stem
        for path in Path(pytest_airflow_in_a_box.__file__).parent.glob("*.py")
        if not path.stem.startswith("_")
    }

    assert modules.isdisjoint(fixtures.__all__)


def test_public_surface_is_explicit() -> None:
    """Expose only the intentionally supported package symbols."""
    assert pytest_airflow_in_a_box.__all__ == ("__version__",)
    assert collection.__all__ == (
        "DagCasesDeclarationError",
        "DagFile",
        "DagFileImportError",
        "DagImportItem",
        "DagParamsCaseItem",
        "collect_dag_file",
        "collection_folder",
        "format_import_errors",
        "prune_duplicate_items",
        "read_declared_cases",
    )
    assert components.__all__ == (
        "CertificationTier",
        "ComponentContractError",
        "ComponentKind",
        "ComponentProblem",
        "ComponentReport",
        "ComponentSandboxError",
        "check_component",
    )
    assert config.__all__ == (
        "ENV_VAR_PREFIX",
        "airflow_config",
        "env_var_name",
    )
    assert db.__all__ == ("DatabaseCleanupError", "TableGroup", "clear_db")
    assert defaults.__all__ == (
        "DEFAULT_FILTERWARNINGS",
        "DEFAULT_FILTERWARNINGS_KEY",
        "FILTERWARNINGS",
        "INI_DEFAULTS",
        "OPTION_DEFAULTS",
        "OptionDefault",
        "ParsedFilter",
        "apply_bootstrap_warning_filters",
        "apply_default_filterwarnings",
        "apply_filterwarnings",
        "apply_option_defaults",
        "register_default_filterwarnings_option",
        "register_ini_defaults",
    )
    assert fixtures.__all__ == (
        "airflow_components",
        "airflow_configure",
        "airflow_connections",
        "airflow_dags_folder",
        "airflow_home",
        "airflow_parse_secrets",
        "airflow_variables",
        "api_base_url",
        "api_client",
        "api_server_url",
        "cap_structlog",
        "create_task_instance",
        "dag_bag",
        "dag_corpus",
        "dag_maker",
        "render_task",
        "run_dag",
        "run_task",
        "session",
        "task_context",
    )
    assert logging.__all__ == ("StructlogCapture", "ensure_handlers")
    assert markers.__all__ == (
        "MarkedNode",
        "apply_environment_gate",
        "apply_family_gate",
        "environment_sentinels",
        "read_bool_marker",
        "register_markers",
        "would_family_gate",
    )
    assert artifact.__all__ == (
        "ARTIFACT_SCHEMA_VERSION",
        "UNKNOWN",
        "Artifact",
        "Outcome",
        "OutcomeEntry",
        "load_artifact",
        "write_artifact",
    )
    assert record.__all__ == (
        "GATED_PROPERTY_NAME",
        "build_artifact",
        "build_live_artifact",
        "configure",
        "handle_logreport",
        "live_outcomes",
        "register_options",
        "stash_gated_property",
        "unconfigure",
        "write_recorded_artifact",
    )
    assert baseline.__all__ == (
        "SELECTORS",
        "CategoryBuckets",
        "apply_selection_and_xfail",
        "compute_categories",
        "register_options",
        "render_terminal_summary",
    )
    assert plugin.__all__ == (
        "airflow_components",
        "airflow_configure",
        "airflow_connections",
        "airflow_dags_folder",
        "airflow_home",
        "airflow_parse_secrets",
        "airflow_variables",
        "api_base_url",
        "api_client",
        "api_server_url",
        "cap_structlog",
        "create_task_instance",
        "dag_bag",
        "dag_corpus",
        "dag_maker",
        "get_bootstrap_state",
        "render_task",
        "run_dag",
        "run_task",
        "session",
        "task_context",
    )
    assert reporting.__all__ == (
        "configure_report_dir",
        "configure_reporting",
        "worker_coverage_file",
        "worker_suffixed_path",
    )
    assert taskinstance.__all__ == (
        "DEFAULT_EXECUTOR_TIMEOUT",
        "DEFAULT_TRIGGER_TIMEOUT",
        "DagRunDriveError",
        "ExecutorRunError",
        "TaskResolutionError",
        "TriggerExecutionError",
        "execute_dag_run",
        "execute_dag_run_via_executor",
        "ordered_task_instances",
        "run_task_instance",
        "run_trigger",
    )
    assert results.__all__ == (
        "DagRunResult",
        "TaskResult",
        "assertrepr_compare",
        "task_key",
    )
    assert matchers.__all__ == (
        "ANY",
        "RenderedFields",
        "TaskOutcome",
        "deferred",
        "failed",
        "not_run",
        "rendered",
        "skipped",
        "succeeded",
        "upstream_failed",
    )
    assert ini_config.__all__ == (
        "INI_OPTION_NAME",
        "INI_OVERRIDES_KEY",
        "apply_ini_overrides",
        "owned_env_names",
        "parse_ini_overrides",
        "validate_smoke_conflict",
    )
    assert types.__all__ == (
        "UNSET",
        "AirflowConfigure",
        "AirflowConnections",
        "AirflowVariables",
        "ComponentRegistry",
        "CorpusDag",
        "CorpusDagFileStat",
        "CorpusTask",
        "CreateTaskInstance",
        "DagCorpus",
        "DagMaker",
        "DagModelRow",
        "RenderTask",
        "RunDag",
        "RunTask",
        "SchedulerTimetable",
        "SerializedDag",
        "StructlogCapture",
        "TaskContext",
        "TaskContextHandle",
        "TaskRunResult",
        "UnsetType",
    )
    assert _compat.__all__ == (
        "AirflowCapabilities",
        "AirflowCompatibilityError",
        "DagBagConstructionError",
        "DagBagLocation",
        "DagBagShardStat",
        "DatabaseCleanupError",
        "DatabaseInitializationError",
        "FakeSupervisorComms",
        "InProcessRunResult",
        "InProcessTaskContext",
        "ParamsCaseError",
        "ParseTimeComms",
        "SeedCleanupError",
        "SeedPersistenceError",
        "SeedRecord",
        "TaskInstanceRunner",
        "build_dag_bag",
        "build_partial_dag_bag",
        "cleanup_seeds",
        "clear_tables",
        "ensure_database",
        "implied_groups",
        "initialize_database",
        "list_dag_file_paths",
        "open_seed_session",
        "parse_time_supervision",
        "render_task_in_process",
        "resolve_capabilities",
        "run_task_in_process",
        "seed_connections",
        "seed_variables",
        "task_context_in_process",
        "validate_connections",
        "validate_dag_params",
        "validate_variables",
    )


def test_pytest_entry_point_loads_plugin() -> None:
    """Publish one loadable pytest entry point."""
    matching = entry_points(group="pytest11", name="pytest_airflow_in_a_box")
    entry_point = next(iter(matching))

    assert len(matching) == 1
    assert entry_point.value == "pytest_airflow_in_a_box.plugin"
    assert entry_point.load().__name__ == "pytest_airflow_in_a_box.plugin"


def test_plugin_import_does_not_import_airflow() -> None:
    """Keep the registered plugin safe to load before Airflow configuration."""
    script = (
        "import sys; import pytest_airflow_in_a_box.plugin; "
        "raise SystemExit('airflow' in sys.modules)"
    )

    subprocess.check_output([sys.executable, "-c", script], text=True)


def test_taskinstance_helpers_do_not_import_airflow() -> None:
    """Keep the public compatibility helpers safe before Airflow bootstrap."""

    script = (
        "import sys; import pytest_airflow_in_a_box.taskinstance; "
        "raise SystemExit('airflow' in sys.modules)"
    )

    subprocess.check_output([sys.executable, "-c", script], text=True)


def test_config_helpers_do_not_import_airflow() -> None:
    """Keep the configuration override helpers safe before Airflow bootstrap."""

    script = (
        "import sys; import pytest_airflow_in_a_box.config; "
        "raise SystemExit('airflow' in sys.modules)"
    )

    subprocess.check_output([sys.executable, "-c", script], text=True)


def test_component_helpers_do_not_import_airflow() -> None:
    """Keep the component conformance checks safe before Airflow bootstrap."""

    script = (
        "import sys; import pytest_airflow_in_a_box.components; "
        "raise SystemExit('airflow' in sys.modules)"
    )

    subprocess.check_output([sys.executable, "-c", script], text=True)


def test_alias_resolves_public_submodules_lazily() -> None:
    """Resolve `painbox.<module>` on demand without breaking the inert bare import.

    The bare `import pytest_airflow_in_a_box` must stay Airflow-free, and the first
    attribute access must import the submodule via the PEP 562 `__getattr__` -- the
    subprocess keeps both checks unpolluted by this test module's own imports.
    """
    script = (
        "import sys; import pytest_airflow_in_a_box as painbox; "
        "assert 'pytest_airflow_in_a_box.matchers' not in sys.modules; "
        "assert 'airflow' not in sys.modules; "
        "assert painbox.matchers.succeeded(21) is not None; "
        "assert painbox.matchers is sys.modules['pytest_airflow_in_a_box.matchers']"
    )

    subprocess.check_output([sys.executable, "-c", script], text=True)


def test_alias_rejects_underscore_prefixed_names() -> None:
    """Refuse attribute access to private modules and protocol probes.

    Called directly because the module-level `from pytest_airflow_in_a_box import _compat`
    above already bound the attribute, so plain `getattr` would never reach `__getattr__`.
    """
    with pytest.raises(AttributeError, match="has no attribute '_compat'"):
        pytest_airflow_in_a_box.__getattr__("_compat")


def test_alias_rejects_nonexistent_names() -> None:
    """Refuse attribute access to names that resolve to no submodule."""
    with pytest.raises(AttributeError, match="has no attribute 'nonexistent'"):
        _ = pytest_airflow_in_a_box.nonexistent


@pytest.mark.parametrize("package_name", ["pytest_airflow_in_a_box", "painbox"])
def test_type_checking_reexports_match_public_modules(package_name: str) -> None:
    """Keep each package's `TYPE_CHECKING` re-export block synchronized with the source tree.

    The block gives `painbox.<module>` attribute access real static types; a public module
    missing from it silently degrades to `Any` in consumer annotations, so the name set
    must equal the globbed public modules and subpackages, and every name must resolve
    at runtime through `__getattr__`.

    Parameters:
        package_name: str import name of the package under test (canonical or mirror).
    """
    package = importlib.import_module(package_name)
    assert package.__file__ is not None
    package_root = Path(package.__file__).parent
    tree = ast.parse(package_root.joinpath("__init__.py").read_text(encoding="utf-8"))
    guarded = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Name)
        and node.test.id == "TYPE_CHECKING"
    ]
    assert len(guarded) == 1
    declared = {
        alias.name
        for statement in guarded[0].body
        if isinstance(statement, ast.ImportFrom)
        for alias in statement.names
    }

    public = {
        path.stem if path.suffix == ".py" else path.name
        for path in package_root.iterdir()
        if not path.name.startswith("_")
        and (path.suffix == ".py" or path.joinpath("__init__.py").is_file())
    }

    assert declared == public
    for name in sorted(declared):
        assert getattr(package, name) is not None


def test_pytest_auto_loads_entry_point(pytester: pytest.Pytester) -> None:
    """Load the installed plugin without consumer conftest configuration."""
    pytester.makepyfile(
        """
        def test_plugin_is_registered(pytestconfig):
            assert pytestconfig.pluginmanager.hasplugin("pytest_airflow_in_a_box")
        """
    )

    result = pytester.runpytest_subprocess("-q")

    result.assert_outcomes(passed=1)
