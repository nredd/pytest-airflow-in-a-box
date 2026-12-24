"""Guard the hand-maintained mirrors of `painbox`'s public surface in Markdown.

`README.md` and `docs/reference/` restate names defined in source: exported fixtures,
registered markers, active CLI flags and INI options, component problem codes, and public
diagnostic classes. These tests fail whenever code and documentation drift apart.

References:
    https://github.com/nredd/pytest-airflow-in-a-box/issues/284
    https://github.com/nredd/pytest-airflow-in-a-box/issues/431
"""

from __future__ import annotations

import argparse
import inspect
import re
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any
from urllib.parse import unquote, urlparse

import pytest
import yaml

import painbox
from painbox import (
    assets,
    bootstrap,
    certification,
    db,
    logging,
    migration_strict,
    plugin,
    smoke,
    taskinstance,
    types,
)
from painbox import components as components_module
from painbox import fixtures as fixtures_module
from painbox._compat import components as compat_components
from painbox.components import ComponentKind
from painbox.fixtures import api as fixtures_api
from painbox.markers import MARKER_DESCRIPTIONS
from painbox.storage import locate as storage_locate

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCS_DIR = REPO_ROOT / "docs"
README = REPO_ROOT / "README.md"
MKDOCS_CONFIG = REPO_ROOT / "mkdocs.yml"
ACTION_METADATA = REPO_ROOT / "action.yml"
DOCS_HOME = DOCS_DIR / "index.md"
FIXTURES_PAGE = DOCS_DIR / "reference" / "fixtures.md"
MARKERS_PAGE = DOCS_DIR / "reference" / "markers.md"
CLI_AND_INI_PAGE = DOCS_DIR / "reference" / "cli-and-ini.md"
PYTHON_API_PAGE = DOCS_DIR / "reference" / "python-api.md"
CI_GUIDE_PAGE = DOCS_DIR / "guide" / "ci.md"

DOCS_BASE_URL = "https://nredd.github.io/pytest-airflow-in-a-box/"
EXCLUDED_DOC_PREFIXES: tuple[str, ...] = ("adr/", "PROVENANCE.md")

HEADING_PATTERN = re.compile(r"^#{1,6} (.+?)\s*#*$")
MARKDOWN_LINK_PATTERN = re.compile(r"\[([^]]+)]\([^)]*\)")
INLINE_MARKUP_PATTERN = re.compile(r"[`*]")
ANCHOR_STRIP_PATTERN = re.compile(r"[^\w\s-]")
ANCHOR_DASH_PATTERN = re.compile(r"[-\s]+")
README_DOCS_URL_PATTERN = re.compile(rf"{re.escape(DOCS_BASE_URL)}[^)\s]*")
README_WHAT_SHIPS_PATTERN = re.compile(
    r"^## What ships\n(.*?)(?=^## |\Z)", re.MULTILINE | re.DOTALL
)
CI_INPUTS_SECTION_PATTERN = re.compile(
    r"^### Inputs\n(.*?)(?=^#{2,3} |\Z)", re.MULTILINE | re.DOTALL
)
CI_OUTPUTS_SECTION_PATTERN = re.compile(
    r"^### Outputs\n(.*?)(?=^#{2,3} |\Z)", re.MULTILINE | re.DOTALL
)
INLINE_CODE_SPAN_PATTERN = re.compile(r"`([^`]+)`")
CLI_FLAG_TOKEN_PATTERN = re.compile(r"^--[a-z0-9-]+$")
MARKER_TOKEN_PATTERN = re.compile(r"^@pytest\.mark\.([a-z_][a-z0-9_]*)$")
ATTR_TOKEN_PATTERN = re.compile(r"^([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)$")
CALL_TOKEN_PATTERN = re.compile(r"^([a-z_][a-z0-9_]*)\((.*)\)$")
KWARG_TOKEN_PATTERN = re.compile(r"^([a-z_][a-z0-9_]*)=.*$")
KWARG_NAME_PATTERN = re.compile(r"\b([a-z_][a-z0-9_]*)=")
IDENTIFIER_TOKEN_PATTERN = re.compile(r"^[a-z_][a-z0-9_]*$")
PASCAL_CLASS_TOKEN_PATTERN = re.compile(r"^[A-Z][A-Za-z0-9_]*$")

PUBLIC_HELPER_MODULES: tuple[ModuleType, ...] = (
    assets,
    components_module,
    taskinstance,
)
FIXTURE_PROTOCOLS: dict[str, type[object]] = {
    "airflow_components": types.ComponentRegistry,
    "airflow_configure": types.AirflowConfigure,
    "airflow_connections": types.AirflowConnections,
    "airflow_variables": types.AirflowVariables,
    "create_task_instance": types.CreateTaskInstance,
    "dag_maker": types.DagMaker,
    "render_task": types.RenderTask,
    "run_dag": types.RunDag,
    "run_task": types.RunTask,
    "task_context": types.TaskContext,
}

PUBLIC_DIAGNOSTIC_MODULES: tuple[ModuleType, ...] = (
    bootstrap,
    certification,
    components_module,
    db,
    fixtures_api,
    migration_strict,
    smoke,
    storage_locate,
    taskinstance,
)


def published_doc_paths() -> tuple[Path, ...]:
    """Return every Markdown page under `docs/` that MkDocs publishes.

    Excludes repository-only documents (`docs/adr/` and `docs/PROVENANCE.md`).

    Returns:
        tuple[Path, ...] of sorted published Markdown paths.
    """
    paths: list[Path] = []
    for path in sorted(DOCS_DIR.rglob("*.md")):
        relative = path.relative_to(DOCS_DIR).as_posix()
        if any(
            relative == prefix or relative.startswith(prefix) for prefix in EXCLUDED_DOC_PREFIXES
        ):
            continue
        paths.append(path)
    return tuple(paths)


def active_cli_and_ini_options() -> tuple[frozenset[str], frozenset[str]]:
    """Harvest active plugin CLI flags and INI option names from `pytest_addoption`.

    Returns:
        tuple[frozenset[str], frozenset[str]] of `(cli_flags, ini_options)` registered by
        `painbox.plugin.pytest_addoption`, excluding suppressed CLI flags and retired INI
        options.
    """
    parser = pytest.Parser(_ispytest=True)
    plugin.pytest_addoption(parser)

    group = parser.getgroup("painbox")
    cli_flags = frozenset(
        flag
        for option in group.options
        if option.attrs().get("help") is not argparse.SUPPRESS
        for flag in option.names()
    )
    retired_ini = frozenset(smoke._REMOVED_INI_OPTIONS) | frozenset(smoke._REPLACED_INI_OPTIONS)
    ini_options = frozenset(name for name in parser._inidict if name not in retired_ini)
    return cli_flags, ini_options


def component_problem_codes() -> frozenset[str]:
    """Return every machine-readable component problem code defined in source.

    Returns:
        frozenset[str] of problem codes emitted through `ComponentProblem.code`.
    """
    prefixes = tuple(f"{kind.value}-" for kind in ComponentKind)
    return frozenset(
        value
        for name, value in vars(compat_components).items()
        if name.isupper() and isinstance(value, str) and value.startswith(prefixes)
    )


def public_diagnostic_names() -> frozenset[str]:
    """Return exported warning and error class names from public diagnostic modules.

    Returns:
        frozenset[str] of public class names ending in `Warning` or `Error`.
    """
    return frozenset(
        name
        for module in PUBLIC_DIAGNOSTIC_MODULES
        for name in module.__all__
        if name.endswith(("Warning", "Error"))
    )


def public_callable_targets() -> dict[str, Callable[..., Any]]:
    """Return exported helper callables and callable fixture protocol `__call__` methods.

    Returns:
        dict[str, Callable[..., Any]] mapping each public callable identifier to the
        callable object whose signature defines its accepted parameters.
    """
    targets: dict[str, Callable[..., Any]] = {}
    for module in PUBLIC_HELPER_MODULES:
        for name in module.__all__:
            member = getattr(module, name)
            if callable(member):
                targets[name] = member
    for name, protocol in FIXTURE_PROTOCOLS.items():
        call_method = next(
            (
                base.__dict__["__call__"]
                for base in protocol.__mro__
                if "__call__" in base.__dict__
            ),
            None,
        )
        if callable(call_method):
            targets[name] = call_method
    return targets


def heading_anchors(path: Path) -> set[str]:
    """Return MkDocs-style TOC anchors for the headings in one Markdown file.

    Skips fenced code blocks and preserves underscores inside identifiers, matching
    Python-Markdown's `toc` extension.

    Parameters:
        path: Path to the Markdown source file.

    Returns:
        set[str] of generated heading anchors.
    """
    anchors: set[str] = set()
    in_fence = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip().startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        match = HEADING_PATTERN.match(line)
        if not match:
            continue
        heading = MARKDOWN_LINK_PATTERN.sub(r"\1", match.group(1))
        heading = INLINE_MARKUP_PATTERN.sub("", heading)
        anchor = ANCHOR_DASH_PATTERN.sub(
            "-", ANCHOR_STRIP_PATTERN.sub("", heading).strip().lower()
        )
        anchors.add(anchor)
    return anchors


def resolve_published_doc(relative_url: str) -> Path | None:
    """Resolve a site-relative URL path to a published Markdown source file.

    Supports `index.md`, `<path>.md`, and `<path>/index.md`, while rejecting excluded
    repository-only documents (`adr/` and `PROVENANCE.md`).

    Parameters:
        relative_url: str site-relative URL path without leading or trailing slashes.

    Returns:
        Path | None pointing to the matching published Markdown file, or None when absent
        or excluded.
    """
    if not relative_url:
        return DOCS_HOME
    candidates = (
        DOCS_DIR / f"{relative_url}.md",
        DOCS_DIR / relative_url / "index.md",
    )
    published = set(published_doc_paths())
    for candidate in candidates:
        if candidate.is_file() and candidate in published:
            return candidate
    return None


@pytest.mark.parametrize("name", sorted(fixtures_module.__all__))
def test_every_exported_fixture_is_documented(name: str) -> None:
    """Every fixture in `painbox.fixtures.__all__` appears in the fixtures reference page.

    Parameters:
        name: str fixture name exported by `painbox.fixtures`.
    """
    page = FIXTURES_PAGE.read_text(encoding="utf-8")
    assert f"`{name}`" in page, (
        f"`{name}` is exported from `painbox.fixtures.__all__` but absent from "
        f"{FIXTURES_PAGE.relative_to(REPO_ROOT)}"
    )


@pytest.mark.parametrize("description", MARKER_DESCRIPTIONS)
def test_every_registered_marker_is_documented(description: str) -> None:
    """Every marker registered with pytest appears in the markers reference page.

    Parameters:
        description: str marker description registered in `MARKER_DESCRIPTIONS`.
    """
    name = description.split("(", 1)[0].split(":", 1)[0]
    page = MARKERS_PAGE.read_text(encoding="utf-8")
    documented = re.search(rf"`{re.escape(name)}[`(]", page)
    assert documented, (
        f"marker `{name}` is registered but absent from {MARKERS_PAGE.relative_to(REPO_ROOT)}"
    )


def test_every_active_cli_flag_and_ini_option_is_documented() -> None:
    """Every active CLI flag and INI option registered by `painbox` is documented."""
    cli_flags, ini_options = active_cli_and_ini_options()
    assert cli_flags, "expected `painbox` to register active CLI flags"
    assert ini_options, "expected `painbox` to register active INI options"

    page = CLI_AND_INI_PAGE.read_text(encoding="utf-8")
    missing_flags = sorted(
        flag for flag in cli_flags if not re.search(rf"`{re.escape(flag)}[`\s=]", page)
    )
    missing_ini = sorted(option for option in ini_options if f"`{option}`" not in page)

    assert not missing_flags, (
        f"active CLI flags missing from {CLI_AND_INI_PAGE.relative_to(REPO_ROOT)}: {missing_flags}"
    )
    assert not missing_ini, (
        f"active INI options missing from {CLI_AND_INI_PAGE.relative_to(REPO_ROOT)}: {missing_ini}"
    )


@pytest.mark.parametrize("code", sorted(component_problem_codes()))
def test_every_component_problem_code_is_documented(code: str) -> None:
    """Every machine-readable component problem code appears in the Python API reference.

    Parameters:
        code: str machine-readable `ComponentProblem.code` value.
    """
    page = PYTHON_API_PAGE.read_text(encoding="utf-8")
    assert f"`{code}`" in page, (
        f"component problem code `{code}` is absent from {PYTHON_API_PAGE.relative_to(REPO_ROOT)}"
    )


@pytest.mark.parametrize("name", sorted(public_diagnostic_names()))
def test_every_public_diagnostic_class_is_documented(name: str) -> None:
    """Every exported warning and error class appears in at least one published docs page.

    Parameters:
        name: str public warning or error class name.
    """
    published_text = "\n".join(path.read_text(encoding="utf-8") for path in published_doc_paths())
    assert f"`{name}`" in published_text, (
        f"public diagnostic class `{name}` is absent from published docs/"
    )


def test_readme_documentation_links_resolve_to_sources() -> None:
    """Every published-docs link and anchor in `README.md` resolves to a published page."""
    readme = README.read_text(encoding="utf-8")
    urls = README_DOCS_URL_PATTERN.findall(readme)
    assert urls, "README no longer links to the documentation site"
    for url in urls:
        parsed = urlparse(url)
        relative_url = parsed.path.removeprefix("/pytest-airflow-in-a-box/").rstrip("/")
        source = resolve_published_doc(relative_url)
        assert source is not None, f"{url} does not map to a published docs source file"
        if parsed.fragment:
            fragment = unquote(parsed.fragment)
            assert fragment in heading_anchors(source), (
                f"{url} names no heading anchor in {source.relative_to(REPO_ROOT)}"
            )


def test_mkdocs_excludes_repo_only_docs() -> None:
    """`mkdocs.yml` excludes repository-only `adr/` and `PROVENANCE.md` from publishing."""
    config = yaml.safe_load(MKDOCS_CONFIG.read_text(encoding="utf-8"))
    exclude_docs = config.get("exclude_docs", "")
    assert isinstance(exclude_docs, str), "`exclude_docs` in mkdocs.yml must be a string"
    excluded_entries = {line.strip() for line in exclude_docs.splitlines() if line.strip()}
    for required in EXCLUDED_DOC_PREFIXES:
        assert required in excluded_entries, f"mkdocs.yml `exclude_docs` is missing {required!r}"


def test_action_metadata_is_marketplace_ready() -> None:
    """Pin the Marketplace identity, description limit, and badge branding."""
    metadata = yaml.safe_load(ACTION_METADATA.read_text(encoding="utf-8"))
    assert metadata["name"] == "pytest-airflow-in-a-box"
    assert len(metadata["description"]) <= 125
    assert metadata["branding"] == {"icon": "box", "color": "blue"}


def test_structlog_capture_is_a_public_typed_contract() -> None:
    """`StructlogCapture` is re-exported from `painbox.types` as documented."""
    assert "StructlogCapture" in types.__all__
    assert types.StructlogCapture is logging.StructlogCapture


@pytest.mark.parametrize("name", sorted(painbox.__all__))
def test_every_top_level_export_is_documented(name: str) -> None:
    """Every symbol in `painbox.__all__` appears in the Python API reference.

    Parameters:
        name: str top-level attribute exported in `painbox.__all__`.
    """
    page = PYTHON_API_PAGE.read_text(encoding="utf-8")
    assert f"`painbox.{name}`" in page, (
        f"top-level export `painbox.{name}` is absent from "
        f"{PYTHON_API_PAGE.relative_to(REPO_ROOT)}"
    )


def test_published_docs_and_readme_never_reference_private_compat() -> None:
    """Published docs pages and `README.md` never reference private `painbox._compat` paths."""
    for path in (*published_doc_paths(), README):
        page = path.read_text(encoding="utf-8")
        assert "painbox._compat" not in page, (
            f"{path.relative_to(REPO_ROOT)} must not reference private `painbox._compat` paths"
        )


def test_readme_what_ships_names_real_public_surface() -> None:
    """Every fixture, marker, CLI flag, and helper in `README.md`'s `What ships` exists."""
    readme = README.read_text(encoding="utf-8")
    section_match = README_WHAT_SHIPS_PATTERN.search(readme)
    assert section_match is not None, "README.md is missing the `## What ships` section"
    tokens = INLINE_CODE_SPAN_PATTERN.findall(section_match.group(1))
    assert tokens, "README.md `## What ships` lists no inline-code symbols"

    exported_fixtures = frozenset(fixtures_module.__all__)
    exported_helpers = frozenset(
        name for module in PUBLIC_HELPER_MODULES for name in module.__all__
    )
    public_identifiers = exported_fixtures | exported_helpers
    public_callables = public_callable_targets()
    registered_markers = frozenset(
        description.split("(", 1)[0].split(":", 1)[0] for description in MARKER_DESCRIPTIONS
    )
    cli_flags, _ = active_cli_and_ini_options()
    runner_kwargs = (
        frozenset(inspect.signature(taskinstance.run_task_instance).parameters)
        | frozenset(inspect.signature(taskinstance.execute_dag_run).parameters)
        | frozenset(inspect.signature(types.DagMaker.run).parameters)
        | frozenset(inspect.signature(types.DagMaker.run_ti).parameters)
        | frozenset(inspect.signature(types.RunDag.__call__).parameters)
    ) - {"self"}

    seen_flags = 0
    seen_markers = 0
    seen_identifiers = 0
    unknown_tokens: list[str] = []

    for token in tokens:
        if CLI_FLAG_TOKEN_PATTERN.match(token):
            seen_flags += 1
            assert token in cli_flags, f"README `What ships` names unknown CLI flag `{token}`"
        elif marker_match := MARKER_TOKEN_PATTERN.match(token):
            seen_markers += 1
            marker_name = marker_match.group(1)
            assert marker_name in registered_markers, (
                f"README `What ships` names unregistered marker `{token}`"
            )
        elif attr_match := ATTR_TOKEN_PATTERN.match(token):
            seen_identifiers += 1
            root_name, attr_name = attr_match.groups()
            assert root_name in exported_fixtures, (
                f"README `What ships` references unknown fixture `{root_name}` in `{token}`"
            )
            protocol = FIXTURE_PROTOCOLS.get(root_name)
            assert protocol is not None, (
                f"README `What ships` references fixture `{root_name}` without a mapped protocol"
            )
            assert hasattr(protocol, attr_name), (
                f"README `What ships` references unknown attribute `{attr_name}` on `{root_name}`"
            )
        elif call_match := CALL_TOKEN_PATTERN.match(token):
            seen_identifiers += 1
            callee, raw_args = call_match.groups()
            assert callee in public_callables, (
                f"README `What ships` calls unknown or non-callable public symbol "
                f"`{callee}` in `{token}`"
            )
            callee_kwargs = frozenset(inspect.signature(public_callables[callee]).parameters) - {
                "self"
            }
            for kwarg in KWARG_NAME_PATTERN.findall(raw_args):
                assert kwarg in callee_kwargs, (
                    f"README `What ships` passes unknown kwarg `{kwarg}` to `{callee}` "
                    f"in `{token}`"
                )
        elif kwarg_match := KWARG_TOKEN_PATTERN.match(token):
            kwarg = kwarg_match.group(1)
            assert kwarg in runner_kwargs, (
                f"README `What ships` names unknown runner kwarg `{token}`"
            )
        elif IDENTIFIER_TOKEN_PATTERN.match(token):
            seen_identifiers += 1
            assert token in public_identifiers, (
                f"README `What ships` names unknown public fixture or helper `{token}`"
            )
        elif PASCAL_CLASS_TOKEN_PATTERN.match(token):
            continue
        else:
            unknown_tokens.append(token)

    assert not unknown_tokens, (
        f"README `What ships` contains unrecognized tokens: {unknown_tokens}"
    )
    assert seen_flags > 0, "expected README `What ships` to verify at least one CLI flag"
    assert seen_markers > 0, "expected README `What ships` to verify at least one marker"
    assert seen_identifiers > 0, (
        "expected README `What ships` to verify at least one fixture/helper"
    )


def test_ci_guide_documents_every_action_input_and_output() -> None:
    """Every `action.yml` input and output appears in its `docs/guide/ci.md` section."""
    metadata = yaml.safe_load(ACTION_METADATA.read_text(encoding="utf-8"))
    inputs = metadata.get("inputs", {})
    outputs = metadata.get("outputs", {})
    assert inputs, "expected `action.yml` to declare inputs"
    assert outputs, "expected `action.yml` to declare outputs"

    page = CI_GUIDE_PAGE.read_text(encoding="utf-8")
    ci_guide = CI_GUIDE_PAGE.relative_to(REPO_ROOT)

    inputs_match = CI_INPUTS_SECTION_PATTERN.search(page)
    outputs_match = CI_OUTPUTS_SECTION_PATTERN.search(page)
    assert inputs_match is not None, f"{ci_guide} is missing the `### Inputs` section"
    assert outputs_match is not None, f"{ci_guide} is missing the `### Outputs` section"

    inputs_section = inputs_match.group(1)
    outputs_section = outputs_match.group(1)
    missing_inputs = sorted(name for name in inputs if f"`{name}`" not in inputs_section)
    missing_outputs = sorted(name for name in outputs if f"`{name}`" not in outputs_section)

    assert not missing_inputs, (
        f"action.yml inputs missing from {ci_guide} `### Inputs`: {missing_inputs}"
    )
    assert not missing_outputs, (
        f"action.yml outputs missing from {ci_guide} `### Outputs`: {missing_outputs}"
    )
