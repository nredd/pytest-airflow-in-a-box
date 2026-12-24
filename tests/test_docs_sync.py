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
import re
from pathlib import Path
from types import ModuleType
from urllib.parse import unquote, urlparse

import pytest
import yaml

from painbox import (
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

DOCS_BASE_URL = "https://nredd.github.io/pytest-airflow-in-a-box/"
EXCLUDED_DOC_PREFIXES: tuple[str, ...] = ("adr/", "PROVENANCE.md")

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
        if relative == "PROVENANCE.md" or relative.startswith("adr/"):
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
        match = re.match(r"^#{1,6} (.+?)\s*#*$", line)
        if not match:
            continue
        heading = re.sub(r"\[([^]]+)]\([^)]*\)", r"\1", match.group(1))
        heading = re.sub(r"[`*]", "", heading)
        anchor = re.sub(r"[-\s]+", "-", re.sub(r"[^\w\s-]", "", heading).strip().lower())
        anchors.add(anchor)
    return anchors


def resolve_published_doc(relative_url: str) -> Path | None:
    """Resolve a site-relative URL path to a published Markdown source file.

    Supports `index.md`, `<path>.md`, and `<path>/index.md`, while rejecting excluded
    repository-only documents (`adr/` and `PROVENANCE.md`).

    Parameters:
        relative_url: str site-relative URL path without leading or trailing slashes.

    Returns:
        Path to the matching published Markdown file, or None when absent or excluded.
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
    urls = re.findall(rf"{re.escape(DOCS_BASE_URL)}[^)\s]*", readme)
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
