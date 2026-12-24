"""Contract tests for the `painbox` alias mirror package.

The mirror is only trustworthy while it is a perfect, thin shadow of the canonical
package: same module set, same `__all__`, identical objects. These tests are the guard
that keeps `src/painbox/` honest as the public surface evolves.

References:
    https://github.com/nredd/pytest-airflow-in-a-box/issues/336
"""

from __future__ import annotations

import importlib
import subprocess
import sys
from pathlib import Path

import pytest

import painbox
import pytest_airflow_in_a_box

REAL_ROOT = Path(pytest_airflow_in_a_box.__file__).parent
MIRROR_ROOT = Path(painbox.__file__).parent


def public_module_names(root: Path) -> set[str]:
    """Collect the dotted relative names of a package tree's public modules.

    Parameters:
        root: pathlib.Path of the package directory to walk.

    Returns:
        set[str] of dotted module names relative to `root`, subpackages included,
        underscore-prefixed files and directories excluded.
    """

    names: set[str] = set()
    for path in root.rglob("*.py"):
        relative = path.relative_to(root)
        if any(part.startswith("_") for part in relative.parts[:-1]):
            continue
        if relative.name == "__init__.py":
            if relative.parts[:-1]:
                names.add(".".join(relative.parts[:-1]))
            continue
        if relative.name.startswith("_"):
            continue
        names.add(".".join(relative.with_suffix("").parts))
    return names


def test_mirror_module_set_matches_public_modules() -> None:
    """Keep the mirror tree in lockstep with the canonical package's public tree."""

    assert public_module_names(MIRROR_ROOT) == public_module_names(REAL_ROOT)


@pytest.mark.parametrize("name", sorted(public_module_names(REAL_ROOT)))
def test_mirror_reexports_the_real_objects(name: str) -> None:
    """Verify one mirror module re-exports the canonical module wholesale.

    Parameters:
        name: str dotted module name relative to both package roots.
    """

    mirror = importlib.import_module(f"painbox.{name}")
    real = importlib.import_module(f"pytest_airflow_in_a_box.{name}")

    assert mirror.__all__ == real.__all__
    for exported in real.__all__:
        assert getattr(mirror, exported) is getattr(real, exported)


def test_mirror_subpackages_bind_their_submodules() -> None:
    """Match the canonical subpackages' attribute surface for nested modules.

    The canonical subpackage `__init__`s bind their submodules as attributes as a side
    effect of their own imports, so `painbox.fixtures.api` must resolve exactly like
    `pytest_airflow_in_a_box.fixtures.api` -- the shims carry explicit re-export lines
    for that, and this test keeps them complete. Where the canonical `__init__` rebinds
    a submodule's name (the `session` fixture shadows the `session` module), the mirror
    must reproduce that shadowing rather than expose the module.
    """

    for name in sorted(public_module_names(MIRROR_ROOT)):
        parent, _, child = name.rpartition(".")
        if not parent:
            continue
        mirror_package = importlib.import_module(f"painbox.{parent}")
        real_package = importlib.import_module(f"pytest_airflow_in_a_box.{parent}")
        real_attribute = getattr(real_package, child)
        if real_attribute is importlib.import_module(f"pytest_airflow_in_a_box.{name}"):
            assert getattr(mirror_package, child) is importlib.import_module(f"painbox.{name}")
        else:
            assert getattr(mirror_package, child) is real_attribute


def test_wheel_config_ships_the_mirror() -> None:
    """Guard the uv_build module list that actually puts `src/painbox` into the wheel.

    The dev environment resolves `painbox` through the editable install of `src/`, so every
    other test would keep passing with the mirror silently dropped from published wheels.
    """

    pyproject = MIRROR_ROOT.parent.parent.joinpath("pyproject.toml").read_text(encoding="utf-8")

    assert 'module-name = ["pytest_airflow_in_a_box", "painbox"]' in pyproject


def test_mirror_version_matches_canonical() -> None:
    """Source `painbox.__version__` from the canonical package, never a second literal."""

    assert painbox.__version__ == pytest_airflow_in_a_box.__version__


def test_bare_mirror_import_is_inert() -> None:
    """Keep `import painbox` free of Airflow and of every plugin submodule."""

    script = (
        "import sys; import painbox; "
        "assert 'airflow' not in sys.modules; "
        "assert not any(key.startswith('pytest_airflow_in_a_box.') for key in sys.modules); "
        "assert not any(key.startswith('painbox.') for key in sys.modules)"
    )

    subprocess.check_output([sys.executable, "-c", script], text=True)


def test_mirror_alias_resolves_submodules_lazily() -> None:
    """Resolve `painbox.<module>` attribute access on demand via the PEP 562 hook."""

    script = (
        "import sys; import painbox; "
        "assert painbox.matchers.succeeded(21) is not None; "
        "assert painbox.matchers is sys.modules['painbox.matchers']"
    )

    subprocess.check_output([sys.executable, "-c", script], text=True)


def test_mirror_rejects_underscore_prefixed_names() -> None:
    """Refuse attribute access to private names; the mirror has no `_compat`."""

    with pytest.raises(AttributeError, match="has no attribute '_compat'"):
        _ = painbox._compat


def test_mirror_rejects_nonexistent_names() -> None:
    """Refuse attribute access to names that resolve to no mirror module."""

    with pytest.raises(AttributeError, match="has no attribute 'nonexistent'"):
        _ = painbox.nonexistent


def test_mirror_plugin_rejects_nonexistent_names() -> None:
    """Refuse names outside the canonical plugin `__all__`, pytest's probes included."""

    mirror = importlib.import_module("painbox.plugin")

    assert not hasattr(mirror, "pytest_plugins")


def test_mirror_plugin_adds_no_second_registration(pytester: pytest.Pytester) -> None:
    """Keep the canonical entry point the only registration after `-p painbox.plugin`.

    Parameters:
        pytester: pytest.Pytester running the isolated child session.
    """

    pytester.makepyfile(
        '''
        import pytest

        import painbox.plugin


        def test_registration(request: pytest.FixtureRequest) -> None:
            """Inspect the live plugin manager.

            Parameters:
                request: pytest.FixtureRequest exposing the session config.
            """

            manager = request.config.pluginmanager
            canonical = manager.get_plugin("pytest_airflow_in_a_box")

            assert canonical.__name__ == "pytest_airflow_in_a_box.plugin"
            assert manager.get_hookcallers(canonical)
            assert not manager.get_hookcallers(manager.get_plugin("painbox.plugin"))
        '''
    )

    result = pytester.runpytest_subprocess("-p", "painbox.plugin")

    result.assert_outcomes(passed=1)


def test_mirror_plugin_registers_no_fixtures(pytester: pytest.Pytester) -> None:
    """Leave `-p painbox.plugin` without fixtures when the real plugin is disabled.

    A star re-export would hand pytest the fixtures without the hooks that back them.

    Parameters:
        pytester: pytest.Pytester running the isolated child session.
    """

    result = pytester.runpytest_subprocess(
        "-p", "no:pytest_airflow_in_a_box", "-p", "painbox.plugin", "--fixtures"
    )

    assert result.ret == pytest.ExitCode.OK
    result.stdout.no_fnmatch_line("*dag_maker*")
