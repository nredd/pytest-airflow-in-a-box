"""Alias package mirroring `pytest_airflow_in_a_box`, attrs-style.

Every public module of `pytest_airflow_in_a_box` has a thin re-export shim here, so
`from painbox.matchers import succeeded` resolves the same objects as the canonical package --
statically visible to type checkers, no `sys.modules` tricks, no double-imported module
state. `tests/test_painbox.py` keeps the mirror honest. Importing `painbox` itself stays inert,
matching the canonical package's import-light contract.

References:
    https://github.com/nredd/pytest-airflow-in-a-box/issues/336
"""

from __future__ import annotations

import importlib
import importlib.util
from types import ModuleType
from typing import TYPE_CHECKING

from pytest_airflow_in_a_box import __version__

if TYPE_CHECKING:
    from painbox import (
        airflow_cfg as airflow_cfg,
    )
    from painbox import (
        antipatterns as antipatterns,
    )
    from painbox import (
        artifact as artifact,
    )
    from painbox import (
        assets as assets,
    )
    from painbox import (
        baseline as baseline,
    )
    from painbox import (
        bootstrap as bootstrap,
    )
    from painbox import (
        certification as certification,
    )
    from painbox import (
        collection as collection,
    )
    from painbox import (
        components as components,
    )
    from painbox import (
        config as config,
    )
    from painbox import (
        dagcorpus as dagcorpus,
    )
    from painbox import (
        db as db,
    )
    from painbox import (
        defaults as defaults,
    )
    from painbox import (
        doctor as doctor,
    )
    from painbox import (
        fixtures as fixtures,
    )
    from painbox import (
        ini_config as ini_config,
    )
    from painbox import (
        isolated as isolated,
    )
    from painbox import (
        isolated_child as isolated_child,
    )
    from painbox import (
        logging as logging,
    )
    from painbox import (
        markers as markers,
    )
    from painbox import (
        matchers as matchers,
    )
    from painbox import (
        migration as migration,
    )
    from painbox import (
        migration_strict as migration_strict,
    )
    from painbox import (
        parallel_dagbag as parallel_dagbag,
    )
    from painbox import (
        parallel_dagbag_child as parallel_dagbag_child,
    )
    from painbox import (
        parse_secrets as parse_secrets,
    )
    from painbox import (
        plugin as plugin,
    )
    from painbox import (
        record as record,
    )
    from painbox import (
        reporting as reporting,
    )
    from painbox import (
        results as results,
    )
    from painbox import (
        smoke as smoke,
    )
    from painbox import (
        storage as storage,
    )
    from painbox import (
        taskinstance as taskinstance,
    )
    from painbox import (
        types as types,
    )
    from painbox import (
        versioninflation as versioninflation,
    )

__all__ = ("__version__",)


def __getattr__(name: str) -> ModuleType:
    """Resolve mirror submodules lazily so `import painbox; painbox.matchers` works.

    Parameters:
        name: str attribute requested on the package.

    Returns:
        ModuleType mirror submodule imported on first access.

    Raises:
        AttributeError: `name` is underscore-prefixed or names no submodule.

    References:
        https://peps.python.org/pep-0562/
    """
    if name.startswith("_") or importlib.util.find_spec(f"{__name__}.{name}") is None:
        message = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(message)
    return importlib.import_module(f"{__name__}.{name}")
