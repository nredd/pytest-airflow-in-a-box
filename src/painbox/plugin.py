"""Mirror of `pytest_airflow_in_a_box.plugin` for the `painbox` alias package.

Unlike its sibling shims this module binds nothing eagerly. pytest discovers fixtures
and hooks from a plugin module's namespace, so star re-exports would make
`-p painbox.plugin` register the fixtures a second time without the hooks behind them.
Names resolve through PEP 562 instead, which pytest's discovery does not see; the only
`pytest11` registration stays the canonical one.

References:
    https://github.com/nredd/pytest-airflow-in-a-box/issues/413
    https://peps.python.org/pep-0562/
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pytest_airflow_in_a_box import plugin as _plugin

if TYPE_CHECKING:
    from pytest_airflow_in_a_box.plugin import *
    from pytest_airflow_in_a_box.plugin import __all__ as __all__
else:
    from pytest_airflow_in_a_box.plugin import __all__ as __all__

    def __getattr__(name: str) -> object:
        """Resolve one public plugin name from the canonical module.

        Parameters:
            name: str attribute requested on the module.

        Returns:
            object bound to `name` on the canonical plugin module.

        Raises:
            AttributeError: `name` is not part of the canonical `__all__`.
        """
        if name not in __all__:
            message = f"module {__name__!r} has no attribute {name!r}"
            raise AttributeError(message)
        return getattr(_plugin, name)
