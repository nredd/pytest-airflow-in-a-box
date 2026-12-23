"""Mirror of `pytest_airflow_in_a_box.migration` for the `painbox` alias package.

References:
    https://github.com/nredd/pytest-airflow-in-a-box/issues/336
"""

from __future__ import annotations

# Bind the submodules eagerly, matching the attribute surface the canonical package's
# own submodule imports create as a side effect.
from painbox.migration import cli as cli
from painbox.migration import provision as provision
from painbox.migration import render as render
from painbox.migration import run as run
from painbox.migration import types as types
from pytest_airflow_in_a_box.migration import *
from pytest_airflow_in_a_box.migration import __all__ as __all__
