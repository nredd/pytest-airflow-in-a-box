"""Mirror of `pytest_airflow_in_a_box.storage` for the `painbox` alias package.

References:
    https://github.com/nredd/pytest-airflow-in-a-box/issues/336
"""

from __future__ import annotations

# Bind the submodules eagerly, matching the attribute surface the canonical package's
# own submodule imports create as a side effect.
from painbox.storage import locate as locate
from painbox.storage import postgres as postgres
from painbox.storage import provision as provision
from painbox.storage import sqlite as sqlite
from pytest_airflow_in_a_box.storage import *
from pytest_airflow_in_a_box.storage import __all__ as __all__
