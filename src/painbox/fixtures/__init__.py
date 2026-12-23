"""Mirror of `pytest_airflow_in_a_box.fixtures` for the `painbox` alias package.

References:
    https://github.com/nredd/pytest-airflow-in-a-box/issues/336
"""

from __future__ import annotations

# Bind the submodules eagerly, matching the attribute surface the canonical package's
# own submodule imports create as a side effect.
from painbox.fixtures import api as api
from painbox.fixtures import components as components
from painbox.fixtures import configure as configure
from painbox.fixtures import context as context
from painbox.fixtures import dag as dag
from painbox.fixtures import dagbag as dagbag
from painbox.fixtures import dagcorpus as dagcorpus
from painbox.fixtures import logging as logging
from painbox.fixtures import paths as paths
from painbox.fixtures import render as render
from painbox.fixtures import seed as seed
from painbox.fixtures import session as session
from painbox.fixtures import taskrun as taskrun
from painbox.fixtures import upstream as upstream
from pytest_airflow_in_a_box.fixtures import *
from pytest_airflow_in_a_box.fixtures import __all__ as __all__
