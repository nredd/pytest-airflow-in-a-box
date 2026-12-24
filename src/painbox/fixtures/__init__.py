"""Public pytest fixtures registered by the plugin.

References:
    https://docs.pytest.org/en/stable/how-to/fixtures.html
"""

from __future__ import annotations

from painbox.fixtures.api import api_base_url, api_client, api_server_url
from painbox.fixtures.components import airflow_components
from painbox.fixtures.configure import airflow_configure
from painbox.fixtures.context import task_context
from painbox.fixtures.dag import dag_maker, run_dag
from painbox.fixtures.dagbag import dag_bag
from painbox.fixtures.dagcorpus import dag_corpus
from painbox.fixtures.logging import cap_structlog
from painbox.fixtures.paths import (
    airflow_dags_folder,
    airflow_home,
)
from painbox.fixtures.render import render_task
from painbox.fixtures.seed import (
    airflow_connections,
    airflow_parse_secrets,
    airflow_variables,
)
from painbox.fixtures.session import session
from painbox.fixtures.taskrun import run_task
from painbox.fixtures.upstream import (
    create_task_instance,
    testing_dag_bundle,
)

DATABASE_FIXTURE_NAMES = frozenset(
    {
        "airflow_connections",
        "airflow_parse_secrets",
        "airflow_variables",
        "api_client",
        "api_server_url",
        "create_task_instance",
        "dag_maker",
        "dag_bag",
        "run_dag",
        # `dag_corpus` deliberately absent: unlike `dag_bag`, its builder never calls
        # `ensure_database` unconditionally -- see `fixtures/dagcorpus.py::dag_corpus`.
        "session",
        "testing_dag_bundle",
    }
)

__all__ = (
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
    "testing_dag_bundle",
)
