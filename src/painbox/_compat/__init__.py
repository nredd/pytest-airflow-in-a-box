"""Validated Apache Airflow compatibility capabilities.

This package is import-safe before Airflow bootstrap. Airflow modules are loaded only when
``resolve_capabilities`` is called.

References:
    https://docs.python.org/3/library/importlib.metadata.html
    https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html
"""

from __future__ import annotations

from painbox._compat.capabilities import (
    AirflowCapabilities,
    AirflowCompatibilityError,
    DagBagLocation,
    TaskInstanceRunner,
    resolve_capabilities,
)
from painbox._compat.dagbag import (
    DagBagConstructionError,
    build_dag_bag,
)
from painbox._compat.database import (
    DatabaseInitializationError,
    ensure_database,
    initialize_database,
)
from painbox._compat.db import (
    DatabaseCleanupError,
    clear_tables,
    implied_groups,
)
from painbox._compat.in_process import (
    FakeSupervisorComms,
    InProcessRunResult,
    InProcessTaskContext,
    render_task_in_process,
    run_task_in_process,
    task_context_in_process,
)
from painbox._compat.parse_time import ParseTimeComms, parse_time_supervision
from painbox._compat.seed import (
    SeedCleanupError,
    SeedPersistenceError,
    SeedRecord,
    cleanup_seeds,
    open_seed_session,
    seed_connections,
    seed_variables,
    validate_connections,
    validate_variables,
)

__all__ = (
    "AirflowCapabilities",
    "AirflowCompatibilityError",
    "DagBagConstructionError",
    "DagBagLocation",
    "DatabaseCleanupError",
    "DatabaseInitializationError",
    "FakeSupervisorComms",
    "InProcessRunResult",
    "InProcessTaskContext",
    "ParseTimeComms",
    "SeedCleanupError",
    "SeedPersistenceError",
    "SeedRecord",
    "TaskInstanceRunner",
    "build_dag_bag",
    "cleanup_seeds",
    "clear_tables",
    "ensure_database",
    "implied_groups",
    "initialize_database",
    "open_seed_session",
    "parse_time_supervision",
    "render_task_in_process",
    "resolve_capabilities",
    "run_task_in_process",
    "seed_connections",
    "seed_variables",
    "task_context_in_process",
    "validate_connections",
    "validate_variables",
)
