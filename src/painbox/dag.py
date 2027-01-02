"""Public helpers for working with Airflow Dags.

References:
    https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-serialization.html
"""

from __future__ import annotations

from painbox._compat.dag import _get_dag_serializer as get_dag_serializer

__all__ = ("get_dag_serializer",)
