"""Register and read pytest-airflow-in-a-box markers.

References:
    https://docs.pytest.org/en/stable/example/markers.html
    https://docs.pytest.org/en/stable/reference/reference.html#pytest-mark
"""

from __future__ import annotations

from typing import Protocol

import pytest

from pytest_airflow_in_a_box._compat.capabilities import AirflowFamily, installed_family

MARKER_DESCRIPTIONS = (
    "airflow_isolated(entry_points=..., environment=..., name=..., timeout=...): run in a "
    "one-shot child pytest process with a synthetic entry-point distribution and "
    "`AIRFLOW__*` overrides",
    "api_test: start the isolated Airflow REST API server lazily and publish `api.base_url`",
    "compat: exercise the public plugin surface across certified runtimes",
    "db_test: require the isolated Airflow metadata database (triggers lazy database init)",
    "need_serialized_dag([enabled]): accepted for upstream compatibility; every Dag "
    "serializes at persistence, so `dag_maker.serialized_dag` no longer needs it",
    "postgres: require a provisioned Postgres metadata database",
    "requires_airflow2: run only on the Airflow 2.x family; auto-skipped elsewhere",
    "requires_airflow3: run only on the Airflow 3.x family; auto-skipped elsewhere",
    "smoke: run a bundled zero-boilerplate check (opt in with airflow_smoke)",
)

DATABASE_MARKER_NAMES = ("api_test", "db_test")
FAMILY_MARKERS: dict[str, AirflowFamily] = {
    "requires_airflow2": AirflowFamily.V2,
    "requires_airflow3": AirflowFamily.V3,
}
# `AirflowFamily` values are distribution names, which read ambiguously in a skip
# reason (`apache-airflow` is installed on both families via the 3.x meta-package).
_FAMILY_LABELS: dict[AirflowFamily, str] = {
    AirflowFamily.V2: "Airflow 2.x",
    AirflowFamily.V3: "Airflow 3.x",
}


class MarkedNode(Protocol):
    """Typed pytest node surface required for marker lookup."""

    def get_closest_marker(self, name: str) -> pytest.Mark | None:
        """Return the closest marker matching a registered name.

        Parameters:
            name: str containing the registered marker name.

        Returns:
            pytest.Mark | None containing the closest matching marker.
        """


def register_markers(config: pytest.Config) -> None:
    """Register every marker accepted by the plugin.

    Parameters:
        config: pytest.Config receiving marker descriptions.
    """

    for description in MARKER_DESCRIPTIONS:
        config.addinivalue_line("markers", description)


def read_bool_marker(node: MarkedNode, name: str, *, default: bool) -> bool:
    """Read an optional zero- or one-argument boolean marker.

    Parameters:
        node: MarkedNode supporting closest-marker lookup.
        name: str containing the registered marker name.
        default: bool returned when the marker is absent.

    Returns:
        bool containing the marker value or the supplied default.

    Raises:
        pytest.UsageError: The marker contains keyword, multiple, or non-boolean arguments.
    """

    if not name:
        raise ValueError("`name` must be a non-empty marker name")
    marker = node.get_closest_marker(name)
    if marker is None:
        return default
    if marker.kwargs:
        raise pytest.UsageError(f"Marker `{name}` does not accept keyword arguments")
    if len(marker.args) > 1:
        raise pytest.UsageError(f"Marker `{name}` accepts at most one boolean argument")
    value = marker.args[0] if marker.args else True
    if not isinstance(value, bool):
        raise pytest.UsageError(f"Marker `{name}` argument must be a boolean: '{value}'")
    return value


def reject_removed_environment_marker(item: MarkedNode) -> None:
    """Fail an item still carrying the removed `environment` marker.

    pytest only warns about an unknown marker, so the test would otherwise run without
    the gate it declares.

    Parameters:
        item: MarkedNode possibly carrying the removed marker.

    Raises:
        pytest.fail.Exception: The item carries the marker.
    """

    if item.get_closest_marker("environment") is not None:
        pytest.fail(
            "Marker `environment` was removed; use `pytest.mark.skipif` on the sentinel path",
            pytrace=False,
        )


def reject_removed_environment_ini(config: pytest.Config) -> None:
    """Reject the removed `airflow_environments` ini option.

    Parameters:
        config: pytest.Config containing the parsed ini configuration.

    Raises:
        pytest.UsageError: The option is still set.
    """

    if config.getini("airflow_environments"):
        raise pytest.UsageError(
            "Ini option `airflow_environments` was removed with the `environment` marker; "
            "delete it and use `pytest.mark.skipif`"
        )


def apply_family_gate(item: pytest.Item) -> None:
    """Skip one test whose required Airflow family is not installed.

    Classification uses the import-free metadata probe, so gating costs no Airflow
    import; an Airflow-free session skips both directions because neither family
    requirement can be satisfied.

    Parameters:
        item: pytest.Item possibly carrying a `requires_airflow2`/`requires_airflow3`
            marker.

    Raises:
        pytest.skip.Exception: The required family is not the installed one.
    """

    for name, required in FAMILY_MARKERS.items():
        if item.get_closest_marker(name) is None:
            continue
        family = installed_family()
        if family is not required:
            installed = _FAMILY_LABELS[family] if family is not None else "no Airflow"
            pytest.skip(
                f"`{name}` requires the {_FAMILY_LABELS[required]} family; installed: {installed}"
            )


def would_family_gate(item: pytest.Item) -> bool:
    """Report whether a family marker would skip one item in this environment.

    A semantic recomputation of `apply_family_gate`'s condition, not a parse of its
    skip reason: reused by the migration outcome diff (`--airflow-record`) to tag a
    recorded outcome `gated` so an environment-caused skip on a family-marked test is
    never mistaken for a family gate.

    Parameters:
        item: pytest.Item possibly carrying a `requires_airflow2`/`requires_airflow3`
            marker.

    Returns:
        bool indicating whether some carried family marker's required family differs
        from the installed family.
    """

    for name, required in FAMILY_MARKERS.items():
        if item.get_closest_marker(name) is None:
            continue
        if installed_family() is not required:
            return True
    return False


__all__ = (
    "MarkedNode",
    "apply_family_gate",
    "read_bool_marker",
    "register_markers",
    "reject_removed_environment_ini",
    "reject_removed_environment_marker",
    "would_family_gate",
)
