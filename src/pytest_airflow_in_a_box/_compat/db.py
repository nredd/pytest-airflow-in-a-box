"""Clear Apache Airflow metadata tables across certified releases.

The registry lists every clearable table group in one global foreign-key-safe
delete order. SQLite foreign keys are not enforced by the tuned test database,
so referencing groups are expanded through ``implied_groups`` instead of
relying on cascades. Association tables appear in every group that owns one of
their sides deliberately: their rows must go when either side goes, and
repeated deletes are idempotent. Specs in ``_OPTIONAL_SPECS`` exist only on
some certified releases (asset partition tables arrived in 3.2, the
``asset_trigger`` association left after 3.1) and are skipped where absent;
the compat suite pins expected presence per release.

The registry is family-parallel: ``_V2_TABLE_REGISTRY`` mirrors the 3.x group
sequence exactly (so ``TableGroup`` stays family-independent) with ``assets``
mapped to the renamed 2.x ``dataset*`` tables, ``deadlines``/``backfill``/``bundles``
vacuously satisfied, and its own optional-spec set for symbols that arrived in
2.10. ``clear_tables`` selects the registry from the resolved family.

Out of scope: ``deadline_alert`` definitions (user configuration, like asset
definitions) and Airflow-internal bookkeeping tables; clearing ``dags``
without ``assets`` leaves asset definitions and their Dag reference rows in
place. ``backfill`` is the one group whose rows are referenced BY another group
rather than referencing it: ``dag_run.backfill_id`` has no ``ondelete`` action, so
clearing ``backfill`` implies clearing ``runs`` first, the reverse of every other
``_IMPLIED`` entry; the ``BackfillDagRun`` join table is instead folded directly
into ``runs``' own specs, since it references ``dag_run`` the same way
``AssetPartitionDagRun`` and the asset association table already do.

References:
    https://airflow.apache.org/docs/apache-airflow/stable/database-erd-ref.html
    https://docs.sqlalchemy.org/en/20/core/dml.html#sqlalchemy.delete
"""

from __future__ import annotations

import importlib
from collections.abc import Collection
from typing import TYPE_CHECKING, Any

from pytest_airflow_in_a_box._compat.capabilities import AirflowFamily, resolve_capabilities

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from sqlalchemy.orm import Session

ModelSpec = tuple[str, str]
Registry = tuple[tuple[str, tuple[ModelSpec, ...]], ...]

_TABLE_REGISTRY: Registry = (
    (
        "xcom",
        (
            ("airflow.models.xcom", "XComModel"),
            ("airflow.models.xcom", "XComModelV1"),
            ("airflow.models.xcom", "XComModelV2"),
        ),
    ),
    (
        "task_instances",
        (
            ("airflow.models.renderedtifields", "RenderedTaskInstanceFields"),
            ("airflow.models.renderedtifields", "LegacyRenderedTaskInstanceFields"),
            ("airflow.models.taskreschedule", "TaskReschedule"),
            ("airflow.models.taskmap", "TaskMap"),
            ("airflow.models.taskinstancehistory", "TaskInstanceHistory"),
            ("airflow.models.taskinstance", "LegacyTaskDataOwner"),
            ("airflow.models.taskinstance", "TaskInstance"),
            ("airflow.models.dynamic_region", "DynamicRegion"),
        ),
    ),
    ("deadlines", (("airflow.models.deadline", "Deadline"),)),
    (
        "runs",
        (
            ("airflow.models.backfill", "BackfillDagRun"),
            ("airflow.models.asset", "association_table"),
            ("airflow.models.asset", "AssetPartitionDagRun"),
            ("airflow.models.dagrun", "DagRun"),
        ),
    ),
    # Placed after `runs`: `dag_run.backfill_id` references `backfill.id` with no
    # `ondelete` action, so every DagRun that might reference a Backfill must be gone
    # before its row can be deleted.
    ("backfill", (("airflow.models.backfill", "Backfill"),)),
    (
        "serialized_dags",
        (
            ("airflow.models.serialized_dag", "SerializedDagModel"),
            ("airflow.models.dagcode", "DagCode"),
            ("airflow.models.dag_version", "DagVersion"),
        ),
    ),
    (
        "assets",
        (
            ("airflow.models.asset", "PartitionedAssetKeyLog"),
            ("airflow.models.asset", "AssetPartitionDagRun"),
            ("airflow.models.asset", "asset_alias_asset_event_association_table"),
            ("airflow.models.asset", "association_table"),
            ("airflow.models.asset", "asset_trigger_association_table"),
            ("airflow.models.asset", "AssetDagRunQueue"),
            ("airflow.models.asset", "AssetEvent"),
            ("airflow.models.asset", "TaskOutletAssetReference"),
            ("airflow.models.asset", "DagScheduleAssetReference"),
            ("airflow.models.asset", "AssetActive"),
            ("airflow.models.asset", "alias_association_table"),
            ("airflow.models.asset", "AssetAliasModel"),
            ("airflow.models.asset", "AssetModel"),
        ),
    ),
    (
        "triggers",
        (
            ("airflow.models.asset", "asset_trigger_association_table"),
            ("airflow.models.trigger", "Trigger"),
        ),
    ),
    (
        "dags",
        (
            ("airflow.models.dag", "DagTag"),
            ("airflow.models.dag", "DagOwnerAttributes"),
            ("airflow.models.dagwarning", "DagWarning"),
            ("airflow.models.dag", "DagModel"),
        ),
    ),
    ("bundles", (("airflow.models.dagbundle", "DagBundleModel"),)),
    ("logs", (("airflow.models.log", "Log"),)),
    ("variables", (("airflow.models.variable", "Variable"),)),
    ("connections", (("airflow.models.connection", "Connection"),)),
)

# Requesting a key group also clears the value groups, whose rows reference the
# key group's rows and would otherwise be orphaned without foreign-key cascades.
_IMPLIED: dict[str, tuple[str, ...]] = {
    "bundles": ("dags",),
    "dags": ("serialized_dags", "runs"),
    "serialized_dags": ("runs",),
    "runs": ("deadlines", "task_instances"),
    "task_instances": ("xcom",),
    "triggers": ("task_instances",),
    # `backfill` is the odd one out: unlike every other entry, its rows are
    # REFERENCED BY `runs` (`dag_run.backfill_id`), not the reverse, so clearing it
    # implies clearing `runs` first rather than the other way around.
    "backfill": ("runs",),
}

_XCOM_UNION_SPEC: ModelSpec = ("airflow.models.xcom", "XComModel")

# Present only on some certified releases; skipped where unresolvable and
# pinned per release by the compat suite. 3.4 replaced `TaskMap` and
# `TaskInstanceHistory` with per-attempt storage (split XCom and rendered-field
# tables, dynamic regions).
_OPTIONAL_SPECS: frozenset[ModelSpec] = frozenset(
    {
        ("airflow.models.xcom", "XComModelV1"),
        ("airflow.models.xcom", "XComModelV2"),
        ("airflow.models.renderedtifields", "LegacyRenderedTaskInstanceFields"),
        ("airflow.models.taskmap", "TaskMap"),
        ("airflow.models.taskinstancehistory", "TaskInstanceHistory"),
        ("airflow.models.taskinstance", "LegacyTaskDataOwner"),
        ("airflow.models.dynamic_region", "DynamicRegion"),
        ("airflow.models.asset", "AssetPartitionDagRun"),
        ("airflow.models.asset", "PartitionedAssetKeyLog"),
        ("airflow.models.asset", "asset_trigger_association_table"),
    }
)

# The 2.x registry mirrors the 3.x group sequence exactly so shared suites and the
# `TableGroup` enum stay family-independent: `deadlines`, `backfill`, and `bundles` are
# vacuously satisfied (the tables arrived in 3.x), `assets` maps to the renamed `dataset*`
# tables, and the XCom delete target is the `BaseXCom` ORM model because 2.x `XCom`
# is a backend-resolved alias. Spike-verified on 2.9.3/2.10.5/2.11.2 (2026-08-11) and
# on 2.7.3/2.8.4 (2026-08-14, #139), where every required spec resolves unchanged and
# every `_OPTIONAL_SPECS_V2` entry is absent exactly as it is at 2.9.3;
# `dataset_alias_dataset_event_assocation_table` spells "assocation" as upstream does.
_V2_TABLE_REGISTRY: Registry = (
    ("xcom", (("airflow.models.xcom", "BaseXCom"),)),
    (
        "task_instances",
        (
            ("airflow.models.renderedtifields", "RenderedTaskInstanceFields"),
            ("airflow.models.taskreschedule", "TaskReschedule"),
            ("airflow.models.taskmap", "TaskMap"),
            ("airflow.models.taskinstancehistory", "TaskInstanceHistory"),
            ("airflow.models.taskinstance", "TaskInstance"),
        ),
    ),
    ("deadlines", ()),
    (
        "runs",
        (
            ("airflow.models.dataset", "association_table"),
            ("airflow.models.dagrun", "DagRun"),
        ),
    ),
    ("backfill", ()),
    (
        "serialized_dags",
        (
            ("airflow.models.serialized_dag", "SerializedDagModel"),
            ("airflow.models.dagcode", "DagCode"),
        ),
    ),
    (
        "assets",
        (
            ("airflow.models.dataset", "dataset_alias_dataset_event_assocation_table"),
            ("airflow.models.dataset", "association_table"),
            ("airflow.models.dataset", "DatasetDagRunQueue"),
            ("airflow.models.dataset", "DatasetEvent"),
            ("airflow.models.dataset", "TaskOutletDatasetReference"),
            ("airflow.models.dataset", "DagScheduleDatasetAliasReference"),
            ("airflow.models.dataset", "DagScheduleDatasetReference"),
            ("airflow.models.dataset", "alias_association_table"),
            ("airflow.models.dataset", "DatasetAliasModel"),
            ("airflow.models.dataset", "DatasetModel"),
        ),
    ),
    ("triggers", (("airflow.models.trigger", "Trigger"),)),
    (
        "dags",
        (
            ("airflow.models.dag", "DagTag"),
            ("airflow.models.dag", "DagOwnerAttributes"),
            ("airflow.models.dagwarning", "DagWarning"),
            ("airflow.models.dag", "DagModel"),
        ),
    ),
    ("bundles", ()),
    ("logs", (("airflow.models.log", "Log"),)),
    ("variables", (("airflow.models.variable", "Variable"),)),
    ("connections", (("airflow.models.connection", "Connection"),)),
)

# Dataset aliases and task-instance history arrived in 2.10; absent on 2.9.3 and below.
_OPTIONAL_SPECS_V2: frozenset[ModelSpec] = frozenset(
    {
        ("airflow.models.taskinstancehistory", "TaskInstanceHistory"),
        ("airflow.models.dataset", "dataset_alias_dataset_event_assocation_table"),
        ("airflow.models.dataset", "DagScheduleDatasetAliasReference"),
        ("airflow.models.dataset", "alias_association_table"),
        ("airflow.models.dataset", "DatasetAliasModel"),
    }
)

# The group-sequence equality between the two registries is pinned by
# `test_v2_registry_mirrors_the_group_sequence`, not a module-level assert
# (stripped under `python -O`).
REGISTRY_GROUPS: tuple[str, ...] = tuple(group for group, _specs in _TABLE_REGISTRY)


def _active_registry() -> tuple[Registry, frozenset[ModelSpec]]:
    """Select the table registry and optional-spec set for the installed family.

    Returns:
        tuple[Registry, frozenset[ModelSpec]] containing the family's registry and the
        specs allowed to be absent on some of its certified releases.
    """

    if resolve_capabilities().family is AirflowFamily.V2:
        return _V2_TABLE_REGISTRY, _OPTIONAL_SPECS_V2
    return _TABLE_REGISTRY, _OPTIONAL_SPECS


class DatabaseCleanupError(RuntimeError):
    """Report failure to clear the isolated Airflow metadata database."""


def create_session() -> AbstractContextManager[Session]:
    """Open Airflow's transactional metadata session context manager.

    A plain deferred-import seam, not a capability probe: ``create_session`` is
    stable across every certified release, and this wrapper only centralizes
    the runtime Airflow import behind ``_compat``.

    Returns:
        contextlib.AbstractContextManager[sqlalchemy.orm.Session] yielding a
        session that commits on clean exit and rolls back on error, exactly as
        upstream's ``create_session`` does.

    Raises:
        ImportError: Airflow is not importable in this environment.
    """

    # Deferred to preserve bootstrap safety and avoid Airflow's module import cost.
    from airflow.utils.session import create_session as airflow_create_session

    return airflow_create_session()


def get_pool_model() -> Any:
    """Resolve Airflow's ``Pool`` ORM model.

    A plain deferred-import seam, not a capability probe: the model's location
    is stable across every certified release, and this wrapper only
    centralizes the runtime Airflow import behind ``_compat``.

    Returns:
        Any containing the ``airflow.models.pool.Pool`` mapped class.

    Raises:
        ImportError: Airflow is not importable in this environment.
    """

    # Deferred to preserve bootstrap safety and avoid Airflow's module import cost.
    from airflow.models.pool import Pool

    return Pool


def implied_groups(groups: Collection[str]) -> tuple[str, ...]:
    """Expand requested groups with every transitively implied group.

    Parameters:
        groups: Collection[str] containing requested registry group names.

    Returns:
        tuple[str, ...] containing the expanded groups in registry delete order.

    Raises:
        ValueError: A requested group is not a registered group name.
    """

    invalid = sorted(set(groups) - set(REGISTRY_GROUPS))
    if invalid:
        names = ", ".join(f"`{name}`" for name in invalid)
        raise ValueError(f"Unknown table groups: {names}")
    selected: set[str] = set()
    frontier = list(groups)
    while frontier:
        group = frontier.pop()
        if group in selected:
            continue
        selected.add(group)
        frontier.extend(_IMPLIED.get(group, ()))
    return tuple(group for group in REGISTRY_GROUPS if group in selected)


def _resolve_spec(spec: ModelSpec) -> Any:
    """Resolve one registry spec to a mapped class or table.

    Parameters:
        spec: ModelSpec containing the module path and attribute name.

    Returns:
        Any containing the resolved SQLAlchemy delete target.

    Raises:
        ImportError: The module cannot be imported on this release.
        AttributeError: The attribute is absent from the module.
    """

    module_name, attribute = spec
    module = importlib.import_module(module_name)
    return getattr(module, attribute)


def clear_tables(groups: Collection[str]) -> None:
    """Delete every row of the requested groups in registry delete order.

    Deletions run in one session and commit once; default Airflow connections
    are recreated whenever the ``connections`` group is cleared.

    Parameters:
        groups: Collection[str] containing already expanded registry groups.

    Raises:
        ValueError: A requested group is not a registered group name.
        AirflowCompatibilityError: The installed Airflow cannot be certified when the
            family is resolved for registry selection.
        DatabaseCleanupError: A registry target cannot be resolved or deleted.
    """

    invalid = sorted(set(groups) - set(REGISTRY_GROUPS))
    if invalid:
        names = ", ".join(f"`{name}`" for name in invalid)
        raise ValueError(f"Unknown table groups: {names}")

    # Deferred to preserve bootstrap safety and avoid Airflow's module import cost.
    from sqlalchemy import delete
    from sqlalchemy.sql.selectable import Subquery

    requested = set(groups)
    registry, optional_specs = _active_registry()
    # Opened before the `try` so a failed Airflow import surfaces raw, exactly as the
    # previous in-function `airflow.utils.session` import did, rather than wrapped as
    # a cleanup failure.
    session_context = create_session()
    try:
        with session_context as session:
            for group, specs in registry:
                if group not in requested:
                    continue
                for spec in specs:
                    if spec in optional_specs:
                        try:
                            target = _resolve_spec(spec)
                        except (ImportError, AttributeError):
                            # Absent on this release; presence per certified
                            # release is pinned by the compat suite.
                            continue
                    else:
                        target = _resolve_spec(spec)
                    # 3.4's `XComModel` is a read-only union of the V1 and V2 tables.
                    # Any other unmapped target must fail the cleanup.
                    if spec == _XCOM_UNION_SPEC and isinstance(
                        getattr(target, "__table__", None), Subquery
                    ):
                        continue
                    # 3.4 hides archived TaskInstance attempts from ORM statements
                    # unless asked; older releases ignore the option.
                    session.execute(delete(target).execution_options(include_all_attempts=True))
            if "connections" in requested:
                _restore_default_connections(session)
    except Exception as error:
        names = ", ".join(f"`{name}`" for name in sorted(requested))
        raise DatabaseCleanupError(
            f"Could not clear Airflow metadata table groups {names}: {error}"
        ) from error


def _restore_default_connections(session: Session) -> None:
    """Recreate Airflow's default connections after clearing the table.

    Parameters:
        session: sqlalchemy.orm.Session containing the active metadata session.
    """

    # Deferred to preserve bootstrap safety and avoid Airflow's module import cost.
    from airflow.utils.db import create_default_connections

    create_default_connections(session=session)


__all__ = (
    "REGISTRY_GROUPS",
    "DatabaseCleanupError",
    "clear_tables",
    "create_session",
    "get_pool_model",
    "implied_groups",
)
