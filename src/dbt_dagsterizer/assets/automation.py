"""Shared automation-condition helpers for assets that depend on dbt models."""
from __future__ import annotations

import dagster as dg


def unpartitioned_downstream_eager_condition() -> dg.AutomationCondition:
    """Eager condition tolerant of partitioned upstream dbt models.

    The downstream asset is unpartitioned while its upstream dbt model may be
    daily/hourly/monthly-partitioned, so the asset depends on every upstream
    partition.  Stock ``eager()`` gates on ``~any_deps_missing()``, which stays
    true forever when historical partitions were never materialized and thus
    never triggers the downstream asset.  Scoping the missing check to the
    latest time window lets it fire after each successful upstream partition
    materialization.
    """
    return dg.AutomationCondition.eager().replace(
        "any_deps_missing",
        dg.AutomationCondition.any_deps_match(
            dg.AutomationCondition.missing() & dg.AutomationCondition.in_latest_time_window()
        ).with_label("any_deps_missing_in_latest_time_window"),
    )
