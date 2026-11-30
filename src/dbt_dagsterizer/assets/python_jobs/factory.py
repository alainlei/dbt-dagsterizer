"""Build Dagster ``@asset`` definitions for configured python jobs.

Each asset depends on its upstream dbt model asset via ``deps`` (never ``ins``:
``@dbt_assets`` produce materialization events, not file outputs) and, when
enabled, auto-materializes with an eager condition right after the model
materializes.
"""
from __future__ import annotations

import dagster as dg

from ..automation import unpartitioned_downstream_eager_condition
from .auto_config import ASSET_KEY_PREFIX, sanitized_group
from .runner import run_python_job


def build_python_job_assets(*, specs: list[dict]) -> list[dg.AssetsDefinition]:
    """Build one python-job asset per spec."""
    if not specs:
        return []

    def make_asset(spec: dict) -> dg.AssetsDefinition:
        upstream_asset_key = dg.AssetKey(spec["upstream_relation"])
        enabled = bool(spec.get("enabled", True))
        automation_condition = unpartitioned_downstream_eager_condition() if enabled else None
        description = spec.get("description") or (
            f"Run '{spec['callable']}' after dbt model '{spec['model']}' materializes."
        )

        @dg.asset(
            key=dg.AssetKey([ASSET_KEY_PREFIX, spec["asset_name"]]),
            deps=[upstream_asset_key],
            group_name=sanitized_group(spec["group"]),
            automation_condition=automation_condition,
            required_resource_keys=set(spec.get("resources") or ()),
            description=description,
        )
        def _python_job_asset(context):
            return run_python_job(context=context, spec=spec)

        return _python_job_asset

    return [make_asset(spec) for spec in specs]
