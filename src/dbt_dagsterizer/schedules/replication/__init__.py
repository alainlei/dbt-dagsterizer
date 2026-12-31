"""Replication schedules: automatically trigger replication jobs after dbt builds."""

__all__ = ["get_replication_schedules"]


def get_replication_schedules():
    """Return a list of Dagster schedule definitions for replication jobs.

    Returns an empty list when replication is disabled or no entries are enabled.
    """
    from pathlib import Path

    from ...orchestration_config import default_orchestration_path, resolve_orchestration_path
    from ...orchestration_config import load_or_create as load_orch
    from ...resources.dbt import get_dbt_project_dir
    from ...schedule_skip import parse_schedule_skip
    from .auto_config import build_auto_replication_schedule_specs
    from .factory import build_replication_schedules

    job_specs = build_auto_replication_schedule_specs()
    if not job_specs:
        return []

    dbt_project_dir = get_dbt_project_dir()
    cfg_path = resolve_orchestration_path(
        dbt_project_dir=dbt_project_dir,
        path_=Path(default_orchestration_path(dbt_project_dir=dbt_project_dir).name),
    )
    cfg = load_orch(cfg_path)
    return build_replication_schedules(
        job_specs, skip_config=parse_schedule_skip(cfg.get("schedule_skip", {}))
    )
