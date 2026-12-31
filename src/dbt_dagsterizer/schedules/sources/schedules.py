import os
from pathlib import Path

from dagster import DefaultScheduleStatus, ScheduleDefinition

from ...orchestration_config import (
    default_orchestration_path,
    normalize_timezone,
    resolve_orchestration_path,
)
from ...orchestration_config import (
    load_or_create as load_orch,
)
from ...resources.dbt import get_dbt_project_dir
from ...schedule_skip import build_should_execute, parse_schedule_skip


def _get_schedule_settings():
    cfg = {}
    execution_timezone = "UTC"
    try:
        dbt_project_dir = get_dbt_project_dir()
        cfg_path = resolve_orchestration_path(
            dbt_project_dir=dbt_project_dir,
            path_=Path(default_orchestration_path(dbt_project_dir=dbt_project_dir).name),
        )
        cfg = load_orch(cfg_path)
        execution_timezone = normalize_timezone(cfg.get("timezone"), default="UTC")
    except Exception:
        pass
    return execution_timezone, parse_schedule_skip(cfg.get("schedule_skip", {}))


def get_observe_sources_schedules():
    from ...assets.sources.automation import load_filtered_observable_sources
    from ...jobs.sources.jobs import observe_job_names, resolve_observe_batch_size

    batch_size = resolve_observe_batch_size()
    job_names = observe_job_names(
        asset_count=len(load_filtered_observable_sources()),
        batch_size=batch_size,
    )
    if not job_names:
        return []

    cron_schedule = os.getenv("LUBAN_OBSERVE_SOURCES_CRON", "*/5 * * * *")
    execution_timezone, skip_config = _get_schedule_settings()
    schedules = []
    for i, job_name in enumerate(job_names, start=1):
        name = (
            "observe_sources_schedule"
            if len(job_names) == 1
            else f"observe_sources_schedule_{i}"
        )
        schedules.append(
            ScheduleDefinition(
                name=name,
                cron_schedule=cron_schedule,
                job_name=job_name,
                default_status=DefaultScheduleStatus.RUNNING,
                execution_timezone=execution_timezone,
                should_execute=build_should_execute(
                    skip_config.policy_for(name), execution_timezone
                ),
            )
        )
    return schedules
