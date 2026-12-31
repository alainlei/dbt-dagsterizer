from pathlib import Path

from ...dbt import destinations
from ...jobs.dbt.jobs import get_dbt_jobs_by_name
from ...orchestration_config import default_orchestration_path, resolve_orchestration_path
from ...orchestration_config import load_or_create as load_orch
from ...resources.dbt import get_dbt_project_dir
from ...schedule_skip import parse_schedule_skip
from ..dbt_config import DBT_SCHEDULE_SPECS
from .auto_config import build_auto_dbt_schedule_specs
from .factory import build_dbt_schedules

_dbt_schedules = None


def get_dbt_schedules():
    global _dbt_schedules
    cache = destinations.get_definition_cache()
    cached = cache.get("dbt_schedules") if cache is not None else _dbt_schedules
    if cached is None:
        dbt_project_dir = get_dbt_project_dir()
        cfg_path = resolve_orchestration_path(
            dbt_project_dir=dbt_project_dir,
            path_=Path(default_orchestration_path(dbt_project_dir=dbt_project_dir).name),
        )
        cfg = load_orch(cfg_path)
        cached = build_dbt_schedules(
            build_auto_dbt_schedule_specs() + DBT_SCHEDULE_SPECS,
            get_dbt_jobs_by_name(),
            skip_config=parse_schedule_skip(cfg.get("schedule_skip", {})),
        )
        if cache is not None:
            cache["dbt_schedules"] = cached
        else:
            _dbt_schedules = cached
    return cached
