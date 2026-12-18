from ...dbt import destinations
from ...jobs.dbt.jobs import get_dbt_jobs_by_name
from ..dbt_config import DBT_SCHEDULE_SPECS
from .auto_config import build_auto_dbt_schedule_specs
from .factory import build_dbt_schedules

_dbt_schedules = None


def get_dbt_schedules():
    global _dbt_schedules
    cache = destinations.get_definition_cache()
    cached = cache.get("dbt_schedules") if cache is not None else _dbt_schedules
    if cached is None:
        cached = build_dbt_schedules(
            build_auto_dbt_schedule_specs() + DBT_SCHEDULE_SPECS,
            get_dbt_jobs_by_name(),
        )
        if cache is not None:
            cache["dbt_schedules"] = cached
        else:
            _dbt_schedules = cached
    return cached
