"""Replication jobs: one ``define_asset_job`` per replication asset."""

__all__ = ["get_replication_jobs", "get_replication_jobs_by_name"]

_replication_jobs = None
_replication_jobs_by_name = None


def get_replication_jobs():
    """Return a list of Dagster job definitions for replication.

    Returns an empty list when replication is disabled or no entries are enabled.
    """
    global _replication_jobs
    from ...dbt.destinations import get_definition_cache
    from .auto_config import build_auto_replication_job_specs
    from .factory import build_replication_jobs

    cache = get_definition_cache()
    jobs = cache.get("replication_jobs") if cache is not None else _replication_jobs
    if jobs is None:
        specs = build_auto_replication_job_specs()
        jobs = build_replication_jobs(specs) if specs else []
        if cache is not None:
            cache["replication_jobs"] = jobs
        else:
            _replication_jobs = jobs
    return jobs


def get_replication_jobs_by_name():
    """Return a dict mapping job names to job definitions."""
    global _replication_jobs_by_name
    from ...dbt.destinations import get_definition_cache

    if get_definition_cache() is not None:
        return {job.name: job for job in get_replication_jobs()}
    if _replication_jobs_by_name is None:
        _replication_jobs_by_name = {job.name: job for job in get_replication_jobs()}
    return _replication_jobs_by_name
