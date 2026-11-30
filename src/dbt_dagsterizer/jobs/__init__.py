def get_jobs():
    from .dbt.jobs import get_dbt_jobs
    from .python_jobs.auto_config import build_auto_python_job_job_specs
    from .python_jobs.factory import build_python_job_jobs
    from .replication import get_replication_jobs
    from .sources.jobs import get_observe_sources_jobs

    jobs = [*get_dbt_jobs()]
    jobs.extend(get_observe_sources_jobs())
    jobs.extend(get_replication_jobs())
    jobs.extend(build_python_job_jobs(build_auto_python_job_job_specs()))
    return jobs
