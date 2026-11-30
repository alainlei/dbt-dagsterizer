def get_assets():
    from .dbt.assets import get_dbt_assets
    from .python_jobs.auto_config import build_auto_python_job_specs
    from .python_jobs.factory import build_python_job_assets
    from .replication import get_replication_assets
    from .sources.automation import (
        load_filtered_observable_sources,
        load_unobserved_source_specs,
    )
    from .sources.factory import (
        build_observable_source_assets,
        build_unobserved_source_assets,
    )
    from .ssrs.auto_config import build_auto_ssrs_report_specs
    from .ssrs.factory import build_ssrs_report_assets
    from .version_info import build_version_info_asset

    dbt_assets = get_dbt_assets()

    observable_source_assets = build_observable_source_assets(
        dbt_assets=dbt_assets,
        source_specs=load_filtered_observable_sources(),
    )
    unobserved_source_assets = build_unobserved_source_assets(
        specs=load_unobserved_source_specs(),
    )
    ssrs_report_assets = build_ssrs_report_assets(specs=build_auto_ssrs_report_specs())
    python_job_assets = build_python_job_assets(specs=build_auto_python_job_specs())
    replication_assets = get_replication_assets()

    return (
        [build_version_info_asset()]
        + (
        (dbt_assets if isinstance(dbt_assets, list) else [dbt_assets])
       
        + observable_source_assets
        + unobserved_source_assets
        + replication_assets
    )
        + ssrs_report_assets
        + python_job_assets
    )
