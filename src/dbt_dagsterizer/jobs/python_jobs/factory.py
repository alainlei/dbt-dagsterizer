"""Build Dagster ``define_asset_job`` definitions for python jobs."""
from __future__ import annotations

from dagster import AssetKey, AssetSelection, define_asset_job

from ...assets.python_jobs.auto_config import ASSET_KEY_PREFIX
from ...k8s_tags import with_luban_run_k8s_config_tag


def build_python_job_jobs(job_specs: list[dict]) -> list:
    """Build one ``define_asset_job`` per python-job spec."""
    if not job_specs:
        return []

    jobs: list = []
    for spec in job_specs:
        jobs.append(
            define_asset_job(
                name=spec["name"],
                selection=AssetSelection.assets(AssetKey([ASSET_KEY_PREFIX, spec["asset_name"]])),
                tags=with_luban_run_k8s_config_tag(None),
            )
        )

    return jobs
