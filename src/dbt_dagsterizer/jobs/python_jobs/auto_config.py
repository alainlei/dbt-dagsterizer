"""Auto-configuration for python jobs.

Reuses the asset specs from ``assets.python_jobs.auto_config`` so the job
selection always matches the generated asset.
"""
from __future__ import annotations

from ...assets.python_jobs.auto_config import build_auto_python_job_specs


def build_auto_python_job_job_specs() -> list[dict]:
    """Build python-job job specs from dagsterization.yml."""
    job_specs: list[dict] = []
    for spec in build_auto_python_job_specs():
        job_specs.append(
            {
                # `_job` suffix keeps the name distinct from the asset and from
                # Dagster's implicit __ASSET_JOB.
                "name": f"{spec['asset_name']}_job",
                "asset_name": spec["asset_name"],
            }
        )
    return job_specs
