"""Build python-job specs from the ``python_jobs`` section of dagsterization.yml.

Using the section also makes ``dbt_project/python`` importable, so a callable may be
declared as ``<module>.<function>`` against a file in that directory.  The directory is
restored in whichever process executes the callable, not only the one that loaded the
code location.
"""
from __future__ import annotations

import re
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from ...dbt import destinations
from ...dbt.manifest import iter_models, load_manifest
from ...orchestration_config import (
    PYTHON_JOB_DEFAULT_GROUP,
    default_orchestration_path,
    python_job_asset_name,
    resolve_orchestration_path,
    validate_callable_path,
)
from ...orchestration_config import (
    load_or_create as load_orch,
)
from ...resources import RESOURCE_KEYS
from ...resources.dbt import get_dbt_project_dir
from ..dbt.translator import relation_asset_key_path

ASSET_KEY_PREFIX = PYTHON_JOB_DEFAULT_GROUP


def sanitized_group(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", name)


def _append_dir_to_sys_path(directory: Path) -> str | None:
    """Append an existing directory to ``sys.path`` exactly once."""
    if not directory.is_dir():
        return None

    resolved = str(directory.resolve())
    if resolved not in sys.path:
        sys.path.append(resolved)
    return resolved


def register_dbt_python_path(*, dbt_project_dir: Path) -> str | None:
    """Append ``<dbt_project_dir>/python`` to ``sys.path`` so callables can live there.

    dbt keeps python-model helpers under ``dbt_project/python``, but python-job
    callables execute in a Dagster process rather than the dbt subprocess, so the
    directory has to be added explicitly before a bare ``callable: <module>.<fn>``
    resolves.

    The entry is *appended*, never prepended: an installed dependency or a module of
    the code-location package keeps priority, so a stray ``api.py`` in the dbt project
    cannot shadow a real package.  Repeated calls stay idempotent, because the spec
    builder runs once for assets and once for jobs.  Returns the directory when it
    exists, or ``None`` when it does not.
    """
    return _append_dir_to_sys_path(dbt_project_dir / "python")


def ensure_spec_python_dir_on_path(spec: Mapping[str, Any]) -> str | None:
    """Re-append the recorded ``dbt_project/python`` directory at execution time.

    A run can execute in a process that never imported the code-location module, in
    which case the load-time append is absent there.  Re-adding it from the spec keeps
    ``dbt_project/python`` callables resolvable in the run process, and lets a python
    directory created after code-location load work without a restart.
    """
    recorded = spec.get("dbt_python_dir")
    if not isinstance(recorded, str) or not recorded:
        return None
    return _append_dir_to_sys_path(Path(recorded))


def build_auto_python_job_specs() -> list[dict]:
    """One spec per ``python_jobs`` entry, resolved against the dbt manifest.

    Returns an empty list, without touching the dbt manifest and without extending
    ``sys.path``, when the section is absent or empty.  Once the section is used,
    ``dbt_project/python`` becomes importable, and each spec records the directory so
    the runner can restore it in the process that actually executes the callable.
    """
    dbt_project_dir = get_dbt_project_dir()
    cfg_path = resolve_orchestration_path(
        dbt_project_dir=dbt_project_dir,
        path_=Path(default_orchestration_path(dbt_project_dir=dbt_project_dir).name),
    )
    cfg = load_orch(cfg_path)

    specs: list[dict] = []
    seen_names: set[str] = set()
    seen_asset_names: set[str] = set()
    entries = cfg.get("python_jobs")
    if not isinstance(entries, list) or not entries:
        return specs

    dbt_python_dir = register_dbt_python_path(dbt_project_dir=dbt_project_dir)

    if destinations.is_destination_routing_enabled():
        catalog = destinations.get_destination_catalog()
        existing_models = catalog.model_names
        # A single-model consumer waits for StarRocks when available, not both outputs.
        model_relations = {model: catalog.preferred_model_key(model) for model in existing_models}
    else:
        models = list(iter_models(load_manifest()))
        existing_models = {m.name for m in models}
        model_relations = {
            m.name: relation_asset_key_path(database=m.database, schema=m.schema, identifier=m.identifier)
            for m in models
        }

    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        name = entry.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("python_jobs entry requires a non-empty 'name'")
        name = name.strip()
        if name in seen_names:
            raise ValueError(f"Duplicate python_jobs name '{name}'")
        seen_names.add(name)

        asset_name = python_job_asset_name(name)
        if asset_name in seen_asset_names:
            raise ValueError(f"python_jobs name '{name}' collides with an existing job after sanitization")
        seen_asset_names.add(asset_name)

        model = entry.get("model")
        if not isinstance(model, str) or not model.strip():
            raise ValueError(f"python_jobs '{name}' requires a non-empty 'model'")
        model = model.strip()
        if model not in existing_models:
            raise ValueError(f"python_jobs '{name}' references missing dbt model '{model}'")

        raw_callable = entry.get("callable")
        if not isinstance(raw_callable, str):
            raise ValueError(f"python_jobs '{name}' requires a 'callable' dotted path")
        try:
            callable_path = validate_callable_path(raw_callable)
        except ValueError as exc:
            raise ValueError(f"python_jobs '{name}': {exc}") from exc

        resources = entry.get("resources")
        resource_keys: list[str] = []
        if resources is not None:
            if not isinstance(resources, list) or not all(isinstance(r, str) and r.strip() for r in resources):
                raise ValueError(f"python_jobs '{name}'.resources must be a list of resource names")
            resource_keys = sorted({r.strip() for r in resources})
            unknown = sorted(set(resource_keys) - set(RESOURCE_KEYS))
            if unknown:
                raise ValueError(
                    f"python_jobs '{name}' references unknown resources {unknown}; "
                    f"available resources are {sorted(RESOURCE_KEYS)}"
                )

        kwargs = entry.get("kwargs")
        if kwargs is not None and not isinstance(kwargs, Mapping):
            raise ValueError(f"python_jobs '{name}'.kwargs must be a mapping")

        raw_group = entry.get("group")
        group_name = raw_group.strip() if isinstance(raw_group, str) and raw_group.strip() else PYTHON_JOB_DEFAULT_GROUP

        raw_description = entry.get("description")
        description = raw_description.strip() if isinstance(raw_description, str) and raw_description.strip() else None

        specs.append(
            {
                "name": name,
                "asset_name": asset_name,
                "model": model,
                "upstream_relation": model_relations[model],
                "callable": callable_path,
                "dbt_python_dir": dbt_python_dir,
                "group": sanitized_group(group_name),
                "description": description,
                "resources": resource_keys,
                "kwargs": dict(kwargs) if kwargs else {},
                "enabled": bool(entry.get("enabled", True)),
            }
        )

    return sorted(specs, key=lambda s: str(s.get("name", "")))
