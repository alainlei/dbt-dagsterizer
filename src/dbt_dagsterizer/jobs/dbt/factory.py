import json
import re

import dagster as dg
from dagster import AssetKey, AssetSelection, define_asset_job
from dagster._core.definitions.unresolved_asset_job_definition import UnresolvedAssetJobDefinition

from ...assets.dbt.vars import _get_dbt_vars_for_context
from ...dbt import destinations
from ...k8s_tags import with_luban_run_k8s_config_tag
from ...partitions import get_partitions_def


def _get_partitions_def(
    partitions: str | None,
    include_current_day_partition: bool | None = None,
    include_current_hour_partition: bool | None = None,
    include_current_month_partition: bool | None = None,
    timezone: str | None = None,
):
    """Convert partition spec to PartitionsDefinition.
    
    Args:
        partitions: Partition specification ("daily", "hourly", "monthly", "unpartitioned", None, etc.)
        timezone: IANA timezone name for partition boundaries
    
    Returns:
        PartitionsDefinition or None
    
    Raises:
        ValueError: If partition spec is invalid
    """
    return get_partitions_def(
        partitions,
        include_current_day_partition=include_current_day_partition,
        include_current_hour_partition=include_current_hour_partition,
        include_current_month_partition=include_current_month_partition,
        timezone=timezone,
    )


def _build_selection(selection_spec):
    selection_type = selection_spec.get("type")
    if selection_type == "key_prefix":
        prefix = selection_spec["prefix"]
        return AssetSelection.key_prefixes(prefix)

    if selection_type == "asset_keys":
        keys = [AssetKey(path) for path in selection_spec["keys"]]
        selection = AssetSelection.assets(*keys)
        if selection_spec.get("upstream"):
            if destinations.is_destination_routing_enabled():
                # Expand each variant independently; never cross destination boundaries.
                selection = AssetSelection.assets()
                for key in keys:
                    upstream = AssetSelection.assets(key).upstream()
                    if key.path[0] in {"dbt", "dbt_mssql"}:
                        upstream &= AssetSelection.key_prefixes(key.path[0])
                    selection |= upstream
            else:
                selection = selection.upstream()
        return selection

    raise ValueError(f"Unsupported selection type: {selection_type}")


def _sanitized_name(name: str) -> str:
    return "".join([c if (c.isalnum() or c == "_") else "_" for c in name])


def _resolve_destination_cli_selections(job_spec):
    """Resolve dbt syntax on each target, then emit exact, permitted selectors."""
    from dagster_dbt.utils import select_unique_ids

    command = job_spec.get("command", "build")
    if command not in {"build", "run", "test", "seed", "snapshot", "compile"}:
        raise ValueError(f"Routed dbt CLI job '{job_spec['name']}' cannot safely run command '{command}'")
    select = job_spec.get("select")
    exclude = job_spec.get("exclude", "")
    if not isinstance(select, str) or not select.strip() or not isinstance(exclude, str):
        raise ValueError(f"Routed dbt CLI job '{job_spec['name']}' requires a non-empty select expression")

    selections = []
    for binding in destinations.get_destination_catalog().bindings.values():
        try:
            selected = select_unique_ids(
                select=select, exclude=exclude, selector="", project=None, manifest_json=binding.manifest
            ) & binding.selected_unique_ids
            if not selected:
                continue
            selectors = []
            for unique_id in sorted(selected):
                node = binding.manifest["nodes"][unique_id]
                fqn = ".".join(node.get("fqn") or [])
                resource_type = node.get("resource_type")
                if not fqn or not re.fullmatch(r"[A-Za-z0-9_.-]+", fqn) or resource_type not in {
                    "model", "seed", "snapshot"
                }:
                    raise ValueError(f"Cannot safely select dbt node '{unique_id}' by FQN")
                selectors.append(f"fqn:{fqn},resource_type:{resource_type}")
            exact_select = " ".join(selectors)
            resolved = select_unique_ids(
                select=exact_select, exclude="", selector="", project=None, manifest_json=binding.manifest
            )
            executable_ids = {
                uid for uid in resolved
                if binding.manifest.get("nodes", {}).get(uid, {}).get("resource_type") in {"model", "seed", "snapshot"}
            }
            if executable_ids != set(selected):
                raise ValueError("Exact selectors would select additional or missing dbt resources")
        except Exception as exc:
            raise ValueError(
                f"Cannot safely resolve dbt CLI job '{job_spec['name']}' for {binding.destination}: {exc}"
            ) from exc
        selections.append((binding, exact_select))
    if not selections:
        raise ValueError(f"dbt CLI job '{job_spec['name']}' selects no permitted destination models")
    return selections


def destination_job_selection(job, destination: str) -> AssetSelection | None:
    """Restrict asset sensor requests, or reject CLI jobs that cannot be subsetted."""
    prefix = "dbt" if destination == "starrocks" else "dbt_mssql"
    if isinstance(job, UnresolvedAssetJobDefinition):
        return job.selection & AssetSelection.key_prefixes(prefix)
    asset_keys = job.asset_layer.executable_asset_keys
    if asset_keys:
        return AssetSelection.assets(*[key for key in asset_keys if key.path[0] == prefix])
    dbt_resources = job.required_resource_keys & {"dbt", "dbt_mssql"}
    if dbt_resources != {prefix}:
        raise ValueError(
            f"Sensor for {destination} cannot safely target mixed or other-destination CLI job '{job.name}'; "
            "use an asset job or a single-destination CLI job"
        )
    return None


def resolve_sensor_asset_selection(selection, context):
    if selection is None:
        return None
    return sorted(selection.resolve(context.repository_def.asset_graph), key=lambda key: key.path)


def _build_dbt_cli_job(
    job_spec,
    include_current_day_partition=None,
    include_current_hour_partition=None,
    include_current_month_partition=None,
    timezone=None,
):
    job_name = job_spec["name"]
    command = job_spec.get("command", "build")
    select = job_spec["select"]
    vars_dict = job_spec.get("vars") or {}
    partitions = job_spec.get("partitions", "daily")
    partitions_def = _get_partitions_def(
        partitions,
        include_current_day_partition=include_current_day_partition,
        include_current_hour_partition=include_current_hour_partition,
        include_current_month_partition=include_current_month_partition,
        timezone=timezone,
    )
    routed = destinations.is_destination_routing_enabled()
    selections = _resolve_destination_cli_selections(job_spec) if routed else [(None, select)]

    def _make_op(binding, resolved_select):
        suffix = f"_{binding.destination}" if binding is not None else ""
        op_name = _sanitized_name(f"run_{job_name}{suffix}")
        resource_key = binding.resource_key if binding is not None else "dbt"

        @dg.op(name=op_name, required_resource_keys={resource_key})
        def _run(context):
            partition_vars = _get_dbt_vars_for_context(context) or {}
            combined_vars = {**partition_vars, **vars_dict}
            args = [command, "--select", resolved_select]
            if binding is not None:
                args += ["--target", binding.target, "--indirect-selection", "cautious"]
            if combined_vars:
                args += ["--vars", json.dumps(combined_vars)]
            # DbtCliResource owns the invocation-isolated artifact directory.
            invocation = getattr(context.resources, resource_key).cli(args, context=context)
            for event in invocation.stream_raw_events():
                context.log.info(str(event))
            invocation.wait()

        return _run

    ops = [_make_op(binding, resolved_select) for binding, resolved_select in selections]

    @dg.job(
        name=job_name,
        partitions_def=partitions_def,
        tags=with_luban_run_k8s_config_tag(job_spec.get("tags")),
    )
    def _job():
        for run_op in ops:
            run_op()

    return _job


def build_dbt_asset_jobs(
    job_specs,
    include_current_day_partition: bool | None = None,
    include_current_hour_partition: bool | None = None,
    include_current_month_partition: bool | None = None,
    timezone: str | None = None,
):
    duplicated = set()
    seen = set()
    for spec in job_specs:
        name = spec.get("name")
        if not name:
            continue
        if name in seen:
            duplicated.add(name)
        else:
            seen.add(name)
    if duplicated:
        raise ValueError(f"Duplicate dbt job names: {sorted(duplicated)}")

    jobs_by_name = {}
    for job_spec in job_specs:
        job_type = job_spec.get("type", "asset")
        name = job_spec["name"]
        if job_type == "asset":
            selection = _build_selection(job_spec["selection"])
            jobs_by_name[name] = define_asset_job(
                name=name,
                selection=selection,
                tags=with_luban_run_k8s_config_tag(job_spec.get("tags")),
            )
        elif job_type == "dbt_cli":
            jobs_by_name[name] = _build_dbt_cli_job(
                job_spec,
                include_current_day_partition=include_current_day_partition,
                include_current_hour_partition=include_current_hour_partition,
                include_current_month_partition=include_current_month_partition,
                timezone=timezone,
            )
        else:
            raise ValueError(f"Unsupported job type: {job_type}")

    return jobs_by_name
