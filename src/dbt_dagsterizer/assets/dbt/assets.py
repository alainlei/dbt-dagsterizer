import json
import os
from pathlib import Path

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets
from dagster_dbt.errors import DagsterDbtCliRuntimeError

from ...dbt.destinations import (
    get_definition_cache,
    get_destination_catalog,
    is_destination_routing_enabled,
)
from ...dbt.row_counts import get_row_counts_from_starrocks
from ...dbt.run_results import (
    add_run_results_telemetry,
    get_row_counts_by_unique_id,
    parse_run_results,
)
from ...orchestration_config import (
    default_orchestration_path,
    resolve_orchestration_path,
)
from ...orchestration_config import (
    index as index_orch,
)
from ...orchestration_config import (
    load_or_create as load_orch,
)
from ...otel import (
    otel_dagster_transaction_info,
    otel_record_exception,
    otel_span,
    otel_transaction_span,
)
from ...partitions import (
    get_daily_partitions_def,
    get_hourly_partitions_def,
    get_monthly_partitions_def,
)
from ...resources.dbt import get_dbt_project_dir
from ...resources.starrocks import make_starrocks_resource
from ..sources.automation import (
    load_external_source_names,
    load_filtered_observable_sources,
    load_unobserved_source_key_paths,
)
from .prepare import prepare_manifest_if_missing
from .translator import LubanDagsterDbtTranslator
from .vars import _get_dbt_vars_for_context

_dbt_assets_def = None


def _emit_partition_row_counts(
    context,
    dbt_project_dir: Path,
    translator,
    run_results_json,
    manifest: dict | None = None,
    destination: str = "starrocks",
):
    """Emit AssetObservation events with row count metadata for partitioned assets.
    
    Primary source: Query StarRocks directly for accurate row counts
    Fallback source: Extract from dbt run_results.json adapter_response
    """
    manifest_path = dbt_project_dir / "target" / "manifest.json"

    # partition_row_counts = {}
    affected_row_counts = {}
    
    # Get affected row counts from run_results_json
    try:
        run_results = parse_run_results(run_results_json, True)
    except Exception as e:
        context.log.warning(f"Row counts: Failed to load run_results_json: {e}")
        return
    
    affected_row_counts = get_row_counts_by_unique_id(run_results)
    if not affected_row_counts:
        context.log.warning("Row counts: No rows_affected found in run_results_json")
        if run_results:
            context.log.info(f"Row counts: Sample result keys - {list(run_results[0].__dict__.keys()) if hasattr(run_results[0], '__dict__') else 'N/A'}")
        return
    
    # Get partition information
    partition_key = None
    try:
        partition_key = context.partition_key
    except Exception:
        context.log.info("Row counts: No partition_key (non-partitioned run)")
        pass
    
    if manifest is None:
        if not manifest_path.exists():
            context.log.warning(f"Row counts: manifest.json not found at {manifest_path}")
            return
        try:
            with open(manifest_path, "r", encoding="utf-8") as f:
                manifest = json.load(f)
        except Exception as e:
            context.log.warning(f"Row counts: Failed to load manifest.json: {e}")
            return
    
    nodes = manifest.get("nodes", {})
    
    # Emit observations for each asset with row count
    for unique_id, affected_row_count in affected_row_counts.items():
        if destination == "mssql" and affected_row_count < 0:
            continue
        node = nodes.get(unique_id)
        total_row_count = -1

        if not node:
            context.log.warning(f"Row counts: Node {unique_id} not found in manifest")
            continue
        
        # Build AssetKey using the translator
        try:
            asset_key = translator.get_asset_key(node)
        except Exception as e:
            context.log.warning(f"Row counts: Failed to build AssetKey for {unique_id}: {e}")
            continue
        
        # Build metadata with row count
        metadata = {
            "last_run_affected_row_count": dg.MetadataValue.int(affected_row_count),
        }

        if destination == "starrocks":
            try:
                starrocks_client = make_starrocks_resource()
                total_row_count = get_row_counts_from_starrocks(client=starrocks_client, node=node)
            except Exception as e:
                context.log.warning(f"Row counts: Failed to query StarRocks: {e}")
            
        # Emit AssetObservation event with metadata
        yield dg.AssetObservation(
            asset_key=asset_key,
            metadata=metadata,
            partition=partition_key,
        )

        if total_row_count >= 0:
            metadata_total = {
                "dagster/row_count": dg.MetadataValue.int(total_row_count),
            }

            yield dg.AssetObservation(
                asset_key=asset_key,
                metadata=metadata_total,
                partition=partition_key,
            )
        

def _should_retry_dbt_cli_error(*, message: str, retry_number: int) -> bool:
    message = (message or "").lower()
    return "already exists" in message and retry_number < 1


def get_dbt_assets():
    global _dbt_assets_def
    cache = get_definition_cache()
    if cache is not None and "dbt_assets" in cache:
        return cache["dbt_assets"]
    routing = is_destination_routing_enabled()
    if cache is None and not routing and _dbt_assets_def is not None:
        return _dbt_assets_def
    result = _build_destination_assets() if routing else _build_legacy_assets()
    if cache is not None:
        cache["dbt_assets"] = result
    elif not routing:
        _dbt_assets_def = result
    return result


def _build_legacy_assets():
    dbt_project_dir = get_dbt_project_dir()
    dbt_target = os.getenv("DBT_TARGET") or os.getenv("LUBAN_DEFAULT_DBT_TARGET") or "development"
    dbt_project = DbtProject(
        project_dir=dbt_project_dir,
        target=dbt_target,
        packaged_project_dir=dbt_project_dir,
    )

    prepare_manifest_if_missing()
    automation_observable_tables = {
        spec["table"] for spec in load_filtered_observable_sources() if spec.get("table")
    }
    unobserved_source_keys = [
        dg.AssetKey(path) for path in load_unobserved_source_key_paths()
    ]

    orch_cfg_path = resolve_orchestration_path(
        dbt_project_dir=dbt_project_dir,
        path_=Path(default_orchestration_path(dbt_project_dir=dbt_project_dir).name),
    )
    orch_cfg = load_orch(orch_cfg_path)
    orch_index = index_orch(orch_cfg)

    # Get daily partitions definition only if there are daily-partitioned models
    has_daily_partitions = any(
        ptype == "daily" for ptype in orch_index.partitions_by_model.values()
    )
    daily_partitions_def = (
        get_daily_partitions_def(
            include_current_day_partition=orch_index.daily_include_current_day_partition,
            timezone=orch_index.timezone,
        )
        if has_daily_partitions
        else None
    )

    # Get hourly partitions definition only if there are hourly-partitioned models
    has_hourly_partitions = any(
        ptype == "hourly" for ptype in orch_index.partitions_by_model.values()
    )
    hourly_partitions_def = (
        get_hourly_partitions_def(
            include_current_hour_partition=orch_index.hourly_include_current_hour_partition,
            timezone=orch_index.timezone,
        )
        if has_hourly_partitions
        else None
    )

    # Get monthly partitions definition only if there are monthly-partitioned models
    has_monthly_partitions = any(
        ptype == "monthly" for ptype in orch_index.partitions_by_model.values()
    )
    monthly_partitions_def = (
        get_monthly_partitions_def(
            include_current_month_partition=orch_index.monthly_include_current_month_partition,
            timezone=orch_index.timezone,
        )
        if has_monthly_partitions
        else None
    )

    translator = LubanDagsterDbtTranslator(
        daily_partitions_def=daily_partitions_def,
        hourly_partitions_def=hourly_partitions_def,
        monthly_partitions_def=monthly_partitions_def,
        automation_observable_tables=automation_observable_tables,
        partitions_by_model=orch_index.partitions_by_model,
        unobserved_source_keys=unobserved_source_keys,
    )

    dbt_assets_kwargs = {
        "manifest": dbt_project.manifest_path,
        "dagster_dbt_translator": translator,
    }
    external_source_pairs = load_external_source_names()
    if external_source_pairs:
        exclude_parts = [
            f"source:{src}.{name}"
            for src, name in sorted(external_source_pairs)
        ]
        dbt_assets_kwargs["exclude"] = " ".join(exclude_parts)

    @dbt_assets(**dbt_assets_kwargs)
    def _dbt_assets(context, dbt: DbtCliResource):
        retry_number = int(getattr(context, "retry_number", 0) or 0)
        tx_span_name, _, tx_attrs = otel_dagster_transaction_info(context)
        tx_attrs["dagster.retry_number"] = retry_number
        with otel_transaction_span(tx_span_name, attributes=tx_attrs):
            with otel_span("dbt.vars"):
                dbt_vars = _get_dbt_vars_for_context(context)
            dbt_args = ["build"]
            if dbt_vars:
                dbt_args += ["--vars", json.dumps(dbt_vars)]
            with otel_span(
                "dbt.cli",
                attributes={
                    "dbt.command": dbt_args[0] if dbt_args else "",
                    "dbt.target": dbt_target,
                },
            ) as span:
                try:
                    # Process dbt stream - this yields proper Dagster events
                    dbt_invocation = dbt.cli(dbt_args, context=context)
                    yield from dbt_invocation.stream()
                except DagsterDbtCliRuntimeError as e:
                    otel_record_exception(span, e)
                    if _should_retry_dbt_cli_error(message=str(e), retry_number=retry_number):
                        context.log.warning(
                            "dbt invocation failed with 'already exists'; requesting a retry"
                        )
                        raise dg.RetryRequested(seconds_to_wait=2) from e
                    raise
                
                # After dbt stream completes, emit row count metadata
                # Add run results telemetry
                add_run_results_telemetry(
                    run_results_path=dbt_invocation.target_path / "run_results.json",
                    manifest_path=dbt_invocation.target_path / "manifest.json",
                    parent_span_attributes={
                        "dbt.target": dbt_target,
                    },
                )
                
                # Emit row count observations with partition context
                yield from _emit_partition_row_counts(
                    context=context,
                    dbt_project_dir=dbt_project_dir,
                    translator=translator,
                    run_results_json=dbt_invocation.get_artifact('run_results.json'),
                    manifest=dbt_invocation.get_artifact('manifest.json'),
                )

    return _dbt_assets


def _build_destination_assets():
    catalog = get_destination_catalog()
    project_dir = get_dbt_project_dir()
    config = index_orch(load_orch(default_orchestration_path(dbt_project_dir=project_dir)))
    from ...partitions import get_partitions_def

    definitions = []
    for destination, binding in catalog.bindings.items():
        partitions = {
            kind: get_partitions_def(
                kind,
                include_current_day_partition=config.daily_include_current_day_partition,
                include_current_hour_partition=config.hourly_include_current_hour_partition,
                include_current_month_partition=config.monthly_include_current_month_partition,
                timezone=config.timezone,
            )
            for kind in set(config.partitions_by_model.values())
        }
        translator = LubanDagsterDbtTranslator(
            daily_partitions_def=partitions.get("daily"),
            hourly_partitions_def=partitions.get("hourly"),
            monthly_partitions_def=partitions.get("monthly"),
            partitions_by_model=config.partitions_by_model,
            automation_observable_tables={s["table"] for s in load_filtered_observable_sources()} if destination == "starrocks" else set(),
            unobserved_source_keys=[dg.AssetKey(k) for k in load_unobserved_source_key_paths(destination=destination)],
            destination=destination,
        )
        grouped = {}
        for uid in sorted(binding.selected_unique_ids):
            props = binding.manifest["nodes"][uid]
            kind = config.partitions_by_model.get(props.get("name"))
            kind = kind if kind in {"daily", "hourly", "monthly"} else "unpartitioned"
            grouped.setdefault(kind, []).append(uid)
        for kind, selected in grouped.items():
            definitions.append(_destination_assets_definition(binding, translator, kind, selected))
    return definitions


def _destination_assets_definition(binding, translator, partition_type, selected):
    select = " ".join("fqn:" + ".".join(binding.manifest["nodes"][uid]["fqn"]) for uid in selected)

    @dbt_assets(
        manifest=binding.manifest,
        select=select,
        name=f"dbt_{binding.destination}_{partition_type}",
        dagster_dbt_translator=translator,
        required_resource_keys={binding.resource_key},
    )
    def destination_assets(context):
        resource = getattr(context.resources, binding.resource_key)
        yield from _execute_destination_assets(context, resource, binding, translator)

    return destination_assets


def _execute_destination_assets(context, resource, binding, translator):
    retry_number = int(getattr(context, "retry_number", 0) or 0)
    name, _, attrs = otel_dagster_transaction_info(context)
    attrs.update({"dagster.retry_number": retry_number, "dbt.target": binding.target})
    with otel_transaction_span(name, attributes=attrs):
        variables = _get_dbt_vars_for_context(context)
        args = ["build"]
        if variables:
            args += ["--vars", json.dumps(variables)]
        with otel_span("dbt.cli", attributes={"dbt.target": binding.target}) as span:
            try:
                invocation = resource.cli(args, context=context)
                yield from invocation.stream()
            except DagsterDbtCliRuntimeError as exc:
                otel_record_exception(span, exc)
                if _should_retry_dbt_cli_error(message=str(exc), retry_number=retry_number):
                    raise dg.RetryRequested(seconds_to_wait=2) from exc
                raise
            add_run_results_telemetry(
                run_results_path=invocation.target_path / "run_results.json",
                manifest_path=invocation.target_path / "manifest.json",
                parent_span_attributes={"dbt.target": binding.target},
            )
            yield from _emit_partition_row_counts(
                context=context, dbt_project_dir=Path(resource.project_dir), translator=translator,
                run_results_json=invocation.get_artifact("run_results.json"),
                manifest=invocation.get_artifact("manifest.json"), destination=binding.destination,
            )
