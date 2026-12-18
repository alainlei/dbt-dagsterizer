"""Auto-configuration for StarRocks-to-SQL Server replication assets.

Reads ``replication.entries`` from ``dagsterization.yml`` and produces a list
of spec dicts that ``factory.py`` turns into Dagster ``@asset`` definitions.
"""
from __future__ import annotations

from pathlib import Path

from ...assets.dbt.translator import relation_asset_key_path
from ...dbt import destinations
from ...dbt.manifest import iter_models, load_manifest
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
from ...resources.dbt import get_dbt_project_dir


def starrocks_replication_source(catalog, model: str) -> tuple[list[str], tuple[str, str, str]]:
    """Replication reads an existing StarRocks relation, never the native MSSQL output."""
    if model not in catalog.model_names:
        raise ValueError(f"Replication entry references missing dbt model '{model}'")
    if "starrocks" not in catalog.model_destinations(model):
        raise ValueError(f"Replication model '{model}' requires a StarRocks destination variant")
    binding = catalog.bindings["starrocks"]
    nodes = [
        node for uid, node in binding.manifest.get("nodes", {}).items()
        if uid in binding.selected_unique_ids and node.get("resource_type") == "model" and node.get("name") == model
    ]
    if len(nodes) != 1:
        raise ValueError(f"Replication model '{model}' requires one unambiguous StarRocks source relation")
    node = nodes[0]
    database = str(node.get("database") or "")
    schema = str(node.get("schema") or "")
    table = str(node.get("alias") or node.get("identifier") or node.get("name") or "")
    if not (database or schema) or not table or node.get("config", {}).get("materialized") == "ephemeral":
        raise ValueError(f"Replication model '{model}' has no physical StarRocks source relation")
    return binding.model_key(model), (database, schema, table)


def build_auto_replication_specs() -> list[dict]:
    """Build replication asset specs from dagsterization.yml.

    Returns an empty list when replication is disabled or no entries are enabled.
    """
    dbt_project_dir = get_dbt_project_dir()
    cfg_path = resolve_orchestration_path(
        dbt_project_dir=dbt_project_dir,
        path_=Path(default_orchestration_path(dbt_project_dir=dbt_project_dir).name),
    )
    cfg = load_orch(cfg_path)
    idx = index_orch(cfg)

    if not idx.replication_enabled:
        return []

    model_relation_map: dict[str, list[str]] = {}
    model_db_map: dict[str, tuple[str, str, str]] = {}
    if destinations.is_destination_routing_enabled():
        catalog = destinations.get_destination_catalog()
        existing_models = catalog.model_names
        for model, entry in idx.replication_entries.items():
            if entry.enabled:
                model_relation_map[model], model_db_map[model] = starrocks_replication_source(catalog, model)
    else:
        manifest = load_manifest()
        existing_models = {m.name for m in iter_models(manifest)}
        for m in iter_models(manifest):
            model_relation_map[m.name] = relation_asset_key_path(
                database=m.database, schema=m.schema, identifier=m.identifier
            )
            model_db_map[m.name] = (m.database, m.schema, m.identifier)

    specs: list[dict] = []
    for model_name, entry in sorted(idx.replication_entries.items()):
        if not entry.enabled:
            continue
        if model_name not in existing_models:
            raise ValueError(f"Replication entry references missing dbt model '{model_name}'")

        relation = model_relation_map[model_name]
        source_database, source_schema, source_table = model_db_map[model_name]
        partition_type = idx.partitions_by_model.get(model_name, "unpartitioned")

        spec: dict = {
            "name": f"replicate_{model_name}",
            "model": model_name,
            "source_relation": relation,
            "source_database": source_database or source_schema,
            "source_schema": source_schema,
            "source_table": source_table or model_name,
            "destination_table": entry.destination_table,
            "destination_schema": entry.destination_schema,
            "write_disposition": entry.write_disposition,
            "partition_column": entry.partition_column,
            "partition_type": partition_type,
            "primary_key": entry.primary_key,
        }
        specs.append(spec)

    return specs
