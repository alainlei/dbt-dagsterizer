from __future__ import annotations

import os

import dagster as dg
from dagster_dbt import get_asset_keys_by_output_name_for_source

DEFAULT_SOURCE_GROUP_NAME = "source"


def _resolve_source_group_name(spec: dict) -> str:
    """Resolve the Dagster group name for an observable source asset.

    Uses the user-defined group from `meta.luban.observe.group` in sources.yml
    when present; otherwise falls back to the default "source" group.
    """
    group = spec.get("group")
    if group is None:
        return DEFAULT_SOURCE_GROUP_NAME
    group = str(group).strip()
    return group or DEFAULT_SOURCE_GROUP_NAME


def _quoted_identifier(identifier: str) -> str:
    if "." not in identifier:
        return "`" + identifier.replace("`", "``") + "`"
    else:
        parts = str(identifier).split(".")
        return ".".join("`" + part.replace("`", "``") + "`" for part in parts)


def build_observable_source_assets(
    *,
    dbt_assets,
    source_specs: list[dict],
    source_db_env_var_map: dict[str, str] = None,
    source_db_default_map: dict[str, str] = None,
):
    source_db_env_var_map = source_db_env_var_map or {"ods": "STARROCKS_ODS_DB"}
    source_db_default_map = source_db_default_map or {}

    # Legacy partition-separated dbt assets share source-key maps; routed
    # destination-separated assets do not need to share them.
    dbt_assets_list = dbt_assets if isinstance(dbt_assets, list) else [dbt_assets]

    # Routed specs carry the binding's physical key. Only legacy specs need
    # dagster_dbt's output-name lookup and the identical-key-map invariant.
    legacy_specs = [spec for spec in source_specs if spec.get("key_path") is None]
    keys_by_source_table = {}
    if legacy_specs:
        if not dbt_assets_list:
            raise ValueError("dbt_assets cannot be empty")
        dbt_assets_for_sources = dbt_assets_list[0]
        for source in {spec["source"] for spec in legacy_specs}:
            keys_by_source_table[source] = get_asset_keys_by_output_name_for_source(
                [dbt_assets_for_sources], source
            )
        for alt in dbt_assets_list[1:]:
            for source, expected in keys_by_source_table.items():
                actual = get_asset_keys_by_output_name_for_source([alt], source)
                if expected != actual:
                    mismatches = sorted(
                        k for k in set(expected) | set(actual) if expected.get(k) != actual.get(k)
                    )
                    raise RuntimeError(
                        "Multiple dbt_assets passed to build_observable_source_assets produce "
                        f"different source key maps for source={source}; differing output names: "
                        f"{mismatches}.  All @dbt_assets decorators must share the same translator "
                        "relation-key configuration."
                    )

    def resolve_source_asset_key(source_name: str, table_name: str) -> dg.AssetKey:
        keys_by_table = keys_by_source_table[source_name]
        if table_name in keys_by_table:
            return keys_by_table[table_name]

        suffix = f"_{source_name}_{table_name}".replace("-", "_").replace("*", "_star")
        matches = [key for key in keys_by_table.keys() if key.endswith(suffix)]
        if len(matches) == 1:
            return keys_by_table[matches[0]]

        raise KeyError(
            f"Could not resolve dbt source asset key for source={source_name} table={table_name}. "
            f"Available output names: {sorted(keys_by_table.keys())}"
        )

    def make_asset(spec: dict):
        source_name = spec["source"]
        table_name = spec["table"]
        # The dbt `name` field is used by dagster_dbt to generate output names;
        # it may differ from `table_name` (which comes from `identifier` and is
        # used for SQL queries).  Fall back to `table_name` for backward
        # compatibility with specs that predate the `name` key.
        dbt_name = spec.get("name") or table_name
        watermark_column = spec.get("watermark_column")
        watermark_sql = spec.get("watermark_sql")

        if not watermark_column and not watermark_sql:
            raise ValueError(
                f"Observable source spec for {source_name}.{table_name} requires "
                "either watermark_column or watermark_sql."
            )

        db_env_var = source_db_env_var_map.get(source_name, f"STARROCKS_{source_name.upper()}_DB")
        db_default = source_db_default_map.get(source_name)

        if db_default is None:
            if source_name == "ods":
                db_default = "ods"
            else:
                db_default = source_name

        key_path = spec.get("key_path")
        physical_namespace = [
            str(spec[field]) for field in ("database", "schema") if spec.get(field)
        ]

        @dg.observable_source_asset(
            key=(
                dg.AssetKey(key_path)
                if key_path is not None
                else resolve_source_asset_key(source_name, dbt_name)
            ),
            group_name=_resolve_source_group_name(spec),
            required_resource_keys={"starrocks"},
        )
        def _observable(context) -> dg.DataVersion:
            db_name = os.getenv(db_env_var, db_default)
            relation = ".".join(
                _quoted_identifier(part) for part in [*(physical_namespace or [db_name]), table_name]
            )
            value = context.resources.starrocks.query_scalar(
                str(watermark_sql)
                if watermark_sql
                else (
                    f"select max({_quoted_identifier(str(watermark_column))}) "
                    f"from {relation}"
                )
            )
            return dg.DataVersion(str(value) if value is not None else "")

        return _observable

    return [make_asset(spec) for spec in source_specs]


def build_unobserved_source_assets(*, specs: list[dict]) -> list[dg.AssetsDefinition]:
    """Build definition-only assets for dbt sources that can never emit events.

    Sources without ``meta.luban.observe.*`` metadata (and not marked
    ``meta.luban.external_code_location``) have no observable/materializable
    definition, so without these specs they would show up in the asset graph only
    as bare dependency nodes.  The specs are lineage-only: no compute function,
    no partitions, and no automation condition, so Dagster can never request or
    materialize them.
    """
    asset_specs = [
        dg.AssetSpec(
            key=dg.AssetKey(spec["key_path"]),
            group_name=spec.get("group") or DEFAULT_SOURCE_GROUP_NAME,
            description=(
                f"dbt source {spec.get('source')}.{spec.get('name')} — MSSQL source; "
                "lineage only, never observed or materialized by Dagster."
                if spec.get("destination") == "mssql"
                else (
                    f"dbt source {spec.get('source')}.{spec.get('name')} — declared without "
                    "meta.luban.observe.* metadata; lineage only, never materialized by Dagster."
                )
            ),
        )
        for spec in specs
    ]
    if not asset_specs:
        return []
    return [dg.AssetsDefinition(specs=asset_specs)]
