from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pytest


def test_load_automation_observable_sources_supports_optional_watermark_sql(
    monkeypatch,
    tmp_path: Path,
):
    from dbt_dagsterizer.assets.sources import automation

    manifest = {
        "sources": {
            "source.demo.orders": {
                "source_name": "demo",
                "name": "orders",
                "meta": {
                    "luban": {
                        "observe": {
                            "watermark_column": "updated_at",
                        }
                    }
                },
            },
            "source.demo.customers": {
                "source_name": "demo",
                "name": "customers",
                "meta": {
                    "luban": {
                        "observe": {
                            "watermark_sql": "select max(updated_at) from demo.customers",
                        }
                    }
                },
            },
        }
    }

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    monkeypatch.setattr(automation, "prepare_manifest_if_missing", lambda: None)
    monkeypatch.setattr(automation, "get_dbt_project_dir", lambda: tmp_path)

    assert automation.load_automation_observable_sources() == [
        {
            "source": "demo",
            "table": "customers",
            "name": "customers",
            "watermark_column": None,
            "watermark_sql": "select max(updated_at) from demo.customers",
            "group": None,
        },
        {
            "source": "demo",
            "table": "orders",
            "name": "orders",
            "watermark_column": "updated_at",
            "watermark_sql": None,
            "group": None,
        },
    ]


def test_load_automation_observable_sources_reads_custom_group(
    monkeypatch,
    tmp_path: Path,
):
    from dbt_dagsterizer.assets.sources import automation

    manifest = {
        "sources": {
            "source.demo.orders": {
                "source_name": "demo",
                "name": "orders",
                # Table-level meta wins over source-level meta.
                "meta": {
                    "luban": {
                        "group": "demo_orders",
                        "observe": {
                            "watermark_column": "updated_at",
                        },
                    }
                },
                "source_meta": {
                    "luban": {
                        "group": "demo_sources",
                    }
                },
            },
            "source.demo.customers": {
                "source_name": "demo",
                "name": "customers",
                # No table-level group: falls back to the source-level meta.
                "meta": {
                    "luban": {
                        "observe": {
                            "watermark_sql": "select max(updated_at) from demo.customers",
                        }
                    }
                },
                "source_meta": {
                    "luban": {
                        "group": "demo_sources",
                    }
                },
            },
            "source.demo.products": {
                "source_name": "demo",
                "name": "products",
                # Legacy placement under observe is still accepted.
                "meta": {
                    "luban": {
                        "observe": {
                            "watermark_column": "updated_at",
                            "group": "demo_products",
                        }
                    }
                },
            },
        }
    }

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    monkeypatch.setattr(automation, "prepare_manifest_if_missing", lambda: None)
    monkeypatch.setattr(automation, "get_dbt_project_dir", lambda: tmp_path)

    assert automation.load_automation_observable_sources() == [
        {
            "source": "demo",
            "table": "customers",
            "name": "customers",
            "watermark_column": None,
            "watermark_sql": "select max(updated_at) from demo.customers",
            "group": "demo_sources",
        },
        {
            "source": "demo",
            "table": "orders",
            "name": "orders",
            "watermark_column": "updated_at",
            "watermark_sql": None,
            "group": "demo_orders",
        },
        {
            "source": "demo",
            "table": "products",
            "name": "products",
            "watermark_column": "updated_at",
            "watermark_sql": None,
            "group": "demo_products",
        },
    ]


def test_build_observable_source_assets_accepts_legacy_specs_without_watermark_sql(
    monkeypatch,
):
    from dbt_dagsterizer.assets.sources import factory

    queries: list[str] = []
    decorator_kwargs: dict[str, object] = {}

    class FakeStarRocks:
        def query_scalar(self, sql: str) -> str:
            queries.append(sql)
            return "2026-06-10T00:00:00"

    def fake_observable_source_asset(**kwargs):
        decorator_kwargs.update(kwargs)

        def decorator(fn):
            return fn

        return decorator

    monkeypatch.setattr(
        factory,
        "get_asset_keys_by_output_name_for_source",
        lambda _dbt_assets_seq, _source: {"orders": dg.AssetKey(["demo", "orders"])},
    )
    monkeypatch.setattr(factory.dg, "observable_source_asset", fake_observable_source_asset)

    assets = factory.build_observable_source_assets(
        dbt_assets=None,
        source_specs=[
            {
                "source": "ods",
                "table": "orders",
                "watermark_column": "updated_at",
            }
        ],
    )

    result = assets[0](SimpleNamespace(resources=SimpleNamespace(starrocks=FakeStarRocks())))

    assert isinstance(result, dg.DataVersion)
    assert decorator_kwargs["group_name"] == "source"
    assert queries == ["select max(`updated_at`) from `ods`.`orders`"]


def test_build_observable_source_assets_uses_custom_group_when_provided(monkeypatch):
    from dbt_dagsterizer.assets.sources import factory

    decorator_kwargs: dict[str, object] = {}

    class FakeStarRocks:
        def query_scalar(self, sql: str) -> str:
            return "2026-06-10T00:00:00"

    def fake_observable_source_asset(**kwargs):
        decorator_kwargs.update(kwargs)

        def decorator(fn):
            return fn

        return decorator

    monkeypatch.setattr(
        factory,
        "get_asset_keys_by_output_name_for_source",
        lambda _dbt_assets_seq, _source: {"orders": dg.AssetKey(["demo", "orders"])},
    )
    monkeypatch.setattr(factory.dg, "observable_source_asset", fake_observable_source_asset)

    assets = factory.build_observable_source_assets(
        dbt_assets=None,
        source_specs=[
            {
                "source": "ods",
                "table": "orders",
                "watermark_column": "updated_at",
                "group": "ods_orders",
            }
        ],
    )

    result = assets[0](SimpleNamespace(resources=SimpleNamespace(starrocks=FakeStarRocks())))

    assert isinstance(result, dg.DataVersion)
    assert decorator_kwargs["group_name"] == "ods_orders"


def test_build_observable_source_assets_uses_watermark_sql_when_provided(monkeypatch):
    from dbt_dagsterizer.assets.sources import factory

    queries: list[str] = []

    class FakeStarRocks:
        def query_scalar(self, sql: str) -> str:
            queries.append(sql)
            return "42"

    def fake_observable_source_asset(**_kwargs):
        def decorator(fn):
            return fn

        return decorator

    monkeypatch.setattr(
        factory,
        "get_asset_keys_by_output_name_for_source",
        lambda _dbt_assets_seq, _source: {"orders": dg.AssetKey(["demo", "orders"])},
    )
    monkeypatch.setattr(factory.dg, "observable_source_asset", fake_observable_source_asset)

    assets = factory.build_observable_source_assets(
        dbt_assets=None,
        source_specs=[
            {
                "source": "ods",
                "table": "orders",
                "watermark_sql": "select max(updated_at) from custom.orders_view",
            }
        ],
    )

    result = assets[0](SimpleNamespace(resources=SimpleNamespace(starrocks=FakeStarRocks())))

    assert isinstance(result, dg.DataVersion)
    assert queries == ["select max(updated_at) from custom.orders_view"]


def test_build_observable_source_assets_quotes_each_part_of_dotted_identifiers(monkeypatch):
    from dbt_dagsterizer.assets.sources import factory

    queries: list[str] = []

    class FakeStarRocks:
        def query_scalar(self, sql: str) -> str:
            queries.append(sql)
            return "2026-06-10T00:00:00"

    def fake_observable_source_asset(**_kwargs):
        def decorator(fn):
            return fn

        return decorator

    monkeypatch.setattr(
        factory,
        "get_asset_keys_by_output_name_for_source",
        lambda _dbt_assets_seq, _source: {"external.orders": dg.AssetKey(["demo", "orders"])},
    )
    monkeypatch.setattr(factory.dg, "observable_source_asset", fake_observable_source_asset)

    assets = factory.build_observable_source_assets(
        dbt_assets=None,
        source_specs=[
            {
                "source": "ods",
                "table": "external.orders",
                "watermark_column": "updated.at",
            }
        ],
        source_db_default_map={"ods": "catalog.db"},
    )

    result = assets[0](SimpleNamespace(resources=SimpleNamespace(starrocks=FakeStarRocks())))

    assert isinstance(result, dg.DataVersion)
    assert queries == ["select max(`updated`.`at`) from `catalog`.`db`.`external`.`orders`"]


def test_load_automation_observable_sources_identifier_differs_from_name(
    monkeypatch,
    tmp_path: Path,
):
    """When a dbt source uses `identifier` that differs from `name`, both
    values must be captured: `name` for Dagster asset-key resolution and
    `identifier` (as `table`) for SQL queries."""
    from dbt_dagsterizer.assets.sources import automation

    manifest = {
        "sources": {
            "source.mssqlserver.testing": {
                "source_name": "mssqlserver",
                "name": "testing",
                "identifier": "Test",
                "meta": {
                    "luban": {
                        "observe": {
                            "watermark_column": "updated_at",
                        }
                    }
                },
            },
        }
    }

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    monkeypatch.setattr(automation, "prepare_manifest_if_missing", lambda: None)
    monkeypatch.setattr(automation, "get_dbt_project_dir", lambda: tmp_path)

    assert automation.load_automation_observable_sources() == [
        {
            "source": "mssqlserver",
            "table": "Test",
            "name": "testing",
            "watermark_column": "updated_at",
            "watermark_sql": None,
            "group": None,
        },
    ]


def test_build_observable_source_assets_resolves_key_via_dbt_name(monkeypatch):
    """When `name` differs from `table` (identifier), the factory must use
    `name` for Dagster asset-key resolution and `table` for the SQL query."""
    from dbt_dagsterizer.assets.sources import factory

    queries: list[str] = []
    decorator_kwargs: dict[str, object] = {}

    class FakeStarRocks:
        def query_scalar(self, sql: str) -> str:
            queries.append(sql)
            return "2026-06-10T00:00:00"

    def fake_observable_source_asset(**kwargs):
        decorator_kwargs.update(kwargs)

        def decorator(fn):
            return fn

        return decorator

    # dagster_dbt generates output names from the dbt `name` field, so the
    # output name uses "testing" even though the identifier is "Test".
    monkeypatch.setattr(
        factory,
        "get_asset_keys_by_output_name_for_source",
        lambda _dbt_assets_seq, _source: {
            "source_test_dbt_mssqlserver_testing": dg.AssetKey(["mssqlserver", "testing"])
        },
    )
    monkeypatch.setattr(factory.dg, "observable_source_asset", fake_observable_source_asset)

    assets = factory.build_observable_source_assets(
        dbt_assets=None,
        source_specs=[
            {
                "source": "mssqlserver",
                "table": "Test",
                "name": "testing",
                "watermark_column": "updated_at",
            }
        ],
    )

    result = assets[0](SimpleNamespace(resources=SimpleNamespace(starrocks=FakeStarRocks())))

    assert isinstance(result, dg.DataVersion)
    # Key resolution used the dbt name "testing", not the identifier "Test"
    assert decorator_kwargs["key"] == dg.AssetKey(["mssqlserver", "testing"])
    # SQL query uses the identifier "Test" for the actual table reference
    assert queries == ["select max(`updated_at`) from `mssqlserver`.`Test`"]


# ---------------------------------------------------------------------------
# load_external_source_names  /  _is_luban_external
# ---------------------------------------------------------------------------


def test_is_luban_external_code_location_true():
    from dbt_dagsterizer.assets.sources.automation import _is_luban_external_code_location

    assert _is_luban_external_code_location({"luban": {"external_code_location": True}}) is True


def test_is_luban_external_code_location_false():
    from dbt_dagsterizer.assets.sources.automation import _is_luban_external_code_location

    assert _is_luban_external_code_location({"luban": {"external_code_location": False}}) is False
    assert _is_luban_external_code_location({"luban": {}}) is False
    assert _is_luban_external_code_location({}) is False
    assert _is_luban_external_code_location(None) is False
    assert _is_luban_external_code_location("not a dict") is False


def test_load_external_source_names_source_level(monkeypatch, tmp_path: Path):
    """meta.luban.external_code_location on the source propagates via source_meta."""
    from dbt_dagsterizer.assets.sources import automation

    manifest = {
        "sources": {
            "source.ext_db.mkt_ext": {
                "source_name": "ext_db",
                "name": "mkt_ext",
                "meta": {},
                "source_meta": {"luban": {"external_code_location": True}},
            },
            "source.ext_db.other_table": {
                "source_name": "ext_db",
                "name": "other_table",
                "meta": {},
                "source_meta": {"luban": {"external_code_location": True}},
            },
            "source.local.orders": {
                "source_name": "local",
                "name": "orders",
                "meta": {},
                "source_meta": {},
            },
        }
    }

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    monkeypatch.setattr(automation, "prepare_manifest_if_missing", lambda: None)
    monkeypatch.setattr(automation, "get_dbt_project_dir", lambda: tmp_path)

    assert automation.load_external_source_names() == {
        ("ext_db", "mkt_ext"),
        ("ext_db", "other_table"),
    }


def test_load_external_source_names_table_level(monkeypatch, tmp_path: Path):
    """meta.luban.external_code_location on a SINGLE table only — the sibling table
    under the same source group MUST remain unmarked (per-table granularity)."""
    from dbt_dagsterizer.assets.sources import automation

    manifest = {
        "sources": {
            "source.mydb.ext_table": {
                "source_name": "mydb",
                "name": "ext_table",
                "meta": {"luban": {"external_code_location": True}},
                "source_meta": {},
            },
            "source.mydb.local_table": {
                "source_name": "mydb",
                "name": "local_table",
                "meta": {},
                "source_meta": {},
            },
        }
    }

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    monkeypatch.setattr(automation, "prepare_manifest_if_missing", lambda: None)
    monkeypatch.setattr(automation, "get_dbt_project_dir", lambda: tmp_path)

    # Only the explicitly-marked table pair; local_table stays in this code location
    assert automation.load_external_source_names() == {("mydb", "ext_table")}


def test_load_external_source_names_empty(monkeypatch, tmp_path: Path):
    """No external flag anywhere — returns empty set."""
    from dbt_dagsterizer.assets.sources import automation

    manifest = {
        "sources": {
            "source.local.orders": {
                "source_name": "local",
                "name": "orders",
                "meta": {},
                "source_meta": {},
            },
        }
    }

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    monkeypatch.setattr(automation, "prepare_manifest_if_missing", lambda: None)
    monkeypatch.setattr(automation, "get_dbt_project_dir", lambda: tmp_path)

    assert automation.load_external_source_names() == set()


def test_load_filtered_observable_sources_excludes_external(
    monkeypatch, tmp_path: Path
):
    """Observable sources flagged external_code_location are filtered out."""
    from dbt_dagsterizer.assets.sources import automation

    manifest = {
        "sources": {
            "source.ext_db.mkt_ext": {
                "source_name": "ext_db",
                "name": "mkt_ext",
                "meta": {
                    "luban": {
                        "external_code_location": True,
                        "observe": {"watermark_column": "updated_at"},
                    }
                },
                "source_meta": {},
            },
            "source.local.orders": {
                "source_name": "local",
                "name": "orders",
                "meta": {
                    "luban": {
                        "observe": {"watermark_column": "updated_at"},
                    }
                },
                "source_meta": {},
            },
        }
    }

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    monkeypatch.setattr(automation, "prepare_manifest_if_missing", lambda: None)
    monkeypatch.setattr(automation, "get_dbt_project_dir", lambda: tmp_path)

    result = automation.load_filtered_observable_sources()
    # ext_db.mkt_ext is external — only local.orders should remain
    assert len(result) == 1
    assert result[0]["source"] == "local"
    assert result[0]["table"] == "orders"


def _routed_source(name, **overrides):
    return {
        "resource_type": "source",
        "source_name": "demo",
        "name": name,
        "identifier": name.title(),
        "database": "physical_catalog",
        "schema": "raw",
        **overrides,
    }


def _routed_binding(destination, sources, *, nodes=None, selected=()):
    def asset_key(props):
        identifier = props.get("identifier") or props["name"]
        if destination == "mssql" and props.get("resource_type") != "source":
            identifier = props.get("alias") or identifier
        # Deliberately opaque: the source loader must use the binding's key,
        # not reconstruct it via the legacy translator or logical source name.
        return ["binding", destination, props["database"], props["schema"], identifier]

    return SimpleNamespace(
        destination=destination,
        resource_key=f"dbt_{destination}",
        manifest={"sources": sources, "nodes": nodes or {}},
        selected_unique_ids=frozenset(selected),
        asset_key=asset_key,
    )


def _install_destination_bindings(monkeypatch, *bindings):
    from dbt_dagsterizer.assets.sources import automation

    monkeypatch.setattr(automation.destinations, "is_destination_routing_enabled", lambda: True)
    monkeypatch.setattr(
        automation.destinations,
        "get_destination_catalog",
        lambda: SimpleNamespace(bindings={binding.destination: binding for binding in bindings}),
    )

    def fixed_manifest_forbidden():
        pytest.fail("Routing mode must not read or prepare target/manifest.json")

    monkeypatch.setattr(automation, "prepare_manifest_if_missing", fixed_manifest_forbidden)
    monkeypatch.setattr(automation, "_manifest_path", fixed_manifest_forbidden)
    return automation


def test_routed_observers_use_only_starrocks_binding_and_physical_keys(monkeypatch):
    observe = {"luban": {"observe": {"watermark_column": "updated_at"}}}
    sr_source = _routed_source("orders", meta=observe)
    external = _routed_source(
        "external", meta=observe, source_meta={"luban": {"external_code_location": True}}
    )
    starrocks = _routed_binding("starrocks", {"orders": sr_source, "external": external})
    mssql = _routed_binding("mssql", {"only_mssql": _routed_source("only_mssql", meta=observe)})
    automation = _install_destination_bindings(monkeypatch, starrocks, mssql)

    specs = automation.load_filtered_observable_sources()

    assert len(specs) == 1
    assert specs[0]["name"] == "orders"
    assert specs[0]["key_path"] == starrocks.asset_key(sr_source)
    assert specs[0]["database"] == "physical_catalog"
    assert specs[0]["schema"] == "raw"
    assert specs[0]["destination"] == "starrocks"
    assert automation.load_external_source_names() == {("demo", "external")}


def test_mssql_only_routing_has_no_source_observers_jobs_or_schedules(monkeypatch):
    from dbt_dagsterizer.jobs.sources.jobs import get_observe_sources_jobs
    from dbt_dagsterizer.schedules.sources.schedules import get_observe_sources_schedules

    mssql = _routed_binding(
        "mssql",
        {"orders": _routed_source("orders", meta={"luban": {"observe": {"watermark_sql": "bad sql"}}})},
    )
    automation = _install_destination_bindings(monkeypatch, mssql)
    monkeypatch.delenv("LUBAN_OBSERVE_SOURCES_BATCH_SIZE", raising=False)
    monkeypatch.setattr(
        "dbt_dagsterizer.assets.dbt.assets.get_dbt_assets",
        lambda: pytest.fail("No observer should require materializable dbt assets"),
    )

    assert automation.load_automation_observable_sources() == []
    assert automation.load_filtered_observable_sources() == []
    assert automation.load_external_source_names() == set()
    assert get_observe_sources_jobs() == []
    assert get_observe_sources_schedules() == []


def test_routed_unobserved_sources_are_scoped_per_destination(monkeypatch):
    from dbt_dagsterizer.assets.sources.factory import build_unobserved_source_assets

    observed = _routed_source(
        "observed", meta={"luban": {"observe": {"watermark_column": "updated_at"}}}
    )
    inherited = _routed_source(
        "inherited", source_meta={"luban": {"observe": {"watermark_sql": "select 1"}}}
    )
    plain = _routed_source("plain", source_meta={"luban": {"group": "raw_sources"}})
    external = _routed_source("external", meta={"luban": {"external_code_location": True}})
    starrocks = _routed_binding("starrocks", {"observed": observed, "plain": plain, "ext": external})
    mssql = _routed_binding(
        "mssql", {"observed": observed, "inherited": inherited, "plain": plain, "ext": external}
    )
    automation = _install_destination_bindings(monkeypatch, starrocks, mssql)

    with pytest.warns(RuntimeWarning, match="MSSQL source.*Remove the observe metadata") as warnings:
        specs = automation.load_unobserved_source_specs()
    assert len(warnings) == 2
    assert {(spec["destination"], spec["name"]) for spec in specs} == {
        ("starrocks", "plain"), ("mssql", "observed"), ("mssql", "inherited"), ("mssql", "plain")
    }
    assert automation.load_unobserved_source_key_paths(destination="starrocks") == [
        starrocks.asset_key(plain)
    ]
    with pytest.warns(RuntimeWarning):
        assert automation.load_unobserved_source_key_paths("mssql") == sorted(
            [mssql.asset_key(source) for source in (observed, inherited, plain)]
        )
    with pytest.warns(RuntimeWarning):
        assert automation.load_unobserved_source_key_paths() == sorted(spec["key_path"] for spec in specs)

    assets = build_unobserved_source_assets(specs=specs)
    assert all(spec.automation_condition is None for asset in assets for spec in asset.specs)
    assert all(not asset.is_executable for asset in assets)
    dg.Definitions.validate_loadable(dg.Definitions(assets=assets))
    for asset in assets:
        for spec in asset.specs:
            if spec.key.path[1] == "mssql":
                assert "never observed" in spec.description


@pytest.mark.parametrize("destination", ["starrocks", "mssql"])
@pytest.mark.parametrize("resource_type", ["model", "seed", "snapshot"])
def test_routed_source_collision_checks_only_selected_materialized_nodes(
    monkeypatch, destination, resource_type
):
    source = _routed_source("orders")
    node = {
        "resource_type": resource_type,
        "name": "logical_model",
        "identifier": "Orders" if destination == "starrocks" else "not_the_physical_alias",
        "alias": "Orders",
        "database": source["database"],
        "schema": source["schema"],
        "config": {"materialized": "table"},
    }
    unique_id = f"{resource_type}.project.logical_model"
    binding = _routed_binding(destination, {"source": source}, nodes={unique_id: node})
    automation = _install_destination_bindings(monkeypatch, binding)

    assert automation.load_unobserved_source_key_paths(destination) == [binding.asset_key(source)]
    binding.selected_unique_ids = frozenset({unique_id})
    assert automation.load_unobserved_source_specs() == []
    node["config"]["materialized"] = "ephemeral"
    assert automation.load_unobserved_source_key_paths(destination) == [binding.asset_key(source)]


@pytest.mark.parametrize("dbt_assets", [[], [object(), object()]])
def test_routed_factory_uses_explicit_key_without_source_lookup(monkeypatch, dbt_assets):
    from dbt_dagsterizer.assets.sources import factory

    queries = []
    decorators = []

    def observable_source_asset(**kwargs):
        decorators.append(kwargs)
        return lambda function: function

    monkeypatch.setattr(factory.dg, "observable_source_asset", observable_source_asset)
    monkeypatch.setattr(
        factory, "get_asset_keys_by_output_name_for_source",
        lambda *_: pytest.fail("Explicit binding key must bypass legacy key-map lookup"),
    )
    monkeypatch.setenv("STARROCKS_DEMO_DB", "not_the_physical_database")
    key_path = ["dbt", "the_physical_catalog", "raw", "Orders"]
    assets = factory.build_observable_source_assets(
        dbt_assets=dbt_assets,
        source_specs=[{
            "source": "demo", "table": "Orders", "name": "orders",
            "key_path": key_path, "database": "the_physical_catalog", "schema": "raw",
            "watermark_column": "updated_at",
        }],
    )
    resource = SimpleNamespace(query_scalar=lambda query: queries.append(query) or "42")
    result = assets[0](SimpleNamespace(resources=SimpleNamespace(starrocks=resource)))

    assert result == dg.DataVersion("42")
    assert decorators[0]["key"] == dg.AssetKey(key_path)
    assert decorators[0]["required_resource_keys"] == {"starrocks"}
    assert queries == ["select max(`updated_at`) from `the_physical_catalog`.`raw`.`Orders`"]


def test_routed_source_jobs_observe_only_starrocks(monkeypatch):
    from unittest.mock import Mock

    from dbt_dagsterizer.assets.sources.factory import (
        build_observable_source_assets,
        build_unobserved_source_assets,
    )
    from dbt_dagsterizer.dbt.destinations import DestinationBinding
    from dbt_dagsterizer.jobs.sources.jobs import get_observe_sources_jobs
    from dbt_dagsterizer.schedule_skip import ScheduleSkipConfig
    from dbt_dagsterizer.schedules.sources.schedules import get_observe_sources_schedules

    bindings = [
        DestinationBinding(
            destination=destination,
            target=f"dev_{destination}",
            manifest_path=Path(f"unused/{destination}/manifest.json"),
            manifest={"sources": {"orders": _routed_source(
                "orders", database=f"{destination}_catalog",
                meta={"luban": {"observe": {"watermark_column": "updated_at"}}},
            )}},
            selected_unique_ids=frozenset(),
            resource_key=f"dbt_{destination}",
        )
        for destination in ("starrocks", "mssql")
    ]
    automation = _install_destination_bindings(monkeypatch, *bindings)
    monkeypatch.delenv("LUBAN_OBSERVE_SOURCES_BATCH_SIZE", raising=False)
    monkeypatch.setattr(
        "dbt_dagsterizer.assets.dbt.assets.get_dbt_assets",
        lambda: pytest.fail("Explicit observer keys do not require dbt assets"),
    )
    monkeypatch.setattr(
        "dbt_dagsterizer.schedules.sources.schedules._get_schedule_settings",
        lambda: ("UTC", ScheduleSkipConfig()),
    )
    observable_assets = build_observable_source_assets(
        dbt_assets=[], source_specs=automation.load_filtered_observable_sources()
    )
    with pytest.warns(RuntimeWarning, match="MSSQL source"):
        lineage_assets = build_unobserved_source_assets(specs=automation.load_unobserved_source_specs())
    jobs = get_observe_sources_jobs()
    schedules = get_observe_sources_schedules()
    starrocks_resource = Mock()
    starrocks_resource.query_scalar.return_value = "42"
    defs = dg.Definitions(
        assets=[*observable_assets, *lineage_assets], jobs=jobs, schedules=schedules,
        resources={"starrocks": dg.ResourceDefinition.hardcoded_resource(starrocks_resource)},
    )

    dg.Definitions.validate_loadable(defs)
    assert len(jobs) == len(schedules) == 1
    assert schedules[0].job_name == jobs[0].name
    result = defs.resolve_job_def(jobs[0].name).execute_in_process()
    assert result.success
    starrocks_resource.query_scalar.assert_called_once_with(
        "select max(`updated_at`) from `starrocks_catalog`.`raw`.`Orders`"
    )
    assert {event.asset_key for event in result.all_events if event.is_asset_observation} == {
        dg.AssetKey(bindings[0].asset_key(bindings[0].manifest["sources"]["orders"]))
    }


def test_legacy_factory_keeps_different_key_map_guard(monkeypatch):
    from dbt_dagsterizer.assets.sources import factory

    monkeypatch.setattr(
        factory, "get_asset_keys_by_output_name_for_source",
        lambda assets, _: {"orders": dg.AssetKey([str(assets[0]), "orders"])},
    )
    with pytest.raises(RuntimeError, match="different source key maps"):
        factory.build_observable_source_assets(
            dbt_assets=["first", "second"],
            source_specs=[{"source": "demo", "table": "orders", "watermark_column": "updated_at"}],
        )
