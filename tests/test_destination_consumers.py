from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pytest

from dbt_dagsterizer.dbt import destinations


def _manifest(destination):
    nodes = {}
    for model in ("orders", "upstream", "sql_only", "sr_only"):
        uid = f"model.demo.{model}"
        nodes[uid] = {
            "unique_id": uid,
            "resource_type": "model",
            "name": model,
            "package_name": "demo",
            "fqn": ["demo", "models", model],
            "database": "warehouse" if destination == "starrocks" else "reporting",
            "schema": "dwd" if destination == "starrocks" else "dbo",
            "alias": f"physical_{model}",
            "config": {"enabled": True, "materialized": "table"},
            "tags": ["daily"],
            "original_file_path": f"models/{model}.sql",
            "depends_on": {"nodes": ["model.demo.upstream"] if model == "orders" else []},
            "empty": False,
        }
    return {
        "metadata": {"dbt_version": "1.11.0"},
        "nodes": nodes,
        "sources": {},
        "metrics": {},
        "exposures": {},
        "child_map": {uid: ["model.demo.orders"] if uid == "model.demo.upstream" else [] for uid in nodes},
        "parent_map": {uid: node["depends_on"]["nodes"] for uid, node in nodes.items()},
    }


@dataclass
class Binding:
    destination: str
    target: str
    manifest: dict
    selected_unique_ids: frozenset[str]
    resource_key: str
    manifest_path: Path = Path("manifest.json")

    def model_key(self, model):
        node = self.manifest["nodes"][f"model.demo.{model}"]
        return [self.resource_key, node["database"], node["schema"], model if self.destination == "starrocks" else node["alias"]]


class Catalog:
    def __init__(self):
        self.bindings = {
            destination: Binding(
                destination, f"{destination}_target", _manifest(destination),
                frozenset(f"model.demo.{model}" for model in ("orders", "upstream", extra)), resource,
            )
            for destination, extra, resource in (
                ("starrocks", "sr_only", "dbt"), ("mssql", "sql_only", "dbt_mssql")
            )
        }
        self.model_names = {"orders", "upstream", "sql_only", "sr_only"}
        self.validation_manifest = self.bindings["starrocks"].manifest

    def model_destinations(self, model):
        return tuple(destination for destination, binding in self.bindings.items() if f"model.demo.{model}" in binding.selected_unique_ids)

    def model_keys(self, model):
        return [self.bindings[destination].model_key(model) for destination in self.model_destinations(model)]

    def preferred_model_key(self, model):
        return self.model_keys(model)[0]


@pytest.fixture
def catalog(monkeypatch):
    result = Catalog()
    monkeypatch.setattr(destinations, "is_destination_routing_enabled", lambda: True)
    monkeypatch.setattr(destinations, "get_destination_catalog", lambda: result)
    return result


def _patch_config(monkeypatch, module, tmp_path, cfg):
    monkeypatch.setattr(module, "get_dbt_project_dir", lambda: tmp_path)
    monkeypatch.setattr(module, "load_orch", lambda _: cfg)
    monkeypatch.setattr(module, "load_manifest", lambda: pytest.fail("Must not load the default-target manifest"))


def test_auto_jobs_and_schedules_keep_names_and_expand_models(catalog, monkeypatch, tmp_path):
    from dbt_dagsterizer.jobs.dbt import auto_config as jobs
    from dbt_dagsterizer.schedules.dbt import auto_config as schedules

    cfg = {
        "asset_jobs": ["sql_only"],
        "jobs": {"orders_job": {"models": ["orders"], "include_upstream": True}},
        "schedules": {"orders_schedule": {"job_name": "orders_job", "type": "daily_at", "hour": 4}},
    }
    for module in (jobs, schedules):
        _patch_config(monkeypatch, module, tmp_path, cfg)
    specs = {spec["name"]: spec for spec in jobs.build_auto_dbt_job_specs()}
    assert specs["orders_job"]["selection"]["keys"] == catalog.model_keys("orders")
    assert specs["dbt_sql_only_asset_job"]["selection"]["keys"] == catalog.model_keys("sql_only")
    assert schedules.build_auto_dbt_schedule_specs()[0]["name"] == "orders_schedule"


def test_manual_logical_keys_expand_but_physical_keys_do_not(catalog):
    from dbt_dagsterizer.jobs.dbt.jobs import _normalize_manual_job_specs

    physical = catalog.bindings["mssql"].model_key("upstream")
    specs = [{"name": "manual", "selection": {"type": "asset_keys", "keys": [["dbt", "orders"], physical]}}]
    normalized = _normalize_manual_job_specs(specs)
    assert normalized[0]["selection"]["keys"] == catalog.model_keys("orders") + [physical]
    assert specs[0]["selection"]["keys"][0] == ["dbt", "orders"]


def _assets(catalog, partitioned=False):
    assets = []
    for destination, binding in catalog.bindings.items():
        for model in ("upstream", "orders"):
            @dg.asset(
                key=dg.AssetKey(binding.model_key(model)),
                deps=[dg.AssetKey(binding.model_key("upstream"))] if model == "orders" else [],
                partitions_def=dg.DailyPartitionsDefinition(start_date="2020-01-01") if partitioned else None,
            )
            def _asset():
                pass
            assets.append(_asset)
    return assets


def test_include_upstream_stays_destination_local(catalog):
    from dbt_dagsterizer.jobs.dbt.factory import _build_selection

    selection = _build_selection({"type": "asset_keys", "keys": [catalog.bindings["mssql"].model_key("orders")], "upstream": True})
    assert selection.resolve(_assets(catalog)) == {
        dg.AssetKey(catalog.bindings["mssql"].model_key(model)) for model in ("orders", "upstream")
    }


@pytest.mark.parametrize("expression", ["+orders", "tag:daily", "orders sql_only"])
def test_cli_manifest_selectors_intersect_allowed_models(catalog, expression):
    from dbt_dagsterizer.jobs.dbt.factory import _resolve_destination_cli_selections

    resolved = _resolve_destination_cli_selections({"name": "mixed", "select": expression})
    assert len(resolved) == 2
    for binding, selector in resolved:
        assert "fqn:demo.models.orders,resource_type:model" in selector
        forbidden = "sql_only" if binding.destination == "starrocks" else "sr_only"
        assert forbidden not in selector
        if expression == "+orders":
            assert "fqn:demo.models.upstream,resource_type:model" in selector


@pytest.mark.parametrize("spec", [
    {"select": "does_not_exist"}, {"select": "state:modified"},
    {"select": "orders", "command": "run-operation"}, {"select": ""},
])
def test_cli_rejects_unresolvable_or_unsafe_selectors(catalog, spec):
    from dbt_dagsterizer.jobs.dbt.factory import _resolve_destination_cli_selections

    with pytest.raises(ValueError):
        _resolve_destination_cli_selections({"name": "unsafe", **spec})


def test_cli_jobs_split_resources_keep_vars_tags_and_isolated_artifacts(catalog, monkeypatch):
    from dbt_dagsterizer.jobs.dbt import factory

    calls = []

    class Resource:
        def __init__(self, destination):
            self.destination = destination

        def cli(self, args, **kwargs):
            calls.append((self.destination, args, kwargs))
            return SimpleNamespace(stream_raw_events=lambda: [], wait=lambda: None)

    monkeypatch.setattr(factory, "_get_dbt_vars_for_context", lambda _: {"min_date": "2026-01-01", "override": "old"})
    job = factory.build_dbt_asset_jobs([{
        "type": "dbt_cli", "name": "mixed_job", "select": "orders", "partitions": "unpartitioned",
        "vars": {"override": "new"}, "tags": {"custom": "tag"},
    }])["mixed_job"]
    assert job.tags["custom"] == "tag"
    assert {node.name for node in job.graph.node_defs} == {"run_mixed_job_starrocks", "run_mixed_job_mssql"}
    result = job.execute_in_process(resources={"dbt": Resource("starrocks"), "dbt_mssql": Resource("mssql")})
    assert result.success
    assert {destination for destination, _, _ in calls} == {"starrocks", "mssql"}
    for destination, args, kwargs in calls:
        assert args[args.index("--target") + 1] == f"{destination}_target"
        assert "target_path" not in kwargs
        assert json.loads(args[args.index("--vars") + 1]) == {"min_date": "2026-01-01", "override": "new"}


@pytest.mark.parametrize("model", ["orders", "sql_only"])
def test_single_model_consumers_prefer_starrocks_else_mssql(catalog, monkeypatch, tmp_path, model):
    from dbt_dagsterizer.assets.python_jobs import auto_config as python_jobs
    from dbt_dagsterizer.assets.ssrs import auto_config as ssrs

    cfg = {
        "python_jobs": [{"name": "notify", "model": model, "callable": "example.notify"}],
        "ssrs_reports": [{"name": "report", "model": model, "subscription_description": "test"}],
    }
    for module in (python_jobs, ssrs):
        _patch_config(monkeypatch, module, tmp_path, cfg)
    assert python_jobs.build_auto_python_job_specs()[0]["upstream_relation"] == catalog.preferred_model_key(model)
    assert ssrs.build_auto_ssrs_report_specs()[0]["upstream_relation"] == catalog.preferred_model_key(model)


def test_replication_requires_sr_and_uses_physical_source_alias(catalog):
    from dbt_dagsterizer.assets.replication.auto_config import starrocks_replication_source

    key, relation = starrocks_replication_source(catalog, "orders")
    assert key == catalog.bindings["starrocks"].model_key("orders")
    assert relation == ("warehouse", "dwd", "physical_orders")
    with pytest.raises(ValueError, match="StarRocks destination"):
        starrocks_replication_source(catalog, "sql_only")


def test_event_propagators_split_names_keys_and_destination_requests(catalog):
    from dbt_dagsterizer.sensors.partition_change.propagator.factory import (
        build_partition_propagation_sensors,
    )
    job = dg.define_asset_job("downstream", selection=dg.AssetSelection.assets(*[dg.AssetKey(key) for key in catalog.model_keys("orders")]))
    sensors = build_partition_propagation_sensors(specs=[{
        "name": "upstream_to_downstream", "upstream_dbt_model": "upstream", "job_name": "downstream", "enabled": True,
    }], jobs_by_name={job.name: job})
    assert [sensor.name for sensor in sensors] == ["upstream_to_downstream", "upstream_to_downstream_mssql"]
    definitions = dg.Definitions(assets=_assets(catalog, partitioned=True), jobs=[job], sensors=sensors)
    with dg.DagsterInstance.ephemeral() as instance:
        run_keys = []
        for destination, sensor in zip(("starrocks", "mssql"), sensors):
            instance.report_runless_asset_event(dg.AssetMaterialization(
                asset_key=dg.AssetKey(catalog.bindings[destination].model_key("upstream")), partition="2026-01-01",
            ))
            context = dg.build_sensor_context(instance=instance, definitions=definitions, sensor_name=sensor.name, cursor="0")
            data = sensor.evaluate_tick(context)
            assert len(data.run_requests) == 1
            request = data.run_requests[0]
            assert request.asset_selection == [dg.AssetKey(catalog.bindings[destination].model_key("orders"))]
            run_keys.append(request.run_key)
            assert int(data.cursor) > 0
        assert run_keys[0] != run_keys[1]


def test_mixed_cli_jobs_cannot_be_sensor_targets(catalog):
    from dbt_dagsterizer.jobs.dbt.factory import build_dbt_asset_jobs, destination_job_selection

    job = build_dbt_asset_jobs([{"name": "mixed", "type": "dbt_cli", "select": "orders", "partitions": "unpartitioned"}])["mixed"]
    with pytest.raises(ValueError, match="cannot safely target"):
        destination_job_selection(job, "starrocks")
    sole = build_dbt_asset_jobs([{"name": "sole", "type": "dbt_cli", "select": "sql_only", "partitions": "unpartitioned"}])["sole"]
    assert destination_job_selection(sole, "mssql") is None


def test_detectors_reject_mssql_only_without_loading_default_manifest(catalog, monkeypatch):
    from dbt_dagsterizer.sensors.partition_change.detector import factory

    monkeypatch.setattr(factory, "load_manifest", lambda: pytest.fail("Wrong target manifest"))
    with pytest.raises(ValueError, match="StarRocks destination"):
        factory.build_dbt_partition_change_sensors(specs=[{
            "name": "sql_poll", "job_name": "unused", "detector_model": "sql_only", "enabled": True,
        }])


def test_detectors_use_sr_manifest_and_subset_mixed_asset_job(catalog, monkeypatch):
    from dbt_dagsterizer.sensors.partition_change.detector import factory

    job = dg.define_asset_job("mixed_assets", selection=dg.AssetSelection.assets(*[dg.AssetKey(key) for key in catalog.model_keys("orders")]))
    monkeypatch.setattr(factory, "get_dbt_jobs_by_name", lambda: {job.name: job})
    monkeypatch.setattr(factory, "load_manifest", lambda: pytest.fail("Wrong target manifest"))
    monkeypatch.setattr(factory, "prepare_manifest_if_missing", lambda: pytest.fail("Wrong target prepare"))

    def parse_meta(*, meta, manifest, granularity):
        assert manifest is catalog.bindings["starrocks"].manifest
        return SimpleNamespace(detect_relation="warehouse.physical_orders")

    monkeypatch.setattr(factory, "parse_sparse_lookback_meta", parse_meta)
    day = (datetime.now(timezone.utc) - timedelta(days=1)).date()
    monkeypatch.setattr(factory, "detect_partition_max_watermarks", lambda **_: {day: datetime(day.year, day.month, day.day, 12)})
    sensors = factory.build_dbt_partition_change_sensors(specs=[{
        "name": "orders_detector", "job_name": job.name, "detector_model": "orders", "enabled": True,
        "lookback_days": 7, "offset_days": 1, "meta": {"detect_relation": "warehouse.physical_orders"},
    }])
    definitions = dg.Definitions(assets=_assets(catalog, partitioned=True), jobs=[job], sensors=sensors)
    data = sensors[0].evaluate_tick(dg.build_sensor_context(
        definitions=definitions, resources={"starrocks": object()}, sensor_name=sensors[0].name, cursor="2000-01-01T00:00:00",
    ))
    assert len(data.run_requests) == 1
    assert data.run_requests[0].asset_selection == [dg.AssetKey(catalog.bindings["starrocks"].model_key("orders"))]


def test_job_and_schedule_caches_use_build_scope(monkeypatch, tmp_path):
    from dbt_dagsterizer.jobs.dbt import jobs
    from dbt_dagsterizer.schedules.dbt import schedules

    current_cache = [{}]
    monkeypatch.setattr(destinations, "get_definition_cache", lambda: current_cache[0])
    monkeypatch.setattr(jobs, "_dbt_jobs_by_name", {"stale": object()})
    monkeypatch.setattr(schedules, "_dbt_schedules", ["stale"])
    monkeypatch.setattr(jobs, "get_dbt_project_dir", lambda: tmp_path)
    monkeypatch.setattr(jobs, "load_orch", lambda _: {})
    monkeypatch.setattr(jobs, "_normalize_manual_job_specs", lambda _: [])
    monkeypatch.setattr(jobs, "build_auto_dbt_job_specs", lambda: [])
    monkeypatch.setattr(jobs, "build_dbt_asset_jobs", lambda *args, **kwargs: {"fresh": object()})
    monkeypatch.setattr(schedules, "get_dbt_project_dir", lambda: tmp_path)
    monkeypatch.setattr(schedules, "load_orch", lambda _: {})
    monkeypatch.setattr(schedules, "build_auto_dbt_schedule_specs", lambda: [])
    monkeypatch.setattr(schedules, "build_dbt_schedules", lambda *args, **kwargs: [object()])
    first_jobs, first_schedules = jobs.get_dbt_jobs_by_name(), schedules.get_dbt_schedules()
    assert jobs.get_dbt_jobs_by_name() is first_jobs
    assert schedules.get_dbt_schedules() is first_schedules
    current_cache[0] = {}
    assert jobs.get_dbt_jobs_by_name() is not first_jobs
    assert schedules.get_dbt_schedules() is not first_schedules
    assert "stale" in jobs._dbt_jobs_by_name
    assert schedules._dbt_schedules == ["stale"]
