from __future__ import annotations

import copy
import importlib.util
import json
import os
from pathlib import Path

import dagster as dg
import pytest

from dbt_dagsterizer.api import build_definitions
from dbt_dagsterizer.dbt import destinations as dest
from dbt_dagsterizer.orchestration_config import save


def node(name, *, destination="starrocks", materialized="table", dependencies=(), **kwargs):
    return {
        "unique_id": f"model.demo.{name}",
        "name": name,
        "alias": f"physical_{name}",
        "resource_type": "model",
        "language": "sql",
        "database": "warehouse",
        "schema": "dbo" if destination == "mssql" else "demo",
        "fqn": ["demo", name],
        "config": {"materialized": materialized},
        "depends_on": {"nodes": list(dependencies)},
        **kwargs,
    }


@pytest.fixture
def catalog_loader(tmp_path, monkeypatch):
    monkeypatch.setenv("DBT_TARGET", "sr")
    monkeypatch.setenv("DBT_MSSQL_TARGET", "sql")
    calls = []
    manifests = {
        d: {"nodes": {"model.demo.one": node("one", destination=d)}} for d in ("starrocks", "mssql")
    }
    monkeypatch.setattr(
        dest,
        "_render_profile",
        lambda project, profiles, target, destination: {
            "type": "sqlserver" if destination == "mssql" else "starrocks",
            "server": "localhost",
            "database": "warehouse",
            "schema": "dbo",
        },
    )

    def load(**kwargs):
        calls.append(kwargs)
        return copy.deepcopy(manifests["mssql" if kwargs["dbt_target"] == "sql" else "starrocks"])

    monkeypatch.setattr(dest, "load_manifest", load)
    for destination, target in (("starrocks", "sr"), ("mssql", "sql")):
        path = dest.destination_target_path(tmp_path, destination, target)
        path.mkdir(parents=True)
        (path / "manifest.json").write_text("{}", encoding="utf-8")

    def catalog(routes, **extra):
        return dest.load_destination_catalog(
            dbt_project_dir=tmp_path,
            dbt_profiles_dir=tmp_path,
            orchestration={
                "model_destinations": routes,
                **extra,
            },
            prepare=False,
        )

    return catalog, calls, manifests


def test_all_mssql_never_loads_starrocks(catalog_loader):
    load, calls, _ = catalog_loader
    catalog = load({"one": ["mssql"]})
    assert list(catalog.bindings) == ["mssql"]
    assert [call["dbt_target"] for call in calls] == ["sql"]
    assert catalog.preferred_model_key("one") == ["dbt_mssql", "warehouse", "dbo", "physical_one"]


@pytest.mark.parametrize("target", [None, "", "  "])
def test_mssql_target_required_only_when_selected(catalog_loader, monkeypatch, target):
    load, calls, _ = catalog_loader
    if target is None:
        monkeypatch.delenv("DBT_MSSQL_TARGET", raising=False)
    else:
        monkeypatch.setenv("DBT_MSSQL_TARGET", target)
    with pytest.raises(ValueError, match="DBT_MSSQL_TARGET must be a non-empty target name"):
        load({"one": ["mssql"]})
    assert calls == []
    catalog = load({"one": ["starrocks"]})
    assert list(catalog.bindings) == ["starrocks"]
    assert [call["dbt_target"] for call in calls] == ["sr"]


def test_unused_mssql_target_does_not_enable_routing(tmp_path, monkeypatch):
    monkeypatch.setenv("DBT_MSSQL_TARGET", "not_configured")
    monkeypatch.setattr(dest, "get_dbt_project_dir", lambda: tmp_path)
    assert not dest.is_destination_routing_enabled()
    save(tmp_path / "dagsterization.yml", {"dbt_targets": {"mssql": "old_target"}})
    with pytest.raises(ValueError, match="move target names to DBT_TARGET"):
        dest.is_destination_routing_enabled()


@pytest.mark.parametrize("destination", ["starrocks", "mssql"])
@pytest.mark.parametrize("source", ["process", "project", "root"])
def test_destination_targets_use_environment_precedence(tmp_path, monkeypatch, destination, source):
    project = tmp_path / "project"
    project.mkdir()
    variable = "DBT_TARGET" if destination == "starrocks" else "DBT_MSSQL_TARGET"
    monkeypatch.delenv("DBT_TARGET", raising=False)
    monkeypatch.delenv("DBT_MSSQL_TARGET", raising=False)
    monkeypatch.delenv("LUBAN_DEFAULT_DBT_TARGET", raising=False)
    (tmp_path / ".env").write_text(f"{variable}=root_target\n", encoding="utf-8")
    if source != "root":
        (project / ".env").write_text(f"{variable}=project_target\n", encoding="utf-8")
    if source == "process":
        monkeypatch.setenv(variable, "process_target")
    before = os.environ.copy()
    target = f"{source}_target"
    path = dest.destination_target_path(project, destination, target)
    path.mkdir(parents=True)
    (path / "manifest.json").write_text("{}", encoding="utf-8")
    rendered, parsed = [], []

    def render(project_dir, profiles_dir, target, destination):
        rendered.append(target)
        return {
            "type": "sqlserver" if destination == "mssql" else "starrocks",
            "server": "localhost",
            "database": "warehouse",
            "schema": "dbo",
        }

    def manifest(**kwargs):
        parsed.append(kwargs)
        return {"nodes": {"model.demo.one": node("one", destination=destination)}}

    monkeypatch.setattr(dest, "_render_profile", render)
    monkeypatch.setattr(dest, "load_manifest", manifest)
    catalog = dest.load_destination_catalog(
        dbt_project_dir=project,
        dbt_profiles_dir=project,
        orchestration={"model_destinations": {"one": [destination]}},
        prepare=False,
    )
    assert catalog.bindings[destination].target == target
    assert rendered == [target]
    assert parsed[0]["dbt_target"] == target
    assert parsed[0]["target_path"] == path
    assert os.environ == before


@pytest.mark.parametrize(
    "target, fallback, expected",
    [("sr", "fallback", "sr"), (None, "fallback", "fallback"), (None, None, "development")],
)
def test_starrocks_target_fallbacks(catalog_loader, tmp_path, monkeypatch, target, fallback, expected):
    load, calls, _ = catalog_loader
    for variable, value in (("DBT_TARGET", target), ("LUBAN_DEFAULT_DBT_TARGET", fallback)):
        if value is None:
            monkeypatch.delenv(variable, raising=False)
        else:
            monkeypatch.setenv(variable, value)
    path = dest.destination_target_path(tmp_path, "starrocks", expected)
    path.mkdir(parents=True, exist_ok=True)
    (path / "manifest.json").write_text("{}", encoding="utf-8")
    catalog = load({"one": ["starrocks"]})
    assert catalog.bindings["starrocks"].target == expected
    assert calls[0]["dbt_target"] == expected


def test_changed_environment_target_requires_its_own_prepared_manifest(catalog_loader, monkeypatch):
    load, calls, _ = catalog_loader
    assert load({"one": ["mssql"]}).bindings["mssql"].target == "sql"
    monkeypatch.setenv("DBT_MSSQL_TARGET", "another_sql")
    with pytest.raises(FileNotFoundError, match="Prepared manifest missing for mssql target 'another_sql'"):
        load({"one": ["mssql"]})
    assert len(calls) == 1
    monkeypatch.setenv("DBT_MSSQL_TARGET", "sql")
    assert load({"one": ["mssql"]}).bindings["mssql"].target == "sql"


def test_both_keep_legacy_starrocks_keys(catalog_loader):
    load, calls, _ = catalog_loader
    catalog = load({"one": ["mssql", "starrocks"]})
    assert catalog.model_destinations("one") == ("starrocks", "mssql")
    assert catalog.model_keys("one") == [
        ["dbt", "warehouse", "demo", "one"],
        ["dbt_mssql", "warehouse", "dbo", "physical_one"],
    ]
    assert len({c["target_path"] for c in calls}) == 2


@pytest.mark.parametrize("ephemeral", [False, True])
def test_requires_same_destination_materialized_ancestor(catalog_loader, ephemeral):
    load, _, manifests = catalog_loader
    for destination, manifest in manifests.items():
        manifest["nodes"]["model.demo.parent"] = node("parent", destination=destination)
        dependency = "model.demo.parent"
        if ephemeral:
            manifest["nodes"]["model.demo.inline"] = node(
                "inline",
                destination=destination,
                materialized="ephemeral",
                dependencies=[dependency],
            )
            dependency = "model.demo.inline"
        manifest["nodes"]["model.demo.one"]["depends_on"]["nodes"] = [dependency]
    with pytest.raises(ValueError, match="requires model.demo.parent on destination mssql"):
        load({"one": ["mssql"]})
    catalog = load({"one": ["mssql"], "parent": ["mssql"]})
    assert len(catalog.bindings["mssql"].selected_unique_ids) == 2


@pytest.mark.parametrize("nested_destination", ["starrocks", "mssql"])
def test_fqn_directory_collision_cannot_broaden_builds_or_retries(
    catalog_loader, nested_destination
):
    load, _, manifests = catalog_loader
    for destination, manifest in manifests.items():
        manifest["nodes"]["model.demo.nested"] = node(
            "nested", destination=destination, fqn=["demo", "one", "nested"]
        )
    with pytest.raises(ValueError, match="FQN also selects model.demo.nested"):
        load({"one": ["mssql"], "nested": [nested_destination]})
    for manifest in manifests.values():
        manifest["nodes"]["model.demo.nested"]["fqn"] = ["demo", "other", "nested"]
    load({"one": ["mssql"], "nested": [nested_destination]})


def test_disabled_target_model_rejected(catalog_loader):
    load, _, manifests = catalog_loader
    manifest = manifests["mssql"]
    manifest["disabled"] = {"model.demo.one": [manifest["nodes"].pop("model.demo.one")]}
    with pytest.raises(ValueError, match="disabled or missing"):
        load({"one": ["mssql"]})


def test_unknown_ambiguous_python_models_rejected(catalog_loader):
    load, _, manifests = catalog_loader
    with pytest.raises(ValueError, match="Unknown model"):
        load({"typo": ["mssql"]})
    manifests["mssql"]["nodes"]["model.other.one"] = node("one")
    with pytest.raises(ValueError, match="Ambiguous model"):
        load({"one": ["mssql"]})
    del manifests["mssql"]["nodes"]["model.other.one"]
    manifests["mssql"]["nodes"]["model.demo.one"]["language"] = "python"
    with pytest.raises(ValueError, match="SQL models only"):
        load({"one": ["mssql"]})


@pytest.mark.parametrize("resource_type", ["seed", "snapshot"])
def test_non_model_routing_rejected(catalog_loader, resource_type):
    load, _, manifests = catalog_loader
    for manifest in manifests.values():
        manifest["nodes"]["model.demo.one"]["resource_type"] = resource_type
    with pytest.raises(ValueError, match="SQL models only"):
        load({"one": ["mssql"]})


@pytest.mark.parametrize("ephemeral_destination", ["starrocks", "mssql"])
def test_target_dependent_ephemeral_keeps_materialized_variant(
    catalog_loader, ephemeral_destination
):
    load, _, manifests = catalog_loader
    manifests[ephemeral_destination]["nodes"]["model.demo.one"]["config"]["materialized"] = (
        "ephemeral"
    )
    catalog = load({"one": ["starrocks", "mssql"]})
    assert catalog.model_destinations("one") == (
        ("mssql",) if ephemeral_destination == "starrocks" else ("starrocks",)
    )


def test_disabled_on_mssql_still_discovers_default_starrocks_model(catalog_loader):
    load, _, manifests = catalog_loader
    manifests["mssql"]["disabled"] = {"model.demo.report": [node("report")]}
    manifests["starrocks"]["nodes"]["model.demo.report"] = node("report")
    catalog = load({"one": ["mssql"]})
    assert catalog.model_destinations("report") == ("starrocks",)


def test_replication_raw_partition_delete_collision(catalog_loader, monkeypatch):
    load, _, manifests = catalog_loader
    manifests["mssql"]["nodes"]["model.demo.one"]["alias"] = "SalesData"
    monkeypatch.setenv("SQLSERVER_HOST", "localhost")
    monkeypatch.setenv("SQLSERVER_PORT", "1433")
    monkeypatch.setenv("SQLSERVER_DATABASE", "warehouse")
    replication = {
        "enabled": True,
        "entries": [
            {
                "model": "one",
                "destination_schema": "dbo",
                "destination_table": "SalesData",
                "partition_column": "date",
                "write_disposition": "replace",
            }
        ],
    }
    with pytest.raises(ValueError, match="ownership conflict"):
        load({"one": ["starrocks", "mssql"]}, replication=replication)


def test_replication_physical_alias_collision(catalog_loader, monkeypatch):
    load, _, _ = catalog_loader
    monkeypatch.setenv("SQLSERVER_HOST", "localhost")
    monkeypatch.setenv("SQLSERVER_PORT", "1433")
    monkeypatch.setenv("SQLSERVER_DATABASE", "warehouse")
    replication = {
        "enabled": True,
        "entries": [
            {"model": "one", "destination_schema": "dbo", "destination_table": "PhysicalOne"}
        ],
    }
    with pytest.raises(ValueError, match="ownership conflict"):
        load({"one": ["starrocks", "mssql"]}, replication=replication)
    replication["entries"][0]["destination_table"] = "another_table"
    load({"one": ["starrocks", "mssql"]}, replication=replication)


def make_project(path: Path, routes, *, mssql_only=False):
    (path / "models").mkdir(parents=True)
    (path / "dbt_project.yml").write_text(
        "name: demo\nprofile: demo\nconfig-version: 2\nversion: '1.0.0'\n", encoding="utf-8"
    )
    outputs = {
        "sql": {
            "type": "sqlserver",
            "driver": "ODBC Driver 18 for SQL Server",
            "server": "localhost",
            "port": 1433,
            "database": "warehouse",
            "schema": "dbo",
            "user": "test",
            "password": "test",
            "encrypt": True,
            "trust_cert": False,
        }
    }
    if not mssql_only:
        outputs["sr"] = {
            "type": "starrocks",
            "host": "localhost",
            "port": 9030,
            "schema": "demo",
            "user": "root",
            "password": "",
        }
    save(
        path / "profiles.yml",
        {"demo": {"target": "sql" if mssql_only else "sr", "outputs": outputs}},
    )
    for name in routes:
        (path / "models" / f"{name}.sql").write_text(
            "{{ config(materialized='table', alias='physical_" + name + "') }} select 1 as id",
            encoding="utf-8",
        )
    (path / ".env").write_text("DBT_TARGET=sr\nDBT_MSSQL_TARGET=sql\n", encoding="utf-8")
    config = {
        "model_destinations": routes,
        "jobs": {"all_models": {"models": list(routes)}},
    }
    save(path / "dagsterization.yml", config)
    return config


@pytest.mark.skipif(
    importlib.util.find_spec("dbt.adapters.sqlserver") is None,
    reason="optional dbt-sqlserver adapter",
)
@pytest.mark.parametrize("both", [False, True])
def test_real_parse_complete_definitions(tmp_path, monkeypatch, both):
    project = tmp_path / "project"
    make_project(
        project, {"one": ["starrocks", "mssql"] if both else ["mssql"]}, mssql_only=not both
    )
    (project / "models" / "sources.yml").write_text(
        'version: 2\nsources:\n  - name: upstream\n    schema: "{{ target.schema }}"\n    tables:\n      - name: input\n        config:\n          meta:\n            luban:\n              observe:\n                watermark_column: id\n',
        encoding="utf-8",
    )
    (project / "models" / "one.sql").write_text(
        "{{ config(materialized='table', alias='physical_one') }} select id from {{ source('upstream', 'input') }}",
        encoding="utf-8",
    )
    monkeypatch.setenv("LUBAN_DBT_PREPARE_ON_LOAD", "1")
    monkeypatch.delenv("DBT_TARGET", raising=False)
    monkeypatch.delenv("DBT_MSSQL_TARGET", raising=False)
    with pytest.warns(RuntimeWarning, match=r"MSSQL source upstream\.input.*lineage-only"):
        defs = build_definitions(dbt_project_dir=project, dbt_profiles_dir=project)
    dg.Definitions.validate_loadable(defs)
    keys = {
        tuple(key.path)
        for definition in defs.assets
        for key in ([definition.key] if isinstance(definition, dg.SourceAsset) else definition.keys)
    }
    assert ("dbt_mssql", "warehouse", "dbo", "physical_one") in keys
    assert any(key[0] == "dbt" for key in keys) is both
    assert defs.resources["dbt_mssql"].target == "sql"
    assert defs.resources["dbt"].target == ("sr" if both else "sql")
    assert len(defs.resolve_job_def("all_models").asset_layer.executable_asset_keys) == (
        2 if both else 1
    )
    monkeypatch.setenv("LUBAN_DBT_PREPARE_ON_LOAD", "0")
    with pytest.warns(RuntimeWarning, match=r"MSSQL source upstream\.input.*lineage-only"):
        again = build_definitions(dbt_project_dir=project, dbt_profiles_dir=project)
    dg.Definitions.validate_loadable(again)
    assert not (project / "target" / "manifest.json").exists()
    if not both:
        assert not (project / "target" / "dagsterizer" / "starrocks").exists()
        assert not any(s.name.startswith("observe") for s in again.schedules)


@pytest.mark.skipif(
    importlib.util.find_spec("dbt.adapters.sqlserver") is None,
    reason="optional dbt-sqlserver adapter",
)
def test_partitioned_dual_assets_mock_execution_and_retry(tmp_path, monkeypatch):
    from dagster_dbt import DbtCliResource
    from dagster_dbt.errors import DagsterDbtCliRuntimeError

    from dbt_dagsterizer.assets.dbt import assets as asset_module

    project = tmp_path / "project"
    routes = {name: ["starrocks", "mssql"] for name in ("plain", "daily", "hourly", "monthly")}
    config = make_project(project, routes)
    config.update(
        {
            "jobs": {name + "_job": {"models": [name]} for name in routes},
            "partitions": {kind: [kind] for kind in ("daily", "hourly", "monthly")},
            "timezone": "Asia/Macau",
        }
    )
    save(project / "dagsterization.yml", config)
    (project / "models" / "schema.yml").write_text(
        "version: 2\nmodels:\n  - name: plain\n    columns:\n      - name: id\n        data_tests: [not_null]\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("LUBAN_DBT_PREPARE_ON_LOAD", "1")
    monkeypatch.delenv("DBT_TARGET", raising=False)
    monkeypatch.delenv("DBT_MSSQL_TARGET", raising=False)
    monkeypatch.setenv("DAGSTER_DAILY_PARTITIONS_START_DATE", "2026-01-01")
    monkeypatch.setenv("DAGSTER_HOURLY_PARTITIONS_START_DATE", "2026-01-01-00:00")
    monkeypatch.setenv("DAGSTER_MONTHLY_PARTITIONS_START_DATE", "2026-01-01")
    defs = build_definitions(dbt_project_dir=project, dbt_profiles_dir=project)
    dg.Definitions.validate_loadable(defs)
    definitions = [
        a
        for a in defs.assets
        if a.is_executable and any(k.path[0] in {"dbt", "dbt_mssql"} for k in a.keys)
    ]
    assert len(definitions) == 8
    checks = [spec for a in definitions for spec in a.check_specs]
    assert {spec.asset_key.path[0] for spec in checks} == {"dbt", "dbt_mssql"}
    calls = []
    fail_sql = True

    class Invocation:
        def __init__(self, resource, context):
            self.resource, self.context = resource, context
            self.target_path = tmp_path / ("invocation_" + str(len(calls)))

        def stream(self):
            if self.resource.target == "sql" and fail_sql:
                raise DagsterDbtCliRuntimeError("simulated SQL Server build failure")
            for key in self.context.selected_asset_keys:
                yield dg.Output(None, output_name=self.context.output_for_asset_key(key))
            for key in self.context.selected_asset_check_keys:
                yield dg.AssetCheckResult(passed=True, asset_key=key.asset_key, check_name=key.name)

        def get_artifact(self, artifact):
            if artifact == "manifest.json":
                destination = "mssql" if self.resource.target == "sql" else "starrocks"
                return json.loads(
                    (
                        dest.destination_target_path(project, destination, self.resource.target)
                        / artifact
                    ).read_text(encoding="utf-8")
                )
            return {
                "results": [
                    {
                        "unique_id": "model.demo.plain",
                        "status": "success",
                        "adapter_response": {"rows_affected": 1},
                    }
                ]
            }

    def cli(resource, args, context=None, **kwargs):
        assert "target_path" not in kwargs
        calls.append((resource.target, args, context.selected_asset_keys))
        return Invocation(resource, context)

    monkeypatch.setattr(DbtCliResource, "cli", cli)
    monkeypatch.setattr(asset_module, "get_row_counts_from_starrocks", lambda **kwargs: 1)
    job = defs.resolve_job_def("plain_job")
    first = job.execute_in_process(raise_on_error=False)
    assert not first.success
    assert {event.asset_key.path[0] for event in first.get_asset_materialization_events()} == {
        "dbt"
    }
    assert {target for target, _, _ in calls} == {"sr", "sql"}
    fail_sql = False
    calls.clear()
    monkeypatch.setattr(
        asset_module, "make_starrocks_resource", lambda: pytest.fail("MSSQL run queried StarRocks")
    )
    retry = job.execute_in_process(
        asset_selection=[dg.AssetKey(["dbt_mssql", "warehouse", "dbo", "physical_plain"])]
    )
    assert retry.success
    assert [target for target, _, _ in calls] == ["sql"]
    assert {event.asset_key.path[0] for event in retry.get_asset_materialization_events()} == {
        "dbt_mssql"
    }
    calls.clear()
    daily_job = defs.resolve_job_def("daily_job")
    assert daily_job.partitions_def.timezone == "Asia/Macau"
    daily_job.execute_in_process(
        partition_key="2026-01-02",
        asset_selection=[dg.AssetKey(["dbt_mssql", "warehouse", "dbo", "physical_daily"])],
    )
    assert "--vars" in calls[0][1]


def test_native_profile_rendering_validates_only_active_output(tmp_path, monkeypatch):
    (tmp_path / "dbt_project.yml").write_text(
        "name: demo\nprofile: \"{{ env_var('TEST_DBT_PROFILE') }}\"\n", encoding="utf-8"
    )
    save(
        tmp_path / "profiles.yml",
        {
            "demo": {
                "outputs": {
                    "sr": {"type": "starrocks", "host": "localhost", "schema": "demo"},
                    "unused": {
                        "type": "sqlserver",
                        "password": "{{ env_var('NOT_CONFIGURED_FOR_UNUSED_TARGET') }}",
                    },
                }
            }
        },
    )
    monkeypatch.setenv("TEST_DBT_PROFILE", "demo")
    monkeypatch.delenv("NOT_CONFIGURED_FOR_UNUSED_TARGET", raising=False)
    assert dest._render_profile(tmp_path, tmp_path, "sr", "starrocks")["schema"] == "demo"
    with pytest.raises(ValueError, match="requires dbt adapter type 'sqlserver'"):
        dest._render_profile(tmp_path, tmp_path, "sr", "mssql")
    with pytest.raises(ValueError, match="Invalid dbt profile"):
        dest._render_profile(tmp_path, tmp_path, "absent", "starrocks")


def test_target_path_is_safe_and_disambiguated(tmp_path):
    assert dest.destination_target_path(tmp_path, "mssql", "a/b") != dest.destination_target_path(
        tmp_path, "mssql", "a_b"
    )
    assert dest.destination_target_path(tmp_path, "mssql", "../../evil").is_relative_to(
        tmp_path / "target"
    )


def test_definition_scope_does_not_leak():
    assert dest.get_definition_cache() is None
    with dest.definition_scope():
        dest.get_definition_cache()["value"] = "one"
        with dest.definition_scope():
            assert "value" not in dest.get_definition_cache()
        assert dest.get_definition_cache()["value"] == "one"
    assert dest.get_definition_cache() is None
