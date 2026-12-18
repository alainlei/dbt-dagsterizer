from __future__ import annotations

import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest
from click.testing import CliRunner

from dbt_dagsterizer.cli import cli
from dbt_dagsterizer.orchestration_config import load_or_create, save


@pytest.fixture
def catalog_loader(monkeypatch):
    manifest = {
        "nodes": {
            "model.project.orders": {
                "name": "orders", "resource_type": "model", "tags": ["sqlserver_only"],
            },
            "model.project.shared": {
                "name": "shared", "resource_type": "model", "tags": ["shared"],
            },
        },
    }
    loader = Mock(return_value=SimpleNamespace(validation_manifest=manifest))
    module = ModuleType("dbt_dagsterizer.dbt.destinations")
    module.load_destination_catalog = loader
    monkeypatch.setitem(sys.modules, module.__name__, module)
    return loader


def invoke(project: Path, command: str, *args: str, path: str = "dagsterization.yml"):
    return CliRunner().invoke(
        cli, ["meta", command, "--dbt-project-dir", str(project), "--path", path, *args]
    )


def routed_config():
    return {"model_destinations": {"orders": ["mssql"], "shared": ["starrocks", "mssql"]}}


def test_destination_commands_allow_structure_only_setup(tmp_path, catalog_loader):
    catalog_loader.side_effect = FileNotFoundError("No prepared target manifest")
    result = invoke(
        tmp_path, "destination", "--model", "orders", "--destination", "starrocks",
        "--destination", "mssql", "--no-prepare",
    )
    assert result.exit_code == 0, result.output
    data = load_or_create(tmp_path / "dagsterization.yml")
    assert "dbt_targets" not in data
    assert data["model_destinations"] == {"orders": ["starrocks", "mssql"]}
    assert all(call.kwargs["prepare"] is False for call in catalog_loader.call_args_list)

    result = invoke(tmp_path, "destination", "--model", "orders", "--destination", "mssql", "--no-prepare")
    assert result.exit_code == 0, result.output
    assert load_or_create(tmp_path / "dagsterization.yml")["model_destinations"] == {"orders": ["mssql"]}


@pytest.mark.parametrize(
    "args, message",
    [
        (("--model", "orders", "--destination", "starrocks", "--destination", "starrocks"), "duplicate destination"),
        (("--model", "orders", "--destination", "snowflake"), "Invalid value"),
        (("--model", "", "--destination", "starrocks"), "non-empty model name"),
        (("--model", "orders"), "Missing option"),
    ],
)
def test_invalid_destination_does_not_save_or_prepare(tmp_path, catalog_loader, args, message):
    result = invoke(tmp_path, "destination", *args, "--no-prepare")
    assert result.exit_code != 0
    assert message in result.output
    assert not (tmp_path / "dagsterization.yml").exists()
    catalog_loader.assert_not_called()


def test_target_mutation_command_is_removed(tmp_path, catalog_loader):
    result = invoke(tmp_path, "dbt-target", "--destination", "mssql", "--target", "sqlserver_dev")
    assert result.exit_code != 0
    assert "No such command 'dbt-target'" in result.output
    catalog_loader.assert_not_called()
    assert not (tmp_path / "dagsterization.yml").exists()


@pytest.mark.parametrize("command", ["validate", "destination", "asset-job", "timezone"])
def test_yaml_target_mapping_rejected_with_migration_guidance(tmp_path, catalog_loader, command):
    path = tmp_path / "dagsterization.yml"
    save(path, {"dbt_targets": {"mssql": "sqlserver_dev"}})
    before = path.read_text(encoding="utf-8")
    args = {
        "validate": [],
        "destination": ["--model", "orders", "--destination", "mssql"],
        "asset-job": ["--tag", "sqlserver_only"],
        "timezone": ["--timezone", "UTC"],
    }[command]
    result = invoke(tmp_path, command, *args, "--no-prepare")
    assert result.exit_code != 0
    assert "move target names to DBT_TARGET" in result.output
    assert "DBT_MSSQL_TARGET" in result.output
    assert path.read_text(encoding="utf-8") == before
    catalog_loader.assert_not_called()


def test_destination_save_validates_candidate_and_custom_path(tmp_path, monkeypatch, catalog_loader):
    default_path = tmp_path / "dagsterization.yml"
    save(default_path, {"model_destinations": {"orders": ["starrocks"]}})
    before = default_path.read_text(encoding="utf-8")
    candidate_path = tmp_path / "custom.yml"
    save(candidate_path, routed_config())
    profiles = tmp_path / "external_profiles"
    monkeypatch.setenv("DBT_PROFILES_DIR", str(profiles))
    monkeypatch.setenv("DBT_TARGET", "sr")
    monkeypatch.setenv("DBT_MSSQL_TARGET", "sql")
    result = invoke(
        tmp_path, "destination", "--model", "orders", "--destination", "starrocks", path="custom.yml"
    )
    assert result.exit_code == 0, result.output
    kwargs = catalog_loader.call_args.kwargs
    assert kwargs["orchestration"]["model_destinations"]["orders"] == ["starrocks"]
    assert "dbt_targets" not in kwargs["orchestration"]
    assert kwargs["dbt_project_dir"] == tmp_path
    assert kwargs["dbt_profiles_dir"] == profiles
    assert kwargs["prepare"] is True
    assert load_or_create(candidate_path)["model_destinations"]["orders"] == ["starrocks"]
    assert default_path.read_text(encoding="utf-8") == before


def test_destination_save_validates_candidate_not_previous_routing(tmp_path, catalog_loader):
    path = tmp_path / "dagsterization.yml"
    save(path, {})
    result = invoke(tmp_path, "destination", "--model", "orders", "--destination", "mssql")
    assert result.exit_code == 0, result.output
    assert catalog_loader.call_args.kwargs["orchestration"]["model_destinations"] == {"orders": ["mssql"]}


@pytest.mark.parametrize("prepare", ["--prepare", "--no-prepare"])
def test_catalog_errors_prevent_save(tmp_path, catalog_loader, prepare):
    path = tmp_path / "dagsterization.yml"
    save(path, routed_config())
    before = path.read_text(encoding="utf-8")
    catalog_loader.side_effect = ValueError("mssql target uses the wrong adapter")
    result = invoke(tmp_path, "destination", "--model", "orders", "--destination", "mssql", prepare)
    assert result.exit_code != 0
    assert "wrong adapter" in result.output
    assert path.read_text(encoding="utf-8") == before


def test_prepare_does_not_ignore_missing_manifest(tmp_path, catalog_loader):
    catalog_loader.side_effect = FileNotFoundError("missing mssql manifest")
    result = invoke(tmp_path, "destination", "--model", "orders", "--destination", "mssql")
    assert result.exit_code != 0
    assert "missing mssql manifest" in result.output
    assert not (tmp_path / "dagsterization.yml").exists()


def test_no_prepare_save_validates_known_models_when_catalog_available(tmp_path, catalog_loader):
    result = invoke(tmp_path, "destination", "--model", "absent", "--destination", "mssql", "--no-prepare")
    assert result.exit_code != 0
    assert "model_destinations references missing model 'absent'" in result.output
    assert catalog_loader.call_args.kwargs["prepare"] is False


def test_validate_no_prepare_requires_all_target_manifests_not_legacy_manifest(tmp_path, catalog_loader):
    save(tmp_path / "dagsterization.yml", routed_config())
    (tmp_path / "target").mkdir()
    (tmp_path / "target" / "manifest.json").write_text("{}", encoding="utf-8")
    catalog_loader.side_effect = FileNotFoundError("mssql/sqlserver_dev/manifest.json")
    result = invoke(tmp_path, "validate", "--no-prepare")
    assert result.exit_code != 0
    assert "mssql/sqlserver_dev/manifest.json" in result.output
    assert catalog_loader.call_args.kwargs["prepare"] is False


def test_validate_mssql_only_does_not_require_default_manifest(tmp_path, catalog_loader):
    save(tmp_path / "dagsterization.yml", {"model_destinations": {"orders": ["mssql"]}})
    assert not (tmp_path / "target" / "manifest.json").exists()
    result = invoke(tmp_path, "validate", "--no-prepare")
    assert result.exit_code == 0, result.output
    assert "OK" in result.output
    assert catalog_loader.call_args.kwargs["prepare"] is False


@pytest.mark.parametrize("prepare", ["--prepare", "--no-prepare"])
def test_tag_selection_uses_catalog_and_requested_config(tmp_path, catalog_loader, prepare):
    save(tmp_path / "custom.yml", routed_config())
    result = invoke(tmp_path, "asset-job", "--tag", "sqlserver_only", prepare, path="custom.yml")
    assert result.exit_code == 0, result.output
    assert load_or_create(tmp_path / "custom.yml")["asset_jobs"] == ["orders"]
    assert catalog_loader.call_count == 2
    for call in catalog_loader.call_args_list:
        assert call.kwargs["orchestration"]["model_destinations"] == routed_config()["model_destinations"]
        assert "dbt_targets" not in call.kwargs["orchestration"]
        assert call.kwargs["prepare"] is (prepare == "--prepare")


def test_parse_flag_uses_routed_targets_not_legacy_parser(tmp_path, monkeypatch, catalog_loader):
    save(tmp_path / "dagsterization.yml", routed_config())
    legacy_parse = Mock(side_effect=AssertionError("must not parse default target"))
    monkeypatch.setattr("dbt_dagsterizer.cli_parts.meta.run_dbt_parse", legacy_parse)
    result = invoke(tmp_path, "asset-job", "--models", "orders", "--no-prepare", "--parse")
    assert result.exit_code == 0, result.output
    assert [call.kwargs["prepare"] for call in catalog_loader.call_args_list] == [False, True]
    legacy_parse.assert_not_called()


@pytest.mark.parametrize(
    "env_target, fallback_target, expected",
    [("custom", "fallback", "custom"), (None, "fallback", "fallback"), (None, None, "development")],
)
def test_legacy_prepare_honors_profiles_and_target_precedence(
    tmp_path, monkeypatch, catalog_loader, env_target, fallback_target, expected
):
    profiles = tmp_path / "profiles"
    monkeypatch.setenv("DBT_PROFILES_DIR", str(profiles))
    for name, value in (("DBT_TARGET", env_target), ("LUBAN_DEFAULT_DBT_TARGET", fallback_target)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    loader = Mock(return_value=catalog_loader.return_value.validation_manifest)
    monkeypatch.setattr("dbt_dagsterizer.dbt.manifest_prepare.load_manifest", loader)
    result = invoke(tmp_path, "asset-job", "--models", "orders")
    assert result.exit_code == 0, result.output
    assert loader.call_count == 2
    for call in loader.call_args_list:
        assert call.kwargs["dbt_target"] == expected
        assert call.kwargs["dbt_profiles_dir"] == profiles
    catalog_loader.assert_not_called()


def test_legacy_explicit_parse_honors_external_profiles(tmp_path, monkeypatch, catalog_loader):
    profiles = tmp_path / "profiles"
    monkeypatch.setenv("DBT_PROFILES_DIR", str(profiles))
    parse = Mock()
    monkeypatch.setattr("dbt_dagsterizer.cli_parts.meta.run_dbt_parse", parse)
    result = invoke(tmp_path, "init", "--parse")
    assert result.exit_code == 0, result.output
    assert parse.call_args.kwargs["dbt_profiles_dir"] == profiles
    catalog_loader.assert_not_called()
