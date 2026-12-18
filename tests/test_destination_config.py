from __future__ import annotations

from copy import deepcopy
from pathlib import Path

import pytest

from dbt_dagsterizer.cli_parts.validation import (
    validate_orchestration,
    validate_orchestration_structure,
)
from dbt_dagsterizer.orchestration_config import (
    OrchestrationIndex,
    index,
    load_or_create,
    parse_destination_config,
    save,
    set_model_destinations,
)


def test_legacy_defaults_do_not_enable_routing(tmp_path: Path):
    path = tmp_path / "dagsterization.yml"
    data = load_or_create(path)
    assert "dbt_targets" not in data
    assert "model_destinations" not in data
    assert parse_destination_config(data) == {}
    save(path, data)
    loaded = load_or_create(path)
    assert "dbt_targets" not in loaded
    assert "model_destinations" not in loaded
    assert index(loaded).model_destinations == {}


def test_index_routing_fields_have_independent_default_factories():
    first = OrchestrationIndex({}, set(), {})
    second = OrchestrationIndex({}, set(), {})
    first.model_destinations["orders"] = ("mssql",)
    assert second.model_destinations == {}


def test_parse_destination_config_is_pure_and_preserves_order():
    data = {
        "model_destinations": {" orders ": ["mssql", "starrocks"], "summary": ["mssql"]},
    }
    before = deepcopy(data)
    models = parse_destination_config(data)
    assert models == {"orders": ("mssql", "starrocks"), "summary": ("mssql",)}
    assert models.get("unlisted", ("starrocks",)) == ("starrocks",)
    assert data == before
    assert index(data).model_destinations == models


@pytest.mark.parametrize(
    "data, message",
    [
        ({"dbt_targets": None}, "move target names to DBT_TARGET"),
        ({"dbt_targets": {}}, "move target names to DBT_TARGET"),
        ({"dbt_targets": {"mssql": "sqlserver_dev"}}, "DBT_MSSQL_TARGET"),
        ({"model_destinations": None}, "model_destinations must be a mapping"),
        ({"model_destinations": []}, "model_destinations must be a mapping"),
        ({"model_destinations": {"": ["starrocks"]}}, "non-empty model names"),
        ({"model_destinations": {1: ["starrocks"]}}, "non-empty model names"),
        ({"model_destinations": {"m": []}}, "non-empty list"),
        ({"model_destinations": {"m": None}}, "non-empty list"),
        ({"model_destinations": {"m": "mssql"}}, "non-empty list"),
        ({"model_destinations": {"m": ("starrocks",)}}, "non-empty list"),
        ({"model_destinations": {"m": {"starrocks": True}}}, "non-empty list"),
        ({"model_destinations": {"m": ["starrocks", "starrocks"]}}, "duplicate destination"),
        ({"model_destinations": {"m": ["unknown"]}}, "unknown destination"),
        ({"model_destinations": {"m": [""]}}, "unknown destination"),
        ({"model_destinations": {"m": [None]}}, "unknown destination"),
        ({"model_destinations": {"m": [[]]}}, "unknown destination"),
        ({"model_destinations": {"m": [True]}}, "unknown destination"),
        (
            {"model_destinations": {"m": ["starrocks"], " m ": ["starrocks"]}},
            "duplicate model",
        ),
    ],
)
def test_invalid_routing_is_rejected_by_parser_and_both_validators(data, message, tmp_path):
    with pytest.raises(ValueError, match=message):
        parse_destination_config(data)
    with pytest.raises(ValueError, match=message):
        index(data)
    structural = validate_orchestration_structure(orchestration=data)
    complete = validate_orchestration(
        manifest={"nodes": {}},
        orchestration=data,
        require_file_exists=False,
        orchestration_path=tmp_path / "not-created.yml",
    )
    for issues in (structural, complete):
        assert any(issue.level == "error" and message in issue.message for issue in issues)


def test_routing_validation_does_not_require_deployment_targets(monkeypatch):
    monkeypatch.delenv("DBT_TARGET", raising=False)
    monkeypatch.delenv("DBT_MSSQL_TARGET", raising=False)
    assert parse_destination_config({"model_destinations": {}}) == {}
    assert parse_destination_config({"model_destinations": {"orders": ["mssql"]}}) == {
        "orders": ("mssql",),
    }
    assert parse_destination_config({"model_destinations": {"orders": ["starrocks"]}}) == {
        "orders": ("starrocks",),
    }


def test_setters_replace_and_validate_without_partial_mutations():
    data = {}
    with pytest.raises(ValueError, match="unknown destination"):
        set_model_destinations(data=data, model="orders", destinations=["sqlserver"])
    assert data == {}
    set_model_destinations(data=data, model=" orders ", destinations=["starrocks", "mssql"])
    set_model_destinations(data=data, model="orders", destinations=["mssql"])
    assert data == {"model_destinations": {"orders": ["mssql"]}}
    before = deepcopy(data)
    with pytest.raises(ValueError, match="duplicate destination"):
        set_model_destinations(data=data, model="orders", destinations=["mssql", "mssql"])
    with pytest.raises(ValueError, match="non-empty model name"):
        set_model_destinations(data=data, model=" ", destinations=["mssql"])
    assert data == before


def test_pure_validation_checks_known_models_without_profile_or_manifest_io(tmp_path, monkeypatch):
    def unexpected_io(*args, **kwargs):
        pytest.fail("pure validators must not access profiles or manifests")

    monkeypatch.delenv("DBT_MSSQL_TARGET", raising=False)
    monkeypatch.setattr("dbt_dagsterizer.cli_parts.validation.load_orchestration_manifest", unexpected_io)
    data = {
        "model_destinations": {"orders": ["mssql"], "missing": ["mssql"]},
    }
    assert validate_orchestration_structure(orchestration=data) == []
    issues = validate_orchestration(
        manifest={"nodes": {"model.project.orders": {"name": "orders", "resource_type": "model"}}},
        orchestration=data,
        require_file_exists=False,
        orchestration_path=tmp_path / "not-created.yml",
    )
    assert [(issue.level, issue.message) for issue in issues] == [
        ("error", "model_destinations references missing model 'missing'")
    ]
