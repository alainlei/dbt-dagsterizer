from __future__ import annotations

from pathlib import Path

import msgpack
import pytest

from dbt_dagsterizer.dbt.manifest_prepare import load_manifest
from dbt_dagsterizer.manifest_inputs import (
    current_manifest_inputs,
    should_refresh_manifest,
    write_manifest_inputs,
)


def test_should_refresh_manifest_when_signature_missing(tmp_path: Path):
    dbt_project = tmp_path / "dbt_project"
    (dbt_project / "target").mkdir(parents=True)
    manifest = dbt_project / "target" / "manifest.json"
    manifest.write_text("{}", encoding="utf-8")

    assert should_refresh_manifest(dbt_project_dir=dbt_project, dbt_target="development", manifest_path=manifest)


def test_should_not_refresh_when_signature_present_and_unchanged(tmp_path: Path):
    dbt_project = tmp_path / "dbt_project"
    (dbt_project / "target").mkdir(parents=True)
    manifest = dbt_project / "target" / "manifest.json"
    manifest.write_text("{}", encoding="utf-8")

    inputs = current_manifest_inputs(dbt_project_dir=dbt_project, dbt_target="development")
    write_manifest_inputs(dbt_project_dir=dbt_project, inputs=inputs)

    assert not should_refresh_manifest(
        dbt_project_dir=dbt_project,
        dbt_target="development",
        manifest_path=manifest,
    )


def test_should_refresh_when_dotenv_removed(tmp_path: Path):
    dbt_project = tmp_path / "dbt_project"
    (dbt_project / "target").mkdir(parents=True)
    manifest = dbt_project / "target" / "manifest.json"
    manifest.write_text("{}", encoding="utf-8")

    dotenv_path = tmp_path / ".env"
    dotenv_path.write_text("STARROCKS_ODS_DB=myods\n", encoding="utf-8")
    write_manifest_inputs(
        dbt_project_dir=dbt_project,
        inputs=current_manifest_inputs(dbt_project_dir=dbt_project, dbt_target="development"),
    )
    dotenv_path.unlink()

    assert should_refresh_manifest(dbt_project_dir=dbt_project, dbt_target="development", manifest_path=manifest)


@pytest.mark.parametrize("change", ["profile", "model", "environment", "dynamic_environment", "target", "signature"])
def test_routed_no_prepare_rejects_stale_artifacts(tmp_path, monkeypatch, change):
    target_path = tmp_path / "target" / "mssql"
    target_path.mkdir(parents=True)
    (target_path / "manifest.json").write_text("{}", encoding="utf-8")
    (tmp_path / "profiles.yml").write_text("{}", encoding="utf-8")
    model = tmp_path / "model.sql"
    model.write_text("{{ config(alias=env_var('MODEL_ALIAS')) }} select 1", encoding="utf-8")
    (target_path / "partial_parse.msgpack").write_bytes(msgpack.packb({"env_vars": {"DYNAMIC_NAME": "before"}}))
    monkeypatch.setenv("MODEL_ALIAS", "before")
    monkeypatch.setenv("DYNAMIC_NAME", "before")
    kwargs = dict(dbt_project_dir=tmp_path, dbt_profiles_dir=tmp_path, dbt_target="sql", target_path=target_path, fingerprint="profile-fingerprint")
    inputs = current_manifest_inputs(**kwargs)
    write_manifest_inputs(dbt_project_dir=tmp_path, target_path=target_path, inputs=inputs)
    assert load_manifest(**kwargs, prepare=False) == {}
    if change == "profile":
        (tmp_path / "profiles.yml").write_text("changed: true", encoding="utf-8")
    elif change == "model":
        model.write_text("select 2", encoding="utf-8")
    elif change == "environment":
        monkeypatch.setenv("MODEL_ALIAS", "after")
    elif change == "dynamic_environment":
        monkeypatch.setenv("DYNAMIC_NAME", "after")
    elif change == "target":
        kwargs["dbt_target"] = "other"
    else:
        kwargs["fingerprint"] = "changed-fingerprint"
    with pytest.raises(ValueError, match="stale"):
        load_manifest(**kwargs, prepare=False)
    signature = (target_path / ".luban_manifest_inputs.json").read_text(encoding="utf-8")
    assert "before" not in signature
    assert "profile-fingerprint" not in signature
