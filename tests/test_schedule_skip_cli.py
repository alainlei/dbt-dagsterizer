from __future__ import annotations

from pathlib import Path

import pytest
from click.testing import CliRunner
from ruamel.yaml import YAML

from dbt_dagsterizer.cli import cli
from dbt_dagsterizer.cli_parts.validation import (
    validate_orchestration,
    validate_orchestration_structure,
)
from dbt_dagsterizer.orchestration_config import set_schedule, set_schedule_skip


def _invoke(project: Path, *args: str):
    return CliRunner().invoke(
        cli, ["meta", "schedule-skip", "--dbt-project-dir", str(project), *args]
    )


def _load(project: Path):
    return YAML().load((project / "dagsterization.yml").read_text(encoding="utf-8"))


def test_cli_multiple_ranges_and_normalization(tmp_path):
    result = _invoke(
        tmp_path, "--days", "SAT,Sun", "--time-range", "12:00-13:00",
        "--time-range", "fri,sat@22:00-06:00",
    )
    assert result.exit_code == 0, result.output
    assert _load(tmp_path)["schedule_skip"] == {
        "days": ["sat", "sun"],
        "time_ranges": [
            {"start": "12:00", "end": "13:00"},
            {"start": "22:00", "end": "06:00", "days": ["fri", "sat"]},
        ],
    }


def test_cli_overrides_replace_disable_and_clear(tmp_path):
    assert _invoke(tmp_path, "--days", "sun").exit_code == 0
    assert _invoke(
        tmp_path, "--name", "orders_daily", "--days", "mon",
        "--time-range", "12:00-13:00",
    ).exit_code == 0
    result = _invoke(tmp_path, "--name", "orders_daily", "--time-range", "22:00-06:00")
    assert result.exit_code == 0, result.output
    config = _load(tmp_path)["schedule_skip"]
    assert config["days"] == ["sun"]
    assert config["overrides"]["orders_daily"] == {
        "time_ranges": [{"start": "22:00", "end": "06:00"}],
    }
    assert _invoke(tmp_path, "--name", "observe_sources_schedule_2", "--disable").exit_code == 0
    assert _load(tmp_path)["schedule_skip"]["overrides"]["observe_sources_schedule_2"] == {}
    assert _invoke(tmp_path, "--name", "orders_daily", "--clear").exit_code == 0
    assert _load(tmp_path)["schedule_skip"] == {
        "days": ["sun"], "overrides": {"observe_sources_schedule_2": {}},
    }
    assert _invoke(tmp_path, "--clear").exit_code == 0
    assert _load(tmp_path)["schedule_skip"] == {"overrides": {"observe_sources_schedule_2": {}}}
    assert _invoke(tmp_path, "--name", "observe_sources_schedule_2", "--clear").exit_code == 0
    assert "schedule_skip" not in _load(tmp_path)


def test_cli_global_replace_preserves_overrides_and_other_yaml(tmp_path):
    path = tmp_path / "dagsterization.yml"
    path.write_text(
        '# keep this comment\ntimezone: "Asia/Shanghai"\n'
        'schedule_skip:\n  days: [sun]\n  overrides:\n    manual_schedule: {}\n',
        encoding="utf-8",
    )
    result = _invoke(tmp_path, "--time-range", "12:00-13:00")
    assert result.exit_code == 0, result.output
    config = _load(tmp_path)
    assert config["timezone"] == "Asia/Shanghai"
    assert config["schedule_skip"] == {
        "time_ranges": [{"start": "12:00", "end": "13:00"}],
        "overrides": {"manual_schedule": {}},
    }
    text = path.read_text(encoding="utf-8")
    assert "# keep this comment" in text
    assert 'timezone: "Asia/Shanghai"' in text


@pytest.mark.parametrize("args", [
    (), ("--days", ""), ("--days", "monday"), ("--days", "sat,,sun"),
    ("--time-range", "24:00-06:00"), ("--time-range", "12:00-12:00"),
    ("--time-range", "noon"), ("--time-range", "bad@12:00-13:00"),
    ("--disable",), ("--clear", "--days", "sat"),
    ("--name", "orders", "--clear", "--disable"),
    ("--name", "orders", "--disable", "--time-range", "12:00-13:00"),
    ("--name", " ", "--days", "sat"),
])
def test_cli_invalid_rules_never_write(tmp_path, args):
    path = tmp_path / "dagsterization.yml"
    original = 'timezone: "UTC"\nschedule_skip:\n  days: [sun]\n'
    path.write_text(original, encoding="utf-8")
    result = _invoke(tmp_path, *args)
    assert result.exit_code != 0
    assert path.read_text(encoding="utf-8") == original


def test_cli_supports_custom_path(tmp_path):
    result = _invoke(tmp_path, "--path", "custom.yml", "--days", "sun")
    assert result.exit_code == 0, result.output
    assert YAML().load((tmp_path / "custom.yml").read_text())["schedule_skip"] == {"days": ["sun"]}
    assert not (tmp_path / "dagsterization.yml").exists()


def test_cli_missing_project_reports_error(tmp_path):
    result = _invoke(tmp_path / "missing", "--days", "sun")
    assert result.exit_code != 0
    assert "dbt project dir does not exist" in result.output


def test_schedule_rewrite_preserves_skip_override():
    data = {}
    set_schedule_skip(data=data, name="orders", days=["sun"])
    set_schedule(
        data=data, name="orders", job_name="orders_job", schedule_type="daily_at",
        hour=2, minute=0, enabled=True,
    )
    assert data["schedule_skip"] == {"overrides": {"orders": {"days": ["sun"]}}}


@pytest.mark.parametrize("skip", [
    None, [], {"unknown": []}, {"days": "sun"}, {"days": ["holiday"]},
    {"time_ranges": [{"start": "13:00", "end": "13:00"}]},
    {"overrides": {"": {}}}, {"overrides": {"orders": {"days": "sun"}}},
])
def test_both_validation_paths_report_invalid_skip(tmp_path, skip):
    config = {"schedule_skip": skip}
    structure = validate_orchestration_structure(orchestration=config)
    manifest = validate_orchestration(
        manifest={"nodes": {}, "sources": {}}, orchestration=config,
        require_file_exists=False, orchestration_path=tmp_path / "dagsterization.yml",
    )
    for issues in (structure, manifest):
        assert any(issue.level == "error" and "schedule_skip" in issue.message for issue in issues)


def test_structural_validation_allows_generated_and_manual_override_names():
    config = {"schedule_skip": {"overrides": {
        "manual_schedule": {}, "observe_sources_schedule_2": {"days": ["sun"]},
        "replicate_orders_schedule": {"time_ranges": [{"start": "12:00", "end": "13:00"}]},
    }}}
    assert validate_orchestration_structure(orchestration=config) == []
