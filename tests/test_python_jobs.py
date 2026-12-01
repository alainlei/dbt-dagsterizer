from __future__ import annotations

import json
import sys
from pathlib import Path

import dagster as dg
import pytest

from dbt_dagsterizer.orchestration_config import (
    delete_python_job,
    load_or_create,
    python_job_job_name,
    set_python_job,
    validate_callable_path,
)

CALLABLE = "demo_package.hooks.notify"


def _spec(**overrides) -> dict:
    spec = {
        "name": "notify_ops",
        "asset_name": "notify_ops",
        "model": "fct_sales_daily",
        "upstream_relation": ["dbt", "dwh", "dws", "fct_sales_daily"],
        "callable": CALLABLE,
        "dbt_python_dir": None,
        "group": "python_jobs",
        "description": None,
        "resources": [],
        "kwargs": {},
        "enabled": True,
    }
    spec.update(overrides)
    return spec


def _manifest_with_model(name: str) -> dict:
    return {
        "nodes": {
            f"model.demo.{name}": {
                "resource_type": "model",
                "name": name,
                "fqn": ["demo", "marts", name],
                "tags": [],
                "meta": {},
                "database": "dwh",
                "schema": "dws",
                "identifier": name,
            }
        }
    }


# --- config layer -----------------------------------------------------------


def test_load_or_create_defaults_include_python_jobs(tmp_path: Path):
    data = load_or_create(tmp_path / "dagsterization.yml")
    assert data["python_jobs"] == []


def test_set_and_delete_python_job(tmp_path: Path):
    data = load_or_create(tmp_path / "dagsterization.yml")

    set_python_job(data=data, name="notify_ops", model="fct_sales_daily", callable_=CALLABLE)

    assert data["python_jobs"] == [
        {"name": "notify_ops", "model": "fct_sales_daily", "callable": CALLABLE, "enabled": True}
    ]

    # Re-setting the same name replaces the entry instead of duplicating it
    set_python_job(
        data=data,
        name="notify_ops",
        model="fct_orders",
        callable_="demo_package.hooks.notify_all",
        enabled=False,
        group="hooks",
        description="Notify ops",
        resources=["mssql", "dbt"],
        kwargs={"channel": "#ops"},
    )
    assert len(data["python_jobs"]) == 1
    entry = data["python_jobs"][0]
    assert entry["model"] == "fct_orders"
    assert entry["callable"] == "demo_package.hooks.notify_all"
    assert entry["enabled"] is False
    assert entry["group"] == "hooks"
    assert entry["description"] == "Notify ops"
    assert entry["resources"] == ["dbt", "mssql"]
    assert entry["kwargs"] == {"channel": "#ops"}

    assert delete_python_job(data=data, name="notify_ops") is True
    assert data["python_jobs"] == []
    assert delete_python_job(data=data, name="notify_ops") is False


def test_set_python_job_requires_dotted_callable(tmp_path: Path):
    data = load_or_create(tmp_path / "dagsterization.yml")

    with pytest.raises(ValueError, match="must be a dotted path including a module"):
        set_python_job(data=data, name="broken", model="fct_sales_daily", callable_="notify")


@pytest.mark.parametrize(
    "value",
    ["  ", "notify", "1mod.hooks", "pkg.123hook", "pkg..hook"],
)
def test_validate_callable_path_rejects_invalid_paths(value: str):
    with pytest.raises(ValueError):
        validate_callable_path(value)


@pytest.mark.parametrize("value", ["pkg.hooks.notify", " pkg.hooks.notify "])
def test_validate_callable_path_accepts_and_normalizes(value: str):
    assert validate_callable_path(value) == "pkg.hooks.notify"


# --- spec building ----------------------------------------------------------


def _patch_config(monkeypatch, tmp_path: Path, config: dict) -> None:
    from dbt_dagsterizer.assets.python_jobs import auto_config

    (tmp_path / "dagsterization.yml").write_text(json.dumps(config), encoding="utf-8")
    monkeypatch.setattr(auto_config, "load_manifest", lambda: _manifest_with_model("fct_sales_daily"))
    monkeypatch.setattr(auto_config, "get_dbt_project_dir", lambda: tmp_path)


def test_build_auto_python_job_specs(monkeypatch, tmp_path: Path):
    from dbt_dagsterizer.assets.python_jobs.auto_config import build_auto_python_job_specs

    _patch_config(
        monkeypatch,
        tmp_path,
        {"python_jobs": [{"name": "notify-ops", "model": "fct_sales_daily", "callable": CALLABLE}]},
    )

    specs = build_auto_python_job_specs()
    assert specs == [
        {
            "name": "notify-ops",
            "asset_name": "notify_ops",
            "model": "fct_sales_daily",
            "upstream_relation": ["dbt", "dwh", "dws", "fct_sales_daily"],
            "callable": CALLABLE,
            "dbt_python_dir": None,
            "group": "python_jobs",
            "description": None,
            "resources": [],
            "kwargs": {},
            "enabled": True,
        }
    ]


def test_build_auto_python_job_specs_without_section_skips_manifest(monkeypatch, tmp_path: Path):
    """An unconfigured project must not pay for a dbt manifest parse."""
    from dbt_dagsterizer.assets.python_jobs import auto_config

    _patch_config(monkeypatch, tmp_path, {"timezone": "UTC"})

    def _boom():
        raise AssertionError("load_manifest must not run when python_jobs is empty")

    monkeypatch.setattr(auto_config, "load_manifest", _boom)
    assert auto_config.build_auto_python_job_specs() == []


def test_build_auto_python_job_specs_rejects_missing_model(monkeypatch, tmp_path: Path):
    from dbt_dagsterizer.assets.python_jobs.auto_config import build_auto_python_job_specs

    _patch_config(
        monkeypatch,
        tmp_path,
        {"python_jobs": [{"name": "n", "model": "missing_model", "callable": CALLABLE}]},
    )
    with pytest.raises(ValueError, match="missing dbt model 'missing_model'"):
        build_auto_python_job_specs()


def test_build_auto_python_job_specs_rejects_duplicate_names(monkeypatch, tmp_path: Path):
    from dbt_dagsterizer.assets.python_jobs.auto_config import build_auto_python_job_specs

    entry = {"name": "dup", "model": "fct_sales_daily", "callable": CALLABLE}
    _patch_config(monkeypatch, tmp_path, {"python_jobs": [entry, dict(entry)]})
    with pytest.raises(ValueError, match="Duplicate python_jobs name 'dup'"):
        build_auto_python_job_specs()


def test_build_auto_python_job_specs_rejects_unknown_resource(monkeypatch, tmp_path: Path):
    from dbt_dagsterizer.assets.python_jobs.auto_config import build_auto_python_job_specs

    _patch_config(
        monkeypatch,
        tmp_path,
        {
            "python_jobs": [
                {"name": "n", "model": "fct_sales_daily", "callable": CALLABLE, "resources": ["kafka"]}
            ]
        },
    )
    with pytest.raises(ValueError, match="unknown resources"):
        build_auto_python_job_specs()


def test_build_auto_python_job_specs_rejects_invalid_callable(monkeypatch, tmp_path: Path):
    from dbt_dagsterizer.assets.python_jobs.auto_config import build_auto_python_job_specs

    _patch_config(
        monkeypatch,
        tmp_path,
        {"python_jobs": [{"name": "n", "model": "fct_sales_daily", "callable": "notify"}]},
    )
    with pytest.raises(ValueError, match="dotted path"):
        build_auto_python_job_specs()


# --- dbt_project/python import path ----------------------------------------


@pytest.fixture
def dbt_python_isolated():
    """Undo the sys.path append and drop probe modules, yielding the names to drop.

    Only named modules are removed: restoring sys.modules wholesale makes Dagster
    re-import lazily loaded internals, which then fails on duplicate serializer
    registration.
    """
    original_path = list(sys.path)
    probe_modules: list[str] = []
    yield probe_modules
    sys.path[:] = original_path
    for name in probe_modules:
        sys.modules.pop(name, None)


def test_register_dbt_python_path_appends_directory(tmp_path: Path, dbt_python_isolated):
    from dbt_dagsterizer.assets.python_jobs.auto_config import register_dbt_python_path

    (tmp_path / "python").mkdir()

    added = register_dbt_python_path(dbt_project_dir=tmp_path)

    assert added == str((tmp_path / "python").resolve())
    assert sys.path[-1] == added
    assert register_dbt_python_path(dbt_project_dir=tmp_path) == added
    assert sys.path.count(added) == 1


def test_register_dbt_python_path_skips_missing_directory(tmp_path: Path, dbt_python_isolated):
    from dbt_dagsterizer.assets.python_jobs.auto_config import register_dbt_python_path

    assert register_dbt_python_path(dbt_project_dir=tmp_path) is None
    assert str(tmp_path / "python") not in sys.path


def test_register_dbt_python_path_does_not_shadow_installed_modules(
    tmp_path: Path, monkeypatch, dbt_python_isolated
):
    """Appending keeps an already-importable module of the same name in charge."""
    from dbt_dagsterizer.assets.python_jobs.auto_config import register_dbt_python_path

    installed = tmp_path / "installed"
    installed.mkdir()
    (installed / "shared_probe.py").write_text("ORIGIN = 'installed'\n", encoding="utf-8")
    dbt_project_dir = tmp_path / "dbt_project"
    (dbt_project_dir / "python").mkdir(parents=True)
    (dbt_project_dir / "python" / "shared_probe.py").write_text("ORIGIN = 'dbt_project'\n", encoding="utf-8")

    monkeypatch.syspath_prepend(str(installed))
    register_dbt_python_path(dbt_project_dir=dbt_project_dir)
    dbt_python_isolated.append("shared_probe")

    import shared_probe

    assert shared_probe.ORIGIN == "installed"


def test_specs_register_dbt_python_path(monkeypatch, tmp_path: Path, dbt_python_isolated):
    from dbt_dagsterizer.assets.python_jobs import auto_config

    (tmp_path / "python").mkdir()
    _patch_config(
        monkeypatch,
        tmp_path,
        {"python_jobs": [{"name": "n", "model": "fct_sales_daily", "callable": "hello_world.write_hello"}]},
    )

    auto_config.build_auto_python_job_specs()

    assert str((tmp_path / "python").resolve()) in sys.path


def test_specs_without_section_leave_sys_path_untouched(monkeypatch, tmp_path: Path, dbt_python_isolated):
    """Extending the import path is scoped to projects that use python_jobs."""
    from dbt_dagsterizer.assets.python_jobs import auto_config

    (tmp_path / "python").mkdir()
    _patch_config(monkeypatch, tmp_path, {"timezone": "UTC"})

    auto_config.build_auto_python_job_specs()

    assert str((tmp_path / "python").resolve()) not in sys.path


def test_callable_resolves_and_runs_from_dbt_project_python(monkeypatch, tmp_path: Path, dbt_python_isolated):
    """A bare '<module>.<fn>' callable against dbt_project/python must execute."""
    from dbt_dagsterizer.assets.python_jobs import auto_config
    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    python_dir = tmp_path / "python"
    python_dir.mkdir()
    (python_dir / "hello_world.py").write_text(
        "from pathlib import Path\n"
        "\n"
        "def write_hello(context, out_dir='.'):\n"
        "    path = Path(out_dir) / 'hello.txt'\n"
        "    path.write_text('hello world', encoding='utf-8')\n"
        "    return {'path': str(path), 'context_seen': context is not None}\n",
        encoding="utf-8",
    )
    _patch_config(
        monkeypatch,
        tmp_path,
        {
            "python_jobs": [
                {
                    "name": "hello",
                    "model": "fct_sales_daily",
                    "callable": "hello_world.write_hello",
                    "kwargs": {"out_dir": str(tmp_path)},
                }
            ]
        },
    )

    specs = auto_config.build_auto_python_job_specs()
    assert [spec["callable"] for spec in specs] == ["hello_world.write_hello"]
    dbt_python_isolated.append("hello_world")

    result = dg.materialize(build_python_job_assets(specs=specs), resources={})
    assert result.success
    assert (tmp_path / "hello.txt").read_text(encoding="utf-8") == "hello world"

    metadata = result.get_asset_materialization_events()[0].event_specific_data.materialization.metadata
    assert metadata["context_seen"].value is True
    assert Path(str(metadata["path"].value)) == tmp_path / "hello.txt"


def test_specs_record_dbt_python_dir(monkeypatch, tmp_path: Path, dbt_python_isolated):
    from dbt_dagsterizer.assets.python_jobs import auto_config

    (tmp_path / "python").mkdir()
    _patch_config(
        monkeypatch,
        tmp_path,
        {"python_jobs": [{"name": "n", "model": "fct_sales_daily", "callable": "hello_world.write_hello"}]},
    )

    specs = auto_config.build_auto_python_job_specs()
    assert specs[0]["dbt_python_dir"] == str((tmp_path / "python").resolve())


def test_ensure_spec_python_dir_ignores_missing_record():
    from dbt_dagsterizer.assets.python_jobs.auto_config import ensure_spec_python_dir_on_path

    assert ensure_spec_python_dir_on_path({}) is None
    assert ensure_spec_python_dir_on_path({"dbt_python_dir": None}) is None
    assert ensure_spec_python_dir_on_path({"dbt_python_dir": ""}) is None


def test_run_restores_dbt_python_dir_in_the_run_process(monkeypatch, tmp_path: Path, dbt_python_isolated):
    """A step may run where the code location was never imported, so the runner has to
    re-append dbt_project/python before importing the callable."""
    from dbt_dagsterizer.assets.python_jobs import auto_config
    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    python_dir = tmp_path / "python"
    python_dir.mkdir()
    (python_dir / "late_probe.py").write_text(
        "def run(context):\n    return {'ran': True}\n",
        encoding="utf-8",
    )
    _patch_config(
        monkeypatch,
        tmp_path,
        {"python_jobs": [{"name": "late", "model": "fct_sales_daily", "callable": "late_probe.run"}]},
    )

    specs = auto_config.build_auto_python_job_specs()
    dbt_python_isolated.append("late_probe")
    registered = str(python_dir.resolve())

    # Simulate the run process: same definitions, no load-time sys.path entry.
    sys.path[:] = [entry for entry in sys.path if entry != registered]

    result = dg.materialize(build_python_job_assets(specs=specs), resources={})
    assert result.success
    assert registered in sys.path
    metadata = result.get_asset_materialization_events()[0].event_specific_data.materialization.metadata
    assert metadata["ran"].value is True


# --- asset definitions ------------------------------------------------------


def test_build_python_job_assets_definition_shape():
    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    assets = build_python_job_assets(specs=[_spec(resources=["mssql"])])
    assert len(assets) == 1
    asset_def = assets[0]

    assert asset_def.key == dg.AssetKey(["python_jobs", "notify_ops"])
    assert dg.AssetKey(["dbt", "dwh", "dws", "fct_sales_daily"]) in asset_def.dependency_keys
    assert asset_def.get_asset_spec(asset_def.key).automation_condition is not None
    assert asset_def.group_names_by_key[asset_def.key] == "python_jobs"
    assert "mssql" in asset_def.required_resource_keys

    disabled_assets = build_python_job_assets(specs=[_spec(enabled=False)])
    disabled = disabled_assets[0]
    assert disabled.get_asset_spec(disabled.key).automation_condition is None


def test_build_python_job_asset_custom_group_and_description():
    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    asset_def = build_python_job_assets(specs=[_spec(group="ops-hooks", description="Ping the on-call")])[0]
    assert asset_def.group_names_by_key[asset_def.key] == "ops_hooks"
    assert asset_def.get_asset_spec(asset_def.key).description == "Ping the on-call"


def test_python_job_eager_condition_triggers_after_upstream_materialization(hooks_module):
    """The python job must fire when the latest upstream partition materializes,
    even when historical upstream partitions were never materialized."""
    from datetime import datetime, timedelta, timezone

    import demo_package.hooks as hooks

    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    start_date = (datetime.now(timezone.utc) - timedelta(days=5)).strftime("%Y-%m-%d")
    partitions_def = dg.DailyPartitionsDefinition(start_date=start_date)
    upstream_key = dg.AssetKey(["dbt", "dwh", "dws", "fct_sales_daily"])
    job_key = dg.AssetKey(["python_jobs", "notify_ops"])

    @dg.asset(key=upstream_key, partitions_def=partitions_def)
    def upstream():
        return None

    assets = build_python_job_assets(specs=[_spec()])
    defs = dg.Definitions(assets=[upstream, *assets], resources={})
    instance = dg.DagsterInstance.ephemeral()

    # Baseline: nothing materialized yet, nothing requested.
    result = dg.evaluate_automation_conditions(defs=defs, instance=instance)
    assert result.get_num_requested(job_key) == 0

    # Materialize only the latest partition; older partitions stay missing.
    latest_partition = partitions_def.get_last_partition_key()
    assert dg.materialize([upstream], instance=instance, partition_key=latest_partition).success

    result = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=result.cursor)
    assert result.get_num_requested(job_key) == 1
    assert hooks.CALLS == []

    # Run the requested materialization: the callable actually executes.
    assert dg.materialize(assets, instance=instance).success
    assert hooks.CALLS == [("notify", True, None)]

    # Idle tick: no upstream activity, no new request.
    result = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=result.cursor)
    assert result.get_num_requested(job_key) == 0

    # Re-materializing the same live partition fires the python job again.
    assert dg.materialize([upstream], instance=instance, partition_key=latest_partition).success
    result = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=result.cursor)
    assert result.get_num_requested(job_key) == 1


# --- callable execution -----------------------------------------------------


@pytest.fixture
def hooks_module(tmp_path: Path, monkeypatch):
    """Install an importable `demo_package.hooks` module recording its calls."""
    package = tmp_path / "demo_package"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "hooks.py").write_text(
        "CALLS = []\n"
        "\n"
        "def notify(context, channel=None):\n"
        "    CALLS.append(('notify', context is not None, channel))\n"
        "    return {'channel': channel, 'sent': True}\n"
        "\n"
        "def ping():\n"
        "    CALLS.append(('ping',))\n"
        "\n"
        "def broken(context):\n"
        "    CALLS.append(('broken',))\n"
        "    raise RuntimeError('hook failed')\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    yield
    sys.modules.pop("demo_package", None)
    sys.modules.pop("demo_package.hooks", None)


def test_python_job_asset_invokes_callable_with_context_and_kwargs(hooks_module):
    import demo_package.hooks as hooks

    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    assets = build_python_job_assets(specs=[_spec(kwargs={"channel": "#ops"})])
    result = dg.materialize(assets, resources={})

    assert result.success
    assert hooks.CALLS == [("notify", True, "#ops")]

    events = result.get_asset_materialization_events()
    metadata = {k: v.value for k, v in events[0].event_specific_data.materialization.metadata.items()}
    assert metadata["sent"] is True
    assert metadata["channel"] == "#ops"
    assert metadata["callable"] == CALLABLE
    assert metadata["upstream_dbt_model"] == "fct_sales_daily"


def test_python_job_asset_supports_zero_argument_callable(hooks_module):
    import demo_package.hooks as hooks

    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    assets = build_python_job_assets(specs=[_spec(callable="demo_package.hooks.ping")])
    assert dg.materialize(assets, resources={}).success
    assert hooks.CALLS == [("ping",)]


def test_python_job_asset_exposes_declared_resources(hooks_module):
    import demo_package.hooks as hooks

    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    assets = build_python_job_assets(specs=[_spec(callable="demo_package.hooks.notify", resources=["mssql"])])
    result = dg.materialize(assets, resources={"mssql": object()})
    assert result.success
    assert hooks.CALLS == [("notify", True, None)]


def test_python_job_asset_failure_surfaces_callable_error(hooks_module):
    from dbt_dagsterizer.assets.python_jobs.factory import build_python_job_assets

    assets = build_python_job_assets(specs=[_spec(callable="demo_package.hooks.broken")])
    result = dg.materialize(assets, resources={}, raise_on_error=False)
    assert not result.success

    failure = result.get_step_failure_events()[0]
    assert "hook failed" in str(failure.event_specific_data.error)


def test_load_callable_reports_missing_module_and_attribute():
    from dbt_dagsterizer.assets.python_jobs.runner import load_callable

    with pytest.raises(RuntimeError, match="Failed to import module") as missing:
        load_callable("no_such_package_xyz.hooks.notify")
    assert "importable" in str(missing.value)
    assert "dbt_project/python" in str(missing.value)

    with pytest.raises(RuntimeError, match="relative to dbt_project/python"):
        load_callable("dbt_project.python.hello_world.write_hello")

    with pytest.raises(RuntimeError, match="has no attribute"):
        load_callable("json.definitely_not_there")


# --- jobs -------------------------------------------------------------------


def test_build_python_job_jobs_selects_the_python_job_asset():
    from dbt_dagsterizer.jobs.python_jobs.factory import build_python_job_jobs

    jobs = build_python_job_jobs([{"name": python_job_job_name("notify_ops"), "asset_name": "notify_ops"}])
    assert len(jobs) == 1
    assert jobs[0].name == "notify_ops_job"


# --- validation -------------------------------------------------------------


def _structure_errors(config: dict) -> list[str]:
    from dbt_dagsterizer.cli_parts.validation import validate_orchestration_structure

    issues = validate_orchestration_structure(orchestration=config)
    return [i.message for i in issues if i.level == "error"]


def test_validation_accepts_wellformed_python_job():
    config = {"python_jobs": [{"name": "notify_ops", "model": "fct_sales_daily", "callable": CALLABLE}]}
    assert _structure_errors(config) == []


def test_validation_rejects_missing_fields_and_bad_callable():
    errors = _structure_errors({"python_jobs": [{"name": "n"}]})
    assert any(".model must be non-empty" in m for m in errors)
    assert any(".callable must be a non-empty dotted path" in m for m in errors)


def test_validation_rejects_unrecognized_field():
    errors = _structure_errors(
        {
            "python_jobs": [
                {
                    "name": "n",
                    "model": "m",
                    "callable": CALLABLE,
                    "partitions": "daily",
                }
            ]
        }
    )
    assert any("unrecognized field 'partitions'" in m for m in errors)


def test_validation_rejects_duplicate_names():
    entry = {"name": "dup", "model": "m", "callable": CALLABLE}
    errors = _structure_errors({"python_jobs": [entry, dict(entry)]})
    assert any("duplicates an existing name" in m for m in errors)


def test_validation_rejects_unknown_resource():
    errors = _structure_errors(
        {"python_jobs": [{"name": "n", "model": "m", "callable": CALLABLE, "resources": ["kafka"]}]}
    )
    assert any("unknown resource(s)" in m for m in errors)


def test_validation_rejects_job_name_collision_with_group_job():
    errors = _structure_errors(
        {
            "jobs": {"notify_ops_job": {"models": ["orders"]}},
            "python_jobs": [{"name": "notify_ops", "model": "m", "callable": CALLABLE}],
        }
    )
    assert any("would generate job name 'notify_ops_job'" in m for m in errors)


def test_validation_requires_list():
    assert any("python_jobs must be a list" in m for m in _structure_errors({"python_jobs": {"a": 1}}))


# --- end-to-end definition loading -----------------------------------------

_INTEGRATION_YML = """\
version: 1
timezone: UTC
partitions: {}
jobs: {}
asset_jobs:
  - fact_orders
schedules: {}
partition_change:
  detectors: []
  propagators: []
replication:
  enabled: false
  entries: []
ssrs_reports: []
python_jobs:
  - name: hello-world
    model: fact_orders
    callable: report_hook.write_hello
    enabled: true
    kwargs:
      out_dir: "."
"""


def _make_dbt_project(tmp_path: Path) -> Path:
    dbt_project_dir = tmp_path / "dbt_project"
    (dbt_project_dir / "models").mkdir(parents=True)
    (dbt_project_dir / "python").mkdir(parents=True)
    (dbt_project_dir / "dbt_project.yml").write_text(
        "name: demo\nprofile: demo\nconfig-version: 2\nversion: '1.0.0'\nmodel-paths: ['models']\n",
        encoding="utf-8",
    )
    (dbt_project_dir / "profiles.yml").write_text(
        "demo:\n  target: dev\n  outputs:\n    dev:\n      type: starrocks\n      host: localhost\n"
        "      port: 9030\n      user: root\n      password: ''\n      schema: demo\n",
        encoding="utf-8",
    )
    (dbt_project_dir / "packages.yml").write_text("packages: []\n", encoding="utf-8")
    (dbt_project_dir / "models" / "fact_orders.sql").write_text("select 1 as id\n", encoding="utf-8")
    (dbt_project_dir / "python" / "report_hook.py").write_text(
        "def write_hello(context, out_dir='.'):\n    return {'out_dir': out_dir}\n",
        encoding="utf-8",
    )
    (dbt_project_dir / "dagsterization.yml").write_text(_INTEGRATION_YML, encoding="utf-8")
    return dbt_project_dir


def test_python_job_definitions_load_end_to_end(tmp_path: Path, monkeypatch, dbt_python_isolated):
    """build_definitions() must expose the python-job asset, its job, and the dbt path."""
    from click.testing import CliRunner

    from dbt_dagsterizer import partitions
    from dbt_dagsterizer.api import build_definitions
    from dbt_dagsterizer.cli import cli

    monkeypatch.setenv("LUBAN_DBT_PREPARE_ON_LOAD", "1")
    monkeypatch.setenv("LUBAN_DEFAULT_DBT_TARGET", "dev")
    monkeypatch.setenv("STARROCKS_HOST", "mock_host")
    monkeypatch.setenv("STARROCKS_PORT", "9030")
    monkeypatch.setenv("STARROCKS_USER", "mock_user")
    monkeypatch.setenv("STARROCKS_PASSWORD", "mock_pass")

    # build_definitions memoises into module globals; own this test's definitions.
    import dbt_dagsterizer.assets.dbt.assets as dbt_assets
    import dbt_dagsterizer.jobs.dbt.jobs as dbt_jobs
    import dbt_dagsterizer.jobs.replication as replication_jobs
    import dbt_dagsterizer.schedules.dbt.schedules as dbt_schedules

    monkeypatch.setattr(dbt_jobs, "_dbt_jobs_by_name", None)
    monkeypatch.setattr(dbt_schedules, "_dbt_schedules", None)
    monkeypatch.setattr(dbt_assets, "_dbt_assets_def", None)
    monkeypatch.setattr(replication_jobs, "_replication_jobs", None)
    monkeypatch.setattr(replication_jobs, "_replication_jobs_by_name", None)
    monkeypatch.setattr(partitions, "_daily_partitions_def", None)
    monkeypatch.setattr(partitions, "_daily_partitions_tz", None)

    dbt_project_dir = _make_dbt_project(tmp_path)

    validation = CliRunner().invoke(cli, ["meta", "validate", "--dbt-project-dir", str(dbt_project_dir)])
    assert validation.exit_code == 0, validation.output

    defs = build_definitions(dbt_project_dir=dbt_project_dir, default_dbt_target="dev")
    repo = defs.get_repository_def()

    asset_keys = {node.key for node in repo.asset_graph.assets_defs}
    assert dg.AssetKey(["python_jobs", "hello_world"]) in asset_keys

    job_names = {job.name for job in repo.get_all_jobs()}
    assert "hello_world_job" in job_names

    # Loading the section put dbt_project/python on the import path, so the declared
    # callable resolves in the code-location process.
    assert str((dbt_project_dir / "python").resolve()) in sys.path
    from dbt_dagsterizer.assets.python_jobs.runner import load_callable

    dbt_python_isolated.append("report_hook")
    assert load_callable("report_hook.write_hello")(None, out_dir=".") == {"out_dir": "."}


# --- resource registry ------------------------------------------------------


def test_resource_keys_match_get_resources(tmp_path: Path, monkeypatch):
    from dbt_dagsterizer.resources import RESOURCE_KEYS, get_resources

    (tmp_path / "dbt_project.yml").write_text("name: demo\nprofile: demo\n", encoding="utf-8")
    (tmp_path / "profiles.yml").write_text("demo: {}\n", encoding="utf-8")
    monkeypatch.setattr("dbt_dagsterizer.resources.dbt.get_dbt_project_dir", lambda: tmp_path)
    monkeypatch.setattr("dbt_dagsterizer.resources.dbt.get_dbt_profiles_dir", lambda: tmp_path)

    assert tuple(get_resources().keys()) == RESOURCE_KEYS


# --- CLI --------------------------------------------------------------------


def test_cli_python_job_and_delete(tmp_path: Path):
    from click.testing import CliRunner

    from dbt_dagsterizer.cli import cli

    dbt_project = tmp_path / "dbt_project"
    dbt_project.mkdir()
    runner = CliRunner()

    result = runner.invoke(
        cli,
        ["meta", "init", "--dbt-project-dir", str(dbt_project), "--no-parse"],
    )
    assert result.exit_code == 0, result.output

    result = runner.invoke(
        cli,
        [
            "meta",
            "python-job",
            "--dbt-project-dir",
            str(dbt_project),
            "--name",
            "notify_ops",
            "--model",
            "fct_sales_daily",
            "--callable",
            CALLABLE,
            "--resources",
            "mssql",
            "--kwargs",
            "channel=#ops,urgent=true",
            "--no-prepare",
        ],
    )
    assert result.exit_code == 0, result.output

    orch_path = dbt_project / "dagsterization.yml"
    text = orch_path.read_text(encoding="utf-8")
    assert "python_jobs:" in text
    assert "notify_ops" in text
    assert CALLABLE in text

    from ruamel.yaml import YAML

    with orch_path.open("r", encoding="utf-8") as f:
        data = YAML().load(f)
    entry = data["python_jobs"][0]
    assert entry["resources"] == ["mssql"]
    assert entry["kwargs"] == {"channel": "#ops", "urgent": "true"}

    result = runner.invoke(
        cli,
        [
            "meta",
            "python-job",
            "--dbt-project-dir",
            str(dbt_project),
            "--name",
            "notify_ops",
            "--model",
            "fct_sales_daily",
            "--callable",
            "notify",
            "--no-prepare",
        ],
    )
    assert result.exit_code != 0
    assert "dotted path" in result.output

    result = runner.invoke(
        cli,
        ["meta", "python-job-delete", "--dbt-project-dir", str(dbt_project), "--name", "notify_ops", "--no-prepare"],
    )
    assert result.exit_code == 0, result.output
    with orch_path.open("r", encoding="utf-8") as f:
        data = YAML().load(f)
    assert data["python_jobs"] == []

    result = runner.invoke(
        cli,
        ["meta", "python-job-delete", "--dbt-project-dir", str(dbt_project), "--name", "notify_ops", "--no-prepare"],
    )
    assert result.exit_code != 0
    assert "not found" in result.output
