from __future__ import annotations

import importlib.util
import subprocess
import sys
from contextvars import copy_context
from pathlib import Path
from unittest.mock import Mock

import pytest
from click.testing import CliRunner
from dbt.adapters import factory
from dbt.config.profile import Profile, read_profile
from dbt.config.renderer import ProfileRenderer
from dbt.flags import get_flags
from dbt.include.global_project import PACKAGE_PATH as DBT_GLOBAL_PROJECT_PATH
from dbt_common.context import set_invocation_context
from jinja2 import Environment, StrictUndefined

from dbt_dagsterizer.cli import cli


def _make_local_dbt_dagsterizer_checkout(path: Path, *, project_name: str = "dbt-dagsterizer") -> Path:
    path.mkdir(parents=True, exist_ok=True)
    (path / "pyproject.toml").write_text(
        f'[project]\nname = "{project_name}"\nversion = "0.0.0"\n',
        encoding="utf-8",
    )
    return path


def _run_rendered_pre_gen_hook(
    tmp_path: Path,
    *,
    default_env: str = "development",
    schedule_timezone: str = "UTC",
) -> subprocess.CompletedProcess[str]:
    hook_template = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "dbt_dagsterizer"
        / "project_templates"
        / "luban-dagster-dbt-starrocks-code-location-source-template"
        / "hooks"
        / "pre_gen_project.py"
    )
    rendered = (
        hook_template.read_text(encoding="utf-8")
        .replace("{{ cookiecutter.default_env }}", default_env)
        .replace("{{ cookiecutter.schedule_timezone }}", schedule_timezone)
    )
    script_path = tmp_path / "pre_gen_project.py"
    script_path.write_text(rendered, encoding="utf-8")
    return subprocess.run(
        [sys.executable, str(script_path)],
        capture_output=True,
        text=True,
    )


def test_project_init_renders_into_output_dir(tmp_path: Path):
    runner = CliRunner()
    out_dir = tmp_path / "out"

    result = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(out_dir),
            "--project-name",
            "Demo App",
            "--author-name",
            "Demo",
            "--author-email",
            "demo@example.com",
        ],
    )
    assert result.exit_code == 0, result.output
    project_root = out_dir / "demo-app"
    assert project_root.exists()
    assert (project_root / "pyproject.toml").exists()
    assert (project_root / "dbt_project" / "dbt_project.yml").exists()
    assert list((project_root / "dbt_project" / "models").rglob("*.sql")) == []
    assert (project_root / "dbt_project" / ".dbt_dagsterizer_template").exists()
    assert (project_root / "dbt_project" / "macros" / "dbt_dagsterizer").exists()
    assert any((project_root / "dbt_project" / "macros" / "dbt_dagsterizer").rglob("*.sql"))

    env_example = (project_root / ".env.example").read_text(encoding="utf-8")
    assert "DAGSTER_MAX_CONCURRENT_RUNS=2" in env_example
    assert f"DAGSTER_HOME={project_root / 'dagster_home'}" in env_example
    assert f"LUBAN_REPO_ROOT={project_root}" in env_example
    for setting in (
        "DBT_MSSQL_HOST=",
        "DBT_MSSQL_PORT=1433",
        "DBT_MSSQL_DATABASE=",
        "DBT_MSSQL_SCHEMA=dbo",
        "DBT_MSSQL_USER=",
        "DBT_ENV_SECRET_MSSQL_PASSWORD=",
    ):
        assert f"# {setting}" in env_example.splitlines()
        assert setting not in env_example.splitlines()
    assert "DBT_TARGET=development" in env_example.splitlines()
    assert "DBT_MSSQL_TARGET=sqlserver_development" in env_example.splitlines()
    assert "dbt_targets" not in env_example
    assert (project_root / "dagster_home" / "dagster.yaml").exists()
    assert not (project_root / "docker").exists()

    definitions_py = project_root / "src" / "demo_app" / "definitions.py"
    assert definitions_py.exists()
    content = definitions_py.read_text(encoding="utf-8")
    assert "REPO_ROOT = Path(__file__).resolve().parents[2]" in content
    assert 'os.environ.setdefault("LUBAN_REPO_ROOT", str(REPO_ROOT))' in content
    assert 'os.environ.setdefault("DBT_PROJECT_DIR", str(DBT_PROJECT_DIR))' in content
    assert 'os.environ.setdefault("DBT_PROFILES_DIR", str(DBT_PROJECT_DIR))' in content
    assert "dbt_project_dir=DBT_PROJECT_DIR" in content

    dagsterization = (project_root / "dbt_project" / "dagsterization.yml").read_text(encoding="utf-8")
    assert "timezone: UTC" in dagsterization
    assert "model_destinations:" not in dagsterization
    assert "dbt_targets:" not in dagsterization
    profile = read_profile(str(project_root / "dbt_project"))["demo_app"]
    assert profile["target"] == "{{ env_var('DBT_TARGET', 'development') }}"
    for target in ("development", "sandbox", "production"):
        assert profile["outputs"][target]["type"] == "starrocks"
    assert profile["outputs"]["sqlserver_development"] == {
        "type": "sqlserver",
        "driver": "ODBC Driver 18 for SQL Server",
        "server": "{{ env_var('DBT_MSSQL_HOST') }}",
        "port": "{{ env_var('DBT_MSSQL_PORT', '1433') | as_number }}",
        "database": "{{ env_var('DBT_MSSQL_DATABASE') }}",
        "schema": "{{ env_var('DBT_MSSQL_SCHEMA', 'dbo') }}",
        "user": "{{ env_var('DBT_MSSQL_USER') }}",
        "password": "{{ env_var('DBT_ENV_SECRET_MSSQL_PASSWORD') }}",
        "encrypt": True,
        "trust_cert": False,
        "threads": "{{ env_var('DBT_THREADS', '4') | as_number }}",
    }
    pyproject = (project_root / "pyproject.toml").read_text(encoding="utf-8")
    assert "dbt-dagsterizer[mssql]" not in pyproject
    assert "dbt-sqlserver" not in pyproject


def test_generated_profile_renders_without_inactive_mssql_credentials_or_adapter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    result = CliRunner().invoke(
        cli,
        ["project", "init", "--output-dir", str(tmp_path), "--project-name", "Demo App"],
    )
    assert result.exit_code == 0, result.output
    profiles = read_profile(str(tmp_path / "demo-app" / "dbt_project"))
    load_plugin = factory.load_plugin

    def load_without_sqlserver(name: str):
        if name == "sqlserver":
            raise ModuleNotFoundError("The optional SQL Server adapter is not installed")
        return load_plugin(name)

    adapter_loader = Mock(side_effect=load_without_sqlserver)
    monkeypatch.setattr(factory, "load_plugin", adapter_loader)
    monkeypatch.setattr(get_flags(), "LOG_CACHE_EVENTS", False, raising=False)

    def render():
        set_invocation_context({"DBT_MSSQL_TARGET": "sqlserver_development"})
        renderer = ProfileRenderer()
        profile = Profile.from_raw_profiles(profiles, "demo_app", renderer)
        assert not any(
            key.startswith(("DBT_MSSQL_", "DBT_ENV_SECRET_MSSQL_"))
            for key in renderer.ctx_obj.env_vars
        )
        return profile

    profile = copy_context().run(render)
    assert profile.target_name == "development"
    assert profile.credentials.type == "starrocks"
    assert profile.threads == 4
    adapter_loader.assert_called_once_with("starrocks")


@pytest.mark.skipif(
    importlib.util.find_spec("dbt.adapters.sqlserver") is None,
    reason="optional dbt-sqlserver adapter",
)
def test_generated_mssql_profile_renders_environment_settings(tmp_path: Path, monkeypatch):
    result = CliRunner().invoke(
        cli,
        ["project", "init", "--output-dir", str(tmp_path), "--project-name", "Demo App"],
    )
    assert result.exit_code == 0, result.output
    profiles = read_profile(str(tmp_path / "demo-app" / "dbt_project"))
    monkeypatch.setattr(get_flags(), "LOG_CACHE_EVENTS", False, raising=False)

    def render():
        set_invocation_context({
            "DBT_TARGET": "development",
            "DBT_MSSQL_TARGET": "sqlserver_development",
            "DBT_MSSQL_HOST": "localhost",
            "DBT_MSSQL_PORT": "1434",
            "DBT_MSSQL_DATABASE": "test_warehouse",
            "DBT_MSSQL_SCHEMA": "reporting",
            "DBT_MSSQL_USER": "test_user",
            "DBT_ENV_SECRET_MSSQL_PASSWORD": "test_password",
            "DBT_THREADS": "2",
        })
        return Profile.from_raw_profiles(
            profiles, "demo_app", ProfileRenderer(), target_override="sqlserver_development"
        )

    profile = copy_context().run(render)
    assert profile.target_name == "sqlserver_development"
    assert profile.threads == 2
    credentials = profile.credentials
    assert credentials.type == "sqlserver"
    assert credentials.driver == "ODBC Driver 18 for SQL Server"
    assert credentials.host == "localhost"
    assert credentials.port == 1434
    assert credentials.database == "test_warehouse"
    assert credentials.schema == "reporting"
    assert credentials.UID == "test_user"
    assert credentials.PWD == "test_password"
    assert credentials.encrypt is True
    assert credentials.trust_cert is False


@pytest.mark.parametrize(
    ("target_type", "custom_schema", "expected_schema", "uses_layer_schema"),
    [
        ("starrocks", None, "starrocks_layer", True),
        ("starrocks", "  explicit_database  ", "explicit_database", False),
        ("sqlserver", None, "analytics", False),
        ("sqlserver", "  reporting  ", "analytics_reporting", False),
        ("sqlserver", "", "analytics_", False),
    ],
)
def test_template_generate_schema_name_is_adapter_aware(
    target_type: str, custom_schema: str | None, expected_schema: str, uses_layer_schema: bool
):
    template_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "dbt_dagsterizer"
        / "project_templates"
        / "luban-dagster-dbt-starrocks-code-location-source-template"
        / "{{cookiecutter.output_name}}"
        / "dbt_project"
        / "macros"
        / "dbt_dagsterizer"
        / "generate_schema_name.sql"
    )
    default_macro_path = (
        Path(DBT_GLOBAL_PROJECT_PATH) / "macros" / "get_custom_name" / "get_custom_schema.sql"
    )
    environment = Environment(undefined=StrictUndefined)
    target = {"type": target_type, "schema": "analytics"}
    dbt_macros = environment.from_string(
        default_macro_path.read_text(encoding="utf-8")
    ).make_module({"target": target})
    layer_schema = Mock(return_value="starrocks_layer")
    macros = environment.from_string(template_path.read_text(encoding="utf-8")).make_module(
        {"target": target, "dbt": dbt_macros, "starrocks_layer_schema": layer_schema}
    )
    node = {"name": "orders"}

    assert macros.generate_schema_name(custom_schema, node).strip() == expected_schema
    if uses_layer_schema:
        layer_schema.assert_called_once_with(node)
    else:
        layer_schema.assert_not_called()


def test_project_init_namespace_affects_env_defaults(tmp_path: Path):
    runner = CliRunner()
    out_dir = tmp_path / "out"

    result = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(out_dir),
            "--project-name",
            "Demo App",
            "--namespace",
            "Demo Project",
        ],
    )
    assert result.exit_code == 0, result.output

    project_root = out_dir / "demo-app"
    env_example = (project_root / ".env.example").read_text(encoding="utf-8")
    assert "OTEL_SERVICE_NAME=demo_project/demo_app" in env_example
    assert "service.namespace=demo_project" in env_example
    assert "STARROCKS_DWS_DB=demo_project_demo_app_dws_" in env_example


def test_project_init_renders_requested_schedule_timezone(tmp_path: Path):
    runner = CliRunner()
    out_dir = tmp_path / "out"

    result = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(out_dir),
            "--project-name",
            "Demo App",
            "--schedule-timezone",
            "Asia/Macau",
        ],
    )
    assert result.exit_code == 0, result.output

    dagsterization = (out_dir / "demo-app" / "dbt_project" / "dagsterization.yml").read_text(encoding="utf-8")
    assert "timezone: Asia/Macau" in dagsterization


def test_project_init_rejects_invalid_schedule_timezone(tmp_path: Path):
    runner = CliRunner()

    result = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(tmp_path / "out"),
            "--project-name",
            "Demo App",
            "--schedule-timezone",
            "Mars/Olympus_Mons",
        ],
    )
    assert result.exit_code != 0
    assert "invalid timezone" in result.output


def test_template_pre_gen_hook_accepts_valid_schedule_timezone(tmp_path: Path):
    result = _run_rendered_pre_gen_hook(tmp_path, schedule_timezone="Asia/Macau")
    assert result.returncode == 0, result.stderr


def test_template_pre_gen_hook_rejects_invalid_schedule_timezone(tmp_path: Path):
    result = _run_rendered_pre_gen_hook(tmp_path, schedule_timezone="Mars/Olympus_Mons")
    assert result.returncode != 0
    assert "Invalid cookiecutter.schedule_timezone" in result.stderr


def test_project_init_output_name_overrides_folder_name(tmp_path: Path):
    runner = CliRunner()
    out_dir = tmp_path / "out"

    result = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(out_dir),
            "--project-name",
            "Demo App",
            "--output-name",
            "custom-dir",
        ],
    )
    assert result.exit_code == 0, result.output
    project_root = out_dir / "custom-dir"
    assert project_root.exists()
    assert (project_root / "pyproject.toml").exists()
    assert (project_root / "src" / "demo_app").exists()


def test_project_init_errors_when_output_dir_exists_without_force(tmp_path: Path):
    runner = CliRunner()
    out_dir = tmp_path / "out"
    (out_dir / "demo-app").mkdir(parents=True, exist_ok=True)

    result = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(out_dir),
            "--project-name",
            "Demo App",
        ],
    )
    assert result.exit_code != 0
    assert "Output directory already exists" in result.output


def test_project_init_local_path_renders_file_url_dependency(tmp_path: Path):
    runner = CliRunner()
    out_dir = tmp_path / "out"
    checkout = _make_local_dbt_dagsterizer_checkout(tmp_path / "dbt-dagsterizer")

    result = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(out_dir),
            "--project-name",
            "Demo App",
            "--local-dbt-dagsterizer-path",
            str(checkout),
        ],
    )

    assert result.exit_code == 0, result.output
    pyproject = (out_dir / "demo-app" / "pyproject.toml").read_text(encoding="utf-8")
    assert f'"dbt-dagsterizer @ {checkout.resolve().as_uri()}"' in pyproject


def test_project_init_local_path_requires_dbt_dagsterizer_checkout(tmp_path: Path):
    runner = CliRunner()
    out_dir = tmp_path / "out"
    checkout = _make_local_dbt_dagsterizer_checkout(tmp_path / "not-dagsterizer", project_name="other")

    result = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(out_dir),
            "--project-name",
            "Demo App",
            "--local-dbt-dagsterizer-path",
            str(checkout),
        ],
    )

    assert result.exit_code != 0
    assert "must point to a dbt-dagsterizer checkout" in result.output


def test_project_init_local_path_is_mutually_exclusive_with_version_flags(tmp_path: Path):
    runner = CliRunner()
    checkout = _make_local_dbt_dagsterizer_checkout(tmp_path / "dbt-dagsterizer")

    result_with_version = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(tmp_path / "out-version"),
            "--project-name",
            "Demo App",
            "--local-dbt-dagsterizer-path",
            str(checkout),
            "--dbt-dagsterizer-version",
            "0.3.1",
        ],
    )
    assert result_with_version.exit_code != 0
    assert "mutually exclusive" in result_with_version.output

    result_with_no_pin = runner.invoke(
        cli,
        [
            "project",
            "init",
            "--output-dir",
            str(tmp_path / "out-no-pin"),
            "--project-name",
            "Demo App",
            "--local-dbt-dagsterizer-path",
            str(checkout),
            "--no-pin-dbt-dagsterizer",
        ],
    )
    assert result_with_no_pin.exit_code != 0
    assert "mutually exclusive" in result_with_no_pin.output
