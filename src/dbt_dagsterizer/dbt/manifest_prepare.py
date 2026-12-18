from __future__ import annotations

import json
from pathlib import Path
from threading import RLock
from typing import Any

from dagster_dbt import DbtCliResource
from filelock import FileLock

from ..env_utils import dotenv_overrides_for_dbt_project, temporary_env
from ..manifest_inputs import (
    current_manifest_inputs,
    should_refresh_manifest,
    write_manifest_inputs,
)
from ..otel import otel_child_span

_PREPARATION_LOCK = RLock()


def manifest_path(dbt_project_dir: Path, target_path: Path | None = None) -> Path:
    return (target_path or dbt_project_dir / "target") / "manifest.json"


def _should_run_deps(project_dir: Path) -> bool:
    for name in ("packages.yml", "dependencies.yml"):
        path = project_dir / name
        if path.exists() and any(
            line.lstrip().startswith("-") for line in path.read_text(encoding="utf-8").splitlines()
        ):
            return True
    return False


def run_dbt_parse(
    *,
    dbt_project_dir: Path,
    dbt_profiles_dir: Path,
    dbt_target: str,
    target_path: Path | None = None,
    fingerprint: str | None = None,
) -> None:
    isolated = target_path is not None
    target_path = target_path or dbt_project_dir / "target"
    target_path.mkdir(parents=True, exist_ok=True)
    env = {"DBT_PROJECT_DIR": str(dbt_project_dir), "DBT_PROFILES_DIR": str(dbt_profiles_dir)}
    env.update(dotenv_overrides_for_dbt_project(dbt_project_dir=dbt_project_dir))
    # dbt's adapter initialization and dotenv overlay mutate process-global state.
    with _PREPARATION_LOCK, FileLock(dbt_project_dir / "target" / ".luban-prepare.lock"):
        with otel_child_span("dbt.manifest.prepare", attributes={"dbt.target": dbt_target}):
            with temporary_env(env):
                cli = DbtCliResource(
                    project_dir=str(dbt_project_dir),
                    profiles_dir=str(dbt_profiles_dir),
                    target=dbt_target,
                )
                if _should_run_deps(dbt_project_dir):
                    cli.cli(["deps", "--quiet"], target_path=target_path).wait()
                cli.cli(["parse", "--quiet"], target_path=target_path).wait()
                write_manifest_inputs(
                    dbt_project_dir=dbt_project_dir,
                    target_path=target_path,
                    inputs=current_manifest_inputs(
                        dbt_project_dir=dbt_project_dir,
                        dbt_target=dbt_target,
                        dbt_profiles_dir=dbt_profiles_dir if isolated else None,
                        fingerprint=fingerprint,
                        target_path=target_path,
                    ),
                )


def ensure_manifest(
    *,
    dbt_project_dir: Path,
    dbt_profiles_dir: Path,
    dbt_target: str,
    target_path: Path | None = None,
    fingerprint: str | None = None,
) -> Path:
    path = manifest_path(dbt_project_dir, target_path)
    options = (
        {}
        if target_path is None
        else {
            "target_path": target_path,
            "dbt_profiles_dir": dbt_profiles_dir,
            "fingerprint": fingerprint,
        }
    )
    if should_refresh_manifest(
        dbt_project_dir=dbt_project_dir, dbt_target=dbt_target, manifest_path=path, **options
    ):
        parse_options = (
            {} if target_path is None else {"target_path": target_path, "fingerprint": fingerprint}
        )
        run_dbt_parse(
            dbt_project_dir=dbt_project_dir,
            dbt_profiles_dir=dbt_profiles_dir,
            dbt_target=dbt_target,
            **parse_options,
        )
    return path


def load_manifest(
    *,
    dbt_project_dir: Path,
    dbt_profiles_dir: Path,
    dbt_target: str,
    prepare: bool,
    target_path: Path | None = None,
    fingerprint: str | None = None,
) -> dict[str, Any]:
    path = manifest_path(dbt_project_dir, target_path)
    if prepare:
        options = (
            {} if target_path is None else {"target_path": target_path, "fingerprint": fingerprint}
        )
        path = ensure_manifest(
            dbt_project_dir=dbt_project_dir,
            dbt_profiles_dir=dbt_profiles_dir,
            dbt_target=dbt_target,
            **options,
        )
    if not path.exists():
        raise FileNotFoundError(
            f"Prepared dbt manifest missing for target {dbt_target!r}: {path}. Run meta validate --prepare first."
        )
    with _PREPARATION_LOCK, FileLock(dbt_project_dir / "target" / ".luban-prepare.lock"):
        if (
            not prepare
            and target_path is not None
            and should_refresh_manifest(
                dbt_project_dir=dbt_project_dir,
                dbt_target=dbt_target,
                manifest_path=path,
                target_path=target_path,
                dbt_profiles_dir=dbt_profiles_dir,
                fingerprint=fingerprint,
            )
        ):
            raise ValueError(
                f"Prepared manifest is stale or has no matching input signature for target {dbt_target!r}: {path}. Run meta validate --prepare first."
            )
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
