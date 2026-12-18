from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import msgpack

from .env_utils import dotenv_overrides_for_dbt_project, dotenv_paths_for_dbt_project, max_mtime


@dataclass(frozen=True)
class ManifestInputs:
    version: int
    generated_at: str
    dbt_target: str
    dotenv_paths: list[str]
    dotenv_mtime_max: float | None
    fingerprint: str | None = None


def manifest_inputs_path(*, dbt_project_dir: Path, target_path: Path | None = None) -> Path:
    return (target_path or dbt_project_dir / "target") / ".luban_manifest_inputs.json"


def current_manifest_inputs(
    *,
    dbt_project_dir: Path,
    dbt_target: str,
    dbt_profiles_dir: Path | None = None,
    fingerprint: str | None = None,
    target_path: Path | None = None,
) -> ManifestInputs:
    paths = dotenv_paths_for_dbt_project(dbt_project_dir)
    if dbt_profiles_dir is not None:
        digest = hashlib.sha256()
        digest.update(str(dbt_project_dir.resolve()).encode())
        digest.update(str(dbt_profiles_dir.resolve()).encode())
        digest.update((fingerprint or "").encode())
        inputs = [dbt_profiles_dir / "profiles.yml"]
        inputs += sorted(
            p
            for p in dbt_project_dir.rglob("*")
            if p.is_file()
            and p.suffix in {".yml", ".yaml", ".sql", ".py", ".csv", ".md"}
            and (
                p.parent != dbt_project_dir
                or p.suffix not in {".yml", ".yaml"}
                or p.name
                in {
                    "dbt_project.yml",
                    "profiles.yml",
                    "packages.yml",
                    "dependencies.yml",
                    "selectors.yml",
                    "package-lock.yml",
                }
            )
            and not set(p.relative_to(dbt_project_dir).parts).intersection(
                {"target", "logs", ".git", ".venv", "dbt_packages"}
            )
        )
        env_names = set()
        for path in inputs:
            digest.update(str(path).encode())
            if path.exists():
                content = path.read_bytes()
                digest.update(content)
                env_names.update(
                    re.findall(r"env_var\(\s*['\"]([^'\"]+)['\"]", content.decode("utf-8"))
                )
        partial = (target_path or dbt_project_dir / "target") / "partial_parse.msgpack"
        if partial.exists():
            parsed = msgpack.unpackb(partial.read_bytes(), raw=False)
            env_names.update(parsed.get("env_vars") or {})
        env = dict(os.environ)
        env.update(dotenv_overrides_for_dbt_project(dbt_project_dir=dbt_project_dir))
        digest.update(
            json.dumps({name: env.get(name) for name in sorted(env_names)}, sort_keys=True).encode()
        )
        fingerprint = digest.hexdigest()
    return ManifestInputs(
        version=1,
        generated_at=datetime.now(timezone.utc).isoformat(),
        dbt_target=dbt_target,
        dotenv_paths=[str(p) for p in paths],
        dotenv_mtime_max=max_mtime(paths),
        fingerprint=fingerprint,
    )


def load_manifest_inputs(
    *, dbt_project_dir: Path, target_path: Path | None = None
) -> ManifestInputs | None:
    path = manifest_inputs_path(dbt_project_dir=dbt_project_dir, target_path=target_path)
    if not path.exists():
        return None
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(obj, dict):
            return None
        return ManifestInputs(
            version=int(obj.get("version", 0)),
            generated_at=str(obj.get("generated_at", "")),
            dbt_target=str(obj.get("dbt_target", "")),
            dotenv_paths=list(obj.get("dotenv_paths", [])),
            dotenv_mtime_max=obj.get("dotenv_mtime_max"),
            fingerprint=obj.get("fingerprint"),
        )
    except (ValueError, TypeError, OSError):
        return None


def write_manifest_inputs(
    *, dbt_project_dir: Path, inputs: ManifestInputs, target_path: Path | None = None
) -> None:
    path = manifest_inputs_path(dbt_project_dir=dbt_project_dir, target_path=target_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(asdict(inputs), indent=2, sort_keys=True), encoding="utf-8")


def should_refresh_manifest(
    *,
    dbt_project_dir: Path,
    dbt_target: str,
    manifest_path: Path,
    target_path: Path | None = None,
    dbt_profiles_dir: Path | None = None,
    fingerprint: str | None = None,
) -> bool:
    if not manifest_path.exists():
        return True
    saved = load_manifest_inputs(dbt_project_dir=dbt_project_dir, target_path=target_path)
    if saved is None or saved.version != 1 or saved.dbt_target != dbt_target:
        return True
    cur = current_manifest_inputs(
        dbt_project_dir=dbt_project_dir,
        dbt_target=dbt_target,
        dbt_profiles_dir=dbt_profiles_dir,
        fingerprint=fingerprint,
        target_path=target_path,
    )
    return (
        cur.dotenv_paths != saved.dotenv_paths
        or cur.dotenv_mtime_max != saved.dotenv_mtime_max
        or cur.fingerprint != saved.fingerprint
    )
