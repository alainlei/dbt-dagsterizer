from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import re
from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dbt.config.profile import Profile, read_profile
from dbt.config.renderer import ProfileRenderer
from dbt.graph.selector_methods import is_selected_node
from dbt_common.context import set_invocation_context
from dbt_common.exceptions import DbtRuntimeError
from ruamel.yaml import YAML

from ..env_utils import dotenv_overrides_for_dbt_project
from ..orchestration_config import (
    default_orchestration_path,
    load_or_create,
    parse_destination_config,
)
from ..resources.dbt import get_dbt_profiles_dir, get_dbt_project_dir
from .manifest_prepare import load_manifest

_DEFINITION_CACHE: ContextVar[dict | None] = ContextVar(
    "destination_definition_cache", default=None
)
_DESTINATIONS = ("starrocks", "mssql")


@contextmanager
def definition_scope():
    token = _DEFINITION_CACHE.set({})
    try:
        yield
    finally:
        _DEFINITION_CACHE.reset(token)


def get_definition_cache() -> dict | None:
    return _DEFINITION_CACHE.get()


def is_destination_routing_enabled() -> bool:
    cache = get_definition_cache()
    if cache is not None and "routing_enabled" in cache:
        return cache["routing_enabled"]
    try:
        project_dir = get_dbt_project_dir()
    except RuntimeError:
        return False
    data = load_or_create(default_orchestration_path(dbt_project_dir=project_dir))
    parse_destination_config(data)
    enabled = "model_destinations" in data
    if cache is not None:
        cache["routing_enabled"] = enabled
    return enabled


def destination_target_path(project_dir: Path, destination: str, target: str) -> Path:
    name = re.sub(r"[^A-Za-z0-9_-]", "_", target)[:48]
    suffix = hashlib.sha256(target.encode()).hexdigest()[:12]
    return project_dir / "target" / "dagsterizer" / destination / f"{name}-{suffix}"


def destination_asset_key(props: Mapping[str, Any], destination: str) -> list[str]:
    identifier = (
        props.get("alias")
        if props.get("resource_type") != "source" and destination == "mssql"
        else None
    )
    identifier = str(identifier or props.get("identifier") or props.get("name") or "")
    database, schema = str(props.get("database") or ""), str(props.get("schema") or "")
    if not database and schema:
        database, schema = schema, ""
    prefix = "dbt_mssql" if destination == "mssql" else "dbt"
    return [
        prefix,
        *(re.sub(r"[^A-Za-z0-9_]", "_", part) for part in (database, schema, identifier) if part),
    ]


@dataclass(frozen=True)
class DestinationBinding:
    destination: str
    target: str
    manifest_path: Path
    manifest: dict
    selected_unique_ids: frozenset[str]
    resource_key: str

    def asset_key(self, props: Mapping[str, Any]) -> list[str]:
        return destination_asset_key(props, self.destination)

    def model_key(self, model: str) -> list[str]:
        for uid in sorted(self.selected_unique_ids):
            props = self.manifest["nodes"][uid]
            if props.get("resource_type") == "model" and props.get("name") == model:
                return self.asset_key(props)
        raise ValueError(f"Model {model!r} has no materialized {self.destination} variant")


@dataclass(frozen=True)
class DestinationCatalog:
    bindings: dict[str, DestinationBinding]
    model_names: set[str]
    validation_manifest: dict

    def model_destinations(self, model: str) -> tuple[str, ...]:
        return tuple(
            d
            for d, binding in self.bindings.items()
            if any(
                binding.manifest["nodes"][uid].get("resource_type") == "model"
                and binding.manifest["nodes"][uid].get("name") == model
                for uid in binding.selected_unique_ids
            )
        )

    def model_keys(self, model: str) -> list[list[str]]:
        return [self.bindings[d].model_key(model) for d in self.model_destinations(model)]

    def preferred_model_key(self, model: str) -> list[str]:
        keys = self.model_keys(model)
        if not keys:
            raise ValueError(f"Model {model!r} has no materialized destination")
        return keys[0]


def _render_profile(project_dir: Path, profiles_dir: Path, target: str, destination: str) -> dict:
    def render():
        env = dict(os.environ)
        env.update(
            {
                k: v
                for k, v in dotenv_overrides_for_dbt_project(dbt_project_dir=project_dir).items()
                if v is not None
            }
        )
        set_invocation_context(env)
        renderer = ProfileRenderer()
        project = YAML(typ="safe").load(
            (project_dir / "dbt_project.yml").read_text(encoding="utf-8")
        )
        name = renderer.render_value(project.get("profile"))
        profiles = read_profile(str(profiles_dir))
        if name not in profiles:
            raise ValueError(f"dbt profile {name!r} is not defined in profiles.yml")
        _, rendered = Profile.render_profile(profiles[name], name, target, renderer)
        adapter = "sqlserver" if destination == "mssql" else "starrocks"
        if rendered.get("type") != adapter:
            raise ValueError(
                f"Destination {destination!r} target {target!r} requires dbt adapter type {adapter!r}"
            )
        if importlib.util.find_spec(f"dbt.adapters.{adapter}") is None:
            raise ValueError(
                f"dbt adapter {adapter!r} is not installed. Install dbt-dagsterizer[mssql] for SQL Server."
            )
        return rendered

    try:
        return copy_context().run(render)
    except DbtRuntimeError as exc:
        raise ValueError(
            f"Invalid dbt profile for destination {destination!r}, target {target!r}: {exc}"
        ) from exc


def _all_nodes(manifest: dict):
    yield from (manifest.get("nodes") or {}).items()
    for uid, nodes in (manifest.get("disabled") or {}).items():
        for props in nodes:
            yield uid, props


def _validate_ancestors(binding: DestinationBinding) -> None:
    nodes = binding.manifest.get("nodes") or {}
    for selected in sorted(binding.selected_unique_ids):
        pending = list((nodes[selected].get("depends_on") or {}).get("nodes") or [])
        seen = set()
        while pending:
            uid = pending.pop()
            if uid in seen:
                continue
            seen.add(uid)
            props = nodes.get(uid)
            if props is None:
                if uid.startswith("source."):
                    continue
                raise ValueError(
                    f"{selected} has missing dependency {uid} on {binding.destination}"
                )
            if (props.get("config") or {}).get("materialized") == "ephemeral":
                pending.extend((props.get("depends_on") or {}).get("nodes") or [])
                continue
            if props.get("resource_type") not in {"model", "seed", "snapshot"}:
                continue
            if uid not in binding.selected_unique_ids:
                raise ValueError(
                    f"{selected} requires {uid} on destination {binding.destination}; configure its model_destinations "
                    "for the same destination, or declare a user-managed table as source(). MSSQL supports SQL models only."
                )


def _validate_model_selectors(binding: DestinationBinding) -> None:
    nodes = {
        uid: props
        for uid, props in binding.manifest["nodes"].items()
        if props.get("resource_type") in {"model", "seed", "snapshot"}
        and (props.get("config") or {}).get("materialized") != "ephemeral"
    }
    for selected in sorted(binding.selected_unique_ids):
        selector = ".".join(nodes[selected]["fqn"])
        for uid, props in nodes.items():
            if uid == selected:
                continue
            fqn = props["fqn"]
            versioned = props.get("version") is not None
            # Dagster also uses FQN selectors during failed-only reexecution.
            if is_selected_node(fqn, selector, versioned) or is_selected_node(
                fqn[1:], selector, versioned
            ):
                raise ValueError(
                    f"Cannot safely select {selected} on {binding.destination}: its dbt FQN also selects {uid}. "
                    "Rename the conflicting model or directory to keep destination builds and retries isolated."
                )


def _endpoint(host: Any, port: Any) -> tuple[str, str]:
    host = str(host or "").strip().lower().removeprefix("tcp:")
    port = str(port or "1433")
    if "," in host:
        host, port = host.rsplit(",", 1)
    if host in {".", "(local)", "127.0.0.1", "::1"}:
        host = "localhost"
    if not host:
        raise ValueError(
            "Cannot resolve SQL Server connection identity to validate table ownership"
        )
    return host, port


def _validate_sqlserver_ownership(
    catalog: DestinationCatalog, profiles: dict, config: Mapping
) -> None:
    binding = catalog.bindings.get("mssql")
    if binding is None:
        return
    profile = profiles["mssql"]
    endpoint = _endpoint(profile.get("server") or profile.get("host"), profile.get("port"))
    owners: dict[tuple, str] = {}
    for uid in sorted(binding.selected_unique_ids):
        props = binding.manifest["nodes"][uid]
        database = props.get("database") or profile.get("database")
        schema = props.get("schema") or profile.get("schema")
        table = props.get("alias") or props.get("identifier") or props.get("name")
        if not database or not schema or not table:
            raise ValueError(f"Cannot resolve SQL Server relation identity for {uid}")
        key = (*endpoint, *(str(p).casefold() for p in (database, schema, table)))
        if key in owners:
            raise ValueError(f"SQL Server table ownership conflict between {owners[key]} and {uid}")
        owners[key] = uid
    replication = config.get("replication") or {}
    if not replication.get("enabled"):
        return
    from dlt.common.normalizers.naming.snake_case import NamingConvention

    normalizer = NamingConvention(max_length=128)
    replica_endpoint = _endpoint(
        os.getenv("SQLSERVER_HOST", "localhost"), os.getenv("SQLSERVER_PORT", "1433")
    )
    for entry in replication.get("entries") or []:
        if not entry.get("enabled", True):
            continue
        model = entry.get("model")
        if "starrocks" not in catalog.model_destinations(model):
            raise ValueError(f"Replication model {model!r} requires a StarRocks variant")
        raw_table = entry.get("destination_table") or model
        raw_schema = entry.get("destination_schema") or "dbo"
        relations = {
            (
                normalizer.normalize_table_identifier(raw_schema),
                normalizer.normalize_table_identifier(raw_table),
            )
        }
        # Partition deletion and explicit primary-key DDL use the configured, unnormalized names.
        if entry.get("primary_key") or (
            entry.get("partition_column") and entry.get("write_disposition", "replace") == "replace"
        ):
            relations.add((raw_schema, raw_table))
        for schema, table in relations:
            key = (
                *replica_endpoint,
                os.getenv("SQLSERVER_DATABASE", "master").casefold(),
                schema.casefold(),
                table.casefold(),
            )
            if key in owners:
                raise ValueError(
                    f"SQL Server table ownership conflict between {owners[key]} and replication of {model}"
                )
        for schema, table in relations:
            owners[
                (
                    *replica_endpoint,
                    os.getenv("SQLSERVER_DATABASE", "master").casefold(),
                    schema.casefold(),
                    table.casefold(),
                )
            ] = f"replication of {model}"


def load_destination_catalog(
    *,
    dbt_project_dir: Path | None = None,
    dbt_profiles_dir: Path | None = None,
    orchestration: Mapping | None = None,
    prepare: bool | None = None,
) -> DestinationCatalog:
    project_dir = Path(dbt_project_dir or get_dbt_project_dir()).resolve()
    profiles_dir = Path(dbt_profiles_dir or get_dbt_profiles_dir()).resolve()
    config = (
        orchestration
        if orchestration is not None
        else load_or_create(default_orchestration_path(dbt_project_dir=project_dir))
    )
    routes = parse_destination_config(config)
    env = {**os.environ, **dotenv_overrides_for_dbt_project(dbt_project_dir=project_dir)}
    targets = {
        "starrocks": env.get("DBT_TARGET") or env.get("LUBAN_DEFAULT_DBT_TARGET") or "development",
        "mssql": env.get("DBT_MSSQL_TARGET"),
    }
    if prepare is None:
        prepare = os.getenv("LUBAN_DBT_PREPARE_ON_LOAD", "1").strip().lower() in {
            "1",
            "true",
            "yes",
        }
    manifests, profiles, paths = {}, {}, {}

    def load(destination):
        if destination in manifests:
            return
        target = (targets.get(destination) or "").strip()
        if not target:
            variable = "DBT_MSSQL_TARGET" if destination == "mssql" else "DBT_TARGET"
            raise ValueError(
                f"{variable} must be a non-empty target name in .env or the process environment "
                f"when {destination} is selected"
            )
        targets[destination] = target
        path = destination_target_path(project_dir, destination, target)
        if not prepare and not (path / "manifest.json").exists():
            raise FileNotFoundError(
                f"Prepared manifest missing for {destination} target {target!r}: {path / 'manifest.json'}. Run meta validate --prepare first."
            )
        profiles[destination] = _render_profile(project_dir, profiles_dir, target, destination)
        fingerprint = hashlib.sha256(
            json.dumps(
                {"profile": profiles[destination], "routes": routes}, sort_keys=True, default=str
            ).encode()
        ).hexdigest()
        manifests[destination] = load_manifest(
            dbt_project_dir=project_dir,
            dbt_profiles_dir=profiles_dir,
            dbt_target=target,
            prepare=prepare,
            target_path=path,
            fingerprint=fingerprint,
        )
        adapter = manifests[destination].get("metadata", {}).get("adapter_type")
        if adapter and adapter != profiles[destination]["type"]:
            raise ValueError(f"Prepared manifest for {destination} has wrong adapter {adapter!r}")
        paths[destination] = path / "manifest.json"

    load("mssql" if any("mssql" in choices for choices in routes.values()) else "starrocks")
    inventory: dict[str, dict[str, dict]] = {}
    while True:
        for manifest in manifests.values():
            for uid, props in _all_nodes(manifest):
                if props.get("resource_type") in {"model", "seed", "snapshot"}:
                    inventory.setdefault(str(props.get("name")), {})[uid] = props
        required = set()
        for name, nodes in inventory.items():
            for props in nodes.values():
                resource_type = props.get("resource_type")
                if name in routes:
                    if resource_type != "model":
                        raise ValueError(
                            f"model_destinations supports SQL models only, not {resource_type}: {name!r}"
                        )
                    required.update(routes[name])
                elif (props.get("config") or {}).get("materialized") != "ephemeral":
                    # Disabled in one target does not imply disabled in the default target.
                    required.add("starrocks")
        missing = required - manifests.keys()
        if not missing:
            break
        for destination in _DESTINATIONS:
            if destination in missing:
                load(destination)

    for name in routes:
        if name not in inventory:
            raise ValueError(f"Unknown model in model_destinations: {name!r}")
    for name, nodes in inventory.items():
        if len(nodes) > 1:
            raise ValueError(f"Ambiguous model name {name!r}: {', '.join(sorted(nodes))}")
    bindings = {}
    validation_manifest = {"nodes": {}, "sources": {}}
    for destination in _DESTINATIONS:
        if destination not in manifests:
            continue
        manifest = manifests[destination]
        selected = set()
        for name, nodes in inventory.items():
            uid, props = next(iter(nodes.items()))
            resource_type = props.get("resource_type")
            choices = (
                routes.get(name, ("starrocks",)) if resource_type == "model" else ("starrocks",)
            )
            if destination not in choices:
                continue
            node = (manifest.get("nodes") or {}).get(uid)
            if node is None:
                if name in routes or any(uid in (m.get("nodes") or {}) for m in manifests.values()):
                    raise ValueError(
                        f"Model {name!r} is disabled or missing in target {targets[destination]!r} ({destination})"
                    )
                continue
            if destination == "mssql" and (
                resource_type != "model" or node.get("language", "sql") != "sql"
            ):
                raise ValueError(f"MSSQL routing supports SQL models only: {name!r}")
            if (node.get("config") or {}).get("materialized") == "ephemeral":
                continue
            selected.add(uid)
        if selected:
            binding = DestinationBinding(
                destination,
                targets[destination],
                paths[destination],
                manifest,
                frozenset(selected),
                "dbt_mssql" if destination == "mssql" else "dbt",
            )
            _validate_ancestors(binding)
            _validate_model_selectors(binding)
            keys = {}
            for uid in sorted(selected):
                key = tuple(binding.asset_key(manifest["nodes"][uid]))
                if key in keys:
                    raise ValueError(
                        f"Destination asset key collision between {keys[key]} and {uid}"
                    )
                keys[key] = uid
            bindings[destination] = binding
        for section in ("nodes", "sources"):
            for uid, props in (manifest.get(section) or {}).items():
                validation_manifest[section].setdefault(uid, props)
    model_names = {
        str(p.get("name"))
        for b in bindings.values()
        for uid in b.selected_unique_ids
        if (p := b.manifest["nodes"][uid]).get("resource_type") == "model"
    }
    catalog = DestinationCatalog(bindings, model_names, validation_manifest)
    _validate_sqlserver_ownership(catalog, profiles, config)
    return catalog


def get_destination_catalog() -> DestinationCatalog:
    cache = get_definition_cache()
    if cache is None:
        return load_destination_catalog()
    if "destination_catalog" not in cache:
        cache["destination_catalog"] = load_destination_catalog()
    return cache["destination_catalog"]
