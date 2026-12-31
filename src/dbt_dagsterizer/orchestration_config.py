from __future__ import annotations

import re
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from ruamel.yaml import YAML

from .cron import validate_cron_expression
from .schedule_skip import parse_schedule_skip, skip_policy_to_dict


@dataclass(frozen=True)
class ReplicationEntry:
    """Configuration for a single replication entry (StarRocks -> SQL Server)."""
    model: str
    enabled: bool
    destination_table: str
    destination_schema: str
    write_disposition: str
    partition_column: str | None
    primary_key: str | None = None


def _defaults() -> dict[str, Any]:
    return {
        "version": 1,
        "timezone": "UTC",
        "jobs": {},
        "asset_jobs": [],
        "partitions": {},
        "schedules": {},
        "partition_change": {"detectors": [], "propagators": []},
        "replication": {"enabled": False, "entries": []},
        "ssrs_reports": [],
        "python_jobs": [],
    }


def _yaml() -> YAML:
    y = YAML()
    y.preserve_quotes = True
    y.indent(mapping=2, sequence=4, offset=2)
    y.width = 4096
    return y


def default_orchestration_path(*, dbt_project_dir: Path) -> Path:
    return dbt_project_dir / "dagsterization.yml"


def normalize_timezone(timezone: object, *, default: str = "UTC") -> str:
    if timezone is None:
        return default
    if not isinstance(timezone, str):
        raise ValueError("timezone must be a non-empty IANA timezone string")

    normalized = timezone.strip()
    if not normalized:
        raise ValueError("timezone must be a non-empty IANA timezone string")

    try:
        ZoneInfo(normalized)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"invalid timezone '{normalized}'") from exc

    return normalized


def load_or_create(path: Path) -> MutableMapping[str, Any]:
    y = _yaml()
    if not path.exists():
        return _defaults()

    with path.open("r", encoding="utf-8") as f:
        data = y.load(f)
    if data is None:
        return _defaults()
    if not isinstance(data, MutableMapping):
        raise ValueError(f"Orchestration config must be a mapping: {path}")

    if "version" not in data:
        data["version"] = 1
    if "timezone" not in data:
        data["timezone"] = "UTC"
    if "jobs" not in data:
        data["jobs"] = {}
    if "asset_jobs" not in data:
        data["asset_jobs"] = []
    if "partitions" not in data:
        data["partitions"] = {}
    if "schedules" not in data:
        data["schedules"] = {}
    if "partition_change" not in data:
        data["partition_change"] = {"detectors": [], "propagators": []}
    else:
        pc = data.get("partition_change")
        if isinstance(pc, MutableMapping):
            if "propagators" not in pc and "propagations" in pc:
                pc["propagators"] = pc.get("propagations")
                del pc["propagations"]

    if "replication" not in data:
        data["replication"] = {"enabled": False, "entries": []}
    else:
        repl = data.get("replication")
        if isinstance(repl, MutableMapping):
            if "enabled" not in repl:
                repl["enabled"] = False
            if "entries" not in repl:
                repl["entries"] = []
        else:
            data["replication"] = {"enabled": False, "entries": []}

    if "ssrs_reports" not in data:
        data["ssrs_reports"] = []

    if "python_jobs" not in data:
        data["python_jobs"] = []

    return data


def resolve_orchestration_path(*, dbt_project_dir: Path, path_: Path) -> Path:
    if path_.is_absolute():
        return path_
    candidate = (dbt_project_dir / path_).resolve()
    return candidate


def save(path: Path, data: Any) -> None:
    y = _yaml()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        y.dump(data, f)


def _ensure_mapping(parent: MutableMapping[str, Any], key: str) -> MutableMapping[str, Any]:
    value = parent.get(key)
    if value is None:
        parent[key] = {}
        value = parent[key]
    if not isinstance(value, MutableMapping):
        raise ValueError(f"Expected mapping at '{key}'")
    return value


def _ensure_list(parent: MutableMapping[str, Any], key: str) -> list[Any]:
    value = parent.get(key)
    if value is None:
        parent[key] = []
        value = parent[key]
    if not isinstance(value, list):
        raise ValueError(f"Expected list at '{key}'")
    return value


def parse_destination_config(data: Mapping[str, Any]) -> dict[str, tuple[str, ...]]:
    if "dbt_targets" in data:
        raise ValueError(
            "dbt_targets is no longer supported in orchestration configuration; "
            "move target names to DBT_TARGET (StarRocks) and DBT_MSSQL_TARGET (SQL Server) in .env."
        )
    destinations = {"starrocks", "mssql"}
    raw_models = data.get("model_destinations", {})
    if not isinstance(raw_models, Mapping):
        raise ValueError("model_destinations must be a mapping")
    models: dict[str, tuple[str, ...]] = {}
    for model, selected in raw_models.items():
        if not isinstance(model, str) or not model.strip():
            raise ValueError("model_destinations keys must be non-empty model names")
        name = model.strip()
        if name in models:
            raise ValueError(f"model_destinations contains duplicate model '{name}'")
        if not isinstance(selected, list) or not selected:
            raise ValueError(f"model_destinations.{name} must be a non-empty list of destinations")
        seen: set[str] = set()
        for destination in selected:
            if not isinstance(destination, str) or destination not in destinations:
                raise ValueError(
                    f"model_destinations.{name} contains unknown destination {destination!r}; expected starrocks|mssql"
                )
            if destination in seen:
                raise ValueError(f"model_destinations.{name} contains duplicate destination '{destination}'")
            seen.add(destination)
        models[name] = tuple(selected)
    return models


def set_model_destinations(
    *, data: MutableMapping[str, Any], model: str, destinations: list[str]
) -> None:
    """Replace one model's destinations; never silently deduplicate selections."""
    if not isinstance(model, str) or not model.strip():
        raise ValueError("model must be a non-empty model name")
    model = model.strip()
    existing = data.get("model_destinations", {})
    if not isinstance(existing, Mapping):
        raise ValueError("model_destinations must be a mapping")
    candidate = {**data, "model_destinations": {**existing, model: destinations}}
    models = parse_destination_config(candidate)
    _ensure_mapping(data, "model_destinations")[model] = list(models[model])


@dataclass(frozen=True)
class OrchestrationIndex:
    partitions_by_model: dict[str, str]  # model -> "daily"|"hourly"|"monthly"|"unpartitioned"
    asset_job_models: set[str]
    group_job_by_model: dict[str, str]
    daily_include_current_day_partition: bool = True  # DailyPartitionsDefinition end_offset from daily_config (true -> end_offset=1)
    hourly_include_current_hour_partition: bool = True  # HourlyPartitionsDefinition end_offset from hourly_config (true -> end_offset=1)
    monthly_include_current_month_partition: bool = True  # MonthlyPartitionsDefinition end_offset from monthly_config (true -> end_offset=1)
    timezone: str = "UTC"  # Global schedule execution timezone
    replication_enabled: bool = False
    replication_entries: dict[str, ReplicationEntry] = field(default_factory=dict)  # model_name -> config
    model_destinations: dict[str, tuple[str, ...]] = field(default_factory=dict)


def index(data: Mapping[str, Any]) -> OrchestrationIndex:
    model_destinations = parse_destination_config(data)
    partitions_by_model: dict[str, str] = {}

    partitions = data.get("partitions")
    if isinstance(partitions, Mapping):
        # Process daily and unpartitioned partitions
        for p_type, models in partitions.items():
            if not isinstance(p_type, str):
                continue
            if p_type in {"daily", "hourly", "monthly", "unpartitioned"}:
                if not isinstance(models, list):
                    continue
                for m in models:
                    if isinstance(m, str) and m.strip():
                        partitions_by_model[m.strip()] = p_type

    # Parse daily partition config (defaults to True when not explicitly set)
    daily_include_current_day_partition = True
    if isinstance(partitions, Mapping):
        daily_config = partitions.get("daily_config")
        if isinstance(daily_config, Mapping):
            raw_include_current_day_partition = daily_config.get("include_current_day_partition")
            if raw_include_current_day_partition is not None:
                if not isinstance(raw_include_current_day_partition, bool):
                    raise ValueError("partitions.daily_config.include_current_day_partition must be a boolean")
                daily_include_current_day_partition = raw_include_current_day_partition

    # Parse hourly partition config (defaults to True when not explicitly set)
    hourly_include_current_hour_partition = True
    if isinstance(partitions, Mapping):
        hourly_config = partitions.get("hourly_config")
        if isinstance(hourly_config, Mapping):
            raw_include_current_hour_partition = hourly_config.get("include_current_hour_partition")
            if raw_include_current_hour_partition is not None:
                if not isinstance(raw_include_current_hour_partition, bool):
                    raise ValueError("partitions.hourly_config.include_current_hour_partition must be a boolean")
                hourly_include_current_hour_partition = raw_include_current_hour_partition

    # Parse monthly partition config (defaults to True when not explicitly set)
    monthly_include_current_month_partition = True
    if isinstance(partitions, Mapping):
        monthly_config = partitions.get("monthly_config")
        if isinstance(monthly_config, Mapping):
            raw_include_current_month_partition = monthly_config.get("include_current_month_partition")
            if raw_include_current_month_partition is not None:
                if not isinstance(raw_include_current_month_partition, bool):
                    raise ValueError("partitions.monthly_config.include_current_month_partition must be a boolean")
                monthly_include_current_month_partition = raw_include_current_month_partition

    asset_job_models: set[str] = set()
    asset_jobs = data.get("asset_jobs")
    if isinstance(asset_jobs, list):
        for m in asset_jobs:
            if isinstance(m, str) and m.strip():
                asset_job_models.add(m.strip())

    group_job_by_model: dict[str, str] = {}
    jobs = data.get("jobs")
    if isinstance(jobs, Mapping):
        for job_name, job_cfg in jobs.items():
            if not isinstance(job_name, str) or not job_name.strip():
                continue
            if not isinstance(job_cfg, Mapping):
                continue
            models = job_cfg.get("models")
            if not isinstance(models, list):
                continue
            for m in models:
                if not isinstance(m, str) or not m.strip():
                    continue
                name = m.strip()
                if name in group_job_by_model and group_job_by_model[name] != job_name:
                    raise ValueError(f"Model '{name}' appears in multiple jobs: '{group_job_by_model[name]}' and '{job_name}'")
                group_job_by_model[name] = job_name

    # Parse global timezone
    timezone = normalize_timezone(data.get("timezone"), default="UTC")

    replication_enabled = False
    replication_entries: dict[str, ReplicationEntry] = {}
    repl = data.get("replication")
    if isinstance(repl, Mapping):
        raw_enabled = repl.get("enabled")
        if isinstance(raw_enabled, bool):
            replication_enabled = raw_enabled
        entries = repl.get("entries")
        if isinstance(entries, list):
            for entry in entries:
                if not isinstance(entry, Mapping):
                    continue
                model = entry.get("model")
                if not isinstance(model, str) or not model.strip():
                    continue
                model = model.strip()
                raw_primary_key = entry.get("primary_key")
                primary_key: str | None = None
                if isinstance(raw_primary_key, str) and raw_primary_key.strip():
                    primary_key = raw_primary_key.strip()
                replication_entries[model] = ReplicationEntry(
                    model=model,
                    enabled=bool(entry.get("enabled", True)),
                    destination_table=str(entry.get("destination_table") or model),
                    destination_schema=str(entry.get("destination_schema") or "dbo"),
                    write_disposition=str(entry.get("write_disposition") or "replace"),
                    partition_column=(
                        str(entry.get("partition_column")).strip()
                        if isinstance(entry.get("partition_column"), str) and entry.get("partition_column").strip()
                        else None
                    ),
                    primary_key=primary_key,
                )

    return OrchestrationIndex(
        partitions_by_model=partitions_by_model,
        asset_job_models=asset_job_models,
        group_job_by_model=group_job_by_model,
        daily_include_current_day_partition=daily_include_current_day_partition,
        hourly_include_current_hour_partition=hourly_include_current_hour_partition,
        monthly_include_current_month_partition=monthly_include_current_month_partition,
        timezone=timezone,
        replication_enabled=replication_enabled,
        replication_entries=replication_entries,
        model_destinations=model_destinations,
    )


def set_timezone(*, data: MutableMapping[str, Any], timezone: str) -> None:
    """Set the global schedule execution timezone.

    Args:
        data: Orchestration config dict
        timezone: IANA timezone name (e.g. 'UTC', 'Asia/Shanghai')
    """
    data["timezone"] = normalize_timezone(timezone, default="UTC")


def set_schedule_skip(
    *,
    data: MutableMapping[str, Any],
    name: str | None = None,
    days: list[str] | None = None,
    time_ranges: list[dict[str, Any]] | None = None,
    clear: bool = False,
    disable: bool = False,
) -> None:
    has_rules = days is not None or time_ranges is not None
    if sum((has_rules, clear, disable)) != 1:
        raise ValueError("provide skip rules, --clear, or --disable, but not more than one")
    if name is not None:
        name = name.strip()
        if not name:
            raise ValueError("schedule name must be non-empty")
    if disable and name is None:
        raise ValueError("--disable requires --name")

    existing = data.get("schedule_skip", {})
    if not isinstance(existing, Mapping):
        raise ValueError("schedule_skip must be a mapping")
    config = dict(existing)
    if name is None:
        config.pop("days", None)
        config.pop("time_ranges", None)
        if has_rules:
            raw_policy = {"days": days or [], "time_ranges": time_ranges or []}
            config.update(skip_policy_to_dict(parse_schedule_skip(raw_policy).default))
    else:
        raw_overrides = config.get("overrides", {})
        if not isinstance(raw_overrides, Mapping):
            raise ValueError("schedule_skip.overrides must be a mapping")
        overrides = dict(raw_overrides)
        if clear:
            overrides.pop(name, None)
        elif disable:
            overrides[name] = {}
        else:
            raw_policy = {"days": days or [], "time_ranges": time_ranges or []}
            overrides[name] = skip_policy_to_dict(parse_schedule_skip(raw_policy).default)
        if overrides:
            config["overrides"] = overrides
        else:
            config.pop("overrides", None)
    parse_schedule_skip(config)
    if config:
        data["schedule_skip"] = config
    else:
        data.pop("schedule_skip", None)


def set_daily_config(
    *,
    data: MutableMapping[str, Any],
    include_current_day_partition: bool | None = None,
) -> None:
    """Set daily partition configuration.

    Args:
        data: Orchestration config dict
        include_current_day_partition: Whether today's partition should be available
    """
    partitions = _ensure_mapping(data, "partitions")
    if include_current_day_partition is not None:
        daily_config = partitions.get("daily_config")
        if not isinstance(daily_config, MutableMapping):
            partitions["daily_config"] = {}
            daily_config = partitions["daily_config"]
        daily_config["include_current_day_partition"] = bool(include_current_day_partition)


def set_hourly_config(
    *,
    data: MutableMapping[str, Any],
    include_current_hour_partition: bool | None = None,
) -> None:
    """Set hourly partition configuration.

    Args:
        data: Orchestration config dict
        include_current_hour_partition: Whether the current hour's partition should be available
    """
    partitions = _ensure_mapping(data, "partitions")
    if include_current_hour_partition is not None:
        hourly_config = partitions.get("hourly_config")
        if not isinstance(hourly_config, MutableMapping):
            partitions["hourly_config"] = {}
            hourly_config = partitions["hourly_config"]
        hourly_config["include_current_hour_partition"] = bool(include_current_hour_partition)


def set_monthly_config(
    *,
    data: MutableMapping[str, Any],
    include_current_month_partition: bool | None = None,
) -> None:
    """Set monthly partition configuration.

    Args:
        data: Orchestration config dict
        include_current_month_partition: Whether the current month's partition should be available
    """
    partitions = _ensure_mapping(data, "partitions")
    if include_current_month_partition is not None:
        monthly_config = partitions.get("monthly_config")
        if not isinstance(monthly_config, MutableMapping):
            partitions["monthly_config"] = {}
            monthly_config = partitions["monthly_config"]
        monthly_config["include_current_month_partition"] = bool(include_current_month_partition)


def set_partition(*, data: MutableMapping[str, Any], model: str, partition: str | None) -> None:
    """Set partition for a model.
    
    Args:
        data: Orchestration config dict
        model: Model name
        partition: Partition spec ("daily", "hourly", "monthly", "unpartitioned", or None)
    """
    model = model.strip()
    if not model:
        return

    partitions = _ensure_mapping(data, "partitions")
    
    # Remove model from all partition assignments (daily, hourly, monthly, and unpartitioned)
    for p_type in ["daily", "hourly", "monthly", "unpartitioned"]:
        models = partitions.get(p_type)
        if isinstance(models, list):
            partitions[p_type] = [m for m in models if not (isinstance(m, str) and m.strip() == model)]

    if partition is None:
        return
    
    # Validate partition spec
    if partition not in {"daily", "hourly", "monthly", "unpartitioned"}:
        raise ValueError("partition must be one of daily|hourly|monthly|unpartitioned")

    # Add to the appropriate partition list
    models = partitions.get(partition)
    if not isinstance(models, list):
        models = []
        partitions[partition] = models
    if model not in [m for m in models if isinstance(m, str)]:
        models.append(model)


def set_asset_job(*, data: MutableMapping[str, Any], model: str, enabled: bool) -> None:
    model = model.strip()
    if not model:
        return
    asset_jobs = _ensure_list(data, "asset_jobs")
    asset_jobs_filtered = [m for m in asset_jobs if not (isinstance(m, str) and m.strip() == model)]
    if enabled:
        asset_jobs_filtered.append(model)
    data["asset_jobs"] = asset_jobs_filtered


def set_group_job(
    *,
    data: MutableMapping[str, Any],
    job_name: str,
    models: list[str],
    include_upstream: bool,
    partitions: str | None,
) -> None:
    job_name = job_name.strip()
    if not job_name:
        raise ValueError("job_name must be non-empty")
    jobs = _ensure_mapping(data, "jobs")
    job = jobs.get(job_name)
    if job is None:
        jobs[job_name] = {}
        job = jobs[job_name]
    if not isinstance(job, MutableMapping):
        raise ValueError(f"jobs.{job_name} must be a mapping")

    job["models"] = sorted(set([m.strip() for m in models if m.strip()]))
    job["include_upstream"] = bool(include_upstream)
    if partitions is None:
        job.pop("partitions", None)
    else:
        if partitions not in {"daily", "hourly", "monthly", "unpartitioned"}:
            raise ValueError("partitions must be one of daily|hourly|monthly|unpartitioned")
        job["partitions"] = partitions


def delete_group_job(*, data: MutableMapping[str, Any], job_name: str) -> bool:
    job_name = job_name.strip()
    if not job_name:
        return False
    jobs = data.get("jobs")
    if not isinstance(jobs, MutableMapping):
        return False
    if job_name not in jobs:
        return False
    del jobs[job_name]
    return True


def set_schedule(
    *,
    data: MutableMapping[str, Any],
    name: str,
    job_name: str,
    schedule_type: str,
    hour: int | None = None,
    minute: int | None = None,
    lookback_days: int = 0,
    offset_days: int = 1,
    enabled: bool,
    lookback_hours: int = 0,
    offset_hours: int = 1,
    day_of_month: int = 1,
    lookback_months: int = 0,
    offset_months: int = 1,
    cron_expression: str | None = None,
    partition_type: str | None = None,
) -> None:
    """Add or update a schedule entry.

    Args:
        data: Orchestration config dict
        name: Schedule name (key under `schedules`)
        job_name: Target job name
        schedule_type: "daily_at", "hourly_at", "monthly_at", or "cron"
        hour: Hour of day (0..23); required unless schedule_type is "cron"
        minute: Minute of hour (0..59); required unless schedule_type is "cron"
        lookback_days: Daily partitions to also run, counting back from the anchor
        offset_days: Daily offset from the tick day (1 = yesterday)
        enabled: Whether the schedule is active
        lookback_hours: Hourly partitions to also run, counting back from the anchor
        offset_hours: Hourly offset from the tick hour (1 = previous hour)
        day_of_month: Day of month for monthly_at (1..28)
        lookback_months: Monthly partitions to also run, counting back from the anchor
        offset_months: Monthly offset from the tick month (1 = previous month)
        cron_expression: Five-field cron expression; required when schedule_type is "cron"
        partition_type: Partition granularity a cron schedule targets (default "daily")
    """
    name = name.strip()
    if not name:
        raise ValueError("schedule name must be non-empty")
    job_name = job_name.strip()
    if not job_name:
        raise ValueError("schedule job_name must be non-empty")
    if schedule_type not in {"daily_at", "hourly_at", "monthly_at", "cron"}:
        raise ValueError("schedule type must be 'daily_at', 'hourly_at', 'monthly_at' or 'cron'")

    schedules = _ensure_mapping(data, "schedules")
    entry: dict[str, Any] = {
        "type": schedule_type,
        "job_name": job_name,
    }
    cron_partition_type: str | None = None
    if schedule_type == "cron":
        if not cron_expression or not cron_expression.strip():
            raise ValueError("cron schedule requires a non-empty cron_expression")
        entry["cron_expression"] = validate_cron_expression(cron_expression)
        cron_partition_type = (partition_type or "daily").strip().lower()
        if cron_partition_type not in {"daily", "hourly", "monthly", "unpartitioned"}:
            raise ValueError("cron partition_type must be one of daily|hourly|monthly|unpartitioned")
        entry["partition_type"] = cron_partition_type
    else:
        if hour is None or minute is None:
            raise ValueError(f"hour and minute are required for schedule type '{schedule_type}'")
        entry["hour"] = int(hour)
        entry["minute"] = int(minute)
    entry["enabled"] = bool(enabled)
    if schedule_type == "daily_at":
        entry["lookback_days"] = int(lookback_days)
        entry["offset_days"] = int(offset_days)
    elif schedule_type == "hourly_at":
        entry["lookback_hours"] = int(lookback_hours)
        entry["offset_hours"] = int(offset_hours)
    elif schedule_type == "monthly_at":
        entry["day_of_month"] = int(day_of_month)
        entry["lookback_months"] = int(lookback_months)
        entry["offset_months"] = int(offset_months)
    elif cron_partition_type == "daily":
        entry["lookback_days"] = int(lookback_days)
        entry["offset_days"] = int(offset_days)
    elif cron_partition_type == "hourly":
        entry["lookback_hours"] = int(lookback_hours)
        entry["offset_hours"] = int(offset_hours)
    elif cron_partition_type == "monthly":
        entry["lookback_months"] = int(lookback_months)
        entry["offset_months"] = int(offset_months)
    # Unpartitioned cron schedules run the whole job, so no partition window is stored.
    schedules[name] = entry


def set_partition_change_detector(
    *,
    data: MutableMapping[str, Any],
    model: str,
    enabled: bool,
    name: str | None,
    job_name: str | None,
    detect_relation: str | None,
    detect_source: dict[str, str] | None,
    partition_date_expr: str,
    updated_at_expr: str,
    lookback_days: int | None,
    offset_days: int | None,
    minimum_interval_seconds: int,
    lookback_months: int | None = None,
    offset_months: int | None = None,
) -> None:
    model = model.strip()
    if not model:
        raise ValueError("model must be non-empty")

    pc = _ensure_mapping(data, "partition_change")
    detectors = _ensure_list(pc, "detectors")

    detectors_filtered: list[dict[str, Any]] = []
    for d in detectors:
        if isinstance(d, Mapping) and d.get("model") == model:
            continue
        if isinstance(d, dict):
            detectors_filtered.append(d)

    entry: dict[str, Any] = {
        "model": model,
        "enabled": bool(enabled),
        "partition_date_expr": partition_date_expr,
        "updated_at_expr": updated_at_expr,
    }
    # Month fields win over day fields: a monthly detector ignores lookback_days/offset_days.
    if lookback_months is not None or offset_months is not None:
        entry["lookback_months"] = int(lookback_months or 0)
        entry["offset_months"] = 1 if offset_months is None else int(offset_months)
    else:
        entry["lookback_days"] = int(lookback_days)
        entry["offset_days"] = int(offset_days)
    entry["minimum_interval_seconds"] = int(minimum_interval_seconds)
    if name:
        entry["name"] = name
    if job_name:
        entry["job_name"] = job_name
    if detect_relation:
        entry["detect_relation"] = detect_relation
    if detect_source:
        entry["detect_source"] = detect_source

    detectors_filtered.append(entry)
    pc["detectors"] = detectors_filtered


def set_partition_change_propagation(
    *,
    data: MutableMapping[str, Any],
    upstream_model: str,
    enabled: bool,
    name: str | None,
    minimum_interval_seconds: int,
    targets: list[str],
) -> None:
    upstream_model = upstream_model.strip()
    if not upstream_model:
        raise ValueError("upstream_model must be non-empty")
    pc = _ensure_mapping(data, "partition_change")
    if "propagators" not in pc and "propagations" in pc and isinstance(pc.get("propagations"), list):
        pc["propagators"] = pc.get("propagations")
        del pc["propagations"]
    propagations = _ensure_list(pc, "propagators")

    propagations_filtered: list[dict[str, Any]] = []
    for p in propagations:
        if isinstance(p, Mapping) and p.get("upstream_model") == upstream_model:
            continue
        if isinstance(p, dict):
            propagations_filtered.append(p)

    entry: dict[str, Any] = {
        "upstream_model": upstream_model,
        "enabled": bool(enabled),
        "minimum_interval_seconds": int(minimum_interval_seconds),
        "targets": [{"job_name": t} for t in targets],
    }
    if name:
        entry["name"] = name

    propagations_filtered.append(entry)
    pc["propagators"] = propagations_filtered


def set_replication_entry(
    *,
    data: MutableMapping[str, Any],
    model: str,
    enabled: bool,
    destination_table: str | None,
    destination_schema: str | None,
    write_disposition: str | None,
    partition_column: str | None,
    primary_key: str | None = None,
) -> None:
    """Add or update a replication entry for a dbt model.

    Args:
        data: Orchestration config dict
        model: dbt model name to replicate
        enabled: Whether this replication entry is active
        destination_table: Target table name in SQL Server (default: model name)
        destination_schema: Target schema in SQL Server (default: dbo)
        write_disposition: dlt write disposition - "append", "replace", or "merge" (default: replace)
        partition_column: Column to filter by for partition-aware replication (optional)
        primary_key: Single column name used as the primary key in the destination table (applies to all write dispositions)
    """
    model = model.strip()
    if not model:
        raise ValueError("replication entry model must be non-empty")
    if write_disposition is not None and write_disposition not in {"append", "replace", "merge"}:
        raise ValueError('replication entry write_disposition must be "append", "replace", or "merge"')

    repl = _ensure_mapping(data, "replication")
    entries = _ensure_list(repl, "entries")

    entries_filtered: list[dict[str, Any]] = []
    for e in entries:
        if isinstance(e, Mapping) and e.get("model") == model:
            continue
        if isinstance(e, dict):
            entries_filtered.append(e)

    entry: dict[str, Any] = {
        "model": model,
        "enabled": bool(enabled),
    }
    entry["destination_table"] = destination_table.strip() if destination_table and destination_table.strip() else model
    entry["destination_schema"] = destination_schema.strip() if destination_schema and destination_schema.strip() else "dbo"
    entry["write_disposition"] = write_disposition.strip() if write_disposition and write_disposition.strip() else "replace"
    if partition_column and partition_column.strip():
        entry["partition_column"] = partition_column.strip()
    if primary_key and primary_key.strip():
        entry["primary_key"] = primary_key.strip()

    entries_filtered.append(entry)
    repl["entries"] = entries_filtered


def set_ssrs_report(
    *,
    data: MutableMapping[str, Any],
    name: str,
    model: str,
    subscription_description: str,
    enabled: bool,
) -> None:
    name = name.strip()
    if not name:
        raise ValueError("report name must be non-empty")
    model = model.strip()
    if not model:
        raise ValueError("report model must be non-empty")
    subscription_description = subscription_description.strip()
    if not subscription_description:
        raise ValueError("subscription_description must be non-empty")

    entry: dict[str, Any] = {
        "name": name,
        "model": model,
        "subscription_description": subscription_description,
        "enabled": bool(enabled),
    }

    reports = _ensure_list(data, "ssrs_reports")

    reports_filtered: list[dict[str, Any]] = []
    for r in reports:
        if isinstance(r, Mapping) and r.get("name") == name:
            continue
        if isinstance(r, dict):
            reports_filtered.append(r)

    reports_filtered.append(entry)
    data["ssrs_reports"] = reports_filtered


def delete_ssrs_report(*, data: MutableMapping[str, Any], name: str) -> bool:
    name = name.strip()
    if not name:
        return False
    reports = data.get("ssrs_reports")
    if not isinstance(reports, list):
        return False
    reports_filtered = [r for r in reports if not (isinstance(r, Mapping) and r.get("name") == name)]
    if len(reports_filtered) == len(reports):
        return False
    data["ssrs_reports"] = reports_filtered
    return True


PYTHON_JOB_DEFAULT_GROUP = "python_jobs"


def python_job_asset_name(name: str) -> str:
    """Asset-key-safe form of a python job name."""
    return re.sub(r"[^A-Za-z0-9_]", "_", name.strip())


def python_job_job_name(name: str) -> str:
    """Dagster job name generated for a python job entry.

    The ``_job`` suffix keeps it distinct from the asset key and from Dagster's
    implicit ``__ASSET_JOB``.
    """
    return f"{python_job_asset_name(name)}_job"


def validate_callable_path(value: str) -> str:
    """Return a normalized dotted import path, raising when it is not importable-shaped.

    A callable path must be at least two dot-separated Python identifiers, e.g.
    ``mypackage.hooks.notify``.
    """
    raw = (value or "").strip()
    if not raw:
        raise ValueError("callable must be a non-empty dotted path, e.g. 'mypackage.hooks.notify'")
    parts = raw.split(".")
    if len(parts) < 2:
        raise ValueError(f"callable '{raw}' must be a dotted path including a module, e.g. 'mypackage.hooks.notify'")
    for part in parts:
        if not part.isidentifier():
            raise ValueError(f"callable '{raw}' contains an invalid path segment '{part}'")
    return raw


def set_python_job(
    *,
    data: MutableMapping[str, Any],
    name: str,
    model: str,
    callable_: str,
    enabled: bool = True,
    group: str | None = None,
    description: str | None = None,
    resources: list[str] | None = None,
    kwargs: Mapping[str, Any] | None = None,
) -> None:
    """Add or replace a ``python_jobs`` entry keyed by ``name``."""
    name = name.strip()
    if not name:
        raise ValueError("python job name must be non-empty")
    model = model.strip()
    if not model:
        raise ValueError("python job model must be non-empty")
    callable_path = validate_callable_path(callable_)

    entry: dict[str, Any] = {
        "name": name,
        "model": model,
        "callable": callable_path,
        "enabled": bool(enabled),
    }
    if group is not None and group.strip():
        entry["group"] = group.strip()
    if description is not None and description.strip():
        entry["description"] = description.strip()
    if resources:
        entry["resources"] = sorted({r.strip() for r in resources if r and r.strip()})
    if kwargs:
        entry["kwargs"] = dict(kwargs)

    jobs = _ensure_list(data, "python_jobs")

    kept: list[Any] = []
    for job in jobs:
        if isinstance(job, Mapping) and job.get("name") == name:
            continue
        kept.append(job)

    kept.append(entry)
    data["python_jobs"] = kept


def delete_python_job(*, data: MutableMapping[str, Any], name: str) -> bool:
    name = name.strip()
    if not name:
        return False
    jobs = data.get("python_jobs")
    if not isinstance(jobs, list):
        return False
    kept = [j for j in jobs if not (isinstance(j, Mapping) and j.get("name") == name)]
    if len(kept) == len(jobs):
        return False
    data["python_jobs"] = kept
    return True


def derive_job_name_for_model(index: OrchestrationIndex, *, model: str) -> str | None:
    model = model.strip()
    if not model:
        return None
    if model in index.asset_job_models:
        return f"dbt_{model}_asset_job"
    job = index.group_job_by_model.get(model)
    if job:
        return str(job)
    return None
