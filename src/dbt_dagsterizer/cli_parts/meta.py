from __future__ import annotations

from pathlib import Path
from typing import Any

import click

from ..cron import cron_expression_warnings, validate_cron_expression
from ..dbt.manifest_prepare import (
    run_dbt_parse,
)
from ..orchestration_config import (
    PYTHON_JOB_DEFAULT_GROUP,
    delete_group_job,
    delete_python_job,
    delete_ssrs_report,
    derive_job_name_for_model,
    resolve_orchestration_path,
    set_group_job,
    set_model_destinations,
    set_python_job,
    set_schedule_skip,
    set_ssrs_report,
    validate_callable_path,
)
from ..orchestration_config import (
    index as index_orch,
)
from ..orchestration_config import (
    load_or_create as load_orch,
)
from ..orchestration_config import (
    set_asset_job as orch_set_asset_job,
)
from ..orchestration_config import (
    set_daily_config as orch_set_daily_config,
)
from ..orchestration_config import (
    set_hourly_config as orch_set_hourly_config,
)
from ..orchestration_config import (
    set_monthly_config as orch_set_monthly_config,
)
from ..orchestration_config import (
    set_partition as orch_set_partition,
)
from ..orchestration_config import (
    set_partition_change_detector as orch_set_detector,
)
from ..orchestration_config import (
    set_partition_change_propagation as orch_set_propagation,
)
from ..orchestration_config import (
    set_replication_entry as orch_set_replication_entry,
)
from ..orchestration_config import (
    set_schedule as orch_set_schedule,
)
from ..orchestration_config import (
    set_timezone as orch_set_timezone,
)
from ..resources import RESOURCE_KEYS
from .common import (
    dbt_profiles_dir,
    default_dbt_target,
    destination_routing_configured,
    load_orchestration_manifest,
    orchestration_path,
    resolve_dir_arg,
    select_models,
    split_csv,
)
from .validation import (
    save_orchestration_with_validation,
    validate_orchestration,
    validate_orchestration_structure,
)

_HOUR_UNSET = -9999


def _load_selection_manifest(*, dbt_project_dir: Path, path_: str, prepare: bool) -> dict[str, Any]:
    data = load_orch(orchestration_path(dbt_project_dir=dbt_project_dir, path_=path_))
    try:
        return load_orchestration_manifest(
            dbt_project_dir=dbt_project_dir, orchestration=data, prepare=prepare
        )
    except (ValueError, FileNotFoundError) as exc:
        raise click.ClickException(str(exc)) from exc


def _parse_configured_targets(*, dbt_project_dir: Path, data: dict[str, Any]) -> None:
    try:
        if destination_routing_configured(data):
            load_orchestration_manifest(dbt_project_dir=dbt_project_dir, orchestration=data, prepare=True)
        else:
            run_dbt_parse(
                dbt_project_dir=dbt_project_dir,
                dbt_profiles_dir=dbt_profiles_dir(dbt_project_dir),
                dbt_target=default_dbt_target(),
            )
    except (ValueError, FileNotFoundError) as exc:
        raise click.ClickException(str(exc)) from exc


def _parse_kwargs_csv(value: str) -> dict[str, str]:
    """Parse ``key=value,key=value`` into a dict; all values stay strings."""
    parsed: dict[str, str] = {}
    for item in split_csv(value):
        if "=" not in item:
            raise click.ClickException(f"--kwargs entries must be key=value (got '{item}')")
        key, _, raw = item.partition("=")
        key = key.strip()
        if not key:
            raise click.ClickException("--kwargs entries must have a non-empty key")
        parsed[key] = raw.strip()
    return parsed


def build_meta_group() -> click.Group:
    @click.group()
    def meta() -> None:
        pass

    @meta.command("init")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--force/--no-force", default=False, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_init(dbt_project_dir: str, path_: str, force: bool, parse: bool) -> None:
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        if target.exists() and not force:
            raise click.ClickException(f"File already exists: {target} (use --force to overwrite)")

        data = load_orch(target)
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=False)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("destination")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--model", required=True, help="dbt SQL model name")
    @click.option(
        "--destination", "destinations", required=True, multiple=True,
        type=click.Choice(["starrocks", "mssql"]), help="Repeat to build on both destinations",
    )
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_destination(
        dbt_project_dir: str, path_: str, model: str, destinations: tuple[str, ...], prepare: bool, parse: bool
    ) -> None:
        """Replace the database destinations for one dbt SQL model."""
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")
        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        try:
            set_model_destinations(data=data, model=model, destinations=list(destinations))
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("job")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--models", default="", help="Comma-separated model names")
    @click.option("--tag", "tag_", default="", help="Select models by existing dbt tag")
    @click.option("--name", "job_name", required=True)
    @click.option("--include-upstream/--no-include-upstream", default=False, show_default=True)
    @click.option("--partitions", default="", help="daily|hourly|monthly|unpartitioned|none")
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_job(
        dbt_project_dir: str,
        path_: str,
        models: str,
        tag_: str,
        job_name: str,
        include_upstream: bool,
        partitions: str,
        prepare: bool,
        parse: bool,
    ) -> None:
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        manifest = _load_selection_manifest(
            dbt_project_dir=dbt_project_path, path_=path_, prepare=prepare
        ) if (tag_ or prepare) else None
        selected = select_models(dbt_project_dir=dbt_project_path, manifest=manifest, models_csv=models, tag_=tag_)
        if not selected:
            raise click.ClickException("No models selected (use --models or --tag)")

        partitions_value = partitions.strip().lower() or None
        if partitions_value is not None and partitions_value not in {
            "daily",
            "hourly",
            "monthly",
            "unpartitioned",
            "none",
        }:
            raise click.ClickException("--partitions must be one of daily|hourly|monthly|unpartitioned|none")
        job_partitions = None if partitions_value in {None, "none"} else partitions_value

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        set_group_job(
            data=data,
            job_name=job_name,
            models=selected,
            include_upstream=include_upstream,
            partitions=job_partitions,
        )
        if job_partitions is not None:
            for m in selected:
                orch_set_partition(data=data, model=m, partition=job_partitions)
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("job-delete")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--name", "job_name", required=True)
    @click.option("--force/--no-force", default=False, show_default=True)
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_job_delete(
        dbt_project_dir: str,
        path_: str,
        job_name: str,
        force: bool,
        prepare: bool,
        parse: bool,
    ) -> None:
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)

        schedules = data.get("schedules")
        schedule_refs: list[str] = []
        if isinstance(schedules, dict):
            for name, cfg in schedules.items():
                if isinstance(cfg, dict) and cfg.get("job_name") == job_name:
                    schedule_refs.append(str(name))

        pc = data.get("partition_change")
        propagators = pc.get("propagators") if isinstance(pc, dict) else None
        propagator_refs: list[str] = []
        if isinstance(propagators, list):
            for p in propagators:
                if not isinstance(p, dict):
                    continue
                upstream_model = p.get("upstream_model")
                targets = p.get("targets")
                if not isinstance(targets, list):
                    continue
                for t in targets:
                    if isinstance(t, dict) and t.get("job_name") == job_name:
                        propagator_refs.append(str(upstream_model))
                        break

        if (schedule_refs or propagator_refs) and not force:
            details = []
            if schedule_refs:
                details.append(f"schedules: {sorted(set(schedule_refs))}")
            if propagator_refs:
                details.append(f"propagators targeting job: {sorted(set(propagator_refs))}")
            raise click.ClickException(
                f"Job '{job_name}' is still referenced ({'; '.join(details)}). Re-run with --force to remove references."
            )

        if isinstance(schedules, dict) and schedule_refs:
            for name in schedule_refs:
                schedules.pop(name, None)

        if isinstance(propagators, list) and propagator_refs:
            new_props: list[dict] = []
            for p in propagators:
                if not isinstance(p, dict):
                    continue
                targets = p.get("targets")
                if not isinstance(targets, list):
                    new_props.append(p)
                    continue
                filtered = [t for t in targets if not (isinstance(t, dict) and t.get("job_name") == job_name)]
                if not filtered:
                    continue
                p["targets"] = filtered
                new_props.append(p)
            pc["propagators"] = new_props

        deleted = delete_group_job(data=data, job_name=job_name)
        if not deleted:
            raise click.ClickException(f"Job not found: {job_name}")
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("partition")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--models", default="", help="Comma-separated model names")
    @click.option("--tag", "tag_", default="", help="Select models by existing dbt tag")
    @click.option("--type", "partition_type", required=True, help="daily|hourly|monthly|unpartitioned")
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_partition(
        dbt_project_dir: str,
        path_: str,
        models: str,
        tag_: str,
        partition_type: str,
        prepare: bool,
        parse: bool,
    ) -> None:
        # Handle partition type
        if partition_type not in {"daily", "hourly", "monthly", "unpartitioned"}:
            raise click.ClickException("--type must be one of daily|hourly|monthly|unpartitioned")
        partition_value = partition_type

        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        manifest = _load_selection_manifest(
            dbt_project_dir=dbt_project_path, path_=path_, prepare=prepare
        ) if (tag_ or prepare) else None
        selected = select_models(dbt_project_dir=dbt_project_path, manifest=manifest, models_csv=models, tag_=tag_)
        if not selected:
            raise click.ClickException("No models selected (use --models or --tag)")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        for m in selected:
            orch_set_partition(data=data, model=m, partition=partition_value)
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("asset-job")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--models", default="", help="Comma-separated model names")
    @click.option("--tag", "tag_", default="", help="Select models by existing dbt tag")
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_asset_job(
        dbt_project_dir: str,
        path_: str,
        models: str,
        tag_: str,
        prepare: bool,
        parse: bool,
    ) -> None:
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")
        manifest = _load_selection_manifest(
            dbt_project_dir=dbt_project_path, path_=path_, prepare=prepare
        ) if (tag_ or prepare) else None
        selected = select_models(dbt_project_dir=dbt_project_path, manifest=manifest, models_csv=models, tag_=tag_)
        if not selected:
            raise click.ClickException("No models selected (use --models or --tag)")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        for m in selected:
            orch_set_asset_job(data=data, model=m, enabled=True)
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("asset-job-delete")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--models", default="", help="Comma-separated model names")
    @click.option("--tag", "tag_", default="", help="Select models by existing dbt tag")
    @click.option("--force/--no-force", default=False, show_default=True)
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_asset_job_delete(
        dbt_project_dir: str,
        path_: str,
        models: str,
        tag_: str,
        force: bool,
        prepare: bool,
        parse: bool,
    ) -> None:
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")
        manifest = _load_selection_manifest(
            dbt_project_dir=dbt_project_path, path_=path_, prepare=prepare
        ) if (tag_ or prepare) else None
        selected = select_models(dbt_project_dir=dbt_project_path, manifest=manifest, models_csv=models, tag_=tag_)
        if not selected:
            raise click.ClickException("No models selected (use --models or --tag)")
        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)

        schedules = data.get("schedules")
        schedule_refs: list[str] = []
        if isinstance(schedules, dict):
            job_names = {f"dbt_{m}_asset_job" for m in selected}
            for name, cfg in schedules.items():
                if not isinstance(cfg, dict):
                    continue
                if cfg.get("job_name") in job_names:
                    schedule_refs.append(str(name))

        if schedule_refs and not force:
            raise click.ClickException(
                f"Asset job(s) still referenced by schedules {sorted(set(schedule_refs))}. Re-run with --force to delete schedules."
            )
        if isinstance(schedules, dict) and schedule_refs:
            for name in schedule_refs:
                schedules.pop(name, None)

        for m in selected:
            orch_set_asset_job(data=data, model=m, enabled=False)
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("schedule")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--models", default="", help="Comma-separated model names")
    @click.option("--tag", "tag_", default="", help="Select models by existing dbt tag")
    @click.option("--name", required=True)
    @click.option("--hour", type=int, default=_HOUR_UNSET, help="Required for --schedule-type daily_at and monthly_at; optional for hourly_at (default 0); unused for cron. Valid 0..23")
    @click.option("--minute", type=int, default=None, help="Required for --schedule-type daily_at, hourly_at and monthly_at; unused for cron. Valid 0..59")
    @click.option("--lookback-days", type=int, default=0, show_default=True)
    @click.option("--offset-days", type=int, default=1, show_default=True)
    @click.option("--lookback-hours", type=int, default=0, show_default=True)
    @click.option("--offset-hours", type=int, default=1, show_default=True)
    @click.option("--day-of-month", type=int, default=1, show_default=True, help="For monthly_at. Valid 1..28")
    @click.option("--lookback-months", type=int, default=0, show_default=True)
    @click.option("--offset-months", type=int, default=1, show_default=True)
    @click.option("--cron-expression", default="", help="Five-field cron expression (e.g. '*/15 * * * *'); required for --schedule-type cron")
    @click.option(
        "--partition-type",
        type=click.Choice(["daily", "hourly", "monthly", "unpartitioned"]),
        default=None,
        help="Partition window a cron schedule targets (default daily)",
    )
    @click.option("--schedule-type", type=click.Choice(["daily_at", "hourly_at", "monthly_at", "cron"]), default="daily_at", show_default=True)
    @click.option("--enabled/--disabled", default=True, show_default=True)
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_schedule(
        dbt_project_dir: str,
        path_: str,
        models: str,
        tag_: str,
        name: str,
        hour: int,
        minute: int | None,
        lookback_days: int,
        offset_days: int,
        lookback_hours: int,
        offset_hours: int,
        day_of_month: int,
        lookback_months: int,
        offset_months: int,
        cron_expression: str,
        partition_type: str | None,
        schedule_type: str,
        enabled: bool,
        prepare: bool,
        parse: bool,
    ) -> None:
        cron_expression_value: str | None = None
        partition_type_value: str | None = None
        if schedule_type == "cron":
            if not cron_expression.strip():
                raise click.ClickException("--cron-expression is required when --schedule-type is cron")
            try:
                cron_expression_value = validate_cron_expression(cron_expression)
            except ValueError as exc:
                raise click.ClickException(str(exc)) from exc
            for warning in cron_expression_warnings(cron_expression_value):
                click.echo(f"WARN: {warning}")
            partition_type_value = partition_type or "daily"
        else:
            if cron_expression.strip():
                raise click.ClickException("--cron-expression requires --schedule-type cron")
            if partition_type:
                raise click.ClickException("--partition-type is only valid with --schedule-type cron")
            if schedule_type in {"daily_at", "monthly_at"} and hour == _HOUR_UNSET:
                raise click.ClickException(f"--hour is required when --schedule-type is {schedule_type}")
            if schedule_type == "hourly_at" and hour == _HOUR_UNSET:
                hour = 0
            if minute is None:
                raise click.ClickException(f"--minute is required when --schedule-type is {schedule_type}")

        hour_value = None if hour == _HOUR_UNSET else hour
        if hour_value is not None and (hour_value < 0 or hour_value > 23):
            raise click.ClickException("--hour must be 0..23")
        if minute is not None and (minute < 0 or minute > 59):
            raise click.ClickException("--minute must be 0..59")
        if lookback_days < 0:
            raise click.ClickException("--lookback-days must be >= 0")
        if offset_days < 0:
            raise click.ClickException("--offset-days must be >= 0")
        if lookback_hours < 0:
            raise click.ClickException("--lookback-hours must be >= 0")
        if offset_hours < 0:
            raise click.ClickException("--offset-hours must be >= 0")
        # cron never fires on a 29th-31st during a shorter month, so the schedule would silently stall.
        if day_of_month < 1 or day_of_month > 28:
            raise click.ClickException("--day-of-month must be 1..28")
        if lookback_months < 0:
            raise click.ClickException("--lookback-months must be >= 0")
        if offset_months < 0:
            raise click.ClickException("--offset-months must be >= 0")

        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        manifest = _load_selection_manifest(
            dbt_project_dir=dbt_project_path, path_=path_, prepare=prepare
        ) if (tag_ or prepare) else None
        selected = select_models(dbt_project_dir=dbt_project_path, manifest=manifest, models_csv=models, tag_=tag_)
        if not selected:
            raise click.ClickException("No models selected (use --models or --tag)")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        idx = index_orch(data)

        schedule_job_name = derive_job_name_for_model(idx, model=selected[0])
        if schedule_job_name is None:
            schedule_job_name = f"dbt_{selected[0]}_asset_job"
            orch_set_asset_job(data=data, model=selected[0], enabled=True)

        orch_set_schedule(
            data=data,
            name=name,
            job_name=schedule_job_name,
            schedule_type=schedule_type,
            hour=hour_value,
            minute=minute,
            lookback_days=lookback_days,
            offset_days=offset_days,
            lookback_hours=lookback_hours,
            offset_hours=offset_hours,
            day_of_month=day_of_month,
            lookback_months=lookback_months,
            offset_months=offset_months,
            enabled=enabled,
            cron_expression=cron_expression_value,
            partition_type=partition_type_value,
        )
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("schedule-skip")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--name", default=None, help="Schedule override name; omit for global rules")
    @click.option("--days", default=None, help="Comma-separated weekdays (mon..sun)")
    @click.option(
        "--time-range", "time_ranges", multiple=True,
        help="Repeatable HH:MM-HH:MM or mon,tue@HH:MM-HH:MM exclusion",
    )
    @click.option("--clear", is_flag=True, help="Remove rules; named overrides resume inheritance")
    @click.option("--disable", is_flag=True, help="Opt a named schedule out of global skip rules")
    def meta_schedule_skip(
        dbt_project_dir: str,
        path_: str,
        name: str | None,
        days: str | None,
        time_ranges: tuple[str, ...],
        clear: bool,
        disable: bool,
    ) -> None:
        if days is not None and not days.strip():
            raise click.ClickException("--days must contain weekdays (mon..sun)")
        ranges = []
        for value in time_ranges:
            weekdays, separator, time_range = value.partition("@")
            if not separator:
                time_range = weekdays
            endpoints = time_range.split("-")
            if len(endpoints) != 2:
                raise click.ClickException(
                    "--time-range must be HH:MM-HH:MM or mon,tue@HH:MM-HH:MM"
                )
            window: dict[str, Any] = {"start": endpoints[0], "end": endpoints[1]}
            if separator:
                window["days"] = weekdays.split(",")
            ranges.append(window)

        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")
        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        try:
            set_schedule_skip(
                data=data,
                name=name,
                days=days.split(",") if days is not None else None,
                time_ranges=ranges if time_ranges else None,
                clear=clear,
                disable=disable,
            )
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc
        save_orchestration_with_validation(
            target=target, data=data, dbt_project_dir=dbt_project_path, prepare=False,
        )
        click.echo(str(target))

    @meta.group("partition-change")
    def meta_partition_change() -> None:
        pass

    @meta_partition_change.command("detector")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--model", required=True)
    @click.option("--enabled/--disabled", default=False, show_default=True)
    @click.option("--name", default="")
    @click.option("--job-name", default="")
    @click.option("--detect-relation", default="")
    @click.option("--detect-source", default="", help="source.table")
    @click.option("--partition-date-expr", required=True)
    @click.option("--updated-at-expr", required=True)
    @click.option("--lookback-days", type=int, default=0, show_default=True)
    @click.option("--offset-days", type=int, default=0, show_default=True)
    @click.option("--lookback-months", type=int, default=None, help="For monthly models; takes precedence over --lookback-days")
    @click.option("--offset-months", type=int, default=None, help="For monthly models; takes precedence over --offset-days")
    @click.option("--minimum-interval-seconds", type=int, default=60, show_default=True)
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_partition_change_detector(
        dbt_project_dir: str,
        path_: str,
        model: str,
        enabled: bool,
        name: str,
        job_name: str,
        detect_relation: str,
        detect_source: str,
        partition_date_expr: str,
        updated_at_expr: str,
        lookback_days: int,
        offset_days: int,
        lookback_months: int | None,
        offset_months: int | None,
        minimum_interval_seconds: int,
        prepare: bool,
        parse: bool,
    ) -> None:
        if lookback_days < 0:
            raise click.ClickException("--lookback-days must be >= 0")
        if offset_days < 0:
            raise click.ClickException("--offset-days must be >= 0")
        if lookback_months is not None and lookback_months < 0:
            raise click.ClickException("--lookback-months must be >= 0")
        if offset_months is not None and offset_months < 0:
            raise click.ClickException("--offset-months must be >= 0")
        if minimum_interval_seconds <= 0:
            raise click.ClickException("--minimum-interval-seconds must be > 0")
        if bool(detect_relation.strip()) == bool(detect_source.strip()):
            raise click.ClickException("Specify exactly one of --detect-relation or --detect-source")

        detect_source_dict = None
        if detect_source.strip():
            if "." not in detect_source:
                raise click.ClickException("--detect-source must be in format source.table")
            source, table = detect_source.split(".", 1)
            detect_source_dict = {"source": source.strip(), "table": table.strip()}

        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        idx = index_orch(data)

        job_name_value = job_name.strip() or derive_job_name_for_model(idx, model=model) or None
        orch_set_detector(
            data=data,
            model=model,
            enabled=enabled,
            name=name.strip() or None,
            job_name=job_name_value,
            detect_relation=detect_relation.strip() or None,
            detect_source=detect_source_dict,
            partition_date_expr=partition_date_expr,
            updated_at_expr=updated_at_expr,
            lookback_days=lookback_days,
            offset_days=offset_days,
            lookback_months=lookback_months,
            offset_months=offset_months,
            minimum_interval_seconds=minimum_interval_seconds,
        )
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    def _propagator_impl(
        *,
        dbt_project_dir: str,
        path_: str,
        model: str,
        enabled: bool,
        name: str,
        minimum_interval_seconds: int,
        targets: str,
        prepare: bool,
        parse: bool,
    ) -> None:
        if minimum_interval_seconds <= 0:
            raise click.ClickException("--minimum-interval-seconds must be > 0")
        targets_list = split_csv(targets)
        if not targets_list:
            raise click.ClickException("--targets must be a non-empty comma-separated list")

        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        orch_set_propagation(
            data=data,
            upstream_model=model,
            enabled=enabled,
            name=name.strip() or None,
            minimum_interval_seconds=minimum_interval_seconds,
            targets=targets_list,
        )
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta_partition_change.command("propagator")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--model", required=True)
    @click.option("--enabled/--disabled", default=False, show_default=True)
    @click.option("--name", default="")
    @click.option("--minimum-interval-seconds", type=int, default=30, show_default=True)
    @click.option("--targets", required=True, help="Comma-separated job names")
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_partition_change_propagator(
        dbt_project_dir: str,
        path_: str,
        model: str,
        enabled: bool,
        name: str,
        minimum_interval_seconds: int,
        targets: str,
        prepare: bool,
        parse: bool,
    ) -> None:
        _propagator_impl(
            dbt_project_dir=dbt_project_dir,
            path_=path_,
            model=model,
            enabled=enabled,
            name=name,
            minimum_interval_seconds=minimum_interval_seconds,
            targets=targets,
            prepare=prepare,
            parse=parse,
        )

    @meta.group("replication")
    def meta_replication() -> None:
        """Configure StarRocks-to-SQL Server replication via dlt."""
        pass

    @meta_replication.command("entry")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--model", required=True, help="dbt model name to replicate")
    @click.option("--enabled/--disabled", default=True, show_default=True)
    @click.option("--destination-table", default="", help="Target table in SQL Server (default: model name)")
    @click.option("--destination-schema", default="", help="Target schema in SQL Server (default: dbo)")
    @click.option(
        "--write-disposition",
        default="replace",
        show_default=True,
        type=click.Choice(["append", "replace", "merge"], case_sensitive=False),
        help="dlt write disposition",
    )
    @click.option(
        "--partition-column",
        default="",
        help="Column to filter by for partition-aware replication (required for partitioned models)",
    )
    @click.option(
        "--primary-key",
        default="",
        help="Single column name used as the primary key in the destination table",
    )
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_replication_entry(
        dbt_project_dir: str,
        path_: str,
        model: str,
        enabled: bool,
        destination_table: str,
        destination_schema: str,
        write_disposition: str,
        partition_column: str,
        primary_key: str,
        prepare: bool,
        parse: bool,
    ) -> None:
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)

        # Ensure replication is enabled when adding an entry
        repl = data.setdefault("replication", {})
        repl["enabled"] = True

        orch_set_replication_entry(
            data=data,
            model=model,
            enabled=enabled,
            destination_table=destination_table or None,
            destination_schema=destination_schema or None,
            write_disposition=write_disposition,
            partition_column=partition_column or None,
            primary_key=primary_key or None,
        )
        save_orchestration_with_validation(
            target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare
        )
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("validate")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    def meta_validate(dbt_project_dir: str, path_: str, prepare: bool) -> None:
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        orch_path = resolve_orchestration_path(dbt_project_dir=dbt_project_path, path_=Path(path_))
        orchestration = load_orch(orch_path)

        issues = validate_orchestration_structure(orchestration=orchestration)
        if not any(issue.level == "error" for issue in issues):
            try:
                manifest = load_orchestration_manifest(
                    dbt_project_dir=dbt_project_path, orchestration=orchestration, prepare=prepare
                )
            except FileNotFoundError as exc:
                raise click.ClickException(
                    f"manifest or profile not found: {exc} (re-run with --prepare to run dbt parse)"
                ) from exc
            except ValueError as exc:
                raise click.ClickException(str(exc)) from exc
            issues.extend(
                validate_orchestration(
                    manifest=manifest,
                    orchestration=orchestration,
                    require_file_exists=True,
                    orchestration_path=orch_path,
                )
            )
        errors = [i for i in issues if i.level == "error"]
        for issue in issues:
            prefix = "ERROR" if issue.level == "error" else "WARN"
            click.echo(f"{prefix}: {issue.message}")
        if errors:
            raise click.ClickException(f"Validation failed with {len(errors)} error(s)")
        click.echo("OK")

    @meta.command("partition-config")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option(
        "--include-current-day-partition/--no-include-current-day-partition",
        default=None,
        help="Include today's partition in DailyPartitionsDefinition",
    )
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    def meta_partition_config(
        dbt_project_dir: str,
        path_: str,
        include_current_day_partition: bool | None,
        prepare: bool,
    ) -> None:
        """Configure daily partition definition parameters."""
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        orch_set_daily_config(data=data, include_current_day_partition=include_current_day_partition)
        save_orchestration_with_validation(
            target=target,
            data=data,
            dbt_project_dir=dbt_project_path,
            prepare=prepare,
        )
        click.echo(str(target))

    @meta.command("hourly-config")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option(
        "--include-current-hour-partition/--no-include-current-hour-partition",
        default=None,
        help="Include the current hour's partition in HourlyPartitionsDefinition",
    )
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    def meta_hourly_config(
        dbt_project_dir: str,
        path_: str,
        include_current_hour_partition: bool | None,
        prepare: bool,
    ) -> None:
        """Configure hourly partition definition parameters."""
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        orch_set_hourly_config(data=data, include_current_hour_partition=include_current_hour_partition)
        save_orchestration_with_validation(
            target=target,
            data=data,
            dbt_project_dir=dbt_project_path,
            prepare=prepare,
        )
        click.echo(str(target))

    @meta.command("monthly-config")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option(
        "--include-current-month-partition/--no-include-current-month-partition",
        default=None,
        help="Include the in-progress month's partition in MonthlyPartitionsDefinition",
    )
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    def meta_monthly_config(
        dbt_project_dir: str,
        path_: str,
        include_current_month_partition: bool | None,
        prepare: bool,
    ) -> None:
        """Configure monthly partition definition parameters."""
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        orch_set_monthly_config(data=data, include_current_month_partition=include_current_month_partition)
        save_orchestration_with_validation(
            target=target,
            data=data,
            dbt_project_dir=dbt_project_path,
            prepare=prepare,
        )
        click.echo(str(target))

    @meta.command("timezone")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--timezone", required=True, help="IANA timezone name (e.g. UTC, Asia/Shanghai)")
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    def meta_timezone(
        dbt_project_dir: str,
        path_: str,
        timezone: str,
        prepare: bool,
    ) -> None:
        """Set the global schedule execution timezone."""
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        orch_set_timezone(data=data, timezone=timezone)
        save_orchestration_with_validation(
            target=target,
            data=data,
            dbt_project_dir=dbt_project_path,
            prepare=prepare,
        )
        click.echo(str(target))

    @meta.command("report")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--name", required=True, help="Report identifier (unique per project)")
    @click.option("--model", required=True, help="dbt model whose materialization triggers the report")
    @click.option("--subscription-description", required=True, help="SSRS subscription description used to look up its SQL Server Agent job")
    @click.option("--enabled/--disabled", default=True, show_default=True)
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    def meta_report(
        dbt_project_dir: str,
        path_: str,
        name: str,
        model: str,
        subscription_description: str,
        enabled: bool,
        prepare: bool,
    ) -> None:
        """Configure an SSRS subscription trigger after a dbt model materializes."""
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        set_ssrs_report(
            data=data,
            name=name,
            model=model,
            subscription_description=subscription_description,
            enabled=enabled,
        )
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        click.echo(str(target))

    @meta.command("report-delete")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--name", required=True)
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    def meta_report_delete(
        dbt_project_dir: str,
        path_: str,
        name: str,
        prepare: bool,
    ) -> None:
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        if not delete_ssrs_report(data=data, name=name):
            raise click.ClickException(f"Report not found: {name}")
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        click.echo(str(target))

    @meta.command("python-job")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--name", required=True, help="Python job identifier (unique per project)")
    @click.option("--model", required=True, help="dbt model whose materialization triggers the job")
    @click.option("--callable", "callable_", required=True, help="Dotted path, e.g. mypkg.hooks.notify")
    @click.option("--enabled/--disabled", default=True, show_default=True)
    @click.option("--group", default="", help=f"Asset group name (default: {PYTHON_JOB_DEFAULT_GROUP})")
    @click.option("--description", default="", help="Asset description shown in the Dagster UI")
    @click.option("--resources", default="", help=f"Comma-separated resource keys to expose: {', '.join(sorted(RESOURCE_KEYS))}")
    @click.option("--kwargs", "kwargs_csv", default="", help="Static keyword arguments as key=value,key=value")
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    @click.option("--parse/--no-parse", default=False, show_default=True)
    def meta_python_job(
        dbt_project_dir: str,
        path_: str,
        name: str,
        model: str,
        callable_: str,
        enabled: bool,
        group: str,
        description: str,
        resources: str,
        kwargs_csv: str,
        prepare: bool,
        parse: bool,
    ) -> None:
        """Run a Python callable after a dbt model materializes."""
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        try:
            callable_path = validate_callable_path(callable_)
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc

        resource_keys = split_csv(resources)
        unknown = sorted(set(resource_keys) - set(RESOURCE_KEYS))
        if unknown:
            raise click.ClickException(
                f"Unknown resource(s) {unknown}; available: {', '.join(sorted(RESOURCE_KEYS))}"
            )

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        set_python_job(
            data=data,
            name=name,
            model=model,
            callable_=callable_path,
            enabled=enabled,
            group=group or None,
            description=description or None,
            resources=resource_keys or None,
            kwargs=_parse_kwargs_csv(kwargs_csv) or None,
        )
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        if parse:
            _parse_configured_targets(dbt_project_dir=dbt_project_path, data=data)
        click.echo(str(target))

    @meta.command("python-job-delete")
    @click.option("--dbt-project-dir", default="./dbt_project", show_default=True)
    @click.option("--path", "path_", default="dagsterization.yml", show_default=True)
    @click.option("--name", required=True)
    @click.option("--prepare/--no-prepare", default=True, show_default=True)
    def meta_python_job_delete(
        dbt_project_dir: str,
        path_: str,
        name: str,
        prepare: bool,
    ) -> None:
        """Remove a python_jobs entry."""
        dbt_project_path = resolve_dir_arg(dbt_project_dir)
        if not dbt_project_path.exists():
            raise click.ClickException(f"dbt project dir does not exist: {dbt_project_path}")

        target = orchestration_path(dbt_project_dir=dbt_project_path, path_=path_)
        data = load_orch(target)
        if not delete_python_job(data=data, name=name):
            raise click.ClickException(f"Python job not found: {name}")
        save_orchestration_with_validation(target=target, data=data, dbt_project_dir=dbt_project_path, prepare=prepare)
        click.echo(str(target))

    return meta
