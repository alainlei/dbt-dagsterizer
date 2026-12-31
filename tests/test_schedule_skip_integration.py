"""Exercise schedule exclusions through Dagster's public tick evaluation API."""

from __future__ import annotations

from datetime import datetime, timezone

import dagster as dg
import pytest
from ruamel.yaml import YAML

from dbt_dagsterizer.schedule_skip import ScheduleSkipConfig, parse_schedule_skip
from dbt_dagsterizer.schedules.dbt.factory import build_dbt_schedules
from dbt_dagsterizer.schedules.replication.factory import build_replication_schedules

PARTITION_KINDS = ("daily", "hourly", "monthly", "unpartitioned")
FAMILIES = ("dbt", "replication")
MONDAY = datetime(2026, 6, 15, 9, tzinfo=timezone.utc)
TUESDAY = datetime(2026, 6, 16, 9, tzinfo=timezone.utc)
WINDOW_FIELDS = {
    "daily": ("partition_offset_days", "partition_lookback_days"),
    "hourly": ("partition_offset_hours", "partition_lookback_hours"),
    "monthly": ("partition_offset_months", "partition_lookback_months"),
}


def _job(partition_kind, name="skip_fixture_job"):
    partitions = {
        "daily": lambda: dg.DailyPartitionsDefinition(start_date="2025-01-01", end_offset=1),
        "hourly": lambda: dg.HourlyPartitionsDefinition(
            start_date="2025-01-01-00:00", end_offset=1
        ),
        "monthly": lambda: dg.MonthlyPartitionsDefinition(start_date="2025-01-01", end_offset=1),
        "unpartitioned": lambda: None,
    }[partition_kind]()

    @dg.job(name=name, partitions_def=partitions)
    def stub_job():
        pass

    return stub_job


def _spec(partition_kind, *, name="skip_fixture_schedule", lookback=0, **extra):
    spec = {
        "name": name,
        "job_name": "skip_fixture_job",
        "cron_schedule": "0 * * * *",
        "partition_type": partition_kind,
        "timezone": "UTC",
        "enabled": True,
    }
    if partition_kind != "unpartitioned":
        offset_field, lookback_field = WINDOW_FIELDS[partition_kind]
        spec.update({offset_field: 1, lookback_field: lookback})
    spec.update(extra)
    return spec


def _build(family, specs, jobs, monkeypatch, **kwargs):
    if family == "dbt":
        return build_dbt_schedules(specs, jobs, **kwargs)
    monkeypatch.setattr(
        "dbt_dagsterizer.jobs.replication.get_replication_jobs_by_name", lambda: jobs
    )
    return build_replication_schedules(specs, **kwargs)


def _evaluate(schedule, tick, repository=None):
    # Calling decorated_fn directly would bypass the should_execute exclusion.
    with dg.build_schedule_context(
        scheduled_execution_time=tick, repository_def=repository
    ) as context:
        return schedule.evaluate_tick(context)


def _repository(jobs, schedules):
    return dg.Definitions(jobs=list(jobs.values()), schedules=schedules).get_repository_def()


def _assert_skipped(result):
    assert not result.run_requests
    assert result.skip_message


def _assert_permitted(result):
    assert result.skip_message is None
    assert len(result.run_requests) == 1


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize("partition_kind", PARTITION_KINDS)
def test_global_day_skips_before_partition_requests_need_a_repository(
    family, partition_kind, monkeypatch
):
    # Replication lookbacks lack run keys, so evaluate them only on skipped ticks.
    spec = _spec(partition_kind, lookback=2)
    jobs = {"skip_fixture_job": _job(partition_kind)}
    schedule = _build(
        family, [spec], jobs, monkeypatch, skip_config=parse_schedule_skip({"days": ["mon"]})
    )[0]

    _assert_skipped(_evaluate(schedule, MONDAY))


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize("partition_kind", PARTITION_KINDS)
@pytest.mark.parametrize("raw", [{}, {"days": ["sun"]}])
def test_permitted_requests_match_no_policy_for_every_partition_kind(
    family, partition_kind, raw, monkeypatch
):
    spec = _spec(partition_kind)
    jobs = {"skip_fixture_job": _job(partition_kind)}
    baseline = _build(family, [spec], jobs, monkeypatch)[0]
    configured = _build(
        family, [spec], jobs, monkeypatch, skip_config=parse_schedule_skip(raw)
    )[0]
    repository = _repository(jobs, [configured])

    expected = _evaluate(baseline, TUESDAY, repository)
    actual = _evaluate(configured, TUESDAY, repository)
    _assert_permitted(actual)
    assert actual.run_requests == expected.run_requests
    assert actual.run_requests[0].partition_key == {
        "daily": "2026-06-15",
        "hourly": "2026-06-16-08:00",
        "monthly": "2026-05-01",
        "unpartitioned": None,
    }[partition_kind]
    if family == "replication" or partition_kind == "unpartitioned":
        assert actual.run_requests[0].run_key is None
    else:
        assert actual.run_requests[0].run_key == (
            f"skip_fixture_schedule:{actual.run_requests[0].partition_key}"
        )


@pytest.mark.parametrize("partition_kind", PARTITION_KINDS[:-1])
@pytest.mark.parametrize("dedupe", [True, False])
def test_dbt_permitted_lookback_and_run_keys_are_unchanged(partition_kind, dedupe):
    spec = _spec(partition_kind, lookback=2, dedupe_across_ticks=dedupe)
    jobs = {"skip_fixture_job": _job(partition_kind)}
    baseline = build_dbt_schedules([spec], jobs)[0]
    schedule = build_dbt_schedules(
        [spec], jobs, skip_config=parse_schedule_skip({"days": ["sun"]})
    )[0]
    repository = _repository(jobs, [schedule])

    actual = _evaluate(schedule, TUESDAY, repository)
    assert actual.skip_message is None
    assert actual.run_requests == _evaluate(baseline, TUESDAY, repository).run_requests
    assert [request.partition_key for request in actual.run_requests] == {
        "daily": ["2026-06-15", "2026-06-14", "2026-06-13"],
        "hourly": ["2026-06-16-08:00", "2026-06-16-07:00", "2026-06-16-06:00"],
        "monthly": ["2026-05-01", "2026-04-01", "2026-03-01"],
    }[partition_kind]
    suffix = "" if dedupe else ":20260616T090000"
    assert [request.run_key for request in actual.run_requests] == [
        f"skip_fixture_schedule:{request.partition_key}{suffix}"
        for request in actual.run_requests
    ]


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize("partition_kind", PARTITION_KINDS)
@pytest.mark.parametrize(
    "zone,tick,skipped",
    [
        ("UTC", datetime(2026, 6, 14, 17, tzinfo=timezone.utc), False),
        ("Asia/Shanghai", datetime(2026, 6, 14, 17, tzinfo=timezone.utc), True),
        ("Asia/Shanghai", datetime(2026, 6, 15, 17, tzinfo=timezone.utc), False),
    ],
)
def test_skip_weekday_uses_schedule_timezone_not_utc(
    family, partition_kind, zone, tick, skipped, monkeypatch
):
    # UTC Sundays/Mondays are local Mondays/Tuesdays in Shanghai.
    spec = _spec(partition_kind, timezone=zone)
    jobs = {"skip_fixture_job": _job(partition_kind)}
    schedule = _build(
        family, [spec], jobs, monkeypatch, skip_config=parse_schedule_skip({"days": ["mon"]})
    )[0]
    assert schedule.execution_timezone == zone
    if skipped:
        _assert_skipped(_evaluate(schedule, tick))
    else:
        result = _evaluate(schedule, tick, _repository(jobs, [schedule]))
        _assert_permitted(result)
        assert result.run_requests[0].partition_key == {
            "daily": f"2026-06-{tick.day - 1:02}",
            "hourly": f"2026-06-{tick.day:02}-16:00",
            "monthly": "2026-05-01",
            "unpartitioned": None,
        }[partition_kind]


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize(
    "partition_kind,tick,excluded_day,expected_key",
    [
        ("daily", MONDAY, "sun", "2026-06-14"),
        ("hourly", datetime(2026, 6, 15, 0, 30, tzinfo=timezone.utc), "sun", "2026-06-14-23:00"),
        ("monthly", datetime(2026, 6, 1, 0, 30, tzinfo=timezone.utc), "fri", "2026-05-01"),
    ],
)
def test_exclusions_apply_to_tick_day_not_target_partition_day(
    family, partition_kind, tick, excluded_day, expected_key, monkeypatch
):
    jobs = {"skip_fixture_job": _job(partition_kind)}
    schedule = _build(
        family,
        [_spec(partition_kind)],
        jobs,
        monkeypatch,
        skip_config=parse_schedule_skip({"days": [excluded_day]}),
    )[0]
    result = _evaluate(schedule, tick, _repository(jobs, [schedule]))
    _assert_permitted(result)
    assert result.run_requests[0].partition_key == expected_key


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize("partition_kind", PARTITION_KINDS)
def test_disabled_schedule_stays_stopped_with_skip_policy(family, partition_kind, monkeypatch):
    jobs = {"skip_fixture_job": _job(partition_kind)}
    schedule = _build(
        family,
        [_spec(partition_kind, enabled=False)],
        jobs,
        monkeypatch,
        skip_config=parse_schedule_skip({"days": ["mon"]}),
    )[0]
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    _assert_skipped(_evaluate(schedule, MONDAY))
    _assert_permitted(_evaluate(schedule, TUESDAY, _repository(jobs, [schedule])))
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize(
    "tick,skipped",
    [
        (datetime(2026, 6, 15, 8, 59, tzinfo=timezone.utc), False),
        (datetime(2026, 6, 15, 9, tzinfo=timezone.utc), True),
        (datetime(2026, 6, 15, 9, 59, tzinfo=timezone.utc), True),
        (datetime(2026, 6, 15, 10, tzinfo=timezone.utc), False),
        (datetime(2026, 6, 15, 14, tzinfo=timezone.utc), True),
        (datetime(2026, 6, 15, 14, 29, tzinfo=timezone.utc), True),
        (datetime(2026, 6, 15, 14, 30, tzinfo=timezone.utc), False),
        (datetime(2026, 6, 16, 14, 15, tzinfo=timezone.utc), False),
    ],
)
def test_multiple_ranges_match_independently_with_half_open_boundaries(
    family, tick, skipped, monkeypatch
):
    jobs = {"skip_fixture_job": _job("unpartitioned")}
    config = parse_schedule_skip(
        {
            "time_ranges": [
                {"start": "09:00", "end": "10:00"},
                {"start": "14:00", "end": "14:30", "days": ["mon"]},
            ]
        }
    )
    schedule = _build(
        family, [_spec("unpartitioned")], jobs, monkeypatch, skip_config=config
    )[0]
    result = _evaluate(schedule, tick)
    (_assert_skipped if skipped else _assert_permitted)(result)


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize(
    "tick,skipped",
    [
        (datetime(2026, 6, 19, 21, 59, tzinfo=timezone.utc), False),
        (datetime(2026, 6, 19, 22, tzinfo=timezone.utc), True),
        (datetime(2026, 6, 20, 1, 59, tzinfo=timezone.utc), True),
        (datetime(2026, 6, 20, 2, tzinfo=timezone.utc), False),
        (datetime(2026, 6, 20, 22, tzinfo=timezone.utc), False),
        (datetime(2026, 6, 21, 1, tzinfo=timezone.utc), False),
    ],
)
def test_overnight_range_uses_start_weekday(family, tick, skipped, monkeypatch):
    jobs = {"skip_fixture_job": _job("unpartitioned")}
    schedule = _build(
        family,
        [_spec("unpartitioned")],
        jobs,
        monkeypatch,
        skip_config=parse_schedule_skip(
            {"time_ranges": [{"start": "22:00", "end": "02:00", "days": ["fri"]}]}
        ),
    )[0]
    (_assert_skipped if skipped else _assert_permitted)(_evaluate(schedule, tick))


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize(
    "tick,expected_skips",
    [
        (datetime(2026, 6, 15, 8, 30, tzinfo=timezone.utc), (True, False, False, True)),
        (datetime(2026, 6, 15, 10, 30, tzinfo=timezone.utc), (True, False, False, False)),
        (datetime(2026, 6, 16, 8, 30, tzinfo=timezone.utc), (False, True, False, False)),
        (datetime(2026, 6, 17, 10, 30, tzinfo=timezone.utc), (True, False, False, False)),
    ],
)
def test_distinct_callbacks_are_bound_at_construction_and_overrides_replace_fully(
    family, tick, expected_skips, monkeypatch
):
    names = ("inherited", "replacement", "optout", "named_window")
    calls = []
    original_policy_for = ScheduleSkipConfig.policy_for

    def record_policy_for(self, name):
        calls.append(name)
        return original_policy_for(self, name)

    monkeypatch.setattr(ScheduleSkipConfig, "policy_for", record_policy_for)
    config = parse_schedule_skip(
        {
            "days": ["mon"],
            "time_ranges": [{"start": "10:00", "end": "11:00"}],
            "overrides": {
                "replacement": {"days": ["tue"]},
                "optout": {},
                "named_window": {
                    "time_ranges": [{"start": "08:00", "end": "09:00", "days": ["mon"]}]
                },
            },
        }
    )
    jobs = {"skip_fixture_job": _job("unpartitioned")}
    schedules = _build(
        family,
        [_spec("unpartitioned", name=name) for name in names],
        jobs,
        monkeypatch,
        skip_config=config,
    )
    assert [schedule.name for schedule in schedules] == list(names)
    assert calls == list(names)
    # Evaluate out of order and twice to expose captured skip policies.
    for index in (1, 0, 3, 2, 0):
        result = _evaluate(schedules[index], tick)
        (_assert_skipped if expected_skips[index] else _assert_permitted)(result)
    assert calls == list(names)


@pytest.fixture
def local_config(tmp_path, monkeypatch):
    # Only file lookup is exercised; no dbt parsing, connections, or instance state.
    (tmp_path / "dbt_project.yml").write_text("name: schedule_skip_fixture\n", encoding="utf-8")
    monkeypatch.setenv("DBT_PROJECT_DIR", str(tmp_path))
    monkeypatch.setattr("dbt_dagsterizer.resources.dbt.get_dbt_project_dir", lambda: tmp_path)

    def write_config(config):
        with (tmp_path / "dagsterization.yml").open("w", encoding="utf-8") as stream:
            YAML().dump({"version": 1, "timezone": "Asia/Shanghai", **config}, stream)

    return write_config


@pytest.mark.parametrize("manual_optout", [False, True])
def test_get_dbt_schedules_loads_shared_policy_for_auto_and_manual_specs(
    local_config, monkeypatch, manual_optout
):
    from dbt_dagsterizer.schedules.dbt import auto_config, schedules

    jobs = {"skip_fixture_job": _job("unpartitioned")}
    monkeypatch.setattr(auto_config, "load_manifest", lambda: {"nodes": {}})
    monkeypatch.setattr(auto_config, "iter_models", lambda _manifest: [])
    monkeypatch.setattr(auto_config.destinations, "is_destination_routing_enabled", lambda: False)
    monkeypatch.setattr(schedules.destinations, "get_definition_cache", lambda: None)
    monkeypatch.setattr(schedules, "_dbt_schedules", None)
    monkeypatch.setattr(schedules, "get_dbt_jobs_by_name", lambda: jobs)
    monkeypatch.setattr(
        schedules,
        "DBT_SCHEDULE_SPECS",
        [_spec("unpartitioned", name="manual_schedule", timezone="Europe/London")],
    )
    local_config(
        {
            "jobs": {"skip_fixture_job": {"models": ["orders"], "partitions": "unpartitioned"}},
            "schedules": {
                "auto_schedule": {
                    "type": "cron",
                    "job_name": "skip_fixture_job",
                    "cron_expression": "0 * * * *",
                    "partition_type": "unpartitioned",
                }
            },
            "schedule_skip": {
                "days": ["mon"],
                "overrides": {"manual_schedule": {}} if manual_optout else {},
            },
        }
    )

    generated = {schedule.name: schedule for schedule in schedules.get_dbt_schedules()}
    assert set(generated) == {"auto_schedule", "manual_schedule"}
    assert generated["auto_schedule"].execution_timezone == "Asia/Shanghai"
    assert generated["manual_schedule"].execution_timezone == "Europe/London"
    _assert_skipped(_evaluate(generated["auto_schedule"], MONDAY))
    manual_result = _evaluate(generated["manual_schedule"], MONDAY)
    (_assert_permitted if manual_optout else _assert_skipped)(manual_result)
    for schedule in generated.values():
        _assert_permitted(_evaluate(schedule, TUESDAY))


@pytest.mark.parametrize("partition_kind", PARTITION_KINDS)
def test_replication_auto_config_propagates_global_timezone_and_shared_skip(
    partition_kind, local_config, monkeypatch
):
    from dbt_dagsterizer.schedules.replication import get_replication_schedules
    from dbt_dagsterizer.schedules.replication.auto_config import (
        build_auto_replication_schedule_specs,
    )

    local_config(
        {
            "partitions": {} if partition_kind == "unpartitioned" else {partition_kind: ["orders"]},
            "schedule_skip": {"days": ["mon"]},
            "replication": {
                "enabled": True,
                "schedules": {"enabled": True},
                "entries": [
                    {
                        "model": "orders",
                        "enabled": True,
                        "destination_table": "orders",
                        "destination_schema": "dbo",
                        "write_disposition": "replace",
                    }
                ],
            },
        }
    )
    specs = build_auto_replication_schedule_specs()
    assert len(specs) == 1
    assert specs[0]["timezone"] == "Asia/Shanghai"
    assert specs[0]["partition_type"] == partition_kind
    jobs = {"replicate_orders_job": _job(partition_kind, name="replicate_orders_job")}
    monkeypatch.setattr(
        "dbt_dagsterizer.jobs.replication.get_replication_jobs_by_name", lambda: jobs
    )
    schedules = get_replication_schedules()
    assert len(schedules) == 1
    assert schedules[0].execution_timezone == "Asia/Shanghai"
    _assert_skipped(_evaluate(schedules[0], datetime(2026, 6, 14, 17, tzinfo=timezone.utc)))
    _assert_permitted(_evaluate(schedules[0], TUESDAY, _repository(jobs, schedules)))


@pytest.fixture
def observe_sources(local_config, monkeypatch, tmp_path):
    from dbt_dagsterizer.schedules.sources import schedules

    specs = []
    monkeypatch.delenv("LUBAN_OBSERVE_SOURCES_BATCH_SIZE", raising=False)
    monkeypatch.delenv("LUBAN_OBSERVE_SOURCES_CRON", raising=False)
    monkeypatch.setattr(
        "dbt_dagsterizer.assets.sources.automation.load_filtered_observable_sources", lambda: specs
    )
    monkeypatch.setattr(schedules, "get_dbt_project_dir", lambda: tmp_path)

    def build(count, config):
        specs[:] = [
            {"source": "ods", "table": f"table_{i:02}", "watermark_column": "updated_at"}
            for i in range(count)
        ]
        local_config(config)
        return schedules.get_observe_sources_schedules()

    return build


@pytest.mark.parametrize("count", [1, 6])
def test_observe_sources_single_and_multiple_batches_skip_and_preserve_no_policy_parity(
    count, observe_sources
):
    baseline = observe_sources(count, {})
    schedules = observe_sources(count, {"schedule_skip": {"days": ["mon"]}})
    expected_names = (
        ["observe_sources_schedule"]
        if count == 1
        else ["observe_sources_schedule_1", "observe_sources_schedule_2"]
    )
    expected_jobs = (
        ["observe_sources_job"]
        if count == 1
        else ["observe_sources_job_1", "observe_sources_job_2"]
    )
    assert [schedule.name for schedule in schedules] == expected_names
    assert [schedule.job_name for schedule in schedules] == expected_jobs
    for schedule, old_schedule in zip(schedules, baseline, strict=True):
        assert schedule.execution_timezone == "Asia/Shanghai"
        assert schedule.cron_schedule == "*/5 * * * *"
        assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING
        _assert_skipped(_evaluate(schedule, datetime(2026, 6, 14, 17, tzinfo=timezone.utc)))
        permitted = _evaluate(schedule, TUESDAY)
        _assert_permitted(permitted)
        assert permitted.run_requests == _evaluate(old_schedule, TUESDAY).run_requests


@pytest.mark.parametrize(
    "tick,expected_skips",
    [
        (datetime(2026, 6, 15, 0, 30, tzinfo=timezone.utc), (True, False, False)),
        (datetime(2026, 6, 16, 0, 30, tzinfo=timezone.utc), (False, True, False)),
        (datetime(2026, 6, 17, 2, 30, tzinfo=timezone.utc), (True, False, False)),
        (datetime(2026, 6, 17, 7, 30, tzinfo=timezone.utc), (True, False, False)),
    ],
)
def test_observe_batch_callbacks_keep_distinct_replacement_and_optout_rules(
    tick, expected_skips, observe_sources
):
    schedules = observe_sources(
        11,
        {
            "schedule_skip": {
                "days": ["mon"],
                "time_ranges": [
                    {"start": "10:00", "end": "11:00"},
                    {"start": "15:00", "end": "16:00"},
                ],
                "overrides": {
                    "observe_sources_schedule_2": {"days": ["tue"]},
                    "observe_sources_schedule_3": {},
                },
            }
        },
    )
    assert [schedule.name for schedule in schedules] == [
        f"observe_sources_schedule_{i}" for i in range(1, 4)
    ]
    for index in (1, 0, 2, 0):
        result = _evaluate(schedules[index], tick)
        (_assert_skipped if expected_skips[index] else _assert_permitted)(result)


@pytest.mark.parametrize(
    "raw",
    [
        {"days": ["funday"]},
        {"time_ranges": [{"start": "25:00", "end": "02:00"}]},
        {"overrides": {"observe_sources_schedule": {"days": "mon"}}},
    ],
)
def test_observe_sources_does_not_swallow_malformed_skip_in_timezone_fallback(
    raw, observe_sources
):
    with pytest.raises(ValueError, match="schedule_skip"):
        observe_sources(1, {"timezone": "UTC", "schedule_skip": raw})
