"""Pure schedule-skip parsing, local-time policies, and execution callbacks."""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, time, timedelta, timezone
from types import MappingProxyType, SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from dbt_dagsterizer.schedule_skip import (
    ScheduleSkipConfig,
    SkipPolicy,
    build_should_execute,
    parse_schedule_skip,
)


def _policy(raw: object, schedule_name: str = "daily_refresh") -> SkipPolicy:
    return parse_schedule_skip(raw).policy_for(schedule_name)


def _context(iso_time: str) -> SimpleNamespace:
    return SimpleNamespace(scheduled_execution_time=datetime.fromisoformat(iso_time))


def _with_days(days: object, scope: str) -> dict:
    if scope == "window":
        return {"time_ranges": [{"start": "09:00", "end": "10:00", "days": days}]}
    if scope == "override":
        return {"overrides": {"daily_refresh": {"days": days}}}
    return {"days": days}


@pytest.mark.parametrize(
    "raw",
    [{}, {"days": []}, {"time_ranges": []}, {"days": [], "time_ranges": [], "overrides": {}}],
)
def test_empty_policy_never_matches_and_has_no_callback(raw):
    config = parse_schedule_skip(raw)
    assert isinstance(config, ScheduleSkipConfig)
    policy = config.policy_for("unlisted")
    assert isinstance(policy, SkipPolicy)
    for weekday in range(7):
        assert policy.matches(datetime(2025, 1, 6, 12) + timedelta(days=weekday)) is False
    assert build_should_execute(policy, "UTC") is None


def test_parser_accepts_mapping_objects_not_only_dicts():
    raw = MappingProxyType(
        {
            "days": ["MON"],
            "overrides": MappingProxyType({"off": MappingProxyType({})}),
        }
    )
    config = parse_schedule_skip(raw)
    assert config.policy_for("other").matches(datetime(2025, 1, 6, 12)) is True
    assert build_should_execute(config.policy_for("off"), "UTC") is None


@pytest.mark.parametrize(
    "token, weekday",
    [("MON", 0), ("tUe", 1), ("Wed", 2), ("THU", 3), ("fRi", 4), ("Sat", 5), ("SUN", 6)],
)
def test_weekdays_are_case_insensitive_and_cover_the_whole_local_day(token, weekday):
    policy = _policy({"days": [token]})
    for candidate_day in range(7):
        for hour, minute, second in [(0, 0, 0), (12, 30, 0), (23, 59, 59)]:
            local_time = datetime(2025, 1, 6, hour, minute, second) + timedelta(days=candidate_day)
            assert policy.matches(local_time) is (candidate_day == weekday)


@pytest.mark.parametrize(
    "iso_time, expected",
    [
        ("2025-01-06T00:00:00", True),
        ("2025-01-06T23:59:59", True),
        ("2025-01-07T10:30:00", False),
        ("2025-01-07T17:30:00", True),
        ("2025-01-08T10:30:00", True),
        ("2025-01-08T12:00:00", False),
        ("2025-01-09T10:30:00", False),
    ],
)
def test_whole_days_and_scoped_or_unscoped_windows_are_combined_by_or(iso_time, expected):
    policy = _policy(
        {
            "days": ["mon"],
            "time_ranges": [
                {"start": "10:00", "end": "12:00", "days": ["wED"]},
                {"start": "17:00", "end": "18:00"},
            ],
        }
    )
    assert policy.matches(datetime.fromisoformat(iso_time)) is expected


@pytest.mark.parametrize(
    "clock, expected",
    [
        ("08:59:59.999999", False),
        ("09:00:00", True),
        ("09:00:00.000001", True),
        ("09:59:59.999999", True),
        ("10:00:00", False),
        ("10:00:00.000001", False),
    ],
)
def test_same_day_window_has_inclusive_start_and_exclusive_end(clock, expected):
    policy = _policy({"time_ranges": [{"start": "09:00", "end": "10:00"}]})
    assert policy.matches(datetime.fromisoformat(f"2025-01-07T{clock}")) is expected


@pytest.mark.parametrize(
    "clock, expected",
    [
        ("08:59:59", False),
        ("09:00:00", True),
        ("09:59:59", True),
        ("10:00:00", False),
        ("12:59:59", False),
        ("13:00:00", True),
        ("13:59:59", True),
        ("14:00:00", True),
        ("14:30:00", True),
        ("15:00:00", True),
        ("15:59:59", True),
        ("16:00:00", False),
        ("17:59:59", False),
        ("18:00:00", True),
        ("18:59:59", True),
        ("19:00:00", False),
        ("23:59:59", False),
    ],
)
def test_disjoint_and_overlapping_windows_preserve_gaps(clock, expected):
    policy = _policy(
        {
            "time_ranges": [
                {"start": "09:00", "end": "10:00"},
                {"start": "13:00", "end": "15:00"},
                {"start": "14:00", "end": "16:00"},
                {"start": "18:00", "end": "19:00"},
            ]
        }
    )
    assert policy.matches(datetime.fromisoformat(f"2025-01-07T{clock}")) is expected


@pytest.mark.parametrize(
    "iso_time, expected",
    [
        ("2025-01-03T01:00:00", False),
        ("2025-01-03T21:59:59.999999", False),
        ("2025-01-03T22:00:00", True),
        ("2025-01-03T23:59:59", True),
        ("2025-01-04T00:00:00", True),
        ("2025-01-04T01:59:59.999999", True),
        ("2025-01-04T02:00:00", False),
        ("2025-01-04T22:30:00", False),
        ("2025-01-05T01:00:00", False),
        ("2025-01-05T22:00:00", True),
        ("2025-01-06T00:00:00", True),
        ("2025-01-06T01:59:59.999999", True),
        ("2025-01-06T02:00:00", False),
        ("2025-01-06T22:30:00", False),
    ],
)
def test_overnight_days_refer_to_start_day_including_sunday_rollover(iso_time, expected):
    policy = _policy(
        {"time_ranges": [{"start": "22:00", "end": "02:00", "days": ["fRI", "SUN"]}]}
    )
    assert policy.matches(datetime.fromisoformat(iso_time)) is expected


@pytest.mark.parametrize(
    "clock, expected",
    [("00:00:00", True), ("01:59:59", True), ("02:00:00", False),
     ("21:59:59", False), ("22:00:00", True), ("23:59:59", True)],
)
def test_unscoped_overnight_window_applies_every_day(clock, expected):
    policy = _policy({"time_ranges": [{"start": "22:00", "end": "02:00"}]})
    for day in ["2025-01-05", "2025-01-06"]:
        assert policy.matches(datetime.fromisoformat(f"{day}T{clock}")) is expected


def test_midnight_is_valid_as_either_endpoint_but_end_is_exclusive():
    ending_at_midnight = _policy(
        {"time_ranges": [{"start": "22:00", "end": "00:00", "days": ["sun"]}]}
    )
    assert ending_at_midnight.matches(datetime(2025, 1, 5, 22)) is True
    assert ending_at_midnight.matches(datetime(2025, 1, 5, 23, 59, 59)) is True
    assert ending_at_midnight.matches(datetime(2025, 1, 6, 0)) is False
    starting_at_midnight = _policy(
        {"time_ranges": [{"start": "00:00", "end": "02:00", "days": ["mon"]}]}
    )
    assert starting_at_midnight.matches(datetime(2025, 1, 6, 0)) is True
    assert starting_at_midnight.matches(datetime(2025, 1, 6, 2)) is False
    assert starting_at_midnight.matches(datetime(2025, 1, 7, 1)) is False


def test_named_overrides_fully_replace_defaults_and_empty_override_opts_out():
    config = parse_schedule_skip(
        {
            "days": ["mon"],
            "time_ranges": [{"start": "09:00", "end": "10:00"}],
            "overrides": {
                "days_only": {"days": ["tue"]},
                "windows_only": {"time_ranges": [{"start": "13:00", "end": "14:00"}]},
                "off": {},
            },
        }
    )
    inherited = config.policy_for("unlisted")
    assert inherited.matches(datetime(2025, 1, 6, 0)) is True
    assert inherited.matches(datetime(2025, 1, 7, 9, 30)) is True
    assert inherited.matches(datetime(2025, 1, 7, 13, 30)) is False
    days_only = config.policy_for("days_only")
    assert days_only.matches(datetime(2025, 1, 6, 9, 30)) is False
    assert days_only.matches(datetime(2025, 1, 7, 0)) is True
    assert days_only.matches(datetime(2025, 1, 7, 23, 59, 59)) is True
    assert days_only.matches(datetime(2025, 1, 8, 9, 30)) is False
    windows_only = config.policy_for("windows_only")
    assert windows_only.matches(datetime(2025, 1, 6, 0)) is False
    assert windows_only.matches(datetime(2025, 1, 7, 9, 30)) is False
    assert windows_only.matches(datetime(2025, 1, 6, 13, 30)) is True
    assert windows_only.matches(datetime(2025, 1, 7, 13, 30)) is True
    assert config.policy_for("off").matches(datetime(2025, 1, 6, 9, 30)) is False
    assert build_should_execute(config.policy_for("off"), "UTC") is None


def test_empty_defaults_do_not_inherit_a_named_schedule_policy():
    config = parse_schedule_skip({"overrides": {"special": {"days": ["mon"]}}})
    assert config.policy_for("special").matches(datetime(2025, 1, 6, 12)) is True
    assert config.policy_for("unlisted").matches(datetime(2025, 1, 6, 12)) is False
    assert build_should_execute(config.policy_for("unlisted"), "UTC") is None


def test_configuration_is_immutable():
    config = parse_schedule_skip({"days": ["mon"]})
    with pytest.raises((AttributeError, TypeError)):
        config.policy_for = lambda name: None
    assert config.policy_for("daily_refresh").matches(datetime(2025, 1, 6, 12)) is True


def test_parser_does_not_mutate_input_or_retain_mutable_nested_input():
    raw = {
        "days": ["Mon"],
        "time_ranges": [{"start": "09:00", "end": "10:00", "days": ["Wed"]}],
        "overrides": {
            "special": {
                "days": ["Fri"],
                "time_ranges": [{"start": "17:00", "end": "18:00", "days": ["Sat"]}],
            },
            "off": {},
        },
    }
    before = deepcopy(raw)
    config = parse_schedule_skip(raw)
    original_policies = {name: config.policy_for(name) for name in ["unlisted", "special", "off"]}
    assert raw == before

    raw["days"][:] = ["tue"]
    raw["time_ranges"][0]["days"][:] = ["thu"]
    raw["time_ranges"][0]["end"] = "23:00"
    raw["overrides"]["special"]["days"][:] = ["sun"]
    raw["overrides"]["special"]["time_ranges"][0]["days"][:] = ["mon"]
    raw["overrides"]["special"]["time_ranges"][0]["end"] = "23:00"
    raw["overrides"]["special"] = {}
    raw["overrides"]["unlisted"] = {"days": ["tue"]}
    raw["overrides"]["off"]["days"] = ["mon"]

    for policy in [original_policies["unlisted"], config.policy_for("unlisted")]:
        assert policy.matches(datetime(2025, 1, 6, 12)) is True
        assert policy.matches(datetime(2025, 1, 7, 12)) is False
        assert policy.matches(datetime(2025, 1, 8, 9, 30)) is True
        assert policy.matches(datetime(2025, 1, 8, 10)) is False
        assert policy.matches(datetime(2025, 1, 9, 9, 30)) is False
    for policy in [original_policies["special"], config.policy_for("special")]:
        assert policy.matches(datetime(2025, 1, 10, 12)) is True
        assert policy.matches(datetime(2025, 1, 12, 12)) is False
        assert policy.matches(datetime(2025, 1, 11, 17, 30)) is True
        assert policy.matches(datetime(2025, 1, 11, 18, 30)) is False
        assert policy.matches(datetime(2025, 1, 6, 17, 30)) is False
    for policy in [original_policies["off"], config.policy_for("off")]:
        assert policy.matches(datetime(2025, 1, 6, 12)) is False
        assert build_should_execute(policy, "UTC") is None


@pytest.mark.parametrize("raw", [None, [], "", "days: [mon]", 0, 1.5, True, ()])
def test_raw_must_be_a_mapping_and_explicit_null_is_not_omission(raw):
    with pytest.raises(ValueError):
        parse_schedule_skip(raw)


@pytest.mark.parametrize(
    "raw",
    [
        {"enabled": True},
        {"day": ["mon"]},
        {1: []},
        {"time_ranges": None},
        {"time_ranges": "09:00-10:00"},
        {"time_ranges": {}},
        {"time_ranges": 1},
        {"time_ranges": True},
        {"time_ranges": ({"start": "09:00", "end": "10:00"},)},
        {"time_ranges": [None]},
        {"time_ranges": [1]},
        {"time_ranges": [True]},
        {"time_ranges": ["09:00-10:00"]},
        {"time_ranges": [[]]},
        {"time_ranges": [{}]},
        {"time_ranges": [{"start": "09:00"}]},
        {"time_ranges": [{"end": "10:00"}]},
        {"time_ranges": [{"start": "09:00", "end": "10:00", "timezone": "UTC"}]},
        {"time_ranges": [{"start": "09:00", "end": "10:00", 1: "mon"}]},
        {"overrides": None},
        {"overrides": []},
        {"overrides": "daily_refresh"},
        {"overrides": 1},
        {"overrides": True},
        {"overrides": {1: {}}},
        {"overrides": {"daily_refresh": None}},
        {"overrides": {"daily_refresh": []}},
        {"overrides": {"daily_refresh": "mon"}},
        {"overrides": {"daily_refresh": True}},
        {"overrides": {"daily_refresh": 1}},
        {"overrides": {"daily_refresh": {"enabled": True}}},
        {"overrides": {"daily_refresh": {"overrides": {}}}},
        {"overrides": {"daily_refresh": {1: []}}},
    ],
)
def test_unknown_fields_and_malformed_shapes_are_rejected(raw):
    with pytest.raises(ValueError):
        parse_schedule_skip(raw)


@pytest.mark.parametrize("scope", ["global", "window", "override"])
@pytest.mark.parametrize("days", [None, "mon", 1, True, {"mon": True}, ("mon",), {"mon"}])
def test_days_must_be_lists_in_every_policy_scope(days, scope):
    with pytest.raises(ValueError):
        parse_schedule_skip(_with_days(days, scope))


@pytest.mark.parametrize("scope", ["global", "window", "override"])
@pytest.mark.parametrize("day", ["monday", "mo", "thur", "unknown", "", None, 1, True, [], {}])
def test_invalid_weekday_names_and_element_types_are_rejected(day, scope):
    with pytest.raises(ValueError):
        parse_schedule_skip(_with_days([day], scope))


@pytest.mark.parametrize("endpoint", ["start", "end"])
@pytest.mark.parametrize(
    "value",
    [
        "9:00", "09:0", "24:00", "23:60", "-1:00", "12:34:00", "12:34Z",
        "12:34+00:00", " 09:00", "09:00 ", "09:00\n", "", None, 900, 9.0, True,
        time(9, 0), [], {},
    ],
)
def test_times_require_strict_hh_mm_strings(endpoint, value):
    window = {"start": "09:00", "end": "10:00", endpoint: value}
    with pytest.raises(ValueError):
        parse_schedule_skip({"time_ranges": [window]})


@pytest.mark.parametrize("clock", ["00:00", "09:00", "23:59"])
@pytest.mark.parametrize("override", [False, True])
def test_equal_window_endpoints_are_rejected_in_defaults_and_overrides(clock, override):
    policy = {"time_ranges": [{"start": clock, "end": clock}]}
    raw = {"overrides": {"daily_refresh": policy}} if override else policy
    with pytest.raises(ValueError):
        parse_schedule_skip(raw)


@pytest.mark.parametrize(
    "execution_timezone, days, scheduled_time, expected",
    [
        ("Asia/Tokyo", ["mon"], "2025-01-05T14:59:59+00:00", True),
        ("Asia/Tokyo", ["mon"], "2025-01-05T15:00:00+00:00", False),
        ("Asia/Tokyo", ["mon"], "2025-01-06T15:00:00+00:00", True),
        ("America/Los_Angeles", ["sun"], "2025-01-05T07:59:59+00:00", True),
        ("America/Los_Angeles", ["sun"], "2025-01-05T08:00:00+00:00", False),
        ("America/Los_Angeles", ["sun"], "2025-01-06T07:59:59+00:00", False),
        ("America/Los_Angeles", ["sun"], "2025-01-06T08:00:00+00:00", True),
    ],
)
def test_callback_uses_execution_timezone_local_weekday_at_midnight(
    execution_timezone, days, scheduled_time, expected
):
    callback = build_should_execute(_policy({"days": days}), execution_timezone)
    assert callable(callback)
    assert callback(_context(scheduled_time)) is expected


@pytest.mark.parametrize(
    "scheduled_time, expected",
    [
        ("2025-01-05T14:29:59+00:00", True),
        ("2025-01-05T14:30:00+00:00", False),
        ("2025-01-05T15:00:00+00:00", False),
        ("2025-01-05T15:29:59+00:00", False),
        ("2025-01-05T15:30:00+00:00", True),
        ("2025-01-06T14:45:00+00:00", True),
    ],
)
def test_callback_uses_local_start_day_for_overnight_window(scheduled_time, expected):
    policy = _policy(
        {"time_ranges": [{"start": "23:30", "end": "00:30", "days": ["sun"]}]}
    )
    callback = build_should_execute(policy, "Asia/Tokyo")
    assert callable(callback)
    assert callback(_context(scheduled_time)) is expected


def test_callback_passes_astimezone_result_to_policy_without_mutating_context(monkeypatch):
    policy = _policy({"days": ["sun"]})
    seen = []

    def matches(self, local_time):
        assert self is policy
        seen.append(local_time)
        return True

    monkeypatch.setattr(SkipPolicy, "matches", matches)
    callback = build_should_execute(policy, "Europe/Berlin")
    assert callable(callback)
    context = _context("2025-01-06T00:30:00+09:00")
    original_time = context.scheduled_execution_time
    assert callback(context) is False
    assert len(seen) == 1
    assert seen[0] == original_time.astimezone(ZoneInfo("Europe/Berlin"))
    assert seen[0].tzinfo == ZoneInfo("Europe/Berlin")
    assert seen[0].replace(tzinfo=None) == datetime(2025, 1, 5, 16, 30)
    assert context.scheduled_execution_time is original_time


@pytest.mark.parametrize(
    "scheduled_time, expected",
    [
        ("2025-11-02T05:14:59+00:00", True),
        ("2025-11-02T05:15:00+00:00", False),
        ("2025-11-02T05:30:00+00:00", False),
        ("2025-11-02T05:45:00+00:00", True),
        ("2025-11-02T06:14:59+00:00", True),
        ("2025-11-02T06:15:00+00:00", False),
        ("2025-11-02T06:30:00+00:00", False),
        ("2025-11-02T06:45:00+00:00", True),
    ],
)
def test_dst_fall_back_matches_both_folds_with_the_same_local_boundaries(scheduled_time, expected):
    policy = _policy(
        {"time_ranges": [{"start": "01:15", "end": "01:45", "days": ["sun"]}]}
    )
    context = _context(scheduled_time)
    local_time = context.scheduled_execution_time.astimezone(ZoneInfo("America/New_York"))
    assert local_time.fold == (context.scheduled_execution_time.hour == 6)
    assert policy.matches(local_time) is (not expected)
    callback = build_should_execute(policy, "America/New_York")
    assert callable(callback)
    assert callback(context) is expected


@pytest.mark.parametrize(
    "start, end, scheduled_time, expected",
    [
        ("01:30", "03:00", "2025-03-09T06:29:59+00:00", True),
        ("01:30", "03:00", "2025-03-09T06:30:00+00:00", False),
        ("01:30", "03:00", "2025-03-09T06:59:59+00:00", False),
        ("01:30", "03:00", "2025-03-09T07:00:00+00:00", True),
        ("02:00", "03:00", "2025-03-09T06:59:59+00:00", True),
        ("02:00", "03:00", "2025-03-09T07:00:00+00:00", True),
        ("02:00", "03:30", "2025-03-09T06:59:59+00:00", True),
        ("02:00", "03:30", "2025-03-09T07:00:00+00:00", False),
        ("02:00", "03:30", "2025-03-09T07:29:59+00:00", False),
        ("02:00", "03:30", "2025-03-09T07:30:00+00:00", True),
    ],
)
def test_dst_spring_forward_uses_real_local_times_and_exclusive_end(
    start, end, scheduled_time, expected
):
    policy = _policy({"time_ranges": [{"start": start, "end": end, "days": ["sun"]}]})
    callback = build_should_execute(policy, "America/New_York")
    assert callable(callback)
    assert callback(_context(scheduled_time)) is expected


def test_callbacks_capture_independent_schedule_policies_and_have_no_tick_state():
    config = parse_schedule_skip(
        {
            "days": ["fri"],
            "overrides": {"alpha": {"days": ["mon"]}, "beta": {"days": ["tue"]}, "off": {}},
        }
    )
    alpha = build_should_execute(config.policy_for("alpha"), "UTC")
    beta = build_should_execute(config.policy_for("beta"), "UTC")
    inherited = build_should_execute(config.policy_for("unlisted"), "UTC")
    assert callable(alpha) and callable(beta) and callable(inherited)
    assert build_should_execute(config.policy_for("off"), "UTC") is None
    for scheduled_time, expected in [
        ("2025-01-06T12:00:00+00:00", (False, True, True)),
        ("2025-01-07T12:00:00+00:00", (True, False, True)),
        ("2025-01-10T12:00:00+00:00", (True, True, False)),
        ("2025-01-06T12:00:00+00:00", (False, True, True)),
    ]:
        context = _context(scheduled_time)
        assert (alpha(context), beta(context), inherited(context)) == expected


def test_callbacks_capture_independent_execution_timezones():
    policy = _policy({"days": ["mon"]})
    utc_callback = build_should_execute(policy, "UTC")
    tokyo_callback = build_should_execute(policy, "Asia/Tokyo")
    assert callable(utc_callback) and callable(tokyo_callback)
    context = SimpleNamespace(scheduled_execution_time=datetime(2025, 1, 5, 15, tzinfo=timezone.utc))
    for _ in range(3):
        assert utc_callback(context) is True
        assert tokyo_callback(context) is False


@pytest.mark.parametrize(
    "context", [SimpleNamespace(scheduled_execution_time=None), SimpleNamespace()],
    ids=["null-scheduled-time", "missing-scheduled-time"],
)
def test_callback_does_not_fall_back_to_wall_clock_when_scheduled_time_is_missing(context):
    callback = build_should_execute(_policy({"days": ["mon"]}), "UTC")
    assert callable(callback)
    with pytest.raises((ValueError, AttributeError, TypeError)):
        callback(context)
