from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

_WEEKDAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
_CLOCK_PATTERN = re.compile(r"(?:[01]\d|2[0-3]):[0-5]\d")


@dataclass(frozen=True)
class SkipTimeRange:
    start: int
    end: int
    days: frozenset[int] | None = None

    def matches(self, weekday: int, minute: int) -> bool:
        if self.start < self.end:
            return self.start <= minute < self.end and (
                self.days is None or weekday in self.days
            )
        if minute >= self.start:
            return self.days is None or weekday in self.days
        if minute < self.end:
            return self.days is None or (weekday - 1) % 7 in self.days
        return False


@dataclass(frozen=True)
class SkipPolicy:
    days: frozenset[int] = frozenset()
    time_ranges: tuple[SkipTimeRange, ...] = ()

    def matches(self, local_time: datetime) -> bool:
        weekday = local_time.weekday()
        minute = local_time.hour * 60 + local_time.minute
        return weekday in self.days or any(
            window.matches(weekday, minute) for window in self.time_ranges
        )


@dataclass(frozen=True)
class ScheduleSkipConfig:
    default: SkipPolicy = SkipPolicy()
    overrides: tuple[tuple[str, SkipPolicy], ...] = ()

    def policy_for(self, schedule_name: str) -> SkipPolicy:
        for name, policy in self.overrides:
            if name == schedule_name:
                return policy
        return self.default


def _check_mapping(raw: object, *, path: str, keys: set[str]) -> Mapping:
    if not isinstance(raw, Mapping):
        raise ValueError(f"{path} must be a mapping")
    unknown = [key for key in raw if key not in keys]
    if unknown:
        raise ValueError(f"{path} has unknown fields: {unknown!r}")
    return raw


def _parse_days(raw: object, *, path: str) -> frozenset[int]:
    if not isinstance(raw, list):
        raise ValueError(f"{path} must be a list of weekdays (mon..sun)")
    days = set()
    for value in raw:
        if not isinstance(value, str) or value.strip().lower() not in _WEEKDAYS:
            raise ValueError(f"{path} contains invalid weekday {value!r}; expected mon..sun")
        days.add(_WEEKDAYS.index(value.strip().lower()))
    return frozenset(days)


def _parse_clock(raw: object, *, path: str) -> int:
    if not isinstance(raw, str) or _CLOCK_PATTERN.fullmatch(raw) is None:
        raise ValueError(f"{path} must be a quoted HH:MM time (00:00..23:59)")
    hour, minute = raw.split(":")
    return int(hour) * 60 + int(minute)


def _parse_policy(raw: object, *, path: str) -> SkipPolicy:
    policy = _check_mapping(raw, path=path, keys={"days", "time_ranges"})
    days = _parse_days(policy.get("days", []), path=f"{path}.days")
    ranges = policy.get("time_ranges", [])
    if not isinstance(ranges, list):
        raise ValueError(f"{path}.time_ranges must be a list")
    windows = []
    for i, value in enumerate(ranges):
        range_path = f"{path}.time_ranges[{i}]"
        window = _check_mapping(value, path=range_path, keys={"start", "end", "days"})
        start = _parse_clock(window.get("start"), path=f"{range_path}.start")
        end = _parse_clock(window.get("end"), path=f"{range_path}.end")
        if start == end:
            raise ValueError(f"{range_path}.start and end must differ")
        window_days = (
            _parse_days(window["days"], path=f"{range_path}.days")
            if "days" in window else None
        )
        windows.append(SkipTimeRange(start=start, end=end, days=window_days))
    return SkipPolicy(days=days, time_ranges=tuple(windows))


def parse_schedule_skip(raw: object) -> ScheduleSkipConfig:
    config = _check_mapping(raw, path="schedule_skip", keys={"days", "time_ranges", "overrides"})
    default = _parse_policy(
        {key: value for key, value in config.items() if key != "overrides"},
        path="schedule_skip",
    )
    overrides = config.get("overrides", {})
    if not isinstance(overrides, Mapping):
        raise ValueError("schedule_skip.overrides must be a mapping")
    policies = []
    for name, value in overrides.items():
        if not isinstance(name, str) or not name.strip():
            raise ValueError("schedule_skip.overrides names must be non-empty strings")
        policies.append((name, _parse_policy(value, path=f"schedule_skip.overrides.{name}")))
    return ScheduleSkipConfig(default=default, overrides=tuple(policies))


def skip_policy_to_dict(policy: SkipPolicy) -> dict[str, Any]:
    result: dict[str, Any] = {}
    if policy.days:
        result["days"] = [_WEEKDAYS[day] for day in sorted(policy.days)]
    if policy.time_ranges:
        ranges = []
        for window in policy.time_ranges:
            entry: dict[str, Any] = {
                "start": f"{window.start // 60:02d}:{window.start % 60:02d}",
                "end": f"{window.end // 60:02d}:{window.end % 60:02d}",
            }
            if window.days is not None:
                entry["days"] = [_WEEKDAYS[day] for day in sorted(window.days)]
            ranges.append(entry)
        result["time_ranges"] = ranges
    return result


def build_should_execute(
    policy: SkipPolicy, execution_timezone: str
) -> Callable[[Any], bool] | None:
    if not policy.days and not policy.time_ranges:
        return None
    zone = ZoneInfo(execution_timezone)

    def should_execute(context) -> bool:
        return not policy.matches(context.scheduled_execution_time.astimezone(zone))

    return should_execute
