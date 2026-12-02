"""Cron / interval helpers, schedule linting and Beat configuration."""
from __future__ import annotations

from datetime import datetime, timedelta
from importlib.util import find_spec
from typing import Any
from zoneinfo import ZoneInfo

from celery.schedules import crontab, schedule

from celery_sdk.config import CelerySDKConfig
from celery_sdk.priority import broker_priority
from celery_sdk.registry import PeriodicSpec

#: More runs per day than this (i.e. more often than every 5 minutes) needs ``high_frequency=True``.
HIGH_FREQUENCY_RUNS_PER_DAY = 288


def parse_cron(expression: str, timezone: str = "UTC") -> crontab:
    """Parse a 5-field cron expression (``min hour dom month dow``) in ``timezone``."""
    fields = expression.split()
    if len(fields) != 5:
        raise ValueError(f"cron expression must have 5 fields, got {expression!r}")
    tz = ZoneInfo(timezone)
    try:
        return crontab(
            minute=fields[0],
            hour=fields[1],
            day_of_month=fields[2],
            month_of_year=fields[3],
            day_of_week=fields[4],
            nowfun=lambda: datetime.now(tz),
        )
    except Exception as exc:  # noqa: BLE001 - celery raises several types
        raise ValueError(f"invalid cron expression {expression!r}: {exc}") from exc


def runs_per_day(spec: PeriodicSpec, timezone: str = "UTC") -> float:
    if spec.every_seconds is not None:
        return 86_400 / spec.every_seconds
    cron = parse_cron(spec.cron or "", timezone)
    return float(len(cron.minute) * len(cron.hour))


def build_schedule(spec: PeriodicSpec, timezone: str = "UTC") -> Any:
    if spec.every_seconds is not None:
        return schedule(timedelta(seconds=spec.every_seconds))
    return parse_cron(spec.cron or "", timezone)


def beat_entry(spec: PeriodicSpec, transport: str, timezone: str = "UTC") -> dict[str, Any]:
    options: dict[str, Any] = {"queue": spec.queue}
    priority = broker_priority(spec.priority, transport)
    if priority is not None:
        options["priority"] = priority
    return {
        "task": spec.task,
        "schedule": build_schedule(spec, timezone),
        "args": tuple(spec.args),
        "kwargs": dict(spec.kwargs),
        "options": options,
    }


def redbeat_available() -> bool:
    return find_spec("redbeat") is not None


def resolve_scheduler(config: CelerySDKConfig) -> str:
    """``redbeat`` or ``default``, resolving ``auto`` by availability and Redis."""
    if config.scheduler == "default":
        return "default"
    usable = redbeat_available() and config.resolved_state_redis_url is not None
    if config.scheduler == "redbeat":
        if not usable:
            raise RuntimeError(
                "scheduler=redbeat needs the 'scheduler' extra (celery-redbeat) and a Redis URL"
            )
        return "redbeat"
    return "redbeat" if usable else "default"


def beat_conf(config: CelerySDKConfig, key_namespace: str) -> dict[str, Any]:
    """Celery settings that make Beat leader-elected (RedBeat) when available."""
    conf: dict[str, Any] = {"beat_max_loop_interval": config.beat_max_loop_interval_seconds}
    if resolve_scheduler(config) == "redbeat":
        redis_url = config.resolved_state_redis_url
        conf.update(
            beat_scheduler="redbeat.RedBeatScheduler",
            redbeat_redis_url=redis_url,
            redbeat_key_prefix=f"{config.key_prefix}redbeat:{key_namespace}:",
            redbeat_lock_timeout=config.redbeat_lock_timeout_seconds,
        )
    return conf
