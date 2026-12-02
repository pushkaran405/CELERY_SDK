"""One platform-wide scheduler that needs no project code.

Each project exports a manifest (tasks + periodic schedules). This tiny Celery app loads
all manifests and runs a single leader-elected Beat that publishes by name. Running it
instead of one Beat per project removes N always-on processes that each import the
project's heavy dependencies just to send a message on a timer.
"""
from __future__ import annotations

from typing import Any, Iterable

from celery import Celery

from celery_sdk._conf import build_conf
from celery_sdk.config import CelerySDKConfig
from celery_sdk.manifest import Manifest
from celery_sdk.registry import PeriodicSpec
from celery_sdk.scheduling import beat_conf, beat_entry


def create_scheduler_app(config: CelerySDKConfig, manifests: Iterable[Manifest]) -> Celery:
    manifests = list(manifests)
    if not manifests:
        raise ValueError("the platform scheduler needs at least one manifest")
    projects = [m.project for m in manifests]
    if len(set(projects)) != len(projects):
        raise ValueError("duplicate project in manifests")

    app = Celery("celery_sdk.scheduler")
    app.conf.update(build_conf(config, worker=False))
    app.conf.broker_url = config.broker_url
    app.conf.update(beat_conf(config, "platform"))

    schedule: dict[str, Any] = {}
    for manifest in manifests:
        for name, entry in manifest.periodic.items():
            if name in schedule:
                raise ValueError(f"duplicate periodic schedule name: {name!r}")
            spec = PeriodicSpec(
                name=name,
                task=entry.task,
                queue=entry.queue,
                priority=entry.priority,
                cron=entry.cron,
                every_seconds=entry.every_seconds,
                args=entry.args,
                kwargs=entry.kwargs,
                high_frequency=entry.high_frequency,
            )
            schedule[name] = beat_entry(spec, config.transport, manifest.timezone)
    app.conf.beat_schedule = schedule
    return app
