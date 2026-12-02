"""Export / load a project's routing manifest.

A manifest lets a publisher (another service, the gateway, the platform scheduler)
send tasks without importing the project's task code or heavy dependencies.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from celery_sdk.priority import Priority, parse_priority

if TYPE_CHECKING:
    from celery_sdk.sdk import SDK

MANIFEST_VERSION = 1


@dataclass(frozen=True)
class ManifestTask:
    name: str
    queue: str
    priority: Priority = Priority.NORMAL
    time_limit: int | None = None


@dataclass(frozen=True)
class ManifestPeriodic:
    name: str
    task: str
    queue: str
    priority: Priority = Priority.NORMAL
    cron: str | None = None
    every_seconds: float | None = None
    args: tuple = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    high_frequency: bool = False


@dataclass(frozen=True)
class Manifest:
    project: str
    timezone: str = "UTC"
    tasks: dict[str, ManifestTask] = field(default_factory=dict)
    periodic: dict[str, ManifestPeriodic] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Manifest":
        if data.get("version") != MANIFEST_VERSION:
            raise ValueError(f"unsupported manifest version: {data.get('version')!r}")
        project = data.get("project")
        if not isinstance(project, str) or not project:
            raise ValueError("manifest needs a 'project'")
        tasks = {
            name: ManifestTask(
                name=name,
                queue=_require(t, "queue", name),
                priority=parse_priority(t.get("priority", "NORMAL")),
                time_limit=t.get("time_limit"),
            )
            for name, t in (data.get("tasks") or {}).items()
        }
        periodic = {
            name: ManifestPeriodic(
                name=name,
                task=_require(p, "task", name),
                queue=_require(p, "queue", name),
                priority=parse_priority(p.get("priority", "NORMAL")),
                cron=p.get("cron"),
                every_seconds=p.get("every_seconds"),
                args=tuple(p.get("args") or ()),
                kwargs=dict(p.get("kwargs") or {}),
                high_frequency=bool(p.get("high_frequency", False)),
            )
            for name, p in (data.get("periodic") or {}).items()
        }
        return cls(project=project, timezone=data.get("timezone", "UTC"), tasks=tasks, periodic=periodic)

    @classmethod
    def load(cls, path: str | Path) -> "Manifest":
        return cls.from_dict(json.loads(Path(path).read_text(encoding="utf-8")))


def _require(obj: dict[str, Any], key: str, owner: str) -> Any:
    value = obj.get(key)
    if not value:
        raise ValueError(f"manifest entry {owner!r} is missing {key!r}")
    return value


def export_manifest(sdk: "SDK") -> dict[str, Any]:
    reg = sdk.registry
    return {
        "version": MANIFEST_VERSION,
        "project": sdk.config.namespace,
        "timezone": sdk.config.timezone,
        "tasks": {
            t.name: {
                "queue": t.queue,
                "priority": t.priority.name,
                **({"time_limit": t.time_limit} if t.time_limit else {}),
            }
            for t in sorted(reg.tasks.values(), key=lambda t: t.name)
        },
        "periodic": {
            p.name: {
                "task": p.task,
                "queue": p.queue,
                "priority": p.priority.name,
                **({"cron": p.cron} if p.cron else {"every_seconds": p.every_seconds}),
                "args": list(p.args),
                "kwargs": p.kwargs,
                "high_frequency": p.high_frequency,
            }
            for p in sorted(reg.periodic.values(), key=lambda p: p.name)
        },
        "profiles": {
            p.name: {
                "queues": list(p.queues),
                "pool": p.pool,
                "concurrency": p.concurrency,
            }
            for p in reg.profiles.values()
        },
    }
