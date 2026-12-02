"""Declarative description of a project's queues, worker profiles, tasks and schedules."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable

from celery_sdk.priority import Priority

VALID_POOLS = {"prefork", "threads", "gevent", "eventlet", "solo"}


@dataclass(frozen=True)
class QueueSpec:
    name: str  # fully qualified broker name, e.g. "billing.ml"
    description: str = ""


@dataclass(frozen=True)
class ProfileSpec:
    """A worker role started from the project's single image.

    ``queues`` are full broker names. Different profiles run in different containers
    with different pools, concurrency and memory limits.
    """

    name: str
    queues: tuple[str, ...]
    pool: str = "prefork"
    concurrency: int = 1
    prefetch_multiplier: int = 1
    max_memory_mb: int | None = None
    max_tasks_per_child: int | None = None
    autoscale: tuple[int, int] | None = None  # (max, min); prefork only
    description: str = ""

    def __post_init__(self) -> None:
        if not self.name or not self.name.replace("-", "").replace("_", "").isalnum():
            raise ValueError(f"invalid profile name: {self.name!r}")
        if not self.queues:
            raise ValueError(f"profile {self.name!r} must consume at least one queue")
        if self.pool not in VALID_POOLS:
            raise ValueError(f"pool must be one of {sorted(VALID_POOLS)}")
        if type(self.concurrency) is not int or self.concurrency < 1:
            raise ValueError("concurrency must be a positive integer")
        if type(self.prefetch_multiplier) is not int or self.prefetch_multiplier < 1:
            raise ValueError("prefetch_multiplier must be a positive integer")
        for attr in ("max_memory_mb", "max_tasks_per_child"):
            value = getattr(self, attr)
            if value is not None and (type(value) is not int or value < 1):
                raise ValueError(f"{attr} must be a positive integer or None")
        if self.autoscale is not None:
            if self.pool != "prefork":
                raise ValueError("autoscale is only supported with the prefork pool")
            hi, lo = self.autoscale
            if lo < 0 or hi < max(lo, 1):
                raise ValueError("autoscale must be (max, min) with max >= min and max >= 1")
        if (self.max_memory_mb or self.max_tasks_per_child) and self.pool != "prefork":
            raise ValueError("max_memory_mb / max_tasks_per_child require the prefork pool")


@dataclass(frozen=True)
class TaskSpec:
    name: str
    queue: str
    priority: Priority = Priority.NORMAL
    time_limit: int | None = None
    soft_time_limit: int | None = None
    retry: dict[str, Any] = field(default_factory=dict)
    dlq: bool = True
    idempotent: bool = False


@dataclass(frozen=True)
class PeriodicSpec:
    name: str
    task: str
    queue: str
    priority: Priority = Priority.NORMAL
    cron: str | None = None
    every_seconds: float | None = None
    args: tuple = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    high_frequency: bool = False

    def __post_init__(self) -> None:
        if (self.cron is None) == (self.every_seconds is None):
            raise ValueError("periodic schedule needs exactly one of cron / every_seconds")
        if self.every_seconds is not None and self.every_seconds < 1:
            raise ValueError("every_seconds must be at least 1")


class Registry:
    """Mutable collection of the declarations above."""

    def __init__(self) -> None:
        self.queues: dict[str, QueueSpec] = {}
        self.profiles: dict[str, ProfileSpec] = {}
        self.tasks: dict[str, TaskSpec] = {}
        self.periodic: dict[str, PeriodicSpec] = {}

    def add_queue(self, spec: QueueSpec) -> QueueSpec:
        existing = self.queues.get(spec.name)
        if existing is None or (spec.description and not existing.description):
            self.queues[spec.name] = spec
        return self.queues[spec.name]

    def add_profile(self, spec: ProfileSpec) -> ProfileSpec:
        if spec.name in self.profiles:
            raise ValueError(f"profile {spec.name!r} is already declared")
        self.profiles[spec.name] = spec
        return spec

    def add_task(self, spec: TaskSpec) -> TaskSpec:
        if spec.name in self.tasks:
            raise ValueError(f"task {spec.name!r} is already registered")
        self.tasks[spec.name] = spec
        return spec

    def add_periodic(self, spec: PeriodicSpec) -> PeriodicSpec:
        if spec.name in self.periodic:
            raise ValueError(f"periodic schedule {spec.name!r} is already registered")
        self.periodic[spec.name] = spec
        return spec

    def consumed_queues(self) -> set[str]:
        return {q for p in self.profiles.values() for q in p.queues}

    def routed_queues(self) -> set[str]:
        queues = {t.queue for t in self.tasks.values()}
        queues |= {p.queue for p in self.periodic.values()}
        return queues

    def profiles_for(self, queue: str) -> list[ProfileSpec]:
        return [p for p in self.profiles.values() if queue in p.queues]

    def max_time_limit(self) -> int | None:
        limits: Iterable[int] = [t.time_limit for t in self.tasks.values() if t.time_limit]
        return max(limits, default=None)
