"""Static validation of a project's declared topology.

The most valuable check: every queue that tasks are routed to must be consumed by at
least one worker profile. Otherwise tasks are published and silently never run.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from celery_sdk._conf import derive_visibility_timeout
from celery_sdk.scheduling import HIGH_FREQUENCY_RUNS_PER_DAY, resolve_scheduler, runs_per_day

if TYPE_CHECKING:
    from celery_sdk.sdk import SDK


@dataclass
class TopologyReport:
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    def exit_code(self, strict: bool = False) -> int:
        if self.errors:
            return 1
        return 1 if strict and self.warnings else 0

    def render(self) -> str:
        lines = [f"ERROR   {e}" for e in self.errors] + [f"WARNING {w}" for w in self.warnings]
        return "\n".join(lines) if lines else "topology OK"


def validate_topology(sdk: "SDK") -> TopologyReport:
    report = TopologyReport()
    reg, cfg = sdk.registry, sdk.config
    consumed = reg.consumed_queues()

    if not reg.profiles:
        report.errors.append("no worker profiles declared; nothing would consume any queue")

    # 1. Routed queues must be consumed.
    for task in sorted(reg.tasks.values(), key=lambda t: t.name):
        if task.queue not in consumed:
            report.errors.append(
                f"task {task.name!r} is routed to queue {task.queue!r}, which no worker profile consumes"
            )
    for spec in sorted(reg.periodic.values(), key=lambda p: p.name):
        if spec.task not in reg.tasks:
            report.errors.append(f"periodic schedule {spec.name!r} references unknown task {spec.task!r}")
        if spec.queue not in consumed:
            report.errors.append(
                f"periodic schedule {spec.name!r} targets queue {spec.queue!r}, which no worker profile consumes"
            )
        try:
            per_day = runs_per_day(spec, cfg.timezone)
        except ValueError as exc:
            report.errors.append(f"periodic schedule {spec.name!r}: {exc}")
            continue
        if per_day > HIGH_FREQUENCY_RUNS_PER_DAY and not spec.high_frequency:
            report.warnings.append(
                f"periodic schedule {spec.name!r} runs ~{int(per_day)}x/day; confirm this is intended "
                "and pass high_frequency=True to acknowledge it"
            )

    # 2. Profiles consuming queues nobody routes to.
    routed = reg.routed_queues()
    for profile in reg.profiles.values():
        for queue in profile.queues:
            if queue not in routed and queue != cfg.default_queue:
                report.warnings.append(
                    f"profile {profile.name!r} consumes queue {queue!r} but no task is routed to it"
                )

    # 3. Time limits vs broker visibility timeout.
    if cfg.transport == "redis":
        visibility = derive_visibility_timeout(cfg, reg.max_time_limit())
        for task in reg.tasks.values():
            limit = task.time_limit or cfg.default_time_limit_seconds
            if limit and limit >= visibility:
                report.errors.append(
                    f"task {task.name!r} time limit ({limit}s) is not below the Redis visibility "
                    f"timeout ({visibility}s); it would be redelivered while still running"
                )
    for task in reg.tasks.values():
        if task.time_limit and task.soft_time_limit and task.soft_time_limit >= task.time_limit:
            report.errors.append(f"task {task.name!r}: soft_time_limit must be lower than time_limit")

    # 4. Pools that cannot enforce time limits.
    for profile in reg.profiles.values():
        if profile.pool in {"threads", "gevent", "eventlet", "solo"}:
            limited = [
                t.name
                for t in reg.tasks.values()
                if t.queue in profile.queues and (t.time_limit or t.soft_time_limit)
            ]
            if limited:
                report.warnings.append(
                    f"profile {profile.name!r} uses the {profile.pool} pool, which does not enforce "
                    f"Celery time limits (tasks: {', '.join(sorted(limited)[:3])}"
                    f"{'...' if len(limited) > 3 else ''}); use client-side timeouts instead"
                )

    # 5. State requirements.
    needs_state = [t.name for t in reg.tasks.values() if t.idempotent]
    if needs_state and cfg.resolved_state_redis_url is None:
        report.errors.append(
            "idempotent tasks need Redis state: set CELERY_SDK_STATE_REDIS_URL "
            f"(tasks: {', '.join(sorted(needs_state)[:3])})"
        )
    if any(t.dlq for t in reg.tasks.values()) and cfg.resolved_state_redis_url is None:
        report.warnings.append(
            "no Redis state configured: dead-lettered tasks are only logged and cannot be replayed"
        )

    # 6. Scheduler.
    if reg.periodic:
        try:
            if resolve_scheduler(cfg) == "default":
                report.warnings.append(
                    "periodic tasks are using Celery's default Beat: running two Beat instances "
                    "would duplicate every schedule. Install celery-redbeat for leader election"
                )
        except RuntimeError as exc:
            report.errors.append(str(exc))

    # 7. Late acks need idempotency awareness.
    if cfg.acks_late:
        non_idem = [t.name for t in reg.tasks.values() if not t.idempotent]
        if non_idem:
            report.warnings.append(
                "acks_late is on and these tasks have no idempotency_key, so a redelivery "
                f"repeats their side effects: {', '.join(sorted(non_idem)[:3])}"
                f"{'...' if len(non_idem) > 3 else ''}"
            )
    return report
