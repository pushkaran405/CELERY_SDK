"""``Platform``: the unified, broker-neutral developer API.

    platform = Platform.from_settings("brokers.yaml", manifests=["manifests/billing.json"])
    handle = platform.submit("billing.charge", args=["o-1", 4200], priority="critical",
                             idempotency_key="charge:o-1")
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from celery_sdk import logs
from celery_sdk.brokers.base import PublishReceipt
from celery_sdk.brokers.envelope import JobEnvelope, build_envelope
from celery_sdk.brokers.manager import BrokerManager
from celery_sdk.brokers.registry import BrokerSettings
from celery_sdk.brokers.resilience import TokenBucket
from celery_sdk.manifest import Manifest, ManifestTask
from celery_sdk.outbox import SQLiteOutbox
from celery_sdk.priority import PriorityLike, parse_priority
from celery_sdk.state import StateStore


class RateLimited(Exception):
    """Submission rejected by the platform rate limiter."""


class UnknownTask(KeyError):
    """Task is not in any loaded manifest and no queue was given."""


@dataclass(frozen=True)
class JobHandle:
    job_id: str
    task_name: str
    queue: str
    broker: str
    deduplicated: bool = False
    queued_in_outbox: bool = False


class Platform:
    def __init__(
        self,
        manager: BrokerManager,
        manifests: Iterable[Manifest | str | Mapping[str, Any]] = (),
        *,
        project: str = "",
        state: StateStore | None = None,
        outbox: SQLiteOutbox | None = None,
        rate_limiter: TokenBucket | None = None,
        dedupe_ttl_seconds: float = 86_400,
        strict: bool = True,
    ) -> None:
        self.manager, self.project, self.state = manager, project, state
        self.outbox, self.rate_limiter = outbox, rate_limiter
        self.dedupe_ttl, self.strict = dedupe_ttl_seconds, strict
        self._tasks: dict[str, ManifestTask] = {}
        for m in manifests:
            self.load(m)

    @classmethod
    def from_settings(cls, settings: BrokerSettings | str | Mapping[str, Any], manifests: Iterable[Any] = (), **kwargs: Any) -> "Platform":
        if isinstance(settings, str):
            settings = BrokerSettings.load(settings)
        elif isinstance(settings, Mapping):
            settings = BrokerSettings.from_dict(settings)
        return cls(BrokerManager.from_settings(settings), manifests, **kwargs)

    def load(self, manifest: Manifest | str | Mapping[str, Any]) -> None:
        if isinstance(manifest, str):
            manifest = Manifest.load(manifest)
        elif isinstance(manifest, Mapping):
            manifest = Manifest.from_dict(dict(manifest))
        for name, task in manifest.tasks.items():
            if name in self._tasks and self._tasks[name].queue != task.queue:
                raise ValueError(f"task {name!r} is declared with conflicting queues")
            self._tasks[name] = task

    def submit(
        self,
        task: str,
        args: Iterable[Any] = (),
        kwargs: dict[str, Any] | None = None,
        *,
        queue: str | None = None,
        broker: str | None = None,
        priority: PriorityLike | None = None,
        delay: float | None = None,
        eta: float | None = None,
        expires_in: float | None = None,
        idempotency_key: str | None = None,
        partition_key: str | None = None,
        tenant_id: str | None = None,
        correlation_id: str | None = None,
        allow_failover: bool = False,
        use_outbox: bool = False,
        rate_limit_key: str | None = None,
    ) -> JobHandle:
        entry = self._tasks.get(task)
        if entry is None and queue is None and self.strict:
            raise UnknownTask(f"{task!r} is not in any loaded manifest; pass queue= or load its manifest")
        target = queue or (entry.queue if entry else "default")
        level = parse_priority(priority) if priority is not None else (entry.priority if entry else parse_priority("normal"))

        if self.rate_limiter and not self.rate_limiter.try_acquire(rate_limit_key or tenant_id or target):
            raise RateLimited(f"rate limit exceeded for {rate_limit_key or tenant_id or target!r}")

        envelope = build_envelope(
            task, target, args=tuple(args), kwargs=kwargs, priority=level, delay=delay, eta=eta,
            expires_in=expires_in, project_id=self.project, idempotency_key=idempotency_key,
            partition_key=partition_key, tenant_id=tenant_id,
            correlation_id=correlation_id or logs.get_correlation_id(),
        )

        if idempotency_key and self.state is not None:  # publish-side dedupe: same business op => one job
            claimed = self.state.set_nx(f"submit:{task}:{idempotency_key}", envelope.job_id, self.dedupe_ttl)
            if not claimed:
                existing = self.state.get(f"submit:{task}:{idempotency_key}") or envelope.job_id
                return JobHandle(existing, task, target, broker or "", deduplicated=True)

        if use_outbox:
            if self.outbox is None:
                raise RuntimeError("use_outbox=True needs Platform(outbox=SQLiteOutbox(...))")
            self.outbox.enqueue(envelope, broker=broker)
            return JobHandle(envelope.job_id, task, target, broker or "", queued_in_outbox=True)

        try:
            receipt: PublishReceipt = self.manager.publish(envelope, broker=broker, allow_failover=allow_failover)
        except Exception:
            if idempotency_key and self.state is not None:  # let the caller retry the same operation
                self.state.delete(f"submit:{task}:{idempotency_key}")
            raise
        return JobHandle(envelope.job_id, task, target, receipt.broker)

    def health(self) -> dict[str, Any]:
        return self.manager.health()

    def close(self) -> None:
        self.manager.close()
