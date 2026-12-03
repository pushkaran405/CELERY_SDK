"""Canonical, broker-neutral job envelope.

Every native adapter (RabbitMQ, Kafka, SQS, BullMQ bridge, memory) transports this exact
JSON document, so a Python producer, a Node.js worker and a Go consumer agree on one
contract. Transport metadata (delivery tags, offsets, receipt handles) never lives here.
"""
from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any

from celery_sdk.priority import Priority, PriorityLike, parse_priority

ENVELOPE_VERSION = "1.0"
DEFAULT_MAX_BYTES = 256 * 1024  # SQS' hard limit; a sane ceiling for every other broker too.
SHADOW_HEADER = "x-sdk-shadow"


class EnvelopeError(ValueError):
    """The envelope is malformed, too large or from an unsupported version."""


def _rfc3339(epoch: float | None) -> str | None:
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class JobEnvelope:
    task_name: str
    queue: str
    project_id: str = ""
    args: tuple = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    job_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    priority: Priority = Priority.NORMAL
    attempt: int = 0
    created_at: float = field(default_factory=time.time)
    not_before: float | None = None        # epoch seconds: do not run earlier
    expires_at: float | None = None        # epoch seconds: drop if later
    correlation_id: str | None = None
    idempotency_key: str | None = None     # business-level dedupe key (not the delivery id)
    partition_key: str | None = None       # ordering scope (Kafka key, SQS group, ...)
    tenant_id: str | None = None
    task_version: str = "1"
    headers: dict[str, str] = field(default_factory=dict)
    envelope_version: str = ENVELOPE_VERSION

    def __post_init__(self) -> None:
        if not self.task_name or not isinstance(self.task_name, str):
            raise EnvelopeError("task_name is required")
        if not self.queue or not isinstance(self.queue, str):
            raise EnvelopeError("queue is required")
        if not isinstance(self.kwargs, dict):
            raise EnvelopeError("kwargs must be a dict")
        if self.attempt < 0:
            raise EnvelopeError("attempt must be >= 0")
        object.__setattr__(self, "args", tuple(self.args))
        object.__setattr__(self, "priority", parse_priority(self.priority))

    # ------------------------------------------------------------------ helpers
    @property
    def is_shadow(self) -> bool:
        return self.headers.get(SHADOW_HEADER) == "1"

    def delay_seconds(self, now: float | None = None) -> float:
        """Seconds until the job may run (0 when it is already due)."""
        if self.not_before is None:
            return 0.0
        return max(0.0, self.not_before - (time.time() if now is None else now))

    def is_expired(self, now: float | None = None) -> bool:
        return self.expires_at is not None and (time.time() if now is None else now) >= self.expires_at

    def with_attempt(self, attempt: int, *, delay: float = 0.0) -> "JobEnvelope":
        """Copy for a retry; the ``job_id`` is preserved so the logical job stays one job."""
        return replace(self, attempt=attempt, not_before=(time.time() + delay) if delay > 0 else None)

    def as_shadow(self) -> "JobEnvelope":
        return replace(self, headers={**self.headers, SHADOW_HEADER: "1"})

    # ------------------------------------------------------------------ (de)serialisation
    def to_dict(self) -> dict[str, Any]:
        return {
            "envelope_version": self.envelope_version,
            "job_id": self.job_id,
            "task_name": self.task_name,
            "task_version": self.task_version,
            "project_id": self.project_id,
            "tenant_id": self.tenant_id,
            "queue": self.queue,
            "correlation_id": self.correlation_id,
            "idempotency_key": self.idempotency_key,
            "partition_key": self.partition_key,
            "priority": self.priority.name.lower(),
            "attempt": self.attempt,
            "created_at": _rfc3339(self.created_at),
            "created_at_epoch": self.created_at,
            "not_before": self.not_before,
            "expires_at": self.expires_at,
            "content_type": "application/json",
            "payload": {"args": list(self.args), "kwargs": self.kwargs},
            "headers": dict(self.headers),
        }

    def to_json(self, *, max_bytes: int | None = DEFAULT_MAX_BYTES) -> str:
        try:
            body = json.dumps(self.to_dict(), separators=(",", ":"), ensure_ascii=False)
        except TypeError as exc:
            raise EnvelopeError(f"payload is not JSON-serialisable: {exc}") from exc
        if max_bytes is not None and len(body.encode("utf-8")) > max_bytes:
            raise EnvelopeError(
                f"envelope is {len(body.encode('utf-8'))} bytes (limit {max_bytes}); "
                "store large data in object storage and pass a reference"
            )
        return body

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "JobEnvelope":
        if not isinstance(data, dict):
            raise EnvelopeError("envelope must be a JSON object")
        version = str(data.get("envelope_version", ""))
        if version.split(".")[0] != ENVELOPE_VERSION.split(".")[0]:
            raise EnvelopeError(f"unsupported envelope_version: {version!r}")
        payload = data.get("payload") or {}
        try:
            return cls(
                task_name=data["task_name"],
                queue=data["queue"],
                project_id=data.get("project_id") or "",
                args=tuple(payload.get("args") or ()),
                kwargs=dict(payload.get("kwargs") or {}),
                job_id=data.get("job_id") or uuid.uuid4().hex,
                priority=parse_priority(data.get("priority", "normal")),
                attempt=int(data.get("attempt", 0)),
                created_at=float(data.get("created_at_epoch") or time.time()),
                not_before=data.get("not_before"),
                expires_at=data.get("expires_at"),
                correlation_id=data.get("correlation_id"),
                idempotency_key=data.get("idempotency_key"),
                partition_key=data.get("partition_key"),
                tenant_id=data.get("tenant_id"),
                task_version=str(data.get("task_version", "1")),
                headers={str(k): str(v) for k, v in (data.get("headers") or {}).items()},
                envelope_version=version,
            )
        except KeyError as exc:
            raise EnvelopeError(f"envelope is missing {exc.args[0]!r}") from exc

    @classmethod
    def from_json(cls, raw: str | bytes) -> "JobEnvelope":
        try:
            return cls.from_dict(json.loads(raw))
        except json.JSONDecodeError as exc:
            raise EnvelopeError(f"invalid JSON: {exc}") from exc


def build_envelope(
    task_name: str,
    queue: str,
    *,
    args: Any = (),
    kwargs: dict[str, Any] | None = None,
    priority: PriorityLike = Priority.NORMAL,
    delay: float | None = None,
    eta: float | None = None,
    expires_in: float | None = None,
    **fields: Any,
) -> JobEnvelope:
    """Convenience constructor accepting relative ``delay`` / ``expires_in`` seconds."""
    now = time.time()
    if delay is not None and eta is not None:
        raise EnvelopeError("pass delay or eta, not both")
    not_before = eta if eta is not None else (now + delay if delay and delay > 0 else None)
    expires_at = now + expires_in if expires_in else None
    return JobEnvelope(
        task_name=task_name,
        queue=queue,
        args=tuple(args),
        kwargs=dict(kwargs or {}),
        priority=parse_priority(priority),
        created_at=now,
        not_before=not_before,
        expires_at=expires_at,
        **fields,
    )
