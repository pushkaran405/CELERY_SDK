"""Dead-letter handling: park payloads that exhausted their retries so they can be replayed."""
from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Iterable, Protocol

_logger = logging.getLogger("celery_sdk.dlq")

_MAX_PAYLOAD_CHARS = 64_000
_MASK = "***"


def redact(value: Any, keys: Iterable[str]) -> Any:
    """Recursively mask values whose dict key contains any of ``keys`` (case-insensitive)."""
    needles = tuple(k.lower() for k in keys)

    def walk(obj: Any) -> Any:
        if isinstance(obj, dict):
            return {
                k: (_MASK if isinstance(k, str) and any(n in k.lower() for n in needles) else walk(v))
                for k, v in obj.items()
            }
        if isinstance(obj, (list, tuple)):
            return [walk(v) for v in obj]
        return obj

    return walk(value)


@dataclass
class DeadLetterRecord:
    project: str
    task_name: str
    task_id: str
    queue: str | None
    exc_type: str
    exc_message: str
    retries: int
    failed_at: float = field(default_factory=time.time)
    correlation_id: str | None = None
    args: list[Any] | None = None
    kwargs: dict[str, Any] | None = None
    payload_truncated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class DeadLetterSink(Protocol):
    def publish(self, record: DeadLetterRecord) -> None: ...


class LoggingDeadLetterSink:
    """Fallback sink: a CRITICAL log line without the payload."""

    def publish(self, record: DeadLetterRecord) -> None:
        _logger.critical(
            "Task dead-lettered",
            extra={
                "task_name": record.task_name,
                "task_id": record.task_id,
                "exception_type": record.exc_type,
                "retries": record.retries,
                "project": record.project,
            },
        )


class RedisStreamDeadLetterSink:
    """Append records to a capped Redis stream (``XADD ... MAXLEN ~ n``)."""

    def __init__(self, client: Any, key: str, maxlen: int = 10_000) -> None:
        self._client = client
        self.key = key
        self._maxlen = maxlen

    def publish(self, record: DeadLetterRecord) -> None:
        body = json.dumps(record.to_dict(), default=str)
        self._client.xadd(self.key, {"record": body}, maxlen=self._maxlen, approximate=True)


class CompositeDeadLetterSink:
    """Fan out to several sinks; one failing sink never blocks the others."""

    def __init__(self, *sinks: DeadLetterSink) -> None:
        self._sinks = sinks

    def publish(self, record: DeadLetterRecord) -> None:
        for sink in self._sinks:
            try:
                sink.publish(record)
            except Exception:  # noqa: BLE001
                _logger.exception("DLQ sink failed", extra={"sink": type(sink).__name__})


class CallbackDeadLetterSink:
    """Adapter for custom destinations (Kafka, database, webhook...)."""

    def __init__(self, callback: Callable[[DeadLetterRecord], None]) -> None:
        self._callback = callback

    def publish(self, record: DeadLetterRecord) -> None:
        self._callback(record)


def build_record(
    *,
    project: str,
    task_name: str,
    task_id: str,
    queue: str | None,
    exc: BaseException,
    retries: int,
    args: Any,
    kwargs: Any,
    include_payload: bool,
    redact_keys: Iterable[str],
    correlation_id: str | None,
) -> DeadLetterRecord:
    record = DeadLetterRecord(
        project=project,
        task_name=task_name,
        task_id=task_id,
        queue=queue,
        exc_type=type(exc).__name__,
        exc_message=str(exc)[:1000],
        retries=retries,
        correlation_id=correlation_id,
    )
    if include_payload:
        safe_args = redact(list(args or []), redact_keys)
        safe_kwargs = redact(dict(kwargs or {}), redact_keys)
        encoded = json.dumps([safe_args, safe_kwargs], default=str)
        if len(encoded) > _MAX_PAYLOAD_CHARS:
            record.payload_truncated = True
        else:
            record.args, record.kwargs = safe_args, safe_kwargs
    return record


class DeadLetterStore:
    """Inspect, replay and purge records in the Redis-stream DLQ."""

    def __init__(self, client: Any, key: str) -> None:
        self._client = client
        self.key = key

    def count(self) -> int:
        return int(self._client.xlen(self.key))

    def list(self, limit: int = 50) -> list[tuple[str, dict[str, Any]]]:
        entries = self._client.xrevrange(self.key, count=limit)
        return [(entry_id, json.loads(fields["record"])) for entry_id, fields in entries]

    def replay(
        self,
        sender: Callable[[str, list[Any], dict[str, Any], str | None], Any],
        ids: Iterable[str] | None = None,
        limit: int = 100,
    ) -> list[str]:
        """Re-publish records through ``sender(task_name, args, kwargs, queue)``.

        Records are deleted only after a successful publish. Records whose payload was
        not stored (``dlq_include_payload=False`` or truncated) are skipped.
        """
        wanted = set(ids) if ids is not None else None
        replayed: list[str] = []
        for entry_id, fields in self._client.xrange(self.key, count=limit if wanted is None else None):
            if wanted is not None and entry_id not in wanted:
                continue
            record = json.loads(fields["record"])
            if record.get("args") is None or record.get("kwargs") is None:
                _logger.warning("DLQ record has no payload, skipping", extra={"entry_id": entry_id})
                continue
            sender(record["task_name"], record["args"], record["kwargs"], record.get("queue"))
            self._client.xdel(self.key, entry_id)
            replayed.append(entry_id)
        return replayed

    def purge(self, ids: Iterable[str] | None = None) -> int:
        if ids is None:
            count = self.count()
            self._client.delete(self.key)
            return count
        ids = list(ids)
        return int(self._client.xdel(self.key, *ids)) if ids else 0
