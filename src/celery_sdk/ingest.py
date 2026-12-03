"""Event ingestion: turn events from a stream (Kafka, SQS...) into jobs on any broker.

The offset/ack is committed only after the job is *durably handed off* (outbox row written or
broker publish confirmed), so a crash between consume and publish re-delivers the event
instead of losing it. Re-delivery is harmless: ``job_id`` is derived from the event identity.
"""
from __future__ import annotations

import hashlib
import logging
import threading
from typing import Any, Callable, Iterable

from celery_sdk.brokers.base import BrokerAdapter, BrokerError
from celery_sdk.brokers.envelope import JobEnvelope, build_envelope
from celery_sdk.outbox import SQLiteOutbox
from celery_sdk.platform import Platform

_logger = logging.getLogger("celery_sdk.ingest")

#: maps an event envelope to ``(task_name, args, kwargs)`` or ``None`` to ignore the event.
Mapper = Callable[[JobEnvelope], "tuple[str, list[Any], dict[str, Any]] | None"]


def deterministic_job_id(source_queue: str, event: JobEnvelope, task: str) -> str:
    return hashlib.sha256(f"{source_queue}|{event.job_id}|{task}".encode()).hexdigest()[:32]


class EventIngestor:
    def __init__(
        self,
        source: BrokerAdapter,
        topics: Iterable[str],
        platform: Platform,
        mapper: Mapper,
        *,
        outbox: SQLiteOutbox | None = None,
        poll_timeout: float = 1.0,
    ) -> None:
        self.source, self.topics, self.platform, self.mapper = source, list(topics), platform, mapper
        self.outbox, self.poll_timeout = outbox, poll_timeout
        self._stop = threading.Event()
        self.counters = {"ingested": 0, "ignored": 0, "failed": 0}

    def stop(self) -> None:
        self._stop.set()

    def run_once(self) -> bool:
        handled = False
        for topic in self.topics:
            delivery = self.source.consume(topic, self.poll_timeout)
            if delivery is None:
                continue
            handled = True
            event = delivery.envelope
            mapped = self.mapper(event)
            if mapped is None:
                self.counters["ignored"] += 1
                delivery.ack()
                continue
            task, args, kwargs = mapped
            job = build_envelope(
                task, self.platform._tasks[task].queue if task in self.platform._tasks else "default",
                args=args, kwargs=kwargs, job_id=deterministic_job_id(topic, event, task),
                project_id=self.platform.project, correlation_id=event.correlation_id or event.job_id,
                partition_key=event.partition_key, idempotency_key=f"{topic}:{event.job_id}",
            )
            try:
                if self.outbox is not None:
                    self.outbox.enqueue(job)
                else:
                    self.platform.manager.publish(job, allow_failover=True)
            except BrokerError:
                self.counters["failed"] += 1
                _logger.exception("handoff failed; event will be redelivered")
                delivery.nack(True)
                continue
            self.counters["ingested"] += 1
            delivery.ack()  # commit offset only after durable handoff
        return handled

    def run_forever(self) -> None:
        while not self._stop.is_set():
            try:
                if not self.run_once():
                    self._stop.wait(0.1)
            except Exception:  # noqa: BLE001
                _logger.exception("ingest loop error")
                self._stop.wait(1.0)
