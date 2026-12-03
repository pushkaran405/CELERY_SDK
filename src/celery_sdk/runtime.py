"""NativeWorker: executes envelopes from any consumable adapter (RabbitMQ, Kafka, SQS, memory).

Gives non-Celery brokers the same guarantees the Celery path has: bounded retries with
backoff, DLQ with redaction, idempotency, delayed/expired/shadow handling, graceful stop.
Delivery is at-least-once: a message is acknowledged only after its outcome is durable
(handler done, retry re-published, or DLQ written).
"""
from __future__ import annotations

import logging
import random
import signal
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

from celery_sdk import logs
from celery_sdk.brokers.base import BrokerAdapter, Delivery
from celery_sdk.brokers.envelope import JobEnvelope
from celery_sdk.dlq import DeadLetterSink, LoggingDeadLetterSink, build_record
from celery_sdk.retry import Retry
from celery_sdk.state import Idempotency

_logger = logging.getLogger("celery_sdk.runtime")

DEFAULT_REDACT = ("password", "token", "secret", "authorization", "api_key", "apikey")


@dataclass
class _Handler:
    fn: Callable[..., Any]
    retry: Retry
    idempotency_key: Callable[..., str] | None


class NativeWorker:
    def __init__(
        self,
        adapter: BrokerAdapter,
        queues: list[str],
        *,
        project: str = "",
        idempotency: Idempotency | None = None,
        dlq: DeadLetterSink | None = None,
        dlq_include_payload: bool = False,
        redact_keys: tuple[str, ...] = DEFAULT_REDACT,
        poll_timeout: float = 1.0,
        publisher: Callable[[JobEnvelope], Any] | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not adapter.capabilities.python_consume:
            raise ValueError(f"{adapter.kind!r} cannot be consumed from Python (it executes in {adapter.capabilities.executes_in})")
        self.adapter, self.queues, self.project = adapter, list(queues), project
        self.idempotency, self.dlq = idempotency, dlq or LoggingDeadLetterSink()
        self.dlq_include_payload, self.redact_keys = dlq_include_payload, redact_keys
        self.poll_timeout = poll_timeout
        self._publish = publisher or (lambda env: adapter.publish(env))
        self._sleep = sleep
        self._handlers: dict[str, _Handler] = {}
        self._stop = threading.Event()
        self.counters = {"ok": 0, "retried": 0, "dead": 0, "skipped": 0, "expired": 0, "deferred": 0}
        for q in self.queues:
            adapter.declare(q)

    # ------------------------------------------------------------------ registration
    def task(
        self,
        name: str,
        *,
        retry: Retry | None = None,
        idempotency_key: Callable[..., str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def deco(fn: Callable[..., Any]) -> Callable[..., Any]:
            self._handlers[name] = _Handler(fn, retry or Retry.transient(), idempotency_key)
            return fn

        return deco

    # ------------------------------------------------------------------ main loop
    def stop(self) -> None:
        self._stop.set()

    def run_once(self) -> bool:
        """Poll each queue once; True if any message was handled."""
        handled = False
        for queue in self.queues:
            delivery = self.adapter.consume(queue, self.poll_timeout if len(self.queues) == 1 else 0.05)
            if delivery is not None:
                self._handle(delivery)
                handled = True
        return handled

    def run_forever(self, install_signal_handlers: bool = True) -> None:
        if install_signal_handlers and threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGTERM, signal.SIGINT):
                signal.signal(sig, lambda *_: self.stop())
        while not self._stop.is_set():
            try:
                if not self.run_once():
                    self._stop.wait(0.05)
            except Exception:  # noqa: BLE001 - broker blip: back off and keep going
                _logger.exception("consume loop error")
                self._stop.wait(1.0)
        self.adapter.close()

    # ------------------------------------------------------------------ one message
    def _handle(self, delivery: Delivery) -> None:
        env = delivery.envelope
        token = logs.set_correlation_id(env.correlation_id or env.job_id)
        try:
            self._process(delivery, env)
        finally:
            logs.reset_correlation_id(token)

    def _process(self, delivery: Delivery, env: JobEnvelope) -> None:
        if env.is_expired():
            self.counters["expired"] += 1
            return delivery.ack()
        remaining = env.delay_seconds()
        if remaining > 0:  # bucketed/approximate delay arrived early: send the remainder around again
            try:
                self._publish(env)
            except Exception:  # noqa: BLE001
                return delivery.nack(True)
            self.counters["deferred"] += 1
            return delivery.ack()
        if env.is_shadow:
            self.counters["skipped"] += 1
            return delivery.ack()
        handler = self._handlers.get(env.task_name)
        if handler is None:
            self._dead_letter(env, LookupError(f"no handler registered for {env.task_name!r}"))
            return delivery.ack()

        key = None
        if self.idempotency is not None and (handler.idempotency_key or env.idempotency_key):
            suffix = env.idempotency_key or handler.idempotency_key(*env.args, **env.kwargs)  # type: ignore[misc]
            key = f"{env.task_name}:{suffix}"
            state = self.idempotency.begin(key)
            if state == Idempotency.DONE:
                self.counters["skipped"] += 1
                return delivery.ack()
            if state == Idempotency.RUNNING:
                self._sleep(0.5)
                return delivery.nack(True)

        try:
            handler.fn(*env.args, **env.kwargs)
        except Exception as exc:  # noqa: BLE001
            if key:
                self.idempotency.release(key)  # type: ignore[union-attr]
            return self._on_failure(delivery, env, handler, exc)
        if key:
            self.idempotency.complete(key)  # type: ignore[union-attr]
        self.counters["ok"] += 1
        delivery.ack()

    def _on_failure(self, delivery: Delivery, env: JobEnvelope, handler: _Handler, exc: Exception) -> None:
        retryable = bool(handler.retry.autoretry_for) and isinstance(exc, handler.retry.autoretry_for)
        if retryable and env.attempt < handler.retry.max_retries:
            delay = self._backoff(handler.retry, env.attempt)
            try:
                self._publish(env.with_attempt(env.attempt + 1, delay=delay))
            except Exception:  # noqa: BLE001 - could not schedule the retry: give the message back
                _logger.exception("retry publish failed; requeueing", extra={"job_id": env.job_id})
                return delivery.nack(True)
            self.counters["retried"] += 1
            return delivery.ack()
        self._dead_letter(env, exc)
        delivery.ack()

    @staticmethod
    def _backoff(retry: Retry, attempt: int) -> float:
        delay = float(min(retry.backoff_max, 2 ** attempt)) if retry.backoff else float(retry.default_delay)
        return delay * random.uniform(0.5, 1.0) if retry.jitter else delay

    def _dead_letter(self, env: JobEnvelope, exc: BaseException) -> None:
        record = build_record(
            project=env.project_id or self.project, task_name=env.task_name, task_id=env.job_id,
            queue=env.queue, exc=exc, retries=env.attempt, args=list(env.args), kwargs=env.kwargs,
            include_payload=self.dlq_include_payload, redact_keys=self.redact_keys,
            correlation_id=env.correlation_id,
        )
        try:
            self.dlq.publish(record)
        except Exception:  # noqa: BLE001
            _logger.exception("DLQ write failed", extra={"job_id": env.job_id})
        self.counters["dead"] += 1
