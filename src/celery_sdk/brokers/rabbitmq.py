"""Native RabbitMQ adapter (pika): publisher confirms, priorities, DLX, bucketed delays.

Unlike the Celery path this transports the canonical envelope, so non-Python consumers can
read the same queues. Delays use TTL "bucket" queues that dead-letter back to the target
queue (RabbitMQ has no per-message scheduler without a plugin); the runtime re-delays any
remainder, so long delays work too.
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable

from celery_sdk.brokers.base import (
    BrokerAdapter,
    BrokerCapabilities,
    BrokerHealth,
    Delivery,
    PublishError,
    PublishOutcomeUnknown,
    PublishReceipt,
)
from celery_sdk.brokers.envelope import JobEnvelope
from celery_sdk.priority import AMQP_MAX_PRIORITY, Priority

DELAY_BUCKETS = (1, 5, 30, 300, 1800, 21_600)  # seconds; largest bucket <= delay is used
_AMQP_PRIORITY = {Priority.CRITICAL: 9, Priority.HIGH: 6, Priority.NORMAL: 3, Priority.LOW: 0}


def pick_bucket(delay: float) -> int | None:
    fit = [b for b in DELAY_BUCKETS if b <= delay]
    return fit[-1] if fit else None


class RabbitMQAdapter(BrokerAdapter):
    kind = "rabbitmq"
    capabilities = BrokerCapabilities(
        delayed_delivery=True, priority=True, dead_lettering=True, ordering=False,
        publisher_confirms=True, python_consume=True,
    )

    def __init__(
        self,
        name: str,
        url: str,
        *,
        queue_type: str = "classic",          # "classic" | "quorum"
        dead_letter_exchange: str | None = None,
        prefetch: int = 1,
        connection_factory: Callable[[], Any] | None = None,
    ) -> None:
        super().__init__(name)
        if queue_type not in {"classic", "quorum"}:
            raise ValueError("queue_type must be 'classic' or 'quorum'")
        self._url, self.queue_type = url, queue_type
        self.dead_letter_exchange, self.prefetch = dead_letter_exchange, prefetch
        self._factory = connection_factory
        self._conn: Any = None
        self._channel: Any = None
        self._lock = threading.RLock()
        self._declared: set[str] = set()
        if queue_type == "quorum":  # quorum queues have no priorities
            self.capabilities = BrokerCapabilities(
                delayed_delivery=True, priority=False, dead_lettering=True,
                publisher_confirms=True, python_consume=True,
            )

    # ------------------------------------------------------------------ connection
    def _channel_(self) -> Any:
        if self._channel is not None and not getattr(self._channel, "is_closed", False):
            return self._channel
        if self._factory is not None:
            self._conn = self._factory()
        else:
            import pika

            self._conn = pika.BlockingConnection(pika.URLParameters(self._url))
        self._channel = self._conn.channel()
        self._channel.confirm_delivery()
        self._channel.basic_qos(prefetch_count=self.prefetch)
        self._declared.clear()
        return self._channel

    def _queue_args(self) -> dict[str, Any]:
        args: dict[str, Any] = {}
        if self.queue_type == "quorum":
            args["x-queue-type"] = "quorum"
        else:
            args["x-max-priority"] = AMQP_MAX_PRIORITY
        if self.dead_letter_exchange:
            args["x-dead-letter-exchange"] = self.dead_letter_exchange
        return args

    def declare(self, destination: str) -> None:
        with self._lock:
            ch = self._channel_()
            if destination in self._declared:
                return
            ch.queue_declare(queue=destination, durable=True, arguments=self._queue_args())
            for bucket in DELAY_BUCKETS:
                ch.queue_declare(
                    queue=f"{destination}.delay.{bucket}", durable=True,
                    arguments={
                        "x-message-ttl": bucket * 1000,
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": destination,
                    },
                )
            self._declared.add(destination)

    # ------------------------------------------------------------------ publish / consume
    def publish(self, envelope: JobEnvelope, destination: str | None = None) -> PublishReceipt:
        dest = destination or envelope.queue
        warnings = self.check_envelope(envelope)
        body = envelope.to_json().encode("utf-8")
        delay = envelope.delay_seconds()
        bucket = pick_bucket(delay) if delay > 0 else None
        target = f"{dest}.delay.{bucket}" if bucket else dest
        try:
            import pika
            from pika import exceptions as pexc
        except ImportError as exc:  # pragma: no cover
            raise PublishError("install celery-sdk[rabbitmq] (pika)") from exc
        props = pika.BasicProperties(
            delivery_mode=2, message_id=envelope.job_id, correlation_id=envelope.correlation_id,
            content_type="application/json", type=envelope.task_name,
            priority=_AMQP_PRIORITY[envelope.priority] if self.queue_type == "classic" else None,
            headers={"attempt": envelope.attempt, **envelope.headers},
        )
        with self._lock:
            try:
                self.declare(dest)
                self._channel_().basic_publish("", target, body, props, mandatory=True)
            except (pexc.UnroutableError, pexc.NackError) as exc:
                raise PublishError(f"broker rejected message for {dest!r}") from exc
            except Exception as exc:  # connection lost mid-publish: confirm never arrived
                self._channel = None
                raise PublishOutcomeUnknown(f"rabbitmq publish failed: {type(exc).__name__}") from exc
        return PublishReceipt(envelope.job_id, self.name, dest, confirmed=True, warnings=warnings)

    def consume(self, destination: str, timeout: float = 1.0) -> Delivery | None:
        deadline = time.monotonic() + timeout
        while True:
            with self._lock:
                self.declare(destination)
                ch = self._channel_()
                method, props, body = ch.basic_get(queue=destination, auto_ack=False)
            if method is not None:
                break
            if time.monotonic() >= deadline:
                return None
            time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
        try:
            env = JobEnvelope.from_json(body)
        except Exception:
            with self._lock:
                ch.basic_nack(method.delivery_tag, requeue=False)  # poison -> DLX if configured
            return None
        tag = method.delivery_tag

        def ack() -> None:
            with self._lock:
                ch.basic_ack(tag)

        def nack(requeue: bool) -> None:
            with self._lock:
                ch.basic_nack(tag, requeue=requeue)

        return Delivery(env, ack, nack, redelivered=bool(getattr(method, "redelivered", False)))

    def queue_depth(self, destination: str) -> int | None:
        try:
            with self._lock:
                self.declare(destination)
                res = self._channel_().queue_declare(queue=destination, passive=True)
            return int(res.method.message_count)
        except Exception:  # noqa: BLE001
            return None

    def health_check(self) -> BrokerHealth:
        started = time.perf_counter()
        try:
            with self._lock:
                self._channel_()
                if self._conn is not None and hasattr(self._conn, "process_data_events"):
                    self._conn.process_data_events(0)
        except Exception as exc:  # noqa: BLE001
            self._channel = None
            return BrokerHealth(False, None, type(exc).__name__)
        return BrokerHealth(True, (time.perf_counter() - started) * 1000)

    def close(self) -> None:
        with self._lock:
            try:
                if self._conn is not None and not getattr(self._conn, "is_closed", False):
                    self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = self._channel = None
