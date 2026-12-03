"""Kafka adapter (confluent-kafka): idempotent producer + manual-commit consumer.

Kafka is a log, not a task queue: no delayed delivery, no priorities, no per-message
requeue. ``nack(requeue=True)`` rewinds the partition (so ordering is kept) and the runtime
processes one message at a time per consumer. Use it for event ingestion and for ordered,
replayable job streams; use RabbitMQ/Redis for classic work queues.
"""
from __future__ import annotations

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


class KafkaAdapter(BrokerAdapter):
    kind = "kafka"
    capabilities = BrokerCapabilities(
        delayed_delivery=False, priority=False, replay=True, ordering=True,
        publisher_confirms=True, consumer_groups=True, python_consume=True,
    )

    def __init__(
        self,
        name: str,
        bootstrap_servers: str,
        *,
        group_id: str = "celery-sdk",
        client_config: dict[str, Any] | None = None,
        publish_timeout: float = 10.0,
        producer_factory: Callable[[dict], Any] | None = None,
        consumer_factory: Callable[[dict], Any] | None = None,
    ) -> None:
        super().__init__(name)
        self._base = {"bootstrap.servers": bootstrap_servers, **(client_config or {})}
        self.group_id, self.publish_timeout = group_id, publish_timeout
        self._pf, self._cf = producer_factory, consumer_factory
        self._producer: Any = None
        self._consumer: Any = None
        self._subscribed: set[str] = set()

    # ------------------------------------------------------------------ producer
    def _get_producer(self) -> Any:
        if self._producer is None:
            conf = {**self._base, "enable.idempotence": True, "acks": "all", "compression.type": "lz4"}
            if self._pf:
                self._producer = self._pf(conf)
            else:
                from confluent_kafka import Producer

                self._producer = Producer(conf)
        return self._producer

    def publish(self, envelope: JobEnvelope, destination: str | None = None) -> PublishReceipt:
        topic = destination or envelope.queue
        warnings = self.check_envelope(envelope)
        outcome: dict[str, Any] = {}

        def on_delivery(err: Any, msg: Any) -> None:
            outcome["err"], outcome["msg"] = err, msg

        producer = self._get_producer()
        try:
            producer.produce(
                topic,
                value=envelope.to_json().encode("utf-8"),
                key=(envelope.partition_key or envelope.job_id).encode("utf-8"),
                headers=[("job_id", envelope.job_id.encode()), ("task", envelope.task_name.encode())],
                on_delivery=on_delivery,
            )
            producer.flush(self.publish_timeout)
        except BufferError as exc:  # local queue full: nothing was sent
            raise PublishError("kafka producer queue is full") from exc
        except Exception as exc:  # noqa: BLE001
            raise PublishOutcomeUnknown(f"kafka publish failed: {type(exc).__name__}") from exc
        if "err" not in outcome:
            raise PublishOutcomeUnknown("kafka delivery report not received before timeout")
        if outcome["err"] is not None:
            raise PublishError(f"kafka rejected message: {outcome['err']}")
        msg = outcome["msg"]
        native = f"{msg.topic()}[{msg.partition()}]@{msg.offset()}"
        return PublishReceipt(envelope.job_id, self.name, topic, confirmed=True, native_id=native, warnings=warnings)

    # ------------------------------------------------------------------ consumer
    def _get_consumer(self) -> Any:
        if self._consumer is None:
            conf = {
                **self._base, "group.id": self.group_id,
                "enable.auto.commit": False, "auto.offset.reset": "earliest",
            }
            if self._cf:
                self._consumer = self._cf(conf)
            else:
                from confluent_kafka import Consumer

                self._consumer = Consumer(conf)
        return self._consumer

    def consume(self, destination: str, timeout: float = 1.0) -> Delivery | None:
        consumer = self._get_consumer()
        if destination not in self._subscribed:
            self._subscribed.add(destination)
            consumer.subscribe(sorted(self._subscribed))
        msg = consumer.poll(timeout)
        if msg is None:
            return None
        if msg.error():
            raise PublishError(f"kafka consume error: {msg.error()}")
        try:
            env = JobEnvelope.from_json(msg.value())
        except Exception:
            consumer.commit(message=msg, asynchronous=False)  # skip poison record
            return None

        def ack() -> None:
            consumer.commit(message=msg, asynchronous=False)

        def nack(requeue: bool) -> None:
            if requeue:
                from confluent_kafka import TopicPartition

                consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
            else:
                consumer.commit(message=msg, asynchronous=False)

        return Delivery(env, ack, nack, native=(msg.topic(), msg.partition(), msg.offset()))

    # ------------------------------------------------------------------ admin
    def declare(self, destination: str, partitions: int = 3, replication: int = 1) -> None:
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient(self._base)
        for fut in admin.create_topics([NewTopic(destination, partitions, replication)]).values():
            try:
                fut.result(10)
            except Exception as exc:  # noqa: BLE001
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise

    def health_check(self) -> BrokerHealth:
        started = time.perf_counter()
        try:
            self._get_producer().list_topics(timeout=5)
        except Exception as exc:  # noqa: BLE001
            return BrokerHealth(False, None, type(exc).__name__)
        return BrokerHealth(True, (time.perf_counter() - started) * 1000)

    def close(self) -> None:
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:  # noqa: BLE001
                pass
        if self._producer is not None:
            try:
                self._producer.flush(5)
            except Exception:  # noqa: BLE001
                pass
        self._producer = self._consumer = None
