"""Redis / RabbitMQ through Celery: the existing, battle-tested execution path.

Publishes the canonical envelope as a normal Celery task message (``task_id == job_id``),
so Celery workers, the topology validator, the DLQ and Flower keep working unchanged.
"""
from __future__ import annotations

import time
from typing import Any

from celery import Celery

from celery_sdk._conf import build_conf
from celery_sdk.brokers.base import (
    BrokerAdapter,
    BrokerCapabilities,
    BrokerHealth,
    PublishError,
    PublishOutcomeUnknown,
    PublishReceipt,
)
from celery_sdk.brokers.envelope import JobEnvelope
from celery_sdk.config import CelerySDKConfig
from celery_sdk.priority import broker_priority


class CeleryAdapter(BrokerAdapter):
    kind = "celery"
    capabilities = BrokerCapabilities(
        delayed_delivery=True, priority=True, publisher_confirms=False,
        python_consume=False, executes_in="celery",
    )

    def __init__(self, name: str, config: CelerySDKConfig, *, app: Celery | None = None) -> None:
        super().__init__(name)
        self.config = config
        if app is None:
            app = Celery(f"celery_sdk.adapter.{name}")
            app.conf.update(build_conf(config, worker=False))
            app.conf.broker_url = config.broker_url
            if config.result_backend:
                app.conf.result_backend = config.result_backend
        self.app = app

    def publish(self, envelope: JobEnvelope, destination: str | None = None) -> PublishReceipt:
        dest = destination or envelope.queue
        warnings = self.check_envelope(envelope)
        options: dict[str, Any] = {"queue": dest, "task_id": envelope.job_id}
        native = broker_priority(envelope.priority, self.config.transport)
        if native is not None:
            options["priority"] = native
        if envelope.not_before:
            options["eta"] = envelope.not_before
        if envelope.expires_at:
            options["expires"] = envelope.expires_at - time.time()
        headers = dict(envelope.headers)
        if envelope.correlation_id:
            headers["sdk_correlation_id"] = envelope.correlation_id
        try:
            self.app.send_task(
                envelope.task_name, args=list(envelope.args), kwargs=envelope.kwargs,
                headers=headers or None, **options,
            )
        except Exception as exc:  # kombu raises many types; after retries the outcome is unknown
            raise PublishOutcomeUnknown(f"celery publish to {dest!r} failed: {type(exc).__name__}") from exc
        return PublishReceipt(envelope.job_id, self.name, dest, native_id=envelope.job_id, warnings=warnings)

    def health_check(self) -> BrokerHealth:
        started = time.perf_counter()
        try:
            conn = self.app.connection_for_read()
            try:
                conn.connect()
            finally:
                conn.release()
        except Exception as exc:  # noqa: BLE001
            return BrokerHealth(False, None, type(exc).__name__)
        return BrokerHealth(True, (time.perf_counter() - started) * 1000)

    def queue_depth(self, destination: str) -> int | None:
        if self.config.transport != "redis":
            return None
        from celery_sdk.metrics import queue_depth

        try:
            with self.app.connection_for_read() as conn:
                return queue_depth(conn.default_channel.client, destination, self.config.key_prefix)
        except Exception:  # noqa: BLE001
            return None

    def close(self) -> None:
        self.app.close()
