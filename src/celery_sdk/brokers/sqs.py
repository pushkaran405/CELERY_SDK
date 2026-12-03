"""AWS SQS adapter (boto3): standard and FIFO queues, long polling, visibility leases."""
from __future__ import annotations

import time
from typing import Any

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

SQS_MAX_BYTES = 256 * 1024
SQS_MAX_DELAY = 900


class SQSAdapter(BrokerAdapter):
    kind = "sqs"
    capabilities = BrokerCapabilities(
        delayed_delivery=True, max_delay_seconds=SQS_MAX_DELAY, priority=False,
        dead_lettering=True, ordering=True, publisher_confirms=True, python_consume=True,
        max_message_bytes=SQS_MAX_BYTES,
    )

    def __init__(
        self,
        name: str,
        *,
        queue_urls: dict[str, str] | None = None,
        queue_url_prefix: str | None = None,
        region: str | None = None,
        visibility_timeout: int = 300,
        client: Any = None,
    ) -> None:
        super().__init__(name)
        self._urls = dict(queue_urls or {})
        self._prefix = queue_url_prefix.rstrip("/") + "/" if queue_url_prefix else None
        self.visibility_timeout = visibility_timeout
        if client is None:
            import boto3

            client = boto3.client("sqs", region_name=region)
        self._client = client

    def _url(self, destination: str) -> str:
        if destination in self._urls:
            return self._urls[destination]
        if self._prefix:
            return self._prefix + destination
        raise PublishError(f"no SQS queue URL configured for {destination!r}")

    def publish(self, envelope: JobEnvelope, destination: str | None = None) -> PublishReceipt:
        dest = destination or envelope.queue
        warnings = self.check_envelope(envelope)
        url = self._url(dest)
        params: dict[str, Any] = {
            "QueueUrl": url,
            "MessageBody": envelope.to_json(max_bytes=SQS_MAX_BYTES),
            "MessageAttributes": {
                "task": {"DataType": "String", "StringValue": envelope.task_name},
                "job_id": {"DataType": "String", "StringValue": envelope.job_id},
            },
        }
        if url.endswith(".fifo"):
            params["MessageGroupId"] = envelope.partition_key or envelope.project_id or "default"
            params["MessageDeduplicationId"] = f"{envelope.job_id}:{envelope.attempt}"
        elif envelope.delay_seconds() > 0:
            params["DelaySeconds"] = int(round(min(envelope.delay_seconds(), SQS_MAX_DELAY)))
        try:
            resp = self._client.send_message(**params)
        except Exception as exc:  # noqa: BLE001
            raise PublishOutcomeUnknown(f"sqs publish failed: {type(exc).__name__}") from exc
        return PublishReceipt(
            envelope.job_id, self.name, dest, confirmed=True, native_id=resp.get("MessageId"), warnings=warnings
        )

    def consume(self, destination: str, timeout: float = 1.0) -> Delivery | None:
        url = self._url(destination)
        resp = self._client.receive_message(
            QueueUrl=url, MaxNumberOfMessages=1, WaitTimeSeconds=min(20, max(0, int(timeout))),
            VisibilityTimeout=self.visibility_timeout, AttributeNames=["ApproximateReceiveCount"],
        )
        messages = resp.get("Messages") or []
        if not messages:
            return None
        msg = messages[0]
        handle = msg["ReceiptHandle"]
        try:
            env = JobEnvelope.from_json(msg["Body"])
        except Exception:
            self._client.change_message_visibility(QueueUrl=url, ReceiptHandle=handle, VisibilityTimeout=0)
            return None  # leaves poison to the queue's redrive policy

        def ack() -> None:
            self._client.delete_message(QueueUrl=url, ReceiptHandle=handle)

        def nack(requeue: bool) -> None:
            if requeue:
                self._client.change_message_visibility(QueueUrl=url, ReceiptHandle=handle, VisibilityTimeout=0)
            else:
                self._client.delete_message(QueueUrl=url, ReceiptHandle=handle)

        received = int(msg.get("Attributes", {}).get("ApproximateReceiveCount", "1"))
        return Delivery(env, ack, nack, redelivered=received > 1)

    def queue_depth(self, destination: str) -> int | None:
        try:
            attrs = self._client.get_queue_attributes(
                QueueUrl=self._url(destination), AttributeNames=["ApproximateNumberOfMessages"]
            )
            return int(attrs["Attributes"]["ApproximateNumberOfMessages"])
        except Exception:  # noqa: BLE001
            return None

    def health_check(self) -> BrokerHealth:
        started = time.perf_counter()
        try:
            self._client.list_queues(MaxResults=1)
        except Exception as exc:  # noqa: BLE001
            return BrokerHealth(False, None, type(exc).__name__)
        return BrokerHealth(True, (time.perf_counter() - started) * 1000)
