"""BullMQ through a small Node.js bridge (see ``bridge/bullmq-bridge``).

BullMQ owns its Redis data model, so Python never touches its keys. The bridge calls the
public BullMQ API; ``job_id`` becomes the BullMQ ``jobId``, which BullMQ itself uses to drop
duplicate adds - a free safety net for ambiguous publishes. Jobs execute in Node workers.
"""
from __future__ import annotations

import json
import socket
import time
import urllib.error
import urllib.request
from typing import Any, Callable

from celery_sdk.brokers.base import (
    BrokerAdapter,
    BrokerCapabilities,
    BrokerHealth,
    PublishError,
    PublishOutcomeUnknown,
    PublishReceipt,
)
from celery_sdk.brokers.envelope import JobEnvelope

# BullMQ: 1 is the highest priority.
_BULL_PRIORITY = {0: 1, 1: 5, 2: 10, 3: 20}


class BullMQBridgeAdapter(BrokerAdapter):
    kind = "bullmq"
    capabilities = BrokerCapabilities(
        delayed_delivery=True, priority=True, dead_lettering=False, ordering=False,
        publisher_confirms=True, python_consume=False, executes_in="node",
    )

    def __init__(
        self,
        name: str,
        endpoint: str,
        *,
        token: str | None = None,
        timeout: float = 5.0,
        opener: Callable[[urllib.request.Request, float], Any] | None = None,
    ) -> None:
        super().__init__(name)
        self._endpoint = endpoint.rstrip("/")
        self._token, self._timeout = token, timeout
        self._open = opener or (lambda req, t: urllib.request.urlopen(req, timeout=t))

    def _request(self, method: str, path: str, body: dict | None = None) -> tuple[int, Any]:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self._endpoint + path, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if self._token:
            req.add_header("Authorization", f"Bearer {self._token}")
        try:
            with self._open(req, self._timeout) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            return exc.code, {}

    def publish(self, envelope: JobEnvelope, destination: str | None = None) -> PublishReceipt:
        dest = destination or envelope.queue
        warnings = self.check_envelope(envelope)
        body = {
            "queue": dest,
            "name": envelope.task_name,
            "jobId": envelope.job_id,
            "data": envelope.to_dict(),
            "opts": {
                "priority": _BULL_PRIORITY[envelope.priority.value],
                "delay": int(envelope.delay_seconds() * 1000),
            },
        }
        try:
            status, payload = self._request("POST", "/v1/jobs", body)
        except (socket.timeout, TimeoutError, urllib.error.URLError, ConnectionError, OSError) as exc:
            raise PublishOutcomeUnknown(f"bullmq bridge unreachable: {type(exc).__name__}") from exc
        if 200 <= status < 300:
            return PublishReceipt(
                envelope.job_id, self.name, dest, confirmed=True,
                native_id=str(payload.get("id", envelope.job_id)), warnings=warnings,
            )
        if status >= 500:  # bridge may have added the job before failing
            raise PublishOutcomeUnknown(f"bullmq bridge returned {status}")
        raise PublishError(f"bullmq bridge rejected job: HTTP {status}")

    def job_state(self, destination: str, job_id: str) -> dict[str, Any] | None:
        status, payload = self._request("GET", f"/v1/queues/{destination}/jobs/{job_id}")
        return payload if status == 200 else None

    def queue_depth(self, destination: str) -> int | None:
        try:
            status, payload = self._request("GET", f"/v1/queues/{destination}")
        except Exception:  # noqa: BLE001
            return None
        if status != 200:
            return None
        return int(payload.get("waiting", 0)) + int(payload.get("delayed", 0)) + int(payload.get("prioritized", 0))

    def health_check(self) -> BrokerHealth:
        started = time.perf_counter()
        try:
            status, _ = self._request("GET", "/v1/health")
        except Exception as exc:  # noqa: BLE001
            return BrokerHealth(False, None, type(exc).__name__)
        return BrokerHealth(status == 200, (time.perf_counter() - started) * 1000, "" if status == 200 else f"HTTP {status}")
