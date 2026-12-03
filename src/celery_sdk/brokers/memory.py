"""In-process broker with full semantics (priority, delay, leases, redelivery).

Used for unit tests and local development; also the reference implementation every other
adapter is compared against.
"""
from __future__ import annotations

import heapq
import itertools
import threading
import time
from dataclasses import dataclass, field
from typing import Callable

from celery_sdk.brokers.base import (
    BrokerAdapter,
    BrokerCapabilities,
    BrokerHealth,
    Delivery,
    PublishReceipt,
)
from celery_sdk.brokers.envelope import JobEnvelope


@dataclass(order=True)
class _Item:
    ready_at: float
    priority: int
    seq: int
    envelope: JobEnvelope = field(compare=False)
    deliveries: int = field(default=0, compare=False)


class MemoryBroker(BrokerAdapter):
    kind = "memory"
    capabilities = BrokerCapabilities(
        delayed_delivery=True, priority=True, ordering=True, publisher_confirms=True,
        python_consume=True, dead_lettering=False,
    )

    def __init__(
        self,
        name: str = "memory",
        *,
        lease_seconds: float = 60.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        super().__init__(name)
        self.lease_seconds = lease_seconds
        self._clock = clock
        self._queues: dict[str, list[_Item]] = {}
        self._inflight: dict[str, dict[int, tuple[_Item, float]]] = {}
        self._seq = itertools.count()
        self._cond = threading.Condition()
        self.published: list[JobEnvelope] = []
        self.fail_next: Exception | None = None  # test hook

    def publish(self, envelope: JobEnvelope, destination: str | None = None) -> PublishReceipt:
        dest = destination or envelope.queue
        warnings = self.check_envelope(envelope)
        with self._cond:
            if self.fail_next is not None:
                exc, self.fail_next = self.fail_next, None
                raise exc
            item = _Item(
                ready_at=envelope.not_before or 0.0,
                priority=envelope.priority.value,
                seq=next(self._seq),
                envelope=envelope,
            )
            heapq.heappush(self._queues.setdefault(dest, []), item)
            self.published.append(envelope)
            self._cond.notify_all()
        return PublishReceipt(envelope.job_id, self.name, dest, confirmed=True, warnings=warnings)

    def _reclaim(self, dest: str) -> None:
        now = self._clock()
        inflight = self._inflight.get(dest, {})
        for seq, (item, deadline) in list(inflight.items()):
            if deadline <= now:
                del inflight[seq]
                item.ready_at = 0.0
                heapq.heappush(self._queues.setdefault(dest, []), item)

    def _pop_ready(self, dest: str) -> _Item | None:
        self._reclaim(dest)
        heap = self._queues.get(dest, [])
        now = self._clock()
        # Delayed items sort by ready_at first; scan for the best *due* item.
        due = [i for i in heap if i.ready_at <= now]
        if not due:
            return None
        best = min(due, key=lambda i: (i.priority, i.seq))
        heap.remove(best)
        heapq.heapify(heap)
        return best

    def consume(self, destination: str, timeout: float = 1.0) -> Delivery | None:
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                item = self._pop_ready(destination)
                if item is not None:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._cond.wait(min(remaining, 0.05))
            item.deliveries += 1
            self._inflight.setdefault(destination, {})[item.seq] = (item, self._clock() + self.lease_seconds)

        def ack() -> None:
            with self._cond:
                self._inflight.get(destination, {}).pop(item.seq, None)

        def nack(requeue: bool) -> None:
            with self._cond:
                self._inflight.get(destination, {}).pop(item.seq, None)
                if requeue:
                    item.ready_at = 0.0
                    heapq.heappush(self._queues.setdefault(destination, []), item)
                    self._cond.notify_all()

        return Delivery(item.envelope, ack, nack, redelivered=item.deliveries > 1)

    def queue_depth(self, destination: str) -> int:
        with self._cond:
            self._reclaim(destination)
            return len(self._queues.get(destination, []))

    def inflight(self, destination: str) -> int:
        with self._cond:
            return len(self._inflight.get(destination, {}))

    def health_check(self) -> BrokerHealth:
        return BrokerHealth(True, 0.0, "in-process")
