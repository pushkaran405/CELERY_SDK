"""Adapter contract, capability model and the error taxonomy.

Acknowledgement is *not* universal: RabbitMQ acks, Kafka commits offsets, SQS deletes after
a visibility timeout, BullMQ workers hold locks. :class:`Delivery` hides only the common
"I finished / give it back" decision; everything else stays adapter-specific.
"""
from __future__ import annotations

import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable

from celery_sdk.brokers.envelope import JobEnvelope


class BrokerError(Exception):
    """Base class for broker problems."""


class PublishError(BrokerError):
    """The broker *definitely* did not accept the message (safe to retry or fail over)."""


class PublishOutcomeUnknown(PublishError):
    """Timeout / connection loss after the send: the broker may or may not have the message.

    Retrying on the same broker is safe because ``job_id`` is stable; failing over to a
    *different* broker can duplicate work and is therefore opt-in (see ``BrokerManager``).
    """


class UnsupportedFeature(BrokerError):
    """The job needs something the target broker cannot provide."""


class BrokerUnavailable(BrokerError):
    """The circuit breaker is open or no broker could take the job."""


@dataclass(frozen=True)
class BrokerCapabilities:
    delayed_delivery: bool = False
    max_delay_seconds: float | None = None      # None = unlimited when delayed_delivery
    priority: bool = False
    dead_lettering: bool = False                # broker-native DLQ (SDK DLQ is separate)
    replay: bool = False                        # can re-read old messages (Kafka)
    ordering: bool = False                      # honours partition_key ordering
    publisher_confirms: bool = False
    consumer_groups: bool = False
    python_consume: bool = False                # SDK's NativeWorker can consume from it
    max_message_bytes: int | None = None
    executes_in: str = "python"                 # "python" | "node" | "celery"

    def describe(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass(frozen=True)
class PublishReceipt:
    job_id: str
    broker: str
    destination: str
    confirmed: bool = False
    native_id: str | None = None
    warnings: tuple[str, ...] = ()
    accepted_at: float = field(default_factory=time.time)


@dataclass(frozen=True)
class BrokerHealth:
    ok: bool
    latency_ms: float | None = None
    detail: str = ""


class Delivery:
    """One received message plus the means to settle it. Settle exactly once."""

    def __init__(
        self,
        envelope: JobEnvelope,
        ack: Callable[[], None],
        nack: Callable[[bool], None],
        *,
        redelivered: bool = False,
        native: Any = None,
    ) -> None:
        self.envelope = envelope
        self.redelivered = redelivered
        self.native = native
        self._ack, self._nack = ack, nack
        self.settled = False

    def ack(self) -> None:
        if not self.settled:
            self.settled = True
            self._ack()

    def nack(self, requeue: bool = True) -> None:
        if not self.settled:
            self.settled = True
            self._nack(requeue)


class BrokerAdapter(ABC):
    """Common publish/health surface. Consume is optional (``capabilities.python_consume``)."""

    kind: str = "abstract"
    capabilities: BrokerCapabilities = BrokerCapabilities()

    def __init__(self, name: str) -> None:
        self.name = name

    @abstractmethod
    def publish(self, envelope: JobEnvelope, destination: str | None = None) -> PublishReceipt: ...

    @abstractmethod
    def health_check(self) -> BrokerHealth: ...

    def queue_depth(self, destination: str) -> int | None:
        return None

    def declare(self, destination: str) -> None:
        """Create the queue/topic if the broker needs it. Idempotent."""

    def consume(self, destination: str, timeout: float = 1.0) -> Delivery | None:
        raise UnsupportedFeature(f"{self.kind} adapter cannot be consumed from Python")

    def close(self) -> None:
        """Release connections."""

    # ------------------------------------------------------------------ shared logic
    def check_envelope(self, envelope: JobEnvelope, *, strict: bool = False) -> tuple[str, ...]:
        """Raise on impossible requirements; return warnings for graceful degradations."""
        caps = self.capabilities
        warnings: list[str] = []
        delay = envelope.delay_seconds()
        if delay > 0:
            if not caps.delayed_delivery:
                raise UnsupportedFeature(f"{self.kind} does not support delayed delivery")
            if caps.max_delay_seconds is not None and delay > caps.max_delay_seconds:
                raise UnsupportedFeature(
                    f"{self.kind} supports delays up to {caps.max_delay_seconds:.0f}s, got {delay:.0f}s"
                )
        if envelope.priority.value != 2 and not caps.priority:
            if strict:
                raise UnsupportedFeature(f"{self.kind} has no priority support")
            warnings.append("priority ignored")
        if envelope.partition_key and not caps.ordering:
            if strict:
                raise UnsupportedFeature(f"{self.kind} cannot guarantee per-key ordering")
            warnings.append("ordering not guaranteed")
        return tuple(warnings)

    def __enter__(self) -> "BrokerAdapter":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __repr__(self) -> str:  # never include URLs / secrets
        return f"<{type(self).__name__} name={self.name!r}>"
