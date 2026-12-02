"""Broker-independent priority levels.

Redis and RabbitMQ disagree on direction: on Redis a *lower* number is served
first, on RabbitMQ a *higher* number is served first (and the queue needs
``x-max-priority``). Callers use :class:`Priority`; the SDK maps it to the value
the active transport understands.
"""
from __future__ import annotations

from enum import IntEnum
from typing import Union


class Priority(IntEnum):
    """Semantic priority. Lower value == more urgent."""

    CRITICAL = 0
    HIGH = 1
    NORMAL = 2
    LOW = 3


#: Priority steps used by the Redis transport (kombu supports 4 steps by default).
REDIS_PRIORITY_STEPS = (0, 3, 6, 9)
#: Highest priority value declared on RabbitMQ queues.
AMQP_MAX_PRIORITY = 9

_REDIS_MAP = {
    Priority.CRITICAL: 0,
    Priority.HIGH: 3,
    Priority.NORMAL: 6,
    Priority.LOW: 9,
}
_AMQP_MAP = {
    Priority.CRITICAL: 9,
    Priority.HIGH: 6,
    Priority.NORMAL: 3,
    Priority.LOW: 0,
}

PriorityLike = Union[Priority, str, int]


def parse_priority(value: PriorityLike) -> Priority:
    """Accept a :class:`Priority`, its name (any case) or its integer value."""
    if isinstance(value, Priority):
        return value
    if isinstance(value, bool):
        raise ValueError(f"invalid priority: {value!r}")
    if isinstance(value, int):
        try:
            return Priority(value)
        except ValueError as exc:
            raise ValueError(f"invalid priority: {value!r}") from exc
    if isinstance(value, str):
        try:
            return Priority[value.strip().upper()]
        except KeyError as exc:
            raise ValueError(f"invalid priority: {value!r}") from exc
    raise ValueError(f"invalid priority: {value!r}")


def broker_priority(level: PriorityLike, transport: str) -> int | None:
    """Map a semantic priority to the transport's native priority value.

    Returns ``None`` for transports without priority support.
    """
    level = parse_priority(level)
    if transport == "redis":
        return _REDIS_MAP[level]
    if transport == "amqp":
        return _AMQP_MAP[level]
    return None
