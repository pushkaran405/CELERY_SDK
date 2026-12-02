"""Retry policies for tasks.

Only *transient* infrastructure failures should be retried. A validation or
domain error fails identically every time, so retrying it just burns capacity;
such errors should be returned as a result or raised and dead-lettered.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class TransientError(Exception):
    """Raise (or wrap) failures that are worth retrying: network blips, locks, 503s."""


#: Exceptions retried by :meth:`Retry.transient` unless overridden.
DEFAULT_TRANSIENT: tuple[type[BaseException], ...] = (
    TransientError,
    ConnectionError,
    TimeoutError,
)


@dataclass(frozen=True)
class Retry:
    """Declarative retry policy, converted to Celery task options."""

    autoretry_for: tuple[type[BaseException], ...] = ()
    max_retries: int = 3
    backoff: bool = True
    backoff_max: int = 60
    jitter: bool = True
    default_delay: int = 60

    def __post_init__(self) -> None:
        if type(self.max_retries) is not int or self.max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        if type(self.backoff_max) is not int or self.backoff_max <= 0:
            raise ValueError("backoff_max must be a positive integer")
        if type(self.default_delay) is not int or self.default_delay < 0:
            raise ValueError("default_delay must be a non-negative integer")

    @classmethod
    def none(cls) -> "Retry":
        """No automatic retries and no explicit ``self.retry()`` budget."""
        return cls(autoretry_for=(), max_retries=0)

    @classmethod
    def manual(cls, max_retries: int = 3, delay: int = 60) -> "Retry":
        """Only explicit ``self.retry()`` calls, bounded by ``max_retries``."""
        return cls(autoretry_for=(), max_retries=max_retries, default_delay=delay)

    @classmethod
    def transient(
        cls,
        *exceptions: type[BaseException],
        max_retries: int = 3,
        backoff_max: int = 60,
        jitter: bool = True,
    ) -> "Retry":
        """Exponential backoff with jitter for transient failures."""
        return cls(
            autoretry_for=tuple(exceptions) or DEFAULT_TRANSIENT,
            max_retries=max_retries,
            backoff=True,
            backoff_max=backoff_max,
            jitter=jitter,
        )

    def to_celery_options(self) -> dict[str, Any]:
        options: dict[str, Any] = {
            "max_retries": self.max_retries,
            "default_retry_delay": self.default_delay,
        }
        if self.autoretry_for and self.max_retries > 0:
            options.update(
                autoretry_for=self.autoretry_for,
                retry_backoff=self.backoff,
                retry_backoff_max=self.backoff_max,
                retry_jitter=self.jitter,
            )
        return options

    def describe(self) -> dict[str, Any]:
        return {
            "max_retries": self.max_retries,
            "autoretry_for": [e.__name__ for e in self.autoretry_for],
            "backoff_max": self.backoff_max,
        }
