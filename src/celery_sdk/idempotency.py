"""Redis-backed idempotency guard for late-acked or retried tasks."""
from __future__ import annotations

from typing import Any

ACQUIRED = "acquired"
DONE = "done"
RUNNING = "running"


class IdempotencyStore:
    """Two-state marker per key: ``running`` (short lock) then ``done`` (long TTL)."""

    def __init__(self, client: Any, prefix: str, lock_seconds: int, done_seconds: int) -> None:
        self._client = client
        self._prefix = prefix
        self._lock_seconds = lock_seconds
        self._done_seconds = done_seconds

    def _key(self, key: str) -> str:
        return f"{self._prefix}celery_sdk:idem:{key}"

    def begin(self, key: str) -> str:
        full = self._key(key)
        for _ in range(2):
            if self._client.set(full, RUNNING, nx=True, ex=self._lock_seconds):
                return ACQUIRED
            state = self._client.get(full)
            if state == DONE:
                return DONE
            if state == RUNNING:
                return RUNNING
            # Key expired between SET NX and GET: try to acquire once more.
        return RUNNING

    def complete(self, key: str) -> None:
        self._client.set(self._key(key), DONE, ex=self._done_seconds)

    def release(self, key: str) -> None:
        self._client.delete(self._key(key))
