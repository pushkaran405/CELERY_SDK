"""Pluggable key/value state (dedupe, idempotency) independent of the task broker.

A RabbitMQ or Kafka deployment no longer needs Redis just to get idempotency: use
``SQLiteStateStore`` (single node) or ``RedisStateStore`` (shared).
"""
from __future__ import annotations

import sqlite3
import threading
import time
from typing import Any, Callable, Protocol


class StateStore(Protocol):
    def set_nx(self, key: str, value: str, ttl: float) -> bool: ...
    def get(self, key: str) -> str | None: ...
    def set(self, key: str, value: str, ttl: float) -> None: ...
    def delete(self, key: str) -> None: ...


class MemoryStateStore:
    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._data: dict[str, tuple[str, float]] = {}
        self._lock = threading.Lock()
        self._clock = clock

    def _live(self, key: str) -> str | None:
        item = self._data.get(key)
        if item is None:
            return None
        if item[1] <= self._clock():
            del self._data[key]
            return None
        return item[0]

    def set_nx(self, key: str, value: str, ttl: float) -> bool:
        with self._lock:
            if self._live(key) is not None:
                return False
            self._data[key] = (value, self._clock() + ttl)
            return True

    def get(self, key: str) -> str | None:
        with self._lock:
            return self._live(key)

    def set(self, key: str, value: str, ttl: float) -> None:
        with self._lock:
            self._data[key] = (value, self._clock() + ttl)

    def delete(self, key: str) -> None:
        with self._lock:
            self._data.pop(key, None)


class RedisStateStore:
    def __init__(self, client: Any, prefix: str = "celery_sdk:state:") -> None:
        self._c, self._p = client, prefix

    def set_nx(self, key: str, value: str, ttl: float) -> bool:
        return bool(self._c.set(self._p + key, value, nx=True, px=int(ttl * 1000)))

    def get(self, key: str) -> str | None:
        value = self._c.get(self._p + key)
        return value.decode() if isinstance(value, bytes) else value

    def set(self, key: str, value: str, ttl: float) -> None:
        self._c.set(self._p + key, value, px=int(ttl * 1000))

    def delete(self, key: str) -> None:
        self._c.delete(self._p + key)


class SQLiteStateStore:
    """Durable single-node store; safe across processes on one host."""

    def __init__(self, path: str, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS sdk_state (k TEXT PRIMARY KEY, v TEXT NOT NULL, exp REAL NOT NULL)"
        )

    def set_nx(self, key: str, value: str, ttl: float) -> bool:
        now = self._clock()
        with self._lock:
            self._db.execute("DELETE FROM sdk_state WHERE k=? AND exp<=?", (key, now))
            cur = self._db.execute(
                "INSERT OR IGNORE INTO sdk_state(k,v,exp) VALUES (?,?,?)", (key, value, now + ttl)
            )
            return cur.rowcount == 1

    def get(self, key: str) -> str | None:
        with self._lock:
            row = self._db.execute("SELECT v FROM sdk_state WHERE k=? AND exp>?", (key, self._clock())).fetchone()
        return row[0] if row else None

    def set(self, key: str, value: str, ttl: float) -> None:
        with self._lock:
            self._db.execute(
                "INSERT OR REPLACE INTO sdk_state(k,v,exp) VALUES (?,?,?)", (key, value, self._clock() + ttl)
            )

    def delete(self, key: str) -> None:
        with self._lock:
            self._db.execute("DELETE FROM sdk_state WHERE k=?", (key,))


class Idempotency:
    """running -> done guard over any :class:`StateStore` (mirrors the Redis ``IdempotencyStore``)."""

    ACQUIRED, DONE, RUNNING = "acquired", "done", "running"

    def __init__(self, store: StateStore, lock_seconds: float = 900, done_seconds: float = 86_400) -> None:
        self._s, self._lock_s, self._done_s = store, lock_seconds, done_seconds

    def begin(self, key: str) -> str:
        k = f"idem:{key}"
        for _ in range(2):
            if self._s.set_nx(k, "running", self._lock_s):
                return self.ACQUIRED
            state = self._s.get(k)
            if state == "done":
                return self.DONE
            if state == "running":
                return self.RUNNING
        return self.RUNNING

    def complete(self, key: str) -> None:
        self._s.set(f"idem:{key}", "done", self._done_s)

    def release(self, key: str) -> None:
        self._s.delete(f"idem:{key}")
