"""Transactional outbox: persist the job in the *same DB transaction* as your business write,
then let a relay publish it. Survives broker outages and process crashes.

``SQLiteOutbox`` is complete and dependency-free. For Postgres/MySQL use the same schema
(``SCHEMA`` below) and implement the ``Outbox`` protocol, or call ``enqueue_row`` with your own
cursor inside your transaction.
"""
from __future__ import annotations

import logging
import random
import sqlite3
import threading
import time
from typing import Any, Protocol

from celery_sdk.brokers.base import BrokerError, PublishError, UnsupportedFeature
from celery_sdk.brokers.envelope import JobEnvelope
from celery_sdk.brokers.manager import BrokerManager

_logger = logging.getLogger("celery_sdk.outbox")

SCHEMA = """
CREATE TABLE IF NOT EXISTS sdk_outbox (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL UNIQUE,
  envelope TEXT NOT NULL,
  broker TEXT,
  status TEXT NOT NULL DEFAULT 'pending',      -- pending | sending | sent | dead
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at REAL NOT NULL,
  lease_until REAL,
  last_error TEXT,
  created_at REAL NOT NULL,
  sent_at REAL
);
CREATE INDEX IF NOT EXISTS sdk_outbox_due ON sdk_outbox(status, next_attempt_at);
"""


class Outbox(Protocol):
    def enqueue(self, envelope: JobEnvelope, *, broker: str | None = None) -> None: ...
    def claim(self, limit: int, lease_seconds: float) -> list[tuple[int, JobEnvelope, str | None, int]]: ...
    def mark_sent(self, row_id: int) -> None: ...
    def mark_retry(self, row_id: int, delay: float, error: str) -> None: ...
    def mark_dead(self, row_id: int, error: str) -> None: ...


class SQLiteOutbox:
    def __init__(self, path: str = "outbox.db") -> None:
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript(SCHEMA)
        self._lock = threading.Lock()

    @property
    def connection(self) -> sqlite3.Connection:
        """Share this connection with your business writes to get one atomic transaction."""
        return self._db

    def enqueue(self, envelope: JobEnvelope, *, broker: str | None = None, connection: sqlite3.Connection | None = None) -> None:
        """Insert inside the caller's open transaction when ``connection`` is given.

        Duplicate ``job_id`` is ignored, so re-running a handler cannot double-enqueue.
        """
        conn = connection or self._db
        now = time.time()
        conn.execute(
            "INSERT OR IGNORE INTO sdk_outbox(job_id, envelope, broker, next_attempt_at, created_at) VALUES (?,?,?,?,?)",
            (envelope.job_id, envelope.to_json(), broker, now, now),
        )

    def claim(self, limit: int = 50, lease_seconds: float = 60.0) -> list[tuple[int, JobEnvelope, str | None, int]]:
        now = time.time()
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                rows = self._db.execute(
                    "SELECT id, envelope, broker, attempts FROM sdk_outbox "
                    "WHERE (status='pending' AND next_attempt_at<=?) OR (status='sending' AND lease_until<=?) "
                    "ORDER BY id LIMIT ?",
                    (now, now, limit),
                ).fetchall()
                for row in rows:
                    self._db.execute(
                        "UPDATE sdk_outbox SET status='sending', lease_until=?, attempts=attempts+1 WHERE id=?",
                        (now + lease_seconds, row[0]),
                    )
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                raise
        return [(r[0], JobEnvelope.from_json(r[1]), r[2], r[3] + 1) for r in rows]

    def mark_sent(self, row_id: int) -> None:
        with self._lock:
            self._db.execute("UPDATE sdk_outbox SET status='sent', sent_at=?, lease_until=NULL WHERE id=?", (time.time(), row_id))

    def mark_retry(self, row_id: int, delay: float, error: str) -> None:
        with self._lock:
            self._db.execute(
                "UPDATE sdk_outbox SET status='pending', next_attempt_at=?, lease_until=NULL, last_error=? WHERE id=?",
                (time.time() + delay, error[:500], row_id),
            )

    def mark_dead(self, row_id: int, error: str) -> None:
        with self._lock:
            self._db.execute("UPDATE sdk_outbox SET status='dead', last_error=?, lease_until=NULL WHERE id=?", (error[:500], row_id))

    def counts(self) -> dict[str, int]:
        with self._lock:
            return dict(self._db.execute("SELECT status, COUNT(*) FROM sdk_outbox GROUP BY status").fetchall())

    def purge_sent(self, older_than_seconds: float = 86_400) -> int:
        with self._lock:
            return self._db.execute(
                "DELETE FROM sdk_outbox WHERE status='sent' AND sent_at<?", (time.time() - older_than_seconds,)
            ).rowcount

    def requeue_dead(self) -> int:
        with self._lock:
            return self._db.execute(
                "UPDATE sdk_outbox SET status='pending', attempts=0, next_attempt_at=? WHERE status='dead'", (time.time(),)
            ).rowcount


class OutboxRelay:
    """Publishes pending rows. Run several for HA: leases stop two relays taking one row.

    Duplicates are possible (crash after publish, before ``mark_sent``); the stable ``job_id``
    plus consumer-side idempotency make them harmless.
    """

    def __init__(
        self,
        outbox: Outbox,
        manager: BrokerManager,
        *,
        batch_size: int = 50,
        max_attempts: int = 10,
        backoff_base: float = 1.0,
        backoff_max: float = 300.0,
        lease_seconds: float = 60.0,
    ) -> None:
        self.outbox, self.manager = outbox, manager
        self.batch_size, self.max_attempts = batch_size, max_attempts
        self.backoff_base, self.backoff_max, self.lease_seconds = backoff_base, backoff_max, lease_seconds

    def run_once(self) -> dict[str, int]:
        result = {"sent": 0, "retried": 0, "dead": 0}
        for row_id, envelope, broker, attempts in self.outbox.claim(self.batch_size, self.lease_seconds):
            try:
                self.manager.publish(envelope, broker=broker, allow_failover=True)
            except UnsupportedFeature as exc:  # will never succeed: don't loop on it
                self.outbox.mark_dead(row_id, f"unsupported: {exc}")
                result["dead"] += 1
            except BrokerError as exc:
                if attempts >= self.max_attempts:
                    self.outbox.mark_dead(row_id, f"gave up after {attempts} attempts: {exc}")
                    result["dead"] += 1
                else:
                    delay = min(self.backoff_max, self.backoff_base * 2 ** (attempts - 1))
                    self.outbox.mark_retry(row_id, delay * random.uniform(0.5, 1.0), str(exc))
                    result["retried"] += 1
            else:
                self.outbox.mark_sent(row_id)
                result["sent"] += 1
        return result

    def run_forever(self, stop: threading.Event, idle_sleep: float = 0.5) -> None:
        while not stop.is_set():
            try:
                done = self.run_once()
            except Exception:  # noqa: BLE001
                _logger.exception("outbox relay iteration failed")
                done = {"sent": 0}
            if not done["sent"]:
                stop.wait(idle_sleep)
