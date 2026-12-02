"""Prometheus metrics: task outcomes, durations, queue wait and queue depth.

Prefork workers run tasks in child processes, so counters must use Prometheus
multiprocess mode. ``celery-sdk worker --metrics-port`` sets ``PROMETHEUS_MULTIPROC_DIR``
before this module imports ``prometheus_client``.
"""
from __future__ import annotations

import logging
import os
import time
from typing import Any

from celery import signals

from celery_sdk.signals import PUBLISHED_AT_HEADER

_logger = logging.getLogger("celery_sdk.metrics")
_installed = False
_starts: dict[str, float] = {}

_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600)
_WAIT_BUCKETS = (0.01, 0.05, 0.1, 0.5, 1, 5, 15, 30, 60, 300, 900, 3600)


def _prom() -> Any:
    try:
        import prometheus_client
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError("metrics need the 'metrics' extra: pip install celery-sdk[metrics]") from exc
    return prometheus_client


class _Metrics:
    def __init__(self) -> None:
        prom = _prom()
        self.tasks = prom.Counter(
            "celery_sdk_task_total", "Task outcomes", ["project", "task", "queue", "state"]
        )
        self.duration = prom.Histogram(
            "celery_sdk_task_duration_seconds", "Task run time", ["project", "task", "queue"], buckets=_BUCKETS
        )
        self.wait = prom.Histogram(
            "celery_sdk_task_queue_wait_seconds",
            "Time between publish and start of execution",
            ["project", "task", "queue"],
            buckets=_WAIT_BUCKETS,
        )
        self.dlq = prom.Counter("celery_sdk_task_dead_lettered_total", "Tasks dead-lettered", ["project", "task"])


_metrics: _Metrics | None = None


def _queue_of(task: Any) -> str:
    request = getattr(task, "request", None)
    delivery = getattr(request, "delivery_info", None) or {}
    return str(delivery.get("routing_key") or getattr(task, "queue", None) or "unknown")


def install_task_metrics(project: str) -> None:
    """Connect Celery signals to the metrics. Idempotent."""
    global _installed, _metrics
    if _installed:
        return
    _metrics = _Metrics()
    metrics = _metrics

    def prerun(task_id: str | None = None, task: Any = None, **_: Any) -> None:
        _starts[task_id or ""] = time.monotonic()
        published = getattr(getattr(task, "request", None), PUBLISHED_AT_HEADER, None)
        if published:
            metrics.wait.labels(project, task.name, _queue_of(task)).observe(max(0.0, time.time() - published))

    def postrun(task_id: str | None = None, task: Any = None, state: str | None = None, **_: Any) -> None:
        started = _starts.pop(task_id or "", None)
        queue = _queue_of(task)
        if started is not None:
            metrics.duration.labels(project, task.name, queue).observe(time.monotonic() - started)
        metrics.tasks.labels(project, task.name, queue, (state or "unknown").lower()).inc()

    signals.task_prerun.connect(prerun, weak=False)
    signals.task_postrun.connect(postrun, weak=False)
    _installed = True


def record_dead_letter(project: str, task: str) -> None:
    if _metrics is not None:
        _metrics.dlq.labels(project, task).inc()


def queue_keys(queue: str, key_prefix: str = "", sep: str = "\x06\x16", steps: tuple[int, ...] = (0, 3, 6, 9)) -> list[str]:
    """Redis list keys holding messages for ``queue`` (one per priority step)."""
    keys = [f"{key_prefix}{queue}"]
    keys += [f"{key_prefix}{queue}{sep}{step}" for step in steps if step]
    return keys


def queue_depth(client: Any, queue: str, key_prefix: str = "") -> int:
    return int(sum(client.llen(k) for k in queue_keys(queue, key_prefix)))


class QueueDepthCollector:
    """Evaluated at scrape time in the exporter process."""

    def __init__(self, client: Any, project: str, queues: list[str], key_prefix: str = "") -> None:
        self._client, self._project, self._queues, self._prefix = client, project, queues, key_prefix

    def collect(self) -> Any:
        from prometheus_client.core import GaugeMetricFamily

        gauge = GaugeMetricFamily("celery_sdk_queue_depth", "Messages waiting in a queue", labels=["project", "queue"])
        for queue in self._queues:
            try:
                gauge.add_metric([self._project, queue], queue_depth(self._client, queue, self._prefix))
            except Exception:  # noqa: BLE001 - never fail a scrape because Redis blipped
                _logger.warning("could not read queue depth", extra={"queue": queue})
        yield gauge


def start_metrics_server(port: int, collectors: list[Any] | None = None) -> None:
    """Expose ``/metrics``; aggregates child processes when multiprocess mode is on."""
    prom = _prom()
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        from prometheus_client import multiprocess

        registry = prom.CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
    else:
        registry = prom.REGISTRY
    for collector in collectors or []:
        registry.register(collector)
    prom.start_http_server(port, registry=registry)
    _logger.info("metrics server started", extra={"port": port})
