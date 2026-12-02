"""Celery signal wiring: correlation IDs, publish timestamps, worker context.

Installed once per process; safe to call repeatedly.
"""
from __future__ import annotations

import threading
import time
from typing import Any

from celery import signals

from celery_sdk import logs

CORRELATION_HEADER = "sdk_correlation_id"
PUBLISHED_AT_HEADER = "sdk_published_at"

_installed = False
_lock = threading.Lock()
_tokens: dict[str, Any] = {}


def _before_publish(sender: Any = None, headers: dict | None = None, **_: Any) -> None:
    if headers is None:
        return
    headers.setdefault(CORRELATION_HEADER, logs.get_correlation_id() or logs.new_correlation_id())
    headers.setdefault(PUBLISHED_AT_HEADER, time.time())


def _task_prerun(task_id: str | None = None, task: Any = None, **_: Any) -> None:
    request = getattr(task, "request", None)
    correlation = getattr(request, CORRELATION_HEADER, None) if request is not None else None
    _tokens[task_id or ""] = logs.set_correlation_id(correlation or logs.new_correlation_id())


def _task_postrun(task_id: str | None = None, **_: Any) -> None:
    token = _tokens.pop(task_id or "", None)
    if token is not None:
        try:
            logs.reset_correlation_id(token)
        except ValueError:  # token created in a different context
            logs.set_correlation_id(None)


def install_signals() -> None:
    global _installed
    with _lock:
        if _installed:
            return
        signals.before_task_publish.connect(_before_publish, weak=False)
        signals.task_prerun.connect(_task_prerun, weak=False)
        signals.task_postrun.connect(_task_postrun, weak=False)
        _installed = True
