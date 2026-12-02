"""Container liveness for workers (file heartbeat) and a broker/state self-check."""
from __future__ import annotations

import logging
import os
import time
from pathlib import Path
from typing import Any

from celery import signals

_logger = logging.getLogger("celery_sdk.health")
_installed = False


def touch_health_file(path: str) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(str(time.time()), encoding="utf-8")


def health_file_age(path: str) -> float | None:
    """Seconds since the file was last touched, or ``None`` when missing/unreadable."""
    try:
        return max(0.0, time.time() - float(Path(path).read_text(encoding="utf-8")))
    except (OSError, ValueError):
        return None


def check_health_file(path: str, max_age_seconds: float) -> bool:
    age = health_file_age(path)
    return age is not None and age <= max_age_seconds


def install_worker_heartbeat(path: str) -> None:
    """Touch ``path`` on worker start and on every worker heartbeat."""
    global _installed
    if _installed:
        return

    def _touch(**_: Any) -> None:
        try:
            touch_health_file(path)
        except OSError:
            _logger.warning("could not write health file", extra={"path": path})

    signals.worker_ready.connect(_touch, weak=False)
    signals.heartbeat_sent.connect(_touch, weak=False)
    _installed = True


def remove_health_file(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass
