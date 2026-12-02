"""Uniform result envelope for 'queue it, then poll it' endpoints."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from celery import Celery
from celery.result import AsyncResult

#: Celery state -> platform state
_STATE_MAP = {
    "PENDING": "queued",
    "RECEIVED": "queued",
    "STARTED": "running",
    "RETRY": "retrying",
    "SUCCESS": "succeeded",
    "FAILURE": "failed",
    "REVOKED": "cancelled",
    "REJECTED": "failed",
    "IGNORED": "succeeded",
}


@dataclass(frozen=True)
class TaskStatus:
    task_id: str
    state: str  # queued | running | retrying | succeeded | failed | cancelled
    celery_state: str
    ready: bool
    result: Any = None
    error_type: str | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def get_status(app: Celery, task_id: str, *, include_error_detail: bool = False) -> TaskStatus:
    """Read a task's state. ``error`` text is withheld unless ``include_error_detail``.

    Note: ``queued`` also covers unknown IDs and expired results (Celery cannot tell them apart).
    """
    result = AsyncResult(task_id, app=app)
    celery_state = result.state
    state = _STATE_MAP.get(celery_state, "running")
    payload: Any = None
    error_type = error = None
    if celery_state == "SUCCESS":
        payload = result.result
    elif celery_state == "FAILURE":
        exc = result.result
        error_type = type(exc).__name__
        error = str(exc) if include_error_detail else None
    return TaskStatus(
        task_id=task_id,
        state=state,
        celery_state=celery_state,
        ready=result.ready(),
        result=payload,
        error_type=error_type,
        error=error,
    )
