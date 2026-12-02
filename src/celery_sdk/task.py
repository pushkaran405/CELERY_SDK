"""Base task class: bounded retry defaults, safe logging, DLQ and idempotency."""
from __future__ import annotations

import logging
from typing import Any, Callable

from celery import Task

from celery_sdk import logs
from celery_sdk.dlq import build_record
from celery_sdk.idempotency import ACQUIRED, DONE
from celery_sdk.retry import TransientError
from celery_sdk.signals import CORRELATION_HEADER

_logger = logging.getLogger("celery_sdk.task")

DUPLICATE_RESULT = {"status": "duplicate_skipped"}


class SDKTask(Task):
    """Base task with bounded defaults for explicit Celery retries.

    ``sdk_dlq`` and ``sdk_idempotency_key`` are set per task by ``SDK.task``. Task
    arguments are never written to logs.
    """

    abstract = True
    max_retries = 3
    default_retry_delay = 60

    sdk_dlq: bool = True
    sdk_idempotency_key: Callable[..., str] | None = None
    sdk_lock_retry_seconds: int = 30

    # ------------------------------------------------------------------ execution
    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        key_fn = self.sdk_idempotency_key
        sdk = getattr(self.app, "sdk", None)
        if key_fn is None or sdk is None:
            return super().__call__(*args, **kwargs)

        store = sdk.idempotency_store
        if store is None:
            raise RuntimeError(
                "idempotency_key requires Redis state: set CELERY_SDK_STATE_REDIS_URL "
                "(or use a Redis broker)"
            )
        key = f"{self.name}:{key_fn(*args, **kwargs)}"
        state = store.begin(key)
        if state == DONE:
            _logger.info(
                "Duplicate task skipped",
                extra={"task_name": self.name, "task_id": self.request.id},
            )
            return dict(DUPLICATE_RESULT)
        if state != ACQUIRED:
            raise self.retry(
                exc=TransientError("another worker holds this idempotency key"),
                countdown=self.sdk_lock_retry_seconds,
                max_retries=10,
            )
        try:
            result = super().__call__(*args, **kwargs)
        except BaseException:
            store.release(key)
            raise
        store.complete(key)
        return result

    # ------------------------------------------------------------------ lifecycle hooks
    def on_retry(self, exc, task_id, args, kwargs, einfo) -> None:  # noqa: ANN001
        _logger.warning(
            "Celery task retry scheduled",
            extra={
                "task_name": self.name,
                "task_id": task_id,
                "exception_type": type(exc).__name__,
                "retries": getattr(self.request, "retries", None),
            },
        )
        super().on_retry(exc, task_id, args, kwargs, einfo)

    def on_failure(self, exc, task_id, args, kwargs, einfo) -> None:  # noqa: ANN001
        _logger.error(
            "Celery task failed",
            extra={
                "task_name": self.name,
                "task_id": task_id,
                "exception_type": type(exc).__name__,
            },
        )
        self._dead_letter(exc, task_id, args, kwargs)
        super().on_failure(exc, task_id, args, kwargs, einfo)

    def _dead_letter(self, exc: BaseException, task_id: str, args: Any, kwargs: Any) -> None:
        sdk = getattr(self.app, "sdk", None)
        if sdk is None or not self.sdk_dlq:
            return
        try:
            delivery = getattr(self.request, "delivery_info", None) or {}
            record = build_record(
                project=sdk.config.namespace,
                task_name=self.name,
                task_id=task_id,
                queue=delivery.get("routing_key") or getattr(self, "queue", None),
                exc=exc,
                retries=getattr(self.request, "retries", 0) or 0,
                args=args,
                kwargs=kwargs,
                include_payload=sdk.config.dlq_include_payload,
                redact_keys=sdk.config.dlq_redact_keys,
                correlation_id=getattr(self.request, CORRELATION_HEADER, None)
                or logs.get_correlation_id(),
            )
            sdk.dlq_sink.publish(record)
            try:
                from celery_sdk import metrics

                metrics.record_dead_letter(sdk.config.namespace, self.name)
            except Exception:  # noqa: BLE001 - metrics are optional
                pass
        except Exception:  # noqa: BLE001 - dead-lettering must never mask the real failure
            _logger.exception("Failed to dead-letter task", extra={"task_name": self.name})
