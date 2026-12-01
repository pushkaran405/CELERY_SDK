import logging

from celery import Task


_logger = logging.getLogger("celery_sdk.task")


class SDKTask(Task):
    """Base task with bounded defaults for explicit Celery retries."""

    abstract = True
    max_retries = 3
    default_retry_delay = 60

    def on_retry(self, exc, task_id, args, kwargs, einfo) -> None:
        _logger.warning(
            "Celery task retry scheduled",
            extra={
                "task_name": self.name,
                "task_id": task_id,
                "exception_type": type(exc).__name__,
            },
        )
        super().on_retry(exc, task_id, args, kwargs, einfo)

    def on_failure(self, exc, task_id, args, kwargs, einfo) -> None:
        _logger.error(
            "Celery task failed",
            extra={
                "task_name": self.name,
                "task_id": task_id,
                "exception_type": type(exc).__name__,
            },
        )
        super().on_failure(exc, task_id, args, kwargs, einfo)
