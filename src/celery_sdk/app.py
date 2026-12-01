from celery import Celery

from celery_sdk.config import CelerySDKConfig
from celery_sdk.task import SDKTask


def create_app(config: CelerySDKConfig) -> Celery:
    app = Celery(
        f"celery_sdk.{config.namespace}",
        broker=config.broker_url,
        backend=config.result_backend,
        task_cls=SDKTask,
    )
    app.conf.update(
        task_default_queue=f"{config.namespace}.default",
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        result_expires=config.result_expires_seconds,
        enable_utc=True,
        timezone="UTC",
        broker_connection_timeout=config.broker_connection_timeout_seconds,
        broker_connection_retry=True,
        broker_connection_retry_on_startup=True,
        task_publish_retry=True,
        task_publish_retry_policy={
            "max_retries": 3,
            "interval_start": 0,
            "interval_step": 0.2,
            "interval_max": 1.0,
        },
        task_track_started=True,
        task_send_sent_event=True,
        worker_send_task_events=True,
        worker_prefetch_multiplier=1,
    )
    return app


def check_broker_connection(app: Celery) -> None:
    """Open and close a broker connection, raising if the broker is unavailable."""
    connection = app.connection_for_read()
    try:
        connection.connect()
    finally:
        connection.release()
