"""Plain-Celery entry points (kept for backwards compatibility with 0.1)."""
from __future__ import annotations

from celery import Celery

from celery_sdk._conf import build_conf
from celery_sdk.config import CelerySDKConfig
from celery_sdk.task import SDKTask


def create_app(config: CelerySDKConfig) -> Celery:
    """A configured Celery app without the registry (prefer :class:`celery_sdk.SDK`)."""
    app = Celery(f"celery_sdk.{config.namespace}", task_cls=SDKTask)
    app.conf.update(build_conf(config))
    app.conf.broker_url = config.broker_url
    if config.result_backend:
        app.conf.result_backend = config.result_backend
    return app


def check_broker_connection(app: Celery) -> None:
    """Open and close a broker connection, raising if the broker is unavailable."""
    connection = app.connection_for_read()
    try:
        connection.connect()
    finally:
        connection.release()
