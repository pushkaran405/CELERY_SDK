"""Translate :class:`CelerySDKConfig` into Celery settings (shared by app and client)."""
from __future__ import annotations

import ssl
from typing import Any

from celery_sdk.config import CelerySDKConfig
from celery_sdk.priority import AMQP_MAX_PRIORITY, REDIS_PRIORITY_STEPS, Priority, broker_priority

_CERT_REQS = {"required": ssl.CERT_REQUIRED, "optional": ssl.CERT_OPTIONAL, "none": ssl.CERT_NONE}

REDIS_UNSET_VISIBILITY_FLOOR = 3600  # Redis' own default; never go below it.
VISIBILITY_MARGIN_SECONDS = 300


def derive_visibility_timeout(config: CelerySDKConfig, longest_time_limit: int | None) -> int:
    """Seconds a Redis message may stay un-acked before being redelivered.

    Must exceed the longest task runtime (and any ETA/countdown), otherwise the task
    is delivered a second time while the first is still running.
    """
    if config.visibility_timeout_seconds is not None:
        return config.visibility_timeout_seconds
    longest = max(
        [v for v in (longest_time_limit, config.default_time_limit_seconds) if v] or [0]
    )
    return max(REDIS_UNSET_VISIBILITY_FLOOR, longest + VISIBILITY_MARGIN_SECONDS)


def tls_options(config: CelerySDKConfig) -> dict[str, Any]:
    opts: dict[str, Any] = {"ssl_cert_reqs": _CERT_REQS[config.ssl_cert_reqs]}
    if config.ssl_ca_certs:
        opts["ssl_ca_certs"] = config.ssl_ca_certs
    if config.ssl_certfile:
        opts["ssl_certfile"] = config.ssl_certfile
    if config.ssl_keyfile:
        opts["ssl_keyfile"] = config.ssl_keyfile
    return opts


def build_conf(
    config: CelerySDKConfig,
    *,
    visibility_timeout: int | None = None,
    worker: bool = True,
) -> dict[str, Any]:
    """Celery settings for ``config``.

    ``worker=False`` produces the smaller set used by publish-only clients.
    """
    transport = config.transport
    conf: dict[str, Any] = {
        "task_serializer": "json",
        "accept_content": ["json"],
        "result_serializer": "json",
        "result_expires": config.result_expires_seconds,
        "enable_utc": True,
        "timezone": config.timezone,
        "broker_connection_timeout": config.broker_connection_timeout_seconds,
        "broker_connection_retry": True,
        "broker_connection_retry_on_startup": True,
        "task_publish_retry": True,
        "task_publish_retry_policy": {
            "max_retries": 3,
            "interval_start": 0,
            "interval_step": 0.2,
            "interval_max": 1.0,
        },
        "task_default_queue": config.default_queue,
        "task_default_exchange": config.default_queue,
        "task_default_routing_key": config.default_queue,
        "task_create_missing_queues": True,
        "task_send_sent_event": config.events_enabled,
    }
    default_priority = broker_priority(Priority.NORMAL, transport)
    if default_priority is not None:
        conf["task_default_priority"] = default_priority

    transport_options: dict[str, Any] = {}
    if transport == "redis":
        transport_options.update(
            visibility_timeout=visibility_timeout
            or derive_visibility_timeout(config, None),
            priority_steps=list(REDIS_PRIORITY_STEPS),
            queue_order_strategy="priority",
            socket_timeout=max(config.broker_connection_timeout_seconds, 5.0),
            socket_connect_timeout=config.broker_connection_timeout_seconds,
            retry_on_timeout=True,
            health_check_interval=30,
        )
        if config.key_prefix:
            transport_options["global_keyprefix"] = config.key_prefix
    elif transport == "amqp":
        conf["task_queue_max_priority"] = AMQP_MAX_PRIORITY
    if transport_options:
        conf["broker_transport_options"] = transport_options

    if config.uses_tls:
        conf["broker_use_ssl"] = tls_options(config)
    if config.result_backend and config.result_backend.startswith("rediss://"):
        conf["redis_backend_use_ssl"] = tls_options(config)

    if worker:
        conf.update(
            task_track_started=True,
            task_acks_late=config.acks_late,
            task_reject_on_worker_lost=config.reject_on_worker_lost,
            worker_cancel_long_running_tasks_on_connection_loss=config.acks_late,
            worker_prefetch_multiplier=1,
            worker_send_task_events=config.events_enabled,
            worker_hijack_root_logger=not config.log_json,
        )
        if config.default_time_limit_seconds:
            conf["task_time_limit"] = config.default_time_limit_seconds
        if config.default_soft_time_limit_seconds:
            conf["task_soft_time_limit"] = config.default_soft_time_limit_seconds
    return conf
