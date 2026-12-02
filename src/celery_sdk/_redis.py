"""Redis client factory for SDK state (DLQ, idempotency, metrics, health)."""
from __future__ import annotations

from typing import Any

from celery_sdk.config import CelerySDKConfig


def make_state_client(config: CelerySDKConfig) -> Any | None:
    """Return a redis-py client for SDK state, or ``None`` when no Redis is configured."""
    url = config.resolved_state_redis_url
    if not url:
        return None
    import redis

    kwargs: dict[str, Any] = {
        "decode_responses": True,
        "socket_connect_timeout": config.broker_connection_timeout_seconds,
        "socket_timeout": max(config.broker_connection_timeout_seconds, 5.0),
        "health_check_interval": 30,
    }
    if url.startswith("rediss://"):
        kwargs.update(_ssl_kwargs(config))
    return redis.Redis.from_url(url, **kwargs)


def _ssl_kwargs(config: CelerySDKConfig) -> dict[str, Any]:
    import ssl

    reqs = {"required": ssl.CERT_REQUIRED, "optional": ssl.CERT_OPTIONAL, "none": ssl.CERT_NONE}
    kwargs: dict[str, Any] = {"ssl_cert_reqs": reqs[config.ssl_cert_reqs]}
    if config.ssl_ca_certs:
        kwargs["ssl_ca_certs"] = config.ssl_ca_certs
    if config.ssl_certfile:
        kwargs["ssl_certfile"] = config.ssl_certfile
    if config.ssl_keyfile:
        kwargs["ssl_keyfile"] = config.ssl_keyfile
    return kwargs
