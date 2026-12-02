"""Helpers for unit tests in projects that use the SDK."""
from __future__ import annotations

from typing import Any

from celery_sdk.config import CelerySDKConfig
from celery_sdk.sdk import SDK


def make_test_sdk(namespace: str = "test", *, state_client: Any | None = None, **overrides: Any) -> SDK:
    """An SDK on an in-memory broker that runs tasks eagerly (synchronously).

    Pass ``state_client=fakeredis.FakeRedis(decode_responses=True)`` to exercise the DLQ
    and idempotency without a Redis server.
    """
    config = CelerySDKConfig(
        namespace=namespace,
        broker_url="memory://",
        result_backend="cache+memory://",
        allow_test_transports=True,
        log_json=False,
        scheduler="default",
        **overrides,
    )
    sdk = SDK(config, state_client=state_client, install_hooks=True)
    sdk.enable_eager()
    return sdk
