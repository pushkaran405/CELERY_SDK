import os
import re
from dataclasses import dataclass
from math import isfinite
from typing import Mapping
from urllib.parse import urlsplit


_NAMESPACE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_BROKER_SCHEMES = {"redis", "rediss", "amqp", "amqps"}


@dataclass(frozen=True)
class CelerySDKConfig:
    namespace: str
    broker_url: str
    result_backend: str | None = None
    result_expires_seconds: int = 86_400
    broker_connection_timeout_seconds: float = 5.0

    def __post_init__(self) -> None:
        if not isinstance(self.namespace, str) or not _NAMESPACE_PATTERN.fullmatch(
            self.namespace
        ):
            raise ValueError(
                "namespace must start with a lowercase letter or digit and contain "
                "only lowercase letters, digits, hyphens, or underscores"
            )
        if not isinstance(self.broker_url, str) or not self.broker_url.strip():
            raise ValueError("broker_url must be a non-empty Redis or RabbitMQ URL")
        try:
            parsed_broker_url = urlsplit(self.broker_url)
            hostname = parsed_broker_url.hostname
            parsed_broker_url.port
        except ValueError as exc:
            raise ValueError("broker_url must be a valid Redis or RabbitMQ URL") from exc
        if parsed_broker_url.scheme not in _BROKER_SCHEMES or not hostname:
            raise ValueError(
                "broker_url must use redis://, rediss://, amqp://, or amqps:// "
                "and include a hostname"
            )
        if self.result_backend is not None and (
            not isinstance(self.result_backend, str) or not self.result_backend.strip()
        ):
            raise ValueError("result_backend must be None or a non-empty URL")
        if type(self.result_expires_seconds) is not int or self.result_expires_seconds <= 0:
            raise ValueError("result_expires_seconds must be a positive integer")
        if (
            isinstance(self.broker_connection_timeout_seconds, bool)
            or not isinstance(self.broker_connection_timeout_seconds, (int, float))
            or not isfinite(self.broker_connection_timeout_seconds)
            or self.broker_connection_timeout_seconds <= 0
        ):
            raise ValueError("broker_connection_timeout_seconds must be positive")

    @classmethod
    def from_env(
        cls,
        namespace: str | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> "CelerySDKConfig":
        values = os.environ if environ is None else environ
        resolved_namespace = (
            namespace if namespace is not None else values.get("CELERY_SDK_NAMESPACE")
        )
        broker_url = values.get("CELERY_BROKER_URL")
        if resolved_namespace is None:
            raise ValueError(
                "namespace is required or set CELERY_SDK_NAMESPACE"
            )
        if not broker_url:
            raise ValueError("CELERY_BROKER_URL must be set")

        return cls(
            namespace=resolved_namespace,
            broker_url=broker_url,
            result_backend=values.get("CELERY_RESULT_BACKEND") or None,
            result_expires_seconds=_positive_int_from_env(
                "CELERY_RESULT_EXPIRES_SECONDS", values, default=86_400
            ),
            broker_connection_timeout_seconds=_positive_float_from_env(
                "CELERY_BROKER_CONNECTION_TIMEOUT_SECONDS",
                values,
                default=5.0,
            ),
        )


def _positive_int_from_env(
    name: str, values: Mapping[str, str], default: int
) -> int:
    raw_value = values.get(name)
    if raw_value is None:
        return default
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _positive_float_from_env(
    name: str, values: Mapping[str, str], default: float
) -> float:
    raw_value = values.get(name)
    if raw_value is None:
        return default
    try:
        value = float(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive number") from exc
    if not isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive number")
    return value
