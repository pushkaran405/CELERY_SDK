"""Validated, immutable configuration for one project on the shared platform."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from math import isfinite
from typing import Mapping
from urllib.parse import urlsplit, urlunsplit

_NAMESPACE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_PREFIX_PATTERN = re.compile(r"^[A-Za-z0-9_.:-]*$")
_BROKER_SCHEMES = {"redis", "rediss", "amqp", "amqps"}
_TEST_SCHEMES = {"memory", "filesystem"}
_CERT_REQS = {"required", "optional", "none"}
_SCHEDULERS = {"auto", "redbeat", "default"}

DEFAULT_REDACT_KEYS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "api_key",
    "apikey",
    "credential",
)


def _mask_url(url: str | None) -> str | None:
    """Hide the password portion of a URL for safe logging."""
    if not url:
        return url
    try:
        parts = urlsplit(url)
        if parts.password is None:
            return url
        host = parts.hostname or ""
        if parts.port:
            host = f"{host}:{parts.port}"
        user = parts.username or ""
        netloc = f"{user}:***@{host}"
        return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))
    except ValueError:
        return "<unparseable-url>"


@dataclass(frozen=True)
class CelerySDKConfig:
    """Everything a project needs to join the shared Celery platform.

    Secrets (``broker_url``, ``result_backend``, ``state_redis_url``) are excluded
    from ``repr`` so they cannot leak through logs or tracebacks.
    """

    namespace: str
    broker_url: str = field(repr=False)
    result_backend: str | None = field(default=None, repr=False)
    result_expires_seconds: int = 86_400
    broker_connection_timeout_seconds: float = 5.0

    # Redis used for SDK state (DLQ, idempotency, metrics); defaults to the broker when it is Redis.
    state_redis_url: str | None = field(default=None, repr=False)
    # Platform-wide Redis key prefix (same for all projects sharing a broker). Not per-project.
    key_prefix: str = ""
    # None = derive from the longest task time limit (never below Redis' 1h default).
    visibility_timeout_seconds: int | None = None

    acks_late: bool = False
    reject_on_worker_lost: bool = False
    default_time_limit_seconds: int | None = 600
    default_soft_time_limit_seconds: int | None = 540

    ssl_ca_certs: str | None = None
    ssl_certfile: str | None = None
    ssl_keyfile: str | None = None
    ssl_cert_reqs: str = "required"

    timezone: str = "UTC"
    log_json: bool = True
    log_level: str = "INFO"
    events_enabled: bool = True
    enforce_task_prefix: bool = True

    scheduler: str = "auto"
    redbeat_lock_timeout_seconds: int = 60
    beat_max_loop_interval_seconds: int = 15

    dlq_stream_maxlen: int = 10_000
    dlq_include_payload: bool = True
    dlq_redact_keys: tuple[str, ...] = DEFAULT_REDACT_KEYS

    idempotency_ttl_seconds: int = 86_400
    idempotency_lock_seconds: int = 900

    metrics_port: int | None = None
    health_file: str = "/tmp/celery-sdk-worker.alive"

    # Allow memory:// and filesystem:// brokers (tests / local experiments only).
    allow_test_transports: bool = False

    def __post_init__(self) -> None:
        self._validate_namespace()
        self._validate_urls()
        self._validate_numbers()
        self._validate_misc()

    # ------------------------------------------------------------------ validation
    def _validate_namespace(self) -> None:
        if not isinstance(self.namespace, str) or not _NAMESPACE_PATTERN.fullmatch(self.namespace):
            raise ValueError(
                "namespace must start with a lowercase letter or digit and contain "
                "only lowercase letters, digits, hyphens, or underscores"
            )

    def _validate_urls(self) -> None:
        if not isinstance(self.broker_url, str) or not self.broker_url.strip():
            raise ValueError("broker_url must be a non-empty Redis or RabbitMQ URL")
        allowed = _BROKER_SCHEMES | (_TEST_SCHEMES if self.allow_test_transports else set())
        try:
            parsed = urlsplit(self.broker_url)
            hostname = parsed.hostname
            parsed.port  # noqa: B018 - raises ValueError on a bad port
        except ValueError as exc:
            raise ValueError("broker_url must be a valid Redis or RabbitMQ URL") from exc
        if parsed.scheme not in allowed:
            raise ValueError(
                "broker_url must use redis://, rediss://, amqp://, or amqps:// "
                "and include a hostname"
            )
        if parsed.scheme in _BROKER_SCHEMES and not hostname:
            raise ValueError(
                "broker_url must use redis://, rediss://, amqp://, or amqps:// "
                "and include a hostname"
            )
        if self.result_backend is not None and (
            not isinstance(self.result_backend, str) or not self.result_backend.strip()
        ):
            raise ValueError("result_backend must be None or a non-empty URL")
        if self.state_redis_url is not None:
            try:
                state = urlsplit(self.state_redis_url)
                state.port  # noqa: B018
            except ValueError as exc:
                raise ValueError("state_redis_url must be a valid redis:// or rediss:// URL") from exc
            if state.scheme not in {"redis", "rediss"} or not state.hostname:
                raise ValueError("state_redis_url must be a valid redis:// or rediss:// URL")

    def _validate_numbers(self) -> None:
        if type(self.result_expires_seconds) is not int or self.result_expires_seconds <= 0:
            raise ValueError("result_expires_seconds must be a positive integer")
        t = self.broker_connection_timeout_seconds
        if isinstance(t, bool) or not isinstance(t, (int, float)) or not isfinite(t) or t <= 0:
            raise ValueError("broker_connection_timeout_seconds must be positive")
        for name in (
            "dlq_stream_maxlen",
            "idempotency_ttl_seconds",
            "idempotency_lock_seconds",
            "redbeat_lock_timeout_seconds",
            "beat_max_loop_interval_seconds",
        ):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if self.redbeat_lock_timeout_seconds <= self.beat_max_loop_interval_seconds:
            raise ValueError(
                "redbeat_lock_timeout_seconds must be greater than beat_max_loop_interval_seconds"
            )
        for name in (
            "visibility_timeout_seconds",
            "default_time_limit_seconds",
            "default_soft_time_limit_seconds",
            "metrics_port",
        ):
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value <= 0):
                raise ValueError(f"{name} must be a positive integer or None")
        hard, soft = self.default_time_limit_seconds, self.default_soft_time_limit_seconds
        if soft is not None and hard is not None and soft >= hard:
            raise ValueError(
                "default_soft_time_limit_seconds must be lower than default_time_limit_seconds"
            )
        if soft is not None and hard is None:
            raise ValueError("default_soft_time_limit_seconds requires default_time_limit_seconds")
        if self.acks_late and hard is None:
            raise ValueError(
                "acks_late requires default_time_limit_seconds: a late-acked task without a "
                "time limit can be redelivered while still running"
            )

    def _validate_misc(self) -> None:
        if not isinstance(self.key_prefix, str) or not _PREFIX_PATTERN.fullmatch(self.key_prefix):
            raise ValueError("key_prefix may contain only letters, digits, '_', '.', ':' and '-'")
        if self.ssl_cert_reqs not in _CERT_REQS:
            raise ValueError("ssl_cert_reqs must be one of: required, optional, none")
        if self.scheduler not in _SCHEDULERS:
            raise ValueError("scheduler must be one of: auto, redbeat, default")
        if not isinstance(self.timezone, str) or not self.timezone.strip():
            raise ValueError("timezone must be a non-empty IANA timezone name")
        try:
            from zoneinfo import ZoneInfo

            ZoneInfo(self.timezone)
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"timezone {self.timezone!r} is not a valid IANA timezone") from exc
        if self.log_level.upper() not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError("log_level must be DEBUG, INFO, WARNING, ERROR or CRITICAL")

    # ------------------------------------------------------------------ derived values
    @property
    def transport(self) -> str:
        """``redis``, ``amqp`` or (tests only) ``memory`` / ``filesystem``."""
        scheme = urlsplit(self.broker_url).scheme
        if scheme in {"redis", "rediss"}:
            return "redis"
        if scheme in {"amqp", "amqps"}:
            return "amqp"
        return scheme

    @property
    def uses_tls(self) -> bool:
        return urlsplit(self.broker_url).scheme in {"rediss", "amqps"}

    @property
    def resolved_state_redis_url(self) -> str | None:
        if self.state_redis_url:
            return self.state_redis_url
        if self.transport == "redis":
            return self.broker_url
        return None

    @property
    def default_queue(self) -> str:
        return f"{self.namespace}.default"

    def qualify_queue(self, name: str) -> str:
        """Turn a short queue name (``ml``) into its broker name (``<namespace>.ml``)."""
        if not name or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
            raise ValueError(f"invalid queue name: {name!r}")
        prefix = f"{self.namespace}."
        return name if name.startswith(prefix) else prefix + name

    def redacted(self) -> dict[str, object]:
        """Dictionary safe to log or print (passwords masked)."""
        data = {k: getattr(self, k) for k in self.__dataclass_fields__}
        for key in ("broker_url", "result_backend", "state_redis_url"):
            data[key] = _mask_url(data[key])  # type: ignore[arg-type]
        return data

    # ------------------------------------------------------------------ environment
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
            raise ValueError("namespace is required or set CELERY_SDK_NAMESPACE")
        if not broker_url:
            raise ValueError("CELERY_BROKER_URL must be set")

        def opt(name: str) -> str | None:
            raw = values.get(name)
            return raw if raw not in (None, "") else None

        kwargs: dict[str, object] = {
            "namespace": resolved_namespace,
            "broker_url": broker_url,
            "result_backend": opt("CELERY_RESULT_BACKEND"),
            "result_expires_seconds": _positive_int("CELERY_RESULT_EXPIRES_SECONDS", values, 86_400),
            "broker_connection_timeout_seconds": _positive_float(
                "CELERY_BROKER_CONNECTION_TIMEOUT_SECONDS", values, 5.0
            ),
            "state_redis_url": opt("CELERY_SDK_STATE_REDIS_URL"),
            "key_prefix": values.get("CELERY_SDK_KEY_PREFIX", ""),
            "visibility_timeout_seconds": _optional_positive_int(
                "CELERY_SDK_VISIBILITY_TIMEOUT_SECONDS", values
            ),
            "acks_late": _boolean("CELERY_SDK_ACKS_LATE", values, False),
            "reject_on_worker_lost": _boolean("CELERY_SDK_REJECT_ON_WORKER_LOST", values, False),
            "ssl_ca_certs": opt("CELERY_SDK_SSL_CA_CERTS"),
            "ssl_certfile": opt("CELERY_SDK_SSL_CERTFILE"),
            "ssl_keyfile": opt("CELERY_SDK_SSL_KEYFILE"),
            "ssl_cert_reqs": values.get("CELERY_SDK_SSL_CERT_REQS", "required"),
            "timezone": values.get("CELERY_SDK_TIMEZONE", "UTC"),
            "log_json": _boolean("CELERY_SDK_LOG_JSON", values, True),
            "log_level": values.get("CELERY_SDK_LOG_LEVEL", "INFO"),
            "events_enabled": _boolean("CELERY_SDK_EVENTS_ENABLED", values, True),
            "enforce_task_prefix": _boolean("CELERY_SDK_ENFORCE_TASK_PREFIX", values, True),
            "scheduler": values.get("CELERY_SDK_SCHEDULER", "auto"),
            "redbeat_lock_timeout_seconds": _positive_int(
                "CELERY_SDK_REDBEAT_LOCK_TIMEOUT_SECONDS", values, 60
            ),
            "beat_max_loop_interval_seconds": _positive_int(
                "CELERY_SDK_BEAT_MAX_LOOP_INTERVAL_SECONDS", values, 15
            ),
            "dlq_stream_maxlen": _positive_int("CELERY_SDK_DLQ_MAXLEN", values, 10_000),
            "dlq_include_payload": _boolean("CELERY_SDK_DLQ_INCLUDE_PAYLOAD", values, True),
            "idempotency_ttl_seconds": _positive_int(
                "CELERY_SDK_IDEMPOTENCY_TTL_SECONDS", values, 86_400
            ),
            "idempotency_lock_seconds": _positive_int(
                "CELERY_SDK_IDEMPOTENCY_LOCK_SECONDS", values, 900
            ),
            "metrics_port": _optional_positive_int("CELERY_SDK_METRICS_PORT", values),
            "health_file": values.get("CELERY_SDK_HEALTH_FILE", "/tmp/celery-sdk-worker.alive"),
            "allow_test_transports": _boolean("CELERY_SDK_ALLOW_TEST_TRANSPORTS", values, False),
        }
        redact = opt("CELERY_SDK_DLQ_REDACT_KEYS")
        if redact:
            kwargs["dlq_redact_keys"] = DEFAULT_REDACT_KEYS + tuple(
                k.strip().lower() for k in redact.split(",") if k.strip()
            )
        # Time limits: unset -> defaults; "0" or "none" -> disabled (rejected if acks_late).
        kwargs["default_time_limit_seconds"] = _limit("CELERY_SDK_DEFAULT_TIME_LIMIT_SECONDS", values, 600)
        kwargs["default_soft_time_limit_seconds"] = _limit(
            "CELERY_SDK_DEFAULT_SOFT_TIME_LIMIT_SECONDS", values, 540
        )
        if kwargs["default_time_limit_seconds"] is None and "CELERY_SDK_DEFAULT_SOFT_TIME_LIMIT_SECONDS" not in values:
            kwargs["default_soft_time_limit_seconds"] = None
        return cls(**kwargs)  # type: ignore[arg-type]


def _boolean(name: str, values: Mapping[str, str], default: bool) -> bool:
    raw = values.get(name)
    if raw is None or raw == "":
        return default
    lowered = raw.strip().lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean (true/false)")


def _positive_int(name: str, values: Mapping[str, str], default: int) -> int:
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


def _optional_positive_int(name: str, values: Mapping[str, str]) -> int | None:
    raw_value = values.get(name)
    if raw_value is None or raw_value == "":
        return None
    return _positive_int(name, values, default=0)


def _limit(name: str, values: Mapping[str, str], default: int) -> int | None:
    raw_value = values.get(name)
    if raw_value is None or raw_value == "":
        return default
    if raw_value.strip().lower() in {"0", "none", "off"}:
        return None
    return _positive_int(name, values, default)


def _positive_float(name: str, values: Mapping[str, str], default: float) -> float:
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
