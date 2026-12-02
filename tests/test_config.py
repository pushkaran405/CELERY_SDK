import pytest

from celery_sdk import CelerySDKConfig


def make(**kw):
    base = dict(namespace="billing", broker_url="redis://localhost:6379/0")
    base.update(kw)
    return CelerySDKConfig(**base)


def test_repr_hides_secrets():
    cfg = make(broker_url="redis://:s3cret@host:6379/0", result_backend="redis://:s3cret@host/1")
    assert "s3cret" not in repr(cfg)
    assert "s3cret" not in str(cfg.redacted())
    assert "***" in cfg.redacted()["broker_url"]


@pytest.mark.parametrize("ns", ["", "Bad", "-x", "a b", "a.b"])
def test_bad_namespace(ns):
    with pytest.raises(ValueError, match="namespace"):
        make(namespace=ns)


@pytest.mark.parametrize("url", ["", "http://x", "redis://", "memory://", "redis://h:99999999"])
def test_bad_broker(url):
    with pytest.raises(ValueError):
        make(broker_url=url)


def test_memory_broker_only_when_allowed():
    assert make(broker_url="memory://", allow_test_transports=True).transport == "memory"


def test_acks_late_requires_time_limit():
    with pytest.raises(ValueError, match="acks_late"):
        make(acks_late=True, default_time_limit_seconds=None, default_soft_time_limit_seconds=None)


def test_soft_must_be_below_hard():
    with pytest.raises(ValueError, match="soft"):
        make(default_time_limit_seconds=100, default_soft_time_limit_seconds=100)


def test_lock_timeout_above_loop_interval():
    with pytest.raises(ValueError, match="redbeat_lock"):
        make(redbeat_lock_timeout_seconds=10, beat_max_loop_interval_seconds=15)


def test_bad_timezone_and_cert_reqs():
    with pytest.raises(ValueError, match="timezone"):
        make(timezone="Mars/Base")
    with pytest.raises(ValueError, match="ssl_cert_reqs"):
        make(ssl_cert_reqs="maybe")


def test_qualify_queue():
    cfg = make()
    assert cfg.qualify_queue("ml") == "billing.ml"
    assert cfg.qualify_queue("billing.ml") == "billing.ml"
    with pytest.raises(ValueError):
        cfg.qualify_queue("bad name")


def test_state_url_derivation():
    assert make().resolved_state_redis_url == "redis://localhost:6379/0"
    assert make(broker_url="amqp://h//").resolved_state_redis_url is None
    assert make(broker_url="amqp://h//", state_redis_url="redis://r:6379/2").resolved_state_redis_url


def test_from_env_requires_namespace_and_broker():
    with pytest.raises(ValueError, match="namespace is required"):
        CelerySDKConfig.from_env(environ={"CELERY_BROKER_URL": "redis://h"})
    with pytest.raises(ValueError, match="CELERY_BROKER_URL"):
        CelerySDKConfig.from_env(namespace="a", environ={})
    with pytest.raises(ValueError, match="namespace"):
        CelerySDKConfig.from_env(namespace="", environ={"CELERY_SDK_NAMESPACE": "ok", "CELERY_BROKER_URL": "redis://h"})


def test_from_env_values():
    env = {
        "CELERY_SDK_NAMESPACE": "ai",
        "CELERY_BROKER_URL": "redis://h:6379/0",
        "CELERY_SDK_ACKS_LATE": "true",
        "CELERY_SDK_DEFAULT_TIME_LIMIT_SECONDS": "120",
        "CELERY_SDK_DEFAULT_SOFT_TIME_LIMIT_SECONDS": "100",
        "CELERY_SDK_KEY_PREFIX": "plat:",
        "CELERY_SDK_DLQ_REDACT_KEYS": "ssn, otp",
        "CELERY_SDK_METRICS_PORT": "9100",
    }
    cfg = CelerySDKConfig.from_env(environ=env)
    assert cfg.acks_late and cfg.default_time_limit_seconds == 120
    assert cfg.key_prefix == "plat:" and cfg.metrics_port == 9100
    assert "ssn" in cfg.dlq_redact_keys and "password" in cfg.dlq_redact_keys


@pytest.mark.parametrize("name,val", [("CELERY_SDK_ACKS_LATE", "maybe"), ("CELERY_RESULT_EXPIRES_SECONDS", "0"),
                                       ("CELERY_BROKER_CONNECTION_TIMEOUT_SECONDS", "nan")])
def test_from_env_rejects_bad_values(name, val):
    with pytest.raises(ValueError):
        CelerySDKConfig.from_env(namespace="a", environ={"CELERY_BROKER_URL": "redis://h", name: val})


def test_time_limits_can_be_disabled_without_acks_late():
    env = {"CELERY_BROKER_URL": "redis://h", "CELERY_SDK_DEFAULT_TIME_LIMIT_SECONDS": "none"}
    cfg = CelerySDKConfig.from_env(namespace="a", environ=env)
    assert cfg.default_time_limit_seconds is None and cfg.default_soft_time_limit_seconds is None
