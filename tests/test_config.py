import pytest

from celery_sdk.config import CelerySDKConfig


def test_config_reads_environment_and_explicit_namespace_wins() -> None:
    config = CelerySDKConfig.from_env(
        namespace="billing",
        environ={
            "CELERY_SDK_NAMESPACE": "ignored",
            "CELERY_BROKER_URL": "amqp://guest:guest@localhost//",
            "CELERY_RESULT_BACKEND": "redis://localhost:6379/1",
            "CELERY_RESULT_EXPIRES_SECONDS": "7200",
            "CELERY_BROKER_CONNECTION_TIMEOUT_SECONDS": "2.5",
        },
    )

    assert config.namespace == "billing"
    assert config.broker_url == "amqp://guest:guest@localhost//"
    assert config.result_backend == "redis://localhost:6379/1"
    assert config.result_expires_seconds == 7200
    assert config.broker_connection_timeout_seconds == 2.5


def test_config_requires_namespace_and_broker() -> None:
    with pytest.raises(ValueError, match="namespace is required"):
        CelerySDKConfig.from_env(environ={})

    with pytest.raises(ValueError, match="CELERY_BROKER_URL"):
        CelerySDKConfig.from_env(namespace="billing", environ={})


def test_config_rejects_invalid_namespace() -> None:
    with pytest.raises(ValueError, match="namespace must"):
        CelerySDKConfig(namespace="Billing API", broker_url="redis://localhost")


@pytest.mark.parametrize(
    "broker_url",
    ["", "http://localhost", "redis://", "amqp://", "redis://localhost:70000"],
)
def test_config_rejects_invalid_broker_url(broker_url: str) -> None:
    with pytest.raises(ValueError, match="broker_url"):
        CelerySDKConfig(namespace="billing", broker_url=broker_url)


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        ("CELERY_RESULT_EXPIRES_SECONDS", "0", "positive integer"),
        ("CELERY_RESULT_EXPIRES_SECONDS", "one hour", "positive integer"),
        ("CELERY_BROKER_CONNECTION_TIMEOUT_SECONDS", "0", "positive number"),
        ("CELERY_BROKER_CONNECTION_TIMEOUT_SECONDS", "NaN", "positive number"),
    ],
)
def test_config_rejects_invalid_numeric_environment_values(
    name: str, value: str, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        CelerySDKConfig.from_env(
            namespace="billing",
            environ={"CELERY_BROKER_URL": "redis://localhost:6379/0", name: value},
        )


def test_empty_explicit_namespace_does_not_fall_back_to_environment() -> None:
    with pytest.raises(ValueError, match="namespace must"):
        CelerySDKConfig.from_env(
            namespace="",
            environ={
                "CELERY_SDK_NAMESPACE": "billing",
                "CELERY_BROKER_URL": "redis://localhost:6379/0",
            },
        )
