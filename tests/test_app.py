from unittest.mock import Mock, patch

from kombu import Connection

from celery_sdk import SDKTask, CelerySDKConfig, check_broker_connection, create_app


def test_app_uses_namespace_queue_and_json_serialization() -> None:
    app = create_app(
        CelerySDKConfig(
            namespace="billing",
            broker_url="redis://localhost:6379/0",
        )
    )

    assert app.main == "celery_sdk.billing"
    assert app.conf.task_default_queue == "billing.default"
    assert app.conf.task_serializer == "json"
    assert app.conf.accept_content == ["json"]
    assert app.conf.result_backend is None
    assert app.conf.result_expires == 86_400
    assert app.conf.enable_utc
    assert app.conf.broker_connection_retry_on_startup
    assert app.conf.worker_prefetch_multiplier == 1
    assert app.Task.max_retries == SDKTask.max_retries


def test_broker_check_releases_connection_after_success() -> None:
    app = create_app(
        CelerySDKConfig(namespace="billing", broker_url="redis://localhost:6379/0")
    )
    connection = Mock(spec=Connection)
    with patch.object(app, "connection_for_read", return_value=connection):
        check_broker_connection(app)

    connection.connect.assert_called_once_with()
    connection.release.assert_called_once_with()


def test_broker_check_releases_connection_after_failure() -> None:
    app = create_app(
        CelerySDKConfig(namespace="billing", broker_url="redis://localhost:6379/0")
    )
    connection = Mock(spec=Connection)
    connection.connect.side_effect = OSError("broker unavailable")
    with patch.object(app, "connection_for_read", return_value=connection):
        try:
            check_broker_connection(app)
        except OSError as exc:
            assert str(exc) == "broker unavailable"
        else:
            raise AssertionError("broker errors must be propagated")

    connection.connect.assert_called_once_with()
    connection.release.assert_called_once_with()
