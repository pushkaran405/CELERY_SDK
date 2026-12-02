import pytest

from celery_sdk import Priority, Retry, TransientError
from celery_sdk.priority import broker_priority, parse_priority


def test_priority_mapping_directions():
    assert broker_priority(Priority.CRITICAL, "redis") < broker_priority(Priority.LOW, "redis")
    assert broker_priority(Priority.CRITICAL, "amqp") > broker_priority(Priority.LOW, "amqp")
    assert broker_priority(Priority.HIGH, "memory") is None


def test_parse_priority():
    assert parse_priority("high") is Priority.HIGH
    assert parse_priority(3) is Priority.LOW
    for bad in ("urgent", 9, True, None, 1.5):
        with pytest.raises(ValueError):
            parse_priority(bad)


def test_retry_options():
    opts = Retry.transient(max_retries=5).to_celery_options()
    assert opts["max_retries"] == 5 and TransientError in opts["autoretry_for"]
    assert opts["retry_backoff"] is True and opts["retry_jitter"] is True
    assert "autoretry_for" not in Retry.none().to_celery_options()
    assert Retry.none().to_celery_options()["max_retries"] == 0
    assert "autoretry_for" not in Retry.manual(2).to_celery_options()


def test_retry_validation():
    with pytest.raises(ValueError):
        Retry(max_retries=-1)
    with pytest.raises(ValueError):
        Retry(backoff_max=0)
