import fakeredis
import pytest

from celery_sdk.testing import make_test_sdk


@pytest.fixture
def redis_client():
    return fakeredis.FakeRedis(decode_responses=True)


@pytest.fixture
def sdk(redis_client):
    return make_test_sdk("billing", state_client=redis_client)
