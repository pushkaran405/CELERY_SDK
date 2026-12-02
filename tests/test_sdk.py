import json
from datetime import timedelta

import pytest

from celery_sdk import Priority, Retry, TransientError
from celery_sdk.dlq import redact


def _noop():
    return 1


def test_task_runs_and_routes(sdk):
    @sdk.task("billing.add", queue="fast", priority="high")
    def add(a, b):
        return a + b

    assert add.delay(2, 3).get() == 5
    assert add.queue == "billing.fast"
    assert sdk.app.conf.task_routes["billing.add"]["queue"] == "billing.fast"
    assert "billing.fast" in sdk.registry.queues


def test_task_name_prefix_enforced(sdk):
    with pytest.raises(ValueError, match="must start with"):
        sdk.task("jobs.other")(_noop)


def test_task_name_prefix_can_be_disabled():
    from celery_sdk.testing import make_test_sdk

    s = make_test_sdk("ai", enforce_task_prefix=False)
    s.task("jobs.legacy")(_noop)
    assert "jobs.legacy" in s.registry.tasks


def test_duplicate_task_rejected(sdk):
    sdk.task("billing.x")(_noop)
    with pytest.raises(ValueError, match="already registered"):
        sdk.task("billing.x")(_noop)


def test_time_limit_validation(sdk):
    with pytest.raises(ValueError):
        sdk.task("billing.t", time_limit=10, soft_time_limit=20)
    with pytest.raises(ValueError):
        sdk.task("billing.t", time_limit=0)


def test_retry_then_dead_letter(sdk, redis_client):
    calls = []

    @sdk.task("billing.flaky", retry=Retry.transient(max_retries=2, backoff_max=1, jitter=False))
    def flaky(user, password="x"):
        calls.append(1)
        raise TransientError("boom")

    flaky.app.conf.task_eager_propagates = False
    result = flaky.apply(args=["u"], kwargs={"password": "hunter2"})
    assert result.failed()
    assert len(calls) >= 1
    records = sdk.dlq.list()
    assert len(records) == 1
    rec = records[0][1]
    assert rec["task_name"] == "billing.flaky" and rec["exc_type"] == "TransientError"
    assert rec["kwargs"]["password"] == "***"
    assert "hunter2" not in json.dumps(rec)


def test_non_retryable_error_not_retried(sdk):
    calls = []

    @sdk.task("billing.bad", retry=Retry.transient())
    def bad():
        calls.append(1)
        raise ValueError("domain error")

    sdk.app.conf.task_eager_propagates = False
    assert bad.apply().failed()
    assert len(calls) == 1
    assert sdk.dlq.count() == 1


def test_dlq_disabled_per_task(sdk):
    @sdk.task("billing.nodlq", dlq=False)
    def f():
        raise RuntimeError("x")

    sdk.app.conf.task_eager_propagates = False
    f.apply()
    assert sdk.dlq.count() == 0


def test_dlq_store_replay_and_purge(sdk):
    @sdk.task("billing.p")
    def p(x):
        raise RuntimeError("x")

    sdk.app.conf.task_eager_propagates = False
    p.apply(args=[1])
    p.apply(args=[2])
    sent = []
    done = sdk.dlq.replay(lambda n, a, k, q: sent.append((n, a)))
    assert len(done) == 2 and sdk.dlq.count() == 0
    assert sorted(s[1][0] for s in sent) == [1, 2]
    p.apply(args=[3])
    assert sdk.dlq.purge() == 1 and sdk.dlq.count() == 0


def test_dlq_without_payload():
    import fakeredis

    from celery_sdk.testing import make_test_sdk

    client = fakeredis.FakeRedis(decode_responses=True)
    s = make_test_sdk("billing", state_client=client, dlq_include_payload=False)

    @s.task("billing.np")
    def f(secret_thing):
        raise RuntimeError("x")

    s.app.conf.task_eager_propagates = False
    f.apply(args=["PII"])
    entry = s.dlq.list()[0][1]
    assert entry["args"] is None and "PII" not in json.dumps(entry)
    assert s.dlq.replay(lambda *a: None) == []  # nothing replayable


def test_redact_nested():
    out = redact({"a": {"Api_Key": "k", "ok": 1}, "l": [{"token": "t"}]}, ["api_key", "token"])
    assert out == {"a": {"Api_Key": "***", "ok": 1}, "l": [{"token": "***"}]}


def test_idempotency_skips_duplicates(sdk):
    runs = []

    @sdk.task("billing.charge", idempotency_key=lambda order_id, *_, **__: order_id)
    def charge(order_id, amount_cents):
        runs.append(order_id)
        return "charged"

    assert charge.delay("o1", 4200).get() == "charged"
    assert charge.delay("o1", 4200).get() == {"status": "duplicate_skipped"}
    assert charge.delay("o2", 1500).get() == "charged"
    assert runs == ["o1", "o2"]


def test_idempotency_released_on_failure(sdk):
    state = {"fail": True}

    @sdk.task("billing.once", idempotency_key=lambda k: k)
    def once(k):
        if state["fail"]:
            raise RuntimeError("x")
        return "ok"

    sdk.app.conf.task_eager_propagates = False
    assert once.apply(args=["k"]).failed()
    state["fail"] = False
    assert once.apply(args=["k"]).get() == "ok"


def test_idempotency_requires_state():
    from celery_sdk import CelerySDKConfig, SDK

    s = SDK(CelerySDKConfig(namespace="a", broker_url="amqp://h//"))
    s.enable_eager()

    @s.task("a.t", idempotency_key=lambda: "k")
    def t():
        return 1

    with pytest.raises(RuntimeError, match="Redis state"):
        t.delay()
    assert any("idempotent" in e for e in s.validate().errors)


def test_periodic_registration_and_lint(sdk):
    @sdk.periodic(cron="0 2 * * *", queue="fast")
    def nightly():
        return 1

    @sdk.periodic(every=timedelta(seconds=30), queue="fast", name="hb")
    def heartbeat():
        return 1

    names = set(sdk.app.conf.beat_schedule)
    assert {"billing.nightly", "billing.hb"} <= names
    entry = sdk.app.conf.beat_schedule["billing.nightly"]
    assert entry["options"]["queue"] == "billing.fast"
    report = sdk.validate()
    assert any("billing.hb" in w and "high_frequency" in w for w in report.warnings)


def test_every_minute_cron_is_flagged_unless_acknowledged(sdk):
    sdk.queue("fast")
    sdk.profile("default", ["default", "fast"])

    @sdk.periodic(cron="* * * * *", queue="fast")
    def per_minute():
        pass

    assert any("1440" in w for w in sdk.validate().warnings)

    @sdk.periodic(cron="* * * * *", queue="fast", name="ok", high_frequency=True, task_name="billing.ok_task")
    def acknowledged():
        pass

    assert not any("billing.ok" in w and "high_frequency" in w for w in sdk.validate().warnings)


def test_bad_cron_fails_fast(sdk):
    with pytest.raises(ValueError):
        sdk.periodic(cron="not a cron")(_noop)
    with pytest.raises(ValueError):
        sdk.periodic(cron="* * * *")(_noop)


def test_periodic_needs_exactly_one_schedule(sdk):
    with pytest.raises(ValueError):
        sdk.periodic()(_noop)


def test_visibility_timeout_tracks_longest_limit(sdk):
    opts = sdk.app.conf.broker_transport_options
    assert opts is None or "visibility_timeout" not in opts  # memory transport: not applicable
    from celery_sdk import CelerySDKConfig, SDK

    s = SDK(CelerySDKConfig(namespace="a", broker_url="redis://h:6379/0"), state_client=None)

    @s.task("a.long", time_limit=7200)
    def long():
        pass

    assert s.app.conf.broker_transport_options["visibility_timeout"] >= 7200 + 300
    assert s.app.conf.broker_transport_options["priority_steps"] == [0, 3, 6, 9]
    assert s.validate().errors == []


def test_time_limit_above_explicit_visibility_is_error():
    from celery_sdk import CelerySDKConfig, SDK

    s = SDK(CelerySDKConfig(namespace="a", broker_url="redis://h/0", visibility_timeout_seconds=1000), state_client=None)
    s.task("a.long", time_limit=2000)(_noop)
    assert any("visibility" in e for e in s.validate().errors)
