import json
import time
import urllib.error

import pytest

from celery_sdk import (
    BrokerManager, JobEnvelope, MemoryBroker, NativeWorker, OutboxRelay, Platform, RateLimited, Retry,
    SQLiteOutbox, TransientError,
)
from celery_sdk.brokers import (
    BrokerSettings, BrokerUnavailable, CircuitBreaker, EnvelopeError, PublishError,
    PublishOutcomeUnknown, TokenBucket, UnsupportedFeature, build_envelope,
)
from celery_sdk.brokers.bullmq import BullMQBridgeAdapter
from celery_sdk.brokers.kafka import KafkaAdapter
from celery_sdk.brokers.rabbitmq import RabbitMQAdapter, pick_bucket
from celery_sdk.brokers.sqs import SQSAdapter
from celery_sdk.ingest import EventIngestor
from celery_sdk.state import Idempotency, MemoryStateStore, SQLiteStateStore


# ---------------------------------------------------------------- envelope
def test_envelope_roundtrip_and_limits():
    e = build_envelope("a.b", "a.q", args=[1], kwargs={"x": 2}, priority="high", delay=10, correlation_id="c")
    back = JobEnvelope.from_json(e.to_json())
    assert back.job_id == e.job_id and back.args == (1,) and back.priority.name == "HIGH"
    assert back.delay_seconds() > 5
    with pytest.raises(EnvelopeError):
        build_envelope("a", "q", kwargs={"x": "y" * 300_000}).to_json()
    with pytest.raises(EnvelopeError):
        JobEnvelope.from_dict({"envelope_version": "9.0", "task_name": "a", "queue": "q"})


def test_retry_keeps_job_id():
    e = build_envelope("a", "q")
    r = e.with_attempt(1, delay=5)
    assert r.job_id == e.job_id and r.attempt == 1 and r.delay_seconds() > 0


# ---------------------------------------------------------------- memory broker
def test_memory_priority_delay_and_redelivery():
    b = MemoryBroker(lease_seconds=0.3)
    b.publish(build_envelope("t", "q", priority="low"))
    b.publish(build_envelope("t", "q", priority="critical"))
    b.publish(build_envelope("t", "q", delay=60))
    d1 = b.consume("q", 0.1)
    assert d1.envelope.priority.name == "CRITICAL"
    d2 = b.consume("q", 0.1)
    assert d2.envelope.priority.name == "LOW"
    d2.ack()
    assert b.consume("q", 0.05) is None  # delayed one not due
    time.sleep(0.35)  # d1 lease expires -> redelivered
    again = b.consume("q", 0.1)
    assert again.redelivered and again.envelope.job_id == d1.envelope.job_id


# ---------------------------------------------------------------- manager / routing
def mk_manager(**kw):
    a, b = MemoryBroker("a"), MemoryBroker("b")
    s = BrokerSettings.from_dict({
        "brokers": {"a": {"type": "memory"}, "b": {"type": "memory"}},
        "routing": {"default": "a", "rules": [
            {"match": {"task": "pay.*"}, "broker": "b", "fallback": "a", **kw}]},
    })
    return BrokerManager({"a": a, "b": b}, s), a, b


def test_rule_routing_and_explicit():
    m, a, b = mk_manager()
    assert m.publish(build_envelope("pay.x", "q")).broker == "b"
    assert m.publish(build_envelope("other", "q")).broker == "a"
    assert m.publish(build_envelope("other", "q"), broker="b").broker == "b"
    with pytest.raises(KeyError):
        m.publish(build_envelope("t", "q"), broker="nope")


def test_canary_is_stable_per_job():
    m, *_ = mk_manager(canary={"broker": "a", "percent": 50})
    envs = [build_envelope("pay.x", "q") for _ in range(200)]
    first = [m.route(e).primary for e in envs]
    assert first == [m.route(e).primary for e in envs]
    assert 60 < first.count("a") < 140


def test_failover_rules():
    m, a, b = mk_manager()
    e = build_envelope("pay.x", "q")
    b.fail_next = PublishError("rejected")
    assert m.publish(e, allow_failover=True).broker == "a"
    b.fail_next = PublishError("rejected")
    with pytest.raises(PublishError):
        m.publish(build_envelope("pay.x", "q"))  # failover not allowed
    # ambiguous outcome must NOT fail over by default
    b.fail_next = PublishOutcomeUnknown("timeout")
    with pytest.raises(PublishOutcomeUnknown):
        m.publish(build_envelope("pay.x", "q", idempotency_key="k"), allow_failover=True)
    # ...unless opted in AND the job is idempotent
    m.settings = BrokerSettings(m.settings.brokers, m.settings.default, m.settings.rules, failover_on_unknown=True)
    b.fail_next = PublishOutcomeUnknown("timeout")
    assert m.publish(build_envelope("pay.x", "q", idempotency_key="k"), allow_failover=True).broker == "a"
    b.fail_next = PublishOutcomeUnknown("timeout")
    with pytest.raises(PublishOutcomeUnknown):
        m.publish(build_envelope("pay.x", "q"), allow_failover=True)  # no idempotency key


def test_circuit_breaker_opens_and_recovers():
    now = [0.0]
    cb = CircuitBreaker(2, 10, clock=lambda: now[0])
    cb.record_failure(); cb.record_failure()
    assert cb.state == "open" and not cb.allow()
    now[0] = 11
    assert cb.state == "half_open" and cb.allow() and not cb.allow()
    cb.record_success()
    assert cb.state == "closed"


def test_manager_open_circuit_raises():
    m, a, b = mk_manager()
    for _ in range(5):
        b.fail_next = PublishError("x")
        with pytest.raises(PublishError):
            m.publish(build_envelope("pay.x", "q"))
    with pytest.raises(BrokerUnavailable):
        m.publish(build_envelope("pay.x", "q"))


def test_unsupported_delay_rejected():
    k = KafkaAdapter("k", "x:9092", producer_factory=lambda c: None)
    with pytest.raises(UnsupportedFeature):
        k.check_envelope(build_envelope("t", "q", delay=30))
    assert "priority ignored" in k.check_envelope(build_envelope("t", "q", priority="high"))


def test_shadow_to_celery_rejected_and_shadow_not_executed():
    with pytest.raises(ValueError):
        BrokerSettings.from_dict({
            "brokers": {"a": {"type": "memory"}, "r": {"type": "redis", "url": "redis://x"}},
            "routing": {"default": "a", "rules": [{"match": {}, "broker": "a", "shadow": {"broker": "r"}}]}})
    a, s = MemoryBroker("a"), MemoryBroker("s")
    st = BrokerSettings.from_dict({
        "brokers": {"a": {"type": "memory"}, "s": {"type": "memory"}},
        "routing": {"default": "a", "rules": [{"match": {}, "broker": "a", "shadow": {"broker": "s"}}]}})
    m = BrokerManager({"a": a, "s": s}, st)
    m.publish(build_envelope("t", "q"))
    ran = []
    w = NativeWorker(s, ["q"], poll_timeout=0.05)
    w.task("t")(lambda: ran.append(1))
    w.run_once()
    assert ran == [] and w.counters["skipped"] == 1


def test_settings_env_expansion_and_validation():
    s = BrokerSettings.from_dict(
        {"brokers": {"a": {"type": "kafka", "bootstrap_servers": "${KB}"}}}, env={"KB": "h:9092"})
    assert s.brokers["a"]["bootstrap_servers"] == "h:9092"
    with pytest.raises(ValueError):
        BrokerSettings.from_dict({"brokers": {"a": {"type": "kafka", "bootstrap_servers": "${MISSING}"}}}, env={})
    with pytest.raises(ValueError):
        BrokerSettings.from_dict({"brokers": {"a": {"type": "nope"}}})


# ---------------------------------------------------------------- worker runtime
def worker(broker, **kw):
    return NativeWorker(broker, ["q"], poll_timeout=0.05, sleep=lambda s: None, **kw)


def test_worker_success_and_unknown_task_dlq():
    b = MemoryBroker()
    dead = []
    class Sink:
        def publish(self, r): dead.append(r)
    w = worker(b, dlq=Sink())
    got = []
    w.task("ok")(lambda x: got.append(x))
    b.publish(build_envelope("ok", "q", args=[7]))
    b.publish(build_envelope("missing", "q"))
    w.run_once(); w.run_once()
    assert got == [7] and len(dead) == 1 and b.inflight("q") == 0


def test_worker_retry_then_dead_letter_with_redaction():
    b, dead = MemoryBroker(), []
    class Sink:
        def publish(self, r): dead.append(r)
    w = worker(b, dlq=Sink(), dlq_include_payload=True)
    calls = []
    @w.task("flaky", retry=Retry.transient(max_retries=2, jitter=False))
    def flaky(password): calls.append(1); raise TransientError("boom")
    # backoff delays are real; neutralise by publishing immediately due
    w._backoff = staticmethod(lambda r, a: 0.0)
    b.publish(build_envelope("flaky", "q", kwargs={"password": "p"}))
    for _ in range(6):
        w.run_once()
    assert len(calls) == 3 and w.counters["retried"] == 2 and len(dead) == 1
    assert dead[0].kwargs == {"password": "***"} and dead[0].retries == 2


def test_worker_domain_error_not_retried():
    b = MemoryBroker()
    w = worker(b)
    @w.task("bad")
    def bad(): raise ValueError("nope")
    b.publish(build_envelope("bad", "q"))
    w.run_once()
    assert w.counters["dead"] == 1 and w.counters["retried"] == 0


def test_worker_idempotency_and_expiry_and_early_delay():
    b = MemoryBroker()
    w = worker(b, idempotency=Idempotency(MemoryStateStore()))
    n = []
    w.task("t")(lambda: n.append(1))
    for _ in range(2):
        b.publish(build_envelope("t", "q", idempotency_key="same"))
    w.run_once(); w.run_once()
    assert n == [1] and w.counters["skipped"] == 1
    b.publish(build_envelope("t", "q", expires_in=-1) if False else build_envelope("t", "q", expires_in=0.001))
    time.sleep(0.01)
    w.run_once()
    assert w.counters["expired"] == 1


def test_worker_rejects_non_consumable():
    with pytest.raises(ValueError):
        NativeWorker(BullMQBridgeAdapter("bq", "http://x"), ["q"])


# ---------------------------------------------------------------- platform / outbox
def test_platform_submit_dedupe_ratelimit_unknown():
    m, a, b = mk_manager()
    p = Platform(m, state=MemoryStateStore(), rate_limiter=TokenBucket(0.0001, burst=3), strict=True)
    with pytest.raises(KeyError):
        p.submit("x")
    h1 = p.submit("x", queue="q", idempotency_key="k")
    h2 = p.submit("x", queue="q", idempotency_key="k")
    assert h2.deduplicated and h2.job_id == h1.job_id and len(a.published) == 1
    p.submit("x", queue="q")
    with pytest.raises(RateLimited):
        p.submit("x", queue="q")


def test_platform_failed_publish_releases_dedupe_key():
    m, a, b = mk_manager()
    p = Platform(m, state=MemoryStateStore())
    a.fail_next = PublishError("x")
    with pytest.raises(PublishError):
        p.submit("t", queue="q", idempotency_key="k")
    assert not p.submit("t", queue="q", idempotency_key="k").deduplicated


def test_outbox_atomic_with_business_write_and_relay(tmp_path):
    ob = SQLiteOutbox(str(tmp_path / "o.db"))
    conn = ob.connection
    conn.execute("CREATE TABLE biz(x)")
    conn.execute("BEGIN")
    conn.execute("INSERT INTO biz VALUES (1)")
    ob.enqueue(build_envelope("t", "q"), connection=conn)
    conn.execute("ROLLBACK")  # business tx fails -> no job
    assert ob.counts() == {}
    conn.execute("BEGIN")
    e = build_envelope("t", "q")
    ob.enqueue(e, connection=conn); ob.enqueue(e, connection=conn)  # duplicate ignored
    conn.execute("COMMIT")
    assert ob.counts() == {"pending": 1}
    m, a, b = mk_manager()
    relay = OutboxRelay(ob, m, backoff_base=0.0)
    a.fail_next = PublishError("down")
    assert relay.run_once()["retried"] == 1
    time.sleep(0.01)
    assert relay.run_once()["sent"] == 1 and ob.counts() == {"sent": 1}


def test_outbox_relay_dead_after_max_attempts(tmp_path):
    ob = SQLiteOutbox(str(tmp_path / "o.db"))
    ob.enqueue(build_envelope("t", "q", delay=0))
    m, a, b = mk_manager()
    relay = OutboxRelay(ob, m, max_attempts=1)
    a.fail_next = PublishError("down")
    assert relay.run_once()["dead"] == 1
    assert ob.requeue_dead() == 1


def test_sqlite_state_store(tmp_path):
    s = SQLiteStateStore(str(tmp_path / "s.db"))
    assert s.set_nx("k", "v", 10) and not s.set_nx("k", "w", 10)
    s.delete("k")
    assert s.get("k") is None


# ---------------------------------------------------------------- ingestion
def test_ingest_commits_only_after_handoff():
    src, dst = MemoryBroker("src"), MemoryBroker("dst")
    p = Platform(BrokerManager({"dst": dst}), project="svc")
    ing = EventIngestor(src, ["events"], p, lambda e: ("do.it", [e.kwargs["id"]], {}) if e.kwargs.get("id") else None,
                        poll_timeout=0.05)
    src.publish(build_envelope("evt", "events", kwargs={"id": 1}))
    src.publish(build_envelope("evt", "events", kwargs={}))
    ing.run_once(); ing.run_once()
    assert ing.counters == {"ingested": 1, "ignored": 1, "failed": 0}
    dst.fail_next = PublishError("down")
    src.publish(build_envelope("evt", "events", kwargs={"id": 2}))
    ing.run_once()
    assert ing.counters["failed"] == 1 and src.queue_depth("events") == 1  # redelivered, not lost


# ---------------------------------------------------------------- adapters against fakes
class FakeChannel:
    is_closed = False
    def __init__(self): self.sent, self.queues, self.fail = [], {}, None
    def confirm_delivery(self): pass
    def basic_qos(self, **k): pass
    def queue_declare(self, queue, **k): self.queues[queue] = k
    def basic_publish(self, ex, rk, body, props, mandatory=False):
        if self.fail: raise self.fail
        self.sent.append((rk, body, props))
class FakeConn:
    def __init__(self, ch): self.ch = ch
    def channel(self): return self.ch


def test_rabbitmq_publish_delay_buckets_and_errors():
    assert pick_bucket(0.5) is None and pick_bucket(40) == 30 and pick_bucket(10**6) == 21_600
    ch = FakeChannel()
    a = RabbitMQAdapter("r", "amqp://x", connection_factory=lambda: FakeConn(ch))
    r = a.publish(build_envelope("t", "q", priority="critical"))
    assert r.confirmed and ch.sent[0][0] == "q" and ch.sent[0][2].priority == 9
    assert ch.queues["q"]["arguments"]["x-max-priority"] == 9
    a.publish(build_envelope("t", "q", delay=45))
    assert ch.sent[1][0] == "q.delay.30"
    import pika.exceptions as pe
    ch.fail = pe.NackError([])
    with pytest.raises(PublishError) as ei:
        a.publish(build_envelope("t", "q"))
    assert not isinstance(ei.value, PublishOutcomeUnknown)
    ch.fail = ConnectionError("lost")
    with pytest.raises(PublishOutcomeUnknown):
        a.publish(build_envelope("t", "q"))
    assert RabbitMQAdapter("q", "amqp://x", queue_type="quorum").capabilities.priority is False


class FakeMsg:
    def __init__(self, v): self._v = v
    def topic(self): return "t"
    def partition(self): return 0
    def offset(self): return 5
class FakeProducer:
    def __init__(self, err=None, report=True): self.err, self.report, self.keys = err, report, []
    def produce(self, topic, value, key, headers, on_delivery):
        self.keys.append(key)
        if self.report: on_delivery(self.err, FakeMsg(value))
    def flush(self, t): pass


def test_kafka_publish_outcomes():
    p = FakeProducer()
    k = KafkaAdapter("k", "x", producer_factory=lambda c: p)
    r = k.publish(build_envelope("t", "topic", partition_key="user-1"))
    assert r.native_id == "t[0]@5" and p.keys == [b"user-1"]
    with pytest.raises(PublishOutcomeUnknown):
        KafkaAdapter("k", "x", producer_factory=lambda c: FakeProducer(report=False)).publish(build_envelope("t", "q"))
    with pytest.raises(PublishError):
        KafkaAdapter("k", "x", producer_factory=lambda c: FakeProducer(err="boom")).publish(build_envelope("t", "q"))


class FakeResp:
    def __init__(self, status, body): self.status, self._b = status, json.dumps(body).encode()
    def read(self): return self._b
    def __enter__(self): return self
    def __exit__(self, *a): pass


def test_bullmq_bridge_mapping_and_errors():
    seen = {}
    def opener(req, t):
        seen["body"] = json.loads(req.data); seen["auth"] = req.get_header("Authorization")
        return FakeResp(200, {"id": "j1"})
    a = BullMQBridgeAdapter("bq", "http://bridge", token="tok", opener=opener)
    e = build_envelope("t", "q", priority="critical", delay=2)
    assert a.publish(e).native_id == "j1"
    assert seen["body"]["jobId"] == e.job_id and seen["body"]["opts"]["priority"] == 1 and seen["auth"] == "Bearer tok"
    def boom(req, t): raise urllib.error.URLError("down")
    with pytest.raises(PublishOutcomeUnknown):
        BullMQBridgeAdapter("bq", "http://b", opener=boom).publish(e)
    def bad(req, t): raise urllib.error.HTTPError("u", 400, "bad", {}, None)
    with pytest.raises(PublishError) as ei:
        BullMQBridgeAdapter("bq", "http://b", opener=bad).publish(e)
    assert not isinstance(ei.value, PublishOutcomeUnknown)


class FakeSQS:
    def __init__(self): self.calls, self.msgs = [], []
    def send_message(self, **kw):
        self.calls.append(kw); self.msgs.append({"ReceiptHandle": "h", "Body": kw["MessageBody"]})
        return {"MessageId": "m1"}
    def receive_message(self, **kw): return {"Messages": self.msgs[:1]}
    def delete_message(self, **kw): self.calls.append(("del", kw)); self.msgs.clear()
    def change_message_visibility(self, **kw): self.calls.append(("vis", kw))


def test_sqs_fifo_delay_limits_and_ack():
    c = FakeSQS()
    a = SQSAdapter("s", queue_urls={"q": "https://x/q", "f": "https://x/f.fifo"}, client=c)
    a.publish(build_envelope("t", "q", delay=30))
    assert c.calls[0]["DelaySeconds"] == 30
    with pytest.raises(UnsupportedFeature):
        a.publish(build_envelope("t", "q", delay=1000))
    a.publish(build_envelope("t", "f", partition_key="u1"))
    assert c.calls[-1]["MessageGroupId"] == "u1" and "DelaySeconds" not in c.calls[-1]
    d = a.consume("q", 0)
    d.ack()
    assert c.calls[-1][0] == "del"
