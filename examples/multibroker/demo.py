"""Runs offline: python examples/multibroker/demo.py"""
from celery_sdk import MemoryBroker, NativeWorker, Platform, BrokerManager, Retry, TransientError
from celery_sdk.state import Idempotency, MemoryStateStore

broker = MemoryBroker("local")
platform = Platform(BrokerManager({"local": broker}), project="demo", state=MemoryStateStore())
worker = NativeWorker(broker, ["demo.default"], idempotency=Idempotency(MemoryStateStore()), poll_timeout=0.1)

@worker.task("demo.hello", retry=Retry.transient(max_retries=2))
def hello(name): print("hello", name)

platform.submit("demo.hello", ["world"], queue="demo.default", idempotency_key="greet:world")
platform.submit("demo.hello", ["world"], queue="demo.default", idempotency_key="greet:world")  # deduped
worker.run_once()
print(worker.counters)
