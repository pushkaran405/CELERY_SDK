import pytest

from celery_sdk import CelerySDKConfig, SDK
from celery_sdk.cli import build_worker_argv


def make(**kw):
    return SDK(CelerySDKConfig(namespace="ai", broker_url="redis://h:6379/0", **kw), state_client=None)


def _noop():
    return 1


def test_unconsumed_queue_is_an_error():
    sdk = make()
    sdk.task("ai.score", queue="cognitive-scoring")(_noop)
    report = sdk.validate()
    assert not report.ok
    assert any("ai.cognitive-scoring" in e and "no worker profile" in e for e in report.errors)


def test_profile_fixes_error():
    sdk = make()
    sdk.task("ai.score", queue="scoring")(_noop)
    sdk.profile("scoring", ["scoring"])
    assert sdk.validate().ok


def test_replacing_default_profile():
    sdk = make()
    sdk.profile("default", ["default", "bulk"], concurrency=4)
    assert sdk.registry.profiles["default"].queues == ("ai.default", "ai.bulk")


def test_duplicate_profile_rejected():
    sdk = make()
    sdk.profile("ml", ["ml"])
    with pytest.raises(ValueError):
        sdk.profile("ml", ["ml"])


def test_unrouted_queue_warning():
    sdk = make()
    sdk.profile("x", ["unused"])
    assert any("no task is routed" in w for w in sdk.validate().warnings)


def test_thread_pool_time_limit_warning():
    sdk = make()
    sdk.task("ai.io", queue="io", time_limit=30)(_noop)
    sdk.profile("io", ["io"], pool="threads", concurrency=20)
    assert any("does not enforce" in w for w in sdk.validate().warnings)


def test_acks_late_warns_for_non_idempotent():
    sdk = make(acks_late=True)
    sdk.task("ai.t")(_noop)
    assert any("acks_late" in w for w in sdk.validate().warnings)


def test_exit_codes():
    sdk = make()
    sdk.task("ai.t", queue="nope")(_noop)
    assert sdk.validate().exit_code() == 1
    ok = make()
    assert ok.validate().exit_code(strict=False) == 0


@pytest.mark.parametrize("kwargs", [
    dict(pool="bogus"), dict(concurrency=0), dict(pool="threads", max_memory_mb=10),
    dict(pool="threads", autoscale=(4, 1)), dict(autoscale=(1, 3)),
])
def test_bad_profiles(kwargs):
    with pytest.raises(ValueError):
        make().profile("p", ["q"], **kwargs)


def test_worker_argv():
    sdk = make()
    sdk.profile("ml", ["ml"], concurrency=2, max_memory_mb=2048, max_tasks_per_child=50)
    argv = build_worker_argv(sdk, sdk.registry.profiles["ml"])
    assert argv[:3] == ["worker", "--queues", "ai.ml"]
    assert "--max-memory-per-child" in argv and argv[argv.index("--max-memory-per-child") + 1] == str(2048 * 1024)
    assert argv[argv.index("--concurrency") + 1] == "2"
    assert "-E" in argv and "ai-ml@%h" in argv
    sdk.profile("auto", ["auto"], autoscale=(8, 1))
    argv = build_worker_argv(sdk, sdk.registry.profiles["auto"])
    assert "--autoscale" in argv and "--concurrency" not in argv
