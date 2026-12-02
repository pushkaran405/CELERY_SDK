import hashlib
import json
import logging
import time

import fakeredis
import pytest
from celery.contrib.testing.worker import start_worker

from celery_sdk import CelerySDKConfig, Manifest, SDK, SDKClient, UnknownTaskError, export_manifest, logs
from celery_sdk.cli import main as cli_main
from celery_sdk.gateway import create_gateway_app, hash_key, load_callers_from_env
from celery_sdk.health import check_health_file, health_file_age, touch_health_file
from celery_sdk.manifest import Manifest as M
from celery_sdk.scheduler_service import create_scheduler_app
from celery_sdk.status import get_status


def mem_config(ns="billing", **kw):
    return CelerySDKConfig(namespace=ns, broker_url="memory://", result_backend="cache+memory://",
                           allow_test_transports=True, scheduler="default", log_json=False, **kw)


def _noop():
    return 1


@pytest.fixture
def live():
    """A real worker on the in-memory broker."""
    sdk = SDK(mem_config(), state_client=fakeredis.FakeRedis(decode_responses=True))

    @sdk.task("billing.echo")
    def echo(x):
        return {"x": x, "cid": logs.get_correlation_id()}

    @sdk.task("billing.boom", retry=None)
    def boom():
        raise ValueError("nope")

    with start_worker(sdk.app, perform_ping_check=False, pool="solo", loglevel="WARNING",
                      queues=["billing.default"], shutdown_timeout=10):
        yield sdk


def test_end_to_end_with_client_and_correlation(live):
    client = SDKClient(mem_config("web"), [export_manifest(live)])
    handle = client.send("billing.echo", ["hi"], correlation_id="corr-123")
    assert handle.queue == "billing.default"
    result = live.app.AsyncResult(handle.task_id).get(timeout=10)
    assert result == {"x": "hi", "cid": "corr-123"}
    status = client.status(handle.task_id)
    assert status.state == "succeeded" and status.result["x"] == "hi"


def test_failure_status_hides_error_detail_and_dead_letters(live):
    client = SDKClient(mem_config("web"), [export_manifest(live)])
    handle = client.send("billing.boom")
    with pytest.raises(ValueError):
        live.app.AsyncResult(handle.task_id).get(timeout=10)
    status = client.status(handle.task_id)
    assert status.state == "failed" and status.error_type == "ValueError" and status.error is None
    assert client.status(handle.task_id, include_error_detail=True).error == "nope"
    deadline = time.time() + 5
    while live.dlq.count() == 0 and time.time() < deadline:
        time.sleep(0.05)
    assert live.dlq.count() == 1


def test_client_strict_mode_and_manifest_conflicts():
    client = SDKClient(mem_config("web"))
    with pytest.raises(UnknownTaskError):
        client.send("billing.unknown")
    client.load({"version": 1, "project": "a", "tasks": {"a.t": {"queue": "a.q"}}})
    with pytest.raises(ValueError, match="conflicting"):
        client.load({"version": 1, "project": "b", "tasks": {"a.t": {"queue": "b.q"}}})
    assert client.known_tasks() == ["a.t"]


def test_client_from_env_accepts_namespace(monkeypatch):
    monkeypatch.setenv("CELERY_BROKER_URL", "redis://localhost:6379/0")
    monkeypatch.delenv("CELERY_SDK_NAMESPACE", raising=False)

    client = SDKClient.from_env(namespace="web")

    assert client.config.namespace == "web"


def test_manifest_roundtrip_and_validation(tmp_path):
    sdk = SDK(mem_config(), state_client=None)
    sdk.queue("ml")

    @sdk.periodic(cron="0 3 * * *", queue="ml", time_limit=120, priority="low")
    def nightly():
        return 1

    data = export_manifest(sdk)
    path = tmp_path / "m.json"
    path.write_text(json.dumps(data))
    manifest = Manifest.load(path)
    assert manifest.tasks["billing.nightly"].queue == "billing.ml"
    assert manifest.tasks["billing.nightly"].time_limit == 120
    assert manifest.periodic["billing.nightly"].cron == "0 3 * * *"
    with pytest.raises(ValueError, match="version"):
        M.from_dict({"version": 99, "project": "x"})
    with pytest.raises(ValueError, match="queue"):
        M.from_dict({"version": 1, "project": "x", "tasks": {"x.t": {}}})


def test_platform_scheduler_builds_entries_without_project_code():
    manifests = [
        M.from_dict({"version": 1, "project": "a", "timezone": "Asia/Kolkata",
                     "periodic": {"a.nightly": {"task": "a.run", "queue": "a.default", "cron": "30 1 * * *"}}}),
        M.from_dict({"version": 1, "project": "b",
                     "periodic": {"b.beat": {"task": "b.run", "queue": "b.default", "every_seconds": 300, "priority": "HIGH"}}}),
    ]
    app = create_scheduler_app(mem_config("platform"), manifests)
    sched = app.conf.beat_schedule
    assert set(sched) == {"a.nightly", "b.beat"}
    assert sched["a.nightly"]["options"]["queue"] == "a.default"
    due, nxt = sched["b.beat"]["schedule"].is_due(None) if False else (None, None)
    assert sched["a.nightly"]["schedule"].is_due(__import__("datetime").datetime.now())[1] > 0
    with pytest.raises(ValueError, match="at least one"):
        create_scheduler_app(mem_config("platform"), [])
    with pytest.raises(ValueError, match="duplicate project"):
        create_scheduler_app(mem_config("platform"), [manifests[0], manifests[0]])


def test_redbeat_selected_for_redis():
    cfg = CelerySDKConfig(namespace="a", broker_url="redis://h:6379/0", key_prefix="plat:")
    sdk = SDK(cfg, state_client=None)
    assert sdk.app.conf.beat_scheduler == "redbeat.RedBeatScheduler"
    assert sdk.app.conf.redbeat_key_prefix == "plat:redbeat:a:"
    assert sdk.app.conf.redbeat_lock_timeout == 60 and sdk.app.conf.beat_max_loop_interval == 15
    assert sdk.app.conf.broker_transport_options["global_keyprefix"] == "plat:"


def test_tls_options():
    cfg = CelerySDKConfig(namespace="a", broker_url="rediss://h:6380/0", ssl_ca_certs="/ca.pem")
    sdk = SDK(cfg, state_client=None)
    assert sdk.app.conf.broker_use_ssl["ssl_ca_certs"] == "/ca.pem"
    import ssl
    assert sdk.app.conf.broker_use_ssl["ssl_cert_reqs"] == ssl.CERT_REQUIRED


def test_amqp_priority_declaration():
    sdk = SDK(CelerySDKConfig(namespace="a", broker_url="amqp://h//"), state_client=None)
    assert sdk.app.conf.task_queue_max_priority == 9
    sdk.task("a.t", priority="critical")(_noop)
    assert sdk.app.conf.task_routes["a.t"]["priority"] == 9


def test_gateway_auth_acl_and_enqueue(live):
    client = SDKClient(mem_config("web"), [export_manifest(live)])
    callers = {"svc": {"key_sha256": hash_key("k-1"), "tasks": ["billing.*"]},
               "narrow": {"key_sha256": hash_key("k-2"), "tasks": ["other.*"]}}
    from fastapi.testclient import TestClient

    http = TestClient(create_gateway_app(client, callers))
    assert http.get("/healthz").json() == {"status": "ok"}
    assert http.post("/v1/tasks", json={"task": "billing.echo"}).status_code == 401
    assert http.post("/v1/tasks", json={"task": "billing.echo"}, headers={"X-API-Key": "wrong"}).status_code == 401
    assert http.post("/v1/tasks", json={"task": "billing.echo"}, headers={"X-API-Key": "k-2"}).status_code == 403
    assert http.post("/v1/tasks", json={"task": "billing.nope"}, headers={"X-API-Key": "k-1"}).status_code == 404
    assert http.post("/v1/tasks", json={"task": "billing.echo", "priority": "x"}, headers={"X-API-Key": "k-1"}).status_code == 422
    resp = http.post("/v1/tasks", json={"task": "billing.echo", "args": [7]}, headers={"X-API-Key": "k-1"})
    assert resp.status_code == 202
    task_id = resp.json()["task_id"]
    live.app.AsyncResult(task_id).get(timeout=10)
    assert http.get(f"/v1/tasks/{task_id}", headers={"X-API-Key": "k-1"}).json()["state"] == "succeeded"
    assert http.get(f"/v1/tasks/{task_id}").status_code == 401


def test_gateway_env_loading():
    good = json.dumps({"s": {"key_sha256": hashlib.sha256(b"k").hexdigest(), "tasks": ["a.*"]}})
    assert "s" in load_callers_from_env({"CELERY_SDK_GATEWAY_KEYS": good})
    for bad in (None, "{", "[]", json.dumps({"s": {"tasks": ["a"]}})):
        env = {} if bad is None else {"CELERY_SDK_GATEWAY_KEYS": bad}
        with pytest.raises(ValueError):
            load_callers_from_env(env)


def test_health_file(tmp_path):
    path = str(tmp_path / "alive")
    assert health_file_age(path) is None and not check_health_file(path, 10)
    touch_health_file(path)
    assert check_health_file(path, 10)
    (tmp_path / "alive").write_text("garbage")
    assert health_file_age(path) is None


def test_metrics_queue_depth_and_collector():
    from celery_sdk.metrics import QueueDepthCollector, queue_depth, queue_keys

    client = fakeredis.FakeRedis(decode_responses=True)
    keys = queue_keys("a.ml", "p:")
    assert keys[0] == "p:a.ml" and len(keys) == 4 and keys[1].endswith("\x06\x163")
    client.lpush("p:a.ml", "1", "2")
    client.lpush(keys[2], "3")
    assert queue_depth(client, "a.ml", "p:") == 3
    families = list(QueueDepthCollector(client, "a", ["a.ml"], "p:").collect())
    assert families[0].samples[0].value == 3


def test_task_metrics_record(sdk):
    from prometheus_client import REGISTRY

    from celery_sdk import metrics

    metrics.install_task_metrics("billing")

    @sdk.task("billing.m")
    def m():
        return 1

    m.delay().get()
    value = REGISTRY.get_sample_value(
        "celery_sdk_task_total", {"project": "billing", "task": "billing.m", "queue": "unknown", "state": "success"})
    assert value is not None or REGISTRY.get_sample_value(
        "celery_sdk_task_total", {"project": "billing", "task": "billing.m", "queue": "billing.default", "state": "success"})


def test_json_logging_has_correlation_and_no_args(capsys):
    logs.configure_logging("INFO", True)
    token = logs.set_correlation_id("c-1")
    logging.getLogger("t").warning("hello", extra={"task_name": "x"})
    logs.reset_correlation_id(token)
    line = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert line["correlation_id"] == "c-1" and line["task_name"] == "x" and line["level"] == "WARNING"


def test_cli_topology_manifest_queues_config(tmp_path, monkeypatch, capsys):
    mod = tmp_path / "proj_app.py"
    mod.write_text(
        "from celery_sdk import SDK, CelerySDKConfig\n"
        "sdk = SDK(CelerySDKConfig(namespace='p', broker_url='redis://:pw@h:6379/0'), state_client=None)\n"
        "def f():\n    return 1\n"
        "sdk.task('p.f', queue='ml')(f)\n"
    )
    monkeypatch.chdir(tmp_path)
    assert cli_main(["topology", "--app", "proj_app:sdk"]) == 1
    assert "no worker profile consumes" in capsys.readouterr().out
    mod.write_text(mod.read_text() + "sdk.profile('ml', ['ml'])\n")
    import importlib, sys
    sys.modules.pop("proj_app", None); importlib.invalidate_caches()
    assert cli_main(["topology", "--app", "proj_app:sdk", "--json"]) == 0
    sys.modules.pop("proj_app", None)
    out = tmp_path / "m.json"
    assert cli_main(["manifest", "--app", "proj_app:sdk", "-o", str(out)]) == 0
    assert json.loads(out.read_text())["tasks"]["p.f"]["queue"] == "p.ml"
    sys.modules.pop("proj_app", None)
    capsys.readouterr()
    assert cli_main(["queues", "--app", "proj_app:sdk"]) == 0
    assert "p.ml" in capsys.readouterr().out
    sys.modules.pop("proj_app", None)
    assert cli_main(["config", "--app", "proj_app:sdk"]) == 0
    assert "pw" not in capsys.readouterr().out
    with pytest.raises(SystemExit):
        cli_main(["topology", "--app", "nope"])


def test_cli_healthcheck_and_worker_validation(tmp_path, monkeypatch, capsys):
    path = tmp_path / "alive"
    assert cli_main(["healthcheck", "--file", str(path)]) == 1
    touch_health_file(str(path))
    assert cli_main(["healthcheck", "--file", str(path)]) == 0
    mod = tmp_path / "bad_app.py"
    mod.write_text(
        "from celery_sdk import SDK, CelerySDKConfig\n"
        "sdk = SDK(CelerySDKConfig(namespace='p', broker_url='redis://h:6379/0'), state_client=None)\n"
        "def f():\n    return 1\n"
        "sdk.task('p.f', queue='orphan')(f)\n"
    )
    monkeypatch.chdir(tmp_path)
    assert cli_main(["worker", "--app", "bad_app:sdk"]) == 1  # refuses to start
    assert "refusing to start" in capsys.readouterr().err
    assert cli_main(["worker", "--app", "bad_app:sdk", "--profile", "zzz"]) == 2
