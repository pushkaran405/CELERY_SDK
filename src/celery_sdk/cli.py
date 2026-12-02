"""``celery-sdk`` command line.

    celery-sdk worker   --app myproj.celery_app:sdk --profile ml
    celery-sdk beat     --app myproj.celery_app:sdk
    celery-sdk scheduler --manifest billing.json --manifest ai.json
    celery-sdk topology --app myproj.celery_app:sdk --strict
    celery-sdk manifest --app myproj.celery_app:sdk -o manifest.json
    celery-sdk doctor | queues | healthcheck | dlq list|replay|purge | config
"""
from __future__ import annotations

import argparse
import importlib
import json
import os
import sys
import tempfile
from typing import Any, Sequence

from celery_sdk.config import CelerySDKConfig
from celery_sdk.manifest import Manifest, export_manifest
from celery_sdk.registry import ProfileSpec
from celery_sdk.sdk import SDK


def load_sdk(target: str | None) -> SDK:
    target = target or os.environ.get("CELERY_SDK_APP")
    if not target or ":" not in target:
        raise SystemExit("error: pass --app module:attribute (or set CELERY_SDK_APP)")
    module_name, attr = target.split(":", 1)
    sys.path.insert(0, os.getcwd())
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise SystemExit(f"error: cannot import {module_name!r}: {exc}") from exc
    sdk = getattr(module, attr, None)
    if not isinstance(sdk, SDK):
        raise SystemExit(f"error: {target!r} is not a celery_sdk.SDK instance")
    return sdk


def build_worker_argv(
    sdk: SDK,
    profile: ProfileSpec,
    *,
    loglevel: str | None = None,
    concurrency: int | None = None,
    hostname: str | None = None,
) -> list[str]:
    argv = [
        "worker",
        "--queues",
        ",".join(profile.queues),
        "--pool",
        profile.pool,
        "--prefetch-multiplier",
        str(profile.prefetch_multiplier),
        "--hostname",
        hostname or f"{sdk.config.namespace}-{profile.name}@%h",
        "--loglevel",
        (loglevel or sdk.config.log_level).upper(),
    ]
    if profile.autoscale and concurrency is None:
        argv += ["--autoscale", f"{profile.autoscale[0]},{profile.autoscale[1]}"]
    else:
        argv += ["--concurrency", str(concurrency or profile.concurrency)]
    if profile.max_memory_mb:
        argv += ["--max-memory-per-child", str(profile.max_memory_mb * 1024)]  # Celery wants KiB
    if profile.max_tasks_per_child:
        argv += ["--max-tasks-per-child", str(profile.max_tasks_per_child)]
    if sdk.config.events_enabled:
        argv.append("-E")
    return argv


def _cmd_worker(args: argparse.Namespace) -> int:
    from celery_sdk.health import install_worker_heartbeat

    sdk = load_sdk(args.app)
    profile = sdk.registry.profiles.get(args.profile)
    if profile is None:
        names = ", ".join(sorted(sdk.registry.profiles))
        print(f"error: unknown profile {args.profile!r} (declared: {names})", file=sys.stderr)
        return 2
    if not args.skip_validation:
        report = sdk.validate()
        if not report.ok:
            print(report.render(), file=sys.stderr)
            print("refusing to start: fix the topology errors above (or --skip-validation)", file=sys.stderr)
            return 1
    install_worker_heartbeat(sdk.config.health_file)
    port = args.metrics_port or sdk.config.metrics_port
    if port:
        _setup_metrics(sdk, int(port))
    sdk.app.start(
        build_worker_argv(
            sdk, profile, loglevel=args.loglevel, concurrency=args.concurrency, hostname=args.hostname
        )
    )
    return 0


def _setup_metrics(sdk: SDK, port: int) -> None:
    # Must happen before prometheus_client is imported by anything else in this process.
    os.environ.setdefault("PROMETHEUS_MULTIPROC_DIR", tempfile.mkdtemp(prefix="celery-sdk-prom-"))
    from celery import signals

    from celery_sdk import metrics

    metrics.install_task_metrics(sdk.config.namespace)

    def _start(**_: Any) -> None:
        collectors = []
        client = sdk.state_client
        if client is not None and sdk.config.transport == "redis":
            collectors.append(
                metrics.QueueDepthCollector(
                    client, sdk.config.namespace, sorted(sdk.registry.queues), sdk.config.key_prefix
                )
            )
        metrics.start_metrics_server(port, collectors)

    signals.worker_ready.connect(_start, weak=False)


def _cmd_beat(args: argparse.Namespace) -> int:
    sdk = load_sdk(args.app)
    report = sdk.validate()
    if not report.ok:
        print(report.render(), file=sys.stderr)
        return 1
    sdk.app.start(["beat", "--loglevel", (args.loglevel or sdk.config.log_level).upper()])
    return 0


def _cmd_scheduler(args: argparse.Namespace) -> int:
    from celery_sdk.scheduler_service import create_scheduler_app

    config = CelerySDKConfig.from_env(namespace=args.namespace or "platform")
    manifests = [Manifest.load(p) for p in args.manifest]
    app = create_scheduler_app(config, manifests)
    app.start(["beat", "--loglevel", (args.loglevel or config.log_level).upper()])
    return 0


def _cmd_topology(args: argparse.Namespace) -> int:
    sdk = load_sdk(args.app)
    report = sdk.validate()
    if args.json:
        print(json.dumps({"errors": report.errors, "warnings": report.warnings}, indent=2))
    else:
        print(report.render())
    return report.exit_code(strict=args.strict)


def _cmd_manifest(args: argparse.Namespace) -> int:
    sdk = load_sdk(args.app)
    text = json.dumps(export_manifest(sdk), indent=2, sort_keys=True) + "\n"
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(text)
        print(f"wrote {args.output}")
    else:
        sys.stdout.write(text)
    return 0


def _cmd_queues(args: argparse.Namespace) -> int:
    """Print Redis list keys per queue (for KEDA / redis-cli / alerts)."""
    from celery_sdk.metrics import queue_keys

    sdk = load_sdk(args.app)
    for queue in sorted(sdk.registry.queues):
        consumers = ",".join(p.name for p in sdk.registry.profiles_for(queue)) or "NONE"
        keys = " ".join(repr(k) for k in queue_keys(queue, sdk.config.key_prefix))
        print(f"{queue}\tconsumers={consumers}\tkeys={keys}")
    return 0


def _cmd_config(args: argparse.Namespace) -> int:
    sdk = load_sdk(args.app)
    print(json.dumps(sdk.config.redacted(), indent=2, default=str))
    return 0


def _cmd_healthcheck(args: argparse.Namespace) -> int:
    from celery_sdk.health import check_health_file

    path = args.file or os.environ.get("CELERY_SDK_HEALTH_FILE", "/tmp/celery-sdk-worker.alive")
    ok = check_health_file(path, args.max_age)
    if not ok:
        print(f"unhealthy: {path} missing or older than {args.max_age}s", file=sys.stderr)
    return 0 if ok else 1


def _cmd_doctor(args: argparse.Namespace) -> int:
    from celery_sdk.app import check_broker_connection
    from celery_sdk.metrics import queue_depth

    sdk = load_sdk(args.app)
    failed = False
    print(f"project   : {sdk.config.namespace}  transport={sdk.config.transport}")

    report = sdk.validate()
    print(f"topology  : {'OK' if report.ok else 'ERRORS'} ({len(report.warnings)} warnings)")
    if report.errors or report.warnings:
        print(report.render())
    failed |= not report.ok

    try:
        check_broker_connection(sdk.app)
        print("broker    : reachable")
    except Exception as exc:  # noqa: BLE001
        print(f"broker    : UNREACHABLE ({type(exc).__name__})")
        failed = True

    client = sdk.state_client
    if client is None:
        print("state     : not configured (DLQ/idempotency disabled)")
    else:
        try:
            client.ping()
            print("state     : reachable")
            if sdk.config.transport == "redis":
                for queue in sorted(sdk.registry.queues):
                    print(f"depth     : {queue} = {queue_depth(client, queue, sdk.config.key_prefix)}")
            dlq = sdk.dlq
            if dlq is not None:
                print(f"dlq       : {dlq.count()} record(s)")
        except Exception as exc:  # noqa: BLE001
            print(f"state     : UNREACHABLE ({type(exc).__name__})")
            failed = True

    if not failed:
        try:
            pong = sdk.app.control.inspect(timeout=2).ping() or {}
            print(f"workers   : {len(pong)} responding")
        except Exception as exc:  # noqa: BLE001
            print(f"workers   : could not inspect ({type(exc).__name__})")
    return 1 if failed else 0


def _cmd_dlq(args: argparse.Namespace) -> int:
    sdk = load_sdk(args.app)
    store = sdk.dlq
    if store is None:
        print("error: no Redis state configured", file=sys.stderr)
        return 2
    if args.action == "list":
        for entry_id, record in store.list(args.limit):
            print(json.dumps({"id": entry_id, **{k: record.get(k) for k in (
                "task_name", "task_id", "queue", "exc_type", "exc_message", "retries", "failed_at")}}))
        print(f"total: {store.count()}", file=sys.stderr)
        return 0
    if args.action == "replay":
        def sender(name: str, a: list, k: dict, queue: str | None) -> Any:
            return sdk.send(name, a, k, **({"queue": queue} if queue else {}))

        done = store.replay(sender, ids=args.id or None, limit=args.limit)
        print(f"replayed {len(done)} record(s)")
        return 0
    if args.action == "purge":
        if not args.yes and not args.id:
            print("error: purging everything needs --yes", file=sys.stderr)
            return 2
        print(f"purged {store.purge(args.id or None)} record(s)")
        return 0
    return 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="celery-sdk", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    def with_app(p: argparse.ArgumentParser) -> argparse.ArgumentParser:
        p.add_argument("--app", "-A", help="module:attribute of the SDK instance (or CELERY_SDK_APP)")
        return p

    p = with_app(sub.add_parser("worker", help="run a worker profile"))
    p.add_argument("--profile", "-p", default="default")
    p.add_argument("--loglevel")
    p.add_argument("--concurrency", type=int)
    p.add_argument("--hostname")
    p.add_argument("--metrics-port", type=int)
    p.add_argument("--skip-validation", action="store_true")
    p.set_defaults(func=_cmd_worker)

    p = with_app(sub.add_parser("beat", help="run this project's leader-elected Beat"))
    p.add_argument("--loglevel")
    p.set_defaults(func=_cmd_beat)

    p = sub.add_parser("scheduler", help="run the single platform scheduler from manifests")
    p.add_argument("--manifest", "-m", action="append", required=True)
    p.add_argument("--namespace")
    p.add_argument("--loglevel")
    p.set_defaults(func=_cmd_scheduler)

    p = with_app(sub.add_parser("topology", help="validate queues/profiles/tasks/schedules"))
    p.add_argument("--strict", action="store_true", help="fail on warnings too")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_topology)

    p = with_app(sub.add_parser("manifest", help="export the routing manifest"))
    p.add_argument("--output", "-o")
    p.set_defaults(func=_cmd_manifest)

    with_app(sub.add_parser("queues", help="list queues and their Redis keys")).set_defaults(func=_cmd_queues)
    with_app(sub.add_parser("config", help="print the effective config (secrets masked)")).set_defaults(func=_cmd_config)
    with_app(sub.add_parser("doctor", help="check broker, state, topology and workers")).set_defaults(func=_cmd_doctor)

    p = sub.add_parser("healthcheck", help="exit 0 if the worker heartbeat file is fresh")
    p.add_argument("--file")
    p.add_argument("--max-age", type=float, default=60.0)
    p.set_defaults(func=_cmd_healthcheck)

    p = with_app(sub.add_parser("dlq", help="inspect / replay / purge the dead-letter queue"))
    p.add_argument("action", choices=["list", "replay", "purge"])
    p.add_argument("--limit", type=int, default=50)
    p.add_argument("--id", action="append", help="record id (repeatable)")
    p.add_argument("--yes", action="store_true")
    p.set_defaults(func=_cmd_dlq)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
