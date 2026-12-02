# celery-sdk

One Celery platform SDK for every project: shared broker, one scheduler, per-project images, and
worker **profiles** so heavy ML workers scale independently of light I/O workers.

```
API (any project) ──SDKClient / HTTP gateway──▶  shared broker  ──▶ <project>.<queue>
                                                       ├─▶ light profile   (threads, N=50)
                                                       ├─▶ ml profile      (prefork, memory-capped, scale on depth)
platform scheduler (1 process, leader-elected, no project code) ──▶ publishes by name from manifests
```

## Install
```bash
pip install "celery-sdk[scheduler,metrics]"        # worker side
pip install celery-sdk                              # publish-only side (API)
pip install "celery-sdk[gateway]"                   # HTTP gateway for non-Python callers
```

## Quick start
```python
# myproject/celery_app.py
from celery_sdk import SDK, Priority, Retry

sdk = SDK.from_env("billing")          # CELERY_BROKER_URL required
app = sdk.app                          # plain Celery app

sdk.profile("light", ["default", "emails"], pool="threads", concurrency=50)
sdk.profile("ml", ["ml"], concurrency=2, max_memory_mb=3072, max_tasks_per_child=50)

@sdk.task("billing.charge", priority=Priority.CRITICAL, time_limit=60,
          retry=Retry.transient(max_retries=5), idempotency_key=lambda order_id, *_, **__: order_id)
def charge(order_id, amount_cents): ...

@sdk.periodic(cron="0 2 * * *", time_limit=1800)
def nightly_reconcile(): ...
```
```bash
celery-sdk topology --app myproject.celery_app:sdk --strict   # CI gate
celery-sdk worker   --app myproject.celery_app:sdk --profile ml --metrics-port 9101
celery-sdk manifest --app myproject.celery_app:sdk -o manifests/billing.json
celery-sdk scheduler -m manifests/billing.json -m manifests/ai.json   # ONE for the platform
```
Publishing from an API **without importing task code**:
```python
from celery_sdk import SDKClient
client = SDKClient.from_env(["manifests/billing.json"], namespace="billing")
handle = client.send("billing.charge", ["o-1", 4200], priority="critical")
client.status(handle.task_id)          # {state: queued|running|retrying|succeeded|failed|cancelled, ...}
```

## What it guarantees
| Concern | Behaviour |
|---|---|
| Dead queues | `topology` (and `worker` start-up) **fails** if any task/schedule routes to a queue no profile consumes |
| Duplicate runs | time limits are required with `acks_late`; Redis visibility timeout is derived from the longest limit; `idempotency_key` guards side effects |
| Retries | only transient errors (`TransientError`, `ConnectionError`, `TimeoutError`) with backoff + jitter; domain errors fail once |
| Failed work | exhausted tasks go to a capped Redis-stream DLQ (secrets redacted); `celery-sdk dlq list/replay/purge` |
| Scheduling | RedBeat leader lock (failover ≤ 60 s); schedules above 1 run / 5 min must be acknowledged with `high_frequency=True` |
| Isolation | queues are `<namespace>.<name>`; task names must start with `<namespace>.`; tasks never leak between apps in one process |
| Secrets | URLs are excluded from `repr`; `celery-sdk config` masks passwords; TLS options supported |
| Priorities | `Priority.CRITICAL..LOW` mapped correctly for Redis (lower first) and RabbitMQ (higher first) |
| Observability | Prometheus (`celery_sdk_task_total`, `_duration_seconds`, `_queue_wait_seconds`, `_queue_depth`), JSON logs with correlation IDs (never task args), worker liveness file, `doctor` |

## Configuration (environment)
`CELERY_SDK_NAMESPACE`, `CELERY_BROKER_URL`, `CELERY_RESULT_BACKEND`, `CELERY_SDK_STATE_REDIS_URL`,
`CELERY_SDK_KEY_PREFIX`, `CELERY_SDK_ACKS_LATE`, `CELERY_SDK_DEFAULT_TIME_LIMIT_SECONDS` (default 600; `none` disables),
`CELERY_SDK_DEFAULT_SOFT_TIME_LIMIT_SECONDS` (540), `CELERY_SDK_VISIBILITY_TIMEOUT_SECONDS`, `CELERY_SDK_SSL_*`,
`CELERY_SDK_TIMEZONE`, `CELERY_SDK_SCHEDULER` (`auto|redbeat|default`), `CELERY_SDK_METRICS_PORT`, `CELERY_SDK_LOG_JSON`,
`CELERY_SDK_ENFORCE_TASK_PREFIX`, `CELERY_SDK_DLQ_*`, `CELERY_SDK_GATEWAY_KEYS` (see `docs/OPERATIONS.md`).

## Known limits (read these)
- Hard/soft time limits work only in the **prefork** pool; thread/gevent pools need client-side timeouts (topology warns).
- Redis is a single point of failure on one VM; use persistence (`deploy/redis.conf.example`) and backups, or move to managed Redis/RabbitMQ.
- Celery's Redis **result** backend has no key prefix; use a separate DB number for results.
- `queued` status also covers unknown/expired task IDs (Celery cannot distinguish them).
- Per-project Redis ACLs and `key_prefix` isolation are not a hard security boundary; test ACL patterns with your Celery/kombu versions.
- Kafka is intentionally outside the SDK (consume events, then enqueue SDK tasks).

See `docs/ARCHITECTURE.md`, `docs/OPERATIONS.md`, `docs/MIGRATION.md`, `deploy/`, `examples/`.
