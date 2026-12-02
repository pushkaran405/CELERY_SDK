# Architecture

**Model:** shared platform, not a shared worker. Every project keeps its own image (its own dependencies) but
shares the broker, the scheduler, the conventions and the tooling. Each image runs several *profiles*.

| Module | Responsibility |
|---|---|
| `config` | validated immutable settings, secrets hidden |
| `sdk` | `SDK` facade: `queue`, `profile`, `task`, `periodic`, `validate`, `send` |
| `registry` / `topology` | declarations and static validation (dead queues, limits vs visibility timeout, pools, schedules) |
| `_conf` | Celery settings: serializers, priorities, TLS, visibility timeout, limits, events |
| `task` / `retry` / `dlq` / `idempotency` | reliability: bounded retries, DLQ with redaction, idempotent execution |
| `scheduling` / `scheduler_service` | cron/interval, lint, RedBeat leader election, manifest-driven platform scheduler |
| `manifest` / `client` / `status` / `gateway` | publish by name without task code; HTTP front door for non-Python callers |
| `metrics` / `health` / `logs` / `signals` | Prometheus, liveness, JSON logs, correlation IDs |
| `cli` | `celery-sdk` commands |

## Cost levers (where the savings come from)
1. One broker and **one scheduler process** for all projects (`celery-sdk scheduler`) instead of one Beat (importing heavy code) each.
2. **Profiles**: I/O work on a few threads; ML on memory-capped prefork workers that scale on queue depth, to zero when idle (KEDA example).
3. Slim publish-only `SDKClient` in APIs: no torch/whisper in API or runner images.
4. Replace DB polling loops with queued tasks; replace in-process APScheduler with `@sdk.periodic`.
5. Visibility into waste: queue depth, wait time and duration metrics per project/queue.

## Delivery semantics
At-least-once. With default early acks a worker crash loses the in-flight task; with `acks_late` it is redelivered, so
use `idempotency_key` for side effects. The idempotency guard has two states (`running` lock, `done` marker) and
releases the lock on failure so retries can proceed.

## Priorities
Redis uses 4 steps (0,3,6,9; lower first) as separate lists `queue`, `queue\x06\x163`, ... ; RabbitMQ needs `x-max-priority`
(declared automatically). `Priority` hides the difference. Redis `queue_order_strategy=priority` is enabled.
