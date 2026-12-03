# Multi-broker platform (v0.3)

## Design
- **One envelope** (`JobEnvelope`, versioned JSON) is the contract for Python, Node and Go. Transport metadata never leaks into it.
- **Adapters, not a fake universal API.** Each adapter declares `BrokerCapabilities`; impossible requirements raise `UnsupportedFeature`, soft ones (priority, ordering) become receipt warnings (or errors with `strict_capabilities`).
- **Two execution paths.** `redis`/`celery` adapters publish through Celery (existing workers, DLQ, topology unchanged). `rabbitmq`/`kafka`/`sqs`/`memory` carry the envelope and run in `NativeWorker`. `bullmq` goes through the Node bridge and executes in Node.

| Adapter | Delay | Priority | Ordering | Replay | Consumed by |
|---|---|---|---|---|---|
| redis / celery | yes | yes | no | no | Celery |
| rabbitmq (classic) | bucketed TTL queues | yes | no | no | NativeWorker |
| rabbitmq (quorum) | bucketed | no | no | no | NativeWorker |
| kafka | no | no | per key | yes | NativeWorker / EventIngestor |
| sqs | <= 900 s | no | FIFO groups | no | NativeWorker |
| bullmq (bridge) | yes | yes | no | no | Node worker |

## Correctness rules built in
- **Ambiguous publish** (`PublishOutcomeUnknown`) never fails over to another broker unless `failover_on_unknown: true` *and* the job has an `idempotency_key`. Retrying on the same broker is safe: `job_id` is stable (also the Celery task id and BullMQ jobId).
- **Canary** buckets by `crc32(job_id)`, so retries stay on the same side.
- **Shadow** copies carry `x-sdk-shadow` and are skipped by `NativeWorker`; shadowing to Celery/BullMQ is rejected at config load because they would run side effects.
- **Circuit breaker** per broker; an open breaker raises `BrokerUnavailable` (fails over only if allowed).
- **Outbox**: `SQLiteOutbox.enqueue(env, connection=your_conn)` joins your DB transaction; `OutboxRelay` publishes with leases, backoff, dead state. Duplicates possible, hence idempotency.
- **Ingestion**: `EventIngestor` commits the Kafka offset only after the outbox write / confirmed publish; job ids are deterministic from the event.
- **NativeWorker** acks only after the outcome is durable (done, retry re-published, or DLQ written); early-arriving delayed messages are re-delayed.

## Quick start
```python
platform = Platform.from_settings("brokers.yaml", manifests=["manifests/billing.json"],
                                  state=RedisStateStore(redis_client))
platform.submit("notify.email", ["a@b.c"], idempotency_key="welcome:42", allow_failover=True)
```
Run the Node bridge: `cd bridge/bullmq-bridge && npm i && BRIDGE_TOKEN=... REDIS_URL=... node index.js`.

## Tested vs not tested
Unit-tested: envelope, routing, canary, failover rules, breaker, worker runtime, outbox, ingestion, and the RabbitMQ/Kafka/SQS/BullMQ adapters against **fakes**. **Not** tested against live brokers: run integration tests (docker compose with RabbitMQ, Kafka, Redis) before production. Known gaps: no time-limit enforcement in `NativeWorker`, outbox is SQLite only (schema provided for Postgres), no workflow chains/groups yet, no CLI subcommands for the new layer yet.
