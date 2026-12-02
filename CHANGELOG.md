# Changelog

## 0.2.0
- `SDK` facade: queue/profile/task/periodic registry, topology validation, manifests.
- Reliability: mandatory time limits with late acks, derived Redis visibility timeout, retry presets,
  pluggable dead-letter sinks (Redis stream + replay CLI), idempotency guard.
- Single-leader scheduling (RedBeat) and a platform scheduler that needs no project code.
- Publish-only `SDKClient`, status envelope, authenticated HTTP gateway.
- Prometheus metrics (multiprocess-safe), worker liveness file, JSON logs with correlation IDs.
- `celery-sdk` CLI: worker, beat, scheduler, topology, manifest, queues, doctor, healthcheck, dlq, config.
- Security: secrets excluded from `repr`, TLS options, task-name prefix enforcement, `shared=False` tasks.
- Backend-independent `Priority` (Redis and RabbitMQ directions differ).

## 0.1.0
- Initial config validation and app factory.
