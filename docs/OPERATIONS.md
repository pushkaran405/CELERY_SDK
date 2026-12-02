# Operations

## Deploy checklist
1. CI: `celery-sdk topology --app <app> --strict` (fails on dead queues, unsafe limits, unacknowledged high-frequency crons).
2. Export manifests in CI (`celery-sdk manifest`) and mount them into the platform scheduler.
3. Run one container per profile (`worker --profile X`); heavy profiles get memory limits and KEDA scaling.
4. Run exactly one `scheduler` (or one `beat` per project); RedBeat's lock makes extra replicas standby, not duplicates.
5. `celery-sdk doctor --app <app>` after each deploy.

## Health
Container: `HEALTHCHECK celery-sdk healthcheck --max-age 90` (file touched on every worker heartbeat).
Prometheus: scrape `--metrics-port` (set before other code imports `prometheus_client`; multiprocess dir is created automatically).
Suggested alerts: `celery_sdk_queue_depth` growing for 10 min; `celery_sdk_task_queue_wait_seconds` p95 high;
failure ratio of `celery_sdk_task_total{state="failure"}`; DLQ count from `doctor`.

## Dead letters
```bash
celery-sdk dlq list --app ...            # newest first
celery-sdk dlq replay --app ... --id 1700-0   # records are deleted only after a successful publish
celery-sdk dlq purge --app ... --yes
```
Payloads are redacted by key name (`password`, `token`, `secret`, `authorization`, `api_key`, + `CELERY_SDK_DLQ_REDACT_KEYS`).
Set `CELERY_SDK_DLQ_INCLUDE_PAYLOAD=false` for tasks carrying personal data; such records cannot be replayed.

## Gateway
Set `CELERY_BROKER_URL` for `SDKClient.from_env`; set `CELERY_SDK_NAMESPACE` unless passing
`namespace=` explicitly.

```bash
export CELERY_SDK_GATEWAY_KEYS='{"crm":{"key_sha256":"<sha256 of key>","tasks":["billing.*"]}}'
uvicorn --factory mygateway:make_app      # make_app() -> create_gateway_app(SDKClient.from_env([...]), load_callers_from_env())
```
Put it behind TLS. Keys are compared by SHA-256 digest in constant time; rotate by adding a second caller entry.

## Redis
`maxmemory-policy noeviction`, AOF on. Size `maxmemory` for backlog peaks. Use separate DB numbers (or instances) for
broker and results. Workers killed by OOM with `acks_late` are redelivered; `reject_on_worker_lost` can create poison-message loops, so it is off by default.
