# Celery SDK

A small Python SDK for consistent Celery app configuration across projects. The
target deployment shares a broker and infrastructure, not a worker process:
each project keeps its task code, dependencies, release cycle, queue, and worker
container independent. The SDK configures Celery and provides task defaults; it
does not provision Redis, deploy containers, or replace project-level
observability and operations.

## Architecture

```text
Project API -> shared Redis broker -> project-specific queue
                                      -> that project's worker container
```

For example, `billing` publishes to `billing.default`, and only the billing
worker consumes that queue. Queue namespacing helps keep workloads observable
and separated, but is not a security boundary. Restrict broker network access
and credentials as well. The reference targets a shared Redis broker; the SDK
also accepts RabbitMQ URLs supported by Celery.

## Install

Install the SDK into each Python project that publishes or executes Celery
tasks:

```shell
pip install ".[redis,monitoring]"
```

The `redis` extra installs Celery's Redis transport; `monitoring` installs
Flower. RabbitMQ transport support is provided by Celery's Kombu dependency.

## Configure a project

Set `CELERY_BROKER_URL` and a unique `CELERY_SDK_NAMESPACE` for each project.
For example, use `billing` for one project and `analytics` for another. Set
`CELERY_RESULT_BACKEND` only if that project needs to retrieve task results.
Keep credentials in deployment secrets, not source control. Optional settings
are `CELERY_RESULT_EXPIRES_SECONDS` (default `86400`) and
`CELERY_BROKER_CONNECTION_TIMEOUT_SECONDS` (default `5`).

```python
# billing/celery_app.py
from celery_sdk import CelerySDKConfig, create_app

app = create_app(CelerySDKConfig.from_env())


@app.task(name="billing.reconcile")
def reconcile(account_id: str) -> None:
    ...
```

An API can publish a task by its stable task name:

```python
app.send_task("billing.reconcile", args=["account-123"])
```

The SDK's `SDKTask` base provides bounded defaults for explicit `self.retry()`
calls (three retries, 60 seconds apart) and emits retry/failure log records
without including task arguments. It does not automatically retry every
exception. Retry only transient failures, and make tasks idempotent before
enabling late acknowledgements or automatic retries.

Run the billing worker in its own container, with the billing task module
available in that container's image:

```shell
celery -A billing.celery_app:app worker --queues billing.default --concurrency 1
```

Build and deploy each project's worker image from that project's code and
dependencies. Set CPU, memory, and concurrency limits per container based on
measured workload. In particular, ML tasks may need different resource limits
from ordinary background jobs. Configure task-level time limits for the task
types you run; there is no safe universal limit for ML workloads.

Check broker reachability from the same environment where the project runs:

```shell
python -c "from billing.celery_app import app; from celery_sdk import check_broker_connection; check_broker_connection(app); print('Broker connected')"
```

The check raises the connection error if the broker is unavailable. It checks
broker reachability, not worker health or task execution. Monitor workers and
queues separately (for example with Flower and application metrics).

The app factory sets JSON-only task serialization, UTC, task events, started
state tracking, one-message worker prefetch, broker startup retry, and a
one-day result expiry. Tasks are acknowledged before execution by default.
Late acknowledgements can improve redelivery after worker loss, but can
duplicate side effects; enable them only for idempotent task handlers and
understand the broker's redelivery behavior.

## Rollout

The reference proposal suggests a phased migration:

1. **Stabilize:** consolidate duplicate broker/worker services, cap logs, and
   add resource limits. A temporary combined worker can be a bridge for a small
   number of projects, but couples their dependencies and deployments.
2. **Target model:** use this SDK for common configuration, one shared broker,
   and one queue plus dedicated worker container per project. Migrate custom
   polling jobs one project at a time, preserving their processing logic.
3. **Scale from measurements:** move heavy or latency-sensitive workers to
   dedicated capacity, or adopt a managed/high-availability broker, when
   workload and uptime requirements justify the cost.

Staging can use the same architecture at low concurrency and without
high-availability components. Production should monitor queue depth, wait time,
task duration and failures, worker health, and host resource usage. Redis on a
single VM is a single point of failure; plan broker persistence, backups, and
availability according to the environment's recovery requirements.

If periodic jobs are needed, run one scheduler for the shared platform only
when its deployment can safely discover and publish all scheduled tasks.
Otherwise retain project schedulers during migration and consolidate after
their ownership and failure behavior are clear.

## Language support

Celery workers execute Python tasks. This package is a Python SDK, not a
language-neutral broker protocol. Non-Python services should publish through an
authenticated API owned by a Python service rather than publishing raw Celery
messages directly.

## Development

```shell
pip install -e ".[test]"
pytest
```
