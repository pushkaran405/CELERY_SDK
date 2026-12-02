"""Example project: declare queues, worker profiles and tasks once."""
from celery_sdk import SDK, Priority, Retry

sdk = SDK.from_env("billing")  # needs CELERY_BROKER_URL
app = sdk.app  # a normal Celery app

# Queues are created on first use ("billing.<name>"); profiles decide who consumes them.
sdk.profile("light", ["default", "emails"], pool="threads", concurrency=50)
sdk.profile("ml", ["ml"], pool="prefork", concurrency=2, max_memory_mb=3072, max_tasks_per_child=50)

from examples.billing import tasks  # noqa: E402,F401  (registers the tasks)
