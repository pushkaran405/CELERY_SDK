from celery_sdk import Priority, Retry

from examples.billing.celery_app import sdk


@sdk.task("billing.send_receipt", queue="emails", retry=Retry.transient(max_retries=5))
def send_receipt(order_id: str, email: str) -> dict:
    return {"order_id": order_id, "sent": True}


@sdk.task(
    "billing.charge",
    priority=Priority.CRITICAL,
    time_limit=60,
    soft_time_limit=50,
    idempotency_key=lambda order_id, *_, **__: order_id,  # safe under redelivery
)
def charge(order_id: str, amount_cents: int) -> dict:
    return {"order_id": order_id, "charged": amount_cents}


@sdk.task("billing.score_invoice", queue="ml", time_limit=900, soft_time_limit=840)
def score_invoice(invoice_id: str) -> float:
    return 0.5


@sdk.periodic(cron="0 2 * * *", queue="default", time_limit=1800)
def nightly_reconcile() -> str:
    return "reconciled"
