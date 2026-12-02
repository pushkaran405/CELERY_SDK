"""Authenticated HTTP gateway so non-Python services can enqueue tasks.

Celery messages are a Python-specific protocol; other languages should not publish raw
messages. They call this gateway, which authenticates the caller, checks the task against
that caller's allow-list and publishes through :class:`SDKClient`.

Keys are configured as ``{"<caller>": {"key_sha256": "<hex>", "tasks": ["billing.*"]}}``.
Generate the hash with ``python -c "import hashlib;print(hashlib.sha256(b'KEY').hexdigest())"``.
"""

import fnmatch
import hashlib
import hmac
import json
import os
from typing import Any, Mapping

from celery_sdk.client import SDKClient, UnknownTaskError
from celery_sdk.priority import parse_priority


def hash_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def load_callers_from_env(environ: Mapping[str, str] | None = None) -> dict[str, dict[str, Any]]:
    values = os.environ if environ is None else environ
    raw = values.get("CELERY_SDK_GATEWAY_KEYS")
    if not raw:
        raise ValueError("CELERY_SDK_GATEWAY_KEYS must be set (JSON object of callers)")
    try:
        callers = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError("CELERY_SDK_GATEWAY_KEYS must be valid JSON") from exc
    if not isinstance(callers, dict) or not callers:
        raise ValueError("CELERY_SDK_GATEWAY_KEYS must be a non-empty JSON object")
    for name, entry in callers.items():
        if not isinstance(entry, dict) or not entry.get("key_sha256") or not entry.get("tasks"):
            raise ValueError(f"caller {name!r} needs 'key_sha256' and a non-empty 'tasks' list")
    return callers


def create_gateway_app(client: SDKClient, callers: dict[str, dict[str, Any]]) -> Any:
    try:
        from fastapi import FastAPI, Header, HTTPException
        from pydantic import BaseModel, Field
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError("the gateway needs the 'gateway' extra: pip install celery-sdk[gateway]") from exc

    class EnqueueRequest(BaseModel):
        task: str = Field(min_length=1, max_length=200)
        args: list[Any] = Field(default_factory=list)
        kwargs: dict[str, Any] = Field(default_factory=dict)
        priority: str | None = None
        countdown: float | None = Field(default=None, ge=0, le=7 * 86_400)

    app = FastAPI(title="celery-sdk gateway", docs_url=None, redoc_url=None)

    def authenticate(api_key: str | None) -> tuple[str, dict[str, Any]]:
        if not api_key:
            raise HTTPException(status_code=401, detail="missing API key")
        digest = hash_key(api_key)
        match: tuple[str, dict[str, Any]] | None = None
        for name, entry in callers.items():  # compare against all, no early exit
            if hmac.compare_digest(digest, str(entry["key_sha256"])):
                match = (name, entry)
        if match is None:
            raise HTTPException(status_code=401, detail="invalid API key")
        return match

    def allowed(entry: dict[str, Any], task: str) -> bool:
        return any(fnmatch.fnmatchcase(task, pattern) for pattern in entry["tasks"])

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/v1/tasks", status_code=202)
    def enqueue(body: EnqueueRequest, x_api_key: str | None = Header(default=None)) -> dict[str, Any]:
        caller, entry = authenticate(x_api_key)
        if not allowed(entry, body.task):
            raise HTTPException(status_code=403, detail="task not permitted for this caller")
        try:
            priority = parse_priority(body.priority) if body.priority else None
            handle = client.send(
                body.task, body.args, body.kwargs, priority=priority, countdown=body.countdown
            )
        except UnknownTaskError:
            raise HTTPException(status_code=404, detail="unknown task") from None
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from None
        return {"task_id": handle.task_id, "queue": handle.queue, "status": "queued", "caller": caller}

    @app.get("/v1/tasks/{task_id}")
    def status(task_id: str, x_api_key: str | None = Header(default=None)) -> dict[str, Any]:
        authenticate(x_api_key)
        return client.status(task_id).to_dict()

    return app
