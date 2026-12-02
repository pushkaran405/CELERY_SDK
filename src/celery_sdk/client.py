"""Publish-only client: send tasks by name without importing worker code.

An API service depends on this module only; it needs neither torch nor the project's
task modules. Routing comes from a manifest exported by the owning project.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from celery import Celery

from celery_sdk._conf import build_conf
from celery_sdk.config import CelerySDKConfig
from celery_sdk.manifest import Manifest, ManifestTask
from celery_sdk.priority import PriorityLike, broker_priority, parse_priority
from celery_sdk.signals import install_signals
from celery_sdk.status import TaskStatus, get_status


class UnknownTaskError(KeyError):
    """The task is not in any loaded manifest and no explicit queue was given."""


@dataclass(frozen=True)
class TaskHandle:
    task_id: str
    task_name: str
    queue: str


class SDKClient:
    def __init__(
        self,
        config: CelerySDKConfig,
        manifests: Iterable[Manifest | str | Mapping[str, Any]] = (),
        *,
        strict: bool = True,
    ) -> None:
        self.config = config
        self.strict = strict
        self._tasks: dict[str, ManifestTask] = {}
        self.app = Celery(f"celery_sdk.client.{config.namespace}")
        self.app.conf.update(build_conf(config, worker=False))
        self.app.conf.broker_url = config.broker_url
        if config.result_backend:
            self.app.conf.result_backend = config.result_backend
        install_signals()
        for manifest in manifests:
            self.load(manifest)

    @classmethod
    def from_env(
        cls,
        manifests: Iterable[Any] = (),
        *,
        namespace: str | None = None,
        **kwargs: Any,
    ) -> "SDKClient":
        return cls(CelerySDKConfig.from_env(namespace=namespace), manifests, **kwargs)

    def load(self, manifest: Manifest | str | Mapping[str, Any]) -> None:
        if isinstance(manifest, str):
            manifest = Manifest.load(manifest)
        elif isinstance(manifest, Mapping):
            manifest = Manifest.from_dict(dict(manifest))
        for name, task in manifest.tasks.items():
            if name in self._tasks and self._tasks[name].queue != task.queue:
                raise ValueError(f"task {name!r} is declared with conflicting queues")
            self._tasks[name] = task

    def known_tasks(self) -> list[str]:
        return sorted(self._tasks)

    def send(
        self,
        task_name: str,
        args: list[Any] | tuple = (),
        kwargs: dict[str, Any] | None = None,
        *,
        queue: str | None = None,
        priority: PriorityLike | None = None,
        countdown: float | None = None,
        eta: Any = None,
        expires: float | None = None,
        correlation_id: str | None = None,
    ) -> TaskHandle:
        entry = self._tasks.get(task_name)
        if entry is None and queue is None and self.strict:
            raise UnknownTaskError(
                f"{task_name!r} is not in any loaded manifest; load its project's manifest "
                "or pass queue= explicitly"
            )
        target = queue or (entry.queue if entry else self.config.default_queue)
        level = parse_priority(priority) if priority is not None else (entry.priority if entry else None)
        options: dict[str, Any] = {"queue": target}
        if level is not None:
            native = broker_priority(level, self.config.transport)
            if native is not None:
                options["priority"] = native
        if countdown is not None:
            options["countdown"] = countdown
        if eta is not None:
            options["eta"] = eta
        if expires is not None:
            options["expires"] = expires
        headers = {"sdk_correlation_id": correlation_id} if correlation_id else None
        result = self.app.send_task(
            task_name, args=list(args), kwargs=kwargs or {}, headers=headers, **options
        )
        return TaskHandle(task_id=result.id, task_name=task_name, queue=target)

    def status(self, task_id: str, *, include_error_detail: bool = False) -> TaskStatus:
        return get_status(self.app, task_id, include_error_detail=include_error_detail)
