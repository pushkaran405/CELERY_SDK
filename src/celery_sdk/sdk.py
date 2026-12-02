"""The :class:`SDK` facade: one object per project on the shared platform."""
from __future__ import annotations

import inspect
import logging
from datetime import timedelta
from typing import Any, Callable, Mapping

from celery import Celery
from celery.signals import setup_logging

from celery_sdk import logs
from celery_sdk._conf import build_conf, derive_visibility_timeout
from celery_sdk._redis import make_state_client
from celery_sdk.config import CelerySDKConfig
from celery_sdk.dlq import (
    CompositeDeadLetterSink,
    DeadLetterSink,
    DeadLetterStore,
    LoggingDeadLetterSink,
    RedisStreamDeadLetterSink,
)
from celery_sdk.idempotency import IdempotencyStore
from celery_sdk.priority import Priority, PriorityLike, broker_priority, parse_priority
from celery_sdk.registry import PeriodicSpec, ProfileSpec, QueueSpec, Registry, TaskSpec
from celery_sdk.retry import Retry
from celery_sdk.scheduling import beat_conf, beat_entry
from celery_sdk.signals import install_signals
from celery_sdk.task import SDKTask
from celery_sdk.topology import TopologyReport, validate_topology

_logger = logging.getLogger("celery_sdk")

_UNSET: Any = object()


def _named_key_function(
    func: Callable[..., Any], key_fn: Callable[..., str], bound_task: bool
) -> Callable[..., str]:
    """Adapt ``key_fn`` so it always receives the task's parameters *by name*.

    ``lambda order_id, **_: order_id`` then works whether the task is called as
    ``f("o1", 100)``, ``f(order_id="o1", amount=100)`` or a mix.
    """
    signature = inspect.signature(func)
    names = list(signature.parameters)
    self_name = names[0] if bound_task and names else None

    def adapter(*args: Any, **kwargs: Any) -> str:
        try:
            bound = signature.bind(*(([None] if self_name else []) + list(args)), **kwargs)
        except TypeError as exc:
            raise TypeError(f"arguments do not match the task signature: {exc}") from exc
        named: dict[str, Any] = {}
        for pname, value in bound.arguments.items():
            if pname == self_name:
                continue
            if signature.parameters[pname].kind is inspect.Parameter.VAR_KEYWORD:
                named.update(value)
            else:
                named[pname] = value
        return str(key_fn(**named))

    return adapter


class SDK:
    """Declare a project's queues, worker profiles, tasks and schedules, then run them.

    ``sdk = SDK.from_env()`` reads ``CELERY_SDK_NAMESPACE`` / ``CELERY_BROKER_URL``.
    ``sdk.app`` is a regular :class:`celery.Celery` application.
    """

    def __init__(
        self,
        config: CelerySDKConfig,
        *,
        dlq_sink: DeadLetterSink | None = None,
        state_client: Any | None = None,
        install_hooks: bool = True,
    ) -> None:
        self.config = config
        self.registry = Registry()
        self._state_client = state_client if state_client is not None else _UNSET
        self._dlq_sink = dlq_sink
        self._idempotency_store: IdempotencyStore | None | Any = _UNSET

        self.app = Celery(f"celery_sdk.{config.namespace}", task_cls=SDKTask)
        self.app.conf.update(build_conf(config))
        if config.broker_url:
            self.app.conf.broker_url = config.broker_url
        if config.result_backend:
            self.app.conf.result_backend = config.result_backend
        self.app.conf.update(beat_conf(config, config.namespace))
        self.app.sdk = self  # type: ignore[attr-defined]

        self.queue("default", description="default queue")
        self.profile("default", queues=["default"], description="catch-all worker")
        if install_hooks:
            install_signals()
            if config.log_json:
                self._install_logging()

    # ------------------------------------------------------------------ construction
    @classmethod
    def from_env(
        cls,
        namespace: str | None = None,
        environ: Mapping[str, str] | None = None,
        **kwargs: Any,
    ) -> "SDK":
        return cls(CelerySDKConfig.from_env(namespace=namespace, environ=environ), **kwargs)

    def _install_logging(self) -> None:
        level, json_logs = self.config.log_level, self.config.log_json

        def _setup(**_: Any) -> None:
            logs.configure_logging(level, json_logs)

        setup_logging.connect(_setup, weak=False)

    # ------------------------------------------------------------------ lazily-built services
    @property
    def state_client(self) -> Any | None:
        if self._state_client is _UNSET:
            self._state_client = make_state_client(self.config)
        return self._state_client

    @property
    def dlq_key(self) -> str:
        return f"{self.config.key_prefix}celery_sdk:dlq:{self.config.namespace}"

    @property
    def dlq_sink(self) -> DeadLetterSink:
        if self._dlq_sink is None:
            sinks: list[DeadLetterSink] = [LoggingDeadLetterSink()]
            client = self.state_client
            if client is not None:
                sinks.append(
                    RedisStreamDeadLetterSink(client, self.dlq_key, self.config.dlq_stream_maxlen)
                )
            self._dlq_sink = CompositeDeadLetterSink(*sinks)
        return self._dlq_sink

    @property
    def dlq(self) -> DeadLetterStore | None:
        client = self.state_client
        return DeadLetterStore(client, self.dlq_key) if client is not None else None

    @property
    def idempotency_store(self) -> IdempotencyStore | None:
        if self._idempotency_store is _UNSET:
            client = self.state_client
            self._idempotency_store = (
                IdempotencyStore(
                    client,
                    self.config.key_prefix,
                    self.config.idempotency_lock_seconds,
                    self.config.idempotency_ttl_seconds,
                )
                if client is not None
                else None
            )
        return self._idempotency_store

    # ------------------------------------------------------------------ declarations
    def queue(self, name: str, *, description: str = "") -> QueueSpec:
        """Declare a queue by short name (``ml`` becomes ``<namespace>.ml``)."""
        return self.registry.add_queue(QueueSpec(self.config.qualify_queue(name), description))

    def profile(
        self,
        name: str,
        queues: list[str],
        *,
        pool: str = "prefork",
        concurrency: int = 1,
        prefetch_multiplier: int = 1,
        max_memory_mb: int | None = None,
        max_tasks_per_child: int | None = None,
        autoscale: tuple[int, int] | None = None,
        description: str = "",
    ) -> ProfileSpec:
        """Declare a worker role (run it with ``celery-sdk worker --profile NAME``)."""
        full = tuple(self.config.qualify_queue(q) for q in queues)
        for q in full:
            self.registry.add_queue(QueueSpec(q))
        spec = ProfileSpec(
            name=name,
            queues=full,
            pool=pool,
            concurrency=concurrency,
            prefetch_multiplier=prefetch_multiplier,
            max_memory_mb=max_memory_mb,
            max_tasks_per_child=max_tasks_per_child,
            autoscale=autoscale,
            description=description,
        )
        # The implicit "default" profile is replaced when the project declares its own.
        if name == "default" and "default" in self.registry.profiles:
            self.registry.profiles.pop("default")
        return self.registry.add_profile(spec)

    def task(
        self,
        name: str | None = None,
        *,
        queue: str = "default",
        priority: PriorityLike = Priority.NORMAL,
        retry: Retry | None = None,
        time_limit: int | None = None,
        soft_time_limit: int | None = None,
        dlq: bool = True,
        idempotency_key: Callable[..., str] | None = None,
        bind: bool = False,
        rate_limit: str | None = None,
        ignore_result: bool | None = None,
        **celery_options: Any,
    ) -> Callable[[Callable[..., Any]], Any]:
        """Register a task. Routing, retry, limits, DLQ and idempotency are declared here."""
        prio = parse_priority(priority)
        full_queue = self.config.qualify_queue(queue)
        retry = retry or Retry.none()
        if time_limit is not None and (type(time_limit) is not int or time_limit <= 0):
            raise ValueError("time_limit must be a positive integer")
        if soft_time_limit is not None and (type(soft_time_limit) is not int or soft_time_limit <= 0):
            raise ValueError("soft_time_limit must be a positive integer")
        if soft_time_limit and time_limit and soft_time_limit >= time_limit:
            raise ValueError("soft_time_limit must be lower than time_limit")

        def decorator(func: Callable[..., Any]) -> Any:
            task_name = name or f"{self.config.namespace}.{func.__name__}"
            key_fn = _named_key_function(func, idempotency_key, bind) if idempotency_key else None
            self._check_task_name(task_name)
            self.registry.add_queue(QueueSpec(full_queue))

            options: dict[str, Any] = dict(celery_options)
            # shared=False keeps this project's tasks off every other Celery app in the process.
            options.setdefault("shared", False)
            options.update(retry.to_celery_options())
            options.update(
                name=task_name,
                bind=bind,
                base=SDKTask,
                queue=full_queue,
                sdk_dlq=dlq,
                sdk_idempotency_key=staticmethod(key_fn) if key_fn else None,
            )
            native = broker_priority(prio, self.config.transport)
            if native is not None:
                options["priority"] = native
            if time_limit:
                options["time_limit"] = time_limit
            if soft_time_limit:
                options["soft_time_limit"] = soft_time_limit
            if rate_limit:
                options["rate_limit"] = rate_limit
            if ignore_result is not None:
                options["ignore_result"] = ignore_result

            self.registry.add_task(
                TaskSpec(
                    name=task_name,
                    queue=full_queue,
                    priority=prio,
                    time_limit=time_limit,
                    soft_time_limit=soft_time_limit,
                    retry=retry.describe(),
                    dlq=dlq,
                    idempotent=idempotency_key is not None,
                )
            )
            route: dict[str, Any] = {"queue": full_queue}
            if native is not None:
                route["priority"] = native
            routes = dict(self.app.conf.task_routes or {})
            routes[task_name] = route
            self.app.conf.task_routes = routes
            self._refresh_visibility_timeout()
            return self.app.task(**options)(func)

        return decorator

    def periodic(
        self,
        *,
        cron: str | None = None,
        every: timedelta | float | None = None,
        name: str | None = None,
        args: tuple = (),
        kwargs: dict[str, Any] | None = None,
        high_frequency: bool = False,
        task_name: str | None = None,
        queue: str = "default",
        priority: PriorityLike = Priority.NORMAL,
        retry: Retry | None = None,
        time_limit: int | None = None,
        soft_time_limit: int | None = None,
        dlq: bool = True,
        idempotency_key: Callable[..., str] | None = None,
        bind: bool = False,
        **celery_options: Any,
    ) -> Callable[[Callable[..., Any]], Any]:
        """Register a task *and* its schedule in one decorator.

        Exactly one of ``cron`` (5 fields, evaluated in the project timezone) or ``every``.
        """
        every_seconds = every.total_seconds() if isinstance(every, timedelta) else every
        if (cron is None) == (every_seconds is None):
            raise ValueError("periodic needs exactly one of cron / every")
        if every_seconds is not None and every_seconds < 1:
            raise ValueError("every must be at least 1 second")
        if cron is not None:  # fail before registering anything
            from celery_sdk.scheduling import parse_cron

            parse_cron(cron, self.config.timezone)

        def decorator(func: Callable[..., Any]) -> Any:
            registered = self.task(
                task_name,
                queue=queue,
                priority=priority,
                retry=retry,
                time_limit=time_limit,
                soft_time_limit=soft_time_limit,
                dlq=dlq,
                idempotency_key=idempotency_key,
                bind=bind,
                **celery_options,
            )(func)
            self.add_periodic(
                registered.name,
                cron=cron,
                every=every_seconds,
                name=name,
                args=args,
                kwargs=kwargs,
                high_frequency=high_frequency,
            )
            return registered

        return decorator

    def add_periodic(
        self,
        task_name: str,
        *,
        cron: str | None = None,
        every: timedelta | float | None = None,
        name: str | None = None,
        args: tuple = (),
        kwargs: dict[str, Any] | None = None,
        high_frequency: bool = False,
    ) -> PeriodicSpec:
        """Schedule an already-registered task."""
        task = self.registry.tasks.get(task_name)
        if task is None:
            raise ValueError(f"unknown task {task_name!r}; register it before scheduling")
        every_seconds = every.total_seconds() if isinstance(every, timedelta) else every
        entry_name = name or task_name
        spec = PeriodicSpec(
            name=f"{self.config.namespace}.{entry_name}"
            if not entry_name.startswith(f"{self.config.namespace}.")
            else entry_name,
            task=task_name,
            queue=task.queue,
            priority=task.priority,
            cron=cron,
            every_seconds=every_seconds,
            args=tuple(args),
            kwargs=dict(kwargs or {}),
            high_frequency=high_frequency,
        )
        if spec.cron:  # fail fast on bad expressions
            from celery_sdk.scheduling import parse_cron

            parse_cron(spec.cron, self.config.timezone)
        self.registry.add_periodic(spec)
        schedule = dict(self.app.conf.beat_schedule or {})
        schedule[spec.name] = beat_entry(spec, self.config.transport, self.config.timezone)
        self.app.conf.beat_schedule = schedule
        return spec

    # ------------------------------------------------------------------ helpers
    def _check_task_name(self, task_name: str) -> None:
        if not task_name or " " in task_name:
            raise ValueError(f"invalid task name: {task_name!r}")
        prefix = f"{self.config.namespace}."
        if self.config.enforce_task_prefix and not task_name.startswith(prefix):
            raise ValueError(
                f"task name {task_name!r} must start with {prefix!r} so projects sharing a broker "
                "cannot collide (set CELERY_SDK_ENFORCE_TASK_PREFIX=false to disable)"
            )

    def _refresh_visibility_timeout(self) -> None:
        if self.config.transport != "redis":
            return
        options = dict(self.app.conf.broker_transport_options or {})
        options["visibility_timeout"] = derive_visibility_timeout(
            self.config, self.registry.max_time_limit()
        )
        self.app.conf.broker_transport_options = options

    def validate(self) -> TopologyReport:
        return validate_topology(self)

    def send(
        self,
        task_name: str,
        args: list[Any] | tuple = (),
        kwargs: dict[str, Any] | None = None,
        **options: Any,
    ) -> Any:
        """Publish by name (routing comes from the registry)."""
        return self.app.send_task(task_name, args=list(args), kwargs=kwargs or {}, **options)

    def enable_eager(self) -> None:
        """Run tasks synchronously in-process (unit tests)."""
        self.app.conf.task_always_eager = True
        self.app.conf.task_eager_propagates = True