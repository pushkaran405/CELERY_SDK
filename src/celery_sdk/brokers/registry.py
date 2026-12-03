"""Adapter registry and declarative broker settings (JSON / YAML with ``${ENV}`` expansion)."""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any, Callable, Mapping

from celery_sdk.brokers.base import BrokerAdapter

AdapterFactory = Callable[[str, Mapping[str, Any]], BrokerAdapter]
_FACTORIES: dict[str, AdapterFactory] = {}


def register_adapter(kind: str) -> Callable[[AdapterFactory], AdapterFactory]:
    """Plug in a custom adapter: ``@register_adapter("nats")``."""

    def deco(factory: AdapterFactory) -> AdapterFactory:
        _FACTORIES[kind] = factory
        return factory

    return deco


def _require(spec: Mapping[str, Any], key: str, name: str) -> Any:
    value = spec.get(key)
    if not value:
        raise ValueError(f"broker {name!r}: '{key}' is required")
    return value


@register_adapter("memory")
def _memory(name: str, spec: Mapping[str, Any]) -> BrokerAdapter:
    from celery_sdk.brokers.memory import MemoryBroker

    return MemoryBroker(name)


def _celery(name: str, spec: Mapping[str, Any]) -> BrokerAdapter:
    from celery_sdk.brokers.celery_adapter import CeleryAdapter
    from celery_sdk.config import CelerySDKConfig

    url = _require(spec, "url", name)
    expected = {"redis": ("redis", "rediss"), "celery": ("redis", "rediss", "amqp", "amqps")}.get(spec["type"])
    if expected and url.split("://", 1)[0] not in expected:
        raise ValueError(f"broker {name!r}: url scheme must be one of {expected}")
    cfg = CelerySDKConfig(
        namespace=spec.get("namespace", "platform"), broker_url=url,
        result_backend=spec.get("result_backend"),
    )
    return CeleryAdapter(name, cfg)


register_adapter("redis")(_celery)
register_adapter("celery")(_celery)


@register_adapter("rabbitmq")
def _rabbit(name: str, spec: Mapping[str, Any]) -> BrokerAdapter:
    from celery_sdk.brokers.rabbitmq import RabbitMQAdapter

    return RabbitMQAdapter(
        name, _require(spec, "url", name), queue_type=spec.get("queue_type", "classic"),
        dead_letter_exchange=spec.get("dead_letter_exchange"), prefetch=int(spec.get("prefetch", 1)),
    )


@register_adapter("kafka")
def _kafka(name: str, spec: Mapping[str, Any]) -> BrokerAdapter:
    from celery_sdk.brokers.kafka import KafkaAdapter

    return KafkaAdapter(
        name, _require(spec, "bootstrap_servers", name), group_id=spec.get("group_id", "celery-sdk"),
        client_config=spec.get("client_config"),
    )


@register_adapter("bullmq")
def _bullmq(name: str, spec: Mapping[str, Any]) -> BrokerAdapter:
    from celery_sdk.brokers.bullmq import BullMQBridgeAdapter

    return BullMQBridgeAdapter(
        name, _require(spec, "endpoint", name), token=spec.get("token"), timeout=float(spec.get("timeout", 5))
    )


@register_adapter("sqs")
def _sqs(name: str, spec: Mapping[str, Any]) -> BrokerAdapter:
    from celery_sdk.brokers.sqs import SQSAdapter

    return SQSAdapter(
        name, queue_urls=spec.get("queue_urls"), queue_url_prefix=spec.get("queue_url_prefix"),
        region=spec.get("region"),
    )


def create_adapter(name: str, spec: Mapping[str, Any]) -> BrokerAdapter:
    kind = spec.get("type")
    if kind not in _FACTORIES:
        raise ValueError(f"broker {name!r}: unknown type {kind!r} (known: {sorted(_FACTORIES)})")
    return _FACTORIES[kind](name, spec)


# ---------------------------------------------------------------------- settings
_ENV = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def expand_env(value: Any, env: Mapping[str, str] | None = None) -> Any:
    """Replace ``${VAR}`` / ``${VAR:-default}``; a missing variable without default is an error."""
    env = os.environ if env is None else env
    if isinstance(value, str):
        def sub(m: re.Match[str]) -> str:
            if m.group(1) in env:
                return env[m.group(1)]
            if m.group(2) is not None:
                return m.group(2)
            raise ValueError(f"environment variable {m.group(1)} is not set")

        return _ENV.sub(sub, value)
    if isinstance(value, dict):
        return {k: expand_env(v, env) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_env(v, env) for v in value]
    return value


@dataclass(frozen=True)
class RouteRule:
    broker: str
    task: str = "*"
    queue: str = "*"
    project: str = "*"
    fallback: str | None = None
    canary_broker: str | None = None
    canary_percent: int = 0
    shadow_broker: str | None = None
    shadow_percent: int = 100

    def matches(self, task: str, queue: str, project: str) -> bool:
        return fnmatchcase(task, self.task) and fnmatchcase(queue, self.queue) and fnmatchcase(project, self.project)


@dataclass(frozen=True)
class BrokerSettings:
    brokers: dict[str, dict[str, Any]]
    default: str
    rules: tuple[RouteRule, ...] = ()
    failover_on_unknown: bool = False
    strict_capabilities: bool = False

    @classmethod
    def from_dict(cls, data: Mapping[str, Any], env: Mapping[str, str] | None = None) -> "BrokerSettings":
        data = expand_env(dict(data), env)
        brokers = {n: dict(s) for n, s in (data.get("brokers") or {}).items() if s.get("enabled", True)}
        if not brokers:
            raise ValueError("at least one enabled broker is required")
        routing = data.get("routing") or {}
        default = routing.get("default") or next(iter(brokers))
        rules: list[RouteRule] = []
        for raw in routing.get("rules", []):
            match = raw.get("match", {})
            canary, shadow = raw.get("canary") or {}, raw.get("shadow") or {}
            rules.append(RouteRule(
                broker=raw["broker"], task=match.get("task", "*"), queue=match.get("queue", "*"),
                project=match.get("project", "*"), fallback=raw.get("fallback"),
                canary_broker=canary.get("broker"), canary_percent=int(canary.get("percent", 0)),
                shadow_broker=shadow.get("broker"), shadow_percent=int(shadow.get("percent", 100)),
            ))
        settings = cls(
            brokers=brokers, default=default, rules=tuple(rules),
            failover_on_unknown=bool(routing.get("failover_on_unknown", False)),
            strict_capabilities=bool(routing.get("strict_capabilities", False)),
        )
        settings.validate()
        return settings

    @classmethod
    def load(cls, path: str | os.PathLike[str], env: Mapping[str, str] | None = None) -> "BrokerSettings":
        text = Path(path).read_text(encoding="utf-8")
        if str(path).endswith((".yaml", ".yml")):
            try:
                import yaml
            except ImportError as exc:  # pragma: no cover
                raise RuntimeError("install pyyaml to read YAML settings, or use JSON") from exc
            data = yaml.safe_load(text)
        else:
            data = json.loads(text)
        return cls.from_dict(data, env)

    def validate(self) -> None:
        names = set(self.brokers)
        for n, spec in self.brokers.items():
            if spec.get("type") not in _FACTORIES:
                raise ValueError(f"broker {n!r}: unknown type {spec.get('type')!r}")
        if self.default not in names:
            raise ValueError(f"default broker {self.default!r} is not defined/enabled")
        for rule in self.rules:
            for ref in (rule.broker, rule.fallback, rule.canary_broker, rule.shadow_broker):
                if ref is not None and ref not in names:
                    raise ValueError(f"routing rule references unknown broker {ref!r}")
            if not 0 <= rule.canary_percent <= 100 or not 0 <= rule.shadow_percent <= 100:
                raise ValueError("canary/shadow percent must be within 0..100")
            if rule.shadow_broker and self.brokers[rule.shadow_broker]["type"] in {"redis", "celery", "bullmq"}:
                raise ValueError(
                    f"shadow broker {rule.shadow_broker!r} would execute the job's side effects "
                    "(Celery/BullMQ workers do not understand shadow copies); use a native broker"
                )
