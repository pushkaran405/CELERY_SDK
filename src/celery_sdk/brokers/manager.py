"""BrokerManager: routing, capability checks, circuit breaking and safe failover."""
from __future__ import annotations

import logging
import zlib
from dataclasses import dataclass, field
from typing import Any, Mapping

from celery_sdk.brokers.base import (
    BrokerAdapter,
    BrokerHealth,
    BrokerUnavailable,
    PublishError,
    PublishOutcomeUnknown,
    PublishReceipt,
    UnsupportedFeature,
)
from celery_sdk.brokers.envelope import JobEnvelope
from celery_sdk.brokers.registry import BrokerSettings, RouteRule, create_adapter
from celery_sdk.brokers.resilience import CircuitBreaker

_logger = logging.getLogger("celery_sdk.brokers")


@dataclass(frozen=True)
class RouteDecision:
    primary: str
    fallback: str | None = None
    shadow: str | None = None
    reason: str = "default"


def _bucket(job_id: str, salt: str) -> int:
    """Stable 0..99 bucket: retries of one job always land on the same side of a canary."""
    return zlib.crc32(f"{salt}:{job_id}".encode()) % 100


class BrokerManager:
    def __init__(
        self,
        adapters: Mapping[str, BrokerAdapter],
        settings: BrokerSettings | None = None,
        *,
        default: str | None = None,
        breaker_factory: Any = CircuitBreaker,
    ) -> None:
        if not adapters:
            raise ValueError("at least one adapter is required")
        self.adapters = dict(adapters)
        self.settings = settings or BrokerSettings(
            brokers={n: {"type": a.kind} for n, a in self.adapters.items()},
            default=default or next(iter(self.adapters)),
        )
        self.breakers = {n: breaker_factory() for n in self.adapters}
        self.stats: dict[str, dict[str, int]] = {n: {"published": 0, "failed": 0, "unknown": 0} for n in self.adapters}

    @classmethod
    def from_settings(cls, settings: BrokerSettings) -> "BrokerManager":
        return cls({n: create_adapter(n, s) for n, s in settings.brokers.items()}, settings)

    # ------------------------------------------------------------------ routing
    def route(self, envelope: JobEnvelope, broker: str | None = None) -> RouteDecision:
        if broker is not None:
            self._require(broker)
            return RouteDecision(broker, reason="explicit")
        for rule in self.settings.rules:
            if rule.matches(envelope.task_name, envelope.queue, envelope.project_id):
                return self._apply_rule(rule, envelope)
        return RouteDecision(self.settings.default)

    def _apply_rule(self, rule: RouteRule, env: JobEnvelope) -> RouteDecision:
        primary, reason = rule.broker, f"rule:{rule.task}"
        if rule.canary_broker and _bucket(env.job_id, "canary") < rule.canary_percent:
            primary, reason = rule.canary_broker, f"canary:{rule.canary_percent}%"
        shadow = None
        if rule.shadow_broker and _bucket(env.job_id, "shadow") < rule.shadow_percent:
            shadow = rule.shadow_broker
        return RouteDecision(primary, rule.fallback, shadow, reason)

    def _require(self, name: str) -> BrokerAdapter:
        if name not in self.adapters:
            raise KeyError(f"unknown broker {name!r}; known: {sorted(self.adapters)}")
        return self.adapters[name]

    # ------------------------------------------------------------------ publishing
    def publish(
        self,
        envelope: JobEnvelope,
        *,
        broker: str | None = None,
        allow_failover: bool = False,
    ) -> PublishReceipt:
        """Publish through the routed broker.

        ``allow_failover`` lets a *definite* rejection / open breaker fall back to the rule's
        fallback broker. An *ambiguous* outcome (timeout) fails over only when the manager is
        configured with ``failover_on_unknown`` **and** the job carries an idempotency key,
        because the original broker may still deliver it.
        """
        decision = self.route(envelope, broker)
        try:
            receipt = self._publish_one(decision.primary, envelope)
        except (PublishError, BrokerUnavailable) as exc:
            fallback = decision.fallback
            if not (allow_failover and fallback and fallback != decision.primary):
                raise
            if isinstance(exc, PublishOutcomeUnknown) and not (
                self.settings.failover_on_unknown and envelope.idempotency_key
            ):
                raise
            _logger.warning(
                "failing over", extra={"from_broker": decision.primary, "to_broker": fallback, "job_id": envelope.job_id}
            )
            receipt = self._publish_one(fallback, envelope)
        if decision.shadow and decision.shadow != receipt.broker:
            self._shadow(decision.shadow, envelope)
        return receipt

    def _publish_one(self, name: str, envelope: JobEnvelope) -> PublishReceipt:
        adapter, breaker = self._require(name), self.breakers[name]
        if not breaker.allow():
            raise BrokerUnavailable(f"circuit open for broker {name!r}")
        adapter.check_envelope(envelope, strict=self.settings.strict_capabilities)
        try:
            receipt = adapter.publish(envelope)
        except UnsupportedFeature:
            raise  # a property of the job, not the broker's health
        except PublishOutcomeUnknown:
            breaker.record_failure()
            self.stats[name]["unknown"] += 1
            raise
        except PublishError:
            breaker.record_failure()
            self.stats[name]["failed"] += 1
            raise
        breaker.record_success()
        self.stats[name]["published"] += 1
        return receipt

    def _shadow(self, name: str, envelope: JobEnvelope) -> None:
        try:
            self._require(name).publish(envelope.as_shadow())
        except Exception:  # noqa: BLE001 - shadow traffic must never affect the real publish
            _logger.warning("shadow publish failed", extra={"broker": name, "job_id": envelope.job_id})

    # ------------------------------------------------------------------ operations
    def health(self) -> dict[str, dict[str, Any]]:
        report: dict[str, dict[str, Any]] = {}
        for name, adapter in self.adapters.items():
            try:
                h: BrokerHealth = adapter.health_check()
            except Exception as exc:  # noqa: BLE001
                h = BrokerHealth(False, None, type(exc).__name__)
            report[name] = {
                "kind": adapter.kind, "ok": h.ok, "latency_ms": h.latency_ms, "detail": h.detail,
                "circuit": self.breakers[name].state, "capabilities": adapter.capabilities.describe(),
                "stats": dict(self.stats[name]),
            }
        return report

    def close(self) -> None:
        for adapter in self.adapters.values():
            try:
                adapter.close()
            except Exception:  # noqa: BLE001
                pass
