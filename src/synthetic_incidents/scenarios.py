"""Observable per-walkthrough fixture moments, never evaluator conclusions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from .config import ScenarioName

MetricMode = Literal["healthy", "checkout-elevated", "provider-elevated"]


@dataclass(frozen=True)
class MetricMoment:
    service_id: str
    offset_minutes: int
    mode: MetricMode


@dataclass(frozen=True)
class DeploymentPlan:
    service_id: str
    offset_minutes: int
    release_version: str


@dataclass(frozen=True)
class TracePlan:
    token: str
    start_offset_minutes: int
    services: tuple[str, ...]
    durations_ms: tuple[int, ...]
    availability_offset_minutes: int = 0
    correlate: bool = True


@dataclass(frozen=True)
class LogPlan:
    service_id: str
    offset_minutes: int
    severity: str
    message: str
    trace_token: str | None


@dataclass(frozen=True)
class AlertPlan:
    token: str
    service_id: str
    metric_name: str
    offset_minutes: int
    state: Literal["FIRING", "RESOLVED"]


@dataclass(frozen=True)
class IncidentEventPlan:
    offset_minutes: int
    event_type: str
    summary: str


@dataclass(frozen=True)
class ScenarioPlan:
    metric_moments: tuple[MetricMoment, ...]
    deployments: tuple[DeploymentPlan, ...]
    traces: tuple[TracePlan, ...]
    logs: tuple[LogPlan, ...]
    alerts: tuple[AlertPlan, ...]
    incident_events: tuple[IncidentEventPlan, ...]


SCENARIO_PLANS: dict[ScenarioName, ScenarioPlan] = {
    "walkthrough-a": ScenarioPlan(
        metric_moments=(
            MetricMoment("checkout-api", -13, "checkout-elevated"),
            MetricMoment("checkout-api", -11, "checkout-elevated"),
            MetricMoment("inventory-service", -12, "healthy"),
            MetricMoment("inventory-service", -11, "healthy"),
            MetricMoment("payments-adapter", -12, "healthy"),
            MetricMoment("payments-adapter", -11, "healthy"),
            MetricMoment("payment-provider-sim", -12, "healthy"),
            MetricMoment("payment-provider-sim", -11, "healthy"),
            MetricMoment("checkout-api", 8, "healthy"),
        ),
        deployments=(
            DeploymentPlan("checkout-api", -15, "2.4.0"),
            DeploymentPlan("profile-service", -15, "1.8.2"),
        ),
        traces=(
            TracePlan(
                "request-one",
                -12,
                ("edge-gateway", "checkout-api", "payments-adapter", "payment-provider-sim"),
                (470, 350, 90, 45),
            ),
            TracePlan(
                "request-two",
                -11,
                ("edge-gateway", "checkout-api", "inventory-service"),
                (180, 120, 40),
            ),
        ),
        logs=(
            LogPlan(
                "checkout-api",
                -12,
                "ERROR",
                "Checkout request duration exceeded its recent baseline.",
                "request-one",
            ),
            LogPlan(
                "payments-adapter",
                -11,
                "INFO",
                "A payment request completed and retained its request correlation.",
                "request-one",
            ),
        ),
        alerts=(
            AlertPlan("checkout-latency", "checkout-api", "latency_ms", -10, "FIRING"),
            AlertPlan("checkout-latency", "checkout-api", "latency_ms", 9, "RESOLVED"),
        ),
        incident_events=(
            IncidentEventPlan(-10, "DETECTED", "Checkout latency alert entered the firing state."),
            IncidentEventPlan(-8, "OPENED", "An incident was opened for observed checkout latency."),
            IncidentEventPlan(-7, "INVESTIGATION_STARTED", "Operators began comparing service observations."),
            IncidentEventPlan(2, "MITIGATION_APPLIED", "A mitigation was recorded for the affected service."),
            IncidentEventPlan(8, "RECOVERY_OBSERVED", "Checkout metrics moved nearer to their baseline."),
        ),
    ),
    "walkthrough-b": ScenarioPlan(
        metric_moments=(
            MetricMoment("checkout-api", -13, "checkout-elevated"),
            MetricMoment("inventory-service", -12, "healthy"),
            MetricMoment("payments-adapter", -12, "healthy"),
        ),
        deployments=(),
        traces=(
            TracePlan(
                "later-request",
                -5,
                ("edge-gateway", "checkout-api", "payments-adapter", "payment-provider-sim"),
                (620, 560, 410, 360),
                availability_offset_minutes=12,
            ),
        ),
        logs=(
            LogPlan(
                "checkout-api",
                -13,
                "WARN",
                "Checkout request latency rose above its recent baseline.",
                "later-request",
            ),
        ),
        alerts=(AlertPlan("checkout-latency", "checkout-api", "latency_ms", -10, "FIRING"),),
        incident_events=(
            IncidentEventPlan(-10, "DETECTED", "Checkout latency alert entered the firing state."),
            IncidentEventPlan(-8, "OPENED", "An incident was opened for observed checkout latency."),
            IncidentEventPlan(-7, "INVESTIGATION_STARTED", "Operators began checking dependency telemetry."),
        ),
    ),
    "walkthrough-c": ScenarioPlan(
        metric_moments=(
            MetricMoment("checkout-api", -12, "checkout-elevated"),
            MetricMoment("checkout-api", -11, "checkout-elevated"),
            MetricMoment("inventory-service", -12, "healthy"),
            MetricMoment("payments-adapter", -12, "healthy"),
            MetricMoment("payment-provider-sim", -12, "provider-elevated"),
            MetricMoment("payment-provider-sim", -11, "provider-elevated"),
        ),
        deployments=(DeploymentPlan("checkout-api", -15, "2.4.0"),),
        traces=(
            TracePlan(
                "partial-request",
                -12,
                ("edge-gateway", "checkout-api", "payments-adapter"),
                (520, 460, 75),
            ),
            TracePlan(
                "correlated-request",
                -11,
                ("edge-gateway", "checkout-api", "payments-adapter", "payment-provider-sim"),
                (760, 710, 620, 550),
                correlate=False,
            ),
        ),
        logs=(
            LogPlan(
                "checkout-api",
                -12,
                "ERROR",
                "Checkout request duration exceeded its recent baseline.",
                "partial-request",
            ),
            LogPlan(
                "payments-adapter",
                -11,
                "WARN",
                "A downstream call duration was recorded without request correlation.",
                None,
            ),
        ),
        alerts=(
            AlertPlan("checkout-latency", "checkout-api", "latency_ms", -10, "FIRING"),
            AlertPlan("provider-latency", "payment-provider-sim", "latency_ms", -9, "FIRING"),
        ),
        incident_events=(
            IncidentEventPlan(-10, "DETECTED", "Checkout latency alert entered the firing state."),
            IncidentEventPlan(-8, "OPENED", "An incident was opened for observed checkout latency."),
            IncidentEventPlan(-7, "INVESTIGATION_STARTED", "Operators began comparing both service paths."),
            IncidentEventPlan(-6, "NOTE", "Trace coverage and request correlation vary across observations."),
        ),
    ),
}
