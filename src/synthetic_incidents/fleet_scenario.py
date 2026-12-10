"""Structural fleet batch: topology, incidents, events, and deployments.

The fleet batch is a wider structural slice of the same read contract: eight
services, twelve dependency edges, and twenty-four incidents opened on a
fixed twelve-hour observation window. It carries no telemetry, documents, or
evidence links; those arrive as later data on the same schema. Group labels,
second-cutoff assignment, and missing conditions are private evaluator
labels: they are derived here for the label document only and never appear
in a Bronze payload.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from .catalog import ENVIRONMENT_ID
from .serialization import format_utc
from .service_alias import SERVICE_ALIAS_INTERVALS, validate_service_alias_intervals

# Fixed observation-window anchor shared with the alias vocabulary.
FLEET_BATCH_START_UTC = datetime(2030, 4, 15, tzinfo=UTC)
FLEET_SERVICE_VALID_FROM_UTC = FLEET_BATCH_START_UTC - timedelta(days=365)

FLEET_INCIDENT_COUNT = 24
FLEET_FIRST_OPEN_OFFSET = timedelta(hours=6)
FLEET_INCIDENT_SPACING = timedelta(minutes=15)
FLEET_PRIMARY_CUTOFF_OFFSET = timedelta(minutes=5)
FLEET_SECONDARY_CUTOFF_OFFSET = timedelta(minutes=35)
FLEET_WINDOW_START_OFFSET = timedelta(minutes=-30)
FLEET_WINDOW_END_OFFSET = timedelta(minutes=60)

# Deployment offsets from the incident opening. The paired rollback starts
# after the primary cutoff and before the secondary cutoff, so the visible
# deployment version changes between the two published cutoffs.
PAIRED_ROLLOUT_START_OFFSET = timedelta(minutes=-10)
PAIRED_ROLLBACK_START_OFFSET = timedelta(minutes=10)
UNRELATED_DEPLOYMENT_START_OFFSET = timedelta(minutes=-25)
DEPLOYMENT_DURATION = timedelta(minutes=2)

FLEET_SERVICES: tuple[tuple[str, str], ...] = (
    ("edge-gateway", "Edge gateway"),
    ("checkout-api", "Checkout API"),
    ("inventory-service", "Inventory service"),
    ("payments-adapter", "Payments adapter"),
    ("payment-provider-sim", "Simulated payment provider"),
    ("profile-service", "Profile service"),
    ("search-api", "Search API"),
    ("notification-worker", "Notification worker"),
)

FLEET_DEPENDENCIES: tuple[tuple[str, str], ...] = (
    ("edge-gateway", "checkout-api"),
    ("checkout-api", "inventory-service"),
    ("checkout-api", "payments-adapter"),
    ("payments-adapter", "payment-provider-sim"),
    ("edge-gateway", "search-api"),
    ("edge-gateway", "profile-service"),
    ("checkout-api", "profile-service"),
    ("checkout-api", "search-api"),
    ("inventory-service", "notification-worker"),
    ("payments-adapter", "notification-worker"),
    ("profile-service", "search-api"),
    ("search-api", "notification-worker"),
)

IncidentGroup = Literal["sufficient", "insufficient", "noisy_resolvable"]

_GROUP_CYCLE: tuple[IncidentGroup, ...] = (
    "sufficient",
    "insufficient",
    "noisy_resolvable",
)

# Earliest incidents of each group carry a second Gold cutoff: two
# sufficient (the validity/availability pair), four insufficient, six noisy.
_SECOND_CUTOFF_QUOTA: dict[IncidentGroup, int] = {
    "sufficient": 2,
    "insufficient": 4,
    "noisy_resolvable": 6,
}

MISSING_CONDITIONS: tuple[str, ...] = (
    "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF",
    "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF",
    "TELEMETRY_GAP",
    "TRACE_PARENT_NOT_VISIBLE",
    "DOCUMENT_SPAN_NOT_AVAILABLE",
    "IN_SCOPE_SERVICE_EVIDENCE_ABSENT",
    "SECOND_SOURCE_ABSENT",
)

MISSING_CONDITION_ASSERTION_PLAN: dict[str, str] = {
    "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF": (
        "At C1 the required evidence key exists in Silver with "
        "valid_from <= C1 < source_available_at; the key must be excluded at "
        "C1 and included once available at or before C2."
    ),
    "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF": (
        "At C1 the required evidence key is available but "
        "source_available_at <= C1 < valid_from (or validity has ended); the "
        "key must be excluded at C1 for the effectiveness reason."
    ),
    "TELEMETRY_GAP": (
        "At the published cutoff the affected service lacks the expected "
        "15-minute latency_ms sample window on the 1-minute cadence grid; "
        "the gap must be reported as absent telemetry, never as zero."
    ),
    "TRACE_PARENT_NOT_VISIBLE": (
        "At C1 the required child span is visible while its parent span "
        "exists in Silver but source_available_at > C1; coverage must read "
        "PARTIAL, and COMPLETE only after the parent becomes visible."
    ),
    "DOCUMENT_SPAN_NOT_AVAILABLE": (
        "At the published cutoff the cross-referenced document revision is "
        "not yet available; its span must not be returned as evidence."
    ),
    "IN_SCOPE_SERVICE_EVIDENCE_ABSENT": (
        "At the published cutoff no in-scope service evidence exists for "
        "the incident scope; out-of-scope service rows must not substitute."
    ),
    "SECOND_SOURCE_ABSENT": (
        "At the published cutoff only one independent source corroborates "
        "the conclusion; the second-source condition stays unsatisfied."
    ),
}

INCIDENT_EVENT_TYPES: tuple[str, ...] = (
    "DETECTED",
    "OPENED",
    "INVESTIGATION_STARTED",
    "NOTE",
    "MITIGATION_APPLIED",
    "RECOVERY_OBSERVED",
)

INCIDENT_EVENT_OFFSETS_MINUTES: tuple[int, ...] = (-2, 0, 1, 3, 4, 30)


@dataclass(frozen=True)
class FleetIncidentTiming:
    """Fixed clock layout for one fleet incident."""

    index: int
    opened_at_utc: datetime
    window_start_utc: datetime
    window_end_utc: datetime
    primary_cutoff_utc: datetime
    secondary_cutoff_utc: datetime | None


def _require_index(index: int) -> int:
    if not 0 <= index < FLEET_INCIDENT_COUNT:
        raise ValueError(f"fleet incident index must be in [0, {FLEET_INCIDENT_COUNT})")
    return index


def _second_cutoff_indices() -> frozenset[int]:
    remaining = dict(_SECOND_CUTOFF_QUOTA)
    chosen: set[int] = set()
    for index in range(FLEET_INCIDENT_COUNT):
        group = _GROUP_CYCLE[index % len(_GROUP_CYCLE)]
        if remaining[group] > 0:
            chosen.add(index)
            remaining[group] -= 1
    return frozenset(chosen)


FLEET_SECOND_CUTOFF_INDICES: frozenset[int] = _second_cutoff_indices()


def fleet_incident_timing(index: int) -> FleetIncidentTiming:
    """Return the fixed opening, window, and cutoffs for incident ``index``."""
    opened_at = (
        FLEET_BATCH_START_UTC
        + FLEET_FIRST_OPEN_OFFSET
        + FLEET_INCIDENT_SPACING * _require_index(index)
    )
    return FleetIncidentTiming(
        index=index,
        opened_at_utc=opened_at,
        window_start_utc=opened_at + FLEET_WINDOW_START_OFFSET,
        window_end_utc=opened_at + FLEET_WINDOW_END_OFFSET,
        primary_cutoff_utc=opened_at + FLEET_PRIMARY_CUTOFF_OFFSET,
        secondary_cutoff_utc=(
            opened_at + FLEET_SECONDARY_CUTOFF_OFFSET
            if index in FLEET_SECOND_CUTOFF_INDICES
            else None
        ),
    )


def fleet_incident_group(index: int) -> IncidentGroup:
    """Return the private evidence group for incident ``index``."""
    return _GROUP_CYCLE[_require_index(index) % len(_GROUP_CYCLE)]


def fleet_has_second_cutoff(index: int) -> bool:
    """Return whether incident ``index`` also publishes a second Gold cutoff."""
    return _require_index(index) in FLEET_SECOND_CUTOFF_INDICES


def fleet_missing_condition(index: int) -> str | None:
    """Return the single missing condition of an insufficient incident.

    Insufficient incidents rotate through the missing-condition vocabulary
    in opening order; every other group returns ``None``.
    """
    _require_index(index)
    if fleet_incident_group(index) != "insufficient":
        return None
    ordinal = sum(
        1
        for earlier in range(index)
        if _GROUP_CYCLE[earlier % len(_GROUP_CYCLE)] == "insufficient"
    )
    return MISSING_CONDITIONS[ordinal % len(MISSING_CONDITIONS)]


def fleet_affected_service_id(index: int) -> str:
    """Return the affected service, rotating through the eight services."""
    return FLEET_SERVICES[_require_index(index) % len(FLEET_SERVICES)][0]


def fleet_unrelated_service_id(index: int) -> str:
    """Return the next service after the affected one (never the same)."""
    affected_position = _require_index(index) % len(FLEET_SERVICES)
    return FLEET_SERVICES[(affected_position + 1) % len(FLEET_SERVICES)][0]


def fleet_paired_release_version(index: int) -> str:
    """Return the rolled-back release version of the paired deployment."""
    return f"2.{_require_index(index)}.0"


def fleet_unrelated_release_version(index: int) -> str:
    """Return the release version of the unrelated deployment."""
    return f"1.{_require_index(index)}.0"


def fleet_deployment_logical_keys(index: int) -> tuple[str, str]:
    """Return the paired and unrelated deployment logical keys."""
    _require_index(index)
    paired_key = (
        f"incident-{index:02d}|paired-rollout|{fleet_affected_service_id(index)}"
        f"|{fleet_paired_release_version(index)}"
    )
    unrelated_key = (
        f"incident-{index:02d}|unrelated-rollout|{fleet_unrelated_service_id(index)}"
        f"|{fleet_unrelated_release_version(index)}"
    )
    return paired_key, unrelated_key


def validate_fleet_topology() -> None:
    """Reject a fleet topology whose aliases or edges dangle.

    Alias intervals are imported, never redeclared: every canonical service
    an alias can resolve to must exist among the eight fleet services, and
    every dependency endpoint must resolve the same way.
    """
    validate_service_alias_intervals(SERVICE_ALIAS_INTERVALS)
    service_ids = [service_id for service_id, _ in FLEET_SERVICES]
    if len(service_ids) != 8 or len(set(service_ids)) != 8:
        raise ValueError("fleet topology requires exactly eight distinct services")
    known = set(service_ids)
    alias_targets = {interval.service_id for interval in SERVICE_ALIAS_INTERVALS}
    if not alias_targets <= known:
        raise ValueError(
            "alias interval targets a service outside the fleet catalog: "
            f"{sorted(alias_targets - known)}"
        )
    if any(interval.environment_id != ENVIRONMENT_ID for interval in SERVICE_ALIAS_INTERVALS):
        raise ValueError("alias intervals must belong to the synthetic-production environment")
    if len(set(FLEET_DEPENDENCIES)) != 12:
        raise ValueError("fleet topology requires exactly twelve distinct dependencies")
    for caller, dependency in FLEET_DEPENDENCIES:
        if caller not in known or dependency not in known:
            raise ValueError(f"dependency endpoint outside the fleet catalog: {caller}->{dependency}")


def fleet_private_labels(
    *,
    batch_id: str,
    incident_ids: Sequence[str],
    deployment_ids: Sequence[tuple[str, str]],
    evidence_labels: Sequence[dict[str, object]] | None = None,
) -> dict[str, object]:
    """Build the private label document for one generated fleet batch.

    ``incident_ids`` are in opening order and ``deployment_ids`` holds the
    (paired, unrelated) deployment ID pair per incident. The document is
    evaluator-private: it lives under the ignored local data directory and
    must never be staged, published, or copied into a payload.
    """
    if len(incident_ids) != FLEET_INCIDENT_COUNT:
        raise ValueError(f"expected {FLEET_INCIDENT_COUNT} incident IDs")
    if len(deployment_ids) != FLEET_INCIDENT_COUNT:
        raise ValueError(f"expected {FLEET_INCIDENT_COUNT} deployment ID pairs")
    if evidence_labels is not None and len(evidence_labels) != FLEET_INCIDENT_COUNT:
        raise ValueError(f"expected {FLEET_INCIDENT_COUNT} evidence label entries")

    incidents: list[dict[str, object]] = []
    group_counts: Counter[str] = Counter()
    for index, incident_id in enumerate(incident_ids):
        timing = fleet_incident_timing(index)
        group = fleet_incident_group(index)
        group_counts[group] += 1
        missing_condition = fleet_missing_condition(index)
        cutoffs = [timing.primary_cutoff_utc]
        if timing.secondary_cutoff_utc is not None:
            cutoffs.append(timing.secondary_cutoff_utc)
        paired_deployment_id, unrelated_deployment_id = deployment_ids[index]
        entry: dict[str, object] = {
            "incident_index": index,
            "incident_id": incident_id,
            "incident_group": group,
            "affected_service_id": fleet_affected_service_id(index),
            "unrelated_service_id": fleet_unrelated_service_id(index),
            "opened_at_utc": format_utc(timing.opened_at_utc),
            "window_start_utc": format_utc(timing.window_start_utc),
            "window_end_utc": format_utc(timing.window_end_utc),
            "diagnostic_cutoffs_utc": [format_utc(cutoff) for cutoff in cutoffs],
            "has_second_cutoff": timing.secondary_cutoff_utc is not None,
            "paired_deployment_id": paired_deployment_id,
            "paired_release_version": fleet_paired_release_version(index),
            "unrelated_deployment_id": unrelated_deployment_id,
            "unrelated_release_version": fleet_unrelated_release_version(index),
            "gap": (
                {
                    "missing_condition": missing_condition,
                    "assertion_plan": MISSING_CONDITION_ASSERTION_PLAN[missing_condition],
                }
                if missing_condition is not None
                else None
            ),
            "expected_evidence_keys": [],
            "required_evidence_keys": [],
            "distractor_evidence_keys": [],
            "trap_evidence_keys": {},
        }
        if evidence_labels is not None:
            evidence = evidence_labels[index]
            entry["expected_evidence_keys"] = evidence["expected_evidence_keys"]
            entry["required_evidence_keys"] = evidence["required_evidence_keys"]
            entry["distractor_evidence_keys"] = evidence["distractor_evidence_keys"]
            entry["trap_evidence_keys"] = evidence["trap_evidence_keys"]
            gap_detail = evidence["gap_detail"]
            if gap_detail is not None and isinstance(entry["gap"], dict):
                entry["gap"] = {**entry["gap"], **gap_detail}  # type: ignore[arg-type]
        incidents.append(entry)

    return {
        "batch_id": batch_id,
        "scenario": "fleet-v2",
        "labels_scope": (
            "Private evaluator labels for the fleet batch. Group, cutoff "
            "assignment, and missing conditions derive from incident opening "
            "order only and never appear in Bronze payloads. Evidence keys "
            "are derived from the generated records when supplied."
        ),
        "counts": {
            "sufficient": group_counts["sufficient"],
            "insufficient": group_counts["insufficient"],
            "noisy_resolvable": group_counts["noisy_resolvable"],
            "incidents_with_second_cutoff": len(FLEET_SECOND_CUTOFF_INDICES),
            "published_gold_cutoffs": FLEET_INCIDENT_COUNT + len(FLEET_SECOND_CUTOFF_INDICES),
        },
        "second_cutoff_indices": sorted(FLEET_SECOND_CUTOFF_INDICES),
        "missing_condition_assertion_plan": dict(MISSING_CONDITION_ASSERTION_PLAN),
        "incidents": incidents,
    }


