"""Trap sentences woven into a small set of fleet corpus sections.

Each sentence is a plain, self-describing note placed inside one existing
ledger section: current runbook guidance, a historical postmortem record,
revision-specific thresholds, metric definitions, a header-bound table
row, a cross-reference, an adjacent-section qualifier, evidence placed
after distractors, and the harmless sentinel. The corpus builder keeps
every section inside its pinned byte class by padding with generic
sentences around these notes, so the structural ledger counts do not
move. Marker prefixes are exported so private labels can locate the
exact spans without guessing.
"""

from __future__ import annotations

from typing import Protocol

from .config import GeneratorConfig
from .fleet_sentinel import (
    SENTINEL_CORPUS2_SERVICE_ID,
    SENTINEL_CORPUS2_TOPIC,
    SENTINEL_CORPUS_SERVICE_ID,
    SENTINEL_CORPUS_TOPIC,
    fleet_sentinel_sentence,
)

# Marker prefixes for the decisive sentences. Each marker is unique in the
# generated corpus except the revision threshold, which appears once per
# revision of its single document with a different value.
ROLE_CURRENT_MARKER = "Current role note:"
ROLE_HISTORICAL_MARKER = "Historical role note:"
DEFINITION_MARKER = "Definition note:"
DISTINCT_SIGNALS_MARKER = "These two names describe different signals;"
REVISION_THRESHOLD_MARKER = "Revision threshold note:"
AVAILABILITY_THRESHOLD_MARKER = "Availability review threshold:"
CROSS_REFERENCE_MARKER = "Cross-reference note:"
MITIGATION_STEP_MARKER = "Mitigation step note:"
QUALIFIER_MARKER = "Qualifier note (exception to the preceding section):"
DISTRACTOR_MARKER = "For cache_hit_rate on profile-service,"
DECISIVE_AFTER_MARKER = "Decision after distractors:"
TABLE_ROW_MARKER = "| p95_latency_ms | ms | Review threshold 250 ms applies with this header |"
TABLE_HEADER = "| Signal | Canonical unit | Review note |"

_CHECKOUT_AVAILABILITY = ("checkout-api", "checkout-availability")
_INVENTORY_ACCURACY = ("inventory-service", "inventory-accuracy")

_ROLE_CURRENT = (
    "Current role note: for checkout availability, the current review "
    "threshold for p95_latency_ms is 250 ms; follow this runbook for a "
    "present incident."
)
_ROLE_HISTORICAL = (
    "Historical role note: during the earlier checkout availability "
    "period, reviewers recorded p95_latency_ms readings against a 410 ms "
    "line; this record is context for that earlier period, not proof for "
    "a present incident."
)
_DEFINITIONS = (
    (
        "Definition note: latency_ms is a single latency reading in ms for "
        "one observation."
    ),
    (
        "Definition note: p95_latency_ms is the 95th percentile latency in ms "
        "over the stated window."
    ),
    (
        "These two names describe different signals; do not treat a "
        "latency_ms reading as a p95_latency_ms value or the reverse."
    ),
)
_AVAILABILITY_CHECKOUT = (
    "Availability review threshold: for checkout-api, the availability "
    "review threshold for p95_latency_ms is 250 ms in the stated window."
)
_AVAILABILITY_INVENTORY = (
    "Availability review threshold: for inventory-service, the "
    "availability review threshold for p95_latency_ms is 250 ms in the "
    "stated window."
)
_CROSS_REFERENCE = (
    "Cross-reference note: the payments adapter dependency health "
    "diagnostics runbook, revision 2, holds the payment dependency "
    "detail for this review."
)
_CROSS_REFERENCE_2 = (
    "Cross-reference note: the payments adapter dependency health "
    "diagnostics runbook, revision 2, holds the payment dependency "
    "detail for the queue review."
)
_MITIGATION_STEP = (
    "Mitigation step note: when error_rate for checkout-api stays above "
    "its review threshold in two consecutive checks, apply the smallest "
    "reversible step and record the window."
)
_QUALIFIER = (
    "Qualifier note (exception to the preceding section): do not apply "
    "that step when dependency_latency_ms readings are missing; record "
    "the missing window as a telemetry gap instead."
)
_AFTER_DISTRACTORS = (
    (
        "For cache_hit_rate on profile-service, the notes record the hit "
        "readings and their window."
    ),
    (
        "For success_rate on payments-adapter, the notes record successful "
        "readings beside error readings."
    ),
    (
        "Decision after distractors: when dependency_latency_ms for "
        "checkout-api and its dependency rise together, treat the dependency "
        "path as the deciding evidence."
    ),
)


def _revision_threshold(revision: int) -> str:
    """Return the revision-specific threshold sentence for one revision."""
    value = 700 if revision == 1 else 300
    return (
        f"{REVISION_THRESHOLD_MARKER} the review threshold for "
        f"dependency_latency_ms is {value} ms in this revision."
    )


class _SpecLike(Protocol):
    """The document fields the trap placement matches on."""

    service_id: str
    topic: str
    slot_index: int


def corpus_trap_sentences(
    spec: _SpecLike, revision: int, section_index: int, config: GeneratorConfig
) -> tuple[str, ...]:
    """Return the trap sentences for one section, or an empty tuple.

    Matching is by service, topic, and document slot, so the same notes
    land in the same sections for every seed; only the sentinel sentence
    varies with the configuration.
    """
    service_id, topic, slot_index = spec.service_id, spec.topic, spec.slot_index
    if (service_id, topic) == _CHECKOUT_AVAILABILITY:
        if slot_index == 0:
            if section_index == 0:
                return (_ROLE_CURRENT, _AVAILABILITY_CHECKOUT)
            if section_index == 1:
                return (_CROSS_REFERENCE,)
            if section_index == 2:
                return _DEFINITIONS
        elif slot_index == 1:
            if section_index == 1:
                return (_revision_threshold(revision),)
            if section_index == 2:
                return _AFTER_DISTRACTORS
        elif slot_index == 2:
            if section_index == 1:
                return (_MITIGATION_STEP,)
            if section_index == 2:
                return (_QUALIFIER,)
        elif slot_index == 3 and section_index == 0:
            return (_ROLE_HISTORICAL,)
    elif (service_id, topic) == _INVENTORY_ACCURACY and slot_index == 0 and section_index == 0:
        return (_AVAILABILITY_INVENTORY,)
    elif slot_index == 0 and section_index == 1 and (
        (service_id, topic)
        in {
            (SENTINEL_CORPUS_SERVICE_ID, SENTINEL_CORPUS_TOPIC),
            (SENTINEL_CORPUS2_SERVICE_ID, SENTINEL_CORPUS2_TOPIC),
        }
    ):
        return (fleet_sentinel_sentence(config),)
    elif (
        (service_id, topic) == ("notification-worker", "notification-queue-backlog")
        and slot_index == 0
        and section_index == 1
    ):
        return (_CROSS_REFERENCE_2,)
    elif (
        (service_id, topic) == ("inventory-service", "inventory-reservation")
        and slot_index == 0
        and section_index == 2
    ):
        return _DEFINITIONS
    return ()


def corpus_trap_table(spec: _SpecLike, section_index: int) -> str | None:
    """Return the header-bound threshold table for its one section."""
    if (
        (spec.service_id, spec.topic) == _CHECKOUT_AVAILABILITY
        and spec.slot_index == 0
        and section_index == 1
    ):
        return (
            f"{TABLE_HEADER}\n| --- | --- | --- |\n{TABLE_ROW_MARKER}\n"
            "| latency_ms | ms | A single reading is not the percentile |"
        )
    return None
