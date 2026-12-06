"""Observation values and keys returned by the read-only Gold adapter.

An observation is data, never an instruction.  It carries the Gold key and the
full Bronze lineage so a later citation can be traced back to one source row.
This module never decides eligibility: that happens once, in the adapter, before
an observation is constructed.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from synthetic_incidents.serialization import canonical_json, format_utc


class EvidenceType(StrEnum):
    """Closed set of published Gold observation types."""

    INCIDENT_EVENT = "INCIDENT_EVENT"
    DEPLOYMENT = "DEPLOYMENT"
    METRIC = "METRIC"
    LOG = "LOG"
    TRACE_SPAN = "TRACE_SPAN"
    ALERT_EVENT = "ALERT_EVENT"


class SnapshotState(StrEnum):
    """Availability of the structural snapshot; ``UNKNOWN`` only before I/O."""

    PUBLISHED = "PUBLISHED"
    NOT_PUBLISHED = "NOT_PUBLISHED"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class SnapshotMetadata:
    """Published flag plus the fingerprint of the frozen Gold slice."""

    state: SnapshotState
    snapshot_sha256: str | None
    row_count: int = 0


def observation_key(
    *,
    incident_id: str,
    diagnostic_cutoff_utc: datetime,
    evidence_type: EvidenceType | str,
    evidence_id: str,
    source_version: int,
) -> str:
    """Compute the contract's stable observation key.

    Rank, read time, service and run identity are deliberately absent: the same
    Gold row at the same cutoff has the same key in every context strategy.
    """
    payload = {
        "diagnostic_cutoff_utc": format_utc(diagnostic_cutoff_utc),
        "evidence_id": evidence_id,
        "evidence_type": str(evidence_type),
        "incident_id": incident_id,
        "source_version": source_version,
    }
    return "obs1_" + hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class TimelineObservation:
    """One eligible Gold row with its key, times and lineage.

    ``ingested_at_utc`` is kept as lineage only.  It is never compared with the
    cutoff, because a late pipeline delivery does not change observation time.
    """

    evidence_key: str
    evidence_type: EvidenceType
    evidence_id: str
    source_version: int
    incident_id: str
    environment_id: str
    service_id: str | None
    event_time_utc: datetime
    source_available_at_utc: datetime
    observation_summary: str
    metric_name: str | None
    measurement_value: str | None
    measurement_unit: str | None
    source_name: str
    source_record_id: str
    source_batch_id: str
    payload_sha256: str
    business_sha256: str
    contract_version: str
    generator_version: str
    seed: int
    ingested_at_utc: datetime | None

    def mapping(self) -> dict[str, object]:
        """Body-free, JSON-safe projection for a tool result."""
        return {
            "evidence_key": self.evidence_key,
            "evidence_type": self.evidence_type.value,
            "evidence_id": self.evidence_id,
            "source_version": self.source_version,
            "incident_id": self.incident_id,
            "environment_id": self.environment_id,
            "service_id": self.service_id,
            "event_time_utc": format_utc(self.event_time_utc),
            "source_available_at_utc": format_utc(self.source_available_at_utc),
            "observation_summary": self.observation_summary,
            "metric_name": self.metric_name,
            "measurement_value": self.measurement_value,
            "measurement_unit": self.measurement_unit,
            "source_name": self.source_name,
            "source_record_id": self.source_record_id,
            "source_batch_id": self.source_batch_id,
            "payload_sha256": self.payload_sha256,
            "business_sha256": self.business_sha256,
            "contract_version": self.contract_version,
            "generator_version": self.generator_version,
            "seed": self.seed,
            "ingested_at_utc": (
                format_utc(self.ingested_at_utc)
                if self.ingested_at_utc is not None
                else None
            ),
        }


def measurement_text(value: object) -> str | None:
    """Keep the Decimal scale from S02 instead of rounding or inventing a unit."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return str(value)
    return str(value)
