"""Ledger records and snapshot identity for the fleet structured pipeline.

The orchestrator in ``fleet_pipeline`` appends one entry per verified stage
step and one per Gold cutoff pair; this module owns only those immutable
record shapes and the canonical snapshot hash, so tests and the Databricks
adapter share exactly one definition of a complete ledger.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from .fleet_replay import ReplayOutcome
from typing import Literal

from .gold_contracts import MissingTelemetry
from .serialization import canonical_json, format_utc

StageAction = Literal["EXECUTED", "ALREADY_COMPLETE", "VERIFIED_NOOP"]
CutoffKind = Literal["PRIMARY", "SECONDARY"]


@dataclass(frozen=True)
class StageLedgerEntry:
    """One verified stage step with the counts that prove it."""

    stage: str
    batch_id: str | None
    action: StageAction
    detail: Mapping[str, object]

    def as_dict(self) -> dict[str, object]:
        return {
            "stage": self.stage,
            "batch_id": self.batch_id,
            "action": self.action,
            "detail": dict(self.detail),
        }


@dataclass(frozen=True)
class GoldSnapshotState:
    """Verified Gold read-back for one incident/cutoff pair."""

    incident_id: str
    cutoff_utc: datetime
    timeline_count: int
    evidence_counts: Mapping[str, int]
    snapshot_sha256: str
    missing_telemetry: tuple[MissingTelemetry, ...] = ()

    def as_dict(self) -> dict[str, object]:
        return {
            "incident_id": self.incident_id,
            "diagnostic_cutoff_utc": format_utc(self.cutoff_utc),
            "timeline_count": self.timeline_count,
            "evidence_counts": dict(sorted(self.evidence_counts.items())),
            "snapshot_sha256": self.snapshot_sha256,
            "missing_telemetry": [
                {
                    "service_id": gap.service_id,
                    "evidence_type": gap.evidence_type,
                    "window_start_utc": format_utc(gap.window_start_utc),
                    "window_end_utc": format_utc(gap.window_end_utc),
                }
                for gap in self.missing_telemetry
            ],
        }


@dataclass(frozen=True)
class GoldLedgerEntry:
    """Per-cutoff publish/read-back record; one entry per Gold pair, always."""

    incident_id: str
    cutoff_utc: datetime
    kind: CutoffKind
    action: StageAction
    timeline_count: int
    snapshot_sha256: str
    evidence_counts: Mapping[str, int]
    missing_telemetry: tuple[MissingTelemetry, ...]

    def as_dict(self) -> dict[str, object]:
        state = GoldSnapshotState(
            incident_id=self.incident_id,
            cutoff_utc=self.cutoff_utc,
            timeline_count=self.timeline_count,
            evidence_counts=self.evidence_counts,
            snapshot_sha256=self.snapshot_sha256,
            missing_telemetry=self.missing_telemetry,
        )
        return {"action": self.action, "kind": self.kind, **state.as_dict()}


@dataclass(frozen=True)
class CorrectionVisibility:
    """Visible correction version at the primary (and secondary) cutoff."""

    incident_id: str
    source_record_id: str
    primary_version: int | None
    secondary_version: int | None

    def as_dict(self) -> dict[str, object]:
        return {
            "incident_id": self.incident_id,
            "source_record_id": self.source_record_id,
            "primary_visible_version": self.primary_version,
            "secondary_visible_version": self.secondary_version,
        }

@dataclass(frozen=True)
class CorpusReadbackEntry:
    """One published corpus file verified by read-back hash (per document)."""

    document_id: str
    document_version: int
    source_version: int
    document_kind: str
    content_sha256: str
    uri: str

    def as_dict(self) -> dict[str, object]:
        return {
            "document_id": self.document_id,
            "document_version": self.document_version,
            "source_version": self.source_version,
            "document_kind": self.document_kind,
            "content_sha256": self.content_sha256,
            "uri": self.uri,
        }


@dataclass(frozen=True)
class ChunkReadbackEntry:
    """Structural chunks materialized for one verified document revision."""

    document_id: str
    document_version: int
    source_version: int
    content_sha256: str
    chunk_count: int
    unit_config_sha256: str

    def as_dict(self) -> dict[str, object]:
        return {
            "document_id": self.document_id,
            "document_version": self.document_version,
            "source_version": self.source_version,
            "content_sha256": self.content_sha256,
            "chunk_count": self.chunk_count,
            "unit_config_sha256": self.unit_config_sha256,
        }


@dataclass(frozen=True)
class FleetRunLedger:
    """Complete run record: stage steps, replay outcome, visibility, Gold loop."""

    batch_id: str
    correction_batch_id: str
    manifest_version: str | None
    stages: tuple[StageLedgerEntry, ...] = ()
    replay: ReplayOutcome | None = None
    correction_visibility: tuple[CorrectionVisibility, ...] = ()
    gold: tuple[GoldLedgerEntry, ...] = ()
    corpus: tuple[CorpusReadbackEntry, ...] = ()
    chunks: tuple[ChunkReadbackEntry, ...] = ()

    def as_dict(self) -> dict[str, object]:
        replay = self.replay
        return {
            "batch_id": self.batch_id,
            "correction_batch_id": self.correction_batch_id,
            "manifest_version": self.manifest_version,
            "stages": [entry.as_dict() for entry in self.stages],
            "replay": (
                None
                if replay is None
                else {
                    "inserted_count": replay.inserted_count,
                    "reused_count": replay.reused_count,
                    "delivery_count": replay.delivery_count,
                }
            ),
            "correction_visibility": [entry.as_dict() for entry in self.correction_visibility],
            "gold": [entry.as_dict() for entry in self.gold],
            "gold_pair_count": len(self.gold),
            "corpus": [entry.as_dict() for entry in self.corpus],
            "corpus_document_count": len(self.corpus),
            "chunks": [entry.as_dict() for entry in self.chunks],
            "chunk_count": sum(entry.chunk_count for entry in self.chunks),
        }


@dataclass(frozen=True)
class FleetRunResult:
    """A verified fleet run; only constructed after all 36 pairs read back."""

    ledger: FleetRunLedger

    @property
    def status(self) -> Literal["COMPLETE"]:
        return "COMPLETE"

    def as_dict(self) -> dict[str, object]:
        return {"status": self.status, **self.ledger.as_dict()}


def gold_snapshot_sha256(rows: Sequence[Mapping[str, object]]) -> str:
    """Hash a Gold read-back rowset canonically (sorted rows, stringified cells).

    Identity only: two read-backs of the same immutable snapshot hash equal,
    and any changed row changes the hash. Values are stringified
    deterministically (UTC timestamps in contract format, decimals plain).
    """

    def cell(value: object) -> object:
        if isinstance(value, datetime):
            return format_utc(value) if value.tzinfo is not None else value.isoformat()
        if isinstance(value, Decimal):
            return format(value, "f")
        return value

    payload = [{name: cell(row[name]) for name in sorted(row)} for row in rows]
    payload.sort(key=lambda item: canonical_json(item))
    return sha256(canonical_json(payload).encode("utf-8")).hexdigest()
