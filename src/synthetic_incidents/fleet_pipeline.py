"""Fleet structured-pipeline orchestration over the guarded medallion stages.

This module is the runtime-independent half of the fleet pipeline (the
Databricks notebook supplies Spark execution only). It composes the existing
guarded stages in one fixed order and verifies durable read-backs after every
step, so a run can resume after a failure without rewriting finished work:

1. Bronze ingest of the primary fleet batch from its staged fixture.
2. Replay verification: the 348 second deliveries must already exist in
   Bronze with the same key/version/hash (insert nothing; a mutated hash is
   a conflict and stops the run).
3. Silver normalization of the primary batch. The designed terminal state is
   ``PARTIAL`` with exactly 24 ``MISSING_FOREIGN_REFERENCE`` orphan
   ``trace_span`` quarantines and 32,000 valid rows; any other count, reason,
   or source is a failure, never a success.
4. Corpus publication (``publish-corpus``) of the primary batch's 108
   ``document_version`` files under the ``retrieval-corpus-v2`` selector,
   read back file-by-file and manifest row by manifest row; v1 corpus
   files and manifest rows are never mutated.
5. Structural chunk materialization at the pinned structural configuration
   (``section`` / 600 bytes / overlap 0 / UTF-8), verified by span coverage
   and a deterministic rebuild (888 chunks).
6. Correction delivery as a *separate* Bronze batch (24 version-2
   ``latency_ms`` records, available exactly at primary cutoff + 30 minutes),
   then its own Silver normalization. The primary batch and its totals are
   never mutated; Gold lineage simply spans both batches.
7. Gold publication in a loop over all 36 ``(incident_id, cutoff)`` pairs,
   each read back and recorded in a per-cutoff ledger. One successful run
   never stands in for the other cutoffs.

Before the Gold loop, correction visibility is verified through the same
as-of selection Gold applies to its context: at each primary cutoff the
visible version of the corrected sample is 1, and at each secondary cutoff
(30 minutes later, exactly the correction availability) it is 2.

The corpus stages run only when the request enables them (the fleet
notebook's default ``retrieval-corpus-v2`` selector); this module creates
no index and publishes no Gold timeline rows. Missing telemetry stays an
explicit gap in the Gold read-back, never a synthesized zero.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from typing import Literal, Protocol

from .fleet_corpus_publish import (
    FLEET_CORPUS_DOCUMENT_COUNT,
    FLEET_CORPUS_MANIFEST_VERSION,
    FLEET_EXPECTED_CHUNK_COUNT,
    STANDARD_CHUNK_CONFIG,
    FleetCorpusPublishError,
    materialize_fleet_chunks,
)
from .fleet_ledger import (
    ChunkReadbackEntry,
    CorpusReadbackEntry,
    CorrectionVisibility,
    FleetRunLedger,
    FleetRunResult,
    GoldLedgerEntry,
    GoldSnapshotState,
    StageLedgerEntry,
)
from .fleet_replay import ReplayOutcome
from .fleet_scenario import FLEET_INCIDENT_COUNT, fleet_incident_timing
from .fleet_telemetry import fleet_correction_deliveries
from .generator import logical_sha256_for
from .gold_contracts import ExpectedQuarantine
from .models import SourceRecord, SyntheticDataset
from .serialization import format_utc
from .retrieval_snapshot import VerifiedSnapshot
from .silver import parse_offset_timestamp
from .staged_fixture import StagedFixtureError, validate_batch_id
# Primary-batch ledger for the full v2 batch (structure, telemetry, corpus).
# Received counts are distinct raw records per source; valid = received -
# quarantined for the designed source.
EXPECTED_RECEIVED_BY_SOURCE: Mapping[str, int] = {
    "alert_event": 264,
    "document_version": 108,
    "deployment": 72,
    "incident": 24,
    "incident_event": 144,
    "incident_evidence_link": 672,
    "log_event": 864,
    "metric_sample": 29_592,
    "service": 8,
    "service_dependency": 12,
    "trace_span": 264,
}
EXPECTED_PRIMARY_RECORD_COUNT = sum(EXPECTED_RECEIVED_BY_SOURCE.values())
EXPECTED_QUARANTINED_COUNT = 24
EXPECTED_QUARANTINE_SOURCE = "trace_span"
EXPECTED_QUARANTINE_RULE = "MISSING_FOREIGN_REFERENCE"
EXPECTED_VALID_COUNT = EXPECTED_PRIMARY_RECORD_COUNT - EXPECTED_QUARANTINED_COUNT
EXPECTED_REPLAY_COUNT = 348
EXPECTED_CORRECTION_COUNT = 24
EXPECTED_GOLD_PAIR_COUNT = 36
EXPECTED_CORPUS_FILE_COUNT = FLEET_CORPUS_DOCUMENT_COUNT
EXPECTED_MANIFEST_ROW_COUNT = FLEET_CORPUS_DOCUMENT_COUNT
EXPECTED_CHUNK_COUNT = FLEET_EXPECTED_CHUNK_COUNT
CORRECTION_AVAILABILITY_OFFSET = timedelta(minutes=30)
CORRECTION_SOURCE_VERSION = 2

_BRONZE_ADVANCED = frozenset({"BRONZE_COMPLETE", "SILVER_COMPLETE", "GOLD_COMPLETE", "PARTIAL"})
_SILVER_ADVANCED = frozenset({"SILVER_COMPLETE", "GOLD_COMPLETE", "PARTIAL"})

CutoffKind = Literal["PRIMARY", "SECONDARY"]


class FleetPipelineError(RuntimeError):
    """A run stopped before every stage/cutoff verified; carries the ledger so far."""

    def __init__(self, message: str, *, ledger: FleetRunLedger | None = None) -> None:
        super().__init__(message)
        self.ledger = ledger

    def as_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {"status": "FAILED", "error": str(self)}
        if self.ledger is not None:
            payload["ledger"] = self.ledger.as_dict()
        return payload


class FleetRequestError(FleetPipelineError):
    """The cutoff/correction plan or batch identity is not a valid fleet request."""


def designed_quarantine_expectation(batch_id: str) -> tuple[ExpectedQuarantine, ...]:
    """Return the one quarantine breakdown Gold may rely on for the primary batch."""
    return (
        ExpectedQuarantine(
            batch_id=validate_batch_id(batch_id),
            source_name=EXPECTED_QUARANTINE_SOURCE,
            rule_code=EXPECTED_QUARANTINE_RULE,
            count=EXPECTED_QUARANTINED_COUNT,
        ),
    )


def correction_batch_id(primary_batch_id: str) -> str:
    """Derive the separate correction delivery batch ID from the primary batch.

    The correction is a distinct Bronze batch with its own manifest and Silver
    status; deriving its ID deterministically from the primary ID keeps the
    lineage explicit and prevents accidental reuse of the primary batch ID.
    """
    primary = validate_batch_id(primary_batch_id)
    digest = sha256(f"fleet-correction:{primary}".encode("utf-8")).hexdigest()[:24]
    return f"batch-{digest}"


def correction_dataset(primary: SyntheticDataset) -> SyntheticDataset:
    """Compose the correction delivery batch from a verified primary dataset."""
    records = fleet_correction_deliveries(primary)
    batch_id = correction_batch_id(primary.batch_id)
    return SyntheticDataset(
        config=primary.config,
        batch_id=batch_id,
        records=records,
        logical_sha256=logical_sha256_for(primary.config, batch_id, records),
    )


@dataclass(frozen=True)
class FleetCutoff:
    """One Gold snapshot target: an incident at its primary or secondary cutoff."""

    incident_id: str
    cutoff_utc: datetime
    kind: CutoffKind
    index: int


@dataclass(frozen=True)
class FleetCorrectionKey:
    """The corrected sample whose visible version must flip between cutoffs."""

    incident_id: str
    source_record_id: str
    source_available_at_utc: datetime


def _incident_records_sorted(dataset: SyntheticDataset) -> tuple[SourceRecord, ...]:
    incidents = [r for r in dataset.records if r.source_name == "incident"]
    if len(incidents) != FLEET_INCIDENT_COUNT:
        raise FleetRequestError(
            f"fleet dataset must hold {FLEET_INCIDENT_COUNT} incidents, got {len(incidents)}"
        )
    return tuple(sorted(incidents, key=lambda r: str(r.payload["opened_at_utc"])))


def fleet_cutoff_plan(dataset: SyntheticDataset) -> tuple[FleetCutoff, ...]:
    """Derive the 36 Gold pairs from incident payloads, cross-checked by timing.

    Incident order is by ``opened_at_utc``; position ``i`` must match the fixed
    timing layout (opened, window, primary cutoff) exactly, so a shuffled or
    regenerated batch cannot silently reassign cutoffs to incidents.
    """
    pairs: list[FleetCutoff] = []
    for index, record in enumerate(_incident_records_sorted(dataset)):
        timing = fleet_incident_timing(index)
        payload = record.payload
        incident_id = str(payload["incident_id"])
        opened = parse_offset_timestamp(payload["opened_at_utc"], "opened_at_utc")
        primary = parse_offset_timestamp(
            payload["diagnostic_cutoff_utc"], "diagnostic_cutoff_utc"
        )
        if opened != timing.opened_at_utc or primary != timing.primary_cutoff_utc:
            raise FleetRequestError(
                f"incident {incident_id} at position {index} does not match the fixed "
                "fleet timing layout; refusing to derive cutoffs"
            )
        pairs.append(
            FleetCutoff(
                incident_id=incident_id,
                cutoff_utc=timing.primary_cutoff_utc,
                kind="PRIMARY",
                index=index,
            )
        )
        if timing.secondary_cutoff_utc is not None:
            pairs.append(
                FleetCutoff(
                    incident_id=incident_id,
                    cutoff_utc=timing.secondary_cutoff_utc,
                    kind="SECONDARY",
                    index=index,
                )
            )
    if len(pairs) != EXPECTED_GOLD_PAIR_COUNT:
        raise FleetRequestError(
            f"fleet cutoff plan must hold {EXPECTED_GOLD_PAIR_COUNT} pairs, got {len(pairs)}"
        )
    return tuple(pairs)


def fleet_correction_keys(dataset: SyntheticDataset) -> tuple[FleetCorrectionKey, ...]:
    """Map each correction delivery to its incident, checking real availability."""
    incidents = _incident_records_sorted(dataset)
    deliveries = fleet_correction_deliveries(dataset)
    if len(deliveries) != EXPECTED_CORRECTION_COUNT:
        raise FleetRequestError(
            f"expected {EXPECTED_CORRECTION_COUNT} correction deliveries, got {len(deliveries)}"
        )
    keys: list[FleetCorrectionKey] = []
    for index, delivery in enumerate(deliveries):
        timing = fleet_incident_timing(index)
        expected_available = timing.primary_cutoff_utc + CORRECTION_AVAILABILITY_OFFSET
        if delivery.source_version != CORRECTION_SOURCE_VERSION:
            raise FleetRequestError("correction deliveries must be source_version 2")
        if delivery.source_available_at_utc != expected_available:
            raise FleetRequestError(
                "correction availability must be primary cutoff + 30 minutes"
            )
        keys.append(
            FleetCorrectionKey(
                incident_id=str(incidents[index].payload["incident_id"]),
                source_record_id=delivery.source_record_id,
                source_available_at_utc=delivery.source_available_at_utc,
            )
        )
    return tuple(keys)


@dataclass(frozen=True)
class BatchSourceState:
    """Durable per-source manifest row for one batch, read back from Bronze."""

    source_name: str
    status: str
    received_count: int
    quarantined_count: int


@dataclass(frozen=True)
class QuarantineBreakdown:
    """Stored quarantine rows for one batch grouped by source and rule."""

    source_name: str
    rule_code: str
    count: int




@dataclass(frozen=True)
class GoldPublishOutcome:
    """Publisher result for one cutoff before its durable read-back."""

    timeline_count: int
    evidence_counts: Mapping[str, int]


@dataclass(frozen=True)
class CorpusPublishOutcome:
    """Corpus publisher result before the durable manifest/file read-back."""

    document_count: int


class FleetStageProbe(Protocol):
    """Read durable stage output; never infer progress from a notebook exit."""

    def batch_state(self, batch_id: str) -> tuple[BatchSourceState, ...]: ...

    def quarantine_breakdown(self, batch_id: str) -> tuple[QuarantineBreakdown, ...]: ...

    def gold_snapshot(
        self, incident_id: str, cutoff_utc: datetime
    ) -> GoldSnapshotState | None: ...

    def visible_version(
        self,
        incident_id: str,
        cutoff_utc: datetime,
        source_name: str,
        source_record_id: str,
    ) -> int | None: ...

    def corpus_snapshot(
        self, batch_id: str, manifest_version: str
    ) -> VerifiedSnapshot | None: ...


class FleetStageRunner(Protocol):
    """Execute guarded stage work; the orchestrator re-reads durable state after."""

    def run_bronze(self, batch_id: str) -> None: ...

    def run_silver(self, batch_id: str) -> None: ...

    def ingest_replay(self) -> ReplayOutcome: ...

    def ingest_correction_bronze(self) -> None: ...

    def publish_gold(self, incident_id: str, cutoff_utc: datetime) -> GoldPublishOutcome: ...

    def publish_corpus(
        self, batch_id: str, manifest_version: str
    ) -> CorpusPublishOutcome: ...


@dataclass(frozen=True)
class FleetPipelineRequest:
    """One fleet run identity: primary batch, 36 cutoffs, 24 correction keys.

    ``publish_corpus`` gates the corpus/chunk stages after Silver. When it
    is enabled, ``manifest_version`` must be the pinned v2 selector
    (``retrieval-corpus-v2``); a structured-only run disables it and
    carries no corpus selector requirement.
    """

    batch_id: str
    cutoffs: tuple[FleetCutoff, ...]
    correction_keys: tuple[FleetCorrectionKey, ...]
    manifest_version: str | None = None
    publish_corpus: bool = True

    def __post_init__(self) -> None:
        try:
            batch_id = validate_batch_id(self.batch_id)
        except StagedFixtureError as error:
            raise FleetRequestError(str(error)) from error
        object.__setattr__(self, "batch_id", batch_id)
        if self.manifest_version is not None:
            if not isinstance(self.manifest_version, str) or not self.manifest_version.strip():
                raise FleetRequestError("manifest_version must be a non-empty string or None")
            object.__setattr__(self, "manifest_version", self.manifest_version.strip())
        if self.publish_corpus and self.manifest_version != FLEET_CORPUS_MANIFEST_VERSION:
            raise FleetRequestError(
                "fleet corpus stage requires manifest_version="
                f"{FLEET_CORPUS_MANIFEST_VERSION!r}"
            )
        pairs = {(c.incident_id, c.cutoff_utc) for c in self.cutoffs}
        if len(self.cutoffs) != EXPECTED_GOLD_PAIR_COUNT or len(pairs) != len(self.cutoffs):
            raise FleetRequestError(
                f"cutoff plan must hold {EXPECTED_GOLD_PAIR_COUNT} unique pairs"
            )
        primary_by_incident = {
            c.incident_id: c.cutoff_utc for c in self.cutoffs if c.kind == "PRIMARY"
        }
        secondary_by_incident = {
            c.incident_id: c.cutoff_utc for c in self.cutoffs if c.kind == "SECONDARY"
        }
        if len(primary_by_incident) != FLEET_INCIDENT_COUNT:
            raise FleetRequestError("cutoff plan must hold one PRIMARY per fleet incident")
        if len(self.correction_keys) != EXPECTED_CORRECTION_COUNT:
            raise FleetRequestError(
                f"correction plan must hold {EXPECTED_CORRECTION_COUNT} keys"
            )
        seen_incidents: set[str] = set()
        for key in self.correction_keys:
            if key.incident_id in seen_incidents or key.incident_id not in primary_by_incident:
                raise FleetRequestError("correction keys must cover each incident exactly once")
            seen_incidents.add(key.incident_id)
            expected_available = (
                primary_by_incident[key.incident_id] + CORRECTION_AVAILABILITY_OFFSET
            )
            if key.source_available_at_utc != expected_available:
                raise FleetRequestError(
                    "correction availability must equal primary cutoff + 30 minutes"
                )
            secondary = secondary_by_incident.get(key.incident_id)
            primary = primary_by_incident[key.incident_id]
            if secondary is not None and not primary < key.source_available_at_utc <= secondary:
                raise FleetRequestError(
                    "correction must become visible strictly after C1 and by C2"
                )

    @property
    def correction_batch_id(self) -> str:
        """Separate delivery batch for the corrections; never the primary batch."""
        return correction_batch_id(self.batch_id)

    def primary_cutoff(self, incident_id: str) -> datetime:
        return next(
            c.cutoff_utc
            for c in self.cutoffs
            if c.incident_id == incident_id and c.kind == "PRIMARY"
        )

    def secondary_cutoff(self, incident_id: str) -> datetime | None:
        return next(
            (
                c.cutoff_utc
                for c in self.cutoffs
                if c.incident_id == incident_id and c.kind == "SECONDARY"
            ),
            None,
        )






def _source_map(
    states: Sequence[BatchSourceState],
) -> dict[str, BatchSourceState]:
    result: dict[str, BatchSourceState] = {}
    for state in states:
        if state.source_name in result:
            raise FleetPipelineError(f"duplicate batch source state for {state.source_name}")
        result[state.source_name] = state
    return result


def _bronze_complete(
    states: Mapping[str, BatchSourceState], expected: Mapping[str, int]
) -> bool:
    if set(states) != set(expected):
        return False
    return all(
        state.received_count == expected[name] and state.status in _BRONZE_ADVANCED
        for name, state in states.items()
    )


def _primary_silver_problems(
    states: Mapping[str, BatchSourceState],
    breakdown: Sequence[QuarantineBreakdown],
) -> list[str]:
    """Return every deviation from the designed PARTIAL terminal state."""
    problems: list[str] = []
    if set(states) != set(EXPECTED_RECEIVED_BY_SOURCE):
        problems.append("source set differs from the primary fleet ledger")
        return problems
    for name, state in sorted(states.items()):
        if state.received_count != EXPECTED_RECEIVED_BY_SOURCE[name]:
            problems.append(f"{name}: received {state.received_count}")
        expected_status = (
            "PARTIAL" if name == EXPECTED_QUARANTINE_SOURCE else "SILVER_COMPLETE"
        )
        expected_quarantined = (
            EXPECTED_QUARANTINED_COUNT if name == EXPECTED_QUARANTINE_SOURCE else 0
        )
        if state.status != expected_status:
            problems.append(f"{name}: status {state.status} != {expected_status}")
        if state.quarantined_count != expected_quarantined:
            problems.append(f"{name}: quarantined {state.quarantined_count}")
    actual_breakdown = sorted(
        (item.source_name, item.rule_code, item.count) for item in breakdown
    )
    expected_breakdown = [
        (EXPECTED_QUARANTINE_SOURCE, EXPECTED_QUARANTINE_RULE, EXPECTED_QUARANTINED_COUNT)
    ]
    if actual_breakdown != expected_breakdown:
        problems.append(f"quarantine breakdown {actual_breakdown} != {expected_breakdown}")
    return problems


def _correction_silver_problems(
    states: Mapping[str, BatchSourceState],
    breakdown: Sequence[QuarantineBreakdown],
) -> list[str]:
    problems: list[str] = []
    if set(states) != {"metric_sample"}:
        return [f"correction batch sources {sorted(states)} != ['metric_sample']"]
    state = states["metric_sample"]
    if state.received_count != EXPECTED_CORRECTION_COUNT:
        problems.append(f"metric_sample: received {state.received_count}")
    if state.status != "SILVER_COMPLETE":
        problems.append(f"metric_sample: status {state.status}")
    if state.quarantined_count != 0:
        problems.append(f"metric_sample: quarantined {state.quarantined_count}")
    if breakdown:
        problems.append(f"unexpected quarantine breakdown {list(breakdown)}")
    return problems


def _silver_attempted(states: Mapping[str, BatchSourceState]) -> bool:
    return any(
        state.status in _SILVER_ADVANCED or state.quarantined_count > 0
        for state in states.values()
    )


def run_fleet_pipeline(
    request: FleetPipelineRequest,
    probe: FleetStageProbe,
    runner: FleetStageRunner,
) -> FleetRunResult:
    """Run Bronze -> replay -> Silver -> corpus -> chunks -> correction -> Gold.

    A step whose durable output already verifies is skipped, not rewritten;
    the probe is consulted again after every executed step, so a stage that
    exits without advancing durable state stops the run. Any failure raises
    ``FleetPipelineError`` carrying the ledger accumulated so far.
    """
    stages: list[StageLedgerEntry] = []
    gold_entries: list[GoldLedgerEntry] = []
    visibility: list[CorrectionVisibility] = []
    corpus_entries: list[CorpusReadbackEntry] = []
    chunk_entries: list[ChunkReadbackEntry] = []
    replay_outcome: ReplayOutcome | None = None

    def ledger() -> FleetRunLedger:
        return FleetRunLedger(
            batch_id=request.batch_id,
            correction_batch_id=request.correction_batch_id,
            manifest_version=request.manifest_version,
            stages=tuple(stages),
            replay=replay_outcome,
            correction_visibility=tuple(visibility),
            gold=tuple(gold_entries),
            corpus=tuple(corpus_entries),
            chunks=tuple(chunk_entries),
        )

    def fail(message: str) -> FleetPipelineError:
        return FleetPipelineError(message, ledger=ledger())

    try:
        # 1. Bronze primary.
        states = _source_map(probe.batch_state(request.batch_id))
        if _bronze_complete(states, EXPECTED_RECEIVED_BY_SOURCE):
            stages.append(StageLedgerEntry(
                "bronze", request.batch_id, "ALREADY_COMPLETE",
                {"record_count": EXPECTED_PRIMARY_RECORD_COUNT},
            ))
        else:
            runner.run_bronze(request.batch_id)
            states = _source_map(probe.batch_state(request.batch_id))
            if not _bronze_complete(states, EXPECTED_RECEIVED_BY_SOURCE):
                raise fail(
                    "Bronze primary read-back does not match the fleet ledger "
                    f"(sources={sorted(states)})"
                )
            stages.append(StageLedgerEntry(
                "bronze", request.batch_id, "EXECUTED",
                {"record_count": EXPECTED_PRIMARY_RECORD_COUNT},
            ))

        # 2. Replay deliveries: second ingest must be a no-op.
        replay_outcome = runner.ingest_replay()
        if (
            replay_outcome.delivery_count != EXPECTED_REPLAY_COUNT
            or replay_outcome.inserted_count != 0
            or replay_outcome.reused_count != EXPECTED_REPLAY_COUNT
        ):
            raise fail(
                "replay ingest is not the designed no-op: "
                f"inserted={replay_outcome.inserted_count} "
                f"reused={replay_outcome.reused_count} "
                f"deliveries={replay_outcome.delivery_count}"
            )
        stages.append(StageLedgerEntry(
            "replay", request.batch_id, "VERIFIED_NOOP",
            {
                "inserted_count": replay_outcome.inserted_count,
                "reused_count": replay_outcome.reused_count,
                "delivery_count": replay_outcome.delivery_count,
            },
        ))

        # 3. Silver primary with the designed PARTIAL acceptance rule.
        states = _source_map(probe.batch_state(request.batch_id))
        breakdown = probe.quarantine_breakdown(request.batch_id)
        problems = _primary_silver_problems(states, breakdown) if states else ["absent"]
        if not problems:
            stages.append(StageLedgerEntry(
                "silver", request.batch_id, "ALREADY_COMPLETE",
                {"normalized_count": EXPECTED_VALID_COUNT,
                 "quarantined_count": EXPECTED_QUARANTINED_COUNT, "status": "PARTIAL"},
            ))
        else:
            if states and _silver_attempted(states):
                raise fail(
                    "Silver primary state is not the designed PARTIAL outcome: "
                    + "; ".join(problems)
                )
            runner.run_silver(request.batch_id)
            states = _source_map(probe.batch_state(request.batch_id))
            breakdown = probe.quarantine_breakdown(request.batch_id)
            problems = _primary_silver_problems(states, breakdown)
            if problems:
                raise fail(
                    "Silver primary read-back is not the designed PARTIAL outcome: "
                    + "; ".join(problems)
                )
            stages.append(StageLedgerEntry(
                "silver", request.batch_id, "EXECUTED",
                {"normalized_count": EXPECTED_VALID_COUNT,
                 "quarantined_count": EXPECTED_QUARANTINED_COUNT, "status": "PARTIAL"},
            ))

        # 4. Corpus publication + chunk materialization (after primary Silver).
        # The corpus depends only on the primary batch's Silver documents, so
        # it runs before the correction delivery and the Gold loop. Progress
        # comes from the durable manifest/file read-back, never from the
        # child notebook's exit payload alone.
        if request.publish_corpus:
            manifest_version = request.manifest_version or FLEET_CORPUS_MANIFEST_VERSION
            snapshot = probe.corpus_snapshot(request.batch_id, manifest_version)
            corpus_action: str = "ALREADY_COMPLETE"
            if snapshot is None:
                outcome = runner.publish_corpus(request.batch_id, manifest_version)
                if outcome.document_count != EXPECTED_CORPUS_FILE_COUNT:
                    raise fail(
                        "corpus publish read-back count mismatch: "
                        f"published {outcome.document_count} files, "
                        f"expected {EXPECTED_CORPUS_FILE_COUNT}"
                    )
                corpus_action = "EXECUTED"
                snapshot = probe.corpus_snapshot(request.batch_id, manifest_version)
                if snapshot is None:
                    raise fail(
                        "corpus publish left no readable "
                        f"{manifest_version} snapshot for {request.batch_id}"
                    )
            if (
                snapshot.selector.batch_id != request.batch_id
                or snapshot.selector.manifest_version != manifest_version
            ):
                raise fail(
                    "corpus snapshot selector drift: expected "
                    f"({request.batch_id}, {manifest_version}), got "
                    f"({snapshot.selector.batch_id}, "
                    f"{snapshot.selector.manifest_version})"
                )
            try:
                materialized = materialize_fleet_chunks(snapshot)
            except FleetCorpusPublishError as error:
                raise fail(f"corpus/chunk read-back failed: {error}") from error
            corpus_entries.extend(materialized.corpus_entries)
            chunk_entries.extend(materialized.chunk_entries)
            stages.append(StageLedgerEntry(
                "publish_corpus", request.batch_id, corpus_action,  # type: ignore[arg-type]
                {
                    "manifest_version": manifest_version,
                    "document_count": len(corpus_entries),
                    "manifest_row_count": len(corpus_entries),
                    "snapshot_sha256": snapshot.snapshot_sha256,
                },
            ))
            stages.append(StageLedgerEntry(
                "materialize_chunks", request.batch_id,
                "EXECUTED" if corpus_action == "EXECUTED" else "VERIFIED_NOOP",
                {
                    "chunk_count": materialized.total_chunks,
                    "document_count": len(chunk_entries),
                    "unit_config_sha256": materialized.index.unit_config_sha256,
                    "strategy": STANDARD_CHUNK_CONFIG.strategy,
                    "max_bytes": STANDARD_CHUNK_CONFIG.max_bytes,
                    "overlap_bytes": STANDARD_CHUNK_CONFIG.overlap_bytes,
                    "boundary": STANDARD_CHUNK_CONFIG.boundary,
                },
            ))

        # 4a. Correction Bronze (separate batch; primary totals untouched).
        correction_batch = request.correction_batch_id
        states = _source_map(probe.batch_state(correction_batch))
        if _bronze_complete(states, {"metric_sample": EXPECTED_CORRECTION_COUNT}):
            stages.append(StageLedgerEntry(
                "correction_bronze", correction_batch, "ALREADY_COMPLETE",
                {"record_count": EXPECTED_CORRECTION_COUNT},
            ))
        else:
            runner.ingest_correction_bronze()
            states = _source_map(probe.batch_state(correction_batch))
            if not _bronze_complete(states, {"metric_sample": EXPECTED_CORRECTION_COUNT}):
                raise fail("correction Bronze read-back does not hold 24 metric_sample rows")
            stages.append(StageLedgerEntry(
                "correction_bronze", correction_batch, "EXECUTED",
                {"record_count": EXPECTED_CORRECTION_COUNT},
            ))

        # 4b. Correction Silver.
        states = _source_map(probe.batch_state(correction_batch))
        breakdown = probe.quarantine_breakdown(correction_batch)
        problems = _correction_silver_problems(states, breakdown) if states else ["absent"]
        if not problems:
            stages.append(StageLedgerEntry(
                "correction_silver", correction_batch, "ALREADY_COMPLETE",
                {"normalized_count": EXPECTED_CORRECTION_COUNT,
                 "quarantined_count": 0, "status": "SILVER_COMPLETE"},
            ))
        else:
            if states and _silver_attempted(states):
                raise fail(
                    "correction Silver state is not clean SILVER_COMPLETE: "
                    + "; ".join(problems)
                )
            runner.run_silver(correction_batch)
            states = _source_map(probe.batch_state(correction_batch))
            breakdown = probe.quarantine_breakdown(correction_batch)
            problems = _correction_silver_problems(states, breakdown)
            if problems:
                raise fail(
                    "correction Silver read-back is not clean: " + "; ".join(problems)
                )
            stages.append(StageLedgerEntry(
                "correction_silver", correction_batch, "EXECUTED",
                {"normalized_count": EXPECTED_CORRECTION_COUNT,
                 "quarantined_count": 0, "status": "SILVER_COMPLETE"},
            ))

        # 4c. Correction visibility through Gold's as-of context selection.
        for key in request.correction_keys:
            primary_version = probe.visible_version(
                key.incident_id, request.primary_cutoff(key.incident_id),
                "metric_sample", key.source_record_id,
            )
            secondary_version: int | None = None
            secondary = request.secondary_cutoff(key.incident_id)
            if secondary is not None:
                secondary_version = probe.visible_version(
                    key.incident_id, secondary, "metric_sample", key.source_record_id
                )
            visibility.append(CorrectionVisibility(
                incident_id=key.incident_id,
                source_record_id=key.source_record_id,
                primary_version=primary_version,
                secondary_version=secondary_version,
            ))
            if primary_version != 1 or (secondary is not None and secondary_version != 2):
                raise fail(
                    "correction visibility mismatch for "
                    f"{key.incident_id}: C1 sees v{primary_version}, "
                    f"C2 sees v{secondary_version}"
                )
        stages.append(StageLedgerEntry(
            "correction_visibility", correction_batch, "VERIFIED_NOOP",
            {"checked_count": len(visibility)},
        ))

        # 5. Gold loop: publish and read back every cutoff pair.
        for pair in request.cutoffs:
            existing = probe.gold_snapshot(pair.incident_id, pair.cutoff_utc)
            if existing is not None:
                if existing.timeline_count <= 0 or not existing.snapshot_sha256:
                    raise fail(
                        f"existing Gold snapshot for {pair.incident_id} at "
                        f"{format_utc(pair.cutoff_utc)} has no verified rows"
                    )
                gold_entries.append(GoldLedgerEntry(
                    incident_id=pair.incident_id,
                    cutoff_utc=pair.cutoff_utc,
                    kind=pair.kind,
                    action="ALREADY_COMPLETE",
                    timeline_count=existing.timeline_count,
                    snapshot_sha256=existing.snapshot_sha256,
                    evidence_counts=dict(existing.evidence_counts),
                    missing_telemetry=existing.missing_telemetry,
                ))
                continue
            outcome = runner.publish_gold(pair.incident_id, pair.cutoff_utc)
            published = probe.gold_snapshot(pair.incident_id, pair.cutoff_utc)
            if published is None:
                raise fail(
                    f"Gold publish for {pair.incident_id} at "
                    f"{format_utc(pair.cutoff_utc)} left no readable snapshot"
                )
            if published.timeline_count != outcome.timeline_count:
                raise fail(
                    f"Gold read-back count mismatch for {pair.incident_id} at "
                    f"{format_utc(pair.cutoff_utc)}: published "
                    f"{outcome.timeline_count}, read {published.timeline_count}"
                )
            gold_entries.append(GoldLedgerEntry(
                incident_id=pair.incident_id,
                cutoff_utc=pair.cutoff_utc,
                kind=pair.kind,
                action="EXECUTED",
                timeline_count=published.timeline_count,
                snapshot_sha256=published.snapshot_sha256,
                evidence_counts=dict(published.evidence_counts),
                missing_telemetry=published.missing_telemetry,
            ))
        if len(gold_entries) != EXPECTED_GOLD_PAIR_COUNT:
            raise fail(
                f"Gold ledger holds {len(gold_entries)} pairs, "
                f"expected {EXPECTED_GOLD_PAIR_COUNT}"
            )
        stages.append(StageLedgerEntry(
            "gold", None,
            "EXECUTED" if any(e.action == "EXECUTED" for e in gold_entries) else "ALREADY_COMPLETE",
            {"pair_count": len(gold_entries)},
        ))
    except FleetPipelineError as error:
        if error.ledger is None:
            raise FleetPipelineError(str(error), ledger=ledger()) from error
        raise
    except Exception as error:
        raise FleetPipelineError(f"{type(error).__name__}: {error}", ledger=ledger()) from error
    return FleetRunResult(ledger=ledger())
