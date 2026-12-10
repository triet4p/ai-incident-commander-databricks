"""Fleet structured pipeline: order/resume, quarantine rule, Gold loop, replay, correction."""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from hashlib import sha256
from datetime import UTC, datetime, timedelta

import pytest

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.bronze import (
    BRONZE_TABLE_SPECS,
    BronzeConflictError,
    BronzeInspection,
    ColumnMetadata,
    TableMetadata,
    DEFAULT_BRONZE_TARGET,
)
from synthetic_incidents.bronze_notebook import ingest_bronze_notebook
from synthetic_incidents.corpus_contracts import CORPUS_VOLUME_URI
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION
from synthetic_incidents.fleet_ledger import GoldSnapshotState
from synthetic_incidents.fleet_pipeline import (
    EXPECTED_CORRECTION_COUNT,
    EXPECTED_GOLD_PAIR_COUNT,
    EXPECTED_PRIMARY_RECORD_COUNT,
    EXPECTED_QUARANTINED_COUNT,
    EXPECTED_RECEIVED_BY_SOURCE,
    EXPECTED_REPLAY_COUNT,
    CorpusPublishOutcome,
    BatchSourceState,
    FleetCorrectionKey,
    FleetCutoff,
    FleetPipelineError,
    FleetPipelineRequest,
    FleetRequestError,
    GoldPublishOutcome,
    QuarantineBreakdown,
    correction_batch_id,
    correction_dataset,
    designed_quarantine_expectation,
    fleet_correction_keys,
    fleet_cutoff_plan,
    run_fleet_pipeline,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotSelector,
    VerifiedDocument,
    VerifiedSnapshot,
)
from synthetic_incidents.fleet_replay import ReplayOutcome, ingest_replay_deliveries
from synthetic_incidents.fleet_scenario import (
    FLEET_INCIDENT_COUNT,
    FLEET_SECOND_CUTOFF_INDICES,
    fleet_incident_timing,
)
from synthetic_incidents.fleet_telemetry import fleet_correction_deliveries
from synthetic_incidents.generator import logical_sha256_for
from synthetic_incidents.gold import build_gold_plan, visible_source_version
from synthetic_incidents.gold_contracts import (
    DEFAULT_GOLD_TARGET,
    GoldGuardError,
    GoldInspection,
    MissingTelemetry,
)
from synthetic_incidents.databricks_gold import DatabricksGoldStore
from synthetic_incidents.models import SyntheticDataset, make_source_record
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import (
    BronzeSourceRow,
    DependencyReference,
    ServiceReference,
    SilverReferenceIndex,
    SourceReference,
)
from synthetic_incidents.staged_fixture import validate_batch_id

INGESTED_AT = datetime(2030, 4, 16, tzinfo=UTC)
PRIMARY_BATCH = "batch-" + "a" * 24


# ---------------------------------------------------------------------------
# Scripted probe/runner: proves orchestrator order, resume, and stop rules.
# ---------------------------------------------------------------------------


class ScriptedProbe:
    def __init__(self) -> None:
        self.batches: dict[str, dict[str, BatchSourceState]] = {}
        self.breakdowns: dict[str, tuple[QuarantineBreakdown, ...]] = {}
        self.corpus: VerifiedSnapshot | None = None
        self.snapshots: dict[tuple[str, datetime], GoldSnapshotState] = {}
        self.visible: dict[tuple[str, datetime, str], int] = {}

    def batch_state(self, batch_id: str) -> tuple[BatchSourceState, ...]:
        return tuple(
            self.batches.get(batch_id, {}).values()
        )

    def quarantine_breakdown(self, batch_id: str) -> tuple[QuarantineBreakdown, ...]:
        return self.breakdowns.get(batch_id, ())

    def gold_snapshot(self, incident_id: str, cutoff_utc: datetime) -> GoldSnapshotState | None:
        return self.snapshots.get((incident_id, cutoff_utc))

    def visible_version(
        self, incident_id: str, cutoff_utc: datetime, source_name: str, source_record_id: str
    ) -> int | None:
        return self.visible.get((incident_id, cutoff_utc, source_record_id))

    def corpus_snapshot(
        self, batch_id: str, manifest_version: str
    ) -> VerifiedSnapshot | None:
        if self.corpus is None:
            return None
        if (self.corpus.selector.batch_id, self.corpus.selector.manifest_version) != (
            batch_id,
            manifest_version,
        ):
            return None
        return self.corpus

    # Setup helpers (not part of the protocol).
    def set_bronze_primary(self) -> None:
        self.batches[PRIMARY_BATCH] = {
            name: BatchSourceState(name, "BRONZE_COMPLETE", count, 0)
            for name, count in EXPECTED_RECEIVED_BY_SOURCE.items()
        }

    def set_silver_primary_designed(self) -> None:
        self.batches[PRIMARY_BATCH] = {
            name: BatchSourceState(
                name,
                "PARTIAL" if name == "trace_span" else "SILVER_COMPLETE",
                count,
                EXPECTED_QUARANTINED_COUNT if name == "trace_span" else 0,
            )
            for name, count in EXPECTED_RECEIVED_BY_SOURCE.items()
        }
        self.breakdowns[PRIMARY_BATCH] = (
            QuarantineBreakdown("trace_span", "MISSING_FOREIGN_REFERENCE", 24),
        )

    def set_correction_bronze(self) -> None:
        self.batches[correction_batch_id(PRIMARY_BATCH)] = {
            "metric_sample": BatchSourceState(
                "metric_sample", "BRONZE_COMPLETE", EXPECTED_CORRECTION_COUNT, 0
            )
        }

    def set_correction_silver(self) -> None:
        self.batches[correction_batch_id(PRIMARY_BATCH)] = {
            "metric_sample": BatchSourceState(
                "metric_sample", "SILVER_COMPLETE", EXPECTED_CORRECTION_COUNT, 0
            )
        }
        self.breakdowns[correction_batch_id(PRIMARY_BATCH)] = ()


def _snapshot(incident_id: str, cutoff: datetime) -> GoldSnapshotState:
    return GoldSnapshotState(
        incident_id=incident_id,
        cutoff_utc=cutoff,
        timeline_count=5,
        evidence_counts={"METRIC": 5},
        snapshot_sha256=f"hash-{incident_id}-{cutoff.isoformat()}",
        missing_telemetry=(
            MissingTelemetry(
                service_id="checkout-api",
                diagnostic_cutoff_utc=cutoff,
                evidence_type="METRIC",
                window_start_utc=cutoff - timedelta(hours=1),
                window_end_utc=cutoff,
            ),
        ),
    )


class ScriptedRunner:
    def __init__(self, probe: ScriptedProbe) -> None:
        self.probe = probe
        self.calls: list[str] = []
        self.replay_error: Exception | None = None
        self.replay_outcome = ReplayOutcome(0, EXPECTED_REPLAY_COUNT, EXPECTED_REPLAY_COUNT)
        self.silver_variant = "designed"

    def run_bronze(self, batch_id: str) -> None:
        self.calls.append("bronze")
        self.probe.set_bronze_primary()

    def run_silver(self, batch_id: str) -> None:
        self.calls.append(f"silver:{batch_id}")
        if batch_id == PRIMARY_BATCH:
            self.probe.set_silver_primary_designed()
            if self.silver_variant == "wrong_count":
                state = self.probe.batches[PRIMARY_BATCH]["trace_span"]
                self.probe.batches[PRIMARY_BATCH]["trace_span"] = replace(
                    state, quarantined_count=25
                )
                self.probe.breakdowns[PRIMARY_BATCH] = (
                    QuarantineBreakdown("trace_span", "MISSING_FOREIGN_REFERENCE", 25),
                )
            elif self.silver_variant == "wrong_rule":
                self.probe.breakdowns[PRIMARY_BATCH] = (
                    QuarantineBreakdown("trace_span", "INVALID_UNIT", 24),
                )
        else:
            self.probe.set_correction_silver()

    def ingest_replay(self) -> ReplayOutcome:
        self.calls.append("replay")
        if self.replay_error is not None:
            raise self.replay_error
        return self.replay_outcome

    def ingest_correction_bronze(self) -> None:
        self.calls.append("correction_bronze")
        self.probe.set_correction_bronze()

    def publish_gold(self, incident_id: str, cutoff_utc: datetime) -> GoldPublishOutcome:
        self.calls.append(f"gold:{incident_id}")
        self.probe.snapshots[(incident_id, cutoff_utc)] = _snapshot(incident_id, cutoff_utc)
        return GoldPublishOutcome(5, {"METRIC": 5})



    def publish_corpus(self, batch_id: str, manifest_version: str) -> CorpusPublishOutcome:
        self.calls.append("publish_corpus")
        self.probe.corpus = _fake_corpus_snapshot(batch_id, manifest_version)
        return CorpusPublishOutcome(document_count=108)


def _fake_corpus_snapshot(batch_id: str, manifest_version: str) -> VerifiedSnapshot:
    """108 fabricated documents whose standard chunking totals exactly 888.

    Each section is exactly 600 bytes (one chunk); 96 documents carry 8
    sections and 12 carry 10, so the materialized total is 96*8 + 12*10.
    """
    documents: list[VerifiedDocument] = []
    for index in range(108):
        sections = 10 if index < 12 else 8
        parts: list[str] = []
        for section in range(sections):
            header = f"# H{section}\n"
            parts.append(header + "x" * (600 - len(header) - 1) + "\n")
        body = "".join(parts).encode("utf-8")
        digest = sha256(body).hexdigest()
        document_id = f"doc-{index:03d}"
        values: dict[str, object] = {
            "document_id": document_id,
            "document_version": 1,
            "manifest_version": manifest_version,
            "source_version": 1,
            "document_kind": "RUNBOOK",
            "service_id": "checkout-api",
            "topic": "checkout-availability",
            "source_name": "document_version",
            "source_record_id": f"record-{index:03d}",
            "source_batch_id": batch_id,
            "content_sha256": digest,
            "uri": f"{CORPUS_VOLUME_URI}/{document_id}-v1-s1-{digest}.md",
        }
        documents.append(
            VerifiedDocument(values, str(values["uri"]), body, digest)
        )
    return VerifiedSnapshot(
        selector=SnapshotSelector(batch_id, manifest_version),
        status="VERIFIED",
        snapshot_sha256=sha256(b"fake-fleet-corpus-snapshot").hexdigest(),
        documents=tuple(documents),
        unverified=(),
        merged_replays=0,
    )


def _request(manifest_version: str | None = "retrieval-corpus-v2") -> FleetPipelineRequest:
    cutoffs: list[FleetCutoff] = []
    keys: list[FleetCorrectionKey] = []
    for index in range(FLEET_INCIDENT_COUNT):
        timing = fleet_incident_timing(index)
        incident_id = f"incident-{index:02d}"
        cutoffs.append(FleetCutoff(incident_id, timing.primary_cutoff_utc, "PRIMARY", index))
        if timing.secondary_cutoff_utc is not None:
            cutoffs.append(
                FleetCutoff(incident_id, timing.secondary_cutoff_utc, "SECONDARY", index)
            )
        keys.append(
            FleetCorrectionKey(
                incident_id,
                f"metric-{index:02d}",
                timing.primary_cutoff_utc + timedelta(minutes=30),
            )
        )
    return FleetPipelineRequest(
        PRIMARY_BATCH, tuple(cutoffs), tuple(keys), manifest_version=manifest_version
    )


def _seed_visibility(probe: ScriptedProbe, request: FleetPipelineRequest) -> None:
    for key in request.correction_keys:
        probe.visible[(key.incident_id, request.primary_cutoff(key.incident_id), key.source_record_id)] = 1
        secondary = request.secondary_cutoff(key.incident_id)
        if secondary is not None:
            probe.visible[(key.incident_id, secondary, key.source_record_id)] = 2


def test_full_run_executes_stages_in_order_and_records_all_36_gold_pairs() -> None:
    probe = ScriptedProbe()
    runner = ScriptedRunner(probe)
    request = _request()
    _seed_visibility(probe, request)

    result = run_fleet_pipeline(request, probe, runner)

    assert result.status == "COMPLETE"
    payload = result.as_dict()
    assert payload["manifest_version"] == "retrieval-corpus-v2"
    assert payload["batch_id"] == PRIMARY_BATCH
    assert payload["correction_batch_id"] == correction_batch_id(PRIMARY_BATCH)
    assert payload["correction_batch_id"] != PRIMARY_BATCH
    assert payload["replay"] == {
        "inserted_count": 0,
        "reused_count": EXPECTED_REPLAY_COUNT,
        "delivery_count": EXPECTED_REPLAY_COUNT,
    }
    stage_order = [entry["stage"] for entry in payload["stages"]]
    assert stage_order[:9] == [
        "bronze",
        "replay",
        "silver",
        "publish_corpus",
        "materialize_chunks",
        "correction_bronze",
        "correction_silver",
        "correction_visibility",
        "gold",
    ]
    assert payload["corpus_document_count"] == 108
    assert len(payload["corpus"]) == 108
    assert payload["chunk_count"] == 888
    assert len(payload["chunks"]) == 108
    assert sum(e["chunk_count"] for e in payload["chunks"]) == 888
    silver = next(e for e in payload["stages"] if e["stage"] == "silver")
    assert silver["detail"]["status"] == "PARTIAL"
    assert silver["detail"]["normalized_count"] == 32_000
    assert silver["detail"]["quarantined_count"] == 24

    assert runner.calls[0] == "bronze"
    assert runner.calls[1] == "replay"
    assert runner.calls[2] == f"silver:{PRIMARY_BATCH}"
    assert runner.calls[3] == "publish_corpus"
    assert runner.calls[4] == "correction_bronze"
    assert runner.calls[5].startswith("silver:")
    gold_calls = [c for c in runner.calls if c.startswith("gold:")]
    assert len(gold_calls) == EXPECTED_GOLD_PAIR_COUNT

    gold = payload["gold"]
    assert len(gold) == EXPECTED_GOLD_PAIR_COUNT
    pairs = {(e["incident_id"], e["diagnostic_cutoff_utc"]) for e in gold}
    assert len(pairs) == EXPECTED_GOLD_PAIR_COUNT
    assert {e["kind"] for e in gold} == {"PRIMARY", "SECONDARY"}
    assert sum(1 for e in gold if e["kind"] == "SECONDARY") == 12
    for entry in gold:
        assert entry["timeline_count"] == 5
        assert entry["snapshot_sha256"]
        # Missing telemetry is an explicit gap, never silently dropped.
        assert entry["missing_telemetry"] and entry["missing_telemetry"][0]["evidence_type"] == "METRIC"
    visibility = payload["correction_visibility"]
    assert len(visibility) == 24
    assert all(e["primary_visible_version"] == 1 for e in visibility)
    assert [e["secondary_visible_version"] for e in visibility if e["secondary_visible_version"] is not None] == [2] * 12


def test_resume_skips_completed_stages_and_existing_gold_pairs() -> None:
    probe = ScriptedProbe()
    request = _request()
    probe.set_silver_primary_designed()
    probe.set_correction_silver()
    _seed_visibility(probe, request)
    probe.corpus = _fake_corpus_snapshot(PRIMARY_BATCH, "retrieval-corpus-v2")
    for pair in request.cutoffs[:5]:
        probe.snapshots[(pair.incident_id, pair.cutoff_utc)] = _snapshot(
            pair.incident_id, pair.cutoff_utc
        )
    runner = ScriptedRunner(probe)

    result = run_fleet_pipeline(request, probe, runner)

    assert "bronze" not in runner.calls
    assert not any(c.startswith("silver:") for c in runner.calls)
    assert "correction_bronze" not in runner.calls
    gold_calls = [c for c in runner.calls if c.startswith("gold:")]
    assert len(gold_calls) == EXPECTED_GOLD_PAIR_COUNT - 5
    payload = result.as_dict()
    actions = {e["stage"]: e["action"] for e in payload["stages"]}
    assert actions["bronze"] == "ALREADY_COMPLETE"
    assert actions["silver"] == "ALREADY_COMPLETE"
    assert actions["correction_bronze"] == "ALREADY_COMPLETE"
    assert actions["correction_silver"] == "ALREADY_COMPLETE"
    assert "publish_corpus" not in runner.calls
    assert actions["publish_corpus"] == "ALREADY_COMPLETE"
    assert actions["materialize_chunks"] == "VERIFIED_NOOP"
    assert payload["chunk_count"] == 888
    assert [e["action"] for e in payload["gold"][:5]] == ["ALREADY_COMPLETE"] * 5
    assert [e["action"] for e in payload["gold"][5:]] == ["EXECUTED"] * 31


@pytest.mark.parametrize("variant", ["wrong_count", "wrong_rule"])
def test_unexpected_silver_quarantine_stops_before_gold(variant: str) -> None:
    probe = ScriptedProbe()
    runner = ScriptedRunner(probe)
    runner.silver_variant = variant
    request = _request()
    _seed_visibility(probe, request)

    with pytest.raises(FleetPipelineError, match="designed PARTIAL") as caught:
        run_fleet_pipeline(request, probe, runner)

    assert not any(call.startswith("gold:") for call in runner.calls)
    stages = [entry.stage for entry in caught.value.ledger.stages]  # type: ignore[union-attr]
    assert stages == ["bronze", "replay"]


def test_replay_conflict_stops_before_silver() -> None:
    probe = ScriptedProbe()
    runner = ScriptedRunner(probe)
    runner.replay_error = BronzeConflictError("An existing source key/version has a different payload hash")
    request = _request()
    _seed_visibility(probe, request)

    with pytest.raises(FleetPipelineError, match="different payload hash"):
        run_fleet_pipeline(request, probe, runner)

    assert not any(call.startswith("silver:") for call in runner.calls)
    assert not any(call.startswith("gold:") for call in runner.calls)


def test_correction_visibility_mismatch_stops_before_gold() -> None:
    probe = ScriptedProbe()
    runner = ScriptedRunner(probe)
    request = _request()
    _seed_visibility(probe, request)
    first_secondary = next(c for c in request.cutoffs if c.kind == "SECONDARY")
    key = next(k for k in request.correction_keys if k.incident_id == first_secondary.incident_id)
    probe.visible[(key.incident_id, first_secondary.cutoff_utc, key.source_record_id)] = 1

    with pytest.raises(FleetPipelineError, match="correction visibility mismatch"):
        run_fleet_pipeline(request, probe, runner)

    assert not any(call.startswith("gold:") for call in runner.calls)


def test_request_rejects_incomplete_cutoff_plan_and_wrong_correction_availability() -> None:
    request = _request()
    with pytest.raises(FleetRequestError, match="unique pairs"):
        FleetPipelineRequest(PRIMARY_BATCH, request.cutoffs[:-1], request.correction_keys, manifest_version="retrieval-corpus-v2")
    bad_keys = (
        replace(request.correction_keys[0], source_available_at_utc=request.correction_keys[0].source_available_at_utc + timedelta(minutes=1)),
        *request.correction_keys[1:],
    )
    with pytest.raises(FleetRequestError, match="primary cutoff \\+ 30 minutes"):
        FleetPipelineRequest(PRIMARY_BATCH, request.cutoffs, bad_keys, manifest_version="retrieval-corpus-v2")
    with pytest.raises(FleetRequestError, match="retrieval-corpus-v2"):
        FleetPipelineRequest(
            PRIMARY_BATCH, request.cutoffs, request.correction_keys, manifest_version=None
        )
    with pytest.raises(FleetRequestError, match="retrieval-corpus-v2"):
        FleetPipelineRequest(
            PRIMARY_BATCH,
            request.cutoffs,
            request.correction_keys,
            manifest_version="retrieval-corpus-v1",
        )
    structured_only = FleetPipelineRequest(
        PRIMARY_BATCH,
        request.cutoffs,
        request.correction_keys,
        manifest_version=None,
        publish_corpus=False,
    )
    assert structured_only.publish_corpus is False


# ---------------------------------------------------------------------------
# Real builders: fleet dataset, Silver plans, Gold visibility, preflight.
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def fleet_dataset():
    return generate_dataset(GeneratorConfig(scenario="fleet-v2"))


def _bronze_rows(dataset, records, *, batch_id=None):
    counts = Counter(r.source_name for r in records)
    return tuple(
        BronzeSourceRow(
            batch_id=batch_id or dataset.batch_id,
            source_name=r.source_name,
            source_record_id=r.source_record_id,
            source_version=r.source_version,
            payload_json=r.payload_json,
            payload_sha256=r.payload_sha256,
            ingested_at_utc=INGESTED_AT,
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=dataset.config.seed,
            received_count=counts[r.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for r in records
    )


@pytest.fixture(scope="module")
def primary_plan(fleet_dataset):
    return build_silver_plan(
        fleet_dataset.batch_id, _bronze_rows(fleet_dataset, fleet_dataset.records)
    )


def _reference_index(rows) -> SilverReferenceIndex:
    services: list[ServiceReference] = []
    dependencies: list[DependencyReference] = []
    incidents: set[str] = set()
    spans = set()
    evidence: set[SourceReference] = set()
    for row in rows:
        values = row.values
        source = SourceReference(
            str(values["source_name"]), str(values["source_record_id"]), int(values["source_version"])
        )
        evidence.add(source)
        if row.table_name == "service":
            services.append(
                ServiceReference(
                    str(values["environment_id"]),
                    str(values["service_id"]),
                    values["valid_from_utc"],
                    values["valid_to_utc"],
                    source,
                )
            )
        elif row.table_name == "service_dependency":
            dependencies.append(
                DependencyReference(
                    str(values["environment_id"]),
                    str(values["caller_service_id"]),
                    str(values["dependency_service_id"]),
                    values["valid_from_utc"],
                    values["valid_to_utc"],
                    source,
                )
            )
        elif row.table_name == "incident":
            incidents.add(str(values["incident_id"]))
        elif row.table_name == "trace_span":
            spans.add((str(values["trace_id"]), str(values["span_id"])))
    return SilverReferenceIndex(
        tuple(services),
        tuple(dependencies),
        frozenset(incidents),
        frozenset(spans),
        frozenset(evidence),
    )


def test_cutoff_plan_and_correction_keys_match_fleet_ledger(fleet_dataset) -> None:
    pairs = fleet_cutoff_plan(fleet_dataset)
    assert len(pairs) == EXPECTED_GOLD_PAIR_COUNT
    assert len({(p.incident_id, p.cutoff_utc) for p in pairs}) == EXPECTED_GOLD_PAIR_COUNT
    secondary_indices = {p.index for p in pairs if p.kind == "SECONDARY"}
    assert secondary_indices == set(FLEET_SECOND_CUTOFF_INDICES)
    assert sum(1 for p in pairs if p.kind == "PRIMARY") == FLEET_INCIDENT_COUNT

    keys = fleet_correction_keys(fleet_dataset)
    assert len(keys) == EXPECTED_CORRECTION_COUNT
    by_incident = {p.incident_id: p.cutoff_utc for p in pairs if p.kind == "PRIMARY"}
    for key in keys:
        assert key.source_available_at_utc == by_incident[key.incident_id] + timedelta(minutes=30)

    derived = correction_batch_id(fleet_dataset.batch_id)
    assert derived != fleet_dataset.batch_id
    assert validate_batch_id(derived) == derived
    delivery = correction_dataset(fleet_dataset)
    assert delivery.batch_id == derived
    assert len(delivery.records) == EXPECTED_CORRECTION_COUNT
    assert {r.source_version for r in delivery.records} == {2}
    assert {r.source_name for r in delivery.records} == {"metric_sample"}
    assert [r.source_record_id for r in delivery.records] == [k.source_record_id for k in keys]


def test_primary_silver_plan_has_designed_partial_counts(fleet_dataset, primary_plan) -> None:
    assert primary_plan.status == "PARTIAL"
    assert len(fleet_dataset.records) == EXPECTED_PRIMARY_RECORD_COUNT == 32_024
    assert len(primary_plan.normalized_rows) == 32_000
    assert dict(sorted(primary_plan.received_by_source.items())) == dict(
        sorted(EXPECTED_RECEIVED_BY_SOURCE.items())
    )
    assert primary_plan.quarantined_by_source == {"trace_span": 24}
    assert {
        (q.source_name, q.rule_code, 1) for q in primary_plan.quarantine_rows
    } == {("trace_span", "MISSING_FOREIGN_REFERENCE", 1)}
    assert len(primary_plan.quarantine_rows) == EXPECTED_QUARANTINED_COUNT


def test_correction_standalone_silver_and_gold_context_visibility(fleet_dataset, primary_plan) -> None:
    corrections = fleet_correction_deliveries(fleet_dataset)
    corr_batch = correction_batch_id(fleet_dataset.batch_id)
    corr_plan = build_silver_plan(
        corr_batch,
        _bronze_rows(fleet_dataset, corrections, batch_id=corr_batch),
        _reference_index(primary_plan.normalized_rows),
    )
    assert corr_plan.status == "SILVER_COMPLETE"
    assert len(corr_plan.normalized_rows) == EXPECTED_CORRECTION_COUNT
    assert corr_plan.quarantined_count == 0
    # Lineage: corrected rows carry the separate correction batch, primary rows theirs.
    assert {str(r.values["source_batch_id"]) for r in corr_plan.normalized_rows} == {corr_batch}

    incidents = sorted(
        (r for r in fleet_dataset.records if r.source_name == "incident"),
        key=lambda r: str(r.payload["opened_at_utc"]),
    )
    composed = primary_plan.normalized_rows + corr_plan.normalized_rows
    for index in sorted(FLEET_SECOND_CUTOFF_INDICES)[:2]:
        timing = fleet_incident_timing(index)
        assert timing.secondary_cutoff_utc is not None
        correction_id = corrections[index].source_record_id
        # Without the delivery, only v1 is visible at either cutoff.
        assert visible_source_version(
            primary_plan.normalized_rows, "metric_sample", correction_id, timing.primary_cutoff_utc
        ) == 1
        assert visible_source_version(
            primary_plan.normalized_rows, "metric_sample", correction_id, timing.secondary_cutoff_utc
        ) == 1
        # Composed: C1 still sees v1 (correction not yet available), C2 sees v2.
        assert visible_source_version(
            composed, "metric_sample", correction_id, timing.primary_cutoff_utc
        ) == 1
        assert visible_source_version(
            composed, "metric_sample", correction_id, timing.secondary_cutoff_utc
        ) == 2


class _StatusExecutor:
    """Scripted SqlExecutor for Gold preflight: status rows + quarantine breakdown."""

    def __init__(self, statuses, breakdown) -> None:
        self._statuses = statuses
        self._breakdown = breakdown
        self.executed: list[str] = []

    def query(self, statement: str):
        if "quarantine_record" in statement:
            return [dict(row) for row in self._breakdown]
        if "ingest_batch" in statement:
            return [dict(row) for row in self._statuses]
        return []

    def execute(self, statement: str) -> None:
        self.executed.append(statement)


def test_gold_preflight_accepts_only_exact_designed_quarantine(fleet_dataset, primary_plan) -> None:
    pairs = fleet_cutoff_plan(fleet_dataset)
    first = pairs[0]
    plan = build_gold_plan(
        primary_plan.normalized_rows,
        first.incident_id,
        first.cutoff_utc,
        expected_quarantines=designed_quarantine_expectation(fleet_dataset.batch_id),
    )
    assert {str(r.values["source_name"]) for r in plan.source_rows} >= {"trace_span", "metric_sample"}
    statuses = [
        {
            "batch_id": fleet_dataset.batch_id,
            "source_name": name,
            "status": "PARTIAL" if name == "trace_span" else "SILVER_COMPLETE",
            "quarantined_count": 24 if name == "trace_span" else 0,
        }
        for name in sorted({str(r.values["source_name"]) for r in plan.source_rows})
    ]
    inspection = GoldInspection("pipeline-user", True, ())
    breakdown = [
        {"source_name": "trace_span", "rule_code": "MISSING_FOREIGN_REFERENCE", "quarantine_count": 24}
    ]

    store = DatabricksGoldStore(_StatusExecutor(statuses, breakdown))  # type: ignore[arg-type]
    store.preflight(plan, inspection)  # exact designed breakdown: accepted

    # No expectation: the strict v1 rule still rejects PARTIAL.
    strict = DatabricksGoldStore(_StatusExecutor(statuses, breakdown))  # type: ignore[arg-type]
    with pytest.raises(GoldGuardError, match="PARTIAL"):
        strict.preflight(replace(plan, expected_quarantines=()), inspection)

    # Wrong expected count: rejected even though the count is close.
    wrong = DatabricksGoldStore(_StatusExecutor(statuses, breakdown))  # type: ignore[arg-type]
    with pytest.raises(GoldGuardError, match="PARTIAL"):
        wrong.preflight(
            replace(
                plan,
                expected_quarantines=(
                    replace(designed_quarantine_expectation(fleet_dataset.batch_id)[0], count=23),
                ),
            ),
            inspection,
        )

    # Durable breakdown with a different rule: rejected.
    wrong_rule = DatabricksGoldStore(
        _StatusExecutor(
            statuses,
            [{"source_name": "trace_span", "rule_code": "INVALID_UNIT", "quarantine_count": 24}],
        )
    )  # type: ignore[arg-type]
    with pytest.raises(GoldGuardError, match="PARTIAL"):
        wrong_rule.preflight(plan, inspection)


# ---------------------------------------------------------------------------
# Replay ingest against an in-memory Bronze notebook store.
# ---------------------------------------------------------------------------


class MemoryBronzeNotebookStore:
    def __init__(self) -> None:
        self.tables: dict[str, TableMetadata] = {}
        self.batches: dict[tuple[str, str], dict[str, object]] = {}
        self.rows: dict[tuple[str, str, str, int], tuple[str, str]] = {}

    def inspect(self, target) -> BronzeInspection:
        return BronzeInspection("pipeline-user", True, tuple(self.tables.values()))

    def create_missing(self, target, inspection) -> None:
        for spec in BRONZE_TABLE_SPECS:
            self.tables.setdefault(
                spec.name,
                TableMetadata(
                    spec.name,
                    "MANAGED",
                    "DELTA",
                    "pipeline-user",
                    spec.owner_comment,
                    tuple(
                        ColumnMetadata(c.name, c.data_type, c.nullable) for c in spec.columns
                    ),
                ),
            )

    def read_batch_rows(self, batch_id: str):
        return [dict(v) for (b, _), v in sorted(self.batches.items()) if b == batch_id]

    def read_source_rows(self, batch_id: str):
        return [
            {
                "batch_id": b,
                "source_name": s,
                "source_record_id": r,
                "source_version": v,
                "payload_json": payload,
                "payload_sha256": digest,
            }
            for (b, s, r, v), (payload, digest) in sorted(self.rows.items())
            if b == batch_id
        ]

    def read_source_version_rows(self, dataset):
        wanted = {
            (r.source_name, r.source_record_id, r.source_version) for r in dataset.records
        }
        return [
            {
                "source_name": s,
                "source_record_id": r,
                "source_version": v,
                "payload_sha256": digest,
            }
            for (_, s, r, v), (_, digest) in sorted(self.rows.items())
            if (s, r, v) in wanted
        ]

    def merge_batch_manifest(self, dataset) -> None:
        counts = Counter(r.source_name for r in dataset.records)
        for source_name, count in counts.items():
            self.batches.setdefault(
                (dataset.batch_id, source_name),
                {
                    "batch_id": dataset.batch_id,
                    "source_name": source_name,
                    "status": "STARTED",
                    "contract_version": CONTRACT_VERSION,
                    "generator_version": GENERATOR_VERSION,
                    "seed": dataset.config.seed,
                    "scenario_clock_utc": dataset.config.scenario_clock_utc,
                    "config_sha256": dataset.config.config_sha256,
                    "received_count": count,
                    "quarantined_count": 0,
                },
            )

    def merge_source_records(self, dataset) -> None:
        for record in dataset.records:
            key = (
                dataset.batch_id,
                record.source_name,
                record.source_record_id,
                record.source_version,
            )
            self.rows.setdefault(key, (record.payload_json, record.payload_sha256))

    def mark_batch_complete(self, dataset) -> None:
        for (batch_id, _), row in self.batches.items():
            if batch_id == dataset.batch_id and row["status"] == "STARTED":
                row["status"] = "BRONZE_COMPLETE"


def _mini_dataset() -> SyntheticDataset:
    config = GeneratorConfig(scenario="fleet-v2")
    batch_id = "batch-" + "b" * 24
    records = (
        make_source_record("service", "svc-1", INGESTED_AT, {"service_id": "svc-1"}),
        make_source_record("metric_sample", "m-1", INGESTED_AT, {"measurement_value": 1}),
        make_source_record("log_event", "l-1", INGESTED_AT, {"message": "hello"}),
    )
    return SyntheticDataset(
        config=config,
        batch_id=batch_id,
        records=records,
        logical_sha256=logical_sha256_for(config, batch_id, records),
    )


def test_replay_ingest_is_noop_and_mutated_hash_conflicts() -> None:
    dataset = _mini_dataset()
    store = MemoryBronzeNotebookStore()
    result = ingest_bronze_notebook(dataset, store, DEFAULT_BRONZE_TARGET)  # type: ignore[arg-type]
    assert result.status == "BRONZE_COMPLETE"
    assert len(store.rows) == 3

    outcome = ingest_replay_deliveries(
        dataset.records[:2],
        batch_id=dataset.batch_id,
        config=dataset.config,
        store=store,  # type: ignore[arg-type]
        target=DEFAULT_BRONZE_TARGET,
    )
    assert outcome == ReplayOutcome(inserted_count=0, reused_count=2, delivery_count=2)
    assert len(store.rows) == 3  # no Silver-row source duplication at Bronze either

    mutated = make_source_record(
        "metric_sample", "m-1", INGESTED_AT, {"measurement_value": 999}
    )
    with pytest.raises(BronzeConflictError, match="different or invalid payload hash"):
        ingest_replay_deliveries(
            (mutated,),
            batch_id=dataset.batch_id,
            config=dataset.config,
            store=store,  # type: ignore[arg-type]
            target=DEFAULT_BRONZE_TARGET,
        )

    # A genuinely missing delivery inserts once, then replays as a no-op.
    extra = make_source_record("log_event", "l-2", INGESTED_AT, {"message": "late"})
    inserted = ingest_replay_deliveries(
        (extra,),
        batch_id=dataset.batch_id,
        config=dataset.config,
        store=store,  # type: ignore[arg-type]
        target=DEFAULT_BRONZE_TARGET,
    )
    assert inserted == ReplayOutcome(inserted_count=1, reused_count=0, delivery_count=1)
    again = ingest_replay_deliveries(
        (extra,),
        batch_id=dataset.batch_id,
        config=dataset.config,
        store=store,  # type: ignore[arg-type]
        target=DEFAULT_BRONZE_TARGET,
    )
    assert again == ReplayOutcome(inserted_count=0, reused_count=1, delivery_count=1)


def test_v1_gold_plan_defaults_to_no_quarantine_expectation(primary_plan, fleet_dataset) -> None:
    # The default keeps the strict SILVER_COMPLETE-only rule for v1 callers:
    # a plain build_gold_plan carries no expectation (proven rejected above
    # against a PARTIAL source), while an explicit exact one is required.
    pairs = fleet_cutoff_plan(fleet_dataset)
    plan = build_gold_plan(primary_plan.normalized_rows, pairs[0].incident_id, pairs[0].cutoff_utc)
    assert plan.expected_quarantines == ()
