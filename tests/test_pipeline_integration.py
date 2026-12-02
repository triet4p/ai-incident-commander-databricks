from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256

import pytest

from synthetic_incidents.bronze import (
    BRONZE_TABLE_SPECS,
    BronzeIngestor,
    BronzeInspection,
    BronzePlan,
    BronzeTarget,
    ColumnMetadata,
    TableMetadata,
)
from synthetic_incidents.config import GeneratorConfig
from synthetic_incidents.corpus import CorpusPublisher
from synthetic_incidents.corpus_contracts import (
    CORPUS_VOLUME_COMMENT,
    GOLD_MANIFEST_SPEC,
    CorpusInspection,
    CorpusPlan,
    CorpusVolumeMetadata,
)
from synthetic_incidents.generator import logical_sha256_for, generate_dataset
from synthetic_incidents.gold import GoldPublisher
from synthetic_incidents.gold_contracts import (
    GOLD_TIMELINE_SPEC,
    GoldInspection,
    GoldPlan,
    GoldRow,
    GoldTarget,
)
from synthetic_incidents.models import SourceRecord, SyntheticDataset
from synthetic_incidents.serialization import canonical_json
from synthetic_incidents.silver import SilverNormalizer
from synthetic_incidents.silver_contracts import (
    SILVER_ALL_TABLE_SPECS,
    BronzeSourceRow,
    DependencyReference,
    QuarantineRow,
    ServiceReference,
    SilverInspection,
    SilverPlan,
    SilverReferenceIndex,
    SilverRow,
    SourceReference,
    SpanReference,
)

CURRENT_USER = "integration-test-user"
SCENARIO_CLOCK = datetime(2030, 4, 15, 14, 20, tzinfo=UTC)
INGESTED_AT = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
CUTOFF = SCENARIO_CLOCK
LATE_CUTOFF = datetime(2030, 4, 15, 14, 40, tzinfo=UTC)


def _table_metadata(spec: object) -> TableMetadata:
    return TableMetadata(
        name=spec.name,
        table_type="MANAGED",
        data_source_format="DELTA",
        owner=CURRENT_USER,
        comment=spec.owner_comment,
        columns=tuple(
            ColumnMetadata(column.name, column.data_type, column.nullable)
            for column in spec.columns
        ),
    )


def _incremental_fixture(dataset: SyntheticDataset, incident_id: str) -> SyntheticDataset:
    """Select a deterministic late trace batch and link it to the existing incident."""
    traces = tuple(record for record in dataset.records if record.source_name == "trace_span")
    trace_ids = {record.source_record_id for record in traces}
    links = tuple(
        record
        for record in dataset.records
        if record.source_name == "incident_evidence_link"
        and record.payload["evidence_source_name"] == "trace_span"
        and record.payload["evidence_source_record_id"] in trace_ids
    )
    late_records: list[SourceRecord] = []
    for record in (*traces, *links):
        payload = record.payload
        if record.source_name == "incident_evidence_link":
            payload["incident_id"] = incident_id
        payload_json = canonical_json(payload)
        late_records.append(
            replace(
                record,
                payload_json=payload_json,
                payload_sha256=sha256(payload_json.encode("utf-8")).hexdigest(),
            )
        )
    records = tuple(late_records)
    return replace(
        dataset,
        records=records,
        logical_sha256=logical_sha256_for(dataset.config, dataset.batch_id, records),
    )


class PipelineMemoryStore:
    """One persistent in-memory adapter shared by the real stage orchestrators."""

    def __init__(self) -> None:
        self.bronze_tables: dict[str, TableMetadata] = {}
        self.batches: dict[tuple[str, str], dict[str, object]] = {}
        self.bronze_rows: dict[
            tuple[str, str, str, int], tuple[str, str, datetime]
        ] = {}
        self.silver_tables: dict[str, TableMetadata] = {}
        self.silver_rows: dict[tuple[str, tuple[object, ...]], SilverRow] = {}
        self.quarantine: dict[tuple[str, str, int, str], QuarantineRow] = {}
        self.silver_status: dict[tuple[str, str], tuple[str, int]] = {}
        self.gold_tables: dict[str, TableMetadata] = {}
        self.gold_rows: dict[tuple[object, ...], GoldRow] = {}
        self.volume: CorpusVolumeMetadata | None = None
        self.manifest_table: TableMetadata | None = None
        self.files: dict[str, bytes] = {}
        self.manifest: dict[tuple[object, ...], dict[str, object]] = {}
        self.fail_after_volume_write = False

    def inspect(self, target: object | None = None) -> object:
        if target is None:
            return CorpusInspection(CURRENT_USER, self.volume, self.manifest_table)
        if isinstance(target, BronzeTarget):
            return BronzeInspection(CURRENT_USER, True, tuple(self.bronze_tables.values()))
        if isinstance(target, GoldTarget):
            return GoldInspection(CURRENT_USER, True, tuple(self.gold_tables.values()))
        return SilverInspection(CURRENT_USER, True, tuple(self.silver_tables.values()))

    def preflight(self, plan: object, inspection: object) -> None:
        if isinstance(plan, BronzePlan):
            counts = Counter(record.source_name for record in plan.dataset.records)
            for record in plan.dataset.records:
                for (batch_id, source_name, record_id, version), (_, digest, _) in self.bronze_rows.items():
                    if (source_name, record_id, version) == (
                        record.source_name,
                        record.source_record_id,
                        record.source_version,
                    ) and digest != record.payload_sha256:
                        raise ValueError("source key/version payload hash conflict")
            for source_name, count in counts.items():
                existing = self.batches.get((plan.dataset.batch_id, source_name))
                if existing is not None and (
                    existing["received_count"] != count
                    or existing["config_sha256"] != plan.dataset.config.config_sha256
                ):
                    raise ValueError("batch manifest conflict")
            return
        if isinstance(plan, SilverPlan):
            for row in plan.normalized_rows:
                spec = next(spec for spec in SILVER_ALL_TABLE_SPECS if spec.name == row.table_name)
                key = tuple(row.values[name] for name in spec.business_key + ("source_version",))
                old = self.silver_rows.get((row.table_name, key))
                if old is not None and old.values["business_sha256"] != row.values["business_sha256"]:
                    raise ValueError("Silver business hash conflict")
            return
        if isinstance(plan, GoldPlan):
            expected = {row.key: dict(row.values) for row in plan.rows}
            for key, old in self.gold_rows.items():
                if key[:2] == (plan.context.incident_id, plan.context.diagnostic_cutoff_utc):
                    if dict(old.values) != expected.get(key):
                        raise ValueError("Gold snapshot is immutable")
            for source_batch_id in plan.source_batch_ids:
                statuses = [
                    status
                    for (batch_id, _), (status, _) in self.silver_status.items()
                    if batch_id == source_batch_id
                ]
                if statuses and any(status != "SILVER_COMPLETE" for status in statuses):
                    raise ValueError("Gold source batch is not Silver complete")

    def create_missing(self, plan_or_inspection: object, inspection: object | None = None) -> None:
        if isinstance(plan_or_inspection, BronzePlan):
            self.bronze_tables.update(
                (spec.name, _table_metadata(spec))
                for spec in BRONZE_TABLE_SPECS
                if spec.name not in self.bronze_tables
            )
        elif isinstance(plan_or_inspection, SilverInspection):
            self.silver_tables.update(
                (spec.name, _table_metadata(spec))
                for spec in SILVER_ALL_TABLE_SPECS
                if spec.name not in self.silver_tables
            )
        else:
            self.gold_tables.setdefault(GOLD_TIMELINE_SPEC.name, _table_metadata(GOLD_TIMELINE_SPEC))

    def merge_batch_manifest(self, plan: BronzePlan) -> None:
        counts = Counter(record.source_name for record in plan.dataset.records)
        for source_name, count in counts.items():
            self.batches.setdefault(
                (plan.dataset.batch_id, source_name),
                {
                    "config_sha256": plan.dataset.config.config_sha256,
                    "received_count": count,
                    "status": "STARTED",
                    "seed": plan.dataset.config.seed,
                },
            )

    def merge_source_records(self, plan: BronzePlan) -> None:
        for record in plan.dataset.records:
            key = (
                plan.dataset.batch_id,
                record.source_name,
                record.source_record_id,
                record.source_version,
            )
            self.bronze_rows.setdefault(key, (record.payload_json, record.payload_sha256, INGESTED_AT))

    def verify(self, plan: object, *, require_complete: bool = False) -> None:
        if isinstance(plan, BronzePlan):
            for record in plan.dataset.records:
                key = (
                    plan.dataset.batch_id,
                    record.source_name,
                    record.source_record_id,
                    record.source_version,
                )
                payload, digest, _ = self.bronze_rows[key]
                assert payload == record.payload_json
                assert digest == record.payload_sha256
                assert sha256(payload.encode("utf-8")).hexdigest() == digest
                status = self.batches[(plan.dataset.batch_id, record.source_name)]["status"]
                if require_complete:
                    assert status == "BRONZE_COMPLETE"
            return
        if isinstance(plan, SilverPlan):
            for row in plan.normalized_rows:
                spec = next(spec for spec in SILVER_ALL_TABLE_SPECS if spec.name == row.table_name)
                key = tuple(row.values[name] for name in spec.business_key + ("source_version",))
                assert (row.table_name, key) in self.silver_rows
            return
        if isinstance(plan, GoldPlan):
            assert all(self.gold_rows.get(row.key) == row for row in plan.rows)

    def mark_batches_complete(self, plan: BronzePlan) -> None:
        for key in tuple(self.batches):
            if key[0] == plan.dataset.batch_id:
                self.batches[key]["status"] = "BRONZE_COMPLETE"

    def load_source_rows(self, batch_id: str) -> tuple[BronzeSourceRow, ...]:
        selected = [key for key in self.bronze_rows if key[0] == batch_id]
        selected_refs = {(key[1], key[2], key[3]) for key in selected}
        candidates = [
            key for key in self.bronze_rows if (key[1], key[2], key[3]) in selected_refs
        ]
        rows: list[BronzeSourceRow] = []
        for key in sorted(candidates):
            source_batch, source_name, source_id, version = key
            payload, digest, ingested_at = self.bronze_rows[key]
            batch = self.batches[(source_batch, source_name)]
            rows.append(
                BronzeSourceRow(
                    batch_id=source_batch,
                    source_name=source_name,
                    source_record_id=source_id,
                    source_version=version,
                    payload_json=payload,
                    payload_sha256=digest,
                    ingested_at_utc=ingested_at,
                    contract_version="1.0.0",
                    generator_version="1.0.0",
                    seed=int(batch["seed"]),
                    received_count=int(batch["received_count"]),
                    batch_status=str(batch["status"]),
                )
            )
        return tuple(rows)

    def load_references(self, inspection: SilverInspection) -> SilverReferenceIndex:
        services: list[ServiceReference] = []
        dependencies: list[DependencyReference] = []
        incidents: set[str] = set()
        spans: set[SpanReference] = set()
        evidence: set[SourceReference] = set()
        for row in self.silver_rows.values():
            values = row.values
            source = SourceReference(
                str(values["source_name"]),
                str(values["source_record_id"]),
                int(values["source_version"]),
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
                spans.add(SpanReference(str(values["trace_id"]), str(values["span_id"])))
        return SilverReferenceIndex(
            tuple(services), tuple(dependencies), frozenset(incidents), frozenset(spans), frozenset(evidence)
        )

    def merge_normalized(self, plan: SilverPlan) -> None:
        for row in plan.normalized_rows:
            spec = next(spec for spec in SILVER_ALL_TABLE_SPECS if spec.name == row.table_name)
            key = tuple(row.values[name] for name in spec.business_key + ("source_version",))
            self.silver_rows.setdefault((row.table_name, key), row)

    def merge_quarantine(self, plan: SilverPlan) -> None:
        for row in plan.quarantine_rows:
            key = (row.source_name, row.source_record_id, row.source_version, row.rule_code)
            self.quarantine.setdefault(key, row)

    def update_batch_status(self, plan: SilverPlan) -> None:
        for source_name in plan.received_by_source:
            count = plan.quarantined_by_source.get(source_name, 0)
            self.silver_status[(plan.batch_id, source_name)] = (
                "PARTIAL" if count else "SILVER_COMPLETE",
                count,
            )

    def load_context_rows(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime | None,
        window_end_utc: datetime | None,
    ) -> tuple[SilverRow, ...]:
        return tuple(self.silver_rows.values())

    def merge_timeline(self, plan: GoldPlan) -> None:
        for row in plan.rows:
            self.gold_rows.setdefault(row.key, row)

    def query_timeline(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime,
        window_end_utc: datetime,
        *,
        max_rows: int,
        target: GoldTarget,
    ) -> tuple[GoldRow, ...]:
        return tuple(
            row for row in self.gold_rows.values()
            if row.values["incident_id"] == incident_id
            and row.values["diagnostic_cutoff_utc"] == diagnostic_cutoff_utc
            and window_start_utc <= row.values["event_time_utc"] < window_end_utc
        )[:max_rows]

    def load_documents(self, batch_id: str) -> tuple[SilverRow, ...]:
        if any(
            source_batch == batch_id and status != "SILVER_COMPLETE"
            for (source_batch, _), (status, _) in self.silver_status.items()
        ):
            raise ValueError("corpus source batch is not Silver complete")
        return tuple(
            row for row in self.silver_rows.values()
            if row.table_name == "document_version" and row.values["source_batch_id"] == batch_id
        )

    def preflight_manifest(self, plan: CorpusPlan, inspection: CorpusInspection) -> None:
        expected = {row.key: dict(row.values) for row in plan.manifest_rows}
        for key, row in self.manifest.items():
            if key in expected and expected[key] != row:
                raise ValueError("corpus manifest key conflict")

    def ensure_volume(self, inspection: CorpusInspection) -> CorpusVolumeMetadata:
        if self.volume is None:
            self.volume = CorpusVolumeMetadata(
                "ai_incident_commander",
                "bronze_layer",
                "incident_corpus",
                "MANAGED",
                CURRENT_USER,
                CORPUS_VOLUME_COMMENT,
            )
        return self.volume

    def write_document(self, uri: str, content: bytes) -> None:
        existing = self.files.get(uri)
        if existing is not None:
            if existing != content:
                raise ValueError("immutable Volume path has different content")
            return
        self.files[uri] = content
        if self.fail_after_volume_write:
            self.fail_after_volume_write = False
            raise OSError("injected failure after one immutable Volume file was persisted")

    def read_document(self, uri: str) -> bytes:
        return self.files[uri]

    def create_manifest_if_missing(self, inspection: CorpusInspection) -> None:
        if self.manifest_table is None:
            self.manifest_table = _table_metadata(GOLD_MANIFEST_SPEC)

    def merge_manifest(self, plan: CorpusPlan) -> None:
        for row in plan.manifest_rows:
            self.manifest.setdefault(row.key, dict(row.values))

    def verify_manifest(self, plan: CorpusPlan) -> None:
        expected = {row.key: dict(row.values) for row in plan.manifest_rows}
        assert {key: value for key, value in self.manifest.items() if key in expected} == expected


@pytest.fixture
def integrated_store() -> PipelineMemoryStore:
    return PipelineMemoryStore()


def test_same_incident_late_batch_and_post_write_corpus_recovery(
    integrated_store: PipelineMemoryStore,
) -> None:
    initial_dataset = generate_dataset(
        GeneratorConfig(
            scenario="walkthrough-b",
            seed=720713,
            scenario_clock_utc=SCENARIO_CLOCK,
        )
    )
    incident = next(record.payload["incident_id"] for record in initial_dataset.records if record.source_name == "incident")
    late_dataset = _incremental_fixture(
        generate_dataset(
            GeneratorConfig(
                scenario="walkthrough-b",
                seed=720714,
                scenario_clock_utc=SCENARIO_CLOCK,
            )
        ),
        str(incident),
    )
    assert initial_dataset.batch_id != late_dataset.batch_id
    assert late_dataset.records
    assert {record.source_name for record in late_dataset.records} == {
        "trace_span",
        "incident_evidence_link",
    }
    assert all(record.source_available_at_utc > CUTOFF for record in late_dataset.records if record.source_name == "trace_span")

    bronze = BronzeIngestor(integrated_store)
    silver = SilverNormalizer(integrated_store)
    gold = GoldPublisher(integrated_store)
    corpus = CorpusPublisher(integrated_store)

    bronze.ingest(initial_dataset)
    assert silver.normalize(initial_dataset.batch_id).status == "SILVER_COMPLETE"
    early = gold.publish(str(incident), CUTOFF)
    assert early.timeline_count > 0
    early_snapshot = dict(integrated_store.gold_rows)
    first_bronze_rows = {
        key: value for key, value in integrated_store.bronze_rows.items()
        if key[0] == initial_dataset.batch_id
    }
    first_silver_rows = dict(integrated_store.silver_rows)

    integrated_store.fail_after_volume_write = True
    with pytest.raises(OSError, match="after one immutable Volume file"):
        corpus.publish(initial_dataset.batch_id, "integration-v1")
    assert len(integrated_store.files) == 1
    assert integrated_store.manifest == {}
    partial_files = dict(integrated_store.files)

    result = corpus.publish(initial_dataset.batch_id, "integration-v1")
    assert result.document_count == len(initial_dataset.documents) == 5
    assert len(integrated_store.files) == 5
    assert len(integrated_store.manifest) == 5
    assert all(
        sha256(integrated_store.files[str(row["uri"])]).hexdigest() == row["content_sha256"]
        for row in integrated_store.manifest.values()
    )
    assert all(integrated_store.files[path] == content for path, content in partial_files.items())

    saved_files = dict(integrated_store.files)
    saved_manifest = dict(integrated_store.manifest)
    bronze.ingest(initial_dataset)
    assert silver.normalize(initial_dataset.batch_id).status == "SILVER_COMPLETE"
    assert gold.publish(str(incident), CUTOFF).timeline_count == early.timeline_count
    corpus.publish(initial_dataset.batch_id, "integration-v1")
    assert {
        key: value for key, value in integrated_store.bronze_rows.items()
        if key[0] == initial_dataset.batch_id
    } == first_bronze_rows

    assert integrated_store.silver_rows == first_silver_rows
    assert integrated_store.gold_rows == early_snapshot
    assert integrated_store.files == saved_files
    assert integrated_store.manifest == saved_manifest

    # The next deterministic batch adds newly linked observations to the same incident.
    first_bronze_rows = dict(integrated_store.bronze_rows)
    first_silver_rows = dict(integrated_store.silver_rows)


    bronze.ingest(late_dataset)
    assert silver.normalize(late_dataset.batch_id).status == "SILVER_COMPLETE"
    assert integrated_store.bronze_rows.keys() >= first_bronze_rows.keys()
    assert all(integrated_store.bronze_rows[key] == value for key, value in first_bronze_rows.items())
    assert all(integrated_store.silver_rows[key] == value for key, value in first_silver_rows.items())

    # The new batch adds distinct trace/link source refs for the same incident.
    late_trace_refs = {
        ("trace_span", record.source_record_id, record.source_version)
        for record in late_dataset.records
        if record.source_name == "trace_span"
    }
    late_after = gold.publish(str(incident), CUTOFF)
    assert late_after.timeline_count == early.timeline_count
    assert integrated_store.gold_rows == early_snapshot

    later = gold.publish(str(incident), LATE_CUTOFF)
    later_trace_refs = {
        (str(row.values["source_name"]), str(row.values["source_record_id"]), int(row.values["source_version"]))
        for row in integrated_store.gold_rows.values()
        if row.values["incident_id"] == incident
        and row.values["diagnostic_cutoff_utc"] == LATE_CUTOFF
        and row.values["evidence_type"] == "TRACE_SPAN"
    }
    assert late_trace_refs <= later_trace_refs
    assert later.timeline_count > late_after.timeline_count
    assert all(
        row.values["source_available_at_utc"] <= row.values["diagnostic_cutoff_utc"]
        for row in integrated_store.gold_rows.values()
        if row.values["incident_id"] == incident
    )


    for row in integrated_store.gold_rows.values():
        if row.values["incident_id"] != incident or row.values["diagnostic_cutoff_utc"] != LATE_CUTOFF:
            continue
        source_name = str(row.values["source_name"])
        source_record_id = str(row.values["source_record_id"])
        source_version = int(row.values["source_version"])
        source_batch_id = str(row.values["source_batch_id"])
        bronze_key = (source_batch_id, source_name, source_record_id, source_version)
        bronze_payload, bronze_hash, _ = integrated_store.bronze_rows[bronze_key]
        assert sha256(bronze_payload.encode("utf-8")).hexdigest() == bronze_hash
        assert row.values["payload_sha256"] == bronze_hash
        silver_row = next(
            silver
            for silver in integrated_store.silver_rows.values()
            if silver.table_name == source_name
            and silver.values["source_record_id"] == source_record_id
            and silver.values["source_version"] == source_version
            and silver.values["source_batch_id"] == source_batch_id
        )
        assert row.values["business_sha256"] == silver_row.values["business_sha256"]
        assert row.values["payload_sha256"] == silver_row.values["payload_sha256"]

    late_snapshot = dict(integrated_store.gold_rows)
    corpus.publish(initial_dataset.batch_id, "integration-v1")
    assert len(integrated_store.manifest) == 5
    assert {row["source_name"] for row in integrated_store.manifest.values()} == {"document_version"}
    assert integrated_store.gold_rows == late_snapshot
