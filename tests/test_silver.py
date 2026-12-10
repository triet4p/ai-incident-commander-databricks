from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
import json

import pytest

from synthetic_incidents.bronze import ColumnMetadata, TableMetadata
from synthetic_incidents.config import (
    CONTRACT_VERSION,
    GENERATOR_VERSION,
    GeneratorConfig,
)
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.models import SourceRecord, SyntheticDataset
from synthetic_incidents.serialization import canonical_json
from synthetic_incidents.silver import SilverNormalizer, build_silver_plan
from synthetic_incidents.silver_contracts import (
    SILVER_ALL_TABLE_SPECS,
    BronzeSourceRow,
    DependencyReference,
    QuarantineRow,
    ServiceReference,
    SilverConflictError,
    SilverInspection,
    SilverPlan,
    SilverReferenceIndex,
    SilverRow,
    SilverTarget,
    SourceReference,
    SpanReference,
)

INGESTED_AT = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)


def _source_rows(
    dataset: SyntheticDataset,
    records: tuple[SourceRecord, ...] | None = None,
) -> tuple[BronzeSourceRow, ...]:
    chosen = dataset.records if records is None else records
    counts = Counter(record.source_name for record in chosen)
    return tuple(
        BronzeSourceRow(
            batch_id=dataset.batch_id,
            source_name=record.source_name,
            source_record_id=record.source_record_id,
            source_version=record.source_version,
            payload_json=record.payload_json,
            payload_sha256=record.payload_sha256,
            ingested_at_utc=INGESTED_AT,
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=dataset.config.seed,
            received_count=counts[record.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for record in chosen
    )


def _rewrite_row(
    row: BronzeSourceRow,
    changes: Mapping[str, object],
    *,
    batch_id: str | None = None,
) -> BronzeSourceRow:
    payload = json.loads(row.payload_json)
    payload.update(changes)
    payload_json = canonical_json(payload)
    return replace(
        row,
        batch_id=row.batch_id if batch_id is None else batch_id,
        payload_json=payload_json,
        payload_sha256=sha256(payload_json.encode("utf-8")).hexdigest(),
        received_count=1 if batch_id is not None else row.received_count,
    )


def _rows_for(plan: SilverPlan, source_name: str) -> list[SilverRow]:
    return [
        row
        for row in plan.normalized_rows
        if row.values["source_name"] == source_name
    ]


def test_silver_normalizes_contract_rows_with_lineage_and_canonical_hashes() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    plan = build_silver_plan(dataset.batch_id, _source_rows(dataset))

    assert plan.status == "SILVER_COMPLETE"
    assert plan.quarantined_count == 0
    assert len(plan.normalized_rows) == len(dataset.records)
    source_by_key = {
        (record.source_name, record.source_record_id, record.source_version): record
        for record in dataset.records
    }
    for row in plan.normalized_rows:
        values = row.values
        source = source_by_key[
            (str(values["source_name"]), str(values["source_record_id"]), int(values["source_version"]))
        ]
        assert values["source_batch_id"] == dataset.batch_id
        assert values["payload_sha256"] == source.payload_sha256
        assert values["contract_version"] == CONTRACT_VERSION
        assert values["generator_version"] == GENERATOR_VERSION
        assert values["seed"] == dataset.config.seed
        assert values["source_available_at_utc"].tzinfo == UTC
        assert values["ingested_at_utc"] == INGESTED_AT
        assert isinstance(values["business_sha256"], str)
        assert len(str(values["business_sha256"])) == 64


def test_identical_source_key_version_hash_across_batches_is_deduplicated() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    source_rows = list(_source_rows(dataset))
    source = source_rows[0]
    duplicate = replace(source, batch_id="batch-000-silver-copy", received_count=1)

    plan = build_silver_plan(dataset.batch_id, (*source_rows, duplicate))
    matches = [
        row
        for row in plan.normalized_rows
        if (row.values["source_name"], row.values["source_record_id"], row.values["source_version"])
        == (source.source_name, source.source_record_id, source.source_version)
    ]

    assert plan.status == "SILVER_COMPLETE"
    assert plan.quarantine_rows == ()
    assert len(plan.normalized_rows) == len(dataset.records)
    assert len(matches) == 1
    assert matches[0].values["source_batch_id"] == "batch-000-silver-copy"
    assert matches[0].values["payload_sha256"] == source.payload_sha256


def test_changed_payload_for_same_source_version_is_quarantined_as_conflict() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    source_rows = list(_source_rows(dataset))
    original = source_rows[0]
    conflict = _rewrite_row(
        original,
        {"service_name": "Conflicting display name"},
        batch_id="batch-conflicting-copy",
    )

    plan = build_silver_plan(dataset.batch_id, (*source_rows, conflict))
    source_key = (original.source_name, original.source_record_id, original.source_version)
    assert not any(
        (row.values["source_name"], row.values["source_record_id"], row.values["source_version"])
        == source_key
        for row in plan.normalized_rows
    )
    quarantine = [row for row in plan.quarantine_rows if row.rule_code == "SOURCE_VERSION_CONFLICT"]
    assert len(quarantine) == 1
    assert quarantine[0].source_name == original.source_name
    assert quarantine[0].source_record_id == original.source_record_id
    assert quarantine[0].payload_sha256 in {original.payload_sha256, conflict.payload_sha256}
    assert plan.status == "PARTIAL"
    assert plan.quarantined_by_source[original.source_name] == 1


def test_bad_offset_timestamp_is_quarantined_without_assuming_utc() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    rows = list(_source_rows(dataset))
    index = next(i for i, row in enumerate(rows) if row.source_name == "metric_sample")
    invalid = _rewrite_row(rows[index], {"event_time_utc": "2030-04-15T14:20:00"})
    rows[index] = invalid

    plan = build_silver_plan(dataset.batch_id, rows)
    bad = next(row for row in rows if row.source_name == "metric_sample" and row.payload_sha256 == invalid.payload_sha256)
    quarantines = [
        row
        for row in plan.quarantine_rows
        if row.source_record_id == bad.source_record_id and row.rule_code == "INVALID_TIMESTAMP"
    ]

    assert len(quarantines) == 1
    assert quarantines[0].source_available_at_utc == datetime.fromisoformat(
        json.loads(invalid.payload_json)["source_available_at_utc"].replace("Z", "+00:00")
    )
    assert not any(
        row.values["source_record_id"] == bad.source_record_id and row.table_name == "metric_sample"
        for row in plan.normalized_rows
    )
    assert plan.status == "PARTIAL"


def test_missing_service_reference_is_quarantined_and_valid_rows_continue() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    rows = list(_source_rows(dataset))
    index = next(i for i, row in enumerate(rows) if row.source_name == "incident")
    invalid = _rewrite_row(rows[index], {"affected_service_id": "missing-service"})
    rows[index] = invalid

    plan = build_silver_plan(dataset.batch_id, rows)
    incident_quarantine = [
        row
        for row in plan.quarantine_rows
        if row.source_name == "incident" and row.rule_code == "MISSING_FOREIGN_REFERENCE"
    ]

    assert len(incident_quarantine) == 1
    assert incident_quarantine[0].payload_sha256 == invalid.payload_sha256
    assert not _rows_for(plan, "incident")
    assert _rows_for(plan, "service")
    assert plan.status == "PARTIAL"


def test_late_trace_arrival_retains_event_and_availability_times() -> None:
    dataset = generate_dataset(GeneratorConfig(scenario="walkthrough-b", seed=42))
    source_records = [
        record
        for record in dataset.records
        if record.source_name == "trace_span"
        and record.payload["event_time_utc"] < record.payload["source_available_at_utc"]
    ]
    assert source_records
    plan = build_silver_plan(dataset.batch_id, _source_rows(dataset))
    late_source = source_records[0]
    row = next(
        row
        for row in _rows_for(plan, "trace_span")
        if row.values["source_record_id"] == late_source.source_record_id
    )

    assert row.values["event_time_utc"] < row.values["source_available_at_utc"]
    assert row.values["source_available_at_utc"] == late_source.source_available_at_utc
    assert plan.status == "SILVER_COMPLETE"


def test_absent_telemetry_is_not_a_schema_or_quarantine_error() -> None:
    dataset = generate_dataset(GeneratorConfig(scenario="walkthrough-b", seed=42))
    missing_metrics = {
        record.source_record_id
        for record in dataset.records
        if record.source_name == "metric_sample"
        and record.payload["service_id"] == "payment-provider-sim"
    }
    kept_records = tuple(
        record
        for record in dataset.records
        if not (
            record.source_name == "metric_sample"
            and record.source_record_id in missing_metrics
        )
        and not (
            record.source_name == "incident_evidence_link"
            and record.payload["evidence_source_name"] == "metric_sample"
            and record.payload["evidence_source_record_id"] in missing_metrics
        )
    )
    plan = build_silver_plan(dataset.batch_id, _source_rows(dataset, kept_records))

    assert not any(
        row.values["service_id"] == "payment-provider-sim" for row in _rows_for(plan, "metric_sample")
    )
    assert plan.status == "SILVER_COMPLETE"
    assert plan.quarantine_rows == ()


class MemorySilverStore:
    def __init__(self, source_rows: tuple[BronzeSourceRow, ...]) -> None:
        self.source_rows = source_rows
        self.created: set[str] = set()
        self.rows: dict[tuple[str, tuple[object, ...]], SilverRow] = {}
        self.quarantine: dict[tuple[str, str, int, str], QuarantineRow] = {}
        self.status: dict[str, tuple[str, int]] = {}
        self.operations: list[str] = []

    def inspect(self, target: SilverTarget) -> SilverInspection:
        self.operations.append("inspect")
        tables = tuple(
            TableMetadata(
                name=spec.name,
                table_type="MANAGED",
                data_source_format="DELTA",
                owner="pipeline-user",
                comment=spec.owner_comment,
                columns=tuple(
                    ColumnMetadata(column.name, column.data_type, column.nullable)
                    for column in spec.columns
                ),
            )
            for spec in SILVER_ALL_TABLE_SPECS
            if spec.name in self.created
        )
        return SilverInspection("pipeline-user", True, tables)

    def load_source_rows(self, batch_id: str) -> tuple[BronzeSourceRow, ...]:
        self.operations.append("load")
        return tuple(row for row in self.source_rows if row.batch_id == batch_id)

    def load_references(self, inspection: SilverInspection) -> SilverReferenceIndex:
        services: list[ServiceReference] = []
        dependencies: list[DependencyReference] = []
        incidents: set[str] = set()
        spans: set[SpanReference] = set()
        evidence: set[SourceReference] = set()
        for row in self.rows.values():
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
                        str(values["source_batch_id"]) if values.get("source_batch_id") else None,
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
                        str(values["source_batch_id"]) if values.get("source_batch_id") else None,
                    )
                )
            elif row.table_name == "incident":
                incidents.add(str(values["incident_id"]))
            elif row.table_name == "trace_span":
                spans.add(SpanReference(str(values["trace_id"]), str(values["span_id"])))
        return SilverReferenceIndex(
            tuple(services), tuple(dependencies), frozenset(incidents), frozenset(spans), frozenset(evidence)
        )

    def preflight(self, plan: SilverPlan, inspection: SilverInspection) -> None:
        self.operations.append("preflight")
        for row in plan.normalized_rows:
            spec = next(spec for spec in SILVER_ALL_TABLE_SPECS if spec.name == row.table_name)
            key = tuple(row.values[name] for name in spec.business_key + ("source_version",))
            old = self.rows.get((row.table_name, key))
            if old is not None and old.values["business_sha256"] != row.values["business_sha256"]:
                raise SilverConflictError("business hash conflict")

    def create_missing(self, inspection: SilverInspection) -> None:
        self.operations.append("create")
        self.created.update(spec.name for spec in SILVER_ALL_TABLE_SPECS)

    def merge_normalized(self, plan: SilverPlan) -> None:
        self.operations.append("merge_normalized")
        for row in plan.normalized_rows:
            spec = next(spec for spec in SILVER_ALL_TABLE_SPECS if spec.name == row.table_name)
            key = tuple(row.values[name] for name in spec.business_key + ("source_version",))
            self.rows.setdefault((row.table_name, key), row)

    def merge_quarantine(self, plan: SilverPlan) -> None:
        self.operations.append("merge_quarantine")
        for row in plan.quarantine_rows:
            key = (row.source_name, row.source_record_id, row.source_version, row.rule_code)
            self.quarantine.setdefault(key, row)

    def update_batch_status(self, plan: SilverPlan) -> None:
        self.operations.append("update_status")
        for source_name in plan.received_by_source:
            count = plan.quarantined_by_source.get(source_name, 0)
            self.status[source_name] = ("PARTIAL" if count else "SILVER_COMPLETE", count)

    def verify(self, plan: SilverPlan) -> None:
        self.operations.append("verify")
        assert len(self.rows) >= len(plan.normalized_rows)
        assert len(self.quarantine) >= len(plan.quarantine_rows)
        assert all(
            self.status[source_name]
            == (
                "PARTIAL" if plan.quarantined_by_source.get(source_name, 0) else "SILVER_COMPLETE",
                plan.quarantined_by_source.get(source_name, 0),
            )
            for source_name in plan.received_by_source
        )


def test_silver_retry_does_not_duplicate_rows_or_change_lineage() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    service_record = next(record for record in dataset.records if record.source_name == "service")
    source_rows = _source_rows(dataset, (service_record,))
    store = MemorySilverStore(source_rows)
    normalizer = SilverNormalizer(store)

    first = normalizer.normalize(dataset.batch_id)
    saved_rows = dict(store.rows)
    saved_quarantine = dict(store.quarantine)
    saved_status = dict(store.status)
    second = normalizer.normalize(dataset.batch_id)

    assert first.status == second.status == "SILVER_COMPLETE"
    assert first.normalized_count == second.normalized_count == 1
    assert first.quarantined_count == second.quarantined_count == 0
    assert store.rows == saved_rows
    assert store.quarantine == saved_quarantine
    assert store.status == saved_status


def test_second_batch_topology_is_not_quarantined_against_first_batch() -> None:
    walkthrough = generate_dataset(GeneratorConfig(scenario="walkthrough-a", seed=42))
    fleet = generate_dataset(GeneratorConfig(scenario="fleet-v2", seed=42))
    topology_sources = {"service", "service_dependency"}
    walkthrough_rows = _source_rows(
        walkthrough,
        tuple(r for r in walkthrough.records if r.source_name in topology_sources),
    )
    fleet_rows = _source_rows(
        fleet,
        tuple(r for r in fleet.records if r.source_name in topology_sources),
    )
    store = MemorySilverStore(walkthrough_rows + fleet_rows)
    normalizer = SilverNormalizer(store)

    normalizer.normalize(walkthrough.batch_id)
    result = normalizer.normalize(fleet.batch_id)

    assert result.status == "SILVER_COMPLETE"
    assert result.quarantined_count == 0
    assert result.normalized_count == len(fleet_rows)
