from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from hashlib import sha256

import pytest

from synthetic_incidents.bronze import (
    BRONZE_TABLE_SPECS,
    BronzeConflictError,
    BronzeGuardError,
    BronzeIngestor,
    BronzeInspection,
    BronzePlan,
    BronzeTarget,
    ColumnMetadata,
    TableMetadata,
)
from synthetic_incidents.bronze_records import timestamp_value, validate_persisted_batches
from synthetic_incidents.config import (
    CONTRACT_VERSION,
    GENERATOR_VERSION,
    GeneratorConfig,
)
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.models import SyntheticDataset


class MemoryBronzeStore:
    """Small contract-focused store used to exercise Bronze orchestration locally."""

    def __init__(self, *, foreign_table: bool = False) -> None:
        self.current_user = "pipeline-user"
        self.tables: dict[str, TableMetadata] = {}
        self.batches: dict[tuple[str, str], dict[str, object]] = {}
        self.records: dict[tuple[str, str, str, int], tuple[str, str, int]] = {}
        self.operations: list[str] = []
        self.foreign_table = foreign_table
        self._ingest_clock = 0

    def inspect(self, target: BronzeTarget) -> BronzeInspection:
        self.operations.append("inspect")
        tables = dict(self.tables)
        if self.foreign_table and not tables:
            spec = next(spec for spec in BRONZE_TABLE_SPECS if spec.name == "source_record")
            tables[spec.name] = TableMetadata(
                name=spec.name,
                table_type="MANAGED",
                data_source_format="DELTA",
                owner=self.current_user,
                comment="not owned by this pipeline",
                columns=tuple(
                    ColumnMetadata(column.name, column.data_type, column.nullable)
                    for column in spec.columns
                ),
            )
        return BronzeInspection(self.current_user, True, tuple(tables.values()))

    def preflight(self, plan: BronzePlan, inspection: BronzeInspection) -> None:
        self.operations.append("preflight")
        expected_sources = Counter(record.source_name for record in plan.dataset.records)
        expected = {
            (record.source_name, record.source_record_id, record.source_version): record
            for record in plan.dataset.records
        }
        for key, (payload, digest, _) in self.records.items():
            _, source_name, source_record_id, source_version = key
            incoming = expected.get((source_name, source_record_id, source_version))
            if incoming is not None and digest != incoming.payload_sha256:
                raise BronzeConflictError("source version hash conflict")
            if key[0] == plan.dataset.batch_id:
                if incoming is None or payload != incoming.payload_json or digest != incoming.payload_sha256:
                    raise BronzeConflictError("batch content conflict")
        for (batch_id, source_name), row in self.batches.items():
            if batch_id != plan.dataset.batch_id:
                continue
            if source_name not in expected_sources:
                raise BronzeConflictError("unexpected batch source")
            if row["payload"] != plan.dataset.config.config_sha256:
                raise BronzeConflictError("batch configuration conflict")
            if row["received_count"] != expected_sources[source_name]:
                raise BronzeConflictError("batch count conflict")
            if row["status"] == "FAILED":
                raise BronzeConflictError("failed batch")

    def create_missing(self, plan: BronzePlan, inspection: BronzeInspection) -> None:
        self.operations.append("create")
        existing = {table.name for table in inspection.tables}
        for spec in BRONZE_TABLE_SPECS:
            if spec.name not in existing:
                self.tables[spec.name] = TableMetadata(
                    name=spec.name,
                    table_type="MANAGED",
                    data_source_format="DELTA",
                    owner=self.current_user,
                    comment=spec.owner_comment,
                    columns=tuple(
                        ColumnMetadata(
                            column.name,
                            "LONG" if column.data_type == "BIGINT" else column.data_type,
                            column.nullable,
                        )
                        for column in spec.columns
                    ),
                )

    def merge_batch_manifest(self, plan: BronzePlan) -> None:
        self.operations.append("merge_manifest")
        counts: dict[str, int] = {}
        for record in plan.dataset.records:
            counts[record.source_name] = counts.get(record.source_name, 0) + 1
        for source_name, count in counts.items():
            key = (plan.dataset.batch_id, source_name)
            self.batches.setdefault(
                key,
                {
                    "received_count": count,
                    "status": "STARTED",
                    "payload": plan.dataset.config.config_sha256,
                },
            )

    def merge_source_records(self, plan: BronzePlan) -> None:
        self.operations.append("merge_records")
        for record in plan.dataset.records:
            key = (
                plan.dataset.batch_id,
                record.source_name,
                record.source_record_id,
                record.source_version,
            )
            if key not in self.records:
                self._ingest_clock += 1
                self.records[key] = (
                    record.payload_json,
                    record.payload_sha256,
                    self._ingest_clock,
                )

    def verify(self, plan: BronzePlan, *, require_complete: bool) -> None:
        self.operations.append("verify_complete" if require_complete else "verify")
        expected = {
            (plan.dataset.batch_id, record.source_name, record.source_record_id, record.source_version): record
            for record in plan.dataset.records
        }
        actual = {key: value for key, value in self.records.items() if key[0] == plan.dataset.batch_id}
        assert set(actual) == set(expected)
        for key, record in expected.items():
            payload, digest, _ = actual[key]
            assert payload == record.payload_json
            assert digest == record.payload_sha256
            assert sha256(payload.encode("utf-8")).hexdigest() == digest
        for source_name, row in (
            (source, data)
            for (batch, source), data in self.batches.items()
            if batch == plan.dataset.batch_id
        ):
            assert row["received_count"] == sum(
                record.source_name == source_name for record in plan.dataset.records
            )
            if require_complete:
                assert row["status"] != "STARTED"

    def mark_batches_complete(self, plan: BronzePlan) -> None:
        self.operations.append("complete")
        for (batch_id, _), row in self.batches.items():
            if batch_id == plan.dataset.batch_id and row["status"] == "STARTED":
                row["status"] = "BRONZE_COMPLETE"


def _dataset(seed: int = 42) -> SyntheticDataset:
    return generate_dataset(GeneratorConfig(seed=seed))


def test_bronze_ingestion_preserves_payload_hash_and_replay_is_a_noop() -> None:
    dataset = _dataset()
    store = MemoryBronzeStore()
    ingestor = BronzeIngestor(store)

    first = ingestor.ingest(dataset)
    original_records = dict(store.records)
    second = ingestor.ingest(dataset)

    assert first.batch_id == second.batch_id == dataset.batch_id
    assert first.record_count == second.record_count == len(dataset.records)
    assert len(store.records) == len(dataset.records)
    assert store.records == original_records
    for record in dataset.records:
        stored = store.records[
            (dataset.batch_id, record.source_name, record.source_record_id, record.source_version)
        ]
        assert stored[0] == record.payload_json
        assert stored[1] == record.payload_sha256
        assert sha256(stored[0].encode("utf-8")).hexdigest() == stored[1]
    assert all(row["status"] == "BRONZE_COMPLETE" for row in store.batches.values())


def test_distinct_batch_adds_observations_without_changing_original_rows() -> None:
    first_dataset = _dataset(seed=42)
    next_dataset = _dataset(seed=43)
    assert first_dataset.batch_id != next_dataset.batch_id
    store = MemoryBronzeStore()
    ingestor = BronzeIngestor(store)

    ingestor.ingest(first_dataset)
    original_records = dict(store.records)
    ingestor.ingest(next_dataset)

    assert len(store.records) == len(first_dataset.records) + len(next_dataset.records)
    assert all(store.records[key] == value for key, value in original_records.items())
    assert all(
        key[0] == next_dataset.batch_id
        for key in store.records
        if key not in original_records
    )

def test_manifest_validation_counts_one_row_per_source_and_rejects_missing_rows() -> None:
    dataset = _dataset()
    expected_sources = Counter(record.source_name for record in dataset.records)
    rows = [
        {
            "batch_id": dataset.batch_id,
            "source_name": source_name,
            "contract_version": CONTRACT_VERSION,
            "generator_version": GENERATOR_VERSION,
            "seed": dataset.config.seed,
            "scenario_clock_utc": dataset.config.scenario_clock_utc,
            "config_sha256": dataset.config.config_sha256,
            "received_count": count,
            "status": "STARTED",
        }
        for source_name, count in expected_sources.items()
    ]

    verified_sources = validate_persisted_batches(dataset, rows, allow_missing=False)
    assert verified_sources == frozenset(expected_sources)

    with pytest.raises(BronzeConflictError, match="missing one or more expected source rows"):
        validate_persisted_batches(dataset, rows[:-1], allow_missing=False)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(
            datetime(2030, 4, 15, 16, 20, tzinfo=timezone(timedelta(hours=2))),
            datetime(2030, 4, 15, 14, 20, tzinfo=UTC),
            id="offset-aware-datetime",
        ),
        pytest.param(
            "2030-04-15T16:20:00+02:00",
            datetime(2030, 4, 15, 14, 20, tzinfo=UTC),
            id="offset-aware-string",
        ),
    ],
)
def test_timestamp_value_converts_offset_aware_values_to_utc(
    value: object, expected: datetime
) -> None:
    assert timestamp_value(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(datetime(2030, 4, 15, 14, 20), id="naive-datetime"),
        pytest.param("2030-04-15T14:20:00", id="naive-string"),
        pytest.param("not-a-timestamp", id="malformed-string"),
    ],
)
def test_timestamp_value_rejects_unaware_or_malformed_values(value: object) -> None:
    assert timestamp_value(value) is None


def test_wrong_target_is_rejected_before_workspace_inspection() -> None:
    store = MemoryBronzeStore()
    target = BronzeTarget(schema="gold_layer")

    with pytest.raises(BronzeGuardError, match="restricted"):
        BronzeIngestor(store, target).ingest(_dataset())

    assert store.operations == []


def test_foreign_table_is_rejected_before_any_create_or_data_write() -> None:
    store = MemoryBronzeStore(foreign_table=True)

    with pytest.raises(BronzeGuardError, match="ownership marker"):
        BronzeIngestor(store).ingest(_dataset())

    assert store.operations == ["inspect"]
    assert store.batches == {}
    assert store.records == {}


def test_changed_payload_for_existing_source_version_is_rejected_before_writes() -> None:
    first_dataset = _dataset()
    store = MemoryBronzeStore()
    ingestor = BronzeIngestor(store)
    ingestor.ingest(first_dataset)
    operations_before = list(store.operations)

    first_record = first_dataset.records[0]
    changed_payload = first_record.payload_json + " "
    changed_record = replace(
        first_record,
        payload_json=changed_payload,
        payload_sha256=sha256(changed_payload.encode("utf-8")).hexdigest(),
    )
    next_records = (changed_record, *first_dataset.records[1:])
    next_dataset = replace(
        first_dataset,
        batch_id=first_dataset.batch_id + "-new",
        records=next_records,
    )

    with pytest.raises(BronzeConflictError, match="source version hash conflict"):
        ingestor.ingest(next_dataset)

    assert store.operations[len(operations_before):] == ["inspect", "preflight"]
