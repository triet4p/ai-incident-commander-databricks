from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta, timezone
from hashlib import sha256

import pytest

from synthetic_incidents.bronze import (
    BRONZE_TABLE_SPECS,
    BronzeConflictError,
    BronzeGuardError,
    BronzeInspection,
    BronzeTarget,
    ColumnMetadata,
    TableMetadata,
)
from synthetic_incidents.databricks_bronze import DatabricksBronzeNotebookStore
from synthetic_incidents.bronze_notebook import ingest_bronze_notebook
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION, GeneratorConfig
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.models import SourceRecord, SyntheticDataset

CURRENT_USER = "notebook-user"
COMPLETED_AT = datetime(2030, 4, 15, 14, 25, tzinfo=UTC)
WRITE_OPERATIONS = {"create", "merge_batch", "merge_records", "mark"}


class FakeBronzeNotebookStore:
    """In-memory Bronze workspace that records every write decision."""

    def __init__(self, *, current_user: str = CURRENT_USER) -> None:
        self.current_user = current_user
        self.tables: dict[str, TableMetadata] = {}
        self.batches: dict[tuple[str, str], dict[str, object]] = {}
        self.records: dict[tuple[str, str, str, int], dict[str, object]] = {}
        self.operations: list[str] = []
        self.fail_next_record_merge = False
        self.omit_record_key: tuple[str, str, int] | None = None

    def inspect(self, target: BronzeTarget) -> BronzeInspection:
        self.operations.append("inspect")
        return BronzeInspection(self.current_user, True, tuple(self.tables.values()))

    def create_missing(self, target: BronzeTarget, inspection: BronzeInspection) -> None:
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
                        ColumnMetadata(column.name, column.data_type, column.nullable)
                        for column in spec.columns
                    ),
                )

    def read_batch_rows(self, batch_id: str) -> Sequence[Mapping[str, object]]:
        self.operations.append("read_batches")
        return tuple(
            dict(row) for (row_batch, _), row in self.batches.items() if row_batch == batch_id
        )

    def read_source_rows(self, batch_id: str) -> Sequence[Mapping[str, object]]:
        self.operations.append("read_records")
        rows = []
        for (row_batch, source_name, record_id, version), row in self.records.items():
            key = (source_name, record_id, version)
            if row_batch == batch_id and key != self.omit_record_key:
                rows.append(dict(row))
        return tuple(rows)

    def read_source_version_rows(
        self, dataset: SyntheticDataset
    ) -> Sequence[Mapping[str, object]]:
        self.operations.append("read_versions")
        incoming = {
            (record.source_name, record.source_record_id, record.source_version):
            record.payload_sha256
            for record in dataset.records
        }
        rows = []
        for key, row in self.records.items():
            _, source_name, record_id, version = key
            identity = (source_name, record_id, version)
            expected = incoming.get(identity)
            if expected is None:
                continue
            if (
                row["payload_sha256"] != expected
                or row["calculated_payload_sha256"] != expected
            ):
                rows.append(dict(row))
        return tuple(rows)

    def merge_batch_manifest(self, dataset: SyntheticDataset) -> None:
        self.operations.append("merge_batch")
        for source_name, count in Counter(
            record.source_name for record in dataset.records
        ).items():
            self.batches.setdefault(
                (dataset.batch_id, source_name),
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
                },
            )

    def merge_source_records(self, dataset: SyntheticDataset) -> None:
        self.operations.append("merge_records")
        if self.fail_next_record_merge:
            self.fail_next_record_merge = False
            raise RuntimeError("simulated partial Bronze write")
        for record in dataset.records:
            key = (
                dataset.batch_id,
                record.source_name,
                record.source_record_id,
                record.source_version,
            )
            if key not in self.records:
                self.records[key] = _record_row(record)

    def mark_batch_complete(self, dataset: SyntheticDataset) -> None:
        self.operations.append("mark")
        for (batch_id, _), row in self.batches.items():
            if batch_id == dataset.batch_id and row["status"] == "STARTED":
                row["status"] = "BRONZE_COMPLETE"
                row["completed_at_utc"] = COMPLETED_AT

    def seed_tables(self, *, comment: str | None = None) -> None:
        for spec in BRONZE_TABLE_SPECS:
            self.tables[spec.name] = TableMetadata(
                name=spec.name,
                table_type="MANAGED",
                data_source_format="DELTA",
                owner=self.current_user,
                comment=spec.owner_comment if comment is None else comment,
                columns=tuple(
                    ColumnMetadata(column.name, column.data_type, column.nullable)
                    for column in spec.columns
                ),
            )

    def seed_batch_rows(self, dataset: SyntheticDataset, *, status: str = "STARTED") -> None:
        for source_name, count in Counter(
            record.source_name for record in dataset.records
        ).items():
            row = {
                "batch_id": dataset.batch_id,
                "source_name": source_name,
                "contract_version": CONTRACT_VERSION,
                "generator_version": GENERATOR_VERSION,
                "seed": dataset.config.seed,
                "scenario_clock_utc": dataset.config.scenario_clock_utc,
                "config_sha256": dataset.config.config_sha256,
                "received_count": count,
                "status": status,
            }
            if status != "STARTED":
                row["completed_at_utc"] = COMPLETED_AT
            self.batches[(dataset.batch_id, source_name)] = row

    def seed_record(
        self,
        record: SourceRecord,
        *,
        batch_id: str,
        payload_json: str | None = None,
    ) -> None:
        row = _record_row(record)
        row["batch_id"] = batch_id
        if payload_json is not None:
            row["payload_json"] = payload_json
            row["payload_sha256"] = sha256(payload_json.encode("utf-8")).hexdigest()
            row["calculated_payload_sha256"] = row["payload_sha256"]
        self.records[
            (batch_id, record.source_name, record.source_record_id, record.source_version)
        ] = row


class _SparkRow:
    def __init__(self, values: Mapping[str, object]) -> None:
        self._values = values

    def asDict(self, recursive: bool = False) -> dict[str, object]:
        return dict(self._values)


class _SparkResult:
    def __init__(self, rows: Sequence[Mapping[str, object]]) -> None:
        self._rows = rows

    def collect(self) -> tuple[_SparkRow, ...]:
        return tuple(_SparkRow(row) for row in self._rows)


class _BatchRowsSpark:
    def __init__(
        self, store: FakeBronzeNotebookStore, scenario_clock: object
    ) -> None:
        self._store = store
        self._scenario_clock = scenario_clock
        self.batch_id = ""

    def sql(self, statement: str) -> _SparkResult:
        if "FROM ai_incident_commander.bronze_layer.ingest_batch " not in statement:
            raise AssertionError("unexpected Spark query")
        rows = [
            {**row, "scenario_clock_utc": self._scenario_clock}
            for (row_batch, _), row in self._store.batches.items()
            if row_batch == self.batch_id
        ]
        return _SparkResult(rows)


class _SparkBatchReadStore(FakeBronzeNotebookStore):
    def __init__(self, scenario_clock: object) -> None:
        super().__init__()
        self._spark_reader = _BatchRowsSpark(self, scenario_clock)
        self._adapter = DatabricksBronzeNotebookStore(self._spark_reader)

    def read_batch_rows(self, batch_id: str) -> Sequence[Mapping[str, object]]:
        self.operations.append("read_batches")
        self._spark_reader.batch_id = batch_id
        return self._adapter.read_batch_rows(batch_id)


def _record_row(record: SourceRecord) -> dict[str, object]:
    return {
        "batch_id": None,
        "source_name": record.source_name,
        "source_record_id": record.source_record_id,
        "source_version": record.source_version,
        "payload_json": record.payload_json,
        "payload_sha256": record.payload_sha256,
        "calculated_payload_sha256": record.payload_sha256,
    }


def _dataset(*, seed: int = 720713) -> SyntheticDataset:
    return generate_dataset(
        GeneratorConfig(
            scenario="walkthrough-b",
            seed=seed,
            scenario_clock_utc="2030-04-15T14:20:00Z",
            traffic_scale=1.0,
        )
    )


def _ingest(dataset: SyntheticDataset, store: FakeBronzeNotebookStore):
    return ingest_bronze_notebook(dataset, store, BronzeTarget())


def test_first_ingest_creates_only_missing_tables_and_verifies_rows() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()

    result = _ingest(dataset, store)

    assert store.operations[:3] == ["inspect", "create", "inspect"]
    assert result.status == "BRONZE_COMPLETE"
    assert result.inserted_manifest_rows == len({row.source_name for row in dataset.records})
    assert result.inserted_record_rows == len(dataset.records)
    assert result.reused_record_rows == 0
    assert len(store.records) == len(dataset.records)
    assert all(row["status"] == "BRONZE_COMPLETE" for row in store.batches.values())
    assert all(row["completed_at_utc"] == COMPLETED_AT for row in store.batches.values())
    assert all(
        row["payload_json"] == record.payload_json
        for row, record in zip(
            sorted(store.records.values(), key=lambda row: (
                row["source_name"], row["source_record_id"], row["source_version"]
            )),
            dataset.records,
            strict=True,
        )
    )


def test_wrong_target_is_rejected_before_inspection_or_write() -> None:
    store = FakeBronzeNotebookStore()
    dataset = _dataset()

    with pytest.raises(BronzeGuardError, match="restricted"):
        ingest_bronze_notebook(dataset, store, BronzeTarget(schema="gold_layer"))

    assert store.operations == []


def test_foreign_table_marker_stops_before_any_read_or_write() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    store.seed_tables(comment="foreign project marker")

    with pytest.raises(BronzeGuardError, match="ownership marker"):
        _ingest(dataset, store)

    assert store.operations == ["inspect"]


def test_conflicting_batch_metadata_is_rejected_before_create_or_merge() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    store.seed_tables()
    store.seed_batch_rows(dataset)
    first = next(iter(store.batches.values()))
    first["config_sha256"] = "0" * 64

    with pytest.raises(BronzeConflictError, match="different input metadata"):
        _ingest(dataset, store)

    assert not WRITE_OPERATIONS.intersection(store.operations)


def test_conflicting_source_payload_is_rejected_before_create_or_merge() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    store.seed_tables()
    store.seed_batch_rows(dataset)
    store.seed_record(dataset.records[0], batch_id=dataset.batch_id)
    store.records[
        (dataset.batch_id, dataset.records[0].source_name,
         dataset.records[0].source_record_id, dataset.records[0].source_version)
    ]["payload_json"] = '{"changed":true}'

    with pytest.raises(BronzeConflictError, match="changed the original source payload"):
        _ingest(dataset, store)

    assert not WRITE_OPERATIONS.intersection(store.operations)


def test_cross_batch_source_version_conflict_is_rejected_before_any_write() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    store.seed_tables()
    store.seed_batch_rows(dataset)
    changed_payload = '{"different":true}'
    store.seed_record(
        dataset.records[0],
        batch_id="batch-000000000000000000000000",
        payload_json=changed_payload,
    )

    with pytest.raises(BronzeConflictError, match="different or invalid payload hash"):
        _ingest(dataset, store)

    assert not WRITE_OPERATIONS.intersection(store.operations)


def test_replay_inserts_nothing_and_preserves_an_advanced_status() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    _ingest(dataset, store)
    record_count = len(store.records)
    for row in store.batches.values():
        row["status"] = "SILVER_COMPLETE"
        row["completed_at_utc"] = COMPLETED_AT

    store.operations.clear()
    result = _ingest(dataset, store)

    assert result.inserted_manifest_rows == 0
    assert result.inserted_record_rows == 0
    assert result.reused_record_rows == len(dataset.records)
    assert result.status == "SILVER_COMPLETE"
    assert len(store.records) == record_count
    assert {row["status"] for row in store.batches.values()} == {"SILVER_COMPLETE"}
    assert {row["completed_at_utc"] for row in store.batches.values()} == {COMPLETED_AT}
    assert not {"merge_batch", "merge_records"}.intersection(store.operations)


def test_partial_batch_is_completed_without_deleting_existing_or_foreign_rows() -> None:
    dataset = _dataset()
    other = _dataset(seed=7)
    store = FakeBronzeNotebookStore()
    store.seed_tables()
    store.seed_batch_rows(dataset)
    half = len(dataset.records) // 2
    for record in dataset.records[:half]:
        store.seed_record(record, batch_id=dataset.batch_id)
    store.seed_record(other.records[0], batch_id=other.batch_id)
    foreign_key = (
        other.batch_id,
        other.records[0].source_name,
        other.records[0].source_record_id,
        other.records[0].source_version,
    )
    foreign_row = dict(store.records[foreign_key])

    result = _ingest(dataset, store)

    assert result.inserted_manifest_rows == 0
    assert result.inserted_record_rows == len(dataset.records) - half
    assert len(store.records) == len(dataset.records) + 1
    assert store.records[foreign_key] == foreign_row
    assert result.status == "BRONZE_COMPLETE"


def test_failed_record_merge_resumes_without_duplicates() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    store.fail_next_record_merge = True

    with pytest.raises(RuntimeError, match="simulated partial"):
        _ingest(dataset, store)

    assert store.records == {}
    assert store.batches
    assert all(row["status"] == "STARTED" for row in store.batches.values())
    assert "mark" not in store.operations

    result = _ingest(dataset, store)
    assert result.status == "BRONZE_COMPLETE"
    assert len(store.records) == len(dataset.records)


def test_readback_missing_row_stops_before_marking_complete() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    record = dataset.records[0]
    store.omit_record_key = (record.source_name, record.source_record_id, record.source_version)

    with pytest.raises(BronzeConflictError, match="missing one or more source records"):
        _ingest(dataset, store)

    assert "mark" not in store.operations
    assert all(row["status"] == "STARTED" for row in store.batches.values())


def test_mixed_status_rows_are_not_reported_as_a_successful_batch() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    store.seed_tables()
    store.seed_batch_rows(dataset)
    for record in dataset.records:
        store.seed_record(record, batch_id=dataset.batch_id)
    statuses = sorted({row["source_name"] for row in store.batches.values()})
    for index, source_name in enumerate(statuses):
        store.batches[(dataset.batch_id, source_name)]["status"] = (
            "BRONZE_COMPLETE" if index == 0 else "SILVER_COMPLETE"
        )

    with pytest.raises(BronzeConflictError, match="different pipeline statuses"):
        _ingest(dataset, store)


def test_failed_batch_status_stops_before_any_write() -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    store.seed_tables()
    store.seed_batch_rows(dataset, status="FAILED")

    with pytest.raises(BronzeConflictError, match="marked FAILED"):
        _ingest(dataset, store)

    assert not WRITE_OPERATIONS.intersection(store.operations)


@pytest.mark.parametrize(
    ("spark_clock", "expected_clock"),
    [
        pytest.param(
            datetime(2030, 4, 15, 14, 20),
            datetime(2030, 4, 15, 14, 20, tzinfo=UTC),
            id="naive-utc-spark-timestamp",
        ),
        pytest.param(
            datetime(2030, 4, 15, 16, 20, tzinfo=timezone(timedelta(hours=2))),
            datetime(2030, 4, 15, 14, 20, tzinfo=UTC),
            id="offset-aware-spark-timestamp",
        ),
    ],
)
def test_spark_readback_replays_ten_started_manifests_and_211_records(
    spark_clock: datetime, expected_clock: datetime
) -> None:
    dataset = _dataset()
    store = _SparkBatchReadStore(spark_clock)
    store.seed_tables()
    store.seed_batch_rows(dataset)
    for record in dataset.records:
        store.seed_record(record, batch_id=dataset.batch_id)

    target_manifest = [
        row
        for (batch_id, _), row in store.batches.items()
        if batch_id == dataset.batch_id
    ]
    target_records = {
        key: dict(row)
        for key, row in store.records.items()
        if key[0] == dataset.batch_id
    }
    assert len(target_manifest) == 10
    assert all(row["status"] == "STARTED" for row in target_manifest)
    assert len(target_records) == 211

    prior_batch_id = "prior-batch"
    prior_record = dataset.records[0]
    prior_manifest = dict(store.batches[(dataset.batch_id, prior_record.source_name)])
    prior_manifest["batch_id"] = prior_batch_id
    prior_manifest["status"] = "SILVER_COMPLETE"
    store.batches[(prior_batch_id, prior_record.source_name)] = prior_manifest
    store.seed_record(prior_record, batch_id=prior_batch_id)
    records_before = {key: dict(row) for key, row in store.records.items()}
    prior_manifest_before = dict(prior_manifest)
    prior_record_key = (
        prior_batch_id,
        prior_record.source_name,
        prior_record.source_record_id,
        prior_record.source_version,
    )
    prior_record_before = dict(store.records[prior_record_key])

    result = _ingest(dataset, store)

    assert result.status == "BRONZE_COMPLETE"
    assert result.inserted_manifest_rows == 0
    assert result.inserted_record_rows == 0
    assert result.reused_record_rows == 211
    assert store.records == records_before
    assert store.batches[(prior_batch_id, prior_record.source_name)] == prior_manifest_before
    assert store.records[prior_record_key] == prior_record_before
    assert not {"merge_batch", "merge_records"}.intersection(store.operations)

    readback_rows = store.read_batch_rows(dataset.batch_id)
    assert len(readback_rows) == 10
    assert all(row["scenario_clock_utc"] == expected_clock for row in readback_rows)
    if spark_clock.tzinfo is None:
        assert all(row["scenario_clock_utc"].tzinfo is UTC for row in readback_rows)
    else:
        assert all(
            row["scenario_clock_utc"].tzinfo is spark_clock.tzinfo
            for row in readback_rows
        )
    assert {row["status"] for row in readback_rows} == {"BRONZE_COMPLETE"}


@pytest.mark.parametrize(
    "invalid_clock",
    [
        pytest.param(datetime(2030, 4, 15, 14, 20), id="naive-datetime"),
        pytest.param("2030-04-15T14:20:00", id="naive-string"),
        pytest.param("not-a-timestamp", id="malformed-string"),
        pytest.param(
            datetime(2030, 4, 15, 16, 21, tzinfo=timezone(timedelta(hours=2))),
            id="offset-aware-conflict",
        ),
    ],
)
def test_untrusted_batch_clock_is_rejected_before_any_write(invalid_clock: object) -> None:
    dataset = _dataset()
    store = FakeBronzeNotebookStore()
    store.seed_tables()
    store.seed_batch_rows(dataset)
    first_source = next(iter(store.batches))
    store.batches[first_source]["scenario_clock_utc"] = invalid_clock
    batches_before = {key: dict(row) for key, row in store.batches.items()}

    with pytest.raises(BronzeConflictError, match="different input metadata"):
        _ingest(dataset, store)

    assert not WRITE_OPERATIONS.intersection(store.operations)
    assert store.batches == batches_before
