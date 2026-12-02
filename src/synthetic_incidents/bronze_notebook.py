"""Bronze ingestion for the Databricks notebook runtime.

The notebook version of Bronze keeps the SQL route's data contract but replaces
SQL-Statement execution with a Spark session. This module contains the
runtime-independent sequence: inspect and guard the target, reconcile existing
rows, create only missing approved tables, merge insert-only, verify, then mark
the batch complete. The Spark adapter supplies the actual reads and writes, so
the ordering and conflict rules are testable without a workspace.

Guarantees that matter to later notebook stages (Silver, Gold, corpus):

- no write happens before ownership/schema guards and content reconciliation pass;
- replaying the same fixture performs no inserts and does not reset an advanced
  batch status;
- a partially written batch is completed on rerun without deleting valid rows;
- ``BRONZE_COMPLETE`` is set only after an exact read-back of the fixture.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

from .bronze import (
    BronzeConflictError,
    BronzeInspection,
    BronzeTarget,
    validate_dataset,
    validate_inspection,
)
from .bronze_records import (
    optional_string,
    validate_persisted_batches,
    validate_persisted_records,
    validate_source_version_payloads,
)
from .models import SyntheticDataset


class BronzeNotebookStore(Protocol):
    """Workspace operations required by the notebook Bronze orchestration."""

    def inspect(self, target: BronzeTarget) -> BronzeInspection: ...

    def create_missing(self, target: BronzeTarget, inspection: BronzeInspection) -> None: ...

    def read_batch_rows(self, batch_id: str) -> Sequence[Mapping[str, object]]: ...

    def read_source_rows(self, batch_id: str) -> Sequence[Mapping[str, object]]: ...

    def read_source_version_rows(
        self, dataset: SyntheticDataset
    ) -> Sequence[Mapping[str, object]]: ...

    def merge_batch_manifest(self, dataset: SyntheticDataset) -> None: ...

    def merge_source_records(self, dataset: SyntheticDataset) -> None: ...

    def mark_batch_complete(self, dataset: SyntheticDataset) -> None: ...


@dataclass(frozen=True)
class BronzeNotebookResult:
    """JSON-serializable outcome returned by the notebook to its caller."""

    batch_id: str
    status: str
    source_count: int
    record_count: int
    logical_sha256: str
    inserted_manifest_rows: int
    inserted_record_rows: int
    reused_record_rows: int

    def as_dict(self) -> dict[str, object]:
        return {
            "batch_id": self.batch_id,
            "status": self.status,
            "source_count": self.source_count,
            "record_count": self.record_count,
            "logical_sha256": self.logical_sha256,
            "inserted_manifest_rows": self.inserted_manifest_rows,
            "inserted_record_rows": self.inserted_record_rows,
            "reused_record_rows": self.reused_record_rows,
        }


def ingest_bronze_notebook(
    dataset: SyntheticDataset,
    store: BronzeNotebookStore,
    target: BronzeTarget,
) -> BronzeNotebookResult:
    """Ingest one verified staged fixture into guarded Bronze tables."""
    target.validate()
    validate_dataset(dataset)

    inspection = store.inspect(target)
    validate_inspection(target, inspection)
    existing_tables = {table.name for table in inspection.tables}

    # Read every persisted row that could conflict before creating a table or
    # merging data. A conflict must not leave a half-applied batch behind.
    batch_rows = (
        store.read_batch_rows(dataset.batch_id) if "ingest_batch" in existing_tables else ()
    )
    source_rows = (
        store.read_source_rows(dataset.batch_id) if "source_record" in existing_tables else ()
    )
    source_version_rows = (
        store.read_source_version_rows(dataset) if "source_record" in existing_tables else ()
    )
    seen_sources = validate_persisted_batches(dataset, batch_rows)
    existing_keys = validate_persisted_records(dataset, source_rows, allow_missing=True)
    validate_source_version_payloads(dataset, source_version_rows)

    expected_sources = frozenset(record.source_name for record in dataset.records)
    expected_keys = frozenset(
        (record.source_name, record.source_record_id, record.source_version)
        for record in dataset.records
    )
    missing_sources = expected_sources - seen_sources
    missing_keys = expected_keys - existing_keys

    store.create_missing(target, inspection)
    current = store.inspect(target)
    validate_inspection(target, current, require_all_tables=True)

    # Insert-only merges are safe to skip when the fixture is already present;
    # skipping also proves the replay issued no data write. When a merge is
    # needed, its ON key plus WHEN NOT MATCHED keeps the write idempotent.
    if missing_sources:
        store.merge_batch_manifest(dataset)
    if missing_keys:
        store.merge_source_records(dataset)

    validate_persisted_batches(
        dataset,
        store.read_batch_rows(dataset.batch_id),
        allow_missing=False,
    )
    validate_persisted_records(
        dataset,
        store.read_source_rows(dataset.batch_id),
        allow_missing=False,
    )

    store.mark_batch_complete(dataset)
    final_rows = store.read_batch_rows(dataset.batch_id)
    validate_persisted_batches(
        dataset,
        final_rows,
        allow_missing=False,
        require_complete=True,
    )
    statuses = {optional_string(row.get("status")) for row in final_rows}
    if len(statuses) != 1:
        # One batch advances as a unit. A mixed status would make a notebook
        # stage gate ambiguous, so stop rather than report a partial success.
        raise BronzeConflictError("Batch source rows report different pipeline statuses")
    final_status = next(iter(statuses))
    if final_status is None:
        raise BronzeConflictError("Batch status could not be read back")

    return BronzeNotebookResult(
        batch_id=dataset.batch_id,
        status=final_status,
        source_count=len({record.source_name for record in dataset.records}),
        record_count=len(dataset.records),
        logical_sha256=dataset.logical_sha256,
        inserted_manifest_rows=len(missing_sources),
        inserted_record_rows=len(missing_keys),
        reused_record_rows=len(existing_keys),
    )
