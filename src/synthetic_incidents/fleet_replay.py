"""Bronze-boundary replay verification for the fleet structured pipeline.

A replay delivery carries the same source key/version/payload hash as a row
the primary batch already received. Re-ingesting it must therefore insert
nothing; the same key with a different hash is a ``SOURCE_VERSION_CONFLICT``
style Bronze conflict. This module implements that guarded second ingest
against the same notebook Bronze store the primary ingestion uses, without
touching the batch manifest (received counts belong to the original batch).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from .bronze import BronzeConflictError, BronzeTarget, validate_dataset, validate_inspection
from .bronze_notebook import BronzeNotebookStore
from .bronze_records import validate_persisted_records, validate_source_version_payloads
from .config import GeneratorConfig
from .generator import logical_sha256_for
from .models import SourceRecord, SyntheticDataset
from .staged_fixture import validate_batch_id


@dataclass(frozen=True)
class ReplayOutcome:
    """Result of re-ingesting the replay deliveries at the Bronze boundary."""

    inserted_count: int
    reused_count: int
    delivery_count: int


def ingest_replay_deliveries(
    deliveries: Sequence[SourceRecord],
    *,
    batch_id: str,
    config: GeneratorConfig,
    store: BronzeNotebookStore,
    target: BronzeTarget,
) -> ReplayOutcome:
    """Re-ingest second deliveries into their existing Bronze batch as a no-op.

    Guards mirror Bronze ingestion: target/schema first, then the
    cross-batch source key/version payload check (a mutated hash conflicts),
    then insert-only merge of any genuinely missing rows. The batch manifest
    is never touched: replay deliveries belong to the batch that already
    received them, so received counts cannot change.
    """
    target.validate()
    batch_id = validate_batch_id(batch_id)
    ordered = tuple(
        sorted(deliveries, key=lambda r: (r.source_name, r.source_record_id, r.source_version))
    )
    if not ordered:
        raise BronzeConflictError("replay ingest requires at least one delivery")
    subset = SyntheticDataset(
        config=config,
        batch_id=batch_id,
        records=ordered,
        logical_sha256=logical_sha256_for(config, batch_id, ordered),
    )
    validate_dataset(subset)
    inspection = store.inspect(target)
    validate_inspection(target, inspection)
    existing_tables = {table.name for table in inspection.tables}
    if "source_record" not in existing_tables:
        raise BronzeConflictError(
            "replay ingest requires the existing Bronze source_record table; "
            "run Bronze ingestion of the primary batch first"
        )
    # Cross-batch identity: same key/version with a different payload hash is
    # a conflict in any batch, exactly as primary ingestion judges it.
    validate_source_version_payloads(subset, store.read_source_version_rows(subset))
    delivery_keys = {
        (r.source_name, r.source_record_id, r.source_version) for r in ordered
    }

    def _filtered(rows: Sequence[Mapping[str, object]]) -> list[Mapping[str, object]]:
        selected: list[Mapping[str, object]] = []
        for row in rows:
            key = (
                row.get("source_name"),
                row.get("source_record_id"),
                row.get("source_version"),
            )
            # Spark may return versions as ints; tolerate string ints while
            # filtering, the validator below re-checks typed values.
            if key in delivery_keys or (
                isinstance(key[2], str) and (key[0], key[1], int(key[2])) in delivery_keys
            ):
                selected.append(row)
        return selected

    existing_keys = validate_persisted_records(
        subset,
        _filtered(store.read_source_rows(batch_id)),
        allow_missing=True,
        include_batch_id=True,
    )
    missing = tuple(
        r
        for r in ordered
        if (r.source_name, r.source_record_id, r.source_version) not in existing_keys
    )
    if missing:
        store.merge_source_records(
            SyntheticDataset(
                config=config,
                batch_id=batch_id,
                records=missing,
                logical_sha256=logical_sha256_for(config, batch_id, missing),
            )
        )
    validate_persisted_records(
        subset,
        _filtered(store.read_source_rows(batch_id)),
        allow_missing=False,
    )
    return ReplayOutcome(
        inserted_count=len(missing),
        reused_count=len(existing_keys),
        delivery_count=len(ordered),
    )
