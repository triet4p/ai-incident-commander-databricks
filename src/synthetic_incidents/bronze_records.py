"""Validate persisted Bronze rows against the submitted synthetic batch.

Both Bronze execution paths (the authenticated SQL Statements adapter and the
notebook/Spark adapter) persist the same two tables. Keeping the read-back and
conflict rules here ensures a replay is judged identically regardless of which
runtime produced the earlier rows.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from .bronze import VALID_BATCH_STATUSES, BronzeConflictError
from .config import CONTRACT_VERSION, GENERATOR_VERSION
from .models import SyntheticDataset


def optional_string(value: object) -> str | None:
    """Return a string cell unchanged; treat every other SQL value as absent."""
    return value if isinstance(value, str) else None


def integer_value(value: object) -> int | None:
    """Coerce SQL integer cells without accepting booleans or lossy text."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return None
    return None


def timestamp_value(value: object) -> datetime | None:
    """Normalize a persisted timestamp to aware UTC, or return ``None``."""
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return None
        return value.astimezone(UTC)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        return parsed.astimezone(UTC)
    return None


def validate_persisted_batches(
    dataset: SyntheticDataset,
    rows: Sequence[Mapping[str, object]],
    *,
    allow_missing: bool = True,
    require_complete: bool = False,
) -> frozenset[str]:
    """Check persisted batch-manifest rows for one submitted batch.

    A replay may legitimately find no rows yet or only some sources, hence
    ``allow_missing``. Existing rows must still describe exactly this input:
    the batch ID, contract/generator versions, seed, scenario clock, config
    hash and per-source count are immutable. Only operational fields such as
    status, timestamps and quarantine counts may advance independently.
    """
    expected_sources = Counter(record.source_name for record in dataset.records)
    seen_sources: set[str] = set()
    for row in rows:
        batch_id = optional_string(row.get("batch_id"))
        source_name = optional_string(row.get("source_name"))
        if batch_id != dataset.batch_id or source_name not in expected_sources:
            raise BronzeConflictError("The existing batch manifest contains an unexpected source")
        if source_name in seen_sources:
            raise BronzeConflictError("The existing batch manifest contains a duplicate source row")
        seen_sources.add(source_name)
        status = optional_string(row.get("status"))
        if status not in VALID_BATCH_STATUSES:
            raise BronzeConflictError("The existing batch manifest has an unknown status")
        if status == "FAILED":
            raise BronzeConflictError(
                "The batch is marked FAILED; resolve its failed stage before retrying Bronze"
            )
        if require_complete and status == "STARTED":
            raise BronzeConflictError("Bronze verification found a batch that is not complete")
        actual_clock = timestamp_value(row.get("scenario_clock_utc"))
        if not (
            optional_string(row.get("contract_version")) == CONTRACT_VERSION
            and optional_string(row.get("generator_version")) == GENERATOR_VERSION
            and integer_value(row.get("seed")) == dataset.config.seed
            and actual_clock == dataset.config.scenario_clock_utc
            and optional_string(row.get("config_sha256")) == dataset.config.config_sha256
            and integer_value(row.get("received_count")) == expected_sources[source_name]
        ):
            raise BronzeConflictError("The existing batch ID has different input metadata")
    if not allow_missing and seen_sources != set(expected_sources):
        raise BronzeConflictError("The batch manifest is missing one or more expected source rows")
    return frozenset(seen_sources)


def validate_persisted_records(
    dataset: SyntheticDataset,
    rows: Sequence[Mapping[str, object]],
    *,
    allow_missing: bool,
    include_batch_id: bool = False,
) -> frozenset[tuple[str, str, int]]:
    """Check persisted source rows for one submitted batch and return their keys."""
    expected_records = {
        (record.source_name, record.source_record_id, record.source_version): record
        for record in dataset.records
    }
    seen: set[tuple[str, str, int]] = set()
    for row in rows:
        if include_batch_id and optional_string(row.get("batch_id")) != dataset.batch_id:
            raise BronzeConflictError("Read-back returned a source row from another batch")
        source_name = optional_string(row.get("source_name"))
        source_record_id = optional_string(row.get("source_record_id"))
        source_version = integer_value(row.get("source_version"))
        if source_name is None or source_record_id is None or source_version is None:
            raise BronzeConflictError("Read-back returned an invalid source key")
        key = (source_name, source_record_id, source_version)
        record = expected_records.get(key)
        if record is None:
            raise BronzeConflictError("The batch contains a source key outside the submitted input")
        if key in seen:
            raise BronzeConflictError("The batch contains duplicate source rows")
        seen.add(key)
        payload_json = row.get("payload_json")
        payload_hash = optional_string(row.get("payload_sha256"))
        if not isinstance(payload_json, str) or payload_json != record.payload_json:
            raise BronzeConflictError("Bronze changed the original source payload")
        if payload_hash != record.payload_sha256:
            raise BronzeConflictError("Bronze changed the source payload hash")
        calculated_hash = row.get("calculated_payload_sha256")
        if calculated_hash is not None and calculated_hash != record.payload_sha256:
            raise BronzeConflictError("The stored payload does not match its SHA-256")
    if not allow_missing and seen != set(expected_records):
        raise BronzeConflictError("Bronze read-back is missing one or more source records")
    return frozenset(seen)


def validate_source_version_payloads(
    dataset: SyntheticDataset,
    rows: Sequence[Mapping[str, object]],
) -> None:
    """Reject the same source key/version carrying a different payload in any batch.

    Bronze keeps one raw observation per batch, but a source key/version is a
    logical identity: when it reappears, the exact payload and its SHA-256 must
    still match. Silver later deduplicates cross-batch copies; Bronze must not
    let two contradictory payloads exist for one identity.
    """
    expected_hashes = {
        (record.source_name, record.source_record_id, record.source_version): record.payload_sha256
        for record in dataset.records
    }
    for row in rows:
        source_name = optional_string(row.get("source_name"))
        source_record_id = optional_string(row.get("source_record_id"))
        source_version = integer_value(row.get("source_version"))
        if source_name is None or source_record_id is None or source_version is None:
            raise BronzeConflictError("Source-version check returned an invalid key")
        key = (source_name, source_record_id, source_version)
        expected = expected_hashes.get(key)
        if expected is None:
            raise BronzeConflictError("Source-version check returned a key outside the input")
        stored_hash = optional_string(row.get("payload_sha256"))
        calculated_hash = row.get("calculated_payload_sha256")
        if stored_hash != expected or (
            calculated_hash is not None and calculated_hash != expected
        ):
            raise BronzeConflictError(
                "An existing source key/version has a different or invalid payload hash"
            )
