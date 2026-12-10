"""Contract-shaped Silver normalization and integrity planning."""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from typing import cast

from .config import CONTRACT_VERSION, GENERATOR_VERSION
from .serialization import canonical_json, format_utc
from .silver_contracts import (
    DEFAULT_SILVER_TARGET,
    SILVER_TABLES_BY_NAME,
    SILVER_TABLES_BY_SOURCE,
    BronzeSourceRow,
    QuarantineRow,
    SilverColumn,
    SilverConflictError,
    SilverError,
    SilverPlan,
    SilverReferenceIndex,
    SilverRow,
    SilverRunResult,
    SilverStore,
    SilverTableSpec,
    SilverTarget,
    SourceReference,
    validate_silver_inspection,
)
from .silver_references import _apply_reference_checks, _quarantine_from_silver



class _RowError(ValueError):
    def __init__(self, rule_code: str, detail: str) -> None:
        super().__init__(detail)
        self.rule_code = rule_code
        self.detail = detail


class SilverNormalizer:
    """Validate one Bronze batch, merge valid rows, and retain rejected records."""

    def __init__(
        self,
        store: SilverStore,
        target: SilverTarget = DEFAULT_SILVER_TARGET,
    ) -> None:
        self._store = store
        self._target = target

    def normalize(self, batch_id: str) -> SilverRunResult:
        self._target.validate()
        if not batch_id.strip():
            raise ValueError("batch_id must not be empty")
        initial = self._store.inspect(self._target)
        validate_silver_inspection(self._target, initial)
        source_rows = self._store.load_source_rows(batch_id)
        references = self._store.load_references(initial)
        plan = build_silver_plan(batch_id, source_rows, references, self._target)
        self._store.preflight(plan, initial)
        self._store.create_missing(initial)

        current = self._store.inspect(self._target)
        validate_silver_inspection(self._target, current, require_all_tables=True)
        self._store.merge_normalized(plan)
        self._store.merge_quarantine(plan)
        self._store.update_batch_status(plan)
        self._store.verify(plan)
        return SilverRunResult(
            batch_id=plan.batch_id,
            status=plan.status,
            source_count=sum(plan.received_by_source.values()),
            normalized_count=len(plan.normalized_rows),
            quarantined_count=plan.quarantined_count,
        )



def parse_offset_timestamp(value: object, field: str) -> datetime:
    """Parse an ISO-8601 timestamp only when its source text has an explicit offset."""
    if not isinstance(value, str) or not re.search(r"(?:Z|[+-]\d{2}:?\d{2})$", value):
        raise _RowError("INVALID_TIMESTAMP", f"field={field} requires an ISO-8601 offset")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise _RowError("INVALID_TIMESTAMP", f"field={field} is not a valid timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise _RowError("INVALID_TIMESTAMP", f"field={field} requires an ISO-8601 offset")
    return parsed.astimezone(UTC)


def _parse_source_availability(payload: Mapping[str, object], record: BronzeSourceRow) -> datetime:
    value = payload.get("source_available_at_utc")
    try:
        return parse_offset_timestamp(value, "source_available_at_utc")
    except _RowError as error:
        raise SilverError(
            "Bronze source availability is not offset-aware; quarantine cannot satisfy its required timestamp"
        ) from error


def _validate_source_row(record: BronzeSourceRow) -> Mapping[str, object]:
    if not all((record.batch_id, record.source_name, record.source_record_id)):
        raise SilverError("Bronze source key and batch ID must not be empty")
    if record.source_version <= 0 or record.received_count <= 0:
        raise SilverError("Bronze source version and manifest count must be positive")
    if record.batch_status not in {"BRONZE_COMPLETE", "SILVER_COMPLETE", "PARTIAL"}:
        raise SilverError("The batch is not complete through Bronze and cannot be normalized")
    if record.contract_version != CONTRACT_VERSION or record.generator_version != GENERATOR_VERSION:
        raise SilverError("The Bronze batch uses an unsupported contract or generator version")
    if record.ingested_at_utc.tzinfo is None or record.ingested_at_utc.utcoffset() is None:
        raise SilverError("Bronze ingested_at_utc must include an offset")
    actual_hash = sha256(record.payload_json.encode("utf-8")).hexdigest()
    if actual_hash != record.payload_sha256:
        raise SilverConflictError("A Bronze payload does not match its stored SHA-256")
    if record.source_name not in SILVER_TABLES_BY_SOURCE:
        raise SilverError(f"Unsupported Bronze source name {record.source_name!r}")
    try:
        payload = json.loads(record.payload_json)
    except json.JSONDecodeError as error:
        raise SilverError("A Bronze payload is not valid JSON") from error
    if not isinstance(payload, dict):
        raise SilverError("A Bronze payload must be a JSON object")
    cast_payload = cast(dict[str, object], payload)
    _parse_source_availability(cast_payload, record)
    return cast_payload


def _source_key(record: BronzeSourceRow) -> SourceReference:
    return SourceReference(record.source_name, record.source_record_id, record.source_version)


def _quarantine_from_source(
    record: BronzeSourceRow,
    payload: Mapping[str, object],
    rule_code: str,
    detail: str,
) -> QuarantineRow:
    available_at = _parse_source_availability(payload, record)
    return QuarantineRow(
        source_name=record.source_name,
        source_record_id=record.source_record_id,
        source_version=record.source_version,
        rule_code=rule_code,
        source_batch_id=record.batch_id,
        payload_sha256=record.payload_sha256,
        source_available_at_utc=available_at,
        ingested_at_utc=record.ingested_at_utc.astimezone(UTC),
        detail=detail,
    )




def _coerce_value(column: SilverColumn, value: object) -> object:
    if column.data_type == "TIMESTAMP":
        return parse_offset_timestamp(value, column.name)
    if column.data_type == "STRING":
        if not isinstance(value, str):
            raise _RowError("INVALID_VALUE", f"field={column.name} must be a string")
        return value
    if column.data_type == "INT":
        if isinstance(value, bool) or not isinstance(value, int):
            raise _RowError("INVALID_VALUE", f"field={column.name} must be an integer")
        if value <= 0:
            raise _RowError("INVALID_VALUE", f"field={column.name} must be positive")
        return value
    if column.data_type == "DECIMAL(20,6)":
        if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
            raise _RowError("INVALID_VALUE", f"field={column.name} must be numeric")
        try:
            number = Decimal(str(value))
            quantized = number.quantize(Decimal("0.000001"))
        except (InvalidOperation, ValueError) as error:
            raise _RowError("INVALID_VALUE", f"field={column.name} is outside DECIMAL(20,6)") from error
        if not number.is_finite() or quantized != number or abs(quantized) >= Decimal("100000000000000"):
            raise _RowError("INVALID_VALUE", f"field={column.name} is outside DECIMAL(20,6)")
        return quantized
    raise SilverError(f"Unsupported Silver field type {column.data_type!r}")


def _business_values(
    record: BronzeSourceRow,
    payload: Mapping[str, object],
) -> dict[str, object]:
    spec = SILVER_TABLES_BY_SOURCE[record.source_name]
    columns = {column.name: column for column in spec.business_columns}
    allowed = set(columns) | {"source_available_at_utc"}
    unknown = set(payload) - allowed
    if unknown:
        raise SilverError("A Bronze payload contains fields outside the supported contract")
    # Bronze may carry latency in seconds; Silver stores canonical ms.
    # Convert before DECIMAL(20,6) coercion so the converted value is held
    # to exactly the stored precision, with no rounding.
    payload_values: dict[str, object] = dict(payload)
    if spec.source_name == "metric_sample" and payload.get("measurement_unit") == "s":
        raw_seconds = payload.get("measurement_value")
        if isinstance(raw_seconds, (int, float, Decimal)) and not isinstance(raw_seconds, bool):
            payload_values["measurement_value"] = Decimal(str(raw_seconds)) * 1000
            payload_values["measurement_unit"] = "ms"

    values: dict[str, object] = {}
    for column in spec.business_columns:
        if column.name not in payload_values:
            if column.nullable:
                values[column.name] = None
                continue
            raise _RowError("MISSING_REQUIRED_FIELD", f"field={column.name} is required")
        raw_value = payload_values[column.name]
        if raw_value is None and column.nullable:
            values[column.name] = None
            continue
        if raw_value is None:
            raise _RowError("MISSING_REQUIRED_FIELD", f"field={column.name} is required")
        values[column.name] = _coerce_value(column, raw_value)

    for field in spec.business_key:
        value = values[field]
        if isinstance(value, str) and not value.strip():
            raise _RowError("INVALID_VALUE", f"field={field} must not be empty")


    _validate_business_values(spec, values)
    return values


def _validate_business_values(spec: SilverTableSpec, values: Mapping[str, object]) -> None:
    def timestamp(name: str) -> datetime:
        return cast(datetime, values[name])

    def string(name: str) -> str:
        return cast(str, values[name])

    if spec.source_name == "incident":
        if timestamp("window_start_utc") >= timestamp("window_end_utc"):
            raise _RowError("INVALID_INTERVAL", "field=window_start_utc must precede window_end_utc")
        if string("status") not in {"OPEN", "INVESTIGATING", "MITIGATED", "RESOLVED"}:
            raise _RowError("INVALID_ENUM", "field=status is not a supported incident status")
    elif spec.source_name in {"service", "service_dependency"}:
        valid_to = values["valid_to_utc"]
        if valid_to is not None and cast(datetime, valid_to) <= timestamp("valid_from_utc"):
            raise _RowError("INVALID_INTERVAL", "field=valid_to_utc must follow valid_from_utc")
    elif spec.source_name == "deployment":
        if string("state") not in {"STARTED", "SUCCEEDED", "FAILED", "ROLLED_BACK"}:
            raise _RowError("INVALID_ENUM", "field=state is not a supported deployment state")
        completed = values["completed_at_utc"]
        if completed is not None and cast(datetime, completed) < timestamp("started_at_utc"):
            raise _RowError("INVALID_INTERVAL", "field=completed_at_utc precedes started_at_utc")
    elif spec.source_name == "metric_sample":
        unit = string("measurement_unit")
        value = cast(Decimal, values["measurement_value"])
        if unit not in {"ms", "ratio", "requests_per_second", "count"}:
            raise _RowError("INVALID_UNIT", "field=measurement_unit is not canonical")
        if value < 0 or (unit == "ratio" and value > 1):
            raise _RowError("INVALID_VALUE", "field=measurement_value is outside the unit range")
    elif spec.source_name == "log_event":
        if string("severity") not in {"TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL"}:
            raise _RowError("INVALID_ENUM", "field=severity is not a supported log severity")
    elif spec.source_name == "trace_span":
        if timestamp("ended_at_utc") < timestamp("started_at_utc"):
            raise _RowError("INVALID_INTERVAL", "field=ended_at_utc precedes started_at_utc")
        if timestamp("event_time_utc") != timestamp("started_at_utc"):
            raise _RowError("INVALID_VALUE", "field=event_time_utc must equal started_at_utc")
    elif spec.source_name == "alert_event":
        if string("state") not in {"FIRING", "RESOLVED"}:
            raise _RowError("INVALID_ENUM", "field=state is not a supported alert state")
    elif spec.source_name == "incident_event":
        if string("event_type") not in {
            "DETECTED",
            "OPENED",
            "INVESTIGATION_STARTED",
            "MITIGATION_APPLIED",
            "RECOVERY_OBSERVED",
            "RESOLVED",
            "NOTE",
        }:
            raise _RowError("INVALID_ENUM", "field=event_type is not a supported incident event")
    elif spec.source_name == "incident_evidence_link":
        if string("link_basis") not in {
            "SOURCE_REFERENCE",
            "CORRELATION_ID",
            "SERVICE_WINDOW",
            "SYNTHETIC_FIXTURE",
        }:
            raise _RowError("INVALID_ENUM", "field=link_basis is not a supported link basis")
    elif spec.source_name == "document_version":
        if string("document_kind") not in {"RUNBOOK", "POSTMORTEM"}:
            raise _RowError("INVALID_ENUM", "field=document_kind is not supported")
        valid_to = values["valid_to_utc"]
        if valid_to is not None and cast(datetime, valid_to) <= timestamp("valid_from_utc"):
            raise _RowError("INVALID_INTERVAL", "field=valid_to_utc must follow valid_from_utc")
        body_hash = sha256(string("body_text").encode("utf-8")).hexdigest()
        if body_hash != string("body_sha256"):
            raise _RowError("INVALID_VALUE", "field=body_sha256 does not match body_text")


def _business_hash(spec: SilverTableSpec, values: Mapping[str, object]) -> str:
    canonical_values: list[object] = []
    for column in spec.business_columns:
        value = values[column.name]
        if isinstance(value, datetime):
            canonical_values.append(format_utc(value))
        elif isinstance(value, Decimal):
            canonical_values.append(format(value, ".6f"))
        else:
            canonical_values.append(value)
    return sha256(canonical_json(canonical_values).encode("utf-8")).hexdigest()


def _normalized_row(record: BronzeSourceRow, payload: Mapping[str, object]) -> SilverRow:
    spec = SILVER_TABLES_BY_SOURCE[record.source_name]
    business = _business_values(record, payload)
    available_at = _parse_source_availability(payload, record)
    values: dict[str, object] = dict(business)
    values.update(
        {
            "source_name": record.source_name,
            "source_record_id": record.source_record_id,
            "source_version": record.source_version,
            "source_batch_id": record.batch_id,
            "payload_sha256": record.payload_sha256,
            "business_sha256": _business_hash(spec, business),
            "contract_version": record.contract_version,
            "generator_version": record.generator_version,
            "seed": record.seed,
            "source_available_at_utc": available_at,
            "ingested_at_utc": record.ingested_at_utc.astimezone(UTC),
        }
    )
    return SilverRow(spec.name, values)




def _dedupe_business_keys(
    rows: Sequence[SilverRow],
) -> tuple[tuple[SilverRow, ...], tuple[QuarantineRow, ...]]:
    groups: dict[tuple[str, tuple[object, ...], int], list[SilverRow]] = defaultdict(list)
    for row in rows:
        spec = SILVER_TABLES_BY_NAME[row.table_name]
        key = tuple(row.values[field] for field in spec.business_key)
        groups[(row.table_name, key, cast(int, row.values["source_version"]))].append(row)

    kept: list[SilverRow] = []
    quarantine: list[QuarantineRow] = []
    for (table_name, _, _), candidates in groups.items():
        if len({cast(str, row.values["business_sha256"]) for row in candidates}) > 1:
            quarantine.extend(
                _quarantine_from_silver(
                    row,
                    "BUSINESS_KEY_CONFLICT",
                    f"multiple business payloads resolve to one {table_name} key and source_version",
                )
                for row in candidates
            )
            continue
        candidates.sort(
            key=lambda row: (
                cast(str, row.values["source_batch_id"]),
                cast(str, row.values["source_record_id"]),
            )
        )
        kept.append(candidates[0])
    return tuple(kept), tuple(quarantine)


def build_silver_plan(
    batch_id: str,
    source_rows: Sequence[BronzeSourceRow],
    references: SilverReferenceIndex = SilverReferenceIndex(),
    target: SilverTarget = DEFAULT_SILVER_TARGET,
) -> SilverPlan:
    """Normalize one completed Bronze batch and deduplicate its cross-batch copies."""
    target.validate()
    if not batch_id.strip():
        raise ValueError("batch_id must not be empty")
    if not source_rows:
        raise SilverError("No completed Bronze rows were found for the requested batch")

    selected = tuple(row for row in source_rows if row.batch_id == batch_id)
    if not selected:
        raise SilverError("No completed Bronze rows were found for the requested batch")

    received_counts = Counter(row.source_name for row in selected)
    for source_name, count in received_counts.items():
        manifest_counts = {
            row.received_count for row in selected if row.source_name == source_name
        }
        if manifest_counts != {count}:
            raise SilverConflictError(
                f"Bronze manifest count does not match source rows for {source_name}"
            )

    checked_payloads: dict[int, Mapping[str, object]] = {}
    groups: dict[SourceReference, list[BronzeSourceRow]] = defaultdict(list)
    selected_keys: set[SourceReference] = set()
    selected_seen: set[tuple[str, str, int]] = set()
    for record in source_rows:
        payload = _validate_source_row(record)
        checked_payloads[id(record)] = payload
        key = _source_key(record)
        if record.batch_id == batch_id:
            selected_key = (record.source_name, record.source_record_id, record.source_version)
            if selected_key in selected_seen:
                raise SilverConflictError("The selected Bronze batch contains a duplicate source key")
            selected_seen.add(selected_key)
            selected_keys.add(key)
        groups[key].append(record)

    for key, candidates in groups.items():
        hashes = {record.payload_sha256 for record in candidates}
        payloads = {record.payload_json for record in candidates}
        if len(hashes) > 1 or len(payloads) > 1:
            continue
        versions = {
            (record.contract_version, record.generator_version)
            for record in candidates
        }
        if len(versions) > 1:
            raise SilverError("Identical source hashes cross incompatible contract/generator versions")

    quarantines: dict[tuple[str, str, int, str], QuarantineRow] = {}
    bad_selected_keys: set[SourceReference] = set()
    normalized: list[SilverRow] = []

    for key, candidates in groups.items():
        selected_candidates = [row for row in candidates if row.batch_id == batch_id]
        if not selected_candidates:
            continue
        hashes = {record.payload_sha256 for record in candidates}
        payloads = {record.payload_json for record in candidates}
        if len(hashes) > 1 or len(payloads) > 1:
            conflict_rows = sorted(candidates, key=lambda row: (row.batch_id, row.payload_sha256))
            payload = checked_payloads[id(conflict_rows[0])]
            quarantine = _quarantine_from_source(
                conflict_rows[0],
                payload,
                "SOURCE_VERSION_CONFLICT",
                "multiple payload hashes exist for one source key and source_version",
            )
            quarantines[(key.source_name, key.source_record_id, key.source_version, quarantine.rule_code)] = quarantine
            bad_selected_keys.add(key)
            continue

        winner = min(candidates, key=lambda row: row.batch_id)
        payload = checked_payloads[id(winner)]
        try:
            normalized.append(_normalized_row(winner, payload))
        except _RowError as error:
            quarantine = _quarantine_from_source(winner, payload, error.rule_code, error.detail)
            quarantine_key = (
                key.source_name,
                key.source_record_id,
                key.source_version,
                quarantine.rule_code,
            )
            quarantines.setdefault(quarantine_key, quarantine)
            bad_selected_keys.add(key)

    normalized, business_conflicts = _dedupe_business_keys(normalized)
    for quarantine in business_conflicts:
        quarantine_key = (
            quarantine.source_name,
            quarantine.source_record_id,
            quarantine.source_version,
            quarantine.rule_code,
        )
        quarantines.setdefault(quarantine_key, quarantine)
        source_key = SourceReference(
            quarantine.source_name,
            quarantine.source_record_id,
            quarantine.source_version,
        )
        if source_key in selected_keys:
            bad_selected_keys.add(source_key)

    normalized, reference_quarantines = _apply_reference_checks(normalized, references)
    for quarantine in reference_quarantines:
        quarantine_key = (
            quarantine.source_name,
            quarantine.source_record_id,
            quarantine.source_version,
            quarantine.rule_code,
        )
        quarantines.setdefault(quarantine_key, quarantine)
        source_key = SourceReference(
            quarantine.source_name,
            quarantine.source_record_id,
            quarantine.source_version,
        )
        if source_key in selected_keys:
            bad_selected_keys.add(source_key)

    # A deduplicated business-key conflict can reference the stable older batch;
    # account for every source key in the selected batch, not the quarantine's winner.
    bad_source_names = Counter(key.source_name for key in bad_selected_keys)
    return SilverPlan(
        batch_id=batch_id,
        target=target,
        source_rows=tuple(source_rows),
        normalized_rows=tuple(normalized),
        quarantine_rows=tuple(
            sorted(
                quarantines.values(),
                key=lambda row: (
                    row.source_name,
                    row.source_record_id,
                    row.source_version,
                    row.rule_code,
                ),
            )
        ),
        received_by_source=dict(received_counts),
        quarantined_by_source=dict(bad_source_names),
    )




