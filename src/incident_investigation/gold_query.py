"""Fixed-column Gold reads and opaque pagination cursors.

Only this module renders SQL, and it renders one template whose values are all
bound parameters.  No model-produced string can reach a table name, a predicate,
a column list or a LIMIT.  The eligibility CASE mirrors the checks the adapter
repeats in Python; the duplicate check is deliberate, because a source that
returns an ineligible row must still be unable to deliver it as evidence.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from synthetic_incidents.serialization import canonical_json, format_utc

from .evidence import EvidenceType

GOLD_TIMELINE_TABLE = "ai_incident_commander.gold_layer.incident_timeline"
EXCLUDED_REASONS = ("not_yet_available", "out_of_window", "out_of_scope")

# S02 publishes exactly these columns; nothing else is selected into an envelope.
TIMELINE_COLUMNS = (
    "incident_id",
    "diagnostic_cutoff_utc",
    "evidence_type",
    "evidence_id",
    "source_version",
    "environment_id",
    "service_id",
    "event_time_utc",
    "source_available_at_utc",
    "observation_summary",
    "metric_name",
    "measurement_value",
    "measurement_unit",
    "source_name",
    "source_record_id",
    "source_batch_id",
    "payload_sha256",
    "business_sha256",
    "contract_version",
    "generator_version",
    "seed",
    "ingested_at_utc",
)


class InvalidCursor(ValueError):
    """A cursor was not issued for this scope or was modified."""


@dataclass(frozen=True)
class TimelineKey:
    """Keyset position in the fixed Gold order; not an offset."""

    event_time_utc: datetime
    evidence_type: str
    evidence_id: str
    source_version: int

    def values(self) -> tuple[object, ...]:
        return (
            self.event_time_utc,
            self.evidence_type,
            self.evidence_id,
            self.source_version,
        )


@dataclass(frozen=True)
class TimelineFetch:
    """Typed description of one bounded read; the only input to a source."""

    incident_id: str
    environment_id: str
    diagnostic_cutoff_utc: datetime
    window_start_utc: datetime
    window_end_utc: datetime
    evidence_types: tuple[EvidenceType, ...]
    service_ids: tuple[str, ...]
    limit: int
    after: TimelineKey | None = None


def _placeholders(prefix: str, count: int) -> str:
    return ", ".join(f":{prefix}_{index}" for index in range(count))


def render_timeline_sql(
    fetch: TimelineFetch,
    scope_service_ids: tuple[str, ...],
) -> tuple[str, dict[str, object]]:
    """Render one read of the incident/cutoff slice with bound values only."""
    if not 1 <= fetch.limit <= 1000:
        raise ValueError("A Gold read must stay within the fixed row cap")
    if not scope_service_ids:
        raise ValueError("A Gold read requires a non-empty service scope")

    parameters: dict[str, object] = {
        "incident_id": fetch.incident_id,
        "cutoff": fetch.diagnostic_cutoff_utc,
        "window_start": fetch.window_start_utc,
        "window_end": fetch.window_end_utc,
    }
    for index, service in enumerate(scope_service_ids):
        parameters[f"scope_service_{index}"] = service
    for index, service in enumerate(fetch.service_ids):
        parameters[f"service_{index}"] = service
    for index, evidence_type in enumerate(fetch.evidence_types):
        parameters[f"evidence_type_{index}"] = evidence_type.value

    filters = [
        "WHERE incident_id = :incident_id",
        "  AND diagnostic_cutoff_utc = CAST(:cutoff AS TIMESTAMP)",
    ]
    if fetch.evidence_types:
        filters.append(
            f"  AND evidence_type IN ({_placeholders('evidence_type', len(fetch.evidence_types))})"
        )
    if fetch.service_ids:
        filters.append(
            f"  AND service_id IN ({_placeholders('service', len(fetch.service_ids))})"
        )
    if fetch.after is not None:
        parameters.update(
            {
                "cursor_event_time_utc": fetch.after.event_time_utc,
                "cursor_evidence_type": fetch.after.evidence_type,
                "cursor_evidence_id": fetch.after.evidence_id,
                "cursor_source_version": fetch.after.source_version,
            }
        )
        filters.append(
            "  AND ("
            "event_time_utc > :cursor_event_time_utc"
            " OR (event_time_utc = :cursor_event_time_utc AND evidence_type > :cursor_evidence_type)"
            " OR (event_time_utc = :cursor_event_time_utc AND evidence_type = :cursor_evidence_type"
            " AND evidence_id > :cursor_evidence_id)"
            " OR (event_time_utc = :cursor_event_time_utc AND evidence_type = :cursor_evidence_type"
            " AND evidence_id = :cursor_evidence_id AND source_version > :cursor_source_version)"
            ")"
        )

    columns = ",\n       ".join(TIMELINE_COLUMNS)
    statement = (
        "SELECT\n       " + columns + ",\n       CASE\n"
        "         WHEN source_available_at_utc > CAST(:cutoff AS TIMESTAMP) THEN 'not_yet_available'\n"
        "         WHEN event_time_utc < CAST(:window_start AS TIMESTAMP)\n"
        "              OR event_time_utc >= CAST(:window_end AS TIMESTAMP) THEN 'out_of_window'\n"
        "         WHEN evidence_type = 'INCIDENT_EVENT' AND service_id IS NULL THEN 'eligible'\n"
        f"         WHEN service_id IS NULL OR service_id NOT IN ({_placeholders('scope_service', len(scope_service_ids))})"
        " THEN 'out_of_scope'\n"
        "         ELSE 'eligible'\n"
        "       END AS eligibility\n"
        f"FROM {GOLD_TIMELINE_TABLE}\n"
        + "\n".join(filters)
        + "\nORDER BY event_time_utc, evidence_type, evidence_id, source_version"
        + f"\nLIMIT {fetch.limit}"
    )
    return statement, parameters


SNAPSHOT_STATE_SQL = (
    "SELECT COUNT(*) AS row_count\n"
    f"FROM {GOLD_TIMELINE_TABLE}\n"
    "WHERE incident_id = :incident_id\n"
    "  AND diagnostic_cutoff_utc = CAST(:cutoff AS TIMESTAMP)"
)


def render_snapshot_identity_sql(max_rows: int) -> str:
    """Select only key and integrity hashes for a snapshot fingerprint."""
    if not 1 <= max_rows <= 1000:
        raise ValueError("Snapshot identity read must stay within the fixed row cap")
    columns = (
        "incident_id,\n       "
        "diagnostic_cutoff_utc,\n       "
        "evidence_type,\n       "
        "evidence_id,\n       "
        "source_version,\n       "
        "payload_sha256,\n       "
        "business_sha256"
    )
    return (
        "SELECT\n       " + columns + f"\nFROM {GOLD_TIMELINE_TABLE}\n"
        "WHERE incident_id = :incident_id\n"
        "  AND diagnostic_cutoff_utc = CAST(:cutoff AS TIMESTAMP)\n"
        "ORDER BY event_time_utc, evidence_type, evidence_id, source_version"
        + f"\nLIMIT {max_rows + 1}"
    )


def encode_cursor(key: TimelineKey, scope_sha256: str) -> str:
    """Issue an opaque cursor bound to one scope; it is not an offset."""
    payload = {
        "event_time_utc": format_utc(key.event_time_utc),
        "evidence_type": key.evidence_type,
        "evidence_id": key.evidence_id,
        "source_version": key.source_version,
    }
    raw = canonical_json(payload).encode("utf-8")
    token = base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
    checksum = hashlib.sha256(raw + scope_sha256.encode("utf-8")).hexdigest()[:16]
    return f"cur1_{token}.{checksum}"


def decode_cursor(value: str, scope_sha256: str) -> TimelineKey:
    """Accept only a well-formed cursor issued for the same frozen scope."""
    if not value.startswith("cur1_") or "." not in value:
        raise InvalidCursor("cursor was not issued by this adapter")
    token, checksum = value[5:].rsplit(".", 1)
    if len(checksum) != 16:
        raise InvalidCursor("cursor checksum is malformed")
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
    except (ValueError, TypeError) as error:
        raise InvalidCursor("cursor body is malformed") from error
    expected = hashlib.sha256(raw + scope_sha256.encode("utf-8")).hexdigest()[:16]
    if not hmac.compare_digest(checksum, expected):
        raise InvalidCursor("cursor does not belong to this scope")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidCursor("cursor body is unreadable") from error
    if not isinstance(payload, dict) or set(payload) != {
        "event_time_utc",
        "evidence_type",
        "evidence_id",
        "source_version",
    }:
        raise InvalidCursor("cursor body has unexpected fields")
    try:
        event_time = datetime.fromisoformat(str(payload["event_time_utc"]))
    except ValueError as error:
        raise InvalidCursor("cursor event time is invalid") from error
    if event_time.tzinfo is None or event_time.utcoffset() is None:
        raise InvalidCursor("cursor event time has no offset")
    version = payload["source_version"]
    if (
        not isinstance(payload["evidence_id"], str)
        or not isinstance(payload["evidence_type"], str)
        or not isinstance(version, int)
        or isinstance(version, bool)
        or version < 1
    ):
        raise InvalidCursor("cursor key fields are invalid")
    return TimelineKey(
        event_time_utc=event_time.astimezone(UTC),
        evidence_type=payload["evidence_type"],
        evidence_id=payload["evidence_id"],
        source_version=version,
    )


def key_from_row(row: object) -> TimelineKey:
    """Read the fixed order key from a source row without trusting extra fields."""
    mapping = cast(dict[str, object], row)
    event_time = mapping["event_time_utc"]
    version = mapping["source_version"]
    if not isinstance(event_time, datetime) or not isinstance(version, int):
        raise TypeError("source row has an invalid order key")
    return TimelineKey(
        event_time_utc=event_time,
        evidence_type=str(mapping["evidence_type"]),
        evidence_id=str(mapping["evidence_id"]),
        source_version=version,
    )
