"""Common tool-result envelope and its stable projection hash.

The projection is intentionally small: it excludes observation text, timing and
usage.  A later runtime mints citations from this envelope hash, so changing a
count or an evidence key changes the citation while re-reading the same row does
not.  No field here grants authority or carries an evaluation label.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum

from synthetic_incidents.serialization import canonical_json

from .evidence import TimelineObservation

CONTRACT_VERSION = "investigation-contract-v1"
TOOL_NAME = "read_incident_timeline"
TOOL_VERSION = "timeline-v1"


class ToolStatus(StrEnum):
    HIT = "HIT"
    EMPTY = "EMPTY"
    PARTIAL = "PARTIAL"
    ERROR = "ERROR"


class ReasonCode(StrEnum):
    """Closed contract reason codes shared by both read-only tool families."""

    # Retrieval-specific members of the same contract enum.  They are added
    # here so both read-only tools share one closed status/reason vocabulary.
    NO_ELIGIBLE_DOCUMENTS = "NO_ELIGIBLE_DOCUMENTS"
    ALL_FILTERED_OUT = "ALL_FILTERED_OUT"
    NO_MATCH = "NO_MATCH"
    DOCUMENT_UNVERIFIED = "DOCUMENT_UNVERIFIED"
    REVISION_CONFLICT = "REVISION_CONFLICT"
    COVERAGE_UNPROVEN = "COVERAGE_UNPROVEN"
    SNAPSHOT_DUPLICATE_KEY = "SNAPSHOT_DUPLICATE_KEY"
    SNAPSHOT_PROVENANCE_INVALID = "SNAPSHOT_PROVENANCE_INVALID"
    SNAPSHOT_SCHEMA_INVALID = "SNAPSHOT_SCHEMA_INVALID"
    PARTIAL_PUBLICATION = "PARTIAL_PUBLICATION"
    SNAPSHOT_EMPTY = "SNAPSHOT_EMPTY"
    SNAPSHOT_NOT_FOUND = "SNAPSHOT_NOT_FOUND"
    SNAPSHOT_KIND_NOT_ALLOWED = "SNAPSHOT_KIND_NOT_ALLOWED"
    SNAPSHOT_REVISION_MISMATCH = "SNAPSHOT_REVISION_MISMATCH"
    URI_OUT_OF_SCOPE = "URI_OUT_OF_SCOPE"
    URI_MISMATCH = "URI_MISMATCH"
    SCOPE_INVALID = "SCOPE_INVALID"
    ENGINE_FAILURE = "ENGINE_FAILURE"
    HASH_MISMATCH = "HASH_MISMATCH"
    CITATION_UNKNOWN = "CITATION_UNKNOWN"
    CITATION_OUT_OF_SCOPE = "CITATION_OUT_OF_SCOPE"
    NATIVE_GUARD_FAILED = "NATIVE_GUARD_FAILED"
    SNAPSHOT_NOT_PUBLISHED = "SNAPSHOT_NOT_PUBLISHED"
    NO_OBSERVATIONS_IN_WINDOW = "NO_OBSERVATIONS_IN_WINDOW"
    SNAPSHOT_DRIFT = "SNAPSHOT_DRIFT"
    READ_FAILED = "READ_FAILED"
    SCOPE_DENIED = "SCOPE_DENIED"
    ARGS_INVALID = "ARGS_INVALID"
    TIMEOUT = "TIMEOUT"
    TOOL_NOT_ALLOWED = "TOOL_NOT_ALLOWED"
    BUDGET_EXHAUSTED = "BUDGET_EXHAUSTED"


@dataclass(frozen=True)
class Counts:
    """Separate delivered rows from filtered rows and from observed gaps."""

    requested: int
    returned: int
    by_evidence_type: Mapping[str, int]
    excluded: Mapping[str, int]
    gaps: tuple[str, ...]

    def to_mapping(self) -> dict[str, object]:
        return {
            "requested": self.requested,
            "returned": self.returned,
            "by_evidence_type": dict(sorted(self.by_evidence_type.items())),
            "excluded": dict(sorted(self.excluded.items())),
            "gaps": list(self.gaps),
        }


@dataclass(frozen=True)
class Limits:
    """Caps actually applied to this call; recorded, never negotiated by a model."""

    page_size: int
    max_rows_per_call: int
    selected_columns: int
    lookahead_rows: int
    cursor_issued: bool

    def to_mapping(self) -> dict[str, object]:
        return {
            "page_size": self.page_size,
            "max_rows_per_call": self.max_rows_per_call,
            "selected_columns": self.selected_columns,
            "lookahead_rows": self.lookahead_rows,
            "cursor_issued": self.cursor_issued,
        }


@dataclass(frozen=True)
class TimelineEnvelope:
    """A single tool result bound to one call and one frozen scope."""

    call_id: str
    scope_sha256: str
    as_of_utc: str
    created_at_utc: str
    status: ToolStatus
    reason_codes: tuple[ReasonCode, ...]
    counts: Counts
    limits: Limits
    snapshot_state: str
    evidence: tuple[TimelineObservation, ...] = ()
    contract_version: str = CONTRACT_VERSION
    tool_name: str = TOOL_NAME
    tool_version: str = TOOL_VERSION
    next_cursor: str | None = None
    error_class: str | None = None
    usage: Mapping[str, int] | None = None

    def projection(self) -> dict[str, object]:
        """The exact fields hashed into ``result_envelope_sha256``."""
        return {
            "call_id": self.call_id,
            "counts": self.counts.to_mapping(),
            "evidence_keys": [item.evidence_key for item in self.evidence],
            "reason_codes": [code.value for code in self.reason_codes],
            "scope_sha256": self.scope_sha256,
            "status": self.status.value,
            "tool_name": self.tool_name,
            "tool_version": self.tool_version,
        }

    @property
    def result_envelope_sha256(self) -> str:
        return (
            "env1_"
            + hashlib.sha256(
                canonical_json(self.projection()).encode("utf-8")
            ).hexdigest()
        )

    def to_mapping(self) -> dict[str, object]:
        """Full tool result; evidence stays data and never becomes a system message."""
        return {
            "contract_version": self.contract_version,
            "call_id": self.call_id,
            "tool_name": self.tool_name,
            "tool_version": self.tool_version,
            "scope_sha256": self.scope_sha256,
            "as_of_utc": self.as_of_utc,
            "created_at_utc": self.created_at_utc,
            "status": self.status.value,
            "reason_codes": [code.value for code in self.reason_codes],
            "counts": self.counts.to_mapping(),
            "evidence": [item.mapping() for item in self.evidence],
            "limits": self.limits.to_mapping(),
            "snapshot_state": self.snapshot_state,
            "next_cursor": self.next_cursor,
            "error_class": self.error_class,
            "usage": dict(self.usage) if self.usage is not None else None,
            "result_envelope_sha256": self.result_envelope_sha256,
        }
