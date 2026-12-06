"""Body-free retrieval results bound to a frozen scope and one tool call.

A hit is a pointer, not a permission and not an instruction: it carries the
manifest identity, revision, unit span and hashes, but never document text.
The projection hash follows the investigation contract, so a runtime can mint
one citation per delivered evidence key without treating a ranked snippet as
authoritative.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import cast

from synthetic_incidents.serialization import canonical_json

from .envelope import CONTRACT_VERSION, ReasonCode, ToolStatus

SEARCH_TOOL_NAME = "search_evidence"
SEARCH_TOOL_VERSION = "search-v1"
READ_TOOL_NAME = "read_evidence_unit"
READ_TOOL_VERSION = "unit-read-v1"


class ValidityState(StrEnum):
    """Validity at the frozen cutoff; ``HISTORICAL`` needs explicit policy."""

    CURRENT = "CURRENT"
    EXPIRED = "EXPIRED"
    NOT_YET_VALID = "NOT_YET_VALID"


class RevisionState(StrEnum):
    """Revision identity; conflicting candidates are never citable."""

    CLEAN = "CLEAN"
    HISTORICAL = "HISTORICAL"
    CONFLICT = "REVISION_CONFLICT"


def _as_text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise TypeError(f"{label} must be a non-empty string")
    return value


def _as_int(value: object, label: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{label} must be an integer")
    return value


@dataclass(frozen=True)
class RetrievalHit:
    """One eligible, byte-verified unit returned by the local ranking pass."""

    rank: int
    score: int
    score_kind: str
    score_comparability: str
    document: Mapping[str, object]
    unit: Mapping[str, object]
    validity_state: ValidityState
    revision_state: RevisionState

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> RetrievalHit:
        """Read one S03 hit; no field is accepted as authority for eligibility."""
        validity = _as_text(str(raw["validity_state"]), "validity_state")
        revision = _as_text(str(raw["revision_state"]), "revision_state")
        return cls(
            rank=_as_int(raw["rank"], "rank"),
            score=_as_int(raw["score"], "score"),
            score_kind=_as_text(str(raw["score_kind"]), "score_kind"),
            score_comparability=_as_text(
                str(raw["score_comparability"]), "score_comparability"
            ),
            document=cast(Mapping[str, object], raw["document"]),
            unit=cast(Mapping[str, object], raw["unit"]),
            validity_state=ValidityState(validity),
            revision_state=RevisionState(revision),
        )

    @property
    def evidence_key(self) -> str:
        return _as_text(self.unit["unit_id"], "unit_id")

    @property
    def document_id(self) -> str:
        return _as_text(self.document["document_id"], "document_id")

    def document_key(self) -> tuple[object, ...]:
        """The manifest business key in contract order."""
        return tuple(
            self.document[name]
            for name in (
                "document_id",
                "document_version",
                "manifest_version",
                "source_version",
            )
        )

    def revision_key(self) -> tuple[object, ...]:
        return (
            self.document_id,
            self.document["document_version"],
            self.document["manifest_version"],
            self.document["content_sha256"],
        )

    def mapping(self) -> dict[str, object]:
        """JSON-safe hit without a snippet or any control-channel field."""
        return {
            "rank": self.rank,
            "score": self.score,
            "score_kind": self.score_kind,
            "score_comparability": self.score_comparability,
            "document": dict(self.document),
            "unit": dict(self.unit),
            "validity_state": self.validity_state.value,
            "revision_state": self.revision_state.value,
        }


@dataclass(frozen=True)
class RetrievalCounts:
    """Counts that distinguish no match, over-filtering, conflict and error."""

    k: int
    candidates_before_as_of: int
    manifest_rows: int
    verified_documents: int
    available_documents: int
    eligible_documents: int
    eligible_units: int
    matched_units: int
    returned: int
    excluded: Mapping[str, int]
    coverage_complete: bool

    def to_mapping(self) -> dict[str, object]:
        return {
            "k": self.k,
            "candidates_before_as_of": self.candidates_before_as_of,
            "manifest_rows": self.manifest_rows,
            "verified_documents": self.verified_documents,
            "available_documents": self.available_documents,
            "eligible_documents": self.eligible_documents,
            "eligible_units": self.eligible_units,
            "matched_units": self.matched_units,
            "returned": self.returned,
            "excluded": dict(sorted(self.excluded.items())),
            "coverage_complete": self.coverage_complete,
        }


@dataclass(frozen=True)
class RetrievalLimits:
    """Caps applied before source reads; the model cannot negotiate them."""

    max_search_k: int
    max_unit_bytes: int
    requested_k: int
    engine_kind: str

    def to_mapping(self) -> dict[str, object]:
        return {
            "max_search_k": self.max_search_k,
            "max_unit_bytes": self.max_unit_bytes,
            "requested_k": self.requested_k,
            "engine_kind": self.engine_kind,
        }


@dataclass(frozen=True)
class RetrievalEnvelope:
    """The single tool result delivered for one ``search_evidence`` call."""

    call_id: str
    scope_sha256: str
    as_of_utc: str
    created_at_utc: str
    status: ToolStatus
    reason_codes: tuple[ReasonCode, ...]
    counts: RetrievalCounts
    limits: RetrievalLimits
    snapshot: Mapping[str, object]
    query: Mapping[str, object]
    unit_config: Mapping[str, object]
    ranking_config_sha256: str
    validity_policy: str
    native_retrieval: bool
    hits: tuple[RetrievalHit, ...] = ()
    error_class: str | None = None
    usage: Mapping[str, int] | None = None
    contract_version: str = CONTRACT_VERSION
    tool_name: str = SEARCH_TOOL_NAME
    tool_version: str = SEARCH_TOOL_VERSION

    def projection(self) -> dict[str, object]:
        """Exactly the fields hashed into ``result_envelope_sha256``."""
        return {
            "call_id": self.call_id,
            "counts": self.counts.to_mapping(),
            "evidence_keys": [item.evidence_key for item in self.hits],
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
            "hits": [item.mapping() for item in self.hits],
            "limits": self.limits.to_mapping(),
            "snapshot": dict(self.snapshot),
            "query": dict(self.query),
            "validity_policy": self.validity_policy,
            "unit_config": dict(self.unit_config),
            "ranking_config_sha256": self.ranking_config_sha256,
            "native_retrieval": self.native_retrieval,
            "error_class": self.error_class,
            "usage": dict(self.usage) if self.usage is not None else None,
            "result_envelope_sha256": self.result_envelope_sha256,
        }


@dataclass(frozen=True)
class UnitReadEnvelope:
    """One verified byte span; the original citation is kept, never re-minted."""

    call_id: str
    scope_sha256: str
    as_of_utc: str
    created_at_utc: str
    status: ToolStatus
    reason_codes: tuple[ReasonCode, ...]
    unit_id: str
    citation_id: str | None
    source_call_id: str | None
    text: str | None
    content_sha256: str | None
    chunk_text_sha256: str | None
    byte_start: int
    byte_end: int
    bytes_returned: int
    truncated: bool
    error_class: str | None = None
    contract_version: str = CONTRACT_VERSION
    tool_name: str = READ_TOOL_NAME
    tool_version: str = READ_TOOL_VERSION

    def projection(self) -> dict[str, object]:
        return {
            "call_id": self.call_id,
            "counts": {
                "bytes_returned": self.bytes_returned,
            },
            "evidence_keys": [self.unit_id] if self.text is not None else [],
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
            "unit_id": self.unit_id,
            "citation_id": self.citation_id,
            "source_call_id": self.source_call_id,
            "text": self.text,
            "content_sha256": self.content_sha256,
            "chunk_text_sha256": self.chunk_text_sha256,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "bytes_returned": self.bytes_returned,
            "truncated": self.truncated,
            "error_class": self.error_class,
            "result_envelope_sha256": self.result_envelope_sha256,
        }


def ordered_reasons(codes: Iterable[ReasonCode]) -> tuple[ReasonCode, ...]:
    """Stable reason order: source integrity first, then eligibility details."""
    priority = (
        ReasonCode.SNAPSHOT_DRIFT,
        ReasonCode.NATIVE_GUARD_FAILED,
        ReasonCode.REVISION_CONFLICT,
        ReasonCode.DOCUMENT_UNVERIFIED,
        ReasonCode.COVERAGE_UNPROVEN,
        ReasonCode.NO_ELIGIBLE_DOCUMENTS,
        ReasonCode.ALL_FILTERED_OUT,
        ReasonCode.NO_MATCH,
    )
    present = set(codes)
    return tuple(code for code in priority if code in present)
