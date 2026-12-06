"""Typed native candidate records and the read-only query boundary.

A candidate is untrusted search output.  It can propose an identity, a rank and
a snippet, but it never supplies eligibility, authority or document bytes.  The
application as-of guard resolves every candidate against the verified manifest
and byte-exact units before anything reaches a tool result or context payload.

``NativeCandidateSource`` is only an interface.  This task does not implement a
live Databricks client: a real query belongs to the separately gated runtime
step, and deterministic tests use inline fixture candidates instead.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field


class NativeRejection(StrEnum):
    """Closed per-candidate rejection reasons; no reason becomes ``EMPTY``."""

    UNKNOWN_UNIT = "UNKNOWN_UNIT"
    WRONG_SERVICE = "WRONG_SERVICE"
    WRONG_IDENTITY = "WRONG_IDENTITY"
    HASH_MISMATCH = "HASH_MISMATCH"
    STALE_MARKER = "STALE_MARKER"
    EXPIRED = "EXPIRED"
    NOT_YET_AVAILABLE = "NOT_YET_AVAILABLE"
    NOT_YET_VALID = "NOT_YET_VALID"
    FILTERED = "FILTERED"
    CONFLICT = "CONFLICT"
    BEYOND_TOP_K = "BEYOND_TOP_K"


class NativeCandidate(BaseModel):
    """One native hit as supplied by a caller, never as verified evidence."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    rank: int = Field(ge=1)
    score: int = 0
    unit_id: str = Field(min_length=1)
    document_id: str = Field(min_length=1)
    document_version: int
    manifest_version: str = Field(min_length=1)
    source_version: int
    content_sha256: str = Field(min_length=1)
    chunk_text_sha256: str = Field(min_length=1)
    byte_start: int = Field(ge=0)
    byte_end: int = Field(ge=0)
    source_available_at_utc: str = Field(min_length=1)
    valid_from_utc: str = Field(min_length=1)
    valid_to_utc: str | None = None
    service_id: str | None = None
    document_kind: str = Field(min_length=1)
    topic: str | None = None
    snapshot_sha256: str = Field(min_length=1)
    unit_config_sha256: str = Field(min_length=1)
    snippet: str | None = None

    def document_key(self) -> tuple[object, ...]:
        """The manifest business key in contract order."""
        return (
            self.document_id,
            self.document_version,
            self.manifest_version,
            self.source_version,
        )

    def identity_mapping(self) -> dict[str, object]:
        """Body-free identity for diagnostics; never a model payload."""
        return {"unit_id": self.unit_id, "document_id": self.document_id}


@dataclass(frozen=True)
class NativeQueryRequest:
    """One bounded read-only query request built by the guard.

    Only equality filters that the observed API can express are sent.  There
    is deliberately no cutoff, range predicate, free-form expression or `k`
    override here: as-of filtering happens against the pinned source after the
    query, independent of what the index happens to return.
    """

    query_text: str
    k: int
    index_fqn: str
    server_filters: Mapping[str, object]

    def mapping(self) -> dict[str, object]:
        return {
            "index_fqn": self.index_fqn,
            "k": self.k,
            "query_text": self.query_text,
            "server_filters": dict(sorted(self.server_filters.items())),
        }


class NativeCandidateSource(Protocol):
    """A read-only query surface; implementations are owned by runtime."""

    def query(self, request: NativeQueryRequest) -> Sequence[NativeCandidate]: ...
