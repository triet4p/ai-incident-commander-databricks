"""Delivery records for evidence that the runtime has actually handed over.

The retrieval adapter ranks pointers; it does not mint citations.  A runtime
that delivers a hit supplies the citation id and registers the record here.
``read_evidence_unit`` accepts only a registered unit in the same frozen scope,
so a raw hit, an expired revision or a unit from another investigation cannot
be read back into context.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal, Protocol, cast

from synthetic_incidents.retrieval_baseline import parse_utc_timestamp
from synthetic_incidents.serialization import canonical_json, format_utc

from .retrieval_evidence import (
    RetrievalEnvelope,
    RetrievalHit,
    RevisionState,
    ValidityState,
)

_CITATION = re.compile(r"cit1_[0-9a-f]{64}\Z")
_ENVELOPE = re.compile(r"env1_[0-9a-f]{64}\Z")
_HEX = re.compile(r"[0-9a-f]{64}\Z")


def citation_id_for(
    *,
    envelope_sha256: str,
    evidence_key: str,
    evidence_kind: Literal["OBSERVATION", "DOCUMENT_UNIT"],
    scope_sha256: str,
) -> str:
    """Contract citation formula, for the runtime to call at delivery time."""
    payload = {
        "envelope_sha256": envelope_sha256,
        "evidence_key": evidence_key,
        "evidence_kind": evidence_kind,
        "scope_sha256": scope_sha256,
    }
    return "cit1_" + hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class DeliveryRecord:
    """One delivered unit, its source pointer and the citation kept by runtime."""

    scope_sha256: str
    evidence_key: str
    citation_id: str
    envelope_sha256: str
    source_call_id: str
    document_key: tuple[object, ...]
    content_sha256: str
    uri: str
    byte_start: int
    byte_end: int
    chunk_text_sha256: str
    source_available_at_utc: str
    valid_from_utc: str
    valid_to_utc: str | None
    validity_state: str


def _same_content(first: DeliveryRecord, second: DeliveryRecord) -> bool:
    """Whether two records bind the same evidence bytes under the same scope.

    Provenance fields (``citation_id``, ``envelope_sha256``,
    ``source_call_id``) differ on every legitimate re-delivery: a repeat
    search mints a new call, envelope and citation for the same unit.  Only
    the content binding must agree before a re-delivery may reuse the first
    record; anything else under the same evidence key is a source conflict.
    """
    return (
        first.document_key == second.document_key
        and first.content_sha256 == second.content_sha256
        and first.uri == second.uri
        and first.byte_start == second.byte_start
        and first.byte_end == second.byte_end
        and first.chunk_text_sha256 == second.chunk_text_sha256
        and first.source_available_at_utc == second.source_available_at_utc
        and first.valid_from_utc == second.valid_from_utc
        and first.valid_to_utc == second.valid_to_utc
        and first.validity_state == second.validity_state
    )


class DeliveryRegistry(Protocol):
    """Scope-bound lookup used by the byte reader; no authority is inferred."""

    def get(self, scope_sha256: str, evidence_key: str) -> DeliveryRecord | None: ...


class InMemoryDeliveryRegistry:
    """A minimal registry a runtime can own for one investigation session."""

    def __init__(self) -> None:
        self._records: dict[tuple[str, str], DeliveryRecord] = {}

    def register(self, record: DeliveryRecord) -> None:
        if _CITATION.fullmatch(record.citation_id) is None:
            raise ValueError("citation_id is not a contract citation")
        if _ENVELOPE.fullmatch(record.envelope_sha256) is None:
            raise ValueError("envelope_sha256 is not a result envelope hash")
        if _HEX.fullmatch(record.content_sha256) is None:
            raise ValueError("content_sha256 is not a SHA-256 digest")
        if _HEX.fullmatch(record.chunk_text_sha256) is None:
            raise ValueError("chunk_text_sha256 is not a SHA-256 digest")
        key = (record.scope_sha256, record.evidence_key)
        existing = self._records.get(key)
        if existing is None:
            self._records[key] = record
        elif existing != record and not _same_content(existing, record):
            raise ValueError(
                "A different delivery already exists for this evidence key"
            )
        # Same content under new provenance (repeat search): keep the first
        # delivery so a later unit read keeps its original citation and
        # source call, per the delivery contract.  The repeat result still
        # carries its own call ID, envelope and citation to the caller.

    def get(self, scope_sha256: str, evidence_key: str) -> DeliveryRecord | None:
        return self._records.get((scope_sha256, evidence_key))


def _text(values: Mapping[str, object], name: str) -> str:
    value = values[name]
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} is missing from the delivered hit")
    return value


def _integer(values: Mapping[str, object], name: str) -> int:
    value = values[name]
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} is not an integer")
    return value


def record_from_hit(
    *,
    envelope: RetrievalEnvelope,
    hit: RetrievalHit,
    citation_id: str,
    scope_sha256: str,
) -> DeliveryRecord:
    """Build a registry record only from a hit the envelope really delivered.

    A caller cannot pass its own span, URI or hash: all source fields come from
    the ranked hit that was already verified before the envelope was built.
    """
    if scope_sha256 != envelope.scope_sha256:
        raise ValueError("The delivery scope differs from the result envelope")
    if envelope.status.value not in {"HIT", "PARTIAL"}:
        raise ValueError("Only a result with delivered hits can be registered")
    delivered = cast(list[str], envelope.projection()["evidence_keys"])
    if hit.evidence_key not in delivered:
        raise ValueError("The hit is not in the delivered envelope")
    if hit.revision_state is RevisionState.CONFLICT:
        raise ValueError("A conflicting revision cannot be delivered")
    if hit.validity_state is ValidityState.NOT_YET_VALID:
        raise ValueError("A not-yet-valid revision cannot be delivered")

    unit = hit.unit
    document = hit.document
    byte_start = _integer(unit, "byte_start")
    byte_end = _integer(unit, "byte_end")
    if byte_start < 0 or byte_end <= byte_start:
        raise ValueError("The delivered span is not a non-empty half-open range")
    valid_to = document["valid_to_utc"]
    if valid_to is not None:
        valid_to = format_utc(parse_utc_timestamp(valid_to, "valid_to_utc"))
    return DeliveryRecord(
        scope_sha256=scope_sha256,
        evidence_key=hit.evidence_key,
        citation_id=citation_id,
        envelope_sha256=envelope.result_envelope_sha256,
        source_call_id=envelope.call_id,
        document_key=hit.document_key(),
        content_sha256=_text(document, "content_sha256"),
        uri=_text(document, "uri"),
        byte_start=byte_start,
        byte_end=byte_end,
        chunk_text_sha256=_text(unit, "chunk_text_sha256"),
        source_available_at_utc=format_utc(
            parse_utc_timestamp(document["source_available_at_utc"], "availability")
        ),
        valid_from_utc=format_utc(
            parse_utc_timestamp(document["valid_from_utc"], "valid_from")
        ),
        valid_to_utc=valid_to,
        validity_state=hit.validity_state.value,
    )
