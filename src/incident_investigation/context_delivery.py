"""Strategy-tagged delivery records for an in-memory investigation session.

Both context strategies use the same dispatcher, the same envelope schema and
the same ceilings.  A record is created only after a call has really been
dispatched; only a gated-in ``HIT`` envelope can contribute citable evidence.
The ledger is owned by one session instance, so starting a new session never
inherits evidence, citations or call identities from an earlier investigation.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from .envelope import ToolStatus
from .native_context import ContextMode
from .run_budget import RunBudget

_CITATION = re.compile(r"cit1_[0-9a-f]{64}\Z")
_ENVELOPE = re.compile(r"env1_[0-9a-f]{64}\Z")
_SCOPE = re.compile(r"sc1_[0-9a-f]{64}\Z")
_STATUSES = frozenset({"HIT", "EMPTY", "PARTIAL", "ERROR"})


class DeliveryRejected(ValueError):
    """A fixed label for a result that cannot enter this session's ledger."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class ContextCaps:
    """Ceilings shared by preloaded and on-demand delivery in one run."""

    max_rounds: int
    max_tool_calls: int
    max_payload_bytes: int

    @classmethod
    def from_budget(cls, budget: RunBudget) -> ContextCaps:
        return cls(
            max_rounds=budget.max_rounds,
            max_tool_calls=budget.max_tool_calls,
            max_payload_bytes=budget.max_payload_bytes,
        )

    def mapping(self) -> dict[str, object]:
        """Body-free projection for a trace or a strategy comparison."""
        return {
            "max_rounds": self.max_rounds,
            "max_tool_calls": self.max_tool_calls,
            "max_payload_bytes": self.max_payload_bytes,
        }


class DeliveredResult(Protocol):
    """The paired fields a delivery record needs; no authority is inferred."""

    @property
    def call_id(self) -> str: ...

    @property
    def tool_name(self) -> str: ...

    @property
    def status(self) -> ToolStatus: ...

    @property
    def envelope(self) -> Mapping[str, object]: ...

    @property
    def evidence_keys(self) -> tuple[str, ...]: ...

    @property
    def citations(self) -> Mapping[str, str]: ...

    @property
    def gated_in(self) -> bool: ...

    @property
    def payload_bytes(self) -> int: ...


@dataclass(frozen=True)
class ContextDelivery:
    """One delivered envelope with its strategy, provenance and applied caps."""

    session_id: str
    turn_index: int
    strategy: ContextMode
    scope_sha256: str
    as_of_utc: str
    call_id: str
    tool_name: str
    status: str
    envelope_sha256: str
    evidence_keys: tuple[str, ...]
    citations: tuple[tuple[str, str], ...]
    delivered: bool
    payload_bytes: int
    caps: ContextCaps
    limits_applied: Mapping[str, object]

    def __post_init__(self) -> None:
        if not self.session_id.strip():
            raise DeliveryRejected("SESSION_ID_INVALID")
        if self.turn_index < 0:
            raise DeliveryRejected("TURN_INDEX_INVALID")
        if _SCOPE.fullmatch(self.scope_sha256) is None:
            raise DeliveryRejected("SCOPE_INVALID")
        if _ENVELOPE.fullmatch(self.envelope_sha256) is None:
            raise DeliveryRejected("ENVELOPE_INVALID")
        if self.status not in _STATUSES:
            raise DeliveryRejected("STATUS_INVALID")
        if not self.as_of_utc.strip() or not self.call_id.strip():
            raise DeliveryRejected("PROVENANCE_INVALID")
        seen: set[str] = set()
        for evidence_key, citation in self.citations:
            if evidence_key in seen or evidence_key not in self.evidence_keys:
                raise DeliveryRejected("EVIDENCE_KEY_INVALID")
            seen.add(evidence_key)
            if _CITATION.fullmatch(citation) is None:
                raise DeliveryRejected("CITATION_INVALID")
        if not self.citable and self.citations:
            raise DeliveryRejected("UNVERIFIED_CITATION")

    @property
    def citable(self) -> bool:
        """Only a delivered, verified hit contributes facts to an answer."""
        return (
            self.delivered
            and self.status == "HIT"
            and bool(self.evidence_keys)
            and _ENVELOPE.fullmatch(self.envelope_sha256) is not None
        )

    def citation_for(self, evidence_key: str) -> str | None:
        """Return a citation only when this delivery really granted it."""
        if not self.citable:
            return None
        for key, citation in self.citations:
            if key == evidence_key:
                return citation
        return None

    def mapping(self) -> dict[str, object]:
        """Body-free trace projection: ids, counts, provenance and caps only."""
        return {
            "session_id": self.session_id,
            "turn_index": self.turn_index,
            "strategy": self.strategy.value,
            "scope_sha256": self.scope_sha256,
            "as_of_utc": self.as_of_utc,
            "call_id": self.call_id,
            "tool_name": self.tool_name,
            "status": self.status,
            "envelope_sha256": self.envelope_sha256,
            "evidence_keys": list(self.evidence_keys),
            "citations": [
                {"evidence_key": key, "citation_id": citation}
                for key, citation in self.citations
            ],
            "delivered": self.delivered,
            "citable": self.citable,
            "payload_bytes": self.payload_bytes,
            "caps": self.caps.mapping(),
            "limits_applied": dict(self.limits_applied),
        }


class DeliveryLedger:
    """Session-local history of deliveries; never a global or persistent store."""

    def __init__(
        self, *, session_id: str, scope_sha256: str, caps: ContextCaps
    ) -> None:
        if not session_id.strip():
            raise DeliveryRejected("SESSION_ID_INVALID")
        if _SCOPE.fullmatch(scope_sha256) is None:
            raise DeliveryRejected("SCOPE_INVALID")
        self._session_id = session_id
        self._scope_sha256 = scope_sha256
        self._caps = caps
        self._records: list[ContextDelivery] = []
        self._by_citation: dict[str, ContextDelivery] = {}

    @property
    def records(self) -> tuple[ContextDelivery, ...]:
        return tuple(self._records)

    def eligible(self) -> tuple[ContextDelivery, ...]:
        """Verified deliveries that a later turn in this session may reuse."""
        return tuple(record for record in self._records if record.citable)

    def for_citation(self, citation_id: str) -> ContextDelivery | None:
        """Resolve a reuse request; an alien or unverified citation is absent."""
        record = self._by_citation.get(citation_id)
        return record if record is not None and record.citable else None

    def record(
        self,
        result: DeliveredResult,
        *,
        strategy: ContextMode,
        turn_index: int,
        delivered_call_ids: frozenset[str],
    ) -> ContextDelivery:
        """Record one dispatched result; no result object is copied or rewritten."""
        envelope = result.envelope
        if envelope.get("scope_sha256") != self._scope_sha256:
            raise DeliveryRejected("SCOPE_MISMATCH")
        if envelope.get("contract_version") is None:
            raise DeliveryRejected("CONTRACT_INVALID")
        envelope_sha = envelope.get("result_envelope_sha256")
        if not isinstance(envelope_sha, str):
            raise DeliveryRejected("ENVELOPE_INVALID")
        as_of = envelope.get("as_of_utc")
        if not isinstance(as_of, str):
            raise DeliveryRejected("PROVENANCE_INVALID")
        limits = envelope.get("limits")
        limits_applied = dict(limits) if isinstance(limits, Mapping) else {}
        citable = (
            result.call_id in delivered_call_ids
            and result.status is ToolStatus.HIT
            and bool(result.evidence_keys)
        )
        if citable and result.payload_bytes > self._caps.max_payload_bytes:
            raise DeliveryRejected("PAYLOAD_LIMIT")
        citations = tuple(sorted(result.citations.items())) if citable else ()
        delivery = ContextDelivery(
            session_id=self._session_id,
            turn_index=turn_index,
            strategy=strategy,
            scope_sha256=self._scope_sha256,
            as_of_utc=as_of,
            call_id=result.call_id,
            tool_name=result.tool_name,
            status=result.status.value,
            envelope_sha256=envelope_sha,
            evidence_keys=tuple(result.evidence_keys),
            citations=citations,
            delivered=result.call_id in delivered_call_ids,
            payload_bytes=result.payload_bytes,
            caps=self._caps,
            limits_applied=limits_applied,
        )
        self._records.append(delivery)
        for _, citation in citations:
            self._by_citation[citation] = delivery
        return delivery

    def mapping(self) -> dict[str, object]:
        return {"records": [record.mapping() for record in self._records]}
