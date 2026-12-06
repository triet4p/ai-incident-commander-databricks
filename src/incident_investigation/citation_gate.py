"""Citation gate for the final answer of one investigation run.

A citation is usable only if the runtime actually delivered the envelope that
minted it in this frozen scope.  This module builds the grant map from paired
tool results and checks the answer's claims before publication.  It never
rewrites a claim into a fact: a rejected answer is an explicit stop, and only
the finding codes are returned for the trace.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal, Protocol

from .envelope import CONTRACT_VERSION, ReasonCode, ToolStatus


class DeliveredResult(Protocol):
    """The paired fields the gate needs; no dispatch authority is implied."""

    @property
    def call_id(self) -> str: ...

    @property
    def tool_name(self) -> str: ...

    @property
    def status(self) -> ToolStatus: ...

    @property
    def reason_codes(self) -> tuple[str, ...]: ...

    @property
    def envelope(self) -> Mapping[str, object]: ...

    @property
    def evidence_keys(self) -> tuple[str, ...]: ...

    @property
    def citations(self) -> Mapping[str, str]: ...


_CITATION = re.compile(r"cit1_[0-9a-f]{64}\Z")
_ENVELOPE_PREFIX = "env1_"

Section = Literal["OBSERVED", "TIMELINE", "HYPOTHESIS", "GAP", "NEXT_READ"]
FACT_SECTIONS = frozenset({"OBSERVED", "TIMELINE"})


@dataclass(frozen=True)
class Claim:
    """One answer statement and the citations its author attaches to it.

    ``scope_sha256`` is untrusted metadata from the model side.  If it names a
    different investigation, the gate rejects the claim rather than trying to
    reinterpret the citation in the current scope.
    """

    text: str
    citations: tuple[str, ...] = ()
    scope_sha256: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.text, str) or not self.text.strip():
            raise ValueError("claim text must be a non-empty string")
        object.__setattr__(self, "citations", tuple(self.citations))
        if any(not isinstance(value, str) for value in self.citations):
            raise TypeError("citations must be strings")


@dataclass(frozen=True)
class FinalAnswer:
    """The five contract output sections; facts live only in the first two."""

    observed: tuple[Claim, ...] = ()
    timeline: tuple[Claim, ...] = ()
    hypotheses: tuple[Claim, ...] = ()
    gaps: tuple[Claim, ...] = ()
    next_reads: tuple[Claim, ...] = ()

    def __post_init__(self) -> None:
        for name in ("observed", "timeline", "hypotheses", "gaps", "next_reads"):
            object.__setattr__(self, name, tuple(getattr(self, name)))

    def claims(self) -> tuple[tuple[Section, Claim], ...]:
        """Yield section-tagged claims in a stable order for the gate."""
        result: list[tuple[Section, Claim]] = []
        sections: tuple[tuple[Section, tuple[Claim, ...]], ...] = (
            ("OBSERVED", self.observed),
            ("TIMELINE", self.timeline),
            ("HYPOTHESIS", self.hypotheses),
            ("GAP", self.gaps),
            ("NEXT_READ", self.next_reads),
        )
        for section, claims in sections:
            result.extend((section, claim) for claim in claims)
        return tuple(result)


@dataclass(frozen=True)
class GrantedEvidence:
    """One citation the runtime really minted and delivered in this run."""

    citation_id: str
    evidence_key: str
    call_id: str
    envelope_sha256: str
    scope_sha256: str
    tool_name: str


@dataclass(frozen=True)
class CitationFinding:
    """A rejected claim/citation, with a fixed detail code and no claim text."""

    section: Section
    claim_index: int
    citation_id: str | None
    reason: ReasonCode
    detail: str


@dataclass(frozen=True)
class CitationCheck:
    """Gate outcome; ungranted citations never reach the published answer."""

    passed: bool
    grants: Mapping[str, GrantedEvidence]
    findings: tuple[CitationFinding, ...] = ()


def build_grants(
    *,
    scope_sha256: str,
    results: Sequence[DeliveredResult],
    delivered_call_ids: frozenset[str],
) -> dict[str, GrantedEvidence]:
    """Collect citations from delivered, citable envelopes only.

    A result can be paired but not delivered: a payload or timeout stop can
    end the run after the read and before the next model step.  Such a result
    grants nothing, even though its envelope remains available for the trace.
    """
    grants: dict[str, GrantedEvidence] = {}
    for result in results:
        if result.call_id not in delivered_call_ids:
            continue
        if result.status is not ToolStatus.HIT:
            continue
        envelope = result.envelope
        if (
            envelope.get("scope_sha256") != scope_sha256
            or envelope.get("contract_version") != CONTRACT_VERSION
        ):
            continue
        envelope_sha = envelope.get("result_envelope_sha256")
        if not isinstance(envelope_sha, str) or not envelope_sha.startswith(
            _ENVELOPE_PREFIX
        ):
            continue
        for evidence_key, citation_id in result.citations.items():
            if evidence_key not in result.evidence_keys:
                continue
            grants[citation_id] = GrantedEvidence(
                citation_id=citation_id,
                evidence_key=evidence_key,
                call_id=result.call_id,
                envelope_sha256=envelope_sha,
                scope_sha256=scope_sha256,
                tool_name=result.tool_name,
            )
    return grants


def check_answer(
    *,
    scope_sha256: str,
    results: Sequence[DeliveredResult],
    delivered_call_ids: frozenset[str],
    answer: FinalAnswer,
) -> CitationCheck:
    """Reject an answer whose facts lack a grant or whose citations are alien."""
    grants = build_grants(
        scope_sha256=scope_sha256,
        results=results,
        delivered_call_ids=delivered_call_ids,
    )
    findings: list[CitationFinding] = []
    for claim_index, (section, claim) in enumerate(answer.claims()):
        if claim.scope_sha256 is not None and claim.scope_sha256 != scope_sha256:
            findings.append(
                CitationFinding(
                    section=section,
                    claim_index=claim_index,
                    citation_id=None,
                    reason=ReasonCode.CITATION_OUT_OF_SCOPE,
                    detail="CLAIM_SCOPE_MISMATCH",
                )
            )
        if section in FACT_SECTIONS and not claim.citations:
            findings.append(
                CitationFinding(
                    section=section,
                    claim_index=claim_index,
                    citation_id=None,
                    reason=ReasonCode.CITATION_UNKNOWN,
                    detail="MISSING_CITATION",
                )
            )
        for citation in claim.citations:
            grant = grants.get(citation)
            well_formed = _CITATION.fullmatch(citation) is not None
            if grant is None or not well_formed or grant.scope_sha256 != scope_sha256:
                # Only contract-shaped identifiers are echoed into a trace;
                # arbitrary model text is reduced to a fixed detail code.
                findings.append(
                    CitationFinding(
                        section=section,
                        claim_index=claim_index,
                        citation_id=citation if well_formed else None,
                        reason=ReasonCode.CITATION_UNKNOWN,
                        detail=(
                            "UNGRANTED_CITATION"
                            if well_formed
                            else "MALFORMED_CITATION"
                        ),
                    )
                )
    return CitationCheck(
        passed=not findings,
        grants=grants,
        findings=tuple(findings),
    )
