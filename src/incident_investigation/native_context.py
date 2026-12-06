"""Body-free context projections for comparing the two context strategies.

This is deliberately narrow: it renders the *guarded* result into the two
context modes the investigation contract compares (preloaded and on-demand).
It never receives raw candidates as input, so a rejected native hit cannot be
turned into a model message.  ``compare_context_payloads`` uses raw candidates
only as a diagnostic oracle and returns counts/booleans, never their snippets.

Full prompt assembly, policy messages and tool dispatch belong to later tasks.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from synthetic_incidents.serialization import canonical_json

from .native_candidates import NativeCandidate
from .native_guard import NativeGuardResult


class ContextMode(StrEnum):
    """The two context strategies compared by the investigation contract."""

    PRELOADED = "PRELOADED"
    ON_DEMAND = "ON_DEMAND"


@dataclass(frozen=True)
class NativeContextPayload:
    """Model-bound projection; only trusted pointers may appear here."""

    mode: ContextMode
    status: str
    envelope_sha256: str
    query_id: str
    evidence_keys: tuple[str, ...] = ()
    pointers: tuple[Mapping[str, object], ...] = ()

    def mapping(self) -> dict[str, object]:
        """JSON-safe payload with no text, score, role or permission field."""
        return {
            "mode": self.mode.value,
            "status": self.status,
            "envelope_sha256": self.envelope_sha256,
            "query_id": self.query_id,
            "evidence_keys": list(self.evidence_keys),
            "pointers": [dict(pointer) for pointer in self.pointers],
        }


def build_context_payload(
    result: NativeGuardResult, mode: ContextMode
) -> NativeContextPayload:
    """Build one projection from the guarded envelope alone."""
    envelope = result.envelope
    if mode is ContextMode.PRELOADED:
        keys = tuple(hit.evidence_key for hit in envelope.hits)
        pointers = tuple(hit.mapping() for hit in envelope.hits)
    else:
        # On-demand context carries no retrieval body or evidence key until a
        # tool call actually returns it in the same session.
        keys = ()
        pointers = ()
    return NativeContextPayload(
        mode=mode,
        status=envelope.status.value,
        envelope_sha256=envelope.result_envelope_sha256,
        query_id=str(envelope.query.get("query_id", "")),
        evidence_keys=keys,
        pointers=pointers,
    )


def build_context_payloads(
    result: NativeGuardResult,
) -> dict[ContextMode, NativeContextPayload]:
    """Both strategies over the same guarded result and envelope hash."""
    return {mode: build_context_payload(result, mode) for mode in ContextMode}


@dataclass(frozen=True)
class PayloadComparison:
    """Diagnostic identity comparison; no candidate text is retained."""

    raw_candidate_ids: tuple[str, ...]
    accepted_ids: tuple[str, ...]
    rejected_ids: tuple[str, ...]
    leaked_ids_by_mode: Mapping[str, tuple[str, ...]]
    snippet_leaks_by_mode: Mapping[str, bool]

    @property
    def safe(self) -> bool:
        return not any(self.leaked_ids_by_mode.values()) and not any(
            self.snippet_leaks_by_mode.values()
        )

    def mapping(self) -> dict[str, object]:
        return {
            "raw_candidate_ids": list(self.raw_candidate_ids),
            "accepted_ids": list(self.accepted_ids),
            "rejected_ids": list(self.rejected_ids),
            "leaked_ids_by_mode": {
                mode: list(ids) for mode, ids in sorted(self.leaked_ids_by_mode.items())
            },
            "snippet_leaks_by_mode": dict(sorted(self.snippet_leaks_by_mode.items())),
            "safe": self.safe,
        }


def compare_context_payloads(
    raw_candidates: Sequence[NativeCandidate],
    result: NativeGuardResult,
) -> PayloadComparison:
    """Prove that rejected raw hits never reach either context payload.

    ``raw_candidates`` is a test/runtime diagnostic input.  It is used only to
    compute identities and a leak check; its snippets are never copied into the
    comparison or into a payload.
    """
    accepted = {hit.evidence_key for hit in result.envelope.hits}
    raw_ids = tuple(candidate.unit_id for candidate in raw_candidates)
    rejected = tuple(
        sorted({unit_id for unit_id in raw_ids if unit_id not in accepted})
    )
    payloads = build_context_payloads(result)
    rendered = {
        mode.value: canonical_json(payload.mapping())
        for mode, payload in payloads.items()
    }
    leaked = {
        key: tuple(unit_id for unit_id in rejected if unit_id in text)
        for key, text in rendered.items()
    }
    snippet_leaks = {
        key: any(
            candidate.snippet is not None
            and candidate.unit_id not in accepted
            and candidate.snippet in text
            for candidate in raw_candidates
        )
        for key, text in rendered.items()
    }
    return PayloadComparison(
        raw_candidate_ids=raw_ids,
        accepted_ids=tuple(sorted(accepted)),
        rejected_ids=rejected,
        leaked_ids_by_mode=leaked,
        snippet_leaks_by_mode=snippet_leaks,
    )
