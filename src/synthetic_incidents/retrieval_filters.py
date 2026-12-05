"""Decide which verified evidence units may enter ranking at a cutoff.

Eligibility is resolved once from the verified snapshot: availability, the
half-open validity interval and the declared scope filters run before any unit
is scored, and a filter never adds score or widens scope when results are few.
A separate post-ranking simulation removes hits from an already ranked result;
it is a local demonstration of the fewer-than-k and recall impact of a late
filter, not evidence that any native search service supports or applies it.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from .corpus_contracts import RETRIEVAL_DOCUMENT_KINDS
from .retrieval_baseline import (
    Eligibility,
    QueryScope,
    parse_utc_timestamp,
    select_eligible_documents,
)
from .retrieval_chunking import ChunkConfig, ChunkIndex, run_chunk_search
from .retrieval_metadata import MetadataIndex, attach_chunk_metadata
from .retrieval_snapshot import VerifiedSnapshot

FILTER_CONTRACT_VERSION = "retrieval-filters-v1"
PRE_RANKING_STAGE = "PRE_RANKING"
POST_RANKING_STAGE = "POST_RANKING_SIMULATION"
NATIVE_CAPABILITY_CLAIM = "NOT_VERIFIED"
BACKFILL_ENABLED = False
POSTFILTER_RECALL_NOTE = (
    "A filter applied after ranking can remove hits and return fewer than k "
    "without backfilling lower-ranked eligible units, so recall can fall. This "
    "is a local simulation and does not verify native search filtering."
)

_DOCUMENT_KEY_FIELDS = (
    "document_id",
    "document_version",
    "manifest_version",
    "source_version",
)


class FilterError(RuntimeError):
    """A filter guard failed; the message never contains document text."""

    def __init__(self, reason_code: str, stage: str, message: str) -> None:
        self.reason_code = reason_code
        self.stage = stage
        super().__init__(message)


def _invalid(reason_code: str, message: str) -> FilterError:
    return FilterError(reason_code, "FILTER", message)


def _require_scope(scope: object) -> QueryScope:
    if not isinstance(scope, QueryScope):
        raise _invalid("SCOPE_INVALID", "A normalized QueryScope is required")
    return scope


@dataclass(frozen=True)
class FilterOutcome:
    """The eligible candidate set and its body-free accounting before ranking."""

    scope: QueryScope
    eligibility: Eligibility
    counts: Mapping[str, object]
    reason_codes: tuple[str, ...]
    status: str

    @property
    def eligible_keys(self) -> frozenset[tuple[object, ...]]:
        return frozenset(
            candidate.document.document_key for candidate in self.eligibility.documents
        )


def filter_candidates(snapshot: VerifiedSnapshot, scope: QueryScope) -> FilterOutcome:
    """Resolve availability, validity and scope filters in contract order.

    This is the same eligibility decision used by document and chunk search,
    surfaced here so a pre-ranking filter step can be inspected and compared
    without changing score, granularity or metadata.
    """
    checked_scope = _require_scope(scope)
    if not isinstance(snapshot, VerifiedSnapshot):
        raise FilterError("ENGINE_FAILURE", "FILTER", "A verified snapshot is required")
    eligibility = select_eligible_documents(snapshot, checked_scope)
    excluded = dict(eligibility.excluded)

    if eligibility.available_documents == 0:
        reason_codes: tuple[str, ...] = ("NO_ELIGIBLE_DOCUMENTS",)
    elif not eligibility.documents and excluded["FILTERED"]:
        reason_codes = ("ALL_FILTERED_OUT",)
    else:
        reason_codes = ()

    counts = {
        "manifest_rows": len(snapshot.documents) + len(snapshot.unverified),
        "verified_documents": len(snapshot.documents),
        "unverified_documents": len(snapshot.unverified),
        "available_documents": eligibility.available_documents,
        "valid_documents": eligibility.valid_documents,
        "historical_included": eligibility.historical_included,
        "eligible_documents": len(eligibility.documents),
        "excluded": excluded,
    }
    return FilterOutcome(
        scope=checked_scope,
        eligibility=eligibility,
        counts=MappingProxyType(counts),
        reason_codes=reason_codes,
        status="EMPTY" if reason_codes else "READY",
    )


def _hit_document(hit: object) -> Mapping[str, object]:
    if not isinstance(hit, Mapping):
        raise _invalid("FILTER_LEAK", "A hit must be a record")
    document = hit.get("document")
    if not isinstance(document, Mapping):
        raise _invalid("FILTER_LEAK", "A hit has no document identity")
    return document


def _hit_key(hit: object) -> tuple[object, ...]:
    document = _hit_document(hit)
    try:
        return tuple(document[name] for name in _DOCUMENT_KEY_FIELDS)
    except KeyError as error:
        raise _invalid("FILTER_LEAK", "A hit has an incomplete document key") from error


def _check_pre_ranking_hits(
    envelope: Mapping[str, object], outcome: FilterOutcome
) -> None:
    """Refuse an envelope whose ranked hits were not in the eligible set."""
    hits = envelope.get("hits")
    if not isinstance(hits, Sequence) or isinstance(hits, (str, bytes)):
        raise _invalid("FILTER_LEAK", "The search result has no hit list")
    states = {
        candidate.document.document_key: (
            candidate.validity_state,
            candidate.revision_state,
        )
        for candidate in outcome.eligibility.documents
    }
    for hit in hits:
        expected = states.get(_hit_key(hit))
        if (
            expected is None
            or (hit["validity_state"], hit["revision_state"]) != expected
        ):
            raise _invalid("FILTER_LEAK", "A ranked hit was not eligible")


def _merge_reason_codes(*groups: Sequence[str]) -> list[str]:
    merged: list[str] = []
    for group in groups:
        for code in group:
            if code not in merged:
                merged.append(code)
    return merged


def run_filtered_chunk_search(
    snapshot: VerifiedSnapshot,
    scope: QueryScope,
    config: ChunkConfig,
    *,
    run_id: str,
    index: ChunkIndex | None = None,
    metadata: MetadataIndex | None = None,
    case_id: str | None = None,
    created_at_utc: str | None = None,
) -> dict[str, object]:
    """Rank only eligible chunks, then attach optional body-free metadata.

    The filter decision is recorded separately from the ranking envelope so a
    comparison can show which candidates were removed without treating raw
    scores as comparable across engines or configurations.
    """
    checked_scope = _require_scope(scope)
    outcome = filter_candidates(snapshot, checked_scope)
    result = run_chunk_search(
        snapshot,
        checked_scope,
        config,
        run_id=run_id,
        index=index,
        case_id=case_id,
        created_at_utc=created_at_utc,
    )
    _check_pre_ranking_hits(result, outcome)
    if metadata is not None:
        result = attach_chunk_metadata(result, metadata)

    result["filter_stage"] = {
        "contract_version": FILTER_CONTRACT_VERSION,
        "stage": PRE_RANKING_STAGE,
        "status": outcome.status,
        "reason_codes": list(outcome.reason_codes),
        "counts": dict(outcome.counts),
        "rank_effect": "NONE_FOR_ELIGIBLE_UNITS",
        "backfill": BACKFILL_ENABLED,
        "native_capability_claim": NATIVE_CAPABILITY_CLAIM,
    }
    result["reason_codes"] = _merge_reason_codes(
        result["reason_codes"], outcome.reason_codes
    )
    return result


def _matching_scope(envelope: Mapping[str, object], scope: QueryScope) -> None:
    """Refuse a result from another cutoff/policy/k or a scope that is not narrower."""
    for name in ("as_of_utc", "validity_policy", "k"):
        value = getattr(scope, name)
        if name == "k":
            value = str(value)
        if str(envelope.get(name)) != value:
            raise _invalid("SCOPE_INVALID", f"A post-filter scope differs on {name}")
    source_filters = envelope.get("filters")
    if not isinstance(source_filters, Mapping) or not _is_restriction(
        source_filters, scope.filters
    ):
        raise _invalid("SCOPE_INVALID", "A post-filter scope is not a restriction")


def _postfilter_reason(
    hit: Mapping[str, object], scope: QueryScope, as_of: object
) -> str | None:
    document = _hit_document(hit)
    kind = document.get("document_kind")
    if kind not in RETRIEVAL_DOCUMENT_KINDS:
        raise _invalid("SNAPSHOT_KIND_NOT_ALLOWED", "A hit has a disallowed kind")

    available_at = parse_utc_timestamp(
        document["source_available_at_utc"], "availability"
    )
    if available_at > as_of:
        return "NOT_YET_AVAILABLE"
    valid_from = parse_utc_timestamp(document["valid_from_utc"], "valid_from_utc")
    if valid_from > as_of or hit["validity_state"] == "NOT_YET_VALID":
        return "NOT_YET_VALID"
    valid_to = document["valid_to_utc"]
    expired = valid_to is not None and as_of >= parse_utc_timestamp(
        valid_to, "valid_to_utc"
    )
    if expired and (
        scope.validity_policy == "CURRENT_AT_AS_OF"
        or hit["validity_state"] != "EXPIRED"
    ):
        return "EXPIRED"

    filters = scope.filters
    if "service_id" in filters and document.get("service_id") != filters["service_id"]:
        return "FILTERED"
    if "topic" in filters and document.get("topic") != filters["topic"]:
        return "FILTERED"
    if "document_kinds" in filters and kind not in filters["document_kinds"]:
        return "FILTERED"
    return None


def simulate_postfilter(
    envelope: Mapping[str, object], scope: QueryScope
) -> dict[str, object]:
    """Derive an in-scope view from ranked hits without backfilling.

    Source ranks are preserved and no new unit is added: the result can contain
    fewer than ``k`` hits. Calling this a native filter would be unsupported;
    the recorded capability claim stays ``NOT_VERIFIED``.
    """
    checked_scope = _require_scope(scope)
    hits = envelope.get("hits")
    if not isinstance(hits, Sequence) or isinstance(hits, (str, bytes)):
        raise _invalid("ENGINE_FAILURE", "There are no ranked hits to filter")
    if envelope.get("status") == "ERROR":
        raise _invalid("ENGINE_FAILURE", "An error result has no authoritative hits")
    _matching_scope(envelope, checked_scope)
    snapshot_meta = envelope.get("snapshot")
    if not isinstance(snapshot_meta, Mapping):
        raise _invalid("ENGINE_FAILURE", "The result has no snapshot identity")

    as_of = parse_utc_timestamp(checked_scope.as_of_utc, "as_of_utc")
    kept: list[object] = []
    removed_by_reason: Counter[str] = Counter()
    for hit in hits:
        document = _hit_document(hit)
        if document.get("manifest_version") != snapshot_meta.get(
            "manifest_version"
        ) or document.get("source_batch_id") != snapshot_meta.get("batch_id"):
            raise _invalid("SNAPSHOT_MISMATCH", "A hit is from another snapshot")
        reason = _postfilter_reason(hit, checked_scope, as_of)
        if reason is None:
            kept.append(hit)
        else:
            removed_by_reason[reason] += 1

    result = dict(envelope)
    result["hits"] = kept
    reason_codes = list(envelope.get("reason_codes", []))
    if removed_by_reason and not kept:
        for code in ("ALL_FILTERED_OUT",):
            if code not in reason_codes:
                reason_codes.append(code)
    if kept and envelope.get("status") == "EMPTY":
        raise _invalid("FILTER_LEAK", "An empty result gained hits after filtering")
    if not kept and envelope.get("status") not in ("EMPTY", "PARTIAL"):
        result["status"] = "EMPTY"
    result["reason_codes"] = reason_codes

    counts = dict(envelope.get("counts", {}))
    counts["returned"] = len(kept)
    counts["removed_by_filter"] = sum(removed_by_reason.values())
    result["counts"] = counts
    result["filter_stage"] = {
        "contract_version": FILTER_CONTRACT_VERSION,
        "stage": POST_RANKING_STAGE,
        "applied_filters": dict(checked_scope.filters),
        "native_capability_claim": NATIVE_CAPABILITY_CLAIM,
        "backfill": BACKFILL_ENABLED,
        "source_ranks_preserved": True,
        "source_returned": len(hits),
        "returned": len(kept),
        "removed": sum(removed_by_reason.values()),
        "removed_by_reason": dict(sorted(removed_by_reason.items())),
        "recall_impact": {
            "source_returned": len(hits),
            "retained": len(kept),
            "note": POSTFILTER_RECALL_NOTE,
        },
    }
    return result


def _frozen_scope(envelope: Mapping[str, object]) -> dict[str, object]:
    snapshot = envelope.get("snapshot")
    query = envelope.get("query")
    unit = envelope.get("unit_config")
    ranking = envelope.get("ranking")
    if not all(
        isinstance(value, Mapping) for value in (snapshot, query, unit, ranking)
    ):
        raise _invalid("FILTER_COMPARISON_INVALID", "An envelope lacks frozen scope")
    return {
        "retrieval_contract_version": envelope.get("retrieval_contract_version"),
        "query_sha256": query["text_sha256"],
        "as_of_utc": envelope.get("as_of_utc"),
        "validity_policy": envelope.get("validity_policy"),
        "k": envelope.get("k"),
        "batch_id": snapshot["batch_id"],
        "manifest_version": snapshot["manifest_version"],
        "snapshot_sha256": snapshot["snapshot_sha256"],
        "unit_config_sha256": unit["unit_config_sha256"],
        "ranking_config_sha256": ranking["config_sha256"],
    }


def _is_restriction(broad: Mapping[str, object], narrow: Mapping[str, object]) -> bool:
    """Reject broadening: a declared filter may only be added or narrowed."""
    for name in ("service_id", "topic", "document_kinds"):
        if name in broad and name not in narrow:
            return False
    for name in ("service_id", "topic"):
        if name in narrow and name in broad and narrow[name] != broad[name]:
            return False
    if "document_kinds" in narrow and "document_kinds" in broad:
        return set(narrow["document_kinds"]) <= set(broad["document_kinds"])
    return True


def _observation(envelope: Mapping[str, object]) -> dict[str, object]:
    hits = envelope.get("hits", [])
    counts = envelope.get("counts", {})
    return {
        "status": envelope.get("status"),
        "reason_codes": list(envelope.get("reason_codes", [])),
        "filters": dict(envelope.get("filters", {})),
        "returned": len(hits),
        "eligible_documents": counts.get("eligible_documents"),
        "excluded": counts.get("excluded"),
        "hits": [
            {
                "rank": hit["rank"],
                "document_key": list(_hit_key(hit)),
                "unit_id": hit["unit"]["unit_id"],
                "validity_state": hit["validity_state"],
                "revision_state": hit["revision_state"],
            }
            for hit in hits
        ],
    }


def compare_filter_scopes(
    broad: Mapping[str, object],
    narrow: Mapping[str, object],
    *,
    postfiltered: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Record a filter-only comparison from one frozen scope and snapshot."""
    frozen = _frozen_scope(broad)
    for envelope in (narrow, postfiltered):
        if envelope is not None and _frozen_scope(envelope) != frozen:
            raise _invalid(
                "FILTER_COMPARISON_INVALID", "Compared scopes are not identical"
            )
    broad_filters = broad.get("filters")
    narrow_filters = narrow.get("filters")
    if not isinstance(broad_filters, Mapping) or not isinstance(
        narrow_filters, Mapping
    ):
        raise _invalid("FILTER_COMPARISON_INVALID", "Scopes have no declared filters")
    if not _is_restriction(broad_filters, narrow_filters):
        raise _invalid("FILTER_COMPARISON_INVALID", "The scope is not a restriction")
    if postfiltered is not None:
        stage = postfiltered.get("filter_stage")
        applied = stage.get("applied_filters") if isinstance(stage, Mapping) else None
        if applied != dict(narrow_filters):
            raise _invalid(
                "FILTER_COMPARISON_INVALID",
                "The post-filtered scope is not the narrow scope",
            )

    broad_keys = {
        tuple(observation["document_key"])
        for observation in _observation(broad)["hits"]
    }
    narrow_observation = _observation(narrow)
    broadening = any(
        tuple(observation["document_key"]) not in broad_keys
        for observation in narrow_observation["hits"]
    )
    postfilter_observation = None
    if postfiltered is not None:
        postfilter_observation = _observation(postfiltered)
        if any(
            tuple(observation["document_key"]) not in broad_keys
            for observation in postfilter_observation["hits"]
        ):
            raise _invalid("FILTER_LEAK", "A post-filtered hit is outside the result")

    return {
        "filter_comparison": {
            "contract_version": FILTER_CONTRACT_VERSION,
            "changed_factor": "FILTERS_ONLY",
            "frozen_scope": frozen,
            "broad": _observation(broad),
            "narrow": narrow_observation,
            "postfiltered": postfilter_observation,
            "broadening_detected": broadening,
            "score_comparison": "NOT_PERFORMED",
            "native_capability_claim": NATIVE_CAPABILITY_CLAIM,
        }
    }


def filter_error_summary(error: FilterError) -> dict[str, object]:
    """A body-free error envelope for a stopped notebook cell."""
    return {
        "status": "ERROR",
        "reason_codes": [error.reason_code],
        "stage": error.stage,
        "hits": [],
    }
