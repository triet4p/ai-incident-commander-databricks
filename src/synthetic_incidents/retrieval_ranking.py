"""Order one frozen filtered candidate pool with a declared ranking pass.

Candidate generation is owned by the verified snapshot, the chunk index and
the scope/as-of filter step. This module only scores and orders the resulting
units. The control pass reproduces the frozen lexical rule; the rerank pass is
a genuine second pass over the *same* candidate records, adding an explicit
adjacent-query-term bonus. Both passes keep the contract tie-break, publish
their configuration hashes and never claim a native reranker or a quality gain.
"""

from __future__ import annotations

import itertools
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from hashlib import sha256
from types import MappingProxyType

from .retrieval_baseline import (
    RANKING_TIE_BREAK,
    RETRIEVAL_CONTRACT_VERSION,
    SCORE_RULE,
    BaselineError,
    QueryScope,
    document_fields,
    parse_utc_timestamp,
    query_tokens,
)
from .retrieval_chunking import (
    ChunkConfig,
    ChunkError,
    ChunkIndex,
    chunk_unit_fields,
    lexical_unit_score,
    verify_chunks,
)
from .retrieval_filters import (
    FILTER_CONTRACT_VERSION,
    PRE_RANKING_STAGE,
    FilterError,
    filter_candidates,
)
from .retrieval_snapshot import VerifiedSnapshot
from .serialization import canonical_json, format_utc

RANKING_CONTRACT_VERSION = "retrieval-ranking-v1"
CONTROL_STRATEGY = "LEXICAL_DISTINCT"
RERANK_STRATEGY = "LEXICAL_PROXIMITY"
RANKING_STRATEGIES = (CONTROL_STRATEGY, RERANK_STRATEGY)
FIRST_PASS = "FIRST_PASS_LEXICAL"
SECOND_PASS = "SECOND_PASS_SAME_CANDIDATES"
ADJACENCY_WEIGHT = 10
NATIVE_RERANKER_CLAIM = "NOT_VERIFIED"
EVIDENCE_COUNT_RULE = (
    "Overlapping chunks stay separate ranked units, but one evidence revision "
    "is counted once per query; private expected-unit deduplication belongs to "
    "the independent scorer, not to this ranking pass."
)
ORDER_TOKEN = re.compile(r"[a-z0-9]+")


class RankingError(RuntimeError):
    """A ranking guard failed; messages never contain query or document text."""

    def __init__(self, reason_code: str, stage: str, message: str) -> None:
        self.reason_code = reason_code
        self.stage = stage
        super().__init__(message)


def _invalid(reason_code: str, message: str) -> RankingError:
    return RankingError(reason_code, "RANKING", message)


def _config_sha256(config: Mapping[str, object]) -> str:
    return sha256(canonical_json(config).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class RankingConfig:
    """One published scoring strategy; the control value is the frozen baseline."""

    strategy: str = RERANK_STRATEGY

    def __post_init__(self) -> None:
        if self.strategy not in RANKING_STRATEGIES:
            raise _invalid("SCOPE_INVALID", "ranking strategy is not published")

    @property
    def score_kind(self) -> str:
        return "LEXICAL" if self.strategy == CONTROL_STRATEGY else "LEXICAL_PROXIMITY"

    @property
    def values(self) -> dict[str, object]:
        if self.strategy == CONTROL_STRATEGY:
            return {
                "score_kind": "LEXICAL",
                "score_rule": SCORE_RULE,
                "tie_break": list(RANKING_TIE_BREAK),
            }
        return {
            "adjacency_weight": ADJACENCY_WEIGHT,
            "query_tokenization": "ordered_casefold_ascii_alnum_min_3",
            "score_kind": self.score_kind,
            "score_rule": "distinct_terms_x_weight_plus_longest_adjacent_run",
            "tie_break": list(RANKING_TIE_BREAK),
        }

    @property
    def config_sha256(self) -> str:
        return _config_sha256(self.values)


@dataclass(frozen=True)
class Candidate:
    """One matched evidence unit with both precomputed, body-free scores."""

    key: tuple[object, ...]
    revision_key: tuple[object, ...]
    document: Mapping[str, object]
    unit: Mapping[str, object]
    validity_state: str
    revision_state: str
    control_score: int
    rerank_score: int

    def score(self, strategy: str) -> int:
        if strategy == CONTROL_STRATEGY:
            return self.control_score
        if strategy == RERANK_STRATEGY:
            return self.rerank_score
        raise _invalid("SCOPE_INVALID", "ranking strategy is not published")


@dataclass(frozen=True)
class RankedPool:
    """An ordered pool of the exact same filtered candidates, without bodies."""

    scope: QueryScope
    snapshot: Mapping[str, object]
    strategy: str
    unit_config_sha256: str
    filter_stage: Mapping[str, object]
    candidates: tuple[Candidate, ...]
    counts: Mapping[str, object]
    status: str
    reason_codes: tuple[str, ...]
    unverified: tuple[Mapping[str, object], ...]

    @property
    def config(self) -> RankingConfig:
        return RankingConfig(self.strategy)

    @property
    def pass_name(self) -> str:
        return FIRST_PASS if self.strategy == CONTROL_STRATEGY else SECOND_PASS

    @property
    def identities(self) -> tuple[tuple[object, ...], ...]:
        return tuple(candidate.key for candidate in self.candidates)


def _ordered_tokens(text: str) -> tuple[str, ...]:
    """Baseline token rule in document order, for the adjacency bonus only."""
    return tuple(
        token for token in ORDER_TOKEN.findall(text.casefold()) if len(token) >= 3
    )


def _adjacent_query_run(text: str, query_terms: frozenset[str]) -> int:
    """Longest run of consecutive unit tokens that are all query terms.

    The run is capped by the number of distinct query terms, so repeating one
    term cannot collect the bonus. Only the unit's verified span is read.
    """
    longest = 0
    current = 0
    for token in _ordered_tokens(text):
        if token in query_terms:
            current += 1
            longest = max(longest, current)
        else:
            current = 0
    return min(longest, len(query_terms))


def _sort_key(candidate: Candidate, strategy: str) -> tuple[object, ...]:
    """Contract tie-break: score descending, then identity fields ascending."""
    return (
        -candidate.score(strategy),
        str(candidate.document["document_id"]),
        int(candidate.document["document_version"]),
        str(candidate.document["content_sha256"]),
        int(candidate.unit["byte_start"]),
        str(candidate.unit["unit_id"]),
    )


def _overlapping_matches(candidates: Sequence[Candidate]) -> int:
    """Count matched chunk pairs that share bytes inside one content revision."""
    spans: dict[tuple[object, ...], list[tuple[int, int]]] = defaultdict(list)
    for candidate in candidates:
        spans[candidate.revision_key].append(
            (int(candidate.unit["byte_start"]), int(candidate.unit["byte_end"]))
        )
    return sum(
        1
        for revision_spans in spans.values()
        for (_, previous_end), (start, _) in itertools.pairwise(revision_spans)
        if start < previous_end
    )


def build_ranked_pool(
    snapshot: VerifiedSnapshot,
    scope: QueryScope,
    config: ChunkConfig,
    index: ChunkIndex,
    *,
    strategy: str = CONTROL_STRATEGY,
) -> RankedPool:
    """Score every eligible chunk once, then order the pool by one strategy.

    Eligibility comes solely from the T07 filter decision. No document, unit,
    span or cutoff is added here; a query with no shared term yields no match.
    """
    if not isinstance(snapshot, VerifiedSnapshot):
        raise _invalid("ENGINE_FAILURE", "A verified snapshot is required")
    if not isinstance(scope, QueryScope):
        raise _invalid("SCOPE_INVALID", "A normalized QueryScope is required")
    if not isinstance(config, ChunkConfig) or not isinstance(index, ChunkIndex):
        raise _invalid("SCOPE_INVALID", "A chunk configuration and index are required")
    if index.unit_config_sha256 != config.unit_config_sha256:
        raise _invalid("SCOPE_INVALID", "The chunk index uses another configuration")
    checked = RankingConfig(strategy)

    outcome = filter_candidates(snapshot, scope)
    query_terms = query_tokens(scope.query_text)
    candidates: list[Candidate] = []
    eligible_units = 0
    for eligible in outcome.eligibility.documents:
        document = eligible.document
        chunks = index.by_revision.get(document.revision_key)
        if chunks is None:
            raise _invalid(
                "SCOPE_INVALID", "The chunk index does not match the snapshot"
            )
        verify_chunks(document, chunks, config)
        eligible_units += len(chunks)
        for chunk in chunks:
            text = document.content[chunk.byte_start : chunk.byte_end].decode("utf-8")
            control_score = lexical_unit_score(document, chunk, query_terms)
            if control_score == 0:
                continue
            rerank_score = control_score * ADJACENCY_WEIGHT + _adjacent_query_run(
                text, query_terms
            )
            document_fields_record = document_fields(document)
            unit_fields_record = chunk_unit_fields(chunk, index.unit_config_sha256)
            candidates.append(
                Candidate(
                    key=(
                        document_fields_record["document_id"],
                        document_fields_record["document_version"],
                        document_fields_record["manifest_version"],
                        document_fields_record["source_version"],
                        unit_fields_record["unit_id"],
                        unit_fields_record["byte_start"],
                        unit_fields_record["byte_end"],
                    ),
                    revision_key=document.revision_key,
                    document=MappingProxyType(document_fields_record),
                    unit=MappingProxyType(unit_fields_record),
                    validity_state=eligible.validity_state,
                    revision_state=eligible.revision_state,
                    control_score=control_score,
                    rerank_score=rerank_score,
                )
            )
    candidates.sort(key=lambda candidate: _sort_key(candidate, checked.strategy))

    counts = dict(outcome.counts)
    counts.update(
        {
            "eligible_units": eligible_units,
            "matched_units": len(candidates),
            "evidence_count": len({candidate.revision_key for candidate in candidates}),
            "overlap_matches": _overlapping_matches(candidates),
        }
    )
    reason_codes = list(outcome.reason_codes)
    if snapshot.unverified:
        reason_codes.append("DOCUMENT_UNVERIFIED")
    if not candidates and not reason_codes:
        reason_codes.append("NO_MATCH")
    status = "PARTIAL" if snapshot.unverified else ("HIT" if candidates else "EMPTY")

    return RankedPool(
        scope=scope,
        snapshot=MappingProxyType(
            {
                "batch_id": snapshot.selector.batch_id,
                "manifest_version": snapshot.selector.manifest_version,
                "snapshot_sha256": snapshot.snapshot_sha256,
            }
        ),
        strategy=checked.strategy,
        unit_config_sha256=index.unit_config_sha256,
        filter_stage=MappingProxyType(
            {
                "contract_version": FILTER_CONTRACT_VERSION,
                "stage": PRE_RANKING_STAGE,
                "status": outcome.status,
                "reason_codes": list(outcome.reason_codes),
                "counts": dict(outcome.counts),
                "rank_effect": "NONE_FOR_ELIGIBLE_UNITS",
            }
        ),
        candidates=tuple(candidates),
        counts=MappingProxyType(counts),
        status=status,
        reason_codes=tuple(reason_codes),
        unverified=tuple(
            MappingProxyType(
                {
                    "document_id": item.document_id,
                    "document_version": item.document_version,
                    "stage": item.stage,
                    "reason_code": item.reason_code,
                }
            )
            for item in snapshot.unverified
        ),
    )


def rerank_candidates(
    pool: RankedPool, *, strategy: str = RERANK_STRATEGY
) -> RankedPool:
    """Re-order the existing candidate records; no unit is generated or dropped.

    This is a second scoring/ordering pass over a control pool. It is not an
    ANN, hybrid retrieval or native reranker: neither the candidate set nor its
    filter decision changes, and no result is backfilled.
    """
    if not isinstance(pool, RankedPool):
        raise _invalid("ENGINE_FAILURE", "A ranked control pool is required")
    checked = RankingConfig(strategy)
    if checked.strategy == pool.strategy:
        raise _invalid("SCOPE_INVALID", "A second pass must change ranking strategy")
    ordered = tuple(
        sorted(
            pool.candidates,
            key=lambda candidate: _sort_key(candidate, checked.strategy),
        )
    )
    return replace(pool, strategy=checked.strategy, candidates=ordered)


def _hits(pool: RankedPool, *, score_kind: str) -> list[dict[str, object]]:
    return [
        {
            "rank": rank,
            "score": candidate.score(pool.strategy),
            "score_kind": score_kind,
            "score_comparability": "WITHIN_RUN_ONLY",
            "document": dict(candidate.document),
            "unit": dict(candidate.unit),
            "validity_state": candidate.validity_state,
            "revision_state": candidate.revision_state,
        }
        for rank, candidate in enumerate(pool.candidates[: pool.scope.k], start=1)
    ]


def ranking_envelope(
    pool: RankedPool,
    *,
    run_id: str,
    case_id: str | None = None,
    created_at_utc: str | None = None,
) -> dict[str, object]:
    """Publish one ranking pass in the retrieval result envelope shape."""
    if not isinstance(pool, RankedPool):
        raise _invalid("ENGINE_FAILURE", "A ranked pool is required")
    if not isinstance(run_id, str) or not run_id.strip():
        raise _invalid("SCOPE_INVALID", "run_id is empty")
    created_at = (
        format_utc(parse_utc_timestamp(created_at_utc, "created_at_utc"))
        if created_at_utc is not None
        else format_utc(datetime.now(UTC))
    )
    config = pool.config
    engine_config = {
        "engine_kind": "LOCAL_CHUNK",
        "engine_id": "local-ranking-v1",
        "ranking_config_sha256": config.config_sha256,
        "score_kind": config.score_kind,
        "strategy": config.strategy,
        "tie_break": list(RANKING_TIE_BREAK),
        "unit_config_sha256": pool.unit_config_sha256,
    }
    query: dict[str, object] = {
        "query_id": pool.scope.query_id,
        "text_sha256": pool.scope.text_sha256,
    }
    if case_id is not None:
        if not isinstance(case_id, str) or not case_id.strip():
            raise _invalid("SCOPE_INVALID", "The query case identifier is invalid")
        query["case_id"] = case_id
    hits = _hits(pool, score_kind=config.score_kind)
    counts = dict(pool.counts)
    counts["returned"] = len(hits)
    filter_stage = dict(pool.filter_stage)
    filter_stage["ranking_pass"] = pool.pass_name
    return {
        "retrieval_contract_version": RETRIEVAL_CONTRACT_VERSION,
        "run_id": run_id,
        "engine": {
            "kind": "LOCAL_CHUNK",
            "id": "local-ranking-v1",
            "config_sha256": _config_sha256(engine_config),
        },
        "snapshot": dict(pool.snapshot),
        "query": query,
        "as_of_utc": pool.scope.as_of_utc,
        "validity_policy": pool.scope.validity_policy,
        "filters": dict(pool.scope.filters),
        "k": pool.scope.k,
        "unit_config": {
            "unit_kind": "CHUNK",
            "unit_config_sha256": pool.unit_config_sha256,
        },
        "ranking": {
            "contract_version": RANKING_CONTRACT_VERSION,
            "config_sha256": config.config_sha256,
            "score_kind": config.score_kind,
            "strategy": config.strategy,
            "pass": pool.pass_name,
            "tie_break": list(RANKING_TIE_BREAK),
            "score_cutoff": None,
            "native_reranker": NATIVE_RERANKER_CLAIM,
        },
        "created_at_utc": created_at,
        "status": pool.status,
        "reason_codes": list(pool.reason_codes),
        "counts": counts,
        "filter_stage": filter_stage,
        "evidence_accounting": {
            "rule": EVIDENCE_COUNT_RULE,
            "evidence_count": counts["evidence_count"],
            "matched_units": counts["matched_units"],
            "overlap_matches": counts["overlap_matches"],
        },
        "hits": hits,
        "unverified": [dict(item) for item in pool.unverified],
    }


def _frozen_scope(pool: RankedPool) -> dict[str, object]:
    return {
        "retrieval_contract_version": RETRIEVAL_CONTRACT_VERSION,
        "query_id": pool.scope.query_id,
        "text_sha256": pool.scope.text_sha256,
        "as_of_utc": pool.scope.as_of_utc,
        "validity_policy": pool.scope.validity_policy,
        "filters": dict(pool.scope.filters),
        "k": pool.scope.k,
        "snapshot": dict(pool.snapshot),
        "unit_config_sha256": pool.unit_config_sha256,
    }


def compare_ranking_pools(
    control: RankedPool, reranked: RankedPool
) -> dict[str, object]:
    """Compare two orders only when they describe the exact same candidate pool."""
    if not isinstance(control, RankedPool) or not isinstance(reranked, RankedPool):
        raise _invalid("ENGINE_FAILURE", "Two ranked pools are required")
    if control.strategy != CONTROL_STRATEGY or reranked.strategy != RERANK_STRATEGY:
        raise _invalid(
            "SCOPE_INVALID", "Comparison needs a control pass and a second pass"
        )

    frozen = _frozen_scope(control)
    if frozen != _frozen_scope(reranked):
        raise _invalid(
            "RANKING_COMPARISON_INVALID", "Compared scopes are not identical"
        )
    if dict(control.filter_stage) != dict(reranked.filter_stage):
        raise _invalid(
            "RANKING_COMPARISON_INVALID", "The filter decision changed between passes"
        )
    if control.status != reranked.status or control.counts != reranked.counts:
        raise _invalid("RANKING_COMPARISON_INVALID", "The candidate accounting changed")

    control_ids = control.identities
    reranked_ids = reranked.identities
    if len(control_ids) != len(reranked_ids) or set(control_ids) != set(reranked_ids):
        raise _invalid(
            "PIPELINE_COMPARISON_REQUIRED",
            "Candidate generation changed: report the whole pipeline, not a rerank",
        )

    control_ranks = {identity: rank for rank, identity in enumerate(control_ids, 1)}
    reranked_ranks = {identity: rank for rank, identity in enumerate(reranked_ids, 1)}
    changes = [
        {
            "unit_id": str(identity[4]),
            "document_key": list(identity[:4]),
            "byte_start": identity[5],
            "control_rank": control_ranks[identity],
            "reranked_rank": reranked_ranks[identity],
            "rank_delta": control_ranks[identity] - reranked_ranks[identity],
        }
        for identity in sorted(control_ids, key=lambda item: reranked_ranks[item])
        if control_ranks[identity] != reranked_ranks[identity]
    ]
    return {
        "ranking_comparison": {
            "contract_version": RANKING_CONTRACT_VERSION,
            "changed_factor": "RANKING_ONLY",
            "candidate_generation": "UNCHANGED",
            "control": {
                "pass": control.pass_name,
                "strategy": control.strategy,
                "config_sha256": control.config.config_sha256,
                "score_kind": control.config.score_kind,
            },
            "reranked": {
                "pass": reranked.pass_name,
                "strategy": reranked.strategy,
                "config_sha256": reranked.config.config_sha256,
                "score_kind": reranked.config.score_kind,
            },
            "frozen_scope": frozen,
            "candidate_count": len(control_ids),
            "order_changed": bool(changes),
            "rank_changes": changes,
            "control_order": [
                {"rank": rank, "unit_id": str(identity[4]), "byte_start": identity[5]}
                for rank, identity in enumerate(control_ids, 1)
            ],
            "reranked_order": [
                {"rank": rank, "unit_id": str(identity[4]), "byte_start": identity[5]}
                for rank, identity in enumerate(reranked_ids, 1)
            ],
            "returned_control": [
                str(identity[4]) for identity in control_ids[: control.scope.k]
            ],
            "returned_reranked": [
                str(identity[4]) for identity in reranked_ids[: reranked.scope.k]
            ],
            "evidence_accounting": {
                "evidence_count": int(control.counts["evidence_count"]),
                "matched_units": int(control.counts["matched_units"]),
                "overlap_matches": int(control.counts["overlap_matches"]),
                "rule": EVIDENCE_COUNT_RULE,
            },
            "score_comparability": "WITHIN_RUN_ONLY",
            "quality_claim": "NOT_ASSESSED",
            "native_reranker_claim": NATIVE_RERANKER_CLAIM,
        }
    }


def ranking_error_summary(
    error: RankingError | BaselineError | ChunkError | FilterError,
) -> dict[str, object]:
    """A body-free error envelope for a stopped notebook cell."""
    return {
        "status": "ERROR",
        "reason_codes": [getattr(error, "reason_code", "ENGINE_FAILURE")],
        "stage": getattr(error, "stage", "RANKING"),
        "hits": [],
    }
