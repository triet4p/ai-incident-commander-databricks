"""Ranking-only comparisons over the exact filtered chunk candidate pool."""

from __future__ import annotations

import json
from dataclasses import replace
from hashlib import sha256

import pytest

from synthetic_incidents.corpus_contracts import CORPUS_VOLUME_URI, GOLD_MANIFEST_SPEC
from synthetic_incidents.retrieval_baseline import RANKING_CONFIG_SHA256, QueryScope
from synthetic_incidents.retrieval_chunking import ChunkConfig, build_chunk_index
from synthetic_incidents.retrieval_filters import filter_candidates
from synthetic_incidents.retrieval_metadata import (
    PROJECTED_FIELDS,
    attach_chunk_metadata,
    build_metadata_index,
)
from synthetic_incidents.retrieval_ranking import (
    ADJACENCY_WEIGHT,
    CONTROL_STRATEGY,
    EVIDENCE_COUNT_RULE,
    FIRST_PASS,
    RANKING_CONTRACT_VERSION,
    RERANK_STRATEGY,
    SECOND_PASS,
    RankedPool,
    RankingConfig,
    RankingError,
    build_ranked_pool,
    compare_ranking_pools,
    ranking_envelope,
    rerank_candidates,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotSelector,
    VerifiedSnapshot,
    read_snapshot,
)

BATCH_ID = "batch_demo_01"
MANIFEST_VERSION = "retrieval-demo-v1"
AS_OF = "2030-03-16T14:20:00Z"
CREATED_AT = "2030-03-16T15:00:00Z"
RUN_ID = "ranking-test-run"
CHUNK_CONFIG = ChunkConfig()
PAYLOAD_SHA256 = sha256(b"synthetic source payload").hexdigest()


def _row(
    *,
    body: bytes,
    document_id: str,
    document_version: int = 1,
    kind: str = "RUNBOOK",
    service_id: str | None = "svc_checkout",
    topic: str = "checkout",
    available: str = "2030-03-16T12:00:00Z",
    valid_from: str = "2030-03-01T00:00:00Z",
    valid_to: str | None = None,
) -> dict[str, object]:
    digest = sha256(body).hexdigest()
    filename = f"{document_id}-v{document_version}-s1-{digest}.md"
    values: dict[str, object] = {
        "document_id": document_id,
        "document_version": document_version,
        "manifest_version": MANIFEST_VERSION,
        "source_version": 1,
        "document_kind": kind,
        "service_id": service_id,
        "topic": topic,
        "valid_from_utc": valid_from,
        "valid_to_utc": valid_to,
        "content_sha256": digest,
        "source_name": "document_version",
        "source_record_id": f"rec_{document_id}_{document_version}",
        "source_batch_id": BATCH_ID,
        "payload_sha256": PAYLOAD_SHA256,
        "source_available_at_utc": available,
        "contract_version": "incident-contract-v1",
        "generator_version": "synthetic-generator-v1",
        "seed": 42,
        "ingested_at_utc": "2030-03-16T14:00:00Z",
        "uri": f"{CORPUS_VOLUME_URI}/{filename}",
    }
    assert set(values) == {column.name for column in GOLD_MANIFEST_SPEC.columns}
    return values


def _snapshot(*rows: tuple[dict[str, object], bytes]) -> VerifiedSnapshot:
    manifest_rows = [row for row, _ in rows]
    files = {str(row["uri"]): body for row, body in rows}
    return read_snapshot(
        SnapshotSelector(BATCH_ID, rows[0][0]["manifest_version"]),
        manifest_rows,
        lambda uri: files[uri],
    )


def _scope(
    text: str,
    *,
    k: int = 3,
    filters: dict[str, object] | None = None,
    policy: str = "CURRENT_AT_AS_OF",
) -> QueryScope:
    return QueryScope(
        query_text=text,
        as_of_utc=AS_OF,
        k=k,
        validity_policy=policy,
        filters=filters or {},
    )


def _ranking(
    snapshot: VerifiedSnapshot,
    scope: QueryScope,
    config: ChunkConfig = CHUNK_CONFIG,
) -> tuple[RankedPool, RankedPool]:
    index = build_chunk_index(snapshot, config)
    control = build_ranked_pool(
        snapshot, scope, config, index, strategy=CONTROL_STRATEGY
    )
    reranked = rerank_candidates(control, strategy=RERANK_STRATEGY)
    return control, reranked


def _document_ids(envelope: dict[str, object]) -> list[str]:
    return [str(hit["document"]["document_id"]) for hit in envelope["hits"]]


def _adjacent_pair() -> VerifiedSnapshot:
    scattered = b"# Runbook\ncheckout service latency notes."
    adjacent = b"# Runbook\ncheckout latency notes."
    return _snapshot(
        (
            _row(body=scattered, document_id="doc_a"),
            scattered,
        ),
        (
            _row(body=adjacent, document_id="doc_z"),
            adjacent,
        ),
    )


def test_control_config_matches_the_frozen_baseline_rule() -> None:
    assert RankingConfig(CONTROL_STRATEGY).config_sha256 == RANKING_CONFIG_SHA256
    assert RankingConfig(CONTROL_STRATEGY).score_kind == "LEXICAL"
    assert RankingConfig(RERANK_STRATEGY).score_kind == "LEXICAL_PROXIMITY"


def test_rerank_changes_order_on_the_same_filtered_candidates() -> None:
    snapshot = _adjacent_pair()
    scope = _scope("checkout latency")
    control, reranked = _ranking(snapshot, scope)
    comparison = compare_ranking_pools(control, reranked)["ranking_comparison"]

    assert [
        str(candidate.document["document_id"]) for candidate in control.candidates
    ] == [
        "doc_a",
        "doc_z",
    ]
    assert [
        str(candidate.document["document_id"]) for candidate in reranked.candidates
    ] == [
        "doc_z",
        "doc_a",
    ]
    assert comparison["changed_factor"] == "RANKING_ONLY"
    assert comparison["candidate_generation"] == "UNCHANGED"
    assert comparison["order_changed"] is True
    assert comparison["control"]["pass"] == FIRST_PASS
    assert comparison["reranked"]["pass"] == SECOND_PASS
    assert comparison["rank_changes"][0]["document_key"][0] == "doc_z"
    assert comparison["rank_changes"][0]["rank_delta"] == 1
    assert comparison["quality_claim"] == "NOT_ASSESSED"
    assert comparison["native_reranker_claim"] == "NOT_VERIFIED"


def test_rerank_preserves_filter_eligibility_and_never_backfills() -> None:
    snapshot = _adjacent_pair()
    scope = _scope("checkout latency", filters={"service_id": "svc_missing"})
    control, reranked = _ranking(snapshot, scope)
    outcome = filter_candidates(snapshot, scope)

    assert outcome.status == "EMPTY"
    assert outcome.reason_codes == ("ALL_FILTERED_OUT",)
    assert control.candidates == ()
    assert reranked.candidates == ()
    control_envelope = ranking_envelope(
        control, run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    reranked_envelope = ranking_envelope(
        reranked, run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    assert control_envelope["hits"] == []
    assert reranked_envelope["hits"] == []
    assert "ALL_FILTERED_OUT" in reranked_envelope["reason_codes"]


def test_single_term_query_shows_no_order_change_and_no_quality_claim() -> None:
    snapshot = _adjacent_pair()
    control, reranked = _ranking(snapshot, _scope("checkout"))
    comparison = compare_ranking_pools(control, reranked)["ranking_comparison"]

    assert comparison["order_changed"] is False
    assert comparison["rank_changes"] == []
    assert comparison["candidate_count"] == 2
    assert comparison["quality_claim"] == "NOT_ASSESSED"


def test_overlapping_chunks_do_not_increase_evidence_count() -> None:
    body = b"# Runbook\ncheckout latency checkout latency checkout latency checkout latency"
    snapshot = _snapshot((_row(body=body, document_id="doc_overlap"), body))
    config = ChunkConfig(strategy="size", max_bytes=60, overlap_bytes=20)
    control, reranked = _ranking(snapshot, _scope("checkout latency"), config)
    comparison = compare_ranking_pools(control, reranked)["ranking_comparison"]
    evidence = comparison["evidence_accounting"]

    assert len(control.candidates) >= 2
    assert evidence["matched_units"] == len(control.candidates)
    assert evidence["overlap_matches"] >= 1
    assert evidence["evidence_count"] == 1
    assert control.counts["evidence_count"] == 1
    assert EVIDENCE_COUNT_RULE == evidence["rule"]


def test_empty_query_is_not_padded_by_a_second_pass() -> None:
    snapshot = _adjacent_pair()
    control, reranked = _ranking(snapshot, _scope("shard quorum rebalance"))
    control_envelope = ranking_envelope(
        control, run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    reranked_envelope = ranking_envelope(
        reranked, run_id=RUN_ID, created_at_utc=CREATED_AT
    )

    assert control_envelope["status"] == "EMPTY"
    assert reranked_envelope["status"] == "EMPTY"
    assert reranked_envelope["reason_codes"] == ["NO_MATCH"]
    assert reranked_envelope["counts"]["returned"] == 0


def test_later_unavailable_revision_cannot_enter_the_reranked_pool() -> None:
    old = b"# Runbook\ncheckout service latency notes."
    new = b"# Runbook\ncheckout latency immediate steps."
    snapshot = _snapshot(
        (
            _row(body=old, document_id="doc_revision", valid_to=None),
            old,
        ),
        (
            _row(
                body=new,
                document_id="doc_revision",
                document_version=2,
                available="2030-03-16T15:00:00Z",
                valid_from="2030-03-16T15:00:00Z",
            ),
            new,
        ),
    )
    control, reranked = _ranking(snapshot, _scope("checkout latency"))
    control_envelope = ranking_envelope(
        control, run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    reranked_envelope = ranking_envelope(
        reranked, run_id=RUN_ID, created_at_utc=CREATED_AT
    )

    assert _document_ids(control_envelope) == ["doc_revision"]
    assert _document_ids(reranked_envelope) == ["doc_revision"]
    assert all(
        hit["document"]["document_version"] == 1 for hit in reranked_envelope["hits"]
    )


def test_rerank_is_a_second_pass_and_rejects_repeating_one_strategy() -> None:
    snapshot = _adjacent_pair()
    control, _ = _ranking(snapshot, _scope("checkout latency"))
    envelope = ranking_envelope(control, run_id=RUN_ID, created_at_utc=CREATED_AT)

    assert envelope["ranking"]["pass"] == FIRST_PASS
    with pytest.raises(RankingError) as error:
        rerank_candidates(control, strategy=CONTROL_STRATEGY)
    assert error.value.reason_code == "SCOPE_INVALID"


def test_changed_candidate_generation_is_reported_as_pipeline_not_rerank() -> None:
    snapshot = _adjacent_pair()
    control, reranked = _ranking(snapshot, _scope("checkout latency"))
    altered = replace(reranked, candidates=reranked.candidates[:-1])

    with pytest.raises(RankingError) as error:
        compare_ranking_pools(control, altered)
    assert error.value.reason_code == "PIPELINE_COMPARISON_REQUIRED"


def test_rerun_reuses_stable_unit_ids_scores_and_ranks() -> None:
    snapshot = _adjacent_pair()
    scope = _scope("checkout latency")
    index = build_chunk_index(snapshot, CHUNK_CONFIG)
    first_control = build_ranked_pool(
        snapshot, scope, CHUNK_CONFIG, index, strategy=CONTROL_STRATEGY
    )
    first_reranked = rerank_candidates(first_control)
    later_control = build_ranked_pool(
        snapshot, scope, CHUNK_CONFIG, index, strategy=CONTROL_STRATEGY
    )
    later_reranked = rerank_candidates(later_control)
    first = ranking_envelope(first_reranked, run_id=RUN_ID, created_at_utc=CREATED_AT)
    later = ranking_envelope(
        later_reranked, run_id="other-run", created_at_utc="2030-03-16T16:00:00Z"
    )

    assert first["ranking"]["config_sha256"] == later["ranking"]["config_sha256"]
    assert first["hits"] == later["hits"]
    assert first_reranked.identities == later_reranked.identities
    assert [candidate.rerank_score for candidate in first_reranked.candidates] == [
        candidate.rerank_score for candidate in later_reranked.candidates
    ]


def test_metadata_projection_keeps_reranked_order_and_adds_no_body() -> None:
    snapshot = _adjacent_pair()
    scope = _scope("checkout latency")
    index = build_chunk_index(snapshot, CHUNK_CONFIG)
    metadata = build_metadata_index(snapshot, index)
    control = build_ranked_pool(
        snapshot, scope, CHUNK_CONFIG, index, strategy=CONTROL_STRATEGY
    )
    reranked = rerank_candidates(control)
    reranked_envelope = ranking_envelope(
        reranked, run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    before = [hit["unit"]["unit_id"] for hit in reranked_envelope["hits"]]
    attached = attach_chunk_metadata(reranked_envelope, metadata)

    assert [hit["unit"]["unit_id"] for hit in attached["hits"]] == before
    assert all(set(hit["metadata"]) == PROJECTED_FIELDS for hit in attached["hits"])
    assert attached["retrieval_contract_version"] == "retrieval-evidence-v1"
    assert attached["ranking"]["contract_version"] == RANKING_CONTRACT_VERSION
    payload = json.dumps(attached, sort_keys=True)
    assert "checkout service latency notes" not in payload
    assert "checkout latency notes" not in payload
    assert attached["evidence_accounting"]["evidence_count"] == 2


def test_proximity_bonus_is_capped_by_distinct_query_terms() -> None:
    body = b"# Runbook\ncheckout checkout checkout checkout checkout checkout"
    snapshot = _snapshot((_row(body=body, document_id="doc_repeat"), body))
    control, reranked = _ranking(snapshot, _scope("checkout latency"))
    candidate = reranked.candidates[0]

    assert control.candidates[0].control_score == 1
    assert candidate.rerank_score == ADJACENCY_WEIGHT + 2
