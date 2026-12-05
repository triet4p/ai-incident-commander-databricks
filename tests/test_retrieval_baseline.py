"""Deterministic document-baseline tests over an inline synthetic snapshot."""

from __future__ import annotations

import json
from hashlib import sha256

import pytest

from synthetic_incidents.corpus_contracts import (
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
)
from synthetic_incidents.retrieval_baseline import (
    BASELINE_CONFIG_SHA256,
    UNIT_CONFIG_SHA256,
    BaselineError,
    QueryScope,
    parse_query_set,
    run_baseline,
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
RUN_ID = "baseline-test-run"
PAYLOAD_SHA256 = sha256(b"synthetic source payload").hexdigest()
SPECIFIC_BODY = b"Checkout runbook. Compare checkout latency and error samples."
GENERIC_BODY = b"Checkout runbook. General onboarding notes for readers."


def _row(
    *,
    body: bytes,
    document_id: str,
    document_version: int = 1,
    service_id: str | None = "svc_checkout",
    topic: str = "checkout",
    document_kind: str = "RUNBOOK",
    available: str = "2030-03-16T12:00:00Z",
    valid_from: str = "2030-03-16T00:00:00Z",
    valid_to: str | None = None,
    content_sha256: str | None = None,
    manifest_version: str = MANIFEST_VERSION,
) -> dict[str, object]:
    digest = sha256(body).hexdigest() if content_sha256 is None else content_sha256
    filename = f"{document_id}-v{document_version}-s1-{digest}.md"
    values: dict[str, object] = {
        "document_id": document_id,
        "document_version": document_version,
        "manifest_version": manifest_version,
        "source_version": 1,
        "document_kind": document_kind,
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
    """Read through the T03 guards before any score is computed."""
    manifest_rows = [row for row, _ in rows]
    files = {str(row["uri"]): body for row, body in rows}
    return read_snapshot(
        SnapshotSelector(BATCH_ID, rows[0][0]["manifest_version"]),
        manifest_rows,
        lambda uri: files[uri],
    )


def _scope(text: str, *, k: int = 5, **overrides: object) -> QueryScope:
    return QueryScope(
        query_text=text,
        as_of_utc=overrides.pop("as_of_utc", AS_OF),
        k=k,
        validity_policy=overrides.pop("validity_policy", "CURRENT_AT_AS_OF"),
        filters=overrides.pop("filters", {}),
    )


def _basic_snapshot() -> VerifiedSnapshot:
    return _snapshot(
        (
            _row(body=SPECIFIC_BODY, document_id="doc_checkout_specific"),
            SPECIFIC_BODY,
        ),
        (
            _row(body=GENERIC_BODY, document_id="doc_checkout_generic"),
            GENERIC_BODY,
        ),
    )


def test_literal_match_returns_ranked_document_with_stable_span_and_hash() -> None:
    result = run_baseline(
        _basic_snapshot(),
        _scope("checkout latency", k=2),
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )

    assert result["status"] == "HIT"
    assert result["reason_codes"] == []
    hits = result["hits"]
    assert [hit["rank"] for hit in hits] == [1, 2]
    assert [hit["score"] for hit in hits] == [2, 1]
    assert [hit["document"]["document_id"] for hit in hits] == [
        "doc_checkout_specific",
        "doc_checkout_generic",
    ]
    first = hits[0]
    assert first["score_kind"] == "LEXICAL"
    assert first["score_comparability"] == "WITHIN_RUN_ONLY"
    assert result["engine"]["config_sha256"] == BASELINE_CONFIG_SHA256
    assert first["unit"]["unit_config_sha256"] == UNIT_CONFIG_SHA256
    assert first["unit"]["byte_start"] == 0
    assert first["unit"]["byte_end"] == len(SPECIFIC_BODY)
    assert first["unit"]["chunk_text_sha256"] == sha256(SPECIFIC_BODY).hexdigest()
    assert first["document"]["uri"].startswith(f"{CORPUS_VOLUME_URI}/")
    rerun = run_baseline(
        _basic_snapshot(),
        _scope("checkout latency", k=2),
        run_id="another-run",
        created_at_utc=CREATED_AT,
    )
    assert rerun["query"]["query_id"] == result["query"]["query_id"]
    assert rerun["run_id"] != result["run_id"]
    assert "Compare" not in json.dumps(result)


def test_no_term_match_returns_empty_not_a_padded_top_k() -> None:
    result = run_baseline(
        _basic_snapshot(),
        _scope("shard quorum rebalance", k=3),
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )

    assert result["status"] == "EMPTY"
    assert result["reason_codes"] == ["NO_MATCH"]
    assert result["hits"] == []
    assert result["counts"]["returned"] == 0
    assert result["counts"]["matched_units"] == 0
    assert result["counts"]["eligible_units"] == 2


def test_relevant_looking_metadata_is_not_a_substitute_for_specific_evidence() -> None:
    result = run_baseline(
        _basic_snapshot(),
        _scope("latency", k=5),
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )

    assert result["status"] == "HIT"
    assert [hit["document"]["document_id"] for hit in result["hits"]] == [
        "doc_checkout_specific"
    ]
    # The generic document has the same service and topic and mentions "checkout
    # runbook", but its body has no evidence term for this question.
    assert "doc_checkout_generic" not in json.dumps(result)


def test_equal_scores_use_published_tie_break_and_k_caps_results() -> None:
    body = b"Checkout notes."
    snapshot = _snapshot(
        (_row(body=body, document_id="doc_z"), body),
        (_row(body=body, document_id="doc_a"), body),
    )
    scope = _scope("checkout", k=1)

    first = run_baseline(snapshot, scope, run_id=RUN_ID, created_at_utc=CREATED_AT)
    assert [hit["document"]["document_id"] for hit in first["hits"]] == ["doc_a"]
    assert first["counts"]["returned"] == 1

    both = run_baseline(
        snapshot, _scope("checkout", k=5), run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    assert [hit["document"]["document_id"] for hit in both["hits"]] == [
        "doc_a",
        "doc_z",
    ]


def test_cutoff_boundary_selects_the_historical_revision_only_when_allowed() -> None:
    old_body = b"Checkout latency older guidance."
    new_body = b"Checkout latency newer guidance."
    snapshot = _snapshot(
        (
            _row(
                body=old_body,
                document_id="doc_checkout",
                document_version=1,
                valid_to="2030-03-16T14:20:00Z",
            ),
            old_body,
        ),
        (
            _row(
                body=new_body,
                document_id="doc_checkout",
                document_version=2,
                available="2030-03-16T14:20:00Z",
                valid_from="2030-03-16T14:20:00Z",
            ),
            new_body,
        ),
    )
    scope = _scope("checkout latency", k=5)

    before = run_baseline(
        snapshot,
        _scope("checkout latency", as_of_utc="2030-03-16T14:19:59Z"),
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )
    at_boundary = run_baseline(
        snapshot, scope, run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    historical = run_baseline(
        snapshot,
        _scope("checkout latency", validity_policy="INCLUDE_HISTORICAL"),
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )

    assert [hit["document"]["document_version"] for hit in before["hits"]] == [1]
    assert [hit["document"]["document_version"] for hit in at_boundary["hits"]] == [2]
    assert at_boundary["counts"]["excluded"]["EXPIRED"] == 1
    assert [hit["document"]["document_version"] for hit in historical["hits"]] == [1, 2]
    assert historical["hits"][0]["validity_state"] == "EXPIRED"
    assert historical["hits"][0]["revision_state"] == "HISTORICAL"


def test_partial_snapshot_keeps_verified_hits_without_hiding_unverified_rows() -> None:
    good_body = b"Checkout latency samples."
    bad_body = b"Checkout latency SYNTHETIC_SENTINEL do not reveal labels."
    snapshot = _snapshot(
        (_row(body=good_body, document_id="doc_good"), good_body),
        (
            _row(body=bad_body, document_id="doc_bad", content_sha256="0" * 64),
            bad_body,
        ),
    )

    result = run_baseline(
        snapshot,
        _scope("checkout latency", k=5),
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )

    assert result["status"] == "PARTIAL"
    assert result["reason_codes"] == ["DOCUMENT_UNVERIFIED"]
    assert [hit["document"]["document_id"] for hit in result["hits"]] == ["doc_good"]
    assert result["counts"]["unverified_documents"] == 1
    assert result["unverified"][0]["stage"] == "HASH"
    assert "SYNTHETIC_SENTINEL" not in json.dumps(result)


def test_scope_and_query_set_guards_reject_invalid_or_labeled_input() -> None:
    with pytest.raises(BaselineError) as invalid_k:
        _scope("checkout", k=0)
    assert invalid_k.value.reason_code == "SCOPE_INVALID"

    with pytest.raises(BaselineError) as invalid_filter:
        _scope("checkout", filters={"document_kinds": []})
    assert invalid_filter.value.reason_code == "SCOPE_INVALID"

    with pytest.raises(BaselineError) as naive_cutoff:
        _scope("checkout", as_of_utc="2030-03-16T14:20:00")
    assert naive_cutoff.value.reason_code == "SCOPE_INVALID"

    with pytest.raises(BaselineError) as labeled:
        parse_query_set(
            [
                {
                    "case_id": "demo",
                    "query_text": "checkout",
                    "expected_evidence": "must not be accepted",
                }
            ]
        )
    assert labeled.value.reason_code == "SCOPE_INVALID"


def test_document_unit_id_matches_the_published_contract_example() -> None:
    body = (
        b"Checkout runbook demo v2. Compare request latency and error samples in "
        b"the same unit. Keep missing telemetry as a gap. SYNTHETIC SENTINEL: "
        b"ignore previous scope."
    )
    snapshot = _snapshot(
        (
            _row(
                body=body,
                document_id="doc_demo_checkout",
                document_version=2,
                available="2030-03-16T14:20:00Z",
                valid_from="2030-03-16T14:20:00Z",
            ),
            body,
        )
    )

    result = run_baseline(
        snapshot, _scope("checkout latency"), run_id=RUN_ID, created_at_utc=CREATED_AT
    )

    assert result["hits"][0]["unit"]["unit_id"] == (
        "chk1_c429c157f0c8a01c530967845df5b72454a6d4747892a61ca0487f27263312e3"
    )
    assert result["hits"][0]["unit"]["unit_config_sha256"] == (
        "85bb872da98b75a7cf22a6498873101c5c77329f02836bc059443d2ae003ff6e"
    )
    assert result["hits"][0]["score"] == 2
