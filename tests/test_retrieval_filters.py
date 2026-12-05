"""Scope and as-of filtering over verified snapshot chunks."""

from __future__ import annotations

from hashlib import sha256

import pytest

from synthetic_incidents.corpus_contracts import CORPUS_VOLUME_URI, GOLD_MANIFEST_SPEC
from synthetic_incidents.retrieval_baseline import (
    BaselineError,
    QueryScope,
    query_tokens,
    run_baseline,
)
from synthetic_incidents.retrieval_chunking import ChunkConfig, build_chunk_index
from synthetic_incidents.retrieval_filters import (
    FILTER_CONTRACT_VERSION,
    NATIVE_CAPABILITY_CLAIM,
    POST_RANKING_STAGE,
    PRE_RANKING_STAGE,
    FilterError,
    compare_filter_scopes,
    filter_candidates,
    run_filtered_chunk_search,
    simulate_postfilter,
)
from synthetic_incidents.retrieval_metadata import (
    SERVICE_ASSIGNED,
    SERVICE_UNASSIGNED,
    build_metadata_index,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotError,
    SnapshotSelector,
    VerifiedSnapshot,
    read_snapshot,
)

BATCH_ID = "batch_demo_01"
MANIFEST_VERSION = "retrieval-demo-v1"
AS_OF = "2030-03-16T14:20:00Z"
CREATED_AT = "2030-03-16T15:00:00Z"
RUN_ID = "filters-test-run"
CHUNK_CONFIG = ChunkConfig()
PAYLOAD_SHA256 = sha256(b"synthetic source payload").hexdigest()
QUERY = "checkout latency"
RICH_QUERY = "checkout latency log delay"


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
    batch_id: str = BATCH_ID,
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
        "source_batch_id": batch_id,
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
    text: str = QUERY,
    *,
    k: int = 5,
    as_of: str = AS_OF,
    policy: str = "CURRENT_AT_AS_OF",
    filters: dict[str, object] | None = None,
) -> QueryScope:
    return QueryScope(
        query_text=text,
        as_of_utc=as_of,
        k=k,
        validity_policy=policy,
        filters=filters or {},
    )


def _search(
    snapshot: VerifiedSnapshot,
    scope: QueryScope,
    *,
    metadata: object = None,
    k: int | None = None,
) -> dict[str, object]:
    search_scope = _scope(
        scope.query_text,
        k=k or scope.k,
        as_of=scope.as_of_utc,
        policy=scope.validity_policy,
        filters=dict(scope.filters),
    )
    return run_filtered_chunk_search(
        snapshot,
        search_scope,
        CHUNK_CONFIG,
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
        metadata=metadata,  # type: ignore[arg-type]
    )


def _document_ids(envelope: dict[str, object]) -> list[str]:
    return [str(hit["document"]["document_id"]) for hit in envelope["hits"]]


def _versions(envelope: dict[str, object]) -> list[int]:
    return [int(hit["document"]["document_version"]) for hit in envelope["hits"]]


def _simple_pair() -> VerifiedSnapshot:
    runbook = b"# Runbook\ncheckout latency service steps."
    postmortem = b"# Postmortem\ncheckout latency queue incident."
    return _snapshot(
        (
            _row(body=runbook, document_id="doc_runbook", topic="checkout"),
            runbook,
        ),
        (
            _row(
                body=postmortem,
                document_id="doc_postmortem",
                kind="POSTMORTEM",
                service_id="svc_payments",
                topic="payments",
            ),
            postmortem,
        ),
    )


def test_kind_and_service_scope_filters_eligible_units() -> None:
    snapshot = _simple_pair()
    broad = _search(snapshot, _scope())
    assert _document_ids(broad) == ["doc_postmortem", "doc_runbook"]

    by_kind = _search(snapshot, _scope(filters={"document_kinds": ["RUNBOOK"]}))
    assert _document_ids(by_kind) == ["doc_runbook"]
    assert by_kind["hits"][0]["document"]["document_kind"] == "RUNBOOK"
    assert by_kind["counts"]["excluded"]["FILTERED"] == 1
    assert by_kind["filter_stage"]["stage"] == PRE_RANKING_STAGE
    assert by_kind["filter_stage"]["contract_version"] == FILTER_CONTRACT_VERSION

    by_service = _search(snapshot, _scope(filters={"service_id": "svc_payments"}))
    assert _document_ids(by_service) == ["doc_postmortem"]
    assert by_service["hits"][0]["document"]["service_id"] == "svc_payments"


def test_null_service_scope_selects_only_unassigned_documents() -> None:
    assigned = b"# Runbook\nrunbook onboarding service steps."
    unassigned = b"# Guideline\nrunbook onboarding general steps."
    snapshot = _snapshot(
        (_row(body=assigned, document_id="doc_assigned"), assigned),
        (
            _row(body=unassigned, document_id="doc_unassigned", service_id=None),
            unassigned,
        ),
    )
    metadata = build_metadata_index(snapshot, build_chunk_index(snapshot, CHUNK_CONFIG))

    broad = _search(snapshot, _scope("runbook onboarding"), metadata=metadata)
    assert set(_document_ids(broad)) == {"doc_assigned", "doc_unassigned"}
    assert {hit["metadata"]["service_binding"] for hit in broad["hits"]} == {
        SERVICE_ASSIGNED,
        SERVICE_UNASSIGNED,
    }

    null_only = _search(
        snapshot,
        _scope("runbook onboarding", filters={"service_id": None}),
        metadata=metadata,
    )
    assert _document_ids(null_only) == ["doc_unassigned"]
    assert null_only["hits"][0]["metadata"]["service_binding"] == SERVICE_UNASSIGNED
    assert null_only["hits"][0]["document"]["service_id"] is None

    assigned_only = _search(
        snapshot,
        _scope("runbook onboarding", filters={"service_id": "svc_checkout"}),
        metadata=metadata,
    )
    assert _document_ids(assigned_only) == ["doc_assigned"]
    assert assigned_only["hits"][0]["metadata"]["service_binding"] == SERVICE_ASSIGNED


def test_no_match_is_empty_and_never_padded() -> None:
    snapshot = _simple_pair()
    result = _search(snapshot, _scope("shard quorum rebalance", k=3))
    assert result["status"] == "EMPTY"
    assert result["hits"] == []
    assert result["reason_codes"] == ["NO_MATCH"]
    assert result["counts"]["matched_units"] == 0
    assert result["filter_stage"]["status"] == "READY"


def test_over_filter_is_all_filtered_out_and_not_an_error() -> None:
    snapshot = _simple_pair()
    result = _search(snapshot, _scope(filters={"service_id": "svc_absent"}))
    assert result["status"] == "EMPTY"
    assert result["reason_codes"] == ["ALL_FILTERED_OUT"]
    assert result["hits"] == []
    assert result["counts"]["excluded"]["FILTERED"] == 2
    assert result["counts"]["eligible_documents"] == 0

    broad = _search(snapshot, _scope())
    postfiltered = simulate_postfilter(
        broad, _scope(filters={"service_id": "svc_absent"})
    )
    assert postfiltered["status"] == "EMPTY"
    assert "ALL_FILTERED_OUT" in postfiltered["reason_codes"]
    assert postfiltered["hits"] == []
    assert postfiltered["filter_stage"]["source_returned"] > 0


def test_inclusive_availability_cutoff_and_half_open_validity() -> None:
    boundary = b"# Runbook\ncheckout latency at cutoff."
    late = b"# Runbook\ncheckout latency arriving late."
    future = b"# Runbook\ncheckout latency not yet effective."
    expired = b"# Runbook\ncheckout latency already expired."
    snapshot = _snapshot(
        (_row(body=boundary, document_id="doc_boundary", valid_from=AS_OF), boundary),
        (
            _row(
                body=late,
                document_id="doc_late",
                available="2030-03-16T14:20:01Z",
                valid_from=AS_OF,
            ),
            late,
        ),
        (
            _row(
                body=future,
                document_id="doc_future",
                valid_from="2030-03-16T14:20:01Z",
            ),
            future,
        ),
        (
            _row(
                body=expired,
                document_id="doc_expired",
                valid_to=AS_OF,
            ),
            expired,
        ),
    )
    at_cutoff = _search(snapshot, _scope())
    assert _document_ids(at_cutoff) == ["doc_boundary"]
    excluded = at_cutoff["counts"]["excluded"]
    assert excluded["NOT_YET_AVAILABLE"] == 1
    assert excluded["NOT_YET_VALID"] == 1
    assert excluded["EXPIRED"] == 1

    candidates = filter_candidates(snapshot, _scope())
    assert candidates.status == "READY"
    hit_document = at_cutoff["hits"][0]["document"]
    expected_key = (
        hit_document["document_id"],
        hit_document["document_version"],
        hit_document["manifest_version"],
        hit_document["source_version"],
    )
    assert candidates.eligible_keys == frozenset({expected_key})

    later = _search(snapshot, _scope(as_of="2030-03-16T14:20:01Z"))
    assert "doc_late" in _document_ids(later)
    assert "doc_expired" not in _document_ids(later)


def test_newer_revision_after_cutoff_is_never_a_candidate() -> None:
    old_body = b"# Runbook\ncheckout latency older note."
    new_body = b"# Runbook\ncheckout latency log delay fresh score boost."
    snapshot = _snapshot(
        (_row(body=old_body, document_id="doc_checkout", document_version=1), old_body),
        (
            _row(
                body=new_body,
                document_id="doc_checkout",
                document_version=2,
                available="2030-03-16T14:30:00Z",
            ),
            new_body,
        ),
    )
    old_score = len(query_tokens(RICH_QUERY) & query_tokens(old_body.decode("utf-8")))
    new_score = len(query_tokens(RICH_QUERY) & query_tokens(new_body.decode("utf-8")))
    assert new_score > old_score

    result = _search(snapshot, _scope(RICH_QUERY))
    assert _versions(result) == [1]
    assert result["counts"]["excluded"]["NOT_YET_AVAILABLE"] == 1
    assert result["hits"][0]["document"]["source_available_at_utc"] <= AS_OF


def test_historical_version_is_selected_regardless_of_newer_score() -> None:
    old_body = b"# Postmortem\ncheckout latency historical incident."
    new_body = b"# Runbook\ncheckout latency log delay current high score."
    snapshot = _snapshot(
        (
            _row(
                body=old_body,
                document_id="doc_checkout",
                document_version=1,
                kind="POSTMORTEM",
                valid_to="2030-03-15T00:00:00Z",
            ),
            old_body,
        ),
        (
            _row(
                body=new_body,
                document_id="doc_checkout",
                document_version=2,
                available="2030-03-16T18:00:00Z",
            ),
            new_body,
        ),
    )
    assert len(query_tokens(RICH_QUERY) & query_tokens(new_body.decode("utf-8"))) > len(
        query_tokens(RICH_QUERY) & query_tokens(old_body.decode("utf-8"))
    )

    current = _search(snapshot, _scope(RICH_QUERY, k=2))
    assert current["status"] == "EMPTY"
    assert current["reason_codes"] == ["NO_ELIGIBLE_DOCUMENTS"]
    assert current["counts"]["excluded"]["EXPIRED"] == 1
    assert current["counts"]["excluded"]["NOT_YET_AVAILABLE"] == 1

    historical = _search(snapshot, _scope(RICH_QUERY, k=2, policy="INCLUDE_HISTORICAL"))
    assert _versions(historical) == [1]
    assert historical["hits"][0]["validity_state"] == "EXPIRED"
    assert historical["hits"][0]["revision_state"] == "HISTORICAL"
    assert historical["hits"][0]["document"]["document_kind"] == "POSTMORTEM"
    assert historical["counts"]["historical_included"] == 1


def test_no_automatic_scope_broadening_when_results_are_fewer_than_k() -> None:
    first = b"# Runbook\ncheckout latency first service note."
    second = b"# Runbook\ncheckout latency second service note."
    outside = b"# Runbook\ncheckout latency outside service note."
    snapshot = _snapshot(
        (_row(body=first, document_id="doc_first"), first),
        (_row(body=second, document_id="doc_second"), second),
        (
            _row(body=outside, document_id="doc_outside", service_id="svc_other"),
            outside,
        ),
    )
    broad = _search(snapshot, _scope(k=3))
    narrow = _search(snapshot, _scope(k=3, filters={"service_id": "svc_checkout"}))
    assert broad["status"] == "HIT"
    assert len(broad["hits"]) == 3
    assert narrow["status"] == "HIT"
    assert len(narrow["hits"]) == 2
    assert "doc_outside" not in _document_ids(narrow)

    empty_narrow = _search(snapshot, _scope(k=3, filters={"service_id": "svc_absent"}))
    assert empty_narrow["status"] == "EMPTY"
    assert empty_narrow["hits"] == []

    comparison = compare_filter_scopes(broad, narrow)["filter_comparison"]
    assert comparison["changed_factor"] == "FILTERS_ONLY"
    assert comparison["broadening_detected"] is False
    assert comparison["score_comparison"] == "NOT_PERFORMED"
    assert comparison["frozen_scope"]["k"] == 3
    assert comparison["narrow"]["returned"] == 2


def test_strict_filter_allowlist_rejects_unknown_fields_and_kinds() -> None:
    for filters, k, as_of in (
        ({"unexpected": "value"}, 3, AS_OF),
        ({"document_kinds": ["SUMMARY"]}, 3, AS_OF),
        ({"document_kinds": []}, 3, AS_OF),
        ({"service_id": ""}, 3, AS_OF),
        ({}, 0, AS_OF),
        ({}, 3, "2030-03-16 14:20:00"),
    ):
        with pytest.raises(BaselineError) as error:
            _scope(filters=filters, k=k, as_of=as_of)
        assert error.value.reason_code == "SCOPE_INVALID"

    snapshot = _simple_pair()
    with pytest.raises(FilterError) as error:
        run_filtered_chunk_search(
            snapshot,
            {"query_text": QUERY, "as_of_utc": AS_OF, "k": 1},  # type: ignore[arg-type]
            CHUNK_CONFIG,
            run_id=RUN_ID,
        )
    assert error.value.reason_code == "SCOPE_INVALID"

    other_kind = b"# Advisory\ncheckout latency advisory."
    with pytest.raises(SnapshotError) as error:
        _snapshot(
            (
                _row(body=other_kind, document_id="doc_other", kind="ADVISORY"),
                other_kind,
            )
        )
    assert error.value.reason_code == "SNAPSHOT_KIND_NOT_ALLOWED"


def test_postfilter_removes_out_of_scope_hits_without_backfill() -> None:
    in_scope = b"# Runbook\ncheckout latency first service note."
    out_scope = b"# Runbook\ncheckout latency second service note."
    not_backfilled = b"# Runbook\ncheckout latency third service note."
    snapshot = _snapshot(
        (_row(body=in_scope, document_id="doc_a"), in_scope),
        (_row(body=out_scope, document_id="doc_b", service_id="svc_other"), out_scope),
        (
            _row(body=not_backfilled, document_id="doc_c", service_id="svc_other"),
            not_backfilled,
        ),
    )
    broad = _search(snapshot, _scope(k=2))
    assert len(broad["hits"]) == 2

    narrow_scope = _scope(k=2, filters={"service_id": "svc_checkout"})
    postfiltered = simulate_postfilter(broad, narrow_scope)
    assert _document_ids(postfiltered) == ["doc_a"]
    assert postfiltered["status"] == "HIT"
    assert postfiltered["hits"][0]["rank"] == broad["hits"][0]["rank"]
    assert postfiltered["counts"]["returned"] == 1 < narrow_scope.k
    stage = postfiltered["filter_stage"]
    assert stage["stage"] == POST_RANKING_STAGE
    assert stage["native_capability_claim"] == NATIVE_CAPABILITY_CLAIM
    assert stage["backfill"] is False
    assert stage["source_returned"] == 2
    assert stage["removed_by_reason"] == {"FILTERED": 1}
    assert "fewer than k" in stage["recall_impact"]["note"]
    assert all(
        hit["document"]["service_id"] == "svc_checkout" for hit in postfiltered["hits"]
    )

    narrow = _search(snapshot, narrow_scope)
    comparison = compare_filter_scopes(broad, narrow, postfiltered=postfiltered)
    assert comparison["filter_comparison"]["postfiltered"]["returned"] == 1
    assert comparison["filter_comparison"]["broadening_detected"] is False


def test_metadata_projection_does_not_filter_or_reorder_candidates() -> None:
    snapshot = _simple_pair()
    metadata = build_metadata_index(snapshot, build_chunk_index(snapshot, CHUNK_CONFIG))
    scoped = _scope(filters={"document_kinds": ["RUNBOOK"]})
    plain = _search(snapshot, scoped)
    projected = _search(snapshot, scoped, metadata=metadata)
    assert (
        plain["hits"][0]["unit"]["unit_id"] == projected["hits"][0]["unit"]["unit_id"]
    )
    assert plain["hits"][0]["rank"] == projected["hits"][0]["rank"]
    assert projected["metadata_projection"]["rank_effect"] == "NONE"
    assert "metadata" in projected["hits"][0]

    baseline = run_baseline(
        snapshot,
        scoped,
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )
    assert _document_ids(baseline) == _document_ids(projected)


def test_comparison_rejects_a_scope_that_is_not_a_filter_restriction() -> None:
    snapshot = _simple_pair()
    broad = _search(snapshot, _scope(filters={"service_id": "svc_checkout"}))
    other = _search(snapshot, _scope(filters={"service_id": "svc_payments"}))
    with pytest.raises(FilterError) as error:
        compare_filter_scopes(broad, other)
    assert error.value.reason_code == "FILTER_COMPARISON_INVALID"

    later = _search(snapshot, _scope(as_of="2030-03-16T15:00:00Z"))
    with pytest.raises(FilterError) as error:
        compare_filter_scopes(broad, later)
    assert error.value.reason_code == "FILTER_COMPARISON_INVALID"


def test_inverted_scope_is_rejected_in_comparison_and_postfilter() -> None:
    snapshot = _simple_pair()
    restricted = _search(snapshot, _scope(filters={"service_id": "svc_checkout"}))
    with pytest.raises(FilterError) as error:
        compare_filter_scopes(restricted, _search(snapshot, _scope()))
    assert error.value.reason_code == "FILTER_COMPARISON_INVALID"

    with pytest.raises(FilterError) as error:
        simulate_postfilter(restricted, _scope())
    assert error.value.reason_code == "SCOPE_INVALID"
