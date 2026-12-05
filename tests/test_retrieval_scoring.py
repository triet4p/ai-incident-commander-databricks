"""Local retrieval-only scoring against private expected evidence."""

from __future__ import annotations

import copy
import json
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest

from synthetic_incidents.cli import main
from synthetic_incidents.corpus_contracts import (
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
)
from synthetic_incidents.retrieval_baseline import QueryScope
from synthetic_incidents.retrieval_chunking import ChunkConfig, run_chunk_search
from synthetic_incidents.retrieval_expected import (
    parse_expected_set,
    validate_expected_against_snapshot,
    validate_evaluator_mapping,
)
from synthetic_incidents.retrieval_export import export_scoring_result
from synthetic_incidents.retrieval_scoring import score_export, score_retrieval
from synthetic_incidents.retrieval_scoring_contract import ScoringError
from synthetic_incidents.retrieval_snapshot import (
    SnapshotSelector,
    read_snapshot,
)

BATCH_ID = "batch_demo_01"
MANIFEST_VERSION = "retrieval-demo-v1"
AS_OF = "2030-03-16T14:20:00Z"
CREATED_AT = "2030-03-16T15:00:00Z"
RUN_ID = "scoring-test-run"
PAYLOAD_SHA256 = sha256(b"synthetic scoring payload").hexdigest()
SENTINEL = "SCORING_PRIVATE_SENTINEL_fixture_only"


def _row(
    *,
    body: bytes,
    document_id: str,
    document_version: int = 1,
    service_id: str | None = "svc_checkout",
    topic: str = "checkout",
    available: str = "2030-03-16T12:00:00Z",
    valid_from: str = "2030-03-16T00:00:00Z",
    valid_to: str | None = None,
) -> dict[str, object]:
    digest = sha256(body).hexdigest()
    filename = f"{document_id}-v{document_version}-s1-{digest}.md"
    values: dict[str, object] = {
        "document_id": document_id,
        "document_version": document_version,
        "manifest_version": MANIFEST_VERSION,
        "source_version": 1,
        "document_kind": "RUNBOOK",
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


def _snapshot(*rows: tuple[dict[str, object], bytes]):
    manifest_rows = [row for row, _ in rows]
    files = {str(row["uri"]): body for row, body in rows}
    return read_snapshot(
        SnapshotSelector(BATCH_ID, MANIFEST_VERSION),
        manifest_rows,
        lambda uri: files[uri],
    )


def _chunk_envelope(snapshot, query: str, k: int = 5):
    config = ChunkConfig(strategy="size", max_bytes=40, overlap_bytes=10)
    return run_chunk_search(
        snapshot,
        QueryScope(query_text=query, as_of_utc=AS_OF, k=k),
        config,
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )


def _expected_case(
    snapshot,
    query: str,
    *,
    answerability: str = "EVIDENCE",
    evidence: list[dict[str, object]] | None = None,
    k: int = 5,
    case_id: str = "case-synthetic",
) -> dict[str, object]:
    return {
        "case_id": case_id,
        "answerability": answerability,
        "query_sha256": sha256(query.encode("utf-8")).hexdigest(),
        "as_of_utc": AS_OF,
        "validity_policy": "CURRENT_AT_AS_OF",
        "filters": {},
        "k": k,
        "snapshot": {
            "batch_id": BATCH_ID,
            "manifest_version": MANIFEST_VERSION,
            "snapshot_sha256": snapshot.snapshot_sha256,
        },
        "expected_evidence": evidence or [],
    }


def _evidence(
    *,
    body: bytes,
    document_id: str = "doc_a",
    document_version: int = 1,
    grain: str = "DOCUMENT",
    byte_start: int | None = None,
    byte_end: int | None = None,
) -> dict[str, object]:
    return {
        "document_id": document_id,
        "document_version": document_version,
        "manifest_version": MANIFEST_VERSION,
        "content_sha256": sha256(body).hexdigest(),
        "grain": grain,
        "byte_start": byte_start,
        "byte_end": byte_end,
        "source_record_ids": ["metric-synthetic-reference"],
        "mapping_basis": (
            "Authored from the evaluator case scope and the verified runbook body; "
            f"not selected by a retrieval rank. {SENTINEL}"
        ),
    }


def _expected_set(case: dict[str, object]) -> object:
    return parse_expected_set(
        {
            "schema_version": "retrieval-scoring-v1",
            "expected_set_version": "synthetic-expected-v1",
            "mapping_note": "inline fixture only",
            "cases": [case],
        }
    )


def test_overlapping_duplicate_chunks_count_one_expected_span() -> None:
    body = b"checkout latency first window. checkout latency second window with more detail."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    envelope = _chunk_envelope(snapshot, "checkout latency")
    assert len(envelope["hits"]) >= 2
    assert {hit["document"]["document_id"] for hit in envelope["hits"]} == {"doc_a"}

    # The expected span is contained in both overlapping chunks. It must count
    # once, while the second hit is reported as duplicate overlap, not recall.
    case = _expected_case(
        snapshot,
        "checkout latency",
        evidence=[
            _evidence(
                body=body,
                grain="SPAN",
                byte_start=30,
                byte_end=40,
            )
        ],
    )
    score = score_export(_expected_set(case), envelope)

    assert score.scorable is True
    assert score.expected_units == 1
    assert score.matched_units == 1
    assert score.duplicate_overlap_hits == len(envelope["hits"]) - 1
    assert score.hit_at_k == 1
    assert score.recall_at_k == 1.0
    assert score.first_valid_rank == 1


def test_empty_result_is_a_miss_for_an_evidence_case() -> None:
    body = b"checkout latency runbook guidance."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    envelope = _chunk_envelope(snapshot, "shard quorum rebalance")
    assert envelope["status"] == "EMPTY"

    case = _expected_case(snapshot, "shard quorum rebalance", evidence=[_evidence(body=body)])
    score = score_export(_expected_set(case), envelope)

    assert score.scorable is True
    assert score.matched_units == 0
    assert score.hit_at_k == 0
    assert score.recall_at_k == 0.0
    assert score.first_valid_rank is None
    assert score.mrr == 0.0
    assert score.reason_codes == ("NO_MATCH",)


def test_wrong_revision_hit_is_not_a_valid_hit() -> None:
    v1 = b"checkout latency runbook older revision."
    v2 = b"payments adapter runbook newer revision."
    snapshot = _snapshot(
        (
            _row(body=v1, document_id="doc_a", document_version=1),
            v1,
        ),
        (
            _row(body=v2, document_id="doc_a", document_version=2),
            v2,
        ),
    )
    envelope = _chunk_envelope(snapshot, "checkout latency")
    assert envelope["hits"][0]["document"]["document_version"] == 1

    case = _expected_case(
        snapshot,
        "checkout latency",
        evidence=[
            _evidence(
                body=v2,
                document_id="doc_a",
                document_version=2,
            )
        ],
    )
    score = score_export(_expected_set(case), envelope)

    assert score.scorable is True
    assert score.matched_units == 0
    assert score.hit_at_k == 0
    assert score.recall_at_k == 0.0
    assert score.wrong_revision_count == 1


def test_no_answer_case_reports_empty_and_false_positive_separately() -> None:
    body = b"checkout latency runbook guidance."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    empty = _chunk_envelope(snapshot, "shard quorum rebalance")
    hit = _chunk_envelope(snapshot, "checkout latency")

    empty_case = _expected_case(
        snapshot,
        "shard quorum rebalance",
        answerability="NO_ANSWER",
        case_id="case-empty",
    )
    empty_score = score_export(_expected_set(empty_case), empty)
    assert empty_score.scorable is True
    assert empty_score.empty_correct == 1
    assert empty_score.false_positive_count == 0
    assert empty_score.hit_at_k is None
    assert empty_score.recall_at_k is None

    hit_case = _expected_case(
        snapshot,
        "checkout latency",
        answerability="NO_ANSWER",
        case_id="case-false-positive",
    )
    hit_score = score_export(_expected_set(hit_case), hit)
    assert hit_score.scorable is True
    assert hit_score.empty_correct == 0
    assert hit_score.false_positive_count == len(hit["hits"])
    assert hit_score.hit_at_k is None
    assert hit_score.recall_at_k is None


def test_partial_and_error_runs_leave_zero_denominators_unset() -> None:
    body = b"checkout latency runbook guidance."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    partial = _chunk_envelope(snapshot, "checkout latency")
    partial = copy.deepcopy(partial)
    partial["status"] = "PARTIAL"
    partial["reason_codes"] = ["DOCUMENT_UNVERIFIED"]
    partial["hits"] = []

    error_case = _expected_case(
        snapshot,
        "shard quorum rebalance",
        answerability="NO_ANSWER",
        case_id="case-error",
    )
    error = _chunk_envelope(snapshot, "shard quorum rebalance")
    error = copy.deepcopy(error)
    error["status"] = "ERROR"
    error["reason_codes"] = ["ENGINE_FAILURE"]
    error["hits"] = []
    error["query"]["text_sha256"] = error_case["query_sha256"]

    evidence_case = _expected_case(
        snapshot,
        "checkout latency",
        evidence=[_evidence(body=body)],
        case_id="case-partial",
    )
    expected = parse_expected_set(
        {
            "schema_version": "retrieval-scoring-v1",
            "expected_set_version": "synthetic-expected-v1",
            "cases": [evidence_case, error_case],
        }
    )
    report = score_retrieval(expected, [partial, error])
    summary = report.summary()

    assert summary["denominators"]["evidence_cases"] == 0
    assert summary["denominators"]["expected_units"] == 0
    assert summary["denominators"]["partial_cases"] == 1
    assert summary["denominators"]["error_cases"] == 1
    assert summary["metrics"]["hit_at_k"] is None
    assert summary["metrics"]["recall_at_k"] is None
    assert summary["metrics"]["mrr"] is None
    assert "n/a" in report.render()


def test_export_allowlist_drops_snippet_metadata_and_sentinel() -> None:
    body = f"checkout latency {SENTINEL}".encode()
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    envelope = _chunk_envelope(snapshot, "checkout latency")
    envelope["evaluator_label"] = SENTINEL
    for hit in envelope["hits"]:
        hit["snippet"] = SENTINEL
        hit["metadata"] = {"private": SENTINEL}

    exported = export_scoring_result(envelope)
    serialized = json.dumps(exported, sort_keys=True)

    assert "evaluator_label" not in exported
    assert "snippet" not in exported["hits"][0]
    assert "metadata" not in exported["hits"][0]
    assert SENTINEL not in serialized
    assert exported["scoring_export_version"] == "retrieval-scoring-export-v1"


def test_scope_mismatch_is_rejected_before_scoring() -> None:
    body = b"checkout latency runbook guidance."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    envelope = _chunk_envelope(snapshot, "checkout latency")
    case = _expected_case(
        snapshot,
        "checkout latency",
        evidence=[_evidence(body=body)],
    )
    case["k"] = 3

    with pytest.raises(ScoringError, match="k"):
        score_export(_expected_set(case), envelope)


def test_expected_mapping_requires_basis_and_evaluator_references() -> None:
    body = b"checkout latency runbook guidance."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    case = _expected_case(
        snapshot,
        "checkout latency",
        evidence=[_evidence(body=body)],
    )

    missing_basis = copy.deepcopy(case)
    del missing_basis["expected_evidence"][0]["mapping_basis"]
    with pytest.raises(ScoringError, match="incomplete"):
        parse_expected_set(
            {
                "schema_version": "retrieval-scoring-v1",
                "expected_set_version": "synthetic-expected-v1",
                "cases": [missing_basis],
            }
        )

    empty_refs = copy.deepcopy(case)
    empty_refs["expected_evidence"][0]["source_record_ids"] = []
    with pytest.raises(ScoringError, match="source_record_id"):
        parse_expected_set(
            {
                "schema_version": "retrieval-scoring-v1",
                "expected_set_version": "synthetic-expected-v1",
                "cases": [empty_refs],
            }
        )


def test_expected_span_validates_against_the_verified_snapshot() -> None:
    body = b"checkout latency runbook guidance."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    case = _expected_case(
        snapshot,
        "checkout latency",
        evidence=[
            _evidence(body=body, grain="SPAN", byte_start=0, byte_end=8)
        ],
    )

    validate_expected_against_snapshot(_expected_set(case), snapshot)

    bad_span = copy.deepcopy(case)
    bad_span["expected_evidence"][0]["byte_end"] = 999
    with pytest.raises(ScoringError, match="exceeds the document"):
        validate_expected_against_snapshot(_expected_set(bad_span), snapshot)

    bad_hash = copy.deepcopy(case)
    bad_hash["expected_evidence"][0]["content_sha256"] = "0" * 64
    with pytest.raises(ScoringError, match="not one verified document"):
        validate_expected_against_snapshot(_expected_set(bad_hash), snapshot)


def test_evaluator_mapping_accepts_only_expected_timeline_references() -> None:
    body = b"checkout latency runbook guidance."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    evidence = _evidence(body=body)
    evidence["source_record_ids"] = ["metric-known"]
    case = _expected_case(snapshot, "checkout latency", evidence=[evidence])
    expected = _expected_set(case)
    evaluator = SimpleNamespace(
        cases=[
            SimpleNamespace(
                case_id="case-synthetic",
                expected_timeline=[
                    SimpleNamespace(source_record_id="metric-known"),
                ],
            )
        ]
    )

    validate_evaluator_mapping(expected, evaluator)

    evidence["source_record_ids"] = ["metric-not-in-evaluator"]
    unknown = _expected_set(case)
    with pytest.raises(ScoringError, match="outside the evaluator expected timeline"):
        validate_evaluator_mapping(unknown, evaluator)


def test_cli_prints_no_labels_and_writes_a_leak_safe_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    body = b"checkout latency runbook guidance."
    snapshot = _snapshot((_row(body=body, document_id="doc_a"), body))
    envelope = _chunk_envelope(snapshot, "checkout latency")
    case = _expected_case(snapshot, "checkout latency", evidence=[_evidence(body=body)])
    expected_path = tmp_path / "expected.json"
    expected_path.write_text(
        json.dumps(
            {
                "schema_version": "retrieval-scoring-v1",
                "expected_set_version": "synthetic-expected-v1",
                "cases": [case],
            }
        ),
        encoding="utf-8",
    )
    results_path = tmp_path / "results.json"
    results_path.write_text(json.dumps({"results": [envelope]}), encoding="utf-8")
    summary_path = tmp_path / "summary.json"

    exit_code = main(
        [
            "score-retrieval",
            "--expected-set",
            str(expected_path),
            "--results",
            str(results_path),
            "--summary-out",
            str(summary_path),
        ]
    )

    output = capsys.readouterr().out
    summary = summary_path.read_text(encoding="utf-8")
    assert exit_code == 0
    assert "No labels or expected evidence IDs were printed." in output
    assert "hit@k=1.0000" in output
    assert SENTINEL not in output
    assert SENTINEL not in summary
    assert "expected_evidence" not in summary
    assert json.loads(summary)["denominators"]["evidence_cases"] == 1
