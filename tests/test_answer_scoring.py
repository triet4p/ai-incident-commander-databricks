"""Answer scoring contract: freeze/pin rejection, split lock, grounding levels."""

from __future__ import annotations

import copy

from synthetic_incidents.answer_scoring import (
    EVALUATOR_VERSION,
    RUBRIC_VERSION,
    case_set_sha256,
    freeze_id_of,
    score_answer_bundle,
)

CUTOFF = "2030-04-15T14:20:00Z"
PINS = {
    "batch_id": "batch-x",
    "snapshot_sha256": "snap-x",
    "cutoff_utc": CUTOFF,
    "incident_id": "incident-x",
}


def _labels_cases() -> list[dict]:
    return [
        {
            "case_id": "case-grounded",
            "split": "dev",
            "kind": "answer",
            "claims": {"c1": "correct", "c2": "correct"},
            "citation_support": {"c1": ["ev-1"], "c2": ["ev-2"]},
            "critical_evidence": [
                {"evidence_key": "ev-1", "available_at_utc": "2030-04-15T14:00:00Z", "in_scope": True},
                {"evidence_key": "ev-2", "available_at_utc": "2030-04-15T14:00:00Z", "in_scope": True},
                {"evidence_key": "ev-late", "available_at_utc": "2030-04-15T15:00:00Z", "in_scope": True},
                {"evidence_key": "ev-unused", "available_at_utc": "2030-04-15T14:00:00Z", "in_scope": True},
            ],
            "expected_gap": False,
        },
        {
            "case_id": "case-unsupported-ref",
            "split": "dev",
            "kind": "answer",
            "claims": {"c3": "correct", "c4": "contradicted", "c5": "insufficient_evidence"},
            "citation_support": {"c3": ["ev-other"], "c4": ["ev-9"], "c5": []},
            "critical_evidence": [
                {"evidence_key": "ev-9", "available_at_utc": "2030-04-15T14:00:00Z", "in_scope": True},
            ],
            "expected_gap": True,
        },
        {
            "case_id": "case-transport",
            "split": "dev",
            "kind": "answer",
            "claims": {"c6": "correct"},
            "citation_support": {"c6": ["ev-6"]},
            "critical_evidence": [],
            "expected_gap": False,
        },
        {
            "case_id": "case-uc",
            "split": "dev",
            "kind": "uc_contract",
            "claims": {},
            "citation_support": {},
            "critical_evidence": [],
            "expected_gap": False,
        },
    ]


def _freeze(cases: list[dict], split: str = "dev") -> dict:
    freeze = {
        "schema": "answer-scoring-freeze/v1",
        "rubric_version": RUBRIC_VERSION,
        "labels_version": "labels-test-v1",
        "evaluator_version": EVALUATOR_VERSION,
        "split": split,
        "case_set_sha256": case_set_sha256(cases),
        "case_ids": [str(case["case_id"]) for case in cases],
        "pins": dict(PINS),
        "allowed_diff_keys": ["run_id", "source_sha256"],
    }
    freeze["freeze_id"] = freeze_id_of(freeze)
    return freeze


def _labels(cases: list[dict], freeze_id: str, split: str = "dev") -> dict:
    return {
        "schema": "answer-labels/v1",
        "labels_version": "labels-test-v1",
        "freeze_id": freeze_id,
        "split": split,
        "cases": cases,
    }


def _producer() -> dict:
    return {
        "schema": "answer-producer-output/v1",
        "split": "dev",
        "cases": [
            {
                "case_id": "case-grounded",
                "split": "dev",
                "status": "PUBLISHED",
                "pins": {**PINS, "run_id": "r1", "source_sha256": "aaa"},
                "claims": [
                    {"claim_id": "c1", "section": "OBSERVED", "citations": [{"citation_id": "cit1_a", "evidence_key": "ev-1"}]},
                    {"claim_id": "c2", "section": "TIMELINE", "citations": [{"citation_id": "cit1_b", "evidence_key": "ev-2"}]},
                ],
                "grants": {"cit1_a": "ev-1", "cit1_b": "ev-2"},
                "delivered_evidence_keys": ["ev-1", "ev-2", "ev-unused"],
                "trace_complete": True,
                "gap_claim_present": False,
                "metrics": {"end_to_end_ms": 1200, "tool_calls": 3},
            },
            {
                "case_id": "case-unsupported-ref",
                "split": "dev",
                "status": "PUBLISHED",
                "pins": dict(PINS),
                "claims": [
                    # Real, granted, delivered ref — but it does not support c3.
                    {"claim_id": "c3", "section": "OBSERVED", "citations": [{"citation_id": "cit1_c", "evidence_key": "ev-9"}]},
                    {"claim_id": "c4", "section": "OBSERVED", "citations": [{"citation_id": "cit1_x", "evidence_key": "ev-9"}]},
                    {"claim_id": "c5", "section": "OBSERVED", "citations": []},
                ],
                "grants": {"cit1_c": "ev-9", "cit1_x": "ev-9"},
                "delivered_evidence_keys": ["ev-9"],
                "trace_complete": True,
                "gap_claim_present": True,
                "metrics": {},
            },
            {
                "case_id": "case-transport",
                "split": "dev",
                "status": "TRANSPORT_FAILED",
                "pins": dict(PINS),
                "claims": [],
                "grants": {},
                "delivered_evidence_keys": [],
                "trace_complete": False,
            },
            {
                "case_id": "case-uc",
                "split": "dev",
                "status": "PUBLISHED",
                "pins": dict(PINS),
                "claims": [],
                "grants": {},
                "delivered_evidence_keys": [],
                "trace_complete": True,
                "uc_checks": {
                    "schema_valid": True,
                    "scope_ok": True,
                    "ref_valid": True,
                    "out_of_contract_rejected": True,
                },
            },
        ],
    }


def _bundle():
    cases = _labels_cases()
    freeze = _freeze(cases)
    return freeze, _labels(cases, freeze["freeze_id"]), _producer()


def test_scores_grounded_and_unsupported_ref_distinctly():
    freeze, labels, producer = _bundle()
    result = score_answer_bundle(freeze, labels, producer)
    assert result["status"] == "PASS"
    aggregate = result["aggregate"]
    # c1, c2 grounded+correct; c3 correct label but its ref does not support it.
    assert aggregate["correct_and_grounded"] == 2
    assert aggregate["valid_ref_not_supporting"] == 1
    assert aggregate["correct"] == 3
    assert aggregate["contradicted"] == 1
    assert aggregate["insufficient_evidence"] == 1
    assert aggregate["missing_citation"] == 1
    assert aggregate["correct_rate_directional"] == 3 / 4
    cases = {case["case_id"]: case for case in result["cases"]}
    coverage = cases["case-grounded"]["result"]["coverage"]
    assert coverage["present_used"] == 2
    assert coverage["present_not_used"] == 1
    assert coverage["unavailable_at_cutoff"] == 1
    assert coverage["available_at_cutoff"] == 3
    unsupported = cases["case-unsupported-ref"]["result"]
    assert unsupported["gap_expression"] == "correct"
    assert result["uc_aggregate"] == {"cases_scored": 1, "checks_passed": 4, "checks_total": 4}
    assert aggregate["cases_scored"] == 2
    assert aggregate["cases_with_end_to_end_ms"] == 1


def test_transport_failed_is_not_scored_not_zero():
    freeze, labels, producer = _bundle()
    result = score_answer_bundle(freeze, labels, producer)
    assert result["not_scored"] == {"transport_failed": 1, "missing": 0, "error": 0}
    cases = {case["case_id"]: case for case in result["cases"]}
    assert cases["case-transport"]["status"] == "NOT_SCORED_TRANSPORT_FAILED"


def test_missing_producer_case_is_not_scored():
    freeze, labels, producer = _bundle()
    producer["cases"] = [c for c in producer["cases"] if c["case_id"] != "case-uc"]
    result = score_answer_bundle(freeze, labels, producer)
    assert result["not_scored"]["missing"] == 1


def test_pin_mismatch_rejects_only_that_case():
    freeze, labels, producer = _bundle()
    producer["cases"][0]["pins"]["snapshot_sha256"] = "snap-other"
    result = score_answer_bundle(freeze, labels, producer)
    assert result["status"] == "PASS"
    assert result["rejected_cases"] == [
        {"case_id": "case-grounded", "reason": "PIN_MISMATCH", "keys": ["snapshot_sha256"]}
    ]
    assert result["aggregate"]["cases_scored"] == 1
    assert result["aggregate"]["correct_and_grounded"] == 0


def test_allowed_diff_keys_do_not_reject():
    freeze, labels, producer = _bundle()
    producer["cases"][0]["pins"]["source_sha256"] = "completely-different"
    result = score_answer_bundle(freeze, labels, producer)
    assert result["rejected_cases"] == []


def test_tampered_freeze_is_rejected_wholesale():
    freeze, labels, producer = _bundle()
    freeze = copy.deepcopy(freeze)
    freeze["pins"]["snapshot_sha256"] = "tampered"
    result = score_answer_bundle(freeze, labels, producer)
    assert result["status"] == "REJECTED"
    assert "FREEZE_ID" in result["rejections"]
    assert result["scoring_executed"] is False


def test_rubric_version_drift_is_rejected():
    freeze, labels, producer = _bundle()
    freeze = copy.deepcopy(freeze)
    freeze["rubric_version"] = "answer-scoring-rubric/v99"
    freeze["freeze_id"] = freeze_id_of(freeze)
    labels["freeze_id"] = freeze["freeze_id"]
    result = score_answer_bundle(freeze, labels, producer)
    assert result["status"] == "REJECTED"
    assert "RUBRIC_VERSION" in result["rejections"]
    assert result["scoring_executed"] is False


def test_labels_version_drift_is_rejected():
    freeze, labels, producer = _bundle()
    labels = copy.deepcopy(labels)
    labels["labels_version"] = "labels-other"
    result = score_answer_bundle(freeze, labels, producer)
    assert result["status"] == "REJECTED"
    assert "LABELS_VERSION" in result["rejections"]


def test_case_set_tampering_is_rejected():
    freeze, labels, producer = _bundle()
    labels = copy.deepcopy(labels)
    labels["cases"][0]["claims"]["c1"] = "contradicted"
    result = score_answer_bundle(freeze, labels, producer)
    assert result["status"] == "REJECTED"
    assert "CASE_SET" in result["rejections"]


def test_holdout_locked_without_open_flag_and_opened_with_it():
    cases = _labels_cases()
    for case in cases:
        case["split"] = "holdout"
    freeze = _freeze(cases, split="holdout")
    labels = _labels(cases, freeze["freeze_id"], split="holdout")
    producer = _producer()
    producer["split"] = "holdout"
    for case in producer["cases"]:
        case["split"] = "holdout"
    locked = score_answer_bundle(freeze, labels, producer)
    assert locked["status"] == "HOLDOUT_LOCKED"
    assert locked["scoring_executed"] is False
    assert locked["holdout_opened"] is False
    opened = score_answer_bundle(freeze, labels, producer, open_holdout=True)
    assert opened["status"] == "PASS"
    assert opened["holdout_opened"] is True


def test_mixed_split_labels_are_rejected():
    freeze, labels, producer = _bundle()
    labels = copy.deepcopy(labels)
    labels["cases"][0]["split"] = "holdout"
    freeze = copy.deepcopy(freeze)
    freeze["case_set_sha256"] = case_set_sha256(labels["cases"])
    freeze["freeze_id"] = freeze_id_of(freeze)
    labels["freeze_id"] = freeze["freeze_id"]
    result = score_answer_bundle(freeze, labels, producer)
    assert result["status"] == "REJECTED"
    assert "MIXED_SPLIT" in result["rejections"]


def test_untraceable_critical_evidence_when_trace_incomplete():
    freeze, labels, producer = _bundle()
    ground = producer["cases"][0]
    ground["delivered_evidence_keys"] = ["ev-1"]
    ground["claims"] = ground["claims"][:1]
    ground["trace_complete"] = False
    result = score_answer_bundle(freeze, labels, producer)
    cases = {case["case_id"]: case for case in result["cases"]}
    coverage = cases["case-grounded"]["result"]["coverage"]
    assert coverage["untraceable"] == 2
    assert coverage["not_delivered"] == 0


def test_unknown_producer_case_is_reported_not_scored():
    freeze, labels, producer = _bundle()
    extra = copy.deepcopy(producer["cases"][0])
    extra["case_id"] = "case-stranger"
    producer["cases"].append(extra)
    result = score_answer_bundle(freeze, labels, producer)
    assert result["unknown_producer_cases"] == ["case-stranger"]
    assert result["aggregate"]["cases_scored"] == 2
