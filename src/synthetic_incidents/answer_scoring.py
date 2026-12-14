"""Deterministic scoring of published investigation answers against frozen labels.

The scorer consumes three bundles that were locked before any result was
seen: a freeze manifest (versions, split, invariant pins, case set), a
labels bundle (per-claim expected verdicts, citation support, critical
evidence), and producer output (the published answer per case plus the
evidence actually delivered with it). It never reads corpus bytes, never
judges prose, and never turns a missing or transport-failed answer into a
quality score: such cases are reported as not scored and stay out of every
denominator.

Correctness and grounding are separate dimensions. A claim can be correct
yet cite a real, in-scope reference that does not support it; that outcome
is reported distinctly from a correct claim backed by supporting evidence,
and neither dimension may overwrite the other.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from hashlib import sha256
from typing import Literal

from .serialization import canonical_json

RUBRIC_VERSION = "answer-scoring-rubric/v1"
EVALUATOR_VERSION = "answer-scorer/v1"
FREEZE_SCHEMA = "answer-scoring-freeze/v1"
LABELS_SCHEMA = "answer-labels/v1"
PRODUCER_SCHEMA = "answer-producer-output/v1"

FACT_SECTIONS = frozenset({"OBSERVED", "TIMELINE"})
ClaimExpectation = Literal["correct", "contradicted", "insufficient_evidence"]


class AnswerScoringError(RuntimeError):
    """A bundle violates the structural scoring contract."""


def case_set_sha256(cases: Sequence[Mapping[str, object]]) -> str:
    """Hash the canonical label case list (order is part of the identity)."""
    return sha256(canonical_json(list(cases)).encode("utf-8")).hexdigest()


def freeze_id_of(freeze: Mapping[str, object]) -> str:
    """Recompute the freeze identity over every field except ``freeze_id``."""
    return sha256(
        canonical_json({k: v for k, v in freeze.items() if k != "freeze_id"}).encode(
            "utf-8"
        )
    ).hexdigest()


def _parse_utc(value: object, where: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise AnswerScoringError(f"{where} must be an ISO UTC timestamp string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise AnswerScoringError(f"{where} is not a valid timestamp: {value!r}") from error
    if parsed.tzinfo is None:
        raise AnswerScoringError(f"{where} must carry a UTC offset: {value!r}")
    return parsed


def _require_mapping(value: object, name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise AnswerScoringError(f"{name} must be an object")
    return value


def _require_list(value: object, name: str) -> list[object]:
    if not isinstance(value, list):
        raise AnswerScoringError(f"{name} must be a list")
    return value


def _pin_mismatches(
    freeze_pins: Mapping[str, object],
    output_pins: Mapping[str, object],
    allowed_diff_keys: frozenset[str],
) -> list[str]:
    """Invariant freeze pins the producer output does not reproduce exactly."""
    mismatched: list[str] = []
    for key, expected in freeze_pins.items():
        if key in allowed_diff_keys:
            continue
        if key not in output_pins or output_pins[key] != expected:
            mismatched.append(str(key))
    return sorted(mismatched)


def _score_answer_case(
    *,
    labels: Mapping[str, object],
    output: Mapping[str, object],
    cutoff: datetime,
) -> dict[str, object]:
    """Score one published answer case on correctness, grounding, coverage."""
    correctness = {
        "correct": 0,
        "contradicted": 0,
        "insufficient_evidence": 0,
        "indeterminate": 0,
        "total_claims": 0,
    }
    grounding = {
        "grounded_supporting": 0,
        "valid_ref_not_supporting": 0,
        "invalid_ref": 0,
        "missing_citation": 0,
        "total_fact_claims": 0,
    }
    correct_and_grounded = 0

    grants = output.get("grants")
    if not isinstance(grants, Mapping):
        grants = {}
    delivered_keys = _require_list(
        output.get("delivered_evidence_keys"), "delivered_evidence_keys"
    )
    delivered = {str(key) for key in delivered_keys}
    label_claims = labels.get("claims")
    if not isinstance(label_claims, Mapping):
        label_claims = {}
    support = labels.get("citation_support")
    if not isinstance(support, Mapping):
        support = {}
    cited_keys: set[str] = set()

    claims = _require_list(output.get("claims"), "claims")
    for claim in claims:
        claim = _require_mapping(claim, "claim")
        claim_id = str(claim.get("claim_id") or "")
        section = str(claim.get("section") or "")
        citations = claim.get("citations")
        if not isinstance(citations, list):
            citations = []
        resolved: list[tuple[str, str]] = []
        for citation in citations:
            if isinstance(citation, Mapping):
                resolved.append(
                    (
                        str(citation.get("citation_id") or ""),
                        str(citation.get("evidence_key") or ""),
                    )
                )
        granting = [
            key
            for citation_id, key in resolved
            if grants.get(citation_id) == key and citation_id
        ]
        for key in granting:
            cited_keys.add(key)

        expectation = label_claims.get(claim_id)
        if section in FACT_SECTIONS or expectation is not None:
            correctness["total_claims"] += 1
            if expectation == "correct":
                correctness["correct"] += 1
            elif expectation == "contradicted":
                correctness["contradicted"] += 1
            elif expectation == "insufficient_evidence":
                correctness["insufficient_evidence"] += 1
            else:
                correctness["indeterminate"] += 1

        if section not in FACT_SECTIONS:
            continue
        grounding["total_fact_claims"] += 1
        supporting_keys = {
            str(key)
            for key in (support.get(claim_id) or [])
            if isinstance(support.get(claim_id), list)
        }
        delivered_grants = [key for key in granting if key in delivered]
        if not resolved:
            grounding["missing_citation"] += 1
        elif any(key in supporting_keys for key in delivered_grants):
            grounding["grounded_supporting"] += 1
            if expectation == "correct":
                correct_and_grounded += 1
        elif delivered_grants:
            grounding["valid_ref_not_supporting"] += 1
        else:
            grounding["invalid_ref"] += 1

    coverage = {
        "critical_total": 0,
        "available_at_cutoff": 0,
        "present_used": 0,
        "present_not_used": 0,
        "not_delivered": 0,
        "unavailable_at_cutoff": 0,
        "excluded_out_of_scope": 0,
        "untraceable": 0,
    }
    trace_complete = output.get("trace_complete") is True
    critical = _require_list(labels.get("critical_evidence"), "critical_evidence")
    for item in critical:
        item = _require_mapping(item, "critical_evidence item")
        key = str(item.get("evidence_key") or "")
        coverage["critical_total"] += 1
        if item.get("in_scope") is False:
            coverage["excluded_out_of_scope"] += 1
            continue
        available_at = _parse_utc(
            item.get("available_at_utc"), f"critical evidence {key} available_at_utc"
        )
        if available_at > cutoff:
            coverage["unavailable_at_cutoff"] += 1
            continue
        coverage["available_at_cutoff"] += 1
        if key in cited_keys and key in delivered:
            coverage["present_used"] += 1
        elif key in delivered:
            coverage["present_not_used"] += 1
        elif not trace_complete:
            coverage["untraceable"] += 1
        else:
            coverage["not_delivered"] += 1

    expected_gap = labels.get("expected_gap") is True
    gap_present = output.get("gap_claim_present") is True
    if expected_gap and gap_present:
        gap_expression = "correct"
    elif expected_gap:
        gap_expression = "missing"
    elif gap_present:
        gap_expression = "unexpected_claim"
    else:
        gap_expression = "not_applicable"

    metrics = output.get("metrics")
    if not isinstance(metrics, Mapping):
        metrics = {}
    return {
        "correctness": correctness,
        "grounding": grounding,
        "correct_and_grounded": correct_and_grounded,
        "coverage": coverage,
        "gap_expression": gap_expression,
        "metrics_present": {
            "end_to_end_ms": isinstance(metrics.get("end_to_end_ms"), (int, float)),
            "tool_calls": isinstance(metrics.get("tool_calls"), (int, float)),
        },
    }


def _score_uc_case(output: Mapping[str, object]) -> dict[str, object]:
    """Score one UC-function case on its contract layer only, never as an answer."""
    checks = output.get("uc_checks")
    if not isinstance(checks, Mapping):
        checks = {}
    names = ("schema_valid", "scope_ok", "ref_valid", "out_of_contract_rejected")
    passed = {name: checks.get(name) is True for name in names}
    return {
        "checks": passed,
        "passed": sum(1 for value in passed.values() if value),
        "total": len(names),
    }


def score_answer_bundle(
    freeze: Mapping[str, object],
    labels_bundle: Mapping[str, object],
    producer: Mapping[str, object],
    *,
    open_holdout: bool = False,
) -> dict[str, object]:
    """Score one locked bundle, or reject it without scoring when pins drift.

    Freeze-level drift (identity, versions, case set, mixed split) rejects
    the whole bundle. Pin or split drift on one case rejects only that
    case. A holdout bundle without ``open_holdout`` is never opened.
    """
    freeze = _require_mapping(freeze, "freeze")
    labels_bundle = _require_mapping(labels_bundle, "labels")
    producer = _require_mapping(producer, "producer output")

    split = freeze.get("split")
    base: dict[str, object] = {
        "status": "REJECTED",
        "scoring_executed": False,
        "holdout_opened": False,
        "split": split if isinstance(split, str) else None,
        "rubric_version": RUBRIC_VERSION,
        "evaluator_version": EVALUATOR_VERSION,
        "labels_version": freeze.get("labels_version"),
        "freeze_id_verified": freeze.get("freeze_id") == freeze_id_of(freeze),
        "case_set_verified": False,
    }

    label_cases = _require_list(labels_bundle.get("cases"), "labels cases")
    for label_case in label_cases:
        _require_mapping(label_case, "label case")
    case_set_verified = freeze.get("case_set_sha256") == case_set_sha256(
        [dict(case) for case in label_cases if isinstance(case, Mapping)]
    )
    base["case_set_verified"] = bool(case_set_verified)

    freeze_rejections: list[str] = []
    if freeze.get("schema") != FREEZE_SCHEMA:
        freeze_rejections.append("FREEZE_SCHEMA")
    if not base["freeze_id_verified"]:
        freeze_rejections.append("FREEZE_ID")
    if freeze.get("rubric_version") != RUBRIC_VERSION:
        freeze_rejections.append("RUBRIC_VERSION")
    if freeze.get("evaluator_version") != EVALUATOR_VERSION:
        freeze_rejections.append("EVALUATOR_VERSION")
    if labels_bundle.get("schema") != LABELS_SCHEMA:
        freeze_rejections.append("LABELS_SCHEMA")
    if labels_bundle.get("labels_version") != freeze.get("labels_version"):
        freeze_rejections.append("LABELS_VERSION")
    if labels_bundle.get("freeze_id") != freeze.get("freeze_id"):
        freeze_rejections.append("LABELS_FREEZE_BINDING")
    if labels_bundle.get("split") != split:
        freeze_rejections.append("LABELS_SPLIT")
    if not case_set_verified:
        freeze_rejections.append("CASE_SET")
    if split not in ("dev", "holdout"):
        freeze_rejections.append("SPLIT")
    label_splits = {
        str(case.get("split")) for case in label_cases if isinstance(case, Mapping)
    }
    if label_splits - {str(split)}:
        freeze_rejections.append("MIXED_SPLIT")
    if producer.get("schema") != PRODUCER_SCHEMA:
        freeze_rejections.append("PRODUCER_SCHEMA")
    if producer.get("split") != split:
        freeze_rejections.append("PRODUCER_SPLIT")

    freeze_pins = freeze.get("pins")
    if not isinstance(freeze_pins, Mapping) or "cutoff_utc" not in freeze_pins:
        freeze_rejections.append("FREEZE_PINS")
        freeze_pins = {}
    cutoff = None
    allowed_diff = frozenset(
        str(key)
        for key in (freeze.get("allowed_diff_keys") or [])
        if isinstance(key, str)
    )
    if freeze_rejections:
        base["rejections"] = freeze_rejections
        return base
    cutoff = _parse_utc(freeze_pins["cutoff_utc"], "freeze pins cutoff_utc")

    if split == "holdout" and not open_holdout:
        base.update({"status": "HOLDOUT_LOCKED", "rejections": []})
        return base
    base["holdout_opened"] = split == "holdout" and open_holdout

    labels_by_id = {
        str(case.get("case_id")): case
        for case in label_cases
        if isinstance(case, Mapping)
    }
    freeze_case_ids = [str(v) for v in (freeze.get("case_ids") or [])]
    if set(freeze_case_ids) != set(labels_by_id) or len(freeze_case_ids) != len(
        set(freeze_case_ids)
    ):
        base["rejections"] = ["FREEZE_CASE_IDS"]
        return base

    outputs = _require_list(producer.get("cases"), "producer cases")
    outputs_by_id: dict[str, Mapping[str, object]] = {}
    unknown_cases: list[str] = []
    for output in outputs:
        output = _require_mapping(output, "producer case")
        case_id = str(output.get("case_id") or "")
        if case_id not in freeze_case_ids:
            unknown_cases.append(case_id)
        else:
            outputs_by_id[case_id] = output

    case_results: list[dict[str, object]] = []
    rejected_cases: list[dict[str, object]] = []
    not_scored = {"transport_failed": 0, "missing": 0, "error": 0}
    aggregate = {
        "cases_scored": 0,
        "correct": 0,
        "contradicted": 0,
        "insufficient_evidence": 0,
        "indeterminate": 0,
        "grounded_supporting": 0,
        "valid_ref_not_supporting": 0,
        "invalid_ref": 0,
        "missing_citation": 0,
        "correct_and_grounded": 0,
        "critical_available_at_cutoff": 0,
        "critical_present_used": 0,
        "critical_present_not_used": 0,
        "critical_not_delivered": 0,
        "critical_unavailable_at_cutoff": 0,
        "critical_excluded_out_of_scope": 0,
        "critical_untraceable": 0,
        "gap_correct": 0,
        "gap_missing": 0,
        "gap_unexpected_claim": 0,
        "cases_with_end_to_end_ms": 0,
        "cases_with_tool_calls": 0,
    }
    uc_aggregate = {"cases_scored": 0, "checks_passed": 0, "checks_total": 0}

    for case_id in freeze_case_ids:
        labels = labels_by_id[case_id]
        kind = labels.get("kind")
        output = outputs_by_id.get(case_id)
        if output is None:
            not_scored["missing"] += 1
            case_results.append({"case_id": case_id, "status": "NOT_SCORED_MISSING"})
            continue
        status = str(output.get("status") or "")
        if status != "PUBLISHED":
            bucket = (
                "transport_failed"
                if status == "TRANSPORT_FAILED"
                else "error"
            )
            not_scored[bucket] += 1
            case_results.append(
                {"case_id": case_id, "status": f"NOT_SCORED_{status or 'MISSING'}"}
            )
            continue
        if str(output.get("split")) != str(split) or str(
            labels.get("split")
        ) != str(split):
            rejected_cases.append({"case_id": case_id, "reason": "SPLIT_MISMATCH"})
            case_results.append({"case_id": case_id, "status": "REJECTED_SPLIT"})
            continue
        output_pins = output.get("pins")
        if not isinstance(output_pins, Mapping):
            output_pins = {}
        mismatches = _pin_mismatches(freeze_pins, output_pins, allowed_diff)
        if mismatches:
            rejected_cases.append(
                {"case_id": case_id, "reason": "PIN_MISMATCH", "keys": mismatches}
            )
            case_results.append({"case_id": case_id, "status": "REJECTED_PIN"})
            continue
        if kind == "uc_contract":
            scored = _score_uc_case(output)
            uc_aggregate["cases_scored"] += 1
            uc_aggregate["checks_passed"] += int(scored["passed"])
            uc_aggregate["checks_total"] += int(scored["total"])
            case_results.append(
                {"case_id": case_id, "status": "UC_SCORED", "uc": scored}
            )
            continue
        if kind != "answer":
            rejected_cases.append({"case_id": case_id, "reason": "CASE_KIND"})
            case_results.append({"case_id": case_id, "status": "REJECTED_KIND"})
            continue
        scored = _score_answer_case(labels=labels, output=output, cutoff=cutoff)
        correctness = scored["correctness"]
        grounding = scored["grounding"]
        coverage = scored["coverage"]
        aggregate["cases_scored"] += 1
        for key in (
            "correct",
            "contradicted",
            "insufficient_evidence",
            "indeterminate",
        ):
            aggregate[key] += int(correctness[key])
        for key in (
            "grounded_supporting",
            "valid_ref_not_supporting",
            "invalid_ref",
            "missing_citation",
        ):
            aggregate[key] += int(grounding[key])
        aggregate["correct_and_grounded"] += int(scored["correct_and_grounded"])
        aggregate["critical_available_at_cutoff"] += int(
            coverage["available_at_cutoff"]
        )
        aggregate["critical_present_used"] += int(coverage["present_used"])
        aggregate["critical_present_not_used"] += int(coverage["present_not_used"])
        aggregate["critical_not_delivered"] += int(coverage["not_delivered"])
        aggregate["critical_unavailable_at_cutoff"] += int(
            coverage["unavailable_at_cutoff"]
        )
        aggregate["critical_excluded_out_of_scope"] += int(
            coverage["excluded_out_of_scope"]
        )
        aggregate["critical_untraceable"] += int(coverage["untraceable"])
        gap_key = {
            "correct": "gap_correct",
            "missing": "gap_missing",
            "unexpected_claim": "gap_unexpected_claim",
        }.get(str(scored["gap_expression"]))
        if gap_key:
            aggregate[gap_key] += 1
        metrics_present = scored["metrics_present"]
        if metrics_present["end_to_end_ms"]:
            aggregate["cases_with_end_to_end_ms"] += 1
        if metrics_present["tool_calls"]:
            aggregate["cases_with_tool_calls"] += 1
        case_results.append(
            {"case_id": case_id, "status": "SCORED", "result": scored}
        )

    directional = aggregate["correct"] + aggregate["contradicted"]
    aggregate["correct_rate_directional"] = (
        aggregate["correct"] / directional if directional else None
    )
    available = aggregate["critical_available_at_cutoff"]
    aggregate["critical_used_rate"] = (
        aggregate["critical_present_used"] / available if available else None
    )

    base.update(
        {
            "status": "PASS",
            "scoring_executed": True,
            "rejections": [],
            "unknown_producer_cases": sorted(unknown_cases),
            "cases": case_results,
            "rejected_cases": rejected_cases,
            "not_scored": not_scored,
            "aggregate": aggregate,
            "uc_aggregate": uc_aggregate,
        }
    )
    return base
