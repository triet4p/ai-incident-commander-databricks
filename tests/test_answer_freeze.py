"""Answer freeze lock: Gold-derived labels, invariant pins, digest checks."""

from __future__ import annotations

import copy
from datetime import UTC, datetime, timedelta, timezone

import pytest

from synthetic_incidents.answer_freeze import (
    AnswerFreezeError,
    build_freeze,
    build_labels_bundle,
    build_labels_case,
    common_invariant_pins,
    format_producer_cutoff,
    format_utc_z,
    holdout_pins_from_gold,
    parse_utc,
    verify_holdout_lock,
    verify_locked_bundle,
)

CASE_ID = "incident-testcase"
EVIDENCE = "alert-event-test"
CUTOFF_PIN = "2030-04-15T14:20:00.000+0000"  # producer serialization shape
CUTOFF = "2030-04-15T14:20:00Z"


def _pins(mode: str, run: str, call: str) -> dict:
    return {
        "incident_id": CASE_ID,
        "environment_id": "synthetic-production",
        "service_id": "checkout-api",
        "batch_id": "batch-test",
        "cutoff_utc": CUTOFF_PIN,
        "mode": mode,
        "run_id": run,
        "mcp_run_id": f"mcp-{run}",
        "mcp_call_id": call,
        "config_version": "incident-app-config/v1",
        "prompt_version": "incident-probe-prompt/v1",
        "model_adapter_config_id": "adapter-test",
        "model_id": "model-test",
        "step2_max_tokens": 2048,
        "tool_name": "read_incident_timeline_v1",
    }


def _producer(mode: str, run: str, call: str) -> dict:
    return {
        "schema": "answer-producer-output/v1",
        "split": "dev",
        "cases": [
            {
                "case_id": CASE_ID,
                "split": "dev",
                "status": "PUBLISHED",
                "pins": _pins(mode, run, call),
                "claims": [
                    {
                        "claim_id": f"claim_{EVIDENCE}",
                        "section": "TIMELINE",
                        "citations": [
                            {"citation_id": "cite-x", "evidence_key": EVIDENCE}
                        ],
                    }
                ],
                "grants": {"cite-x": EVIDENCE},
                "delivered_evidence_keys": [EVIDENCE],
            }
        ],
    }


def _producers() -> dict:
    return {
        "direct": _producer("direct", "run-a", "call-a"),
        "on-demand": _producer("on-demand", "run-b", "call-b"),
    }


def _labels_case(**overrides):
    kwargs = {
        "case_id": CASE_ID,
        "split": "dev",
        "evidence_key": EVIDENCE,
        "available_at_utc": "2030-04-15 14:10:00+00:00",
        "cutoff_utc": CUTOFF,
        "event_time_utc": "2030-04-15T14:05:00Z",
        "window_start_utc": "2030-04-15T13:45:00Z",
        "window_end_exclusive_utc": "2030-04-15T14:30:00Z",
    }
    kwargs.update(overrides)
    return build_labels_case(**kwargs)


def _lock():
    producers = _producers()
    pins = common_invariant_pins(producers)
    case = _labels_case()
    freeze = build_freeze(
        labels_cases=[case],
        split="dev",
        labels_version="labels-test-v1",
        pins=pins,
    )
    labels = build_labels_bundle(
        freeze_id=freeze["freeze_id"],
        labels_version="labels-test-v1",
        split="dev",
        cases=[case],
    )
    return freeze, labels, producers


def test_common_pins_exclude_varying_keys():
    pins = common_invariant_pins(_producers())
    assert "run_id" not in pins and "mode" not in pins
    assert pins["cutoff_utc"] == CUTOFF_PIN
    assert pins["step2_max_tokens"] == 2048


def test_common_pins_reject_invariant_drift():
    producers = _producers()
    producers["on-demand"]["cases"][0]["pins"]["model_id"] = "other-model"
    with pytest.raises(AnswerFreezeError, match="drifts"):
        common_invariant_pins(producers)


def test_common_pins_reject_unpublished():
    producers = _producers()
    producers["direct"]["cases"][0]["status"] = "TRANSPORT_FAILED"
    with pytest.raises(AnswerFreezeError, match="PUBLISHED"):
        common_invariant_pins(producers)


def test_labels_case_from_gold_fact():
    case = _labels_case()
    assert case["claims"] == {f"claim_{EVIDENCE}": "correct"}
    assert case["citation_support"] == {f"claim_{EVIDENCE}": [EVIDENCE]}
    assert case["critical_evidence"] == [
        {"evidence_key": EVIDENCE, "available_at_utc": "2030-04-15T14:10:00Z", "in_scope": True}
    ]
    assert case["expected_gap"] is False


def test_labels_case_unavailable_at_cutoff_is_gap():
    case = _labels_case(available_at_utc="2030-04-15T14:25:00Z")
    assert case["critical_evidence"][0]["in_scope"] is False
    assert case["expected_gap"] is True


def test_labels_case_out_of_window_is_gap():
    case = _labels_case(event_time_utc="2030-04-15T15:05:00Z")
    assert case["critical_evidence"][0]["in_scope"] is False
    assert case["expected_gap"] is True


def test_parse_utc_accepts_naive_datetime_as_utc():
    parsed = parse_utc(datetime(2030, 4, 15, 14, 10, 0), "available_at_utc")
    assert parsed == datetime(2030, 4, 15, 14, 10, 0, tzinfo=UTC)


def test_parse_utc_accepts_aware_datetime():
    aware = datetime(2030, 4, 15, 16, 10, 0, tzinfo=timezone(timedelta(hours=2)))
    assert parse_utc(aware, "available_at_utc") == datetime(2030, 4, 15, 14, 10, 0, tzinfo=UTC)


def test_parse_utc_rejects_naive_string():
    with pytest.raises(AnswerFreezeError, match="UTC offset"):
        parse_utc("2030-04-15T14:10:00", "available_at_utc")


def test_format_utc_z_normalizes_offsets():
    assert format_utc_z("2030-04-15T14:20:00.000+0000", "cutoff") == "2030-04-15T14:20:00Z"
    with pytest.raises(AnswerFreezeError):
        format_utc_z("2030-04-15T14:20:00", "cutoff")


def test_lock_verify_roundtrip():
    freeze, labels, producers = _lock()
    result = verify_locked_bundle(freeze=freeze, labels=labels, producers=producers)
    assert result["passed"] is True, result["checks"]
    assert result["digests"]["freeze_id"] == freeze["freeze_id"]


def test_verify_detects_tampered_labels():
    freeze, labels, producers = _lock()
    tampered = copy.deepcopy(labels)
    tampered["cases"][0]["claims"] = {f"claim_{EVIDENCE}": "contradicted"}
    result = verify_locked_bundle(freeze=freeze, labels=tampered, producers=producers)
    assert result["passed"] is False
    assert result["checks"]["case_set_recompute"] is False


def test_verify_detects_producer_pin_drift():
    freeze, labels, producers = _lock()
    drifted = copy.deepcopy(producers)
    drifted["direct"]["cases"][0]["pins"]["batch_id"] = "batch-other"
    result = verify_locked_bundle(freeze=freeze, labels=labels, producers=drifted)
    assert result["passed"] is False
    assert result["checks"]["producers_match_freeze"] is False


def test_verify_rejects_holdout_split_in_dev_lock():
    producers = _producers()
    for producer in producers.values():
        producer["split"] = "holdout"
        producer["cases"][0]["split"] = "holdout"
    pins = common_invariant_pins(producers)
    case = _labels_case(split="holdout")
    freeze = build_freeze(
        labels_cases=[case], split="holdout", labels_version="labels-test-v1", pins=pins
    )
    labels = build_labels_bundle(
        freeze_id=freeze["freeze_id"],
        labels_version="labels-test-v1",
        split="holdout",
        cases=[case],
    )
    result = verify_locked_bundle(freeze=freeze, labels=labels, producers=producers)
    assert result["checks"]["split_locked"] is False
    assert result["passed"] is False


def _holdout_gold() -> dict:
    return {
        "incident_id": "incident-holdout-test",
        "environment_id": "synthetic-production",
        "service_id": "checkout-api",
        "source_batch_id": "batch-holdout-test",
        "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
        "source_available_at_utc": "2030-04-15T14:10:00Z",
        "event_time_utc": "2030-04-15T14:05:00Z",
    }


def _candidate_pins() -> dict:
    return {
        "config_version": "incident-app-config/v1",
        "model_adapter_config_id": "adapter-test",
        "model_id": "model-test",
        "step2_max_tokens": 2048,
        "tool_name": "read_incident_timeline_v1",
    }


def _holdout_lock():
    gold = _holdout_gold()
    pins = holdout_pins_from_gold(gold, _candidate_pins())
    case = build_labels_case(
        case_id=gold["incident_id"],
        split="holdout",
        evidence_key=EVIDENCE,
        available_at_utc=gold["source_available_at_utc"],
        cutoff_utc=gold["diagnostic_cutoff_utc"],
        event_time_utc=gold["event_time_utc"],
        window_start_utc="2030-04-15T13:45:00Z",
        window_end_exclusive_utc="2030-04-15T14:30:00Z",
    )
    freeze = build_freeze(
        labels_cases=[case],
        split="holdout",
        labels_version="labels-answer-holdout-v1",
        pins=pins,
    )
    labels = build_labels_bundle(
        freeze_id=freeze["freeze_id"],
        labels_version="labels-answer-holdout-v1",
        split="holdout",
        cases=[case],
    )
    return freeze, labels


def test_format_producer_cutoff_matches_producer_serialization():
    assert format_producer_cutoff(CUTOFF) == CUTOFF_PIN
    assert format_producer_cutoff("2030-04-15T14:20:00.250Z") == (
        "2030-04-15T14:20:00.250+0000"
    )
    with pytest.raises(AnswerFreezeError, match="sub-millisecond"):
        format_producer_cutoff("2030-04-15T14:20:00.000500Z")


def test_holdout_pins_from_gold_and_candidate():
    pins = holdout_pins_from_gold(_holdout_gold(), _candidate_pins())
    assert pins["incident_id"] == "incident-holdout-test"
    assert pins["batch_id"] == "batch-holdout-test"
    assert pins["cutoff_utc"] == CUTOFF_PIN
    assert pins["step2_max_tokens"] == 2048
    assert set(pins) == {
        "batch_id",
        "config_version",
        "cutoff_utc",
        "environment_id",
        "incident_id",
        "model_adapter_config_id",
        "model_id",
        "service_id",
        "step2_max_tokens",
        "tool_name",
    }
    bad = _candidate_pins()
    bad["step2_max_tokens"] = "2048"
    with pytest.raises(AnswerFreezeError, match="positive int"):
        holdout_pins_from_gold(_holdout_gold(), bad)


def test_holdout_lock_verify_roundtrip_disjoint():
    freeze, labels = _holdout_lock()
    result = verify_holdout_lock(
        freeze=freeze,
        labels=labels,
        forbidden_case_ids=[CASE_ID],
        forbidden_batch_ids=["batch-test"],
    )
    assert result["passed"] is True, result["checks"]
    assert result["digests"]["freeze_id"] == freeze["freeze_id"]
    clash = verify_holdout_lock(
        freeze=freeze,
        labels=labels,
        forbidden_case_ids=["incident-holdout-test"],
        forbidden_batch_ids=["batch-holdout-test"],
    )
    assert clash["passed"] is False
    assert clash["checks"]["disjoint_from_forbidden_cases"] is False
    assert clash["checks"]["batch_not_forbidden"] is False


def test_holdout_verify_rejects_dev_split():
    freeze, labels = _holdout_lock()
    dev_labels = copy.deepcopy(labels)
    dev_labels["split"] = "dev"
    result = verify_holdout_lock(freeze=freeze, labels=dev_labels)
    assert result["checks"]["split_locked"] is False
    assert result["passed"] is False


def test_build_freeze_requires_exact_invariant_set():
    pins = common_invariant_pins(_producers())
    pins["snapshot_sha256"] = "snap-x"  # producer output cannot reproduce this
    with pytest.raises(AnswerFreezeError, match="invariant"):
        build_freeze(
            labels_cases=[_labels_case()],
            split="dev",
            labels_version="labels-test-v1",
            pins=pins,
        )
