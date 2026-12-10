"""Frozen fleet evaluation cases: quotas, key resolution, freeze identity.

Builds the real 96-case set from the generated fleet batch (no baseline is
run) and checks the frozen contract plus validator tamper rejection.
"""

from __future__ import annotations

import copy
import re
from collections import Counter

import pytest

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.fleet_case_build import build_fleet_cases
from synthetic_incidents.fleet_case_validation import (
    DOCUMENT_DISTRACTOR_REASONS,
    OBSERVATION_DISTRACTOR_REASONS,
    FleetCaseError,
    MISSING_CONDITIONS,
    validate_fleet_cases,
)
from synthetic_incidents.fleet_cases import (
    TRAP_QUOTAS,
    case_set_sha256,
    family_split,
    incident_split,
)
from synthetic_incidents.fleet_scenario import fleet_missing_condition
from synthetic_incidents.fleet_sentinel import fleet_sentinel_value
from synthetic_incidents.fleet_telemetry import fleet_correction_deliveries
from synthetic_incidents.fleet_cases import derive_corpus_freeze

SNAPSHOT_SHA256 = "90d6c2d951c5f1dc649609e8748f708c0f5fb8efafd58913506251df6c64f25f"
UNIT_CONFIG_SHA256 = "0e00c02d59975ecab63e4de04e061cb15c9dc4a41b0de0e45e56f29f6677ac1b"


@pytest.fixture(scope="module")
def fleet_dataset():
    return generate_dataset(GeneratorConfig(scenario="fleet-v2"))


@pytest.fixture(scope="module")
def built(fleet_dataset):
    return build_fleet_cases(fleet_dataset)


def _incident_index(dataset, incident_id: str) -> int:
    incidents = sorted(
        (r for r in dataset.records if r.source_name == "incident"),
        key=lambda r: str(r.payload["opened_at_utc"]),
    )
    return next(
        i for i, r in enumerate(incidents) if r.payload["incident_id"] == incident_id
    )


def test_quota_sums_and_side_split(built) -> None:
    cases, _freeze = built
    assert len(cases) == 96
    by_track_group = Counter((c["track"], c["incident_group"]) for c in cases)
    assert by_track_group[("structured", "sufficient")] == 12
    assert by_track_group[("structured", "insufficient")] == 10
    assert by_track_group[("structured", "noisy_resolvable")] == 10
    assert by_track_group[("retrieval", "sufficient")] == 12
    assert by_track_group[("retrieval", "insufficient")] == 10
    assert by_track_group[("retrieval", "noisy_resolvable")] == 18
    assert by_track_group[("mixed", "sufficient")] == 8
    assert by_track_group[("mixed", "insufficient")] == 12
    assert by_track_group[("mixed", "noisy_resolvable")] == 4
    for split in ("dev", "holdout"):
        side = [c for c in cases if c["split"] == split]
        assert len(side) == 48
        assert Counter(c["track"] for c in side) == {
            "structured": 16,
            "retrieval": 20,
            "mixed": 12,
        }
        assert Counter(c["incident_group"] for c in side) == {
            "sufficient": 16,
            "insufficient": 16,
            "noisy_resolvable": 16,
        }
        assert Counter((c["track"], c["incident_group"]) for c in side) == {
            ("structured", "sufficient"): 6,
            ("structured", "insufficient"): 5,
            ("structured", "noisy_resolvable"): 5,
            ("retrieval", "sufficient"): 6,
            ("retrieval", "insufficient"): 5,
            ("retrieval", "noisy_resolvable"): 9,
            ("mixed", "sufficient"): 4,
            ("mixed", "insufficient"): 6,
            ("mixed", "noisy_resolvable"): 2,
        }
    dev_answerable = [
        c
        for c in cases
        if c["split"] == "dev"
        and c["track"] == "retrieval"
        and c["answerability"] == "ANSWERABLE"
    ]
    assert len(dev_answerable) == 15


def test_trap_coverage_sums_reconcile(built) -> None:
    cases, _freeze = built
    totals = Counter(c["primary_trap"] for c in cases)
    assert set(totals) == set(TRAP_QUOTAS)
    assert sum(totals.values()) == 96
    for trap, (total, suff, insuff, noisy, dev, hold) in TRAP_QUOTAS.items():
        assert totals[trap] == total, trap
        by_group = Counter(
            c["incident_group"] for c in cases if c["primary_trap"] == trap
        )
        assert by_group["sufficient"] == suff, trap
        assert by_group["insufficient"] == insuff, trap
        assert by_group["noisy_resolvable"] == noisy, trap
        by_side = Counter(c["split"] for c in cases if c["primary_trap"] == trap)
        assert by_side["dev"] == dev, trap
        assert by_side["holdout"] == hold, trap
        if trap.startswith("U"):
            # Every retrieval trap is measurable on both split sides.
            assert (by_side["dev"], by_side["holdout"]) == (2, 2), trap
        assert total >= 1

def test_second_family_traps_cover_both_sides(built) -> None:
    cases, _freeze = built
    by_trap_side = {
        (str(c["primary_trap"]), str(c["split"])): str(c["split_unit_id"])
        for c in cases
        if c["primary_trap"] in ("U6", "U9")
    }
    assert by_trap_side[("U6", "dev")] == "search-api|search-index-health"
    assert by_trap_side[("U6", "holdout")] == "search-api|search-query-latency"
    assert by_trap_side[("U9", "dev")] == "checkout-api|checkout-availability"
    assert (
        by_trap_side[("U9", "holdout")]
        == "notification-worker|notification-queue-backlog"
    )
    assert any(
        c["primary_trap"] == "U10"
        and c["split"] == "holdout"
        and c["split_unit_id"] == "inventory-service|inventory-reservation"
        for c in cases
    )


def test_split_units_never_divide_family_or_incident(built, fleet_dataset) -> None:
    cases, _freeze = built
    documents = {
        (str(r.payload["document_id"]), int(str(r.payload["document_version"]))): (
            str(r.payload["service_id"]),
            str(r.payload["topic"]),
        )
        for r in fleet_dataset.records
        if r.source_name == "document_version"
    }
    family_sides: dict[str, set[str]] = {}
    incident_sides: dict[str, set[str]] = {}
    for case in cases:
        family_sides.setdefault(str(case["split_unit_id"]), set()).add(str(case["split"]))
        if case["incident_id"] is not None:
            incident_sides.setdefault(str(case["incident_id"]), set()).add(str(case["split"]))
        for span in case["required_document_spans"]:
            service_id, topic = documents[
                (str(span["document_id"]), int(str(span["document_version"])))
            ]
            if case["track"] == "retrieval" and family_split(service_id, topic) != case["split"]:
                # The cross-reference sufficient case also requires the
                # target-family span; both families are dev-side topic 0.
                assert case["primary_trap"] == "U9"
                assert family_split(service_id, topic) == "dev" == case["split"]
        if case["track"] == "mixed":
            for span in case["required_document_spans"]:
                service_id, topic = documents[
                    (str(span["document_id"]), int(str(span["document_version"])))
                ]
                assert family_split(service_id, topic) == case["split"]
    assert all(len(sides) == 1 for sides in family_sides.values())
    assert all(len(sides) == 1 for sides in incident_sides.values())
    for case in cases:
        if case["incident_id"] is not None:
            assert incident_split(_incident_index(fleet_dataset, str(case["incident_id"]))) == case["split"]


def test_required_keys_resolve_and_distractor_reasons(built, fleet_dataset) -> None:
    cases, _freeze = built
    universe = {}
    for record in list(fleet_dataset.records) + list(fleet_correction_deliveries(fleet_dataset)):
        universe.setdefault(
            (record.source_name, record.source_record_id, record.source_version), record
        )
    documents = {
        (str(r.payload["document_id"]), int(str(r.payload["document_version"]))): r
        for r in fleet_dataset.records
        if r.source_name == "document_version"
    }
    for case in cases:
        for key in case["required_observation_keys"]:
            assert (
                key["source_name"],
                key["source_record_id"],
                key["source_version"],
            ) in universe, case["case_id"]
        for span in case["required_document_spans"]:
            record = documents[(str(span["document_id"]), int(str(span["document_version"])))]
            body = str(record.payload["body_text"]).encode("utf-8")
            snippet = body[span["byte_start"] : span["byte_end"]]
            assert snippet.decode("utf-8")
            assert 0 <= span["byte_start"] < span["byte_end"] <= len(body)
        for entry in case["distractor_observation_keys"]:
            assert entry["reason"] in OBSERVATION_DISTRACTOR_REASONS
            assert (
                entry["source_name"],
                entry["source_record_id"],
                entry["source_version"],
            ) in universe
        for entry in case["distractor_document_spans"]:
            assert entry["reason"] in DOCUMENT_DISTRACTOR_REASONS
            assert (str(entry["document_id"]), int(str(entry["document_version"]))) in documents
        if case["incident_group"] == "insufficient":
            gap = case["gap"]
            assert gap is not None and gap["missing_condition"] in MISSING_CONDITIONS
            assert gap["assertion"] and gap["verification"]
            if case["track"] in ("structured", "mixed"):
                index = _incident_index(fleet_dataset, str(case["incident_id"]))
                assert gap["missing_condition"] == fleet_missing_condition(index)
        else:
            assert case["gap"] is None


def test_freeze_identity_counts_and_case_ids(built, fleet_dataset) -> None:
    cases, freeze = built
    assert freeze["manifest_version"] == "retrieval-corpus-v2"
    assert freeze["snapshot_sha256"] == SNAPSHOT_SHA256
    assert freeze["corpus_counts"] == {
        "documents": 64,
        "files": 108,
        "sections": 528,
        "chunks": 888,
    }
    assert freeze["chunk_config"]["strategy"] == "section"
    assert freeze["chunk_config"]["max_bytes"] == 600
    assert freeze["chunk_config"]["overlap_bytes"] == 0
    assert freeze["chunk_config"]["boundary"] == "utf8"
    assert freeze["chunk_config"]["unit_config_sha256"] == UNIT_CONFIG_SHA256
    assert freeze["k"] == 3
    assert freeze["calibration_executed"] is False
    assert freeze["case_set_sha256"] == case_set_sha256(cases)
    assert freeze["dev_case_ids"] == sorted(
        c["case_id"] for c in cases if c["split"] == "dev"
    )
    assert freeze["holdout_case_ids"] == sorted(
        c["case_id"] for c in cases if c["split"] == "holdout"
    )
    metrics = freeze["metrics"]
    assert metrics["hit_at_k"]["denominator"] == 15
    assert metrics["empty_correct"]["denominator"] == 11
    derived = derive_corpus_freeze(fleet_dataset)
    assert derived["snapshot_sha256"] == SNAPSHOT_SHA256
    assert derived["counts"]["chunks"] == 888


def test_full_validation_passes(built, fleet_dataset) -> None:
    cases, freeze = built
    validate_fleet_cases(cases, freeze, fleet_dataset)


def test_validator_rejects_tampered_key_and_split(built, fleet_dataset) -> None:
    cases, freeze = built
    tampered = copy.deepcopy(cases)
    target = next(c for c in tampered if c["required_observation_keys"])
    target["required_observation_keys"][0]["source_record_id"] = "metric-does-not-exist"
    with pytest.raises(FleetCaseError):
        validate_fleet_cases(tampered, freeze, fleet_dataset)
    tampered_split = copy.deepcopy(cases)
    tampered_split[0]["split"] = "holdout" if tampered_split[0]["split"] == "dev" else "dev"
    with pytest.raises(FleetCaseError):
        validate_fleet_cases(tampered_split, freeze, fleet_dataset)
    tampered_dup = copy.deepcopy(cases)
    duplicate = copy.deepcopy(tampered_dup[0])
    duplicate["case_id"] = tampered_dup[1]["case_id"]
    tampered_dup[1] = duplicate
    with pytest.raises(FleetCaseError):
        validate_fleet_cases(tampered_dup, freeze, fleet_dataset)


def test_determinism_rebuild_matches(built, fleet_dataset) -> None:
    cases, freeze = built
    rebuilt_cases, rebuilt_freeze = build_fleet_cases(fleet_dataset)
    assert rebuilt_cases == cases
    assert rebuilt_freeze["freeze_id"] == freeze["freeze_id"]
    assert rebuilt_freeze["case_set_sha256"] == freeze["case_set_sha256"]


def test_no_answer_leak_in_ids_or_queries(built, fleet_dataset) -> None:
    cases, _freeze = built
    sentinel = fleet_sentinel_value(fleet_dataset.config)
    documents = {
        (str(r.payload["document_id"]), int(str(r.payload["document_version"]))): r
        for r in fleet_dataset.records
        if r.source_name == "document_version"
    }
    id_pattern = re.compile(r"^case-(st|re|mx)-[su][0-9]{1,2}-[0-9]{3}$")
    for case in cases:
        assert id_pattern.match(str(case["case_id"]))
        query = case["query"] or ""
        assert sentinel not in query
        assert sentinel not in str(case["case_id"])
        for span in case["required_document_spans"]:
            record = documents[(str(span["document_id"]), int(str(span["document_version"])))]
            body = str(record.payload["body_text"]).encode("utf-8")
            snippet = body[span["byte_start"] : span["byte_start"] + 40].decode("utf-8")
            if len(snippet) == 40:
                assert snippet not in query


def test_no_duplicate_scoring_signatures(built) -> None:
    from synthetic_incidents.serialization import canonical_json

    cases, _freeze = built
    signatures = [
        canonical_json({k: v for k, v in case.items() if k != "case_id"}) for case in cases
    ]
    assert len(set(signatures)) == 96
