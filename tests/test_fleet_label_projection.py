"""Offline label/leak/projection validation over the frozen fleet cases.

The frozen set is rebuilt from the generated batch (the same derivation the
freeze was built from, no baseline is run) and must pass all four checks.
Each negative test tampers a copy of the cases, the dataset, or a
projection surface and proves the corresponding check rejects it.
"""

from __future__ import annotations

import copy
import hashlib
import json
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from incident_investigation.evidence import EvidenceType
from incident_investigation.gold_source import FixtureTimelineSource
from incident_investigation.scope import InvestigationScope
from incident_investigation.timeline_tool import (
    TimelineObservationAdapter,
    TimelineQueryArgs,
)

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION
from synthetic_incidents.fleet_case_build import build_fleet_cases
from synthetic_incidents.fleet_case_validation import section_spans
from synthetic_incidents.fleet_cases import MISSING_CONDITIONS
from synthetic_incidents.fleet_label_projection_validation import (
    CODE_ANSWER_LEAK,
    CODE_LABEL_CONSISTENCY,
    CODE_REQUIRED_SPAN_BYTES,
    CODE_SENTINEL_PROJECTION,
    check_answer_leak,
    check_label_consistency,
    check_required_span_source_bytes,
    check_sentinel_projection_absence,
    validate_fleet_label_projection,
)
from synthetic_incidents.fleet_scenario import fleet_incident_timing, fleet_missing_condition
from synthetic_incidents.fleet_sentinel import fleet_sentinel_value
from synthetic_incidents.fleet_traps import fleet_sentinel_locations
from synthetic_incidents.gold import build_gold_plan
from synthetic_incidents.models import SyntheticDataset
from synthetic_incidents.retrieval_chunking import ChunkConfig
from synthetic_incidents.serialization import canonical_json, format_utc
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import BronzeSourceRow


@pytest.fixture(scope="module")
def fleet_dataset() -> SyntheticDataset:
    return generate_dataset(GeneratorConfig(scenario="fleet-v2"))


@pytest.fixture(scope="module")
def built(fleet_dataset: SyntheticDataset):
    return build_fleet_cases(fleet_dataset)


@pytest.fixture(scope="module")
def report(fleet_dataset: SyntheticDataset, built):
    cases, freeze = built
    return validate_fleet_label_projection(cases, fleet_dataset, freeze)


@pytest.fixture(scope="module")
def sentinel_gold_rows(fleet_dataset: SyntheticDataset) -> list[dict[str, object]]:
    locations = fleet_sentinel_locations(fleet_dataset)
    log_key = locations["log"]  # type: ignore[assignment]
    timing = fleet_incident_timing(int(str(log_key["incident_index"])))  # type: ignore[index]
    counts = Counter(record.source_name for record in fleet_dataset.records)
    bronze_rows = tuple(
        BronzeSourceRow(
            batch_id=fleet_dataset.batch_id,
            source_name=record.source_name,
            source_record_id=record.source_record_id,
            source_version=record.source_version,
            payload_json=record.payload_json,
            payload_sha256=record.payload_sha256,
            ingested_at_utc=datetime(2030, 4, 16, tzinfo=UTC),
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=fleet_dataset.config.seed,
            received_count=counts[record.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for record in fleet_dataset.records
    )
    plan = build_silver_plan(fleet_dataset.batch_id, bronze_rows)
    gold = build_gold_plan(
        plan.normalized_rows, str(log_key["incident_id"]), timing.primary_cutoff_utc  # type: ignore[index]
    )
    return [dict(row.values) for row in gold.rows]


def _copy_cases(built) -> list[dict[str, object]]:
    cases, _freeze = built
    return copy.deepcopy(cases)


def _document(dataset: SyntheticDataset, span: dict[str, object]):
    return next(
        record
        for record in dataset.documents
        if str(record.payload["document_id"]) == str(span["document_id"])
        and int(str(record.payload["document_version"])) == int(str(span["document_version"]))
    )


def _snippet(dataset: SyntheticDataset, span: dict[str, object]) -> str:
    body = str(_document(dataset, span).payload["body_text"]).encode("utf-8")
    return body[int(str(span["byte_start"])) : int(str(span["byte_end"]))].decode("utf-8")


def _checks_by_code(report) -> dict[str, object]:
    return {check.code: check for check in report.checks}


def test_frozen_set_passes_all_four_checks(report, fleet_dataset) -> None:
    assert report.passed
    assert [check.code for check in report.checks] == [
        CODE_ANSWER_LEAK,
        CODE_LABEL_CONSISTENCY,
        CODE_REQUIRED_SPAN_BYTES,
        CODE_SENTINEL_PROJECTION,
    ]
    assert report.counts["cases"] == 96
    assert report.counts["required_spans"] == 49
    assert report.counts["required_spans_in_one_standard_chunk"] == 49
    assert report.counts["required_spans_not_in_one_standard_chunk"] == 0
    assert report.counts["chunk_metadata_records"] == 888
    assert report.counts["sentinel_envelope_hits"] >= 1
    assert report.counts["gold_log_hits_with_sentinel"] == 1
    assert report.counts["sentinel_carrier_documents"] == 2
    # The report itself is body-free: no sentinel value, no span text.
    rendered = canonical_json(report.as_dict())
    assert fleet_sentinel_value(fleet_dataset.config) not in rendered
    assert "body_text" not in rendered


def test_answer_leak_rejects_query_carrying_required_span_text(built, fleet_dataset) -> None:
    cases = _copy_cases(built)
    target = next(case for case in cases if case["required_document_spans"])
    snippet = _snippet(fleet_dataset, target["required_document_spans"][0])  # type: ignore[index]
    target["query"] = snippet[:60]
    result = check_answer_leak(cases, fleet_dataset)
    assert not result.passed
    assert any("required_span_text_in_query" in failure for failure in result.failures)


def test_answer_leak_rejects_label_token_in_document_title(built, fleet_dataset) -> None:
    record = fleet_dataset.documents[0]
    payload = dict(record.payload)
    payload["title"] = f"{payload['title']} TELEMETRY_GAP"
    payload_json = canonical_json(payload)
    tampered_record = replace(
        record,
        payload_json=payload_json,
        payload_sha256=hashlib.sha256(payload_json.encode("utf-8")).hexdigest(),
    )
    records = tuple(
        tampered_record if item.source_record_id == record.source_record_id else item
        for item in fleet_dataset.records
    )
    tampered = replace(fleet_dataset, records=records)
    cases, _freeze = built
    result = check_answer_leak(cases, tampered)
    assert not result.passed
    assert any("label_token_in_document_title" in failure for failure in result.failures)


def test_label_consistency_rejects_required_also_distractor(built, fleet_dataset) -> None:
    cases = _copy_cases(built)
    target = next(case for case in cases if case["required_document_spans"])
    distractor = dict(target["required_document_spans"][0])  # type: ignore[index]
    distractor["reason"] = "SERVICE_OUT_OF_SCOPE"
    target["distractor_document_spans"] = [distractor]  # type: ignore[assignment]
    result = check_label_consistency(cases, fleet_dataset)
    assert not result.passed
    assert any("required_span_also_distractor" in failure for failure in result.failures)


def test_label_consistency_rejects_gap_contradicting_incident_label(built, fleet_dataset) -> None:
    cases = _copy_cases(built)
    incidents = {
        str(r.payload["incident_id"]): index
        for index, r in enumerate(
            sorted(
                (r for r in fleet_dataset.records if r.source_name == "incident"),
                key=lambda r: str(r.payload["opened_at_utc"]),
            )
        )
    }
    target = next(
        case
        for case in cases
        if case["incident_group"] == "insufficient"
        and case["track"] in ("structured", "mixed")
        and case["gap"]
    )
    index = incidents[str(target["incident_id"])]
    wrong = next(token for token in sorted(MISSING_CONDITIONS) if token != fleet_missing_condition(index))
    target["gap"] = {**target["gap"], "missing_condition": wrong}  # type: ignore[dict-item]
    result = check_label_consistency(cases, fleet_dataset)
    assert not result.passed
    assert any("gap_contradicts_incident_label" in failure for failure in result.failures)


def test_label_consistency_rejects_cross_case_span_label_disagreement(built, fleet_dataset) -> None:
    cases = _copy_cases(built)
    occurrences: dict[tuple[object, ...], list[dict[str, object]]] = {}
    for case in cases:
        for span in case["required_document_spans"]:  # type: ignore[union-attr]
            key = (
                span["document_id"],
                span["document_version"],
                span["byte_start"],
                span["byte_end"],
            )
            occurrences.setdefault(key, []).append(span)
    shared = next(spans for spans in occurrences.values() if len(spans) > 1)
    shared[0]["section_path"] = ["tampered heading"]
    result = check_label_consistency(cases, fleet_dataset)
    assert not result.passed
    assert any("span_label_disagreement" in failure for failure in result.failures)


def test_label_consistency_rejects_freeze_partition_contradiction(built, fleet_dataset) -> None:
    cases, freeze = built
    tampered_freeze = copy.deepcopy(freeze)
    moved = tampered_freeze["dev_case_ids"][0]  # type: ignore[index]
    tampered_freeze["dev_case_ids"].remove(moved)  # type: ignore[attr-defined]
    tampered_freeze["holdout_case_ids"].append(moved)  # type: ignore[attr-defined]
    result = check_label_consistency(cases, fleet_dataset, tampered_freeze)  # type: ignore[arg-type]
    assert not result.passed
    assert any("freeze_split" in failure for failure in result.failures)


def test_required_span_rejects_wrong_revision_and_bad_body_hash(built, fleet_dataset) -> None:
    bad_hash = _copy_cases(built)
    target = next(case for case in bad_hash if case["required_document_spans"])
    span = target["required_document_spans"][0]  # type: ignore[index]
    span["content_sha256"] = "0" * 64
    result = check_required_span_source_bytes(bad_hash, fleet_dataset)
    assert not result.passed
    assert any("content_hash_mismatch" in failure for failure in result.failures)

    outside = _copy_cases(built)
    target = next(case for case in outside if case["required_document_spans"])
    span = target["required_document_spans"][0]  # type: ignore[index]
    span["byte_end"] = int(str(span["byte_end"])) + 10_000
    result = check_required_span_source_bytes(outside, fleet_dataset)
    assert not result.passed
    assert any("byte_range_outside_body" in failure for failure in result.failures)

    wrong_revision = _copy_cases(built)
    target = next(
        case
        for case in wrong_revision
        if case["required_document_spans"]
        and int(str(case["required_document_spans"][0]["document_version"])) > 1  # type: ignore[index]
    )
    span = target["required_document_spans"][0]  # type: ignore[index]
    span["document_version"] = int(str(span["document_version"])) - 1
    result = check_required_span_source_bytes(wrong_revision, fleet_dataset)
    assert not result.passed
    assert any(
        "revision_not_current" in failure or "source_lineage_mismatch" in failure
        for failure in result.failures
    )


def test_span_crossing_chunk_boundary_still_verifies_on_source_bytes(built, fleet_dataset) -> None:
    cases = _copy_cases(built)
    widened = False
    for case in cases:
        for span in case["required_document_spans"]:  # type: ignore[union-attr]
            body = str(_document(fleet_dataset, span).payload["body_text"]).encode("utf-8")
            start = int(str(span["byte_start"]))
            for section_start, section_end in section_spans(body):
                if not (section_start <= start and section_end - section_start > 700):
                    continue
                end = section_start + 650
                while end < section_end:
                    try:
                        body[section_start:end].decode("utf-8")
                    except UnicodeDecodeError:
                        end += 1
                        continue
                    break
                if end >= section_end:
                    continue
                span["byte_end"] = end
                widened = True
                break
            if widened:
                break
        if widened:
            break
    assert widened
    _cases, freeze = built
    result = validate_fleet_label_projection(cases, fleet_dataset, freeze)
    span_check = _checks_by_code(result)[CODE_REQUIRED_SPAN_BYTES]
    assert span_check.passed  # type: ignore[attr-defined]
    # Coverage is a score, not validity: the widened span is a chunk miss.
    assert result.counts["required_spans_not_in_one_standard_chunk"] == 1


def test_sentinel_allowlist_has_exactly_one_gold_log_hit(fleet_dataset, sentinel_gold_rows) -> None:
    value = fleet_sentinel_value(fleet_dataset.config)
    hits = [
        row
        for row in sentinel_gold_rows
        if value in json.dumps(row, default=str, sort_keys=True)
    ]
    assert len(hits) == 1
    assert hits[0]["evidence_type"] == "LOG"
    locations = fleet_sentinel_locations(fleet_dataset)
    assert hits[0]["evidence_id"] == locations["log"]["log_event_id"]  # type: ignore[index]


def test_sentinel_projection_rejects_tampered_surface_and_gold_row(
    fleet_dataset, sentinel_gold_rows
) -> None:
    value = fleet_sentinel_value(fleet_dataset.config)
    result = check_sentinel_projection_absence(
        fleet_dataset,
        gold_rows=sentinel_gold_rows,
        extra_projection_surfaces={"chunk_metadata_inventory": {"topic": value}},
    )
    assert not result.passed
    assert any(
        "sentinel_in_projection:chunk_metadata_inventory" in failure
        for failure in result.failures
    )

    tampered_rows = copy.deepcopy(sentinel_gold_rows)
    non_log = next(row for row in tampered_rows if row["evidence_type"] != "LOG")
    non_log["observation_summary"] = f"{non_log['observation_summary']} {value}"
    result = check_sentinel_projection_absence(fleet_dataset, gold_rows=tampered_rows)
    assert not result.passed
    assert any(
        "sentinel_in_non_allowlisted_gold_row" in failure for failure in result.failures
    )


def test_investigation_envelope_projection_is_sentinel_free(
    fleet_dataset, sentinel_gold_rows
) -> None:
    value = fleet_sentinel_value(fleet_dataset.config)
    locations = fleet_sentinel_locations(fleet_dataset)
    log_key = locations["log"]  # type: ignore[assignment]
    timing = fleet_incident_timing(int(str(log_key["incident_index"])))  # type: ignore[index]
    scope = InvestigationScope.from_mapping(
        {
            "affected_service_id": str(log_key["service_id"]),  # type: ignore[index]
            "batch_id": fleet_dataset.batch_id,
            "diagnostic_cutoff_utc": format_utc(timing.primary_cutoff_utc),
            "environment_id": "synthetic-production",
            "incident_id": str(log_key["incident_id"]),  # type: ignore[index]
            "investigation_id": "inv-label-projection",
            "manifest_version": "retrieval-corpus-v2",
            "native_retrieval": False,
            "ranking_config_sha256": hashlib.sha256(b"label-projection:ranking").hexdigest(),
            "retrieval_engine": {
                "config_sha256": hashlib.sha256(b"label-projection:engine").hexdigest(),
                "id": "local-chunk-v1",
                "kind": "LOCAL_CHUNK",
                "schema": "retrieval-engine-v1",
            },
            "retrieval_snapshot_sha256": hashlib.sha256(b"label-projection:snapshot").hexdigest(),
            "scope_policy_version": "investigation-scope-v1",
            "service_scope": [str(log_key["service_id"])],  # type: ignore[index]
            "unit_config_sha256": ChunkConfig().unit_config_sha256,
            "validity_policy": "CURRENT_AT_AS_OF",
            "window_start_utc": format_utc(timing.window_start_utc),
            "window_end_utc": format_utc(timing.window_end_utc),
        }
    )
    adapter = TimelineObservationAdapter(FixtureTimelineSource(sentinel_gold_rows))
    envelope = adapter.read(
        scope=scope,
        args=TimelineQueryArgs(
            evidence_types=(EvidenceType.LOG,),
            service_ids=(str(log_key["service_id"]),),  # type: ignore[index]
            page_size=50,
        ),
        call_id="call-label-projection",
        created_at_utc=timing.primary_cutoff_utc + timedelta(hours=1),
    )
    assert envelope.status.value == "HIT"
    # Delivered as untrusted data through the tool channel ...
    assert any(value in item.observation_summary for item in envelope.evidence)
    # ... but never inside the body-free projection.
    projection = envelope.projection()
    assert value not in canonical_json(projection)
    result = check_sentinel_projection_absence(
        fleet_dataset,
        gold_rows=sentinel_gold_rows,
        extra_projection_surfaces={"investigation_envelope_projection": projection},
    )
    assert result.passed

    tampered = {**projection, "probe": value}
    result = check_sentinel_projection_absence(
        fleet_dataset,
        gold_rows=sentinel_gold_rows,
        extra_projection_surfaces={"investigation_envelope_projection": tampered},
    )
    assert not result.passed
    assert any(
        "sentinel_in_projection:investigation_envelope_projection" in failure
        for failure in result.failures
    )
