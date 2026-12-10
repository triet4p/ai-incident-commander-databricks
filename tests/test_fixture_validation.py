"""Fault injection for the local fixture validator.

Every mutation starts from the generated fleet batch, rebuilds identities
honestly (canonical payload hashing via ``make_source_record`` and a
recomputed ``logical_sha256``), and asserts the validator fails with the
specific check code for the injected defect — never merely that it fails.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
from pathlib import Path

import pytest

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.cli import main as cli_main
from synthetic_incidents.fleet_corpus import fleet_decisive_span, fleet_document_pair, section_spans
from synthetic_incidents.fleet_scenario import fleet_affected_service_id, fleet_incident_timing
from synthetic_incidents.fleet_telemetry import fleet_gap_window, payload_timestamp
from synthetic_incidents.fixture_validation import validate_fleet_dataset, validate_v1_dataset
from synthetic_incidents.generator import logical_sha256_for
from synthetic_incidents.models import SourceRecord, SyntheticDataset, make_source_record
from synthetic_incidents.serialization import format_utc
from synthetic_incidents.service_alias import SERVICE_ALIAS_INTERVALS, ServiceAliasInterval


@pytest.fixture(scope="module")
def fleet_dataset() -> SyntheticDataset:
    return generate_dataset(GeneratorConfig(scenario="fleet-v2"))


def _rebuild(dataset: SyntheticDataset, records: list[SourceRecord]) -> SyntheticDataset:
    ordered = tuple(
        sorted(records, key=lambda row: (row.source_name, row.source_record_id, row.source_version))
    )
    return SyntheticDataset(
        config=dataset.config,
        batch_id=dataset.batch_id,
        records=ordered,
        logical_sha256=logical_sha256_for(dataset.config, dataset.batch_id, ordered),
    )


def _mutate(
    dataset: SyntheticDataset,
    predicate,
    mutate_payload,
    *,
    available_at=None,
) -> SyntheticDataset:
    records: list[SourceRecord] = []
    mutated = 0
    for record in dataset.records:
        if mutated == 0 and predicate(record):
            payload = mutate_payload(dict(record.payload))
            records.append(
                make_source_record(
                    record.source_name,
                    record.source_record_id,
                    record.source_available_at_utc if available_at is None else available_at,
                    payload,
                    source_version=record.source_version,
                )
            )
            mutated += 1
        else:
            records.append(record)
    assert mutated == 1, "mutation predicate matched no record"
    return _rebuild(dataset, records)


def _validate(dataset: SyntheticDataset, **kwargs):
    kwargs.setdefault("check_determinism", False)
    return validate_fleet_dataset(dataset, **kwargs)


def test_generated_fleet_fixture_passes_all_structural_checks(
    fleet_dataset: SyntheticDataset,
) -> None:
    report = validate_fleet_dataset(fleet_dataset, check_determinism=True)
    assert report.verdict == "PASS"
    assert report.failure_codes == ()
    assert report.counts["raw_records"] == 32_024
    assert report.counts["valid_silver_records"] == 32_000
    assert report.counts["quarantined_records"] == 24
    assert report.counts["document_files"] == 108
    assert report.counts["sections"] == 528
    assert report.counts["chunks"] == 888


def test_v1_fixtures_pass_and_tampered_logical_hash_fails() -> None:
    for scenario in ("walkthrough-a", "walkthrough-b", "walkthrough-c"):
        dataset = generate_dataset(GeneratorConfig(scenario=scenario))
        report = validate_v1_dataset(dataset)
        assert report.verdict == "PASS", (scenario, report.failure_codes)
    tampered = replace(
        generate_dataset(GeneratorConfig(scenario="walkthrough-a")),
        logical_sha256="0" * 64,
    )
    report = validate_v1_dataset(tampered, check_determinism=False)
    assert report.verdict == "FAIL"
    assert "v1_identity" in report.failure_codes


def test_overlapping_document_revision_fails_revision_intervals(
    fleet_dataset: SyntheticDataset,
) -> None:
    by_document: dict[str, list[SourceRecord]] = defaultdict(list)
    for record in fleet_dataset.documents:
        by_document[str(record.payload["document_id"])].append(record)
    multi = next(records for records in by_document.values() if len(records) >= 2)
    ordered = sorted(multi, key=lambda record: payload_timestamp(record.payload, "valid_from_utc"))
    second_from = payload_timestamp(ordered[1].payload, "valid_from_utc")
    earlier_id = ordered[0].source_record_id

    def widen(payload: dict[str, object]) -> dict[str, object]:
        payload["valid_to_utc"] = format_utc(second_from + timedelta(days=1))
        return payload

    mutated = _mutate(fleet_dataset, lambda r: r.source_record_id == earlier_id, widen)
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "revision_intervals" in report.failure_codes


def test_dangling_evidence_link_fails_referential_integrity(
    fleet_dataset: SyntheticDataset,
) -> None:
    def break_link(payload: dict[str, object]) -> dict[str, object]:
        payload["evidence_source_record_id"] = "evidence-missing-0001"
        return payload

    mutated = _mutate(
        fleet_dataset,
        lambda r: r.source_name == "incident_evidence_link",
        break_link,
    )
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "referential_integrity" in report.failure_codes


def test_wrong_quarantine_count_fails_grain_counts(fleet_dataset: SyntheticDataset) -> None:
    spans = [r for r in fleet_dataset.records if r.source_name == "trace_span"]
    span_ids = {str(r.payload["span_id"]) for r in spans}
    orphan = next(
        r
        for r in spans
        if r.payload.get("parent_span_id") is not None
        and str(r.payload["parent_span_id"]) not in span_ids
    )
    sibling = next(
        r
        for r in spans
        if r.payload["trace_id"] == orphan.payload["trace_id"]
        and r.source_record_id != orphan.source_record_id
    )

    def adopt(payload: dict[str, object]) -> dict[str, object]:
        payload["parent_span_id"] = sibling.payload["span_id"]
        return payload

    mutated = _mutate(fleet_dataset, lambda r: r.source_record_id == orphan.source_record_id, adopt)
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "grain_counts" in report.failure_codes


def test_zero_filled_telemetry_gap_fails_telemetry_gap(fleet_dataset: SyntheticDataset) -> None:
    index = 7
    gap_start, _gap_end = fleet_gap_window(index)
    affected = fleet_affected_service_id(index)
    template = next(
        r
        for r in fleet_dataset.records
        if r.source_name == "metric_sample"
        and r.payload.get("service_id") == affected
        and r.payload.get("metric_name") == "latency_ms"
        and r.payload.get("measurement_unit") == "ms"
    )
    payload = dict(template.payload)
    payload.update(
        {
            "metric_sample_id": "metric-gap-zero-0001",
            "event_time_utc": format_utc(gap_start),
            "measurement_value": 0,
        }
    )
    zero_row = make_source_record(
        "metric_sample", "metric-gap-zero-0001", gap_start, payload
    )
    mutated = _rebuild(fleet_dataset, [*fleet_dataset.records, zero_row])
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "telemetry_gap" in report.failure_codes


def test_bad_unit_fails_units_budget(fleet_dataset: SyntheticDataset) -> None:
    def bad_unit(payload: dict[str, object]) -> dict[str, object]:
        payload["measurement_unit"] = "count/s"
        return payload

    mutated = _mutate(
        fleet_dataset,
        lambda r: r.source_name == "metric_sample"
        and r.payload.get("metric_name") == "error_rate",
        bad_unit,
    )
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "units_budget" in report.failure_codes


def test_decisive_span_split_across_chunks_fails_units_budget(
    fleet_dataset: SyntheticDataset,
) -> None:
    target = None
    for record in fleet_dataset.documents:
        body = str(record.payload["body_text"]).encode("utf-8")
        if len(body) <= 8_192:
            continue
        decisive = fleet_decisive_span(body)
        if decisive is None:
            continue
        for section_start, section_end in section_spans(body):
            if section_start <= decisive[0] and decisive[1] <= section_end:
                offset = (decisive[0] - section_start) % 600
                if 10 <= offset <= 580:
                    target = (record, body, decisive, section_start, 600 - offset - 5)
                break
        if target is not None:
            break
    assert target is not None, "no long document with a movable decisive span"
    record, body, _decisive, section_start, pad_length = target
    line_end = body.index(b"\n", section_start) + 1
    new_body = body[:line_end] + b"x" * pad_length + body[line_end:]

    def split_span(payload: dict[str, object]) -> dict[str, object]:
        payload["body_text"] = new_body.decode("utf-8")
        payload["body_sha256"] = sha256(new_body).hexdigest()
        return payload

    mutated = _mutate(fleet_dataset, lambda r: r.source_record_id == record.source_record_id, split_span)
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "units_budget" in report.failure_codes


def test_duplicate_source_key_fails_replay_correction(fleet_dataset: SyntheticDataset) -> None:
    duplicate = next(r for r in fleet_dataset.records if r.source_name == "metric_sample")
    mutated = _rebuild(fleet_dataset, [*fleet_dataset.records, duplicate])
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "replay_correction" in report.failure_codes


def test_label_token_in_payload_fails_label_leak(fleet_dataset: SyntheticDataset) -> None:
    def leak(payload: dict[str, object]) -> dict[str, object]:
        payload["message"] = str(payload["message"]) + " EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"
        return payload

    mutated = _mutate(fleet_dataset, lambda r: r.source_name == "log_event", leak)
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "label_leak" in report.failure_codes


def test_availability_pair_mutation_fails_availability_validity(
    fleet_dataset: SyntheticDataset,
) -> None:
    timing = fleet_incident_timing(0)
    assert timing.secondary_cutoff_utc is not None
    effective_first, _available_first = fleet_document_pair(
        fleet_dataset.records,
        service_id=fleet_affected_service_id(0),
        primary_cutoff_utc=timing.primary_cutoff_utc,
        secondary_cutoff_utc=timing.secondary_cutoff_utc,
    )
    mutated = _mutate(
        fleet_dataset,
        lambda r: r.source_record_id == effective_first.source_record_id,
        lambda payload: payload,
        available_at=timing.primary_cutoff_utc,
    )
    report = _validate(mutated)
    assert report.verdict == "FAIL"
    assert "availability_validity" in report.failure_codes


def test_overlapping_alias_parameter_fails_revision_intervals(
    fleet_dataset: SyntheticDataset,
) -> None:
    first = SERVICE_ALIAS_INTERVALS[0]
    overlapping = ServiceAliasInterval(
        environment_id=first.environment_id,
        alias=first.alias,
        service_id="checkout-api",
        valid_from_utc=first.valid_from_utc,
        valid_to_utc=first.valid_to_utc,
        source_available_at_utc=first.source_available_at_utc,
    )
    report = _validate(
        fleet_dataset,
        alias_intervals=(*SERVICE_ALIAS_INTERVALS, overlapping),
    )
    assert report.verdict == "FAIL"
    assert "revision_intervals" in report.failure_codes


def test_validate_fixtures_cli_writes_body_free_pass_report(tmp_path: Path) -> None:
    output_dir = tmp_path / "validation"
    exit_code = cli_main(
        ["validate-fixtures", "--seed", "42", "--output-dir", str(output_dir)]
    )
    assert exit_code == 0
    payload = json.loads((output_dir / "validation.json").read_text(encoding="utf-8"))
    markdown = (output_dir / "validation.md").read_text(encoding="utf-8")
    assert payload["verdict"] == "PASS"
    assert payload["failure_codes"] == []
    assert payload["counts"]["raw_records"] == 32_024
    assert payload["counts"]["valid_silver_records"] == 32_000
    assert payload["counts"]["v1:walkthrough-a:raw_records"] == 265
    combined = json.dumps(payload) + markdown
    assert "Decision point" not in combined
    assert "body_text" not in combined
    assert "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF" not in combined
