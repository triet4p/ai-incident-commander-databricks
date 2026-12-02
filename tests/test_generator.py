from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime, timedelta
import json
from hashlib import sha256

import pytest

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.config import DEFAULT_SCENARIO_CLOCK_UTC
from synthetic_incidents.models import SourceRecord, SyntheticDataset
from synthetic_incidents.serialization import format_utc
from synthetic_incidents.sql import render_bronze_sql, render_fixture_manifest


def _rows(
    dataset: SyntheticDataset, source_name: str
) -> list[tuple[SourceRecord, dict[str, object]]]:
    return [
        (record, record.payload)
        for record in dataset.records
        if record.source_name == source_name
    ]


def _event_time(payload: dict[str, object], field: str = "event_time_utc") -> datetime:
    value = payload[field]
    assert isinstance(value, str)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _metric_rows(
    dataset: SyntheticDataset, service_id: str
) -> list[tuple[SourceRecord, dict[str, object]]]:
    return [
        (record, payload)
        for record, payload in _rows(dataset, "metric_sample")
        if payload["service_id"] == service_id
    ]


def _value(payload: dict[str, object], metric_name: str) -> float:
    value = payload["measurement_value"]
    assert isinstance(value, (int, float))
    assert payload["metric_name"] == metric_name
    return float(value)


@pytest.mark.parametrize("scenario", ["walkthrough-a", "walkthrough-b", "walkthrough-c"])
def test_each_scenario_preserves_contract_keys_and_explicit_utc(scenario: str) -> None:
    dataset = generate_dataset(GeneratorConfig(scenario=scenario, seed=23))
    source_names = {record.source_name for record in dataset.records}
    required_sources = {
        "service",
        "service_dependency",
        "incident",
        "metric_sample",
        "log_event",
        "trace_span",
        "alert_event",
        "incident_event",
        "incident_evidence_link",
        "document_version",
    }
    assert required_sources <= source_names
    if scenario == "walkthrough-a":
        assert "deployment" in source_names

    source_keys = {
        (record.source_name, record.source_record_id, record.source_version)
        for record in dataset.records
    }
    assert len(source_keys) == len(dataset.records)

    service_ids = {payload["service_id"] for _, payload in _rows(dataset, "service")}
    incident_ids = {payload["incident_id"] for _, payload in _rows(dataset, "incident")}
    trace_ids = {payload["trace_id"] for _, payload in _rows(dataset, "trace_span")}
    evidence_keys = {
        (record.source_name, record.source_record_id, record.source_version)
        for record in dataset.records
        if record.source_name != "incident_evidence_link"
    }
    incident_payload = _rows(dataset, "incident")[0][1]
    window_start = datetime.fromisoformat(
        str(incident_payload["window_start_utc"]).replace("Z", "+00:00")
    )
    window_end = datetime.fromisoformat(
        str(incident_payload["window_end_utc"]).replace("Z", "+00:00")
    )
    spans_by_trace: dict[str, set[str]] = defaultdict(set)

    for record in dataset.records:
        payload = record.payload
        assert payload["source_available_at_utc"] == format_utc(record.source_available_at_utc)
        assert record.source_available_at_utc.utcoffset() == timedelta(0)
        for field, value in payload.items():
            if field.endswith("_utc") and value is not None:
                assert isinstance(value, str)
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                assert parsed.utcoffset() == timedelta(0)

        if record.source_name == "service_dependency":
            assert payload["caller_service_id"] in service_ids
            assert payload["dependency_service_id"] in service_ids
        elif record.source_name == "incident":
            assert payload["affected_service_id"] in service_ids
            assert payload["incident_id"] in incident_ids
            assert payload["window_start_utc"] < payload["window_end_utc"]
        elif record.source_name == "metric_sample":
            assert payload["service_id"] in service_ids
            assert payload["measurement_unit"] in {
                "ms",
                "ratio",
                "requests_per_second",
                "count",
            }
            if payload["measurement_unit"] == "ratio":
                assert 0.0 <= float(payload["measurement_value"]) <= 1.0
            event_time = _event_time(payload)
            assert window_start <= event_time < window_end
            assert payload["dependency_service_id"] is None or payload[
                "dependency_service_id"
            ] in service_ids
        elif record.source_name == "deployment":
            assert payload["service_id"] in service_ids
        elif record.source_name == "trace_span":
            assert payload["service_id"] in service_ids
            assert payload["trace_id"] in trace_ids
            span_start = _event_time(payload, "started_at_utc")
            span_end = _event_time(payload, "ended_at_utc")
            assert span_end >= span_start
            spans_by_trace[str(payload["trace_id"])].add(str(payload["span_id"]))
        elif record.source_name == "log_event":
            assert payload["service_id"] in service_ids
            assert payload["trace_id"] is None or payload["trace_id"] in trace_ids
        elif record.source_name == "incident_event":
            assert payload["incident_id"] in incident_ids
        elif record.source_name == "document_version":
            assert payload["service_id"] in service_ids
            body = payload["body_text"]
            assert isinstance(body, str)
            assert payload["body_sha256"] == sha256(body.encode("utf-8")).hexdigest()
        elif record.source_name == "incident_evidence_link":
            target = (
                payload["evidence_source_name"],
                payload["evidence_source_record_id"],
                payload["evidence_source_version"],
            )
            assert target in evidence_keys
            assert payload["incident_id"] in incident_ids

    for record in dataset.records:
        if record.source_name != "trace_span":
            continue
        payload = record.payload
        parent_span_id = payload["parent_span_id"]
        if parent_span_id is not None:
            assert parent_span_id in spans_by_trace[str(payload["trace_id"])]


def test_same_inputs_produce_identical_records_and_logical_hash() -> None:
    config = GeneratorConfig(
        scenario="walkthrough-a",
        seed=811,
        scenario_clock_utc=datetime(2030, 4, 15, 14, 20, tzinfo=UTC),
        traffic_scale=1.25,
    )
    first = generate_dataset(config)
    second = generate_dataset(GeneratorConfig(**config.model_dump()))

    assert first.batch_id == second.batch_id
    assert first.records == second.records
    assert first.logical_sha256 == second.logical_sha256
    assert render_bronze_sql(first) == render_bronze_sql(second)
    assert render_fixture_manifest(first) == render_fixture_manifest(second)


def test_seed_and_config_changes_update_relevant_fixture_content() -> None:
    baseline = generate_dataset(GeneratorConfig(seed=31))
    changed_seed = generate_dataset(GeneratorConfig(seed=32))
    changed_scale = generate_dataset(GeneratorConfig(seed=31, traffic_scale=1.5))
    changed_clock = generate_dataset(
        GeneratorConfig(
            seed=31,
            scenario_clock_utc=DEFAULT_SCENARIO_CLOCK_UTC + timedelta(days=1),
        )
    )

    assert baseline.config.config_sha256 == changed_seed.config.config_sha256
    assert baseline.batch_id != changed_seed.batch_id
    assert baseline.logical_sha256 != changed_seed.logical_sha256
    assert [row.source_record_id for row, _ in _rows(baseline, "metric_sample")] != [
        row.source_record_id for row, _ in _rows(changed_seed, "metric_sample")
    ]
    assert [payload["measurement_value"] for _, payload in _rows(baseline, "metric_sample")] != [
        payload["measurement_value"] for _, payload in _rows(changed_seed, "metric_sample")
    ]
    assert sorted(
        payload["body_sha256"] for _, payload in _rows(baseline, "document_version")
    ) == sorted(
        payload["body_sha256"] for _, payload in _rows(changed_seed, "document_version")
    )

    assert baseline.config.config_sha256 != changed_scale.config.config_sha256
    assert baseline.logical_sha256 != changed_scale.logical_sha256
    baseline_rates = [
        payload["measurement_value"]
        for _, payload in _rows(baseline, "metric_sample")
        if payload["metric_name"] == "request_rate"
    ]
    scaled_rates = [
        payload["measurement_value"]
        for _, payload in _rows(changed_scale, "metric_sample")
        if payload["metric_name"] == "request_rate"
    ]
    assert baseline_rates != scaled_rates

    assert baseline.config.config_sha256 != changed_clock.config.config_sha256
    assert baseline.logical_sha256 != changed_clock.logical_sha256
    assert _rows(baseline, "incident")[0][1]["opened_at_utc"] != _rows(
        changed_clock, "incident"
    )[0][1]["opened_at_utc"]


def test_walkthrough_a_has_correlated_evidence_and_control_deployment() -> None:
    dataset = generate_dataset(GeneratorConfig(scenario="walkthrough-a", seed=17))
    clock = dataset.config.scenario_clock_utc
    deployments = [payload for _, payload in _rows(dataset, "deployment")]
    at_rollout = {
        payload["service_id"]
        for payload in deployments
        if payload["started_at_utc"] == format_utc(clock - timedelta(minutes=15))
    }
    assert at_rollout == {"checkout-api", "profile-service"}

    checkout = _metric_rows(dataset, "checkout-api")
    baseline_latency = [
        _value(payload, "latency_ms")
        for _, payload in checkout
        if payload["metric_name"] == "latency_ms"
        and _event_time(payload) <= clock - timedelta(minutes=20)
    ]
    elevated_latency = [
        _value(payload, "latency_ms")
        for _, payload in checkout
        if payload["metric_name"] == "latency_ms"
        and _event_time(payload) in {clock - timedelta(minutes=13), clock - timedelta(minutes=11)}
    ]
    recovery_latency = [
        _value(payload, "latency_ms")
        for _, payload in checkout
        if payload["metric_name"] == "latency_ms"
        and _event_time(payload) == clock + timedelta(minutes=8)
    ]
    assert max(elevated_latency) > 3 * max(baseline_latency)
    assert recovery_latency and recovery_latency[0] < min(elevated_latency)

    traces = [payload for _, payload in _rows(dataset, "trace_span")]
    assert {"payment-provider-sim", "inventory-service"} <= {
        payload["service_id"] for payload in traces
    }
    assert all(
        payload["source_available_at_utc"] <= format_utc(clock) for payload in traces
    )
    correlated_ids = {
        payload["correlation_id"]
        for payload in traces
        if payload["correlation_id"] is not None
    }
    assert correlated_ids
    assert any(
        payload["correlation_id"] in correlated_ids
        for _, payload in _rows(dataset, "log_event")
    )
    event_types = {payload["event_type"] for _, payload in _rows(dataset, "incident_event")}
    assert {"DETECTED", "OPENED", "INVESTIGATION_STARTED", "MITIGATION_APPLIED", "RECOVERY_OBSERVED"} <= event_types


def test_walkthrough_b_keeps_dependency_gap_and_late_trace_out_of_cutoff() -> None:
    dataset = generate_dataset(GeneratorConfig(scenario="walkthrough-b", seed=19))
    clock = dataset.config.scenario_clock_utc
    provider_samples = [
        payload
        for _, payload in _metric_rows(dataset, "payment-provider-sim")
        if clock - timedelta(minutes=12) <= _event_time(payload) < clock
    ]
    assert provider_samples == []

    checkout_samples = [
        payload
        for _, payload in _metric_rows(dataset, "checkout-api")
        if payload["metric_name"] == "latency_ms"
        and _event_time(payload) == clock - timedelta(minutes=13)
    ]
    assert checkout_samples
    assert max(_value(payload, "latency_ms") for payload in checkout_samples) > 3 * 48.0

    late_spans = [payload for _, payload in _rows(dataset, "trace_span")]
    assert late_spans
    assert all(
        clock - timedelta(minutes=5)
        <= _event_time(payload)
        < clock - timedelta(minutes=5) + timedelta(seconds=1)
        and payload["source_available_at_utc"] == format_utc(clock + timedelta(minutes=12))
        for payload in late_spans
    )
    assert all(payload["source_available_at_utc"] > format_utc(clock) for payload in late_spans)
    assert any(payload["state"] == "FIRING" for _, payload in _rows(dataset, "alert_event"))


def test_walkthrough_c_preserves_two_observed_paths_and_partial_correlation() -> None:
    dataset = generate_dataset(GeneratorConfig(scenario="walkthrough-c", seed=29))
    clock = dataset.config.scenario_clock_utc
    for service_id, baseline in (("checkout-api", 48.0), ("payment-provider-sim", 74.0)):
        elevated = [
            _value(payload, "latency_ms")
            for _, payload in _metric_rows(dataset, service_id)
            if payload["metric_name"] == "latency_ms"
            and _event_time(payload)
            in {clock - timedelta(minutes=12), clock - timedelta(minutes=11)}
        ]
        assert elevated and min(elevated) > 3 * baseline

    trace_groups: dict[str, list[dict[str, object]]] = defaultdict(list)
    for _, payload in _rows(dataset, "trace_span"):
        trace_groups[str(payload["trace_id"])].append(payload)
    service_paths = [
        {payload["service_id"] for payload in spans}
        for spans in trace_groups.values()
    ]
    assert any("payment-provider-sim" not in path for path in service_paths)
    assert any("payment-provider-sim" in path for path in service_paths)
    assert any(
        payload["correlation_id"] is None
        for spans in trace_groups.values()
        for payload in spans
    )
    assert any(
        payload["correlation_id"] is None
        for _, payload in _rows(dataset, "log_event")
    )
    alert_services = {payload["service_id"] for _, payload in _rows(dataset, "alert_event")}
    assert {"checkout-api", "payment-provider-sim"} <= alert_services


def test_config_rejects_naive_reference_clock() -> None:
    with pytest.raises(ValueError, match="UTC offset"):
        GeneratorConfig(scenario_clock_utc=datetime(2030, 4, 15, 14, 20))


def test_output_rendering_has_no_path_or_run_specific_content() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=41))
    first_sql = render_bronze_sql(dataset)
    second_sql = render_bronze_sql(dataset)
    first_manifest = render_fixture_manifest(dataset)
    second_manifest = render_fixture_manifest(dataset)

    assert first_sql == second_sql
    assert first_manifest == second_manifest
    parsed = json.loads(first_manifest)
    assert parsed["logical_sha256"] == dataset.logical_sha256
    assert parsed["record_count"] == len(dataset.records)
    assert parsed["document_count"] == len(dataset.documents)
    assert "CURRENT_TIMESTAMP()" in first_sql


def test_document_versions_match_reference_and_remain_observational() -> None:
    dataset = generate_dataset(GeneratorConfig(scenario="walkthrough-a", seed=43))
    clock = dataset.config.scenario_clock_utc
    documents = [payload for _, payload in _rows(dataset, "document_version")]
    assert {payload["document_kind"] for payload in documents} == {"RUNBOOK", "POSTMORTEM"}
    assert all(
        datetime.fromisoformat(str(payload["published_at_utc"]).replace("Z", "+00:00"))
        < clock
        for payload in documents
    )

    checkout_runbook = [
        payload
        for payload in documents
        if payload["document_kind"] == "RUNBOOK"
        and payload["service_id"] == "checkout-api"
    ]
    assert {payload["document_version"] for payload in checkout_runbook} == {1, 2}
    first_revision = next(payload for payload in checkout_runbook if payload["document_version"] == 1)
    current_revision = next(
        payload for payload in checkout_runbook if payload["document_version"] == 2
    )
    assert first_revision["valid_to_utc"] == current_revision["valid_from_utc"]
    assert current_revision["valid_to_utc"] is None
    assert datetime.fromisoformat(
        str(current_revision["valid_from_utc"]).replace("Z", "+00:00")
    ) <= clock

    forbidden_fields = {"case_type", "root_cause", "expected_answer", "rubric"}
    assert all(forbidden_fields.isdisjoint(payload) for payload in documents)
