"""Fleet telemetry: metric grid, logs, alerts, traces, links, deliveries."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import lru_cache

import pytest

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.bronze import BronzeConflictError
from synthetic_incidents.bronze_records import validate_source_version_payloads
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION
from synthetic_incidents.fleet_labels import fleet_incident_evidence_labels
from synthetic_incidents.fleet_scenario import (
    FLEET_DEPENDENCIES,
    FLEET_SERVICES,
    fleet_affected_service_id,
    fleet_incident_timing,
    fleet_missing_condition,
    fleet_private_labels,
    fleet_unrelated_service_id,
)
from synthetic_incidents.fleet_telemetry import (
    FLEET_METRIC_UNITS,
    FLEET_ONE_MINUTE_METRICS,
    FLEET_RETRY_LOG_SLOTS,
    fleet_correction_deliveries,
    fleet_gap_window,
    fleet_log_record_id,
    fleet_replay_deliveries,
    payload_timestamp,
)
from synthetic_incidents.models import SyntheticDataset, make_source_record, synthetic_record_id
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import BronzeSourceRow
from synthetic_incidents.trace_coverage import derive_span_coverage

INGESTED_AT = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
LATER_INGESTED_AT = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
BATCH_START = datetime(2030, 4, 15, tzinfo=UTC)


@lru_cache(maxsize=1)
def _dataset() -> SyntheticDataset:
    return generate_dataset(GeneratorConfig(scenario="fleet-v2"))


def _rows(dataset: SyntheticDataset, source_name: str) -> list:
    return [r for r in dataset.records if r.source_name == source_name]

@lru_cache(maxsize=1)
def _parsed_metrics():
    return [
        (r, r.payload, payload_timestamp(r.payload, "event_time_utc"))
        for r in _rows(_dataset(), "metric_sample")
    ]


def _bronze_rows(dataset, records, *, batch_id=None, ingested_at=INGESTED_AT):
    counts = Counter(r.source_name for r in records)
    return tuple(
        BronzeSourceRow(
            batch_id=batch_id or dataset.batch_id,
            source_name=r.source_name,
            source_record_id=r.source_record_id,
            source_version=r.source_version,
            payload_json=r.payload_json,
            payload_sha256=r.payload_sha256,
            ingested_at_utc=ingested_at,
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=dataset.config.seed,
            received_count=counts[r.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for r in records
    )


@lru_cache(maxsize=1)
def _plan():
    dataset = _dataset()
    return build_silver_plan(dataset.batch_id, _bronze_rows(dataset, dataset.records))


def test_metric_grid_exact_counts_cadence_late_and_gaps() -> None:
    dataset = _dataset()
    metrics = _rows(dataset, "metric_sample")
    assert len(metrics) == 29_592
    assert len({r.source_record_id for r in metrics}) == 29_592
    assert {r.payload["metric_name"] for r in metrics} == set(FLEET_METRIC_UNITS)
    assert len(FLEET_METRIC_UNITS) == 14
    assert len(FLEET_ONE_MINUTE_METRICS) == 3

    by_name = Counter(r.payload["metric_name"] for r in metrics)
    for name in FLEET_ONE_MINUTE_METRICS:
        expected = 8 * 720 - (360 if name == "latency_ms" else 0)
        assert by_name[name] == expected
    for name in set(FLEET_METRIC_UNITS) - set(FLEET_ONE_MINUTE_METRICS):
        assert by_name[name] == 8 * 144

    # Expected grid before gaps: 24 series x 720 + 88 series x 144.
    assert 24 * 720 + 88 * 144 == 29_952

    late = [
        r for r in metrics
        if r.source_available_at_utc - payload_timestamp(r.payload, "event_time_utc")
        == timedelta(minutes=45)
    ]
    assert len(late) == 232
    one_minute_late = [r for r in late if r.payload["metric_name"] in FLEET_ONE_MINUTE_METRICS]
    five_minute_late = [r for r in late if r.payload["metric_name"] not in FLEET_ONE_MINUTE_METRICS]
    assert len(one_minute_late) == 24 * 6
    assert len(five_minute_late) == 88
    for record in one_minute_late:
        moment = payload_timestamp(record.payload, "event_time_utc")
        assert (moment.hour * 60 + moment.minute) % 120 == 119

    present = {
        (str(r.payload["service_id"]), str(r.payload["metric_name"]),
         payload_timestamp(r.payload, "event_time_utc"))
        for r in metrics
    }
    windows_by_service: dict[str, list[tuple[datetime, datetime]]] = defaultdict(list)
    for index in range(24):
        affected = fleet_affected_service_id(index)
        gap_start, gap_end = fleet_gap_window(index)
        assert gap_end - gap_start == timedelta(minutes=15)
        for offset in range(15):
            moment = gap_start + timedelta(minutes=offset)
            assert (affected, "latency_ms", moment) not in present
        windows_by_service[affected].append((gap_start, gap_end))
        # Page-50/top-N exercise: 75 latency rows remain in the 90-minute window.
        timing = fleet_incident_timing(index)
        in_window = [
            record
            for record, payload, moment in _parsed_metrics()
            if payload["service_id"] == affected
            and payload["metric_name"] == "latency_ms"
            and timing.window_start_utc <= moment < timing.window_end_utc
        ]
        effective_start = max(timing.window_start_utc, BATCH_START)
        effective_end = min(
            timing.window_end_utc, BATCH_START + timedelta(hours=12)
        )
        grid_points = int((effective_end - effective_start) / timedelta(minutes=1))
        gap_overlap = max(
            timedelta(0),
            min(gap_end, effective_end) - max(gap_start, effective_start),
        )
        expected_in_window = grid_points - int(gap_overlap / timedelta(minutes=1))
        assert len(in_window) == expected_in_window
        if index == 0:
            # Early incident windows hold 75 rows: enough for page-50 checks.
            assert len(in_window) == 75
    for windows in windows_by_service.values():
        ordered = sorted(windows)
        for (_, prev_end), (next_start, _) in zip(ordered, ordered[1:], strict=False):
            assert prev_end <= next_start


def test_metric_seconds_rows_convert_to_ms_in_silver() -> None:
    dataset = _dataset()
    plan = _plan()
    seconds_rows = [
        r for r in _rows(dataset, "metric_sample") if r.payload["measurement_unit"] == "s"
    ]
    assert len(seconds_rows) == 288
    assert {r.payload["service_id"] for r in seconds_rows} == {
        "payments-adapter", "payment-provider-sim"
    }
    assert {r.payload["metric_name"] for r in seconds_rows} == {"dependency_latency_ms"}

    silver_by_id = {
        str(row.values["metric_sample_id"]): row
        for row in plan.normalized_rows
        if row.table_name == "metric_sample"
    }
    for record in seconds_rows[:5]:
        silver = silver_by_id[record.source_record_id]
        assert silver.values["measurement_unit"] == "ms"
        assert silver.values["measurement_value"] == Decimal(
            str(record.payload["measurement_value"])
        ) * 1000
    silver_units = {
        row.values["measurement_unit"]
        for row in plan.normalized_rows
        if row.table_name == "metric_sample"
    }
    assert silver_units == {"ms", "ratio", "requests_per_second"}


def test_logs_exact_budgets_offsets_retry_and_tie_pair() -> None:
    dataset = _dataset()
    plan = _plan()
    logs_by_id = {r.source_record_id: r for r in _rows(dataset, "log_event")}
    assert len(logs_by_id) == 864
    silver_logs = {
        str(row.values["log_event_id"]): row.values
        for row in plan.normalized_rows
        if row.table_name == "log_event"
    }
    for index in range(24):
        incident_logs = [
            logs_by_id[fleet_log_record_id(dataset.config, index, slot)] for slot in range(36)
        ]
        assert Counter(r.payload["severity"] for r in incident_logs) == {
            "INFO": 24, "WARN": 6, "ERROR": 6,
        }
        with_trace = [r for r in incident_logs if r.payload["trace_id"] is not None]
        corr_only = [
            r for r in incident_logs
            if r.payload["trace_id"] is None and r.payload["correlation_id"] is not None
        ]
        neither = [
            r for r in incident_logs
            if r.payload["correlation_id"] is None and r.payload["trace_id"] is None
        ]
        assert (len(with_trace), len(corr_only), len(neither)) == (12, 12, 12)
        retry_base = incident_logs[12]
        for slot in FLEET_RETRY_LOG_SLOTS:
            retry = incident_logs[slot]
            assert retry.payload["correlation_id"] == retry_base.payload["correlation_id"]
            assert retry.source_record_id != retry_base.source_record_id
        assert payload_timestamp(incident_logs[0].payload, "event_time_utc") == payload_timestamp(
            incident_logs[1].payload, "event_time_utc"
        )
        for slot in range(18):
            raw = str(incident_logs[slot].payload["event_time_utc"])
            assert raw.endswith("+07:00")
            silver_time = silver_logs[incident_logs[slot].source_record_id]["event_time_utc"]
            assert silver_time == payload_timestamp(incident_logs[slot].payload, "event_time_utc")
        for slot in range(18, 36):
            raw = str(incident_logs[slot].payload["event_time_utc"])
            assert raw.endswith("Z")


def test_alerts_exact_states_and_cutoff_firing() -> None:
    dataset = _dataset()
    alerts = _rows(dataset, "alert_event")
    assert len(alerts) == 264
    assert Counter(r.payload["state"] for r in alerts) == {"FIRING": 144, "RESOLVED": 120}
    by_alert: dict[str, list] = defaultdict(list)
    for record in alerts:
        by_alert[str(record.payload["alert_id"])].append(record)
    assert len(by_alert) == 144
    paired = [rows for rows in by_alert.values() if len(rows) == 2]
    single = [rows for rows in by_alert.values() if len(rows) == 1]
    assert len(paired) == 120
    assert len(single) == 24
    for rows in paired:
        ordered = sorted(rows, key=lambda r: payload_timestamp(r.payload, "event_time_utc"))
        assert [r.payload["state"] for r in ordered] == ["FIRING", "RESOLVED"]
    for rows in single:
        assert rows[0].payload["state"] == "FIRING"
        moment = payload_timestamp(rows[0].payload, "event_time_utc")
        assert rows[0].source_available_at_utc == moment
        # The lone FIRING lands exactly on one incident's primary cutoff.
        assert any(moment == fleet_incident_timing(i).primary_cutoff_utc for i in range(24))


def test_traces_complete_partial_uncorrelated_and_orphan() -> None:
    dataset = _dataset()
    plan = _plan()
    spans = _rows(dataset, "trace_span")
    assert len(spans) == 264
    assert Counter(q.rule_code for q in plan.quarantine_rows) == {
        "MISSING_FOREIGN_REFERENCE": 24
    }
    quarantined_ids = {q.source_record_id for q in plan.quarantine_rows}
    orphans = [
        r for r in spans
        if r.payload["parent_span_id"] is not None
        and str(r.payload["parent_span_id"]) not in {str(s.payload["span_id"]) for s in spans}
    ]
    assert {r.source_record_id for r in orphans} == quarantined_ids

    by_trace: dict[str, list] = defaultdict(list)
    for record in spans:
        by_trace[str(record.payload["trace_id"])].append(record)
    assert len(by_trace) == 72
    assert Counter(len(rows) for rows in by_trace.values()) == {4: 48, 3: 24}

    edges = set(FLEET_DEPENDENCIES)
    complete_trace = synthetic_record_id(
        dataset.config, "trace", "fleet-incident-00|complete"
    )
    ordered = sorted(
        by_trace[complete_trace],
        key=lambda r: payload_timestamp(r.payload, "started_at_utc"),
    )
    services = [str(r.payload["service_id"]) for r in ordered]
    assert all(
        (services[i], services[i + 1]) in edges for i in range(len(services) - 1)
    )

    partial_trace = synthetic_record_id(
        dataset.config, "trace", "fleet-incident-00|partial"
    )
    silver_spans = [
        row.values for row in plan.normalized_rows
        if row.table_name == "trace_span" and row.values["trace_id"] == partial_trace
    ]
    assert len(silver_spans) == 4
    cutoff = fleet_incident_timing(0).primary_cutoff_utc
    at_cutoff = {
        c.span_id: c.state for c in derive_span_coverage(silver_spans, cutoff_utc=cutoff)
    }
    parent_span = next(s for s in silver_spans if s["source_available_at_utc"] > cutoff)
    child_span = next(
        s for s in silver_spans if s["parent_span_id"] == parent_span["span_id"]
    )
    assert at_cutoff[str(parent_span["span_id"])] == "NOT_VISIBLE"
    assert at_cutoff[str(child_span["span_id"])] == "PARTIAL"
    assert parent_span["source_available_at_utc"] == cutoff + timedelta(minutes=20)
    later = derive_span_coverage(
        silver_spans, cutoff_utc=cutoff + timedelta(minutes=20)
    )
    assert {c.state for c in later} == {"COMPLETE"}

    uncorrelated = [
        r for r in spans
        if r.payload["correlation_id"] is None and r.source_record_id not in quarantined_ids
    ]
    assert len(uncorrelated) == 48


def test_evidence_links_exact_basis_resolution_and_no_fabricated_missing_leg() -> None:
    dataset = _dataset()
    plan = _plan()
    links = _rows(dataset, "incident_evidence_link")
    assert len(links) == 672
    valid_refs = {
        (
            str(row.values["source_name"]),
            str(row.values["source_record_id"]),
            int(row.values["source_version"]),  # type: ignore[arg-type]
        )
        for row in plan.normalized_rows
    }
    by_incident: dict[str, list] = defaultdict(list)
    for record in links:
        by_incident[str(record.payload["incident_id"])].append(record)
        ref = (
            str(record.payload["evidence_source_name"]),
            str(record.payload["evidence_source_record_id"]),
            int(record.payload["evidence_source_version"]),  # type: ignore[arg-type]
        )
        assert ref in valid_refs
    assert len(by_incident) == 24
    for incident_links in by_incident.values():
        assert len(incident_links) == 28
        assert Counter(r.payload["link_basis"] for r in incident_links) == {
            "SOURCE_REFERENCE": 10,
            "CORRELATION_ID": 6,
            "SERVICE_WINDOW": 12,
        }

    incidents = sorted(
        _rows(dataset, "incident"),
        key=lambda r: payload_timestamp(r.payload, "opened_at_utc"),
    )

    def targets(index: int) -> set[str]:
        return {
            str(r.payload["evidence_source_record_id"])
            for r in by_incident[incidents[index].source_record_id]
        }

    # Partial-trace parent availability/visibility incidents must not link S4.
    for index in (10, 22):
        timing = fleet_incident_timing(index)
        parent = next(
            r for r in _rows(dataset, "trace_span")
            if r.source_available_at_utc == timing.primary_cutoff_utc + timedelta(minutes=20)
            and timing.window_start_utc <= payload_timestamp(r.payload, "started_at_utc") < timing.window_end_utc
        )
        assert parent.source_record_id not in targets(index)
    # The late required sample of incident 1 is not linked.
    timing1 = fleet_incident_timing(1)
    late_required = next(
        r for r in _rows(dataset, "metric_sample")
        if r.payload["service_id"] == fleet_affected_service_id(1)
        and r.payload["metric_name"] == "latency_ms"
        and payload_timestamp(r.payload, "event_time_utc") <= timing1.primary_cutoff_utc
        < r.source_available_at_utc
        and timing1.window_start_utc <= payload_timestamp(r.payload, "event_time_utc")
    )
    assert late_required.source_record_id not in targets(1)
    # Incident 19 links logs only on the unrelated service: no affected log leg.
    by_id = {r.source_record_id: r for r in dataset.records}
    linked_logs_19 = [
        by_id[target] for target in targets(19)
        if by_id[target].source_name == "log_event"
    ]
    assert linked_logs_19
    assert {str(r.payload["service_id"]) for r in linked_logs_19} == {
        fleet_unrelated_service_id(19)
    }


def test_replay_deliveries_exact_copies_and_conflict_detection() -> None:
    dataset = _dataset()
    replay = fleet_replay_deliveries(dataset)
    assert len(replay) == 348
    assert Counter(r.source_name for r in replay) == {"metric_sample": 300, "log_event": 48}
    originals = {
        (r.source_name, r.source_record_id, r.source_version): r for r in dataset.records
    }
    assert all(originals[(r.source_name, r.source_record_id, r.source_version)] == r for r in replay)

    persisted = [
        {
            "source_name": r.source_name,
            "source_record_id": r.source_record_id,
            "source_version": r.source_version,
            "payload_sha256": r.payload_sha256,
        }
        for r in replay
    ]
    validate_source_version_payloads(dataset, persisted)
    conflicted = [dict(row) for row in persisted]
    conflicted[0]["payload_sha256"] = "0" * 64
    with pytest.raises(BronzeConflictError):
        validate_source_version_payloads(dataset, conflicted)

    # Cross-batch Silver no-op on a small slice: same key/version/hash twice
    # (different batch, later ingest) still normalizes to one metric row.
    services = _rows(dataset, "service")
    metric = next(r for r in replay if r.source_name == "metric_sample")
    slice_records = services + [metric]
    rows = _bronze_rows(dataset, slice_records) + _bronze_rows(
        dataset, [metric], batch_id=f"{dataset.batch_id}-replay", ingested_at=LATER_INGESTED_AT
    )
    plan = build_silver_plan(dataset.batch_id, rows)
    metric_rows = [r for r in plan.normalized_rows if r.table_name == "metric_sample"]
    assert len(metric_rows) == 1

    mutated_payload = dict(metric.payload)
    mutated_payload.pop("source_available_at_utc", None)
    mutated_payload["measurement_value"] = float(mutated_payload["measurement_value"]) + 1.0  # type: ignore[arg-type]
    mutated = make_source_record(
        metric.source_name, metric.source_record_id,
        metric.source_available_at_utc, mutated_payload,
    )
    conflict_rows = _bronze_rows(dataset, slice_records) + _bronze_rows(
        dataset, [mutated], batch_id=f"{dataset.batch_id}-replay", ingested_at=LATER_INGESTED_AT
    )
    conflict_plan = build_silver_plan(dataset.batch_id, conflict_rows)
    assert "SOURCE_VERSION_CONFLICT" in {q.rule_code for q in conflict_plan.quarantine_rows}


def test_correction_delivery_separate_versioned_and_outside_primary_totals() -> None:
    dataset = _dataset()
    plan = _plan()
    corrections = fleet_correction_deliveries(dataset)
    assert len(corrections) == 24
    assert {r.source_version for r in corrections} == {2}
    primary_keys = {
        (r.source_name, r.source_record_id, r.source_version) for r in dataset.records
    }
    assert all(
        (r.source_name, r.source_record_id, r.source_version) not in primary_keys
        for r in corrections
    )
    originals = {r.source_record_id: r for r in _rows(dataset, "metric_sample")}
    for index, correction in enumerate(corrections):
        timing = fleet_incident_timing(index)
        assert correction.source_available_at_utc == timing.primary_cutoff_utc + timedelta(minutes=30)
        original = originals[correction.source_record_id]
        assert correction.payload["service_id"] == fleet_affected_service_id(index)
        assert correction.payload["measurement_value"] == round(
            float(original.payload["measurement_value"]) * 1.5, 6  # type: ignore[arg-type]
        )
    primary_metrics = [r for r in plan.normalized_rows if r.table_name == "metric_sample"]
    assert len(primary_metrics) == 29_592

    services = _rows(dataset, "service")
    first = corrections[0]
    original_first = originals[first.source_record_id]
    # A plan whose selected batch holds both versions keeps both rows; the
    # primary plan above proves the correction alone changes no totals.
    rows = _bronze_rows(dataset, services + [original_first, first])
    corrected_plan = build_silver_plan(dataset.batch_id, rows)
    versions = {
        row.values["source_version"]
        for row in corrected_plan.normalized_rows
        if row.table_name == "metric_sample"
    }
    assert versions == {1, 2}


def test_labels_derivation_matches_records_and_payloads_stay_clean() -> None:
    dataset = _dataset()
    labels = fleet_incident_evidence_labels(dataset)
    assert len(labels) == 24
    record_ids = {r.source_record_id for r in dataset.records}
    for index, entry in enumerate(labels):
        assert len(entry["expected_evidence_keys"]) == 28  # type: ignore[arg-type]
        assert Counter(e["link_basis"] for e in entry["expected_evidence_keys"]) == {  # type: ignore[attr-defined]
            "SOURCE_REFERENCE": 10, "CORRELATION_ID": 6, "SERVICE_WINDOW": 12,
        }
        for key in entry["required_evidence_keys"]:  # type: ignore[union-attr]
            assert key["source_record_id"] in record_ids
        for key in entry["distractor_evidence_keys"]:  # type: ignore[union-attr]
            assert key["source_record_id"] in record_ids
        # Required/distractor trace spans belong to this incident's own
        # traces, never to a neighboring incident overlapping the window.
        own_trace_ids = {
            synthetic_record_id(
                dataset.config, "trace", f"fleet-incident-{index:02d}|{kind}"
            )
            for kind in ("complete", "partial", "uncorrelated")
        }
        own_complete_trace = synthetic_record_id(
            dataset.config, "trace", f"fleet-incident-{index:02d}|complete"
        )
        by_id = {r.source_record_id: r for r in dataset.records}
        for key in entry["required_evidence_keys"]:  # type: ignore[union-attr]
            record = by_id[key["source_record_id"]]
            if record.source_name == "trace_span":
                assert record.payload["trace_id"] == own_complete_trace
        for key in entry["distractor_evidence_keys"]:  # type: ignore[union-attr]
            record = by_id[key["source_record_id"]]
            if record.source_name == "trace_span":
                assert record.payload["trace_id"] in own_trace_ids
        orphan_key = entry["trap_evidence_keys"]["orphan_span"]  # type: ignore[attr-defined]
        assert by_id[orphan_key["source_record_id"]].payload["trace_id"] in own_trace_ids
        missing = fleet_missing_condition(index)
        if missing is None:
            assert entry["gap_detail"] is None
            assert len(entry["required_evidence_keys"]) == 4  # type: ignore[arg-type]
        else:
            gap = entry["gap_detail"]
            assert gap is not None and gap["assertion"] and gap["missing_evidence"]

    forbidden = [
        "sufficient", "insufficient", "noisy_resolvable", "incident_group",
        "second_cutoff", "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF",
        "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF", "TELEMETRY_GAP",
        "TRACE_PARENT_NOT_VISIBLE", "DOCUMENT_SPAN_NOT_AVAILABLE",
        "IN_SCOPE_SERVICE_EVIDENCE_ABSENT", "SECOND_SOURCE_ABSENT",
    ]
    for record in dataset.records:
        for token in forbidden:
            # metric/log payloads legitimately never carry label vocabulary
            assert token not in record.payload_json, (record.source_name, token)

    incidents = sorted(
        _rows(dataset, "incident"),
        key=lambda r: payload_timestamp(r.payload, "opened_at_utc"),
    )
    deployment_pairs = []
    for index in range(24):
        timing = fleet_incident_timing(index)
        paired_id = next(
            str(r.payload["deployment_id"]) for r in _rows(dataset, "deployment")
            if r.payload["service_id"] == fleet_affected_service_id(index)
            and payload_timestamp(r.payload, "started_at_utc") == timing.opened_at_utc - timedelta(minutes=10)
        )
        unrelated_id = next(
            str(r.payload["deployment_id"]) for r in _rows(dataset, "deployment")
            if r.payload["service_id"] == fleet_unrelated_service_id(index)
            and payload_timestamp(r.payload, "started_at_utc") == timing.opened_at_utc - timedelta(minutes=25)
        )
        deployment_pairs.append((paired_id, unrelated_id))
    merged = fleet_private_labels(
        batch_id=dataset.batch_id,
        incident_ids=[r.source_record_id for r in incidents],
        deployment_ids=deployment_pairs,
        evidence_labels=labels,
    )
    merged_incidents = merged["incidents"]
    assert len(merged_incidents[1]["expected_evidence_keys"]) == 28
    assert merged_incidents[1]["gap"]["missing_evidence"]["basis"] == "metric_sample_availability"
    assert merged_incidents[7]["gap"]["missing_evidence"]["basis"] == "metric_sample_grid"
    assert merged_incidents[19]["required_evidence_keys"] and len(
        merged_incidents[19]["required_evidence_keys"]
    ) == 3
    assert set(FLEET_SERVICES[i][0] for i in range(8)) == {
        "edge-gateway", "checkout-api", "inventory-service", "payments-adapter",
        "payment-provider-sim", "profile-service", "search-api", "notification-worker",
    }
    assert BATCH_START == datetime(2030, 4, 15, tzinfo=UTC)
