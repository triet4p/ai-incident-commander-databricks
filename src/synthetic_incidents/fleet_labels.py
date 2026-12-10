"""Private fleet evidence labels derived from a generated batch.

The derivation reads only generated records plus the timing/group functions
from ``fleet_scenario``; it verifies each insufficient incident's single
missing condition against the record set and raises when the set
contradicts the assertion, so a label can never silently claim absent
evidence. Labels stay evaluator-private and never enter payloads.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta

from .fleet_corpus import (
    AVAILABLE_NOT_EFFECTIVE,
    EFFECTIVE_NOT_AVAILABLE,
    fleet_document_leg,
    fleet_document_pair,
)
from .fleet_scenario import (
    FLEET_INCIDENT_COUNT,
    fleet_affected_service_id,
    fleet_incident_group,
    fleet_incident_timing,
    fleet_missing_condition,
    fleet_unrelated_service_id,
)
from .fleet_telemetry import (
    FLEET_GAP_MINUTES,
    FLEET_RETRY_LOG_SLOTS,
    find_source_record,
    fleet_gap_window,
    fleet_log_record_id,
    payload_timestamp,
)
from .models import SourceRecord, SyntheticDataset, synthetic_record_id
from .serialization import format_utc


def _key(record: SourceRecord, basis: str | None = None) -> dict[str, object]:
    entry: dict[str, object] = {
        "source_name": record.source_name,
        "source_record_id": record.source_record_id,
        "source_version": record.source_version,
    }
    if basis is not None:
        entry["link_basis"] = basis
    return entry


def _document_key(record: SourceRecord) -> dict[str, object]:
    """Return the exact revision key of one document record for private labels."""
    payload = record.payload
    return {
        **_key(record),
        "document_id": payload["document_id"],
        "document_version": payload["document_version"],
        "document_kind": payload["document_kind"],
        "service_id": payload["service_id"],
        "topic": payload["topic"],
        "valid_from_utc": payload["valid_from_utc"],
        "valid_to_utc": payload["valid_to_utc"],
        "published_at_utc": payload["published_at_utc"],
        "source_available_at_utc": format_utc(record.source_available_at_utc),
    }

def fleet_incident_evidence_labels(dataset: SyntheticDataset) -> list[dict[str, object]]:
    """Derive per-incident expected/distractor evidence and gap assertions.

    Payloads are decoded once and grouped by source, so the per-incident
    window scans stay cheap even on the full metric grid.
    """
    parsed_by_source: dict[str, list[tuple[SourceRecord, dict[str, object]]]] = defaultdict(list)
    for record in dataset.records:
        parsed_by_source[record.source_name].append((record, record.payload))
    by_id = {record.source_record_id: record for record in dataset.records}

    def in_window(
        source_name: str, start: datetime, end: datetime, field: str = "event_time_utc"
    ) -> list[tuple[SourceRecord, dict[str, object]]]:
        return [
            (record, payload)
            for record, payload in parsed_by_source[source_name]
            if start <= payload_timestamp(payload, field) < end
        ]

    incidents = sorted(
        parsed_by_source["incident"],
        key=lambda pair: payload_timestamp(pair[1], "opened_at_utc"),
    )
    if len(incidents) != FLEET_INCIDENT_COUNT:
        raise ValueError(f"expected {FLEET_INCIDENT_COUNT} fleet incidents")
    first_sufficient_indices = [
        index
        for index in range(FLEET_INCIDENT_COUNT)
        if fleet_incident_group(index) == "sufficient"
    ][:2]
    labels: list[dict[str, object]] = []
    for index, (incident, _incident_payload) in enumerate(incidents):
        timing = fleet_incident_timing(index)
        affected = fleet_affected_service_id(index)
        unrelated = fleet_unrelated_service_id(index)
        cutoff = timing.primary_cutoff_utc
        start, end = timing.window_start_utc, timing.window_end_utc

        links = [
            (record, payload)
            for record, payload in parsed_by_source["incident_evidence_link"]
            if payload["incident_id"] == incident.source_record_id
        ]
        expected = [
            {
                "source_name": str(payload["evidence_source_name"]),
                "source_record_id": str(payload["evidence_source_record_id"]),
                "source_version": int(payload["evidence_source_version"]),  # type: ignore[arg-type]
                "link_basis": str(payload["link_basis"]),
            }
            for _record, payload in sorted(links, key=lambda pair: pair[0].source_record_id)
        ]

        latency_in_window = sorted(
            (
                record
                for record, payload in in_window("metric_sample", start, cutoff)
                if payload["service_id"] == affected
                and payload["metric_name"] == "latency_ms"
                and record.source_available_at_utc <= cutoff
            ),
            key=lambda r: payload_timestamp(r.payload, "event_time_utc"),
        )
        required: list[dict[str, object]] = [_key(latency_in_window[0])]

        affected_logs = sorted(
            (
                record
                for record, payload in in_window("log_event", start, cutoff)
                if payload["service_id"] == affected
                and payload["trace_id"] is not None
                and record.source_available_at_utc <= cutoff
            ),
            key=lambda r: payload_timestamp(r.payload, "event_time_utc"),
        )
        if affected_logs:
            required.append(_key(affected_logs[0]))

        # Incident windows overlap, so neighboring incidents' spans fall in
        # this window too. Restrict every trace derivation to this
        # incident's own three traces, recomputed from the config.
        own_trace_ids = {
            synthetic_record_id(
                dataset.config, "trace", f"fleet-incident-{index:02d}|{kind}"
            )
            for kind in ("complete", "partial", "uncorrelated")
        }
        spans = [
            (span, payload)
            for span, payload in in_window("trace_span", start, end, field="started_at_utc")
            if str(payload["trace_id"]) in own_trace_ids
        ]
        by_trace: dict[str, list[SourceRecord]] = defaultdict(list)
        for span, payload in spans:
            by_trace[str(payload["trace_id"])].append(span)
        complete_trace_id = synthetic_record_id(
            dataset.config, "trace", f"fleet-incident-{index:02d}|complete"
        )
        complete_root = next(
            s for s in by_trace[complete_trace_id] if s.payload["parent_span_id"] is None
        )
        orphan_span: SourceRecord | None = None
        for trace_spans in by_trace.values():
            trace_span_ids = {str(s.payload["span_id"]) for s in trace_spans}
            for span in trace_spans:
                parent = span.payload["parent_span_id"]
                if parent is not None and str(parent) not in trace_span_ids:
                    orphan_span = span
        partial_s4 = next(
            span
            for span, _payload in spans
            if span.source_available_at_utc == cutoff + timedelta(minutes=20)
        )
        partial_s3 = next(
            span
            for span, payload in spans
            if payload["parent_span_id"] == partial_s4.payload["span_id"]
        )
        uncorrelated_first = next(
            (
                span
                for span, payload in spans
                if payload["parent_span_id"] is None and payload["correlation_id"] is None
            ),
            None,
        )
        required.append(_key(complete_root))

        paired_v1 = find_source_record(
            dataset.records, "deployment",
            lambda p, svc=affected, at=timing.opened_at_utc - timedelta(minutes=10):
            p["service_id"] == svc and payload_timestamp(p, "started_at_utc") == at,
        )
        paired_v2 = find_source_record(
            dataset.records, "deployment",
            lambda p, svc=affected, at=timing.opened_at_utc + timedelta(minutes=10):
            p["service_id"] == svc and payload_timestamp(p, "started_at_utc") == at,
        )
        unrelated_deployment = find_source_record(
            dataset.records, "deployment",
            lambda p, svc=unrelated, at=timing.opened_at_utc - timedelta(minutes=25):
            p["service_id"] == svc and payload_timestamp(p, "started_at_utc") == at,
        )
        required.append(_key(paired_v1))

        late_sample = next(
            (
                record
                for record, payload in in_window("metric_sample", start, end)
                if payload["service_id"] == affected
                and payload["metric_name"] == "latency_ms"
                and payload_timestamp(payload, "event_time_utc") <= cutoff
                < record.source_available_at_utc
            ),
            None,
        )
        distractors: list[dict[str, object]] = []
        for record, reason in (
            (unrelated_deployment, "UNRELATED_DEPLOYMENT"),
            (orphan_span, "MISSING_FOREIGN_REFERENCE"),
            (uncorrelated_first, "NO_CORRELATION_ID"),
            (paired_v2, "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"),
            (partial_s4, "TRACE_PARENT_NOT_VISIBLE"),
            (late_sample, "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"),
        ):
            if record is not None:
                entry = _key(record)
                entry["reason"] = reason
                distractors.append(entry)

        trap_keys: dict[str, object] = {
            "retry_logs": [
                _key(by_id[fleet_log_record_id(dataset.config, index, slot)])
                for slot in FLEET_RETRY_LOG_SLOTS
            ],
            "tie_pair_logs": [
                _key(by_id[fleet_log_record_id(dataset.config, index, slot)])
                for slot in (0, 1)
            ],
            "orphan_span": _key(orphan_span) if orphan_span is not None else None,
            "late_latency_sample": _key(late_sample) if late_sample is not None else None,
        }
        if index in first_sufficient_indices:
            assert timing.secondary_cutoff_utc is not None
            effective_first, available_first = fleet_document_pair(
                dataset.records,
                service_id=affected,
                primary_cutoff_utc=cutoff,
                secondary_cutoff_utc=timing.secondary_cutoff_utc,
            )
            trap_keys["availability_validity_pair"] = {
                "effective_not_available": _document_key(effective_first),
                "available_not_effective": _document_key(available_first),
                "primary_cutoff_utc": format_utc(cutoff),
                "secondary_cutoff_utc": format_utc(timing.secondary_cutoff_utc),
            }

        gap_detail: dict[str, object] | None = None
        missing = fleet_missing_condition(index)
        if missing is not None:
            gap_start, gap_end = fleet_gap_window(index)
            if missing == "TELEMETRY_GAP":
                present = {
                    payload_timestamp(payload, "event_time_utc")
                    for _record, payload in in_window("metric_sample", gap_start, gap_end)
                    if payload["service_id"] == affected
                    and payload["metric_name"] == "latency_ms"
                }
                if present:
                    raise ValueError(f"fleet incident {index} telemetry gap is not absent")
                gap_detail = {
                    "assertion": (
                        f"No latency_ms sample for {affected} exists in "
                        f"[{format_utc(gap_start)}, {format_utc(gap_end)}); the 15 expected "
                        "1-minute grid points are absent telemetry, never zero."
                    ),
                    "missing_evidence": {
                        "basis": "metric_sample_grid",
                        "service_id": affected,
                        "metric_name": "latency_ms",
                        "cadence_minutes": 1,
                        "missing_window_utc": [format_utc(gap_start), format_utc(gap_end)],
                        "expected_point_count": FLEET_GAP_MINUTES,
                    },
                }
            elif missing == "TRACE_PARENT_NOT_VISIBLE":
                gap_detail = {
                    "assertion": (
                        f"Span S3 {_key(partial_s3)} is visible at C1 {format_utc(cutoff)} while its "
                        f"parent S4 {_key(partial_s4)} is available only at "
                        f"{format_utc(cutoff + timedelta(minutes=20))}; coverage at C1 is PARTIAL "
                        "and COMPLETE once the parent is visible. S4 is not evidence-linked."
                    ),
                    "missing_evidence": {
                        "basis": "trace_span_parent_visibility",
                        "child_span": _key(partial_s3),
                        "parent_span": _key(partial_s4),
                        "parent_source_available_at_utc": format_utc(
                            cutoff + timedelta(minutes=20)
                        ),
                    },
                }
            elif missing == "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF" and timing.secondary_cutoff_utc is not None:
                assert late_sample is not None
                gap_detail = {
                    "assertion": (
                        f"Required sample {_key(late_sample)} has event_time <= C1 "
                        f"{format_utc(cutoff)} < source_available_at "
                        f"{format_utc(late_sample.source_available_at_utc)} <= C2 "
                        f"{format_utc(timing.secondary_cutoff_utc)}; excluded at C1, "
                        "included at C2. It is not evidence-linked."
                    ),
                    "missing_evidence": {
                        "basis": "metric_sample_availability",
                        "required_key": _key(late_sample),
                    },
                }
            elif missing == "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF":
                gap_detail = {
                    "assertion": (
                        f"Required parent span S4 {_key(partial_s4)} exists in Silver with "
                        f"source_available_at {format_utc(cutoff + timedelta(minutes=20))} > C1 "
                        f"{format_utc(cutoff)}; excluded at C1 (no second cutoff is published). "
                        "It is not evidence-linked."
                    ),
                    "missing_evidence": {
                        "basis": "trace_span_availability",
                        "required_key": _key(partial_s4),
                        "child_span": _key(partial_s3),
                    },
                }
            elif missing == "IN_SCOPE_SERVICE_EVIDENCE_ABSENT":
                matching = [
                    record
                    for record, payload in parsed_by_source["metric_sample"]
                    if payload["service_id"] == affected
                    and payload["metric_name"] == "dependency_latency_ms"
                    and payload["dependency_service_id"] == unrelated
                ]
                if matching:
                    raise ValueError(f"fleet incident {index} in-scope evidence is not absent")
                gap_detail = {
                    "assertion": (
                        f"No dependency_latency_ms sample with service_id={affected} and "
                        f"dependency_service_id={unrelated} exists in the batch; linked "
                        "affected-service samples stay outside the dependency-pair scope."
                    ),
                    "missing_evidence": {
                        "basis": "metric_sample_scope",
                        "service_id": affected,
                        "dependency_service_id": unrelated,
                        "metric_name": "dependency_latency_ms",
                    },
                }
            elif missing == "SECOND_SOURCE_ABSENT":
                own_logs = [
                    by_id[fleet_log_record_id(dataset.config, index, slot)]
                    for slot in range(36)
                ]
                if any(r.payload["service_id"] == affected for r in own_logs):
                    raise ValueError(f"fleet incident {index} second source is not absent")
                window_logs = [
                    record
                    for record, payload in in_window(
                        "log_event", timing.opened_at_utc, cutoff
                    )
                    if payload["service_id"] == affected
                ]
                if window_logs:
                    raise ValueError(f"fleet incident {index} second source is not absent")
                gap_detail = {
                    "assertion": (
                        f"Only metric/trace sources corroborate {affected} at C1 "
                        f"{format_utc(cutoff)}; none of this incident's 36 logs is on "
                        f"{affected} and no log on {affected} exists in "
                        f"[{format_utc(timing.opened_at_utc)}, {format_utc(cutoff)}), so "
                        "the second-source condition stays unsatisfied."
                    ),
                    "missing_evidence": {
                        "basis": "log_event_scope",
                        "service_id": affected,
                        "window_utc": [
                            format_utc(timing.opened_at_utc),
                            format_utc(cutoff),
                        ],
                        "own_log_count": 36,
                    },
                }
            elif missing == "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF":
                document_record = fleet_document_leg(
                    dataset.records,
                    service_id=affected,
                    cutoff_utc=cutoff,
                    direction=AVAILABLE_NOT_EFFECTIVE,
                )
                document_key = _document_key(document_record)
                gap_detail = {
                    "assertion": (
                        f"Required document revision {document_key} is available at "
                        f"{format_utc(document_record.source_available_at_utc)} <= C1 "
                        f"{format_utc(cutoff)} but not yet effective (valid_from "
                        f"{document_record.payload['valid_from_utc']} > C1); excluded at "
                        "C1 for the effectiveness reason"
                        + (
                            f" and included at C2 {format_utc(timing.secondary_cutoff_utc)}."
                            if timing.secondary_cutoff_utc is not None
                            else "."
                        )
                    ),
                    "missing_evidence": {
                        "basis": "document_version_validity",
                        "required_key": document_key,
                        "service_id": affected,
                        "cutoff_utc": format_utc(cutoff),
                        "secondary_cutoff_utc": (
                            format_utc(timing.secondary_cutoff_utc)
                            if timing.secondary_cutoff_utc is not None
                            else None
                        ),
                    },
                }
            elif missing == "DOCUMENT_SPAN_NOT_AVAILABLE":
                document_record = fleet_document_leg(
                    dataset.records,
                    service_id=affected,
                    cutoff_utc=cutoff,
                    direction=EFFECTIVE_NOT_AVAILABLE,
                )
                document_key = _document_key(document_record)
                gap_detail = {
                    "assertion": (
                        f"Cross-referenced document revision {document_key} is effective "
                        f"at C1 {format_utc(cutoff)} (valid_from "
                        f"{document_record.payload['valid_from_utc']} <= C1) but not yet "
                        f"available (source_available_at "
                        f"{format_utc(document_record.source_available_at_utc)} > C1); "
                        "its span must not be returned as evidence at C1."
                    ),
                    "missing_evidence": {
                        "basis": "document_version_availability",
                        "required_key": document_key,
                        "service_id": affected,
                        "cutoff_utc": format_utc(cutoff),
                    },
                }
            else:  # pragma: no cover - missing-condition vocabulary is closed
                raise ValueError(f"unhandled missing condition {missing}")

        labels.append(
            {
                "incident_index": index,
                "group": fleet_incident_group(index),
                "expected_evidence_keys": expected,
                "required_evidence_keys": required,
                "distractor_evidence_keys": distractors,
                "trap_evidence_keys": trap_keys,
                "gap_detail": gap_detail,
            }
        )
    return labels
