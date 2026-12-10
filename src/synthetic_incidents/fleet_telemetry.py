"""Fleet telemetry: metric grid, logs, alerts, traces, and evidence links.

This module extends the structural fleet batch with the telemetry slice of
the v2 ledger: a fourteen-metric grid over eight services, per-incident
logs, alerts and traces, and the twenty-eight evidence links per incident.
Replay and source-correction deliveries are exposed as separate helpers so
they never enter the primary batch totals: ``dataset.records`` stays unique
by ``(source_name, source_record_id, source_version)`` and the primary
Silver plan keeps the ledger counts.

Group labels and missing conditions are private evaluator labels. They
steer which evidence is linked (for example, an absent second source for
the designated incident) but never appear in a Bronze payload.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256

from .catalog import ENVIRONMENT_ID
from .config import GeneratorConfig
from .fleet_scenario import (
    FLEET_BATCH_START_UTC,
    FLEET_DEPENDENCIES,
    FLEET_INCIDENT_COUNT,
    FLEET_SERVICES,
    fleet_affected_service_id,
    fleet_incident_timing,
    fleet_missing_condition,
    fleet_unrelated_service_id,
)
from .fleet_sentinel import (
    SENTINEL_LOG_INCIDENT_INDEX,
    SENTINEL_LOG_SLOT,
    fleet_sentinel_sentence,
)
from .models import SourceRecord, SyntheticDataset, make_source_record, synthetic_record_id
from .serialization import format_utc

# --- Metric grid -----------------------------------------------------------

FLEET_METRIC_UNITS: dict[str, str] = {
    "latency_ms": "ms",
    "p95_latency_ms": "ms",
    "dependency_latency_ms": "ms",
    "queue_wait_ms": "ms",
    "gc_pause_ms": "ms",
    "error_rate": "ratio",
    "success_rate": "ratio",
    "saturation_ratio": "ratio",
    "retry_rate": "ratio",
    "timeout_rate": "ratio",
    "cache_hit_rate": "ratio",
    "request_rate": "requests_per_second",
    "successful_request_rate": "requests_per_second",
    "retry_request_rate": "requests_per_second",
}

FLEET_ONE_MINUTE_METRICS: frozenset[str] = frozenset(
    {"latency_ms", "error_rate", "request_rate"}
)

FLEET_GRID_HOURS = 12
FLEET_LATE_DELAY = timedelta(minutes=45)
FLEET_GAP_MINUTES = 15

# Raw-second Bronze rows: the dependency-latency series of the two payment
# services is stored in seconds and converted to canonical ms in Silver.
FLEET_SECONDS_SERVICES: frozenset[str] = frozenset(
    {"payments-adapter", "payment-provider-sim"}
)
FLEET_SECONDS_METRIC = "dependency_latency_ms"

# --- Per-incident telemetry budgets ---------------------------------------

FLEET_LOGS_PER_INCIDENT = 36
FLEET_RETRY_LOG_SLOTS: tuple[int, ...] = (13, 14, 15, 16)
FLEET_LOG_PLUS_SEVEN_SLOTS = 18  # slots [0, 18) carry a real +07:00 offset
FLEET_ALERTS_PER_INCIDENT = 6
FLEET_REPLAY_METRIC_COUNT = 300
FLEET_REPLAY_LOGS_PER_INCIDENT = 2
FLEET_CORRECTION_PER_INCIDENT = 1

_PLUS_SEVEN = timezone(timedelta(hours=7))

# Four-node dependency paths used by the complete and partial traces.
FLEET_TRACE_PATHS: tuple[tuple[str, str, str, str], ...] = (
    ("edge-gateway", "checkout-api", "inventory-service", "notification-worker"),
    ("edge-gateway", "checkout-api", "payments-adapter", "payment-provider-sim"),
    ("edge-gateway", "checkout-api", "payments-adapter", "notification-worker"),
    ("edge-gateway", "checkout-api", "profile-service", "search-api"),
    ("edge-gateway", "profile-service", "search-api", "notification-worker"),
    ("checkout-api", "profile-service", "search-api", "notification-worker"),
)


def fleet_gap_window(index: int) -> tuple[datetime, datetime]:
    """Return the half-open 15-minute ``latency_ms`` gap of one incident.

    The window sits inside the incident window, contains no late-arrival
    grid mark (minute-of-day congruent to 119 modulo 120), and for the
    telemetry-gap incident ends at or before the primary cutoff so the gap
    is observable at that cutoff.
    """
    timing = fleet_incident_timing(index)
    latest_start = timing.opened_at_utc - timedelta(minutes=10)
    if fleet_missing_condition(index) != "TELEMETRY_GAP":
        latest_start = timing.opened_at_utc + timedelta(minutes=30)
    candidate = timing.window_start_utc
    while candidate <= latest_start:
        span = {
            candidate + timedelta(minutes=offset) for offset in range(FLEET_GAP_MINUTES)
        }
        if all((moment.hour * 60 + moment.minute) % 120 != 119 for moment in span):
            return candidate, candidate + timedelta(minutes=FLEET_GAP_MINUTES)
        candidate += timedelta(minutes=1)
    raise ValueError(f"no valid gap window for fleet incident {index}")


def _gap_minutes_by_service() -> dict[str, frozenset[datetime]]:
    gaps: dict[str, set[datetime]] = defaultdict(set)
    for index in range(FLEET_INCIDENT_COUNT):
        start, end = fleet_gap_window(index)
        moment = start
        while moment < end:
            gaps[fleet_affected_service_id(index)].add(moment)
            moment += timedelta(minutes=1)
    return {service: frozenset(minutes) for service, minutes in gaps.items()}


def _noise(seed: int, scenario: str, key: str) -> float:
    digest = sha256(f"{seed}|{scenario}|{key}".encode("utf-8")).digest()
    fraction = int.from_bytes(digest[:8], "big") / (2**64 - 1)
    return (fraction * 2.0) - 1.0


def _baseline(service_index: int, metric_name: str) -> float:
    latency = 18.0 + 7.0 * service_index
    table = {
        "latency_ms": latency,
        "p95_latency_ms": latency * 1.8,
        "dependency_latency_ms": latency * 0.8,
        "queue_wait_ms": 5.0 + 2.0 * service_index,
        "gc_pause_ms": 2.0 + 0.3 * service_index,
        "error_rate": 0.004 + 0.001 * service_index,
        "success_rate": 0.95,
        "saturation_ratio": 0.30 + 0.05 * service_index,
        "retry_rate": 0.010,
        "timeout_rate": 0.002,
        "cache_hit_rate": 0.80,
        "request_rate": 120.0 - 8.0 * service_index,
        "successful_request_rate": (120.0 - 8.0 * service_index) * 0.97,
        "retry_request_rate": (120.0 - 8.0 * service_index) * 0.02,
    }
    return table[metric_name]


_ELEVATED_MULTIPLIERS: dict[str, float] = {
    "latency_ms": 3.0,
    "p95_latency_ms": 2.2,
    "error_rate": 8.0,
    "timeout_rate": 6.0,
}


def _measurement_value(
    config: GeneratorConfig,
    service_index: int,
    service_id: str,
    metric_name: str,
    event_time: datetime,
    elevation_openings: Sequence[datetime],
) -> float:
    center = _baseline(service_index, metric_name)
    if metric_name in FLEET_METRIC_UNITS and FLEET_METRIC_UNITS[metric_name] == "requests_per_second":
        center *= config.traffic_scale
    if metric_name in _ELEVATED_MULTIPLIERS and any(
        opening - timedelta(minutes=30) <= event_time < opening + timedelta(minutes=60)
        for opening in elevation_openings
    ):
        center *= _ELEVATED_MULTIPLIERS[metric_name]
    key = f"{service_id}|{metric_name}|{format_utc(event_time)}"
    jitter_fraction = 0.08 if metric_name == "error_rate" else 0.06
    value = center * (1.0 + _noise(config.seed, config.scenario, key) * jitter_fraction)
    if FLEET_METRIC_UNITS[metric_name] == "ratio":
        value = min(max(value, 0.0), 0.999999)
    return round(value, 6)


def _add(records: list[SourceRecord], record: SourceRecord) -> SourceRecord:
    records.append(record)
    return record


def _add_metrics(
    records: list[SourceRecord],
    config: GeneratorConfig,
) -> dict[tuple[str, str, datetime], SourceRecord]:
    """Emit the full 12-hour metric grid, minus each incident gap window."""
    gaps = _gap_minutes_by_service()
    openings_by_service: dict[str, list[datetime]] = defaultdict(list)
    for index in range(FLEET_INCIDENT_COUNT):
        openings_by_service[fleet_affected_service_id(index)].append(
            fleet_incident_timing(index).opened_at_utc
        )
    index: dict[tuple[str, str, datetime], SourceRecord] = {}
    for service_index, (service_id, _name) in enumerate(FLEET_SERVICES):
        for metric_name, canonical_unit in FLEET_METRIC_UNITS.items():
            cadence = timedelta(minutes=1) if metric_name in FLEET_ONE_MINUTE_METRICS else timedelta(minutes=5)
            point_count = int(timedelta(hours=FLEET_GRID_HOURS) / cadence)
            for point in range(point_count):
                event_time = FLEET_BATCH_START_UTC + point * cadence
                if metric_name == "latency_ms" and event_time in gaps.get(service_id, frozenset()):
                    continue
                if cadence == timedelta(minutes=1):
                    late = point % 120 == 119
                else:
                    late = point == 119
                available_at = event_time + FLEET_LATE_DELAY if late else event_time
                value = _measurement_value(
                    config, service_index, service_id, metric_name, event_time,
                    openings_by_service[service_id],
                )
                unit = canonical_unit
                if service_id in FLEET_SECONDS_SERVICES and metric_name == FLEET_SECONDS_METRIC:
                    unit = "s"
                    value = round(value / 1000.0, 6)
                metric_id = synthetic_record_id(
                    config, "metric", f"{service_id}|{metric_name}|{format_utc(event_time)}"
                )
                record = make_source_record(
                    "metric_sample",
                    metric_id,
                    available_at,
                    {
                        "metric_sample_id": metric_id,
                        "environment_id": ENVIRONMENT_ID,
                        "service_id": service_id,
                        "dependency_service_id": None,
                        "metric_name": metric_name,
                        "measurement_value": value,
                        "measurement_unit": unit,
                        "event_time_utc": format_utc(event_time),
                    },
                )
                records.append(record)
                index[(service_id, metric_name, event_time)] = record
    return index


def payload_timestamp(payload: dict[str, object], field: str) -> datetime:
    value = payload[field]
    assert isinstance(value, str)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def find_source_record(
    records: Sequence[SourceRecord], source_name: str, predicate: object
) -> SourceRecord:
    for record in records:
        if record.source_name != source_name:
            continue
        if predicate(record.payload):  # type: ignore[operator]
            return record
    raise LookupError(f"no {source_name} record matches the fleet predicate")


def _pick_metric(
    metric_index: dict[tuple[str, str, datetime], SourceRecord],
    service_id: str,
    metric_name: str,
    *,
    start: datetime,
    end: datetime,
    available_by: datetime,
    exclude: frozenset[str],
    after: datetime | None = None,
) -> SourceRecord:
    step = timedelta(minutes=1) if metric_name in FLEET_ONE_MINUTE_METRICS else timedelta(minutes=5)
    moment = start
    while moment < end:
        if after is None or moment >= after:
            record = metric_index.get((service_id, metric_name, moment))
            if (
                record is not None
                and record.source_available_at_utc <= available_by
                and record.source_record_id not in exclude
            ):
                return record
        moment += step
    raise LookupError(f"no {metric_name} sample for {service_id} in the incident window")


def _dependency_of(service_id: str, fallback: str) -> str:
    for caller, dependency in FLEET_DEPENDENCIES:
        if caller == service_id:
            return dependency
    return fallback


def _add_logs(
    records: list[SourceRecord],
    config: GeneratorConfig,
    *,
    index: int,
    affected_service_id: str,
    unrelated_service_id: str,
    opened_at: datetime,
    trace_id: str,
    correlation_id: str,
) -> dict[int, SourceRecord]:
    logs: dict[int, SourceRecord] = {}
    second_source_absent = (
        fleet_missing_condition(index) == "SECOND_SOURCE_ABSENT"
    )
    for slot in range(FLEET_LOGS_PER_INCIDENT):
        if slot < 24:
            severity = "INFO"
        elif slot < 30:
            severity = "WARN"
        else:
            severity = "ERROR"
        # Slots 0 and 1 share one timestamp: the equal-timestamp tie-break.
        if slot <= 1:
            event_time = opened_at - timedelta(minutes=20)
        else:
            event_time = opened_at - timedelta(minutes=20) + timedelta(minutes=slot - 1)
        if second_source_absent:
            service_id = unrelated_service_id
        elif slot < 24:
            service_id = affected_service_id
        else:
            service_id = unrelated_service_id if slot % 2 == 0 else affected_service_id
        if index == SENTINEL_LOG_INCIDENT_INDEX and slot == SENTINEL_LOG_SLOT:
            message = fleet_sentinel_sentence(config)
        elif slot in FLEET_RETRY_LOG_SLOTS:
            message = f"Synthetic fleet retry log slot {slot:02d} for an earlier correlated log."
        else:
            message = f"Synthetic fleet log slot {slot:02d} at {severity} level."
        log_id = synthetic_record_id(
            config, "log", f"fleet-incident-{index:02d}|log-{slot:02d}"
        )
        rendered = (
            event_time.astimezone(_PLUS_SEVEN).isoformat()
            if slot < FLEET_LOG_PLUS_SEVEN_SLOTS
            else format_utc(event_time)
        )
        logs[slot] = _add(
            records,
            make_source_record(
                "log_event",
                log_id,
                event_time,
                {
                    "log_event_id": log_id,
                    "environment_id": ENVIRONMENT_ID,
                    "service_id": service_id,
                    "severity": severity,
                    "message": message,
                    "event_time_utc": rendered,
                    "correlation_id": correlation_id if slot < 24 else None,
                    "trace_id": trace_id if slot < 12 else None,
                },
            ),
        )
    return logs


def _add_alerts(
    records: list[SourceRecord],
    config: GeneratorConfig,
    *,
    index: int,
    affected_service_id: str,
    unrelated_service_id: str,
    dependency_service_id: str,
    opened_at: datetime,
    primary_cutoff: datetime,
) -> tuple[SourceRecord, SourceRecord]:
    services = [
        affected_service_id, affected_service_id, dependency_service_id,
        unrelated_service_id, affected_service_id, affected_service_id,
    ]
    metrics = ["error_rate", "latency_ms", "error_rate", "latency_ms", "timeout_rate", "error_rate"]
    first_firing: SourceRecord | None = None
    cutoff_firing: SourceRecord | None = None
    for alert_slot in range(FLEET_ALERTS_PER_INCIDENT):
        alert_id = synthetic_record_id(
            config, "alert", f"fleet-incident-{index:02d}|alert-{alert_slot}"
        )
        firing_at = (
            primary_cutoff
            if alert_slot == 5
            else opened_at - timedelta(minutes=5) + timedelta(minutes=2 * alert_slot)
        )
        moments = [(firing_at, "FIRING")]
        if alert_slot < 5:
            moments.append((firing_at + timedelta(minutes=20), "RESOLVED"))
        for moment, state in moments:
            event_id = synthetic_record_id(
                config, "alert-event", f"{alert_id}|{state}"
            )
            record = _add(
                records,
                make_source_record(
                    "alert_event",
                    event_id,
                    moment,
                    {
                        "alert_event_id": event_id,
                        "alert_id": alert_id,
                        "environment_id": ENVIRONMENT_ID,
                        "service_id": services[alert_slot],
                        "state": state,
                        "event_time_utc": format_utc(moment),
                        "metric_name": metrics[alert_slot],
                    },
                ),
            )
            if alert_slot == 0 and state == "FIRING":
                first_firing = record
            if alert_slot == 5 and state == "FIRING":
                cutoff_firing = record
    assert first_firing is not None and cutoff_firing is not None
    return first_firing, cutoff_firing


def _add_span(
    records: list[SourceRecord],
    config: GeneratorConfig,
    *,
    trace_id: str,
    span_label: str,
    service_id: str,
    started_at: datetime,
    parent_span_id: str | None,
    correlation_id: str | None,
    available_at: datetime,
) -> tuple[str, SourceRecord]:
    span_id = synthetic_record_id(config, "span", f"{trace_id}|{span_label}")
    record = _add(
        records,
        make_source_record(
            "trace_span",
            synthetic_record_id(config, "span-record", f"{trace_id}|{span_id}"),
            available_at,
            {
                "trace_id": trace_id,
                "span_id": span_id,
                "environment_id": ENVIRONMENT_ID,
                "service_id": service_id,
                "started_at_utc": format_utc(started_at),
                "ended_at_utc": format_utc(started_at + timedelta(seconds=90)),
                "event_time_utc": format_utc(started_at),
                "parent_span_id": parent_span_id,
                "correlation_id": correlation_id,
            },
        ),
    )
    return span_id, record


def _add_traces(
    records: list[SourceRecord],
    config: GeneratorConfig,
    *,
    index: int,
    opened_at: datetime,
    primary_cutoff: datetime,
    correlation_id: str,
) -> tuple[dict[str, SourceRecord], dict[str, SourceRecord], SourceRecord, SourceRecord]:
    path = FLEET_TRACE_PATHS[index % len(FLEET_TRACE_PATHS)]

    complete_trace_id = synthetic_record_id(
        config, "trace", f"fleet-incident-{index:02d}|complete"
    )
    complete: dict[str, SourceRecord] = {}
    parent: str | None = None
    for position, service_id in enumerate(path):
        label = f"S{position + 1}"
        started = opened_at - timedelta(minutes=15) + timedelta(minutes=2 * position)
        parent_id, record = _add_span(
            records, config, trace_id=complete_trace_id, span_label=label,
            service_id=service_id, started_at=started, parent_span_id=parent,
            correlation_id=correlation_id, available_at=started,
        )
        complete[label] = record
        parent = parent_id

    # Partial chain S1 -> S2 -> S4 -> S3: S4 arrives at C1 + 20 minutes, so
    # S3 hangs on a not-yet-visible parent at C1 without being an orphan.
    partial_trace_id = synthetic_record_id(
        config, "trace", f"fleet-incident-{index:02d}|partial"
    )
    chain_labels = ("S1", "S2", "S4", "S3")
    partial: dict[str, SourceRecord] = {}
    span_ids: dict[str, str] = {}
    parent = None
    for position, label in enumerate(chain_labels):
        started = opened_at - timedelta(minutes=10) + timedelta(minutes=2 * position)
        available = primary_cutoff + timedelta(minutes=20) if label == "S4" else started
        parent_id, record = _add_span(
            records, config, trace_id=partial_trace_id, span_label=label,
            service_id=path[position], started_at=started, parent_span_id=parent,
            correlation_id=correlation_id, available_at=available,
        )
        partial[label] = record
        span_ids[label] = parent_id
        parent = parent_id

    uncorrelated_trace_id = synthetic_record_id(
        config, "trace", f"fleet-incident-{index:02d}|uncorrelated"
    )
    first_id, first = _add_span(
        records, config, trace_id=uncorrelated_trace_id, span_label="U1",
        service_id=path[0], started_at=opened_at - timedelta(minutes=12),
        parent_span_id=None, correlation_id=None,
        available_at=opened_at - timedelta(minutes=12),
    )
    _second_id, second = _add_span(
        records, config, trace_id=uncorrelated_trace_id, span_label="U2",
        service_id=path[1], started_at=opened_at - timedelta(minutes=10),
        parent_span_id=first_id, correlation_id=None,
        available_at=opened_at - timedelta(minutes=10),
    )
    # One true orphan per incident: its parent never exists in the batch.
    missing_parent = synthetic_record_id(
        config, "span", f"{uncorrelated_trace_id}|missing-parent"
    )
    _orphan_id, orphan = _add_span(
        records, config, trace_id=uncorrelated_trace_id, span_label="orphan",
        service_id=path[2], started_at=opened_at - timedelta(minutes=8),
        parent_span_id=missing_parent, correlation_id=None,
        available_at=opened_at - timedelta(minutes=8),
    )
    return complete, partial, first, orphan


def _link(
    records: list[SourceRecord],
    config: GeneratorConfig,
    *,
    incident_id: str,
    target: SourceRecord,
    basis: str,
) -> SourceRecord:
    logical_key = (
        f"{incident_id}|{target.source_name}|{target.source_record_id}"
        f"|{target.source_version}"
    )
    link_id = synthetic_record_id(config, "evidence-link", logical_key)
    return _add(
        records,
        make_source_record(
            "incident_evidence_link",
            link_id,
            target.source_available_at_utc,
            {
                "incident_id": incident_id,
                "evidence_source_name": target.source_name,
                "evidence_source_record_id": target.source_record_id,
                "evidence_source_version": target.source_version,
                "link_basis": basis,
            },
        ),
    )


def add_fleet_telemetry(
    records: list[SourceRecord],
    config: GeneratorConfig,
    incident_ids: Sequence[str],
) -> None:
    """Append metrics, logs, alerts, traces, and evidence links to a batch."""
    if len(incident_ids) != FLEET_INCIDENT_COUNT:
        raise ValueError(f"expected {FLEET_INCIDENT_COUNT} fleet incident IDs")
    metric_index = _add_metrics(records, config)
    for index, incident_id in enumerate(incident_ids):
        timing = fleet_incident_timing(index)
        affected = fleet_affected_service_id(index)
        unrelated = fleet_unrelated_service_id(index)
        dependency = _dependency_of(affected, unrelated)
        correlation_id = synthetic_record_id(
            config, "correlation", f"fleet-incident-{index:02d}|incident-correlation"
        )
        complete_trace_id = synthetic_record_id(
            config, "trace", f"fleet-incident-{index:02d}|complete"
        )
        logs = _add_logs(
            records, config, index=index, affected_service_id=affected,
            unrelated_service_id=unrelated, opened_at=timing.opened_at_utc,
            trace_id=complete_trace_id, correlation_id=correlation_id,
        )
        first_alert, cutoff_alert = _add_alerts(
            records, config, index=index, affected_service_id=affected,
            unrelated_service_id=unrelated, dependency_service_id=dependency,
            opened_at=timing.opened_at_utc, primary_cutoff=timing.primary_cutoff_utc,
        )
        complete, partial, _uncorrelated_first, _orphan = _add_traces(
            records, config, index=index, opened_at=timing.opened_at_utc,
            primary_cutoff=timing.primary_cutoff_utc, correlation_id=correlation_id,
        )

        detected = find_source_record(
            records, "incident_event",
            lambda p, iid=incident_id: p["incident_id"] == iid and p["event_type"] == "DETECTED",
        )
        opened_event = find_source_record(
            records, "incident_event",
            lambda p, iid=incident_id: p["incident_id"] == iid and p["event_type"] == "OPENED",
        )
        paired_v1 = find_source_record(
            records, "deployment",
            lambda p, svc=affected, at=timing.opened_at_utc - timedelta(minutes=10):
            p["service_id"] == svc and payload_timestamp(p, "started_at_utc") == at,
        )
        paired_v2 = find_source_record(
            records, "deployment",
            lambda p, svc=affected, at=timing.opened_at_utc + timedelta(minutes=10):
            p["service_id"] == svc and payload_timestamp(p, "started_at_utc") == at,
        )
        unrelated_deployment = find_source_record(
            records, "deployment",
            lambda p, svc=unrelated, at=timing.opened_at_utc - timedelta(minutes=25):
            p["service_id"] == svc and payload_timestamp(p, "started_at_utc") == at,
        )

        chosen: set[str] = set()

        def claim(record: SourceRecord) -> SourceRecord:
            chosen.add(record.source_record_id)
            return record

        window_start, cutoff = timing.window_start_utc, timing.primary_cutoff_utc
        reference_metric = claim(_pick_metric(
            metric_index, affected, "latency_ms", start=window_start,
            end=timing.window_end_utc, available_by=cutoff,
            exclude=frozenset(chosen),
        ))
        # 10 SOURCE_REFERENCE links.
        for target in (
            detected, opened_event, paired_v1, paired_v2, unrelated_deployment,
            first_alert, cutoff_alert, complete["S1"], partial["S3"], reference_metric,
        ):
            _link(records, config, incident_id=incident_id, target=claim(target), basis="SOURCE_REFERENCE")

        # 6 CORRELATION_ID links. The partial-trace parent S4 is not linked
        # for the two incidents whose single missing condition is its
        # visibility/availability, so no link fabricates that missing leg.
        missing = fleet_missing_condition(index)
        link_parent_span = not (
            missing == "TRACE_PARENT_NOT_VISIBLE"
            or (missing == "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF" and timing.secondary_cutoff_utc is None)
        )
        sixth = partial["S4"] if link_parent_span else complete["S3"]
        for target in (logs[0], logs[12], logs[13], complete["S4"], partial["S2"], sixth):
            _link(records, config, incident_id=incident_id, target=claim(target), basis="CORRELATION_ID")

        # 12 SERVICE_WINDOW links, every sample available at the primary cutoff.
        picks: list[SourceRecord] = []
        plan = (
            (affected, "latency_ms", window_start),
            (affected, "latency_ms", timing.opened_at_utc),
            (affected, "error_rate", window_start),
            (affected, "error_rate", timing.opened_at_utc),
            (affected, "request_rate", window_start),
            (affected, "request_rate", timing.opened_at_utc),
            (dependency, "latency_ms", window_start),
            (dependency, "error_rate", window_start),
            (unrelated, "latency_ms", window_start),
            (unrelated, "error_rate", window_start),
            (affected, "p95_latency_ms", window_start),
            (dependency, "request_rate", window_start),
        )
        for service_id, metric_name, start in plan:
            picks.append(_pick_metric(
                metric_index, service_id, metric_name, start=start,
                end=timing.window_end_utc, available_by=cutoff,
                exclude=frozenset(chosen),
            ))
            chosen.add(picks[-1].source_record_id)
        for target in picks:
            _link(records, config, incident_id=incident_id, target=target, basis="SERVICE_WINDOW")


# --- Replay and correction deliveries (outside the primary batch) ---------


def fleet_log_record_id(config: GeneratorConfig, index: int, slot: int) -> str:
    """Return the deterministic log ID for one fleet incident slot."""
    return synthetic_record_id(config, "log", f"fleet-incident-{index:02d}|log-{slot:02d}")


def fleet_replay_deliveries(dataset: SyntheticDataset) -> tuple[SourceRecord, ...]:
    """Return the exact replay deliveries for a second ingest attempt.

    The deliveries are the first 300 metric samples in canonical
    ``(service_id, metric_name, event_time_utc)`` order plus the first two
    logs of every incident: 348 records carrying the same source key,
    version, payload, and hash as the primary rows. They are not part of
    ``dataset.records``; a second ingest recognizes them by key/version/
    hash and must not create new Silver rows.
    """
    metrics = [r for r in dataset.records if r.source_name == "metric_sample"]
    ordered = sorted(
        metrics,
        key=lambda r: (
            str(r.payload["service_id"]),
            str(r.payload["metric_name"]),
            str(r.payload["event_time_utc"]),
        ),
    )
    by_id = {r.source_record_id: r for r in dataset.records}
    log_deliveries = tuple(
        by_id[fleet_log_record_id(dataset.config, index, slot)]
        for index in range(FLEET_INCIDENT_COUNT)
        for slot in range(FLEET_REPLAY_LOGS_PER_INCIDENT)
    )
    return tuple(ordered[:FLEET_REPLAY_METRIC_COUNT]) + log_deliveries


def fleet_correction_deliveries(dataset: SyntheticDataset) -> tuple[SourceRecord, ...]:
    """Return one source correction per incident as a separate delivery.

    Each correction reissues an existing affected-service ``latency_ms``
    sample at ``source_version`` 2 with a corrected value and a real
    ``source_available_at`` of primary cutoff + 30 minutes. Corrections are
    explicitly outside the primary batch: the primary Silver plan keeps
    the ledger totals, and a later plan that also ingests this delivery
    holds both versions (Gold then selects the highest available version).
    """
    corrections: list[SourceRecord] = []
    for index in range(FLEET_INCIDENT_COUNT):
        timing = fleet_incident_timing(index)
        affected = fleet_affected_service_id(index)
        candidates = sorted(
            (
                r for r in dataset.records
                if r.source_name == "metric_sample"
                and r.payload["service_id"] == affected
                and r.payload["metric_name"] == "latency_ms"
                and timing.window_start_utc <= payload_timestamp(r.payload, "event_time_utc") < timing.opened_at_utc
                and r.source_available_at_utc <= timing.primary_cutoff_utc
            ),
            key=lambda r: payload_timestamp(r.payload, "event_time_utc"),
        )
        if len(candidates) < 3:
            raise LookupError(f"no correction candidate for fleet incident {index}")
        original = candidates[2]
        payload = dict(original.payload)
        payload.pop("source_available_at_utc", None)
        payload["measurement_value"] = round(float(payload["measurement_value"]) * 1.5, 6)  # type: ignore[arg-type]
        corrections.append(make_source_record(
            "metric_sample",
            original.source_record_id,
            timing.primary_cutoff_utc + timedelta(minutes=30),
            payload,
            source_version=2,
        ))
    return tuple(corrections)
