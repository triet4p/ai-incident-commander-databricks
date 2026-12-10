"""Deterministically generate contract-shaped incident sources and documents."""

from __future__ import annotations

from datetime import datetime, timedelta
from hashlib import sha256

from .catalog import (
    BASELINE_METRICS,
    DEPENDENCIES,
    ENVIRONMENT_ID,
    METRIC_UNITS,
    SERVICE_CATALOG,
)
from .config import CONTRACT_VERSION, GENERATOR_VERSION, GeneratorConfig
from .fleet_scenario import (
    DEPLOYMENT_DURATION,
    FLEET_DEPENDENCIES,
    FLEET_INCIDENT_COUNT,
    FLEET_SERVICE_VALID_FROM_UTC,
    FLEET_SERVICES,
    INCIDENT_EVENT_OFFSETS_MINUTES,
    INCIDENT_EVENT_TYPES,
    PAIRED_ROLLOUT_START_OFFSET,
    PAIRED_ROLLBACK_START_OFFSET,
    UNRELATED_DEPLOYMENT_START_OFFSET,
    fleet_affected_service_id,
    fleet_deployment_logical_keys,
    fleet_incident_timing,
    fleet_paired_release_version,
    fleet_unrelated_release_version,
    fleet_unrelated_service_id,
    validate_fleet_topology,
)
from .models import SourceRecord, SyntheticDataset
from .scenarios import MetricMode, SCENARIO_PLANS, TracePlan
from .serialization import canonical_json, format_utc


def _synthetic_id(
    config: GeneratorConfig,
    namespace: str,
    logical_key: str,
    *,
    seed_sensitive: bool = True,
    config_sensitive: bool = True,
) -> str:
    identity: dict[str, object] = {
        "generator_version": GENERATOR_VERSION,
        "namespace": namespace,
        "logical_key": logical_key,
    }
    if seed_sensitive:
        identity["seed"] = config.seed
    if config_sensitive:
        identity["config_sha256"] = config.config_sha256
    digest = sha256(canonical_json(identity).encode("utf-8")).hexdigest()[:24]
    return f"{namespace}-{digest}"


def _add_record(
    records: list[SourceRecord],
    source_name: str,
    source_record_id: str,
    available_at: datetime,
    payload: dict[str, object],
    *,
    source_version: int = 1,
) -> SourceRecord:
    raw_payload = dict(payload)
    raw_payload["source_available_at_utc"] = format_utc(available_at)
    payload_json = canonical_json(raw_payload)
    record = SourceRecord(
        source_name=source_name,
        source_record_id=source_record_id,
        source_version=source_version,
        source_available_at_utc=available_at,
        payload_json=payload_json,
        payload_sha256=sha256(payload_json.encode("utf-8")).hexdigest(),
    )
    records.append(record)
    return record


def _noise(seed: int, scenario: str, key: str) -> float:
    digest = sha256(f"{seed}|{scenario}|{key}".encode("utf-8")).digest()
    fraction = int.from_bytes(digest[:8], "big") / (2**64 - 1)
    return (fraction * 2.0) - 1.0


def _measurement_value(
    config: GeneratorConfig,
    service_id: str,
    metric_name: str,
    mode: MetricMode,
    key: str,
) -> float:
    center = BASELINE_METRICS[service_id][metric_name]
    if mode == "checkout-elevated" and service_id == "checkout-api":
        if metric_name == "latency_ms":
            center = 325.0
        elif metric_name == "error_rate":
            center = 0.13
    elif mode == "provider-elevated" and service_id == "payment-provider-sim":
        if metric_name == "latency_ms":
            center = 690.0
        elif metric_name == "error_rate":
            center = 0.16

    if metric_name == "request_rate":
        center *= config.traffic_scale
    jitter_fraction = 0.06 if metric_name != "error_rate" else 0.08
    value = center * (1.0 + _noise(config.seed, config.scenario, key) * jitter_fraction)
    if metric_name == "error_rate":
        value = min(max(value, 0.0), 1.0)
    return round(value, 6)


def _add_metrics(
    records: list[SourceRecord],
    config: GeneratorConfig,
    service_id: str,
    offset_minutes: int,
    mode: MetricMode,
) -> None:
    event_time = config.scenario_clock_utc + timedelta(minutes=offset_minutes)
    for metric_name, unit in METRIC_UNITS.items():
        logical_key = f"{service_id}|{metric_name}|{offset_minutes}"
        metric_id = _synthetic_id(config, "metric", logical_key)
        value = _measurement_value(config, service_id, metric_name, mode, logical_key)
        payload = {
            "metric_sample_id": metric_id,
            "environment_id": ENVIRONMENT_ID,
            "service_id": service_id,
            "dependency_service_id": None,
            "metric_name": metric_name,
            "measurement_value": value,
            "measurement_unit": unit,
            "event_time_utc": format_utc(event_time),
        }
        _add_record(records, "metric_sample", metric_id, event_time, payload)


def _add_traces(
    records: list[SourceRecord],
    config: GeneratorConfig,
    traces: tuple[TracePlan, ...],
) -> tuple[dict[str, str], dict[str, str | None]]:
    trace_ids: dict[str, str] = {}
    correlation_ids: dict[str, str | None] = {}
    for trace in traces:
        trace_id = _synthetic_id(config, "trace", trace.token)
        trace_ids[trace.token] = trace_id
        correlation_ids[trace.token] = (
            _synthetic_id(config, "correlation", trace.token) if trace.correlate else None
        )

        start_time = config.scenario_clock_utc + timedelta(minutes=trace.start_offset_minutes)
        available_at = config.scenario_clock_utc + timedelta(
            minutes=trace.availability_offset_minutes
        )
        parent_span_id: str | None = None
        for index, (service_id, duration_ms) in enumerate(
            zip(trace.services, trace.durations_ms, strict=True)
        ):
            span_id = _synthetic_id(config, "span", f"{trace.token}|{index}|{service_id}")
            span_start = start_time + timedelta(milliseconds=index)
            span_end = span_start + timedelta(milliseconds=duration_ms)
            payload = {
                "trace_id": trace_id,
                "span_id": span_id,
                "environment_id": ENVIRONMENT_ID,
                "service_id": service_id,
                "started_at_utc": format_utc(span_start),
                "ended_at_utc": format_utc(span_end),
                "event_time_utc": format_utc(span_start),
                "parent_span_id": parent_span_id,
                "correlation_id": correlation_ids[trace.token],
            }
            source_record_id = _synthetic_id(
                config, "span-record", f"{trace_id}|{span_id}"
            )
            _add_record(records, "trace_span", source_record_id, available_at, payload)
            parent_span_id = span_id

    return trace_ids, correlation_ids


def _add_documents(records: list[SourceRecord], config: GeneratorConfig) -> None:
    clock = config.scenario_clock_utc
    document_specs = (
        (
            "checkout-operations",
            "RUNBOOK",
            "checkout-api",
            "checkout-availability",
            1,
            -180,
            -30,
            "Compare response-time and error samples using the same unit and interval. Preserve request identifiers when available, inspect dependency observations, and keep absent telemetry as a gap rather than substituting zero.",
        ),
        (
            "checkout-operations",
            "RUNBOOK",
            "checkout-api",
            "checkout-availability",
            2,
            -30,
            None,
            "Record the observation window and availability time separately. Compare checkout and dependency metrics, correlate request spans when possible, and verify deployment timing without treating proximity as proof. If telemetry is absent, record the gap and the next safe collection step.",
        ),
        (
            "payments-operations",
            "RUNBOOK",
            "payments-adapter",
            "dependency-health",
            1,
            -180,
            -30,
            "Compare adapter and downstream observations by request and time window. Record units, trace coverage, and missing samples before considering a traffic or retry change.",
        ),
        (
            "payments-operations",
            "RUNBOOK",
            "payments-adapter",
            "dependency-health",
            2,
            -30,
            None,
            "Check downstream response-time and error-rate samples alongside adapter spans. Retain partial traces and uncorrelated observations as such; collect additional request coverage before changing retry behavior.",
        ),
        (
            "historical-service-review",
            "POSTMORTEM",
            "checkout-api",
            "checkout-availability",
            1,
            -90,
            None,
            "A previously closed synthetic reliability review preserved alert times, request references, service-specific measurements, and follow-up telemetry checks. Its observations belong to an earlier service period and provide background rather than a record of the current investigation.",
        ),
    )

    document_ids: dict[str, str] = {}
    for slug, kind, service_id, topic, version, from_offset, to_offset, body in document_specs:
        if slug not in document_ids:
            document_ids[slug] = _synthetic_id(config, "document", slug)
        document_id = document_ids[slug]
        valid_from = clock + timedelta(days=from_offset)
        valid_to = clock + timedelta(days=to_offset) if to_offset is not None else None
        published_at = valid_from
        body_sha256 = sha256(body.encode("utf-8")).hexdigest()
        payload = {
            "document_id": document_id,
            "document_version": version,
            "document_kind": kind,
            "title": (
                "Checkout operations runbook"
                if slug == "checkout-operations"
                else "Payments operations runbook"
                if slug == "payments-operations"
                else "Historical checkout service review"
            ),
            "body_text": body,
            "body_sha256": body_sha256,
            "topic": topic,
            "published_at_utc": format_utc(published_at),
            "valid_from_utc": format_utc(valid_from),
            "valid_to_utc": format_utc(valid_to) if valid_to is not None else None,
            "service_id": service_id,
        }
        source_record_id = _synthetic_id(
            config, "document-record", f"{document_id}|{version}"
        )
        _add_record(records, "document_version", source_record_id, published_at, payload)


def _link_basis(record: SourceRecord) -> str:
    if record.source_name == "document_version":
        return "SYNTHETIC_FIXTURE"
    if record.source_name in {"incident_event", "alert_event"}:
        return "SOURCE_REFERENCE"
    payload = record.payload
    if payload.get("correlation_id") is not None:
        return "CORRELATION_ID"
    if record.source_name in {
        "service",
        "service_dependency",
        "deployment",
        "metric_sample",
        "log_event",
        "trace_span",
    }:
        return "SERVICE_WINDOW"
    return "SOURCE_REFERENCE"


def _add_evidence_links(
    records: list[SourceRecord], config: GeneratorConfig, incident_id: str
) -> None:
    evidence_records = tuple(
        record
        for record in records
        if record.source_name not in {"incident", "incident_evidence_link"}
    )
    for evidence in evidence_records:
        source_version = evidence.source_version
        logical_key = (
            f"{incident_id}|{evidence.source_name}|{evidence.source_record_id}|{source_version}"
        )
        link_id = _synthetic_id(config, "evidence-link", logical_key)
        payload = {
            "incident_id": incident_id,
            "evidence_source_name": evidence.source_name,
            "evidence_source_record_id": evidence.source_record_id,
            "evidence_source_version": source_version,
            "link_basis": _link_basis(evidence),
        }
        _add_record(
            records,
            "incident_evidence_link",
            link_id,
            evidence.source_available_at_utc,
            payload,
        )


def batch_id_for_config(config: GeneratorConfig) -> str:
    """Derive the deterministic batch ID from immutable fixture configuration."""
    identity = canonical_json(
        {
            "contract_version": CONTRACT_VERSION,
            "generator_version": GENERATOR_VERSION,
            "seed": config.seed,
            "config_sha256": config.config_sha256,
        }
    )
    return f"batch-{sha256(identity.encode('utf-8')).hexdigest()[:24]}"


def logical_sha256_for(
    config: GeneratorConfig, batch_id: str, records: tuple[SourceRecord, ...]
) -> str:
    """Hash the reproducible fixture identity, excluding execution-time metadata.

    Staged-fixture readers recompute this from the manifest and source files so
    a truncated or altered upload is rejected before it can reach Bronze.
    """
    logical_records = [
        {
            "source_name": record.source_name,
            "source_record_id": record.source_record_id,
            "source_version": record.source_version,
            "source_available_at_utc": format_utc(record.source_available_at_utc),
            "payload_sha256": record.payload_sha256,
        }
        for record in records
    ]
    logical_content = canonical_json(
        {
            "batch_id": batch_id,
            "config_sha256": config.config_sha256,
            "contract_version": CONTRACT_VERSION,
            "generator_version": GENERATOR_VERSION,
            "scenario_clock_utc": format_utc(config.scenario_clock_utc),
            "seed": config.seed,
            "records": logical_records,
        }
    )
    return sha256(logical_content.encode("utf-8")).hexdigest()


_FLEET_EVENT_SUMMARIES: dict[str, str] = {
    "DETECTED": "Synthetic fleet incident signal entered the firing state.",
    "OPENED": "A synthetic fleet incident was opened.",
    "INVESTIGATION_STARTED": "Operators began comparing service observations.",
    "NOTE": "Observations were recorded for the incident window.",
    "MITIGATION_APPLIED": "A mitigation was recorded for the affected service.",
    "RECOVERY_OBSERVED": "Service observations moved nearer to their baseline.",
}


def _build_dataset(config: GeneratorConfig, records: list[SourceRecord]) -> SyntheticDataset:
    """Order records and derive the batch identity shared by every scenario."""
    ordered_records = tuple(
        sorted(records, key=lambda row: (row.source_name, row.source_record_id, row.source_version))
    )
    batch_id = batch_id_for_config(config)
    logical_sha256 = logical_sha256_for(config, batch_id, ordered_records)
    return SyntheticDataset(
        config=config,
        batch_id=batch_id,
        records=ordered_records,
        logical_sha256=logical_sha256,
    )


def _generate_fleet_dataset(config: GeneratorConfig) -> SyntheticDataset:
    """Build the structural fleet slice: topology, incidents, events, deployments.

    No telemetry, documents, or evidence links are emitted here. Group and
    missing-condition labels stay out of payloads; the private label
    document derives them from opening order (see ``fleet_scenario``).
    """
    validate_fleet_topology()
    records: list[SourceRecord] = []

    for service_id, service_name in FLEET_SERVICES:
        source_id = _synthetic_id(config, "service-record", service_id)
        _add_record(
            records,
            "service",
            source_id,
            FLEET_SERVICE_VALID_FROM_UTC,
            {
                "environment_id": ENVIRONMENT_ID,
                "service_id": service_id,
                "service_name": service_name,
                "valid_from_utc": format_utc(FLEET_SERVICE_VALID_FROM_UTC),
                "valid_to_utc": None,
            },
        )

    for caller_service_id, dependency_service_id in FLEET_DEPENDENCIES:
        source_id = _synthetic_id(
            config, "dependency-record", f"{caller_service_id}|{dependency_service_id}"
        )
        _add_record(
            records,
            "service_dependency",
            source_id,
            FLEET_SERVICE_VALID_FROM_UTC,
            {
                "environment_id": ENVIRONMENT_ID,
                "caller_service_id": caller_service_id,
                "dependency_service_id": dependency_service_id,
                "valid_from_utc": format_utc(FLEET_SERVICE_VALID_FROM_UTC),
                "valid_to_utc": None,
            },
        )

    for index in range(FLEET_INCIDENT_COUNT):
        timing = fleet_incident_timing(index)
        affected_service_id = fleet_affected_service_id(index)
        unrelated_service_id = fleet_unrelated_service_id(index)
        incident_id = _synthetic_id(config, "incident", f"fleet-incident-{index:02d}")
        _add_record(
            records,
            "incident",
            incident_id,
            timing.opened_at_utc,
            {
                "incident_id": incident_id,
                "environment_id": ENVIRONMENT_ID,
                "affected_service_id": affected_service_id,
                "opened_at_utc": format_utc(timing.opened_at_utc),
                "window_start_utc": format_utc(timing.window_start_utc),
                "window_end_utc": format_utc(timing.window_end_utc),
                "diagnostic_cutoff_utc": format_utc(timing.primary_cutoff_utc),
                "status": "INVESTIGATING",
            },
        )

        paired_key, unrelated_key = fleet_deployment_logical_keys(index)
        paired_deployment_id = _synthetic_id(config, "deployment", paired_key)
        unrelated_deployment_id = _synthetic_id(config, "deployment", unrelated_key)
        paired_release = fleet_paired_release_version(index)

        rollout_started_at = timing.opened_at_utc + PAIRED_ROLLOUT_START_OFFSET
        _add_record(
            records,
            "deployment",
            paired_deployment_id,
            rollout_started_at,
            {
                "deployment_id": paired_deployment_id,
                "environment_id": ENVIRONMENT_ID,
                "service_id": affected_service_id,
                "release_version": paired_release,
                "state": "SUCCEEDED",
                "started_at_utc": format_utc(rollout_started_at),
                "completed_at_utc": format_utc(rollout_started_at + DEPLOYMENT_DURATION),
            },
        )

        rollback_started_at = timing.opened_at_utc + PAIRED_ROLLBACK_START_OFFSET
        _add_record(
            records,
            "deployment",
            paired_deployment_id,
            rollback_started_at,
            {
                "deployment_id": paired_deployment_id,
                "environment_id": ENVIRONMENT_ID,
                "service_id": affected_service_id,
                "release_version": paired_release,
                "state": "ROLLED_BACK",
                "started_at_utc": format_utc(rollback_started_at),
                "completed_at_utc": format_utc(rollback_started_at + DEPLOYMENT_DURATION),
            },
            source_version=2,
        )

        unrelated_started_at = timing.opened_at_utc + UNRELATED_DEPLOYMENT_START_OFFSET
        _add_record(
            records,
            "deployment",
            unrelated_deployment_id,
            unrelated_started_at,
            {
                "deployment_id": unrelated_deployment_id,
                "environment_id": ENVIRONMENT_ID,
                "service_id": unrelated_service_id,
                "release_version": fleet_unrelated_release_version(index),
                "state": "SUCCEEDED",
                "started_at_utc": format_utc(unrelated_started_at),
                "completed_at_utc": format_utc(unrelated_started_at + DEPLOYMENT_DURATION),
            },
        )

        for event_index, (event_type, offset_minutes) in enumerate(
            zip(INCIDENT_EVENT_TYPES, INCIDENT_EVENT_OFFSETS_MINUTES, strict=True)
        ):
            event_time = timing.opened_at_utc + timedelta(minutes=offset_minutes)
            event_id = _synthetic_id(
                config,
                "incident-event",
                f"{incident_id}|{event_index}|{event_type}|{offset_minutes}",
            )
            _add_record(
                records,
                "incident_event",
                event_id,
                event_time,
                {
                    "incident_event_id": event_id,
                    "incident_id": incident_id,
                    "event_type": event_type,
                    "event_time_utc": format_utc(event_time),
                    "summary": _FLEET_EVENT_SUMMARIES[event_type],
                },
            )

    return _build_dataset(config, records)


def generate_dataset(config: GeneratorConfig) -> SyntheticDataset:
    """Build the complete deterministic source set for one configured walkthrough."""
    if config.scenario == "fleet-v2":
        return _generate_fleet_dataset(config)
    records: list[SourceRecord] = []
    clock = config.scenario_clock_utc
    window_start = clock - timedelta(minutes=35)
    plan = SCENARIO_PLANS[config.scenario]
    incident_id = _synthetic_id(config, "incident", "primary-incident")

    for service_id, service_name in SERVICE_CATALOG:
        source_id = _synthetic_id(config, "service-record", service_id)
        _add_record(
            records,
            "service",
            source_id,
            window_start,
            {
                "environment_id": ENVIRONMENT_ID,
                "service_id": service_id,
                "service_name": service_name,
                "valid_from_utc": format_utc(clock - timedelta(days=365)),
                "valid_to_utc": None,
            },
        )

    for caller_service_id, dependency_service_id in DEPENDENCIES:
        source_id = _synthetic_id(
            config, "dependency-record", f"{caller_service_id}|{dependency_service_id}"
        )
        _add_record(
            records,
            "service_dependency",
            source_id,
            window_start,
            {
                "environment_id": ENVIRONMENT_ID,
                "caller_service_id": caller_service_id,
                "dependency_service_id": dependency_service_id,
                "valid_from_utc": format_utc(clock - timedelta(days=365)),
                "valid_to_utc": None,
            },
        )

    opened_at = clock - timedelta(minutes=8)
    _add_record(
        records,
        "incident",
        incident_id,
        opened_at,
        {
            "incident_id": incident_id,
            "environment_id": ENVIRONMENT_ID,
            "affected_service_id": "checkout-api",
            "opened_at_utc": format_utc(opened_at),
            "window_start_utc": format_utc(window_start),
            "window_end_utc": format_utc(clock + timedelta(minutes=10)),
            "diagnostic_cutoff_utc": format_utc(clock),
            "status": "INVESTIGATING",
        },
    )

    for deployment in plan.deployments:
        started_at = clock + timedelta(minutes=deployment.offset_minutes)
        completed_at = started_at + timedelta(minutes=2)
        deployment_id = _synthetic_id(
            config,
            "deployment",
            f"{deployment.service_id}|{deployment.offset_minutes}|{deployment.release_version}",
        )
        _add_record(
            records,
            "deployment",
            deployment_id,
            started_at,
            {
                "deployment_id": deployment_id,
                "environment_id": ENVIRONMENT_ID,
                "service_id": deployment.service_id,
                "release_version": deployment.release_version,
                "state": "SUCCEEDED",
                "started_at_utc": format_utc(started_at),
                "completed_at_utc": format_utc(completed_at),
            },
        )

    for service_id, _ in SERVICE_CATALOG:
        for offset_minutes in (-35, -30, -25, -20):
            _add_metrics(records, config, service_id, offset_minutes, "healthy")
    for moment in plan.metric_moments:
        _add_metrics(records, config, moment.service_id, moment.offset_minutes, moment.mode)

    trace_ids, correlation_ids = _add_traces(records, config, plan.traces)
    for log in plan.logs:
        event_time = clock + timedelta(minutes=log.offset_minutes)
        trace_id = trace_ids.get(log.trace_token) if log.trace_token is not None else None
        correlation_id = (
            correlation_ids.get(log.trace_token) if log.trace_token is not None else None
        )
        log_id = _synthetic_id(
            config,
            "log",
            f"{log.service_id}|{log.offset_minutes}|{log.message}|{log.trace_token}",
        )
        _add_record(
            records,
            "log_event",
            log_id,
            event_time,
            {
                "log_event_id": log_id,
                "environment_id": ENVIRONMENT_ID,
                "service_id": log.service_id,
                "severity": log.severity,
                "message": log.message,
                "event_time_utc": format_utc(event_time),
                "correlation_id": correlation_id,
                "trace_id": trace_id,
            },
        )

    alert_ids: dict[str, str] = {}
    for alert in plan.alerts:
        alert_id = alert_ids.setdefault(
            alert.token, _synthetic_id(config, "alert", alert.token)
        )
        event_time = clock + timedelta(minutes=alert.offset_minutes)
        alert_event_id = _synthetic_id(
            config,
            "alert-event",
            f"{alert.token}|{alert.state}|{alert.offset_minutes}",
        )
        _add_record(
            records,
            "alert_event",
            alert_event_id,
            event_time,
            {
                "alert_event_id": alert_event_id,
                "alert_id": alert_id,
                "environment_id": ENVIRONMENT_ID,
                "service_id": alert.service_id,
                "state": alert.state,
                "event_time_utc": format_utc(event_time),
                "metric_name": alert.metric_name,
            },
        )

    for index, event in enumerate(plan.incident_events):
        event_time = clock + timedelta(minutes=event.offset_minutes)
        event_id = _synthetic_id(
            config,
            "incident-event",
            f"{incident_id}|{index}|{event.event_type}|{event.offset_minutes}",
        )
        _add_record(
            records,
            "incident_event",
            event_id,
            event_time,
            {
                "incident_event_id": event_id,
                "incident_id": incident_id,
                "event_type": event.event_type,
                "event_time_utc": format_utc(event_time),
                "summary": event.summary,
            },
        )

    _add_documents(records, config)
    _add_evidence_links(records, config, incident_id)

    return _build_dataset(config, records)
