"""Structural fleet checks: identity, grain, references, intervals, coverage.

Each check is a pure function over the generated records and the locally
built Silver plan; a check returns identifiers and counts only, never body
text. The gate as a whole lives in ``fleet_content_checks`` orchestration
and the public facade ``fixture_validation``.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from .bronze import (
    BRONZE_TABLE_SPECS,
    BronzeInspection,
    ColumnMetadata,
    TableMetadata,
)
from .catalog import ENVIRONMENT_ID
from .config import GeneratorConfig
from .fleet_corpus import fleet_document_leg, fleet_document_pair
from .fleet_pipeline import (
    EXPECTED_GOLD_PAIR_COUNT,
    EXPECTED_PRIMARY_RECORD_COUNT,
    EXPECTED_QUARANTINED_COUNT,
    EXPECTED_RECEIVED_BY_SOURCE,
    fleet_cutoff_plan,
)
from .fleet_scenario import (
    FLEET_INCIDENT_COUNT,
    FLEET_SECOND_CUTOFF_INDICES,
    fleet_affected_service_id,
    fleet_incident_timing,
)
from .fleet_telemetry import fleet_gap_window
from .generator import batch_id_for_config, generate_dataset, logical_sha256_for
from .models import SourceRecord, SyntheticDataset, synthetic_record_id
from .service_alias import (
    ServiceAliasInterval,
    resolve_service_alias,
    validate_service_alias_intervals,
)
from .silver_contracts import SilverPlan
from .trace_coverage import derive_span_coverage, derive_trace_coverage
from .validation_report import (
    EXPECTED_DISTINCT_RAW_COUNT,
    EXPECTED_FILE_COUNT,
    EXPECTED_VALID_BY_TABLE,
    EXPECTED_VALID_COUNT,
    CheckResult,
    _by_source,
    _check,
    _key,
    _silver_or_error,
    _silver_rows,
    _ts,
    dataset_bytes_sha256,
)

@dataclass(frozen=True)
class _FleetContext:
    dataset: SyntheticDataset
    plan: SilverPlan | None
    silver_error: str | None
    alias_intervals: tuple[ServiceAliasInterval, ...]
    by_source: Mapping[str, list[SourceRecord]]
    derived: dict[str, object] = field(default_factory=dict)


def _fleet_context(
    dataset: SyntheticDataset,
    plan: SilverPlan | None,
    alias_intervals: Sequence[ServiceAliasInterval],
) -> _FleetContext:
    if plan is None:
        plan, error = _silver_or_error(dataset)
    else:
        error = None
    return _FleetContext(
        dataset=dataset,
        plan=plan,
        silver_error=error,
        alias_intervals=tuple(alias_intervals),
        by_source=_by_source(dataset),
    )



def _check_determinism(dataset: SyntheticDataset) -> CheckResult:
    failures: list[str] = []
    first = generate_dataset(dataset.config)
    second = generate_dataset(dataset.config)
    if (
        first.batch_id != second.batch_id
        or first.logical_sha256 != second.logical_sha256
        or dataset_bytes_sha256(first) != dataset_bytes_sha256(second)
    ):
        failures.append("regeneration_mismatch")
    alt_seed = GeneratorConfig(
        scenario=dataset.config.scenario,
        seed=dataset.config.seed + 1,
        scenario_clock_utc=dataset.config.scenario_clock_utc,
        traffic_scale=dataset.config.traffic_scale,
    )
    alt_config = GeneratorConfig(
        scenario=dataset.config.scenario,
        seed=dataset.config.seed,
        scenario_clock_utc=dataset.config.scenario_clock_utc + timedelta(days=1),
        traffic_scale=dataset.config.traffic_scale,
    )
    for label, alternate in (("alt_seed", alt_seed), ("alt_config", alt_config)):
        generated = generate_dataset(alternate)
        if generated.batch_id == first.batch_id or generated.logical_sha256 == first.logical_sha256:
            failures.append(f"{label}_identity_unchanged")
    if dataset.batch_id != batch_id_for_config(dataset.config):
        failures.append("batch_id_not_derived_from_config")
    if dataset.logical_sha256 != logical_sha256_for(
        dataset.config, dataset.batch_id, dataset.records
    ):
        failures.append("logical_sha256_not_recomputed_from_records")
    return _check(
        "determinism_identity",
        failures,
        "same seed+config reproduces batch/logical/bytes; different seed/config changes identity",
        f"regen_equal={not failures} records={len(dataset.records)}",
        len(dataset.records),
    )


def _check_grain_counts(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    received = Counter(record.source_name for record in ctx.dataset.records)
    distinct_keys = {_key(record) for record in ctx.dataset.records}
    if len(distinct_keys) != EXPECTED_DISTINCT_RAW_COUNT:
        failures.append(f"distinct_raw={len(distinct_keys)} expected={EXPECTED_DISTINCT_RAW_COUNT}")
    if len(ctx.dataset.records) != EXPECTED_PRIMARY_RECORD_COUNT:
        failures.append(
            f"raw_records={len(ctx.dataset.records)} expected={EXPECTED_PRIMARY_RECORD_COUNT}"
        )
    for name, expected in sorted(EXPECTED_RECEIVED_BY_SOURCE.items()):
        if received.get(name, 0) != expected:
            failures.append(f"{name}_received={received.get(name, 0)} expected={expected}")
    if ctx.plan is None:
        failures.append(f"silver_plan_unavailable:{ctx.silver_error}")
        return _check(
            "grain_counts", failures, "32000 valid + 24 trace_span/MISSING_FOREIGN_REFERENCE",
            "silver plan unavailable", EXPECTED_DISTINCT_RAW_COUNT,
        )
    valid_by_table = Counter(row.table_name for row in ctx.plan.normalized_rows)
    if len(ctx.plan.normalized_rows) != EXPECTED_VALID_COUNT:
        failures.append(f"valid={len(ctx.plan.normalized_rows)} expected={EXPECTED_VALID_COUNT}")
    for name, expected in sorted(EXPECTED_VALID_BY_TABLE.items()):
        if valid_by_table.get(name, 0) != expected:
            failures.append(f"{name}_valid={valid_by_table.get(name, 0)} expected={expected}")
    quarantine = [(row.source_name, row.rule_code) for row in ctx.plan.quarantine_rows]
    if len(quarantine) != EXPECTED_QUARANTINED_COUNT or any(
        item != ("trace_span", "MISSING_FOREIGN_REFERENCE") for item in quarantine
    ):
        failures.append(
            f"quarantine={Counter(quarantine)} expected trace_span/MISSING_FOREIGN_REFERENCE x{EXPECTED_QUARANTINED_COUNT}"
        )
    return _check(
        "grain_counts",
        failures,
        "32024 distinct raw; 32000 valid; 24 trace_span/MISSING_FOREIGN_REFERENCE; per-table ledger",
        f"distinct={len(distinct_keys)} valid={len(ctx.plan.normalized_rows)} quarantined={len(quarantine)}",
        EXPECTED_DISTINCT_RAW_COUNT,
    )


def _check_gold_cutoffs(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    try:
        pairs = fleet_cutoff_plan(ctx.dataset)
    except Exception as error:
        return _check(
            "gold_cutoffs", [type(error).__name__], "36 published (incident, cutoff) pairs",
            "cutoff plan rejected", EXPECTED_GOLD_PAIR_COUNT,
        )
    primary = [pair for pair in pairs if pair.kind == "PRIMARY"]
    secondary = [pair for pair in pairs if pair.kind == "SECONDARY"]
    if len(pairs) != EXPECTED_GOLD_PAIR_COUNT:
        failures.append(f"pairs={len(pairs)}")
    if len(primary) != FLEET_INCIDENT_COUNT:
        failures.append(f"primary={len(primary)}")
    if len(secondary) != len(FLEET_SECOND_CUTOFF_INDICES):
        failures.append(f"secondary={len(secondary)}")
    if len({(pair.incident_id, pair.cutoff_utc) for pair in pairs}) != len(pairs):
        failures.append("duplicate_cutoff_pair")
    if {pair.index for pair in secondary} != set(FLEET_SECOND_CUTOFF_INDICES):
        failures.append("secondary_indices_mismatch")
    return _check(
        "gold_cutoffs", failures, "36 cutoffs: 24 primary + 12 secondary",
        f"pairs={len(pairs)} primary={len(primary)} secondary={len(secondary)}",
        EXPECTED_GOLD_PAIR_COUNT,
    )


def _effective_services(ctx: _FleetContext) -> dict[str, tuple[datetime, datetime | None]]:
    services: dict[str, tuple[datetime, datetime | None]] = {}
    for record in ctx.by_source.get("service", []):
        payload = record.payload
        services[str(payload["service_id"])] = (
            _ts(payload, "valid_from_utc"),
            _ts(payload, "valid_to_utc") if payload.get("valid_to_utc") else None,
        )
    return services


def _check_referential_integrity(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    services = _effective_services(ctx)
    valid_keys: set[tuple[str, str, int]] = set()
    if ctx.plan is not None:
        for row in ctx.plan.normalized_rows:
            values = row.values
            valid_keys.add(
                (
                    str(values["source_name"]),
                    str(values["source_record_id"]),
                    int(str(values["source_version"])),
                )
            )
    else:
        failures.append(f"silver_plan_unavailable:{ctx.silver_error}")

    def service_effective(service_id: object, moment: datetime) -> bool:
        interval = services.get(str(service_id))
        if interval is None:
            return False
        start, end = interval
        return start <= moment and (end is None or moment < end)

    event_field = {
        "metric_sample": "event_time_utc",
        "log_event": "event_time_utc",
        "alert_event": "event_time_utc",
        "deployment": "started_at_utc",
        "trace_span": "started_at_utc",
        "document_version": "published_at_utc",
    }
    for source_name, field_name in event_field.items():
        for record in ctx.by_source.get(source_name, []):
            payload = record.payload
            if not service_effective(payload.get("service_id"), _ts(payload, field_name)):
                failures.append(f"{source_name}:service_not_effective:{record.source_record_id}")
    for record in ctx.by_source.get("incident", []):
        payload = record.payload
        if not service_effective(
            payload.get("affected_service_id"), _ts(payload, "opened_at_utc")
        ):
            failures.append(f"incident:affected_service_not_effective:{record.source_record_id}")
    for record in ctx.by_source.get("service_dependency", []):
        payload = record.payload
        moment = _ts(payload, "valid_from_utc")
        for endpoint in ("caller_service_id", "dependency_service_id"):
            if not service_effective(payload.get(endpoint), moment):
                failures.append(f"service_dependency:{endpoint}:{record.source_record_id}")
    known_incidents = {
        str(record.payload["incident_id"]) for record in ctx.by_source.get("incident", [])
    }
    for record in ctx.by_source.get("incident_event", []):
        if str(record.payload.get("incident_id")) not in known_incidents:
            failures.append(f"incident_event:unknown_incident:{record.source_record_id}")
    for record in ctx.by_source.get("incident_evidence_link", []):
        payload = record.payload
        if str(payload.get("incident_id")) not in known_incidents:
            failures.append(f"incident_evidence_link:unknown_incident:{record.source_record_id}")
        evidence_key = (
            str(payload.get("evidence_source_name")),
            str(payload.get("evidence_source_record_id")),
            int(str(payload.get("evidence_source_version"))),
        )
        if ctx.plan is not None and evidence_key not in valid_keys:
            failures.append(f"evidence_link_unresolved:{record.source_record_id}->{evidence_key[1]}")
    raw_span_ids = {
        str(record.payload["span_id"]) for record in ctx.by_source.get("trace_span", [])
    }
    quarantined_ids = (
        {row.source_record_id for row in ctx.plan.quarantine_rows} if ctx.plan else set()
    )
    orphan_ids = {
        record.source_record_id
        for record in ctx.by_source.get("trace_span", [])
        if record.payload.get("parent_span_id") is not None
        and str(record.payload["parent_span_id"]) not in raw_span_ids
    }
    if orphan_ids != quarantined_ids:
        failures.append(
            f"orphan_quarantine_mismatch:orphans={len(orphan_ids)} quarantined={len(quarantined_ids)}"
        )
    valid_span_ids = {
        str(row["span_id"]) for row in _silver_rows(ctx.plan, "trace_span")
    }
    for row in _silver_rows(ctx.plan, "trace_span"):
        parent = row.get("parent_span_id")
        if parent is not None and str(parent) not in valid_span_ids:
            failures.append(f"valid_span_parent_unresolved:{row['span_id']}")
    raw_trace_ids = {
        str(record.payload["trace_id"]) for record in ctx.by_source.get("trace_span", [])
    }
    for record in ctx.by_source.get("log_event", []):
        trace_id = record.payload.get("trace_id")
        if trace_id is not None and str(trace_id) not in raw_trace_ids:
            failures.append(f"log_event:unknown_trace:{record.source_record_id}")
    return _check(
        "referential_integrity",
        failures,
        "every evidence/service/dependency/document/deployment/parent reference resolves; orphans are exactly the quarantined spans",
        f"services={len(services)} links={len(ctx.by_source.get('incident_evidence_link', []))} orphans={len(orphan_ids)}",
        len(ctx.dataset.records),
    )


def _check_revision_intervals(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []

    def overlaps(grouped: Mapping[object, list[tuple[datetime, datetime | None, str]]]) -> None:
        for group, intervals in grouped.items():
            ordered = sorted(intervals, key=lambda item: item[0])
            for previous, current in zip(ordered, ordered[1:], strict=False):
                if previous[1] is None or current[0] < previous[1]:
                    failures.append(f"overlap:{group}:{previous[2]}|{current[2]}")

    documents: dict[str, list[tuple[datetime, datetime | None, str]]] = defaultdict(list)
    for record in ctx.by_source.get("document_version", []):
        payload = record.payload
        start = _ts(payload, "valid_from_utc")
        end = _ts(payload, "valid_to_utc") if payload.get("valid_to_utc") else None
        if end is not None and end <= start:
            failures.append(f"document_invalid_interval:{record.source_record_id}")
        documents[str(payload["document_id"])].append((start, end, record.source_record_id))
    overlaps(documents)

    services_grouped: dict[str, list[tuple[datetime, datetime | None, str]]] = defaultdict(list)
    for record in ctx.by_source.get("service", []):
        payload = record.payload
        services_grouped[(str(payload["environment_id"]), str(payload["service_id"]))].append(  # type: ignore[arg-type]
            (
                _ts(payload, "valid_from_utc"),
                _ts(payload, "valid_to_utc") if payload.get("valid_to_utc") else None,
                record.source_record_id,
            )
        )
    overlaps(services_grouped)  # type: ignore[arg-type]

    dependencies: dict[tuple[str, str, str], list[tuple[datetime, datetime | None, str]]] = defaultdict(list)
    for record in ctx.by_source.get("service_dependency", []):
        payload = record.payload
        dependencies[
            (
                str(payload["environment_id"]),
                str(payload["caller_service_id"]),
                str(payload["dependency_service_id"]),
            )
        ].append(
            (
                _ts(payload, "valid_from_utc"),
                _ts(payload, "valid_to_utc") if payload.get("valid_to_utc") else None,
                record.source_record_id,
            )
        )
    overlaps(dependencies)

    deployments: dict[str, list[SourceRecord]] = defaultdict(list)
    for record in ctx.by_source.get("deployment", []):
        deployments[str(record.payload["deployment_id"])].append(record)
    for deployment_id, versions in deployments.items():
        ordered = sorted(versions, key=lambda item: item.source_version)
        for previous, current in zip(ordered, ordered[1:], strict=False):
            if _ts(previous.payload, "completed_at_utc") > _ts(current.payload, "started_at_utc"):
                failures.append(f"deployment_version_overlap:{deployment_id}")
            for shared in ("environment_id", "service_id", "release_version"):
                if previous.payload.get(shared) != current.payload.get(shared):
                    failures.append(f"deployment_version_drift:{deployment_id}:{shared}")
        for record in ordered:
            if str(record.payload.get("deployment_id")) != record.source_record_id:
                failures.append(f"deployment_identity_mismatch:{record.source_record_id}")

    try:
        validate_service_alias_intervals(ctx.alias_intervals)
    except ValueError as error:
        failures.append(f"alias_interval:{error}")
    if len(ctx.alias_intervals) != 5:
        failures.append(f"alias_interval_count={len(ctx.alias_intervals)} expected=5")
    batch_start = fleet_incident_timing(0).opened_at_utc - timedelta(hours=6)
    probes = (
        ("edge", batch_start + timedelta(hours=6) - timedelta(minutes=1), "edge-gateway"),
        ("edge", batch_start + timedelta(hours=6), "search-api"),
        ("pay", batch_start + timedelta(hours=3) - timedelta(minutes=1), "payments-adapter"),
        ("pay", batch_start + timedelta(hours=3), "payment-provider-sim"),
        ("checkout", batch_start, "checkout-api"),
    )
    for alias, moment, expected_service in probes:
        try:
            resolved = resolve_service_alias(
                ctx.alias_intervals,
                environment_id=ENVIRONMENT_ID,
                alias=alias,
                effective_at_utc=moment,
                cutoff_utc=moment,
            )
        except Exception as error:
            failures.append(f"alias_resolution:{alias}:{type(error).__name__}")
            continue
        if resolved != expected_service:
            failures.append(f"alias_resolution:{alias}={resolved} expected={expected_service}")
    return _check(
        "revision_intervals",
        failures,
        "no overlapping document/service/dependency revision intervals; deployment versions sequential; alias intervals disjoint and resolve",
        f"documents={len(documents)} deployments={len(deployments)} alias_intervals={len(ctx.alias_intervals)}",
        EXPECTED_FILE_COUNT + len(deployments),
    )


def _check_availability_validity(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    records = ctx.dataset.records

    def directions(record: SourceRecord, cutoff: datetime) -> tuple[bool, bool]:
        payload = record.payload
        valid_from = _ts(payload, "valid_from_utc")
        valid_to = _ts(payload, "valid_to_utc") if payload.get("valid_to_utc") else None
        effective = valid_from <= cutoff and (valid_to is None or cutoff < valid_to)
        available = record.source_available_at_utc <= cutoff
        return effective, available

    for index in (0, 3):
        timing = fleet_incident_timing(index)
        if timing.secondary_cutoff_utc is None:
            failures.append(f"incident_{index}:missing_secondary_cutoff")
            continue
        try:
            effective_first, available_first = fleet_document_pair(
                records,
                service_id=fleet_affected_service_id(index),
                primary_cutoff_utc=timing.primary_cutoff_utc,
                secondary_cutoff_utc=timing.secondary_cutoff_utc,
            )
        except Exception as error:
            failures.append(f"incident_{index}:pair:{type(error).__name__}")
            continue
        if directions(effective_first, timing.primary_cutoff_utc) != (True, False):
            failures.append(f"incident_{index}:effective_not_available_leg")
        if directions(available_first, timing.primary_cutoff_utc) != (False, True):
            failures.append(f"incident_{index}:available_not_effective_leg")
        for record in (effective_first, available_first):
            if directions(record, timing.secondary_cutoff_utc) != (True, True):
                failures.append(f"incident_{index}:pair_not_valid_at_c2:{record.source_record_id}")

    from .fleet_corpus import AVAILABLE_NOT_EFFECTIVE, EFFECTIVE_NOT_AVAILABLE

    legs = (
        (4, AVAILABLE_NOT_EFFECTIVE, (False, True)),
        (13, EFFECTIVE_NOT_AVAILABLE, (True, False)),
    )
    for index, direction, expected_directions in legs:
        timing = fleet_incident_timing(index)
        try:
            record = fleet_document_leg(
                records,
                service_id=fleet_affected_service_id(index),
                cutoff_utc=timing.primary_cutoff_utc,
                direction=direction,
            )
        except Exception as error:
            failures.append(f"incident_{index}:leg:{type(error).__name__}")
            continue
        if directions(record, timing.primary_cutoff_utc) != expected_directions:
            failures.append(f"incident_{index}:leg_directions:{record.source_record_id}")

    equality_intervals = sum(
        1
        for interval in ctx.alias_intervals
        if interval.source_available_at_utc == interval.valid_from_utc
    )
    if equality_intervals != len(ctx.alias_intervals):
        failures.append("alias_availability_not_equal_to_valid_from")
    return _check(
        "availability_validity",
        failures,
        "both exclusion directions at C1 and both valid at C2 for incidents 0/3; document legs at incidents 4/13; equality counts as available",
        f"alias_equality_intervals={equality_intervals}/{len(ctx.alias_intervals)}",
        6,
    )


def _own_trace_ids(config: GeneratorConfig, index: int) -> dict[str, str]:
    from .models import synthetic_record_id

    return {
        kind: synthetic_record_id(config, "trace", f"fleet-incident-{index:02d}|{kind}")
        for kind in ("complete", "partial", "uncorrelated")
    }


def _check_trace_coverage(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    if ctx.plan is None:
        return _check(
            "trace_coverage", [f"silver_plan_unavailable:{ctx.silver_error}"],
            "per-incident complete/partial rollup at C1", "silver plan unavailable", 72,
        )
    spans = _silver_rows(ctx.plan, "trace_span")
    span_by_key = {(str(row["trace_id"]), str(row["span_id"])): row for row in spans}
    rollup_counts: Counter[str] = Counter()
    for index in range(FLEET_INCIDENT_COUNT):
        timing = fleet_incident_timing(index)
        own = _own_trace_ids(ctx.dataset.config, index)
        for kind, trace_id in own.items():
            own_spans = [row for row in spans if str(row["trace_id"]) == trace_id]
            if not own_spans:
                failures.append(f"incident_{index}:missing_trace:{kind}")
                continue
            coverage = derive_span_coverage(own_spans, cutoff_utc=timing.primary_cutoff_utc)
            states = Counter(item.state for item in coverage)
            rollup = derive_trace_coverage(own_spans, cutoff_utc=timing.primary_cutoff_utc)[0].state
            rollup_counts[str(rollup)] += 1
            if coverage and any(item.state == "ORPHAN" for item in coverage):
                failures.append(f"incident_{index}:valid_span_orphan:{kind}")
            if kind == "partial":
                if rollup != "PARTIAL":
                    failures.append(f"incident_{index}:partial_rollup={rollup}")
                if states.get("PARTIAL", 0) != 1 or states.get("NOT_VISIBLE", 0) != 1:
                    failures.append(f"incident_{index}:partial_span_states={dict(states)}")
                for item in coverage:
                    if item.state == "PARTIAL" and item.parent_span_id is not None:
                        parent = span_by_key.get((trace_id, item.parent_span_id))
                        if parent is None or str(parent["source_available_at_utc"]) is None:
                            failures.append(f"incident_{index}:partial_parent_missing")
                        elif parent["source_available_at_utc"] <= timing.primary_cutoff_utc:  # type: ignore[operator]
                            failures.append(f"incident_{index}:partial_parent_visible_at_c1")
            elif rollup != "COMPLETE":
                failures.append(f"incident_{index}:{kind}_rollup={rollup}")
            if timing.secondary_cutoff_utc is not None and kind == "partial":
                later = derive_trace_coverage(
                    own_spans, cutoff_utc=timing.secondary_cutoff_utc
                )[0].state
                if later != "COMPLETE":
                    failures.append(f"incident_{index}:partial_not_complete_at_c2={later}")
    if rollup_counts != Counter({"COMPLETE": 48, "PARTIAL": 24}):
        failures.append(f"rollup_counts={dict(rollup_counts)}")
    return _check(
        "trace_coverage",
        failures,
        "48 COMPLETE + 24 PARTIAL traces at each C1; partial parent in Silver but not visible; orphans quarantined",
        f"valid_spans={len(spans)} rollup={dict(rollup_counts)}",
        72,
    )


def _check_telemetry_gap(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    metrics = [
        (record, record.payload)
        for record in ctx.by_source.get("metric_sample", [])
        if record.payload.get("metric_name") == "latency_ms"
    ]
    for index in range(FLEET_INCIDENT_COUNT):
        start, end = fleet_gap_window(index)
        affected = fleet_affected_service_id(index)
        present = [
            record.source_record_id
            for record, payload in metrics
            if payload.get("service_id") == affected
            and start <= _ts(payload, "event_time_utc") < end
        ]
        failures.extend(f"incident_{index}:gap_not_absent:{record_id}" for record_id in present)
    return _check(
        "telemetry_gap",
        failures,
        "all 24 designed 15-minute latency windows absent (never a zero-valued sample)",
        f"windows={FLEET_INCIDENT_COUNT}",
        FLEET_INCIDENT_COUNT * 15,
    )


class _MemoryBronzeStore:
    """In-memory Bronze notebook store for exercising replay ingest locally."""

    def __init__(self) -> None:
        self.tables: dict[str, TableMetadata] = {}
        self.rows: dict[tuple[str, str, str, int], tuple[str, str]] = {}

    def inspect(self, target: object) -> BronzeInspection:
        return BronzeInspection("fixture-validation", True, tuple(self.tables.values()))

    def create_missing(self, target: object, inspection: object) -> None:
        for spec in BRONZE_TABLE_SPECS:
            self.tables.setdefault(
                spec.name,
                TableMetadata(
                    spec.name,
                    "MANAGED",
                    "DELTA",
                    "fixture-validation",
                    spec.owner_comment,
                    tuple(
                        ColumnMetadata(column.name, column.data_type, column.nullable)
                        for column in spec.columns
                    ),
                ),
            )

    def read_batch_rows(self, batch_id: str) -> list[dict[str, object]]:
        return []

    def read_source_rows(self, batch_id: str):
        return [
            {
                "batch_id": batch,
                "source_name": source,
                "source_record_id": record_id,
                "source_version": version,
                "payload_json": payload_json,
                "payload_sha256": digest,
            }
            for (batch, source, record_id, version), (payload_json, digest) in sorted(
                self.rows.items()
            )
            if batch == batch_id
        ]

    def read_source_version_rows(self, dataset: SyntheticDataset):
        wanted = {_key(record) for record in dataset.records}
        return [
            {
                "source_name": source,
                "source_record_id": record_id,
                "source_version": version,
                "payload_sha256": digest,
            }
            for (_batch, source, record_id, version), (_payload, digest) in sorted(
                self.rows.items()
            )
            if (source, record_id, version) in wanted
        ]

    def merge_batch_manifest(self, dataset: SyntheticDataset) -> None:
        return None

    def merge_source_records(self, dataset: SyntheticDataset) -> None:
        for record in dataset.records:
            self.rows[
                (
                    dataset.batch_id,
                    record.source_name,
                    record.source_record_id,
                    record.source_version,
                )
            ] = (record.payload_json, record.payload_sha256)

    def mark_batch_complete(self, dataset: SyntheticDataset) -> None:
        return None
