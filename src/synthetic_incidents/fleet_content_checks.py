"""Content fleet checks: units/chunks, replay/correction, traps, leakage.

These checks measure the generated corpus bytes, exercise the replay
ingest helper against an in-memory Bronze store, re-derive the private
trap and label rows from records, and scan payloads for label leakage.
The public entry point is ``validate_fleet_dataset`` at the bottom.
"""

from __future__ import annotations

import math
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256

from .bronze import BronzeConflictError
from .fleet_corpus import (
    FLEET_CORPUS_CONTEXT_BUDGET_BYTES,
    FLEET_CORPUS_TOKEN_METHOD,
    fleet_decisive_span,
    fleet_document_pair,
    section_spans,
)
from .fleet_labels import fleet_incident_evidence_labels
from .fleet_pipeline import (
    EXPECTED_CORRECTION_COUNT,
    EXPECTED_GOLD_PAIR_COUNT,
    EXPECTED_REPLAY_COUNT,
    correction_batch_id,
)
from .fleet_replay import ReplayOutcome, ingest_replay_deliveries
from .fleet_scenario import (
    FLEET_INCIDENT_COUNT,
    MISSING_CONDITIONS,
    fleet_affected_service_id,
    fleet_incident_group,
    fleet_incident_timing,
    fleet_missing_condition,
)
from .fleet_structural_checks import (
    _FleetContext,
    _check_availability_validity,
    _check_determinism,
    _check_gold_cutoffs,
    _check_grain_counts,
    _check_referential_integrity,
    _check_revision_intervals,
    _check_telemetry_gap,
    _check_trace_coverage,
    _fleet_context,
    _MemoryBronzeStore,
    _own_trace_ids,
)
from .fleet_telemetry import (
    FLEET_METRIC_UNITS,
    FLEET_RETRY_LOG_SLOTS,
    fleet_correction_deliveries,
    fleet_gap_window,
    fleet_log_record_id,
    fleet_replay_deliveries,
)
from .fleet_traps import fleet_corpus_trap_labels
from .generator import logical_sha256_for
from .gold import visible_source_version
from .models import SourceRecord, SyntheticDataset, make_source_record
from .retrieval_chunking import ChunkConfig, build_chunks
from .retrieval_snapshot import GOLD_MANIFEST_SPEC, VerifiedDocument
from .silver import build_silver_plan
from .silver_contracts import SilverPlan, SilverReferenceIndex, SpanReference
from .silver_references import _dependency_reference, _reference, _service_reference
from .service_alias import SERVICE_ALIAS_INTERVALS, ServiceAliasInterval
from .trace_coverage import derive_trace_coverage
from .validation_report import (
    EXPECTED_BRONZE_SECONDS_ROWS,
    EXPECTED_CHUNK_COUNT,
    EXPECTED_DISTINCT_RAW_COUNT,
    EXPECTED_DOCUMENT_COUNT,
    EXPECTED_LATE_SAMPLES,
    EXPECTED_LONG_FILE_COUNT,
    EXPECTED_OFFSET_LOG_ROWS,
    EXPECTED_RETRY_LOGS,
    EXPECTED_SECTION_COUNT,
    EXPECTED_SILVER_UNITS,
    EXPECTED_TRAP_ROWS,
    STANDARD_CHUNK_BYTES,
    CheckResult,
    ValidationReport,
    _FORBIDDEN_PAYLOAD_KEYS,
    _check,
    _key,
    _silver_or_error,
    _silver_rows,
    _ts,
    bronze_rows_for,
)

def _check_units_budget(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    silver_metrics = _silver_rows(ctx.plan, "metric_sample") if ctx.plan else []
    silver_units = {str(row["measurement_unit"]) for row in silver_metrics}
    if not silver_units <= EXPECTED_SILVER_UNITS:
        failures.append(f"silver_units={sorted(silver_units)}")
    bronze_by_id = {
        record.source_record_id: record
        for record in ctx.by_source.get("metric_sample", [])
    }
    bronze_seconds = [
        record
        for record in ctx.by_source.get("metric_sample", [])
        if record.payload.get("measurement_unit") == "s"
    ]
    for record in ctx.by_source.get("metric_sample", []):
        unit = str(record.payload.get("measurement_unit"))
        if unit == "s":
            if (
                record.payload.get("measurement_value") is None
                or str(record.payload.get("metric_name")) not in FLEET_METRIC_UNITS
                or FLEET_METRIC_UNITS[str(record.payload["metric_name"])] != "ms"
            ):
                failures.append(f"seconds_row_on_non_ms_metric:{record.source_record_id}")
        elif unit not in EXPECTED_SILVER_UNITS:
            failures.append(f"bronze_unit_not_canonical:{record.source_record_id}:{unit}")
    if len(bronze_seconds) != EXPECTED_BRONZE_SECONDS_ROWS:
        failures.append(f"bronze_seconds_rows={len(bronze_seconds)}")
    silver_by_id = {str(row["source_record_id"]): row for row in silver_metrics}
    for record in bronze_seconds:
        silver = silver_by_id.get(record.source_record_id)
        if silver is None:
            failures.append(f"seconds_row_quarantined:{record.source_record_id}")
            continue
        expected_value = Decimal(str(record.payload["measurement_value"])) * 1000
        if str(silver["measurement_unit"]) != "ms" or silver["measurement_value"] != expected_value:
            failures.append(f"seconds_conversion_inexact:{record.source_record_id}")
        if str(silver["payload_sha256"]) != record.payload_sha256:
            failures.append(f"seconds_lineage_mismatch:{record.source_record_id}")

    total_chunks = 0
    long_files = 0
    for record in ctx.by_source.get("document_version", []):
        payload = record.payload
        body = str(payload["body_text"]).encode("utf-8")
        if sha256(body).hexdigest() != str(payload["body_sha256"]):
            failures.append(f"document_body_hash_mismatch:{record.source_record_id}")
        document = VerifiedDocument(
            values={
                "document_id": payload["document_id"],
                "document_version": payload["document_version"],
                "manifest_version": "retrieval-corpus-v2",
            },
            uri="synthetic://fixture-validation",
            content=body,
            content_sha256=str(payload["body_sha256"]),
        )
        try:
            chunks = build_chunks(document, ChunkConfig())
        except Exception as error:
            failures.append(f"chunk_build_failed:{record.source_record_id}:{type(error).__name__}")
            continue
        total_chunks += len(chunks)
        sections = section_spans(body)
        for chunk in chunks:
            if chunk.byte_end - chunk.byte_start > STANDARD_CHUNK_BYTES:
                failures.append(f"chunk_over_budget:{record.source_record_id}")
            if chunk.text_sha256 != sha256(body[chunk.byte_start : chunk.byte_end]).hexdigest():
                failures.append(f"chunk_back_map_mismatch:{record.source_record_id}")
        covered: list[tuple[int, int]] = []
        for chunk in chunks:
            covered.extend([chunk.byte_start, chunk.byte_end])
        expected_points: list[int] = []
        for start, end in sections:
            expected_points.extend([start, end])
        if sorted(covered) != sorted(expected_points) and sections:
            # Chunks partition sections at overlap 0: internal boundaries are
            # chunk starts/ends; section ends must be covered exactly.
            section_ends = {end for _start, end in sections}
            chunk_ends = {chunk.byte_end for chunk in chunks}
            if not section_ends <= chunk_ends:
                failures.append(f"chunk_section_coverage_gap:{record.source_record_id}")
        if len(body) > FLEET_CORPUS_CONTEXT_BUDGET_BYTES:
            long_files += 1
            decisive = fleet_decisive_span(body)
            if decisive is None:
                failures.append(f"long_file_missing_decisive_span:{record.source_record_id}")
            else:
                start, end = decisive
                containing = [
                    chunk
                    for chunk in chunks
                    if chunk.byte_start <= start and end <= chunk.byte_end
                ]
                if len(containing) != 1 or end - start > 400:
                    failures.append(f"decisive_span_split:{record.source_record_id}")
    if total_chunks != EXPECTED_CHUNK_COUNT:
        failures.append(f"chunk_count={total_chunks} expected={EXPECTED_CHUNK_COUNT}")
    if long_files != EXPECTED_LONG_FILE_COUNT:
        failures.append(f"long_file_count={long_files} expected={EXPECTED_LONG_FILE_COUNT}")
    if FLEET_CORPUS_TOKEN_METHOD != "bytes_div_4_ceil_v1":
        failures.append("token_method_not_pinned")
    token_failures = [
        f"token_estimate:{byte_count}"
        for byte_count in (0, 1, 4, 5, 600, 8192)
        if (byte_count + 3) // 4 != math.ceil(byte_count / 4)
    ]
    failures.extend(token_failures)
    return _check(
        "units_budget",
        failures,
        "Silver units {ms,ratio,requests_per_second}; 288 Bronze s rows convert exactly; 12 long files; decisive span in one 600B chunk; 888 chunks; bytes_div_4_ceil_v1",
        f"silver_units={sorted(silver_units)} bronze_s={len(bronze_seconds)} chunks={total_chunks} long={long_files}",
        EXPECTED_CHUNK_COUNT,
    )


def _check_replay_correction(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    keys = [_key(record) for record in ctx.dataset.records]
    duplicates = [key for key, count in Counter(keys).items() if count > 1]
    failures.extend(f"duplicate_source_key:{key[0]}:{key[1]}:v{key[2]}" for key in duplicates)

    primary_hashes = {_key(record): record.payload_sha256 for record in ctx.dataset.records}
    try:
        deliveries = fleet_replay_deliveries(ctx.dataset)
    except Exception as error:
        failures.append(f"replay_derivation:{type(error).__name__}")
        deliveries = ()
    if len(deliveries) != EXPECTED_REPLAY_COUNT:
        failures.append(f"replay_count={len(deliveries)} expected={EXPECTED_REPLAY_COUNT}")
    for record in deliveries:
        if primary_hashes.get(_key(record)) != record.payload_sha256:
            failures.append(f"replay_hash_mismatch:{record.source_record_id}")

    from .bronze import DEFAULT_BRONZE_TARGET

    store = _MemoryBronzeStore()
    store.create_missing(DEFAULT_BRONZE_TARGET, store.inspect(DEFAULT_BRONZE_TARGET))
    store.merge_source_records(
        SyntheticDataset(
            config=ctx.dataset.config,
            batch_id=ctx.dataset.batch_id,
            records=tuple(deliveries),
            logical_sha256=ctx.dataset.logical_sha256,
        )
    )
    try:
        outcome: ReplayOutcome = ingest_replay_deliveries(
            deliveries,
            batch_id=ctx.dataset.batch_id,
            config=ctx.dataset.config,
            store=store,  # type: ignore[arg-type]
            target=DEFAULT_BRONZE_TARGET,
        )
        if outcome != ReplayOutcome(0, EXPECTED_REPLAY_COUNT, EXPECTED_REPLAY_COUNT):
            failures.append(f"replay_outcome={outcome.as_dict()}")
    except Exception as error:
        failures.append(f"replay_ingest:{type(error).__name__}")
    if deliveries:
        mutated = make_source_record(
            deliveries[0].source_name,
            deliveries[0].source_record_id,
            deliveries[0].source_available_at_utc,
            {**deliveries[0].payload, "measurement_value": 999999},
            source_version=deliveries[0].source_version,
        )
        try:
            ingest_replay_deliveries(
                (mutated,),
                batch_id=ctx.dataset.batch_id,
                config=ctx.dataset.config,
                store=store,  # type: ignore[arg-type]
                target=DEFAULT_BRONZE_TARGET,
            )
            failures.append("replay_conflict_not_detected")
        except BronzeConflictError:
            pass
        except Exception as error:
            failures.append(f"replay_conflict_wrong_error:{type(error).__name__}")

    try:
        corrections = fleet_correction_deliveries(ctx.dataset)
    except Exception as error:
        failures.append(f"correction_derivation:{type(error).__name__}")
        corrections = ()
    if len(corrections) != EXPECTED_CORRECTION_COUNT:
        failures.append(f"correction_count={len(corrections)}")
    correction_rows: list[object] = []
    if ctx.plan is not None:
        correction_rows.extend(ctx.plan.normalized_rows)
        try:
            correction_batch_id_value = correction_batch_id(ctx.dataset.batch_id)
            correction_batch = SyntheticDataset(
                config=ctx.dataset.config,
                batch_id=correction_batch_id_value,
                records=tuple(corrections),
                logical_sha256=logical_sha256_for(
                    ctx.dataset.config, correction_batch_id_value, tuple(corrections)
                ),
            )
            reference_index = SilverReferenceIndex(
                services=tuple(
                    _service_reference(row)
                    for row in ctx.plan.normalized_rows
                    if row.table_name == "service"
                ),
                dependencies=tuple(
                    _dependency_reference(row)
                    for row in ctx.plan.normalized_rows
                    if row.table_name == "service_dependency"
                ),
                incidents=frozenset(
                    str(row.values["incident_id"])
                    for row in ctx.plan.normalized_rows
                    if row.table_name == "incident"
                ),
                spans=frozenset(
                    SpanReference(str(row.values["trace_id"]), str(row.values["span_id"]))
                    for row in ctx.plan.normalized_rows
                    if row.table_name == "trace_span"
                ),
                evidence=frozenset(_reference(row) for row in ctx.plan.normalized_rows),
            )
            correction_plan, correction_error = _silver_or_error_records(
                correction_batch, correction_batch.records, reference_index
            )
            if correction_plan is None:
                failures.append(f"correction_silver:{correction_error}")
            else:
                if len(correction_plan.normalized_rows) != EXPECTED_CORRECTION_COUNT:
                    failures.append("correction_silver_count")
                correction_rows.extend(correction_plan.normalized_rows)
        except Exception as error:
            failures.append(f"correction_batch:{type(error).__name__}")
    incident_index_by_id = {
        str(record.payload["incident_id"]): position
        for position, record in enumerate(
            sorted(
                ctx.by_source.get("incident", []),
                key=lambda record: _ts(record.payload, "opened_at_utc"),
            )
        )
    }
    correction_record_ids = {record.source_record_id for record in corrections}
    relevant_rows = [
        row
        for row in correction_rows
        if row.values.get("source_name") == "metric_sample"  # type: ignore[attr-defined]
        and row.values.get("source_record_id") in correction_record_ids  # type: ignore[attr-defined]
    ]
    for index, item in enumerate(corrections):
        timing = fleet_incident_timing(index)
        if item.source_available_at_utc != timing.primary_cutoff_utc + timedelta(minutes=30):
            failures.append(f"incident_{index}:correction_availability")
        if correction_rows:
            visible_c1 = visible_source_version(
                relevant_rows,
                "metric_sample",
                item.source_record_id,
                timing.primary_cutoff_utc,
            )
            visible_at_availability = visible_source_version(
                relevant_rows,
                "metric_sample",
                item.source_record_id,
                timing.primary_cutoff_utc + timedelta(minutes=30),
            )
            if visible_c1 != 1:
                failures.append(f"incident_{index}:visible_at_c1={visible_c1}")
            if visible_at_availability != 2:
                failures.append(
                    f"incident_{index}:visible_at_availability={visible_at_availability}"
                )
    return _check(
        "replay_correction",
        failures,
        "no duplicate source keys; 348 replay deliveries no-op and mutated hash conflicts; 24 corrections flip version 1->2 at availability equality; primary totals unchanged",
        f"records={len(keys)} duplicates={len(duplicates)} replays={len(deliveries)} corrections={len(corrections)}",
        EXPECTED_DISTINCT_RAW_COUNT + EXPECTED_REPLAY_COUNT,
    )


def _silver_or_error_records(
    dataset: SyntheticDataset,
    records: Sequence[SourceRecord],
    references: SilverReferenceIndex | None = None,
) -> tuple[SilverPlan | None, str | None]:
    try:
        return (
            build_silver_plan(
                dataset.batch_id,
                bronze_rows_for(dataset, records, batch_id=dataset.batch_id),
                references or SilverReferenceIndex(),
            ),
            None,
        )
    except Exception as error:
        return None, type(error).__name__


def _structured_trap_facts(ctx: _FleetContext) -> dict[str, int]:
    by_source = ctx.by_source
    by_id = {record.source_record_id: record for record in ctx.dataset.records}
    metrics = by_source.get("metric_sample", [])
    late = sum(
        1
        for record in metrics
        if record.source_available_at_utc
        == _ts(record.payload, "event_time_utc") + timedelta(minutes=45)
    )
    retry_ok = 0
    tie_incidents = 0
    for index in range(FLEET_INCIDENT_COUNT):
        for slot in FLEET_RETRY_LOG_SLOTS:
            current = by_id.get(fleet_log_record_id(ctx.dataset.config, index, slot))
            previous = by_id.get(fleet_log_record_id(ctx.dataset.config, index, slot - 1))
            if (
                current is not None
                and previous is not None
                and current.payload.get("correlation_id")
                and current.payload.get("correlation_id") == previous.payload.get("correlation_id")
                and current.payload.get("log_event_id") != previous.payload.get("log_event_id")
            ):
                retry_ok += 1
        first = by_id.get(fleet_log_record_id(ctx.dataset.config, index, 0))
        second = by_id.get(fleet_log_record_id(ctx.dataset.config, index, 1))
        if (
            first is not None
            and second is not None
            and first.payload.get("event_time_utc") == second.payload.get("event_time_utc")
        ):
            tie_incidents += 1
    alerts: dict[str, int] = Counter(
        str(record.payload["alert_id"]) for record in by_source.get("alert_event", [])
    )
    deployments = by_source.get("deployment", [])
    paired = 0
    for index in range(FLEET_INCIDENT_COUNT):
        timing = fleet_incident_timing(index)
        if any(
            record.payload.get("service_id") == fleet_affected_service_id(index)
            and _ts(record.payload, "started_at_utc")
            == timing.opened_at_utc - timedelta(minutes=10)
            for record in deployments
        ):
            paired += 1
    service_by_key = {
        _key(record): str(record.payload["service_id"])
        for record in ctx.dataset.records
        if isinstance(record.payload.get("service_id"), str)
    }
    incident_ids = {
        str(record.payload["incident_id"]): record.source_record_id
        for record in by_source.get("incident", [])
    }
    two_service = 0
    for incident_id in incident_ids.values():
        services = {
            service_by_key.get(
                (
                    str(link.payload["evidence_source_name"]),
                    str(link.payload["evidence_source_record_id"]),
                    int(str(link.payload["evidence_source_version"])),
                )
            )
            for link in by_source.get("incident_evidence_link", [])
            if str(link.payload.get("incident_id")) == incident_id
        }
        services.discard(None)
        if len(services) >= 2:
            two_service += 1
    latency_times = [
        (str(record.payload.get("service_id")), _ts(record.payload, "event_time_utc"))
        for record in metrics
        if record.payload.get("metric_name") == "latency_ms"
    ]
    gap_windows_absent = 0
    for index in range(FLEET_INCIDENT_COUNT):
        gap_start, gap_end = fleet_gap_window(index)
        affected = fleet_affected_service_id(index)
        present = any(
            service_id == affected and gap_start <= moment < gap_end
            for service_id, moment in latency_times
        )
        if not present:
            gap_windows_absent += 1
    return {
        "telemetry_gap_windows": gap_windows_absent,
        "unit_conversion": sum(
            1 for record in metrics if record.payload.get("measurement_unit") == "s"
        ),
        "timezone_offset_logs": sum(
            1
            for record in by_source.get("log_event", [])
            if "+07:00" in str(record.payload.get("event_time_utc", ""))
        ),
        "late_telemetry": late,
        "retry_logs": retry_ok,
        "equal_timestamp_pairs": tie_incidents,
        "unresolved_alerts": sum(1 for count in alerts.values() if count == 1),
        "alias_intervals": len(ctx.alias_intervals),
        "paired_deployments": paired,
        "two_service_incidents": two_service,
    }


def _check_traps_labels(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    try:
        corpus_traps = fleet_corpus_trap_labels(ctx.dataset)
    except Exception as error:
        failures.append(f"corpus_trap_derivation:{type(error).__name__}")
        corpus_traps = []
    ctx.derived["trap_names"] = tuple(str(row.get("trap")) for row in corpus_traps)
    if len(corpus_traps) != 10:
        failures.append(f"corpus_trap_rows={len(corpus_traps)} expected=10")
    for row in corpus_traps:
        name = str(row.get("trap", "unknown"))
        valid = row.get("valid_evidence_keys")
        excluded = row.get("excluded_evidence_keys")
        if not isinstance(valid, list) or not valid:
            failures.append(f"trap_{name}:missing_valid_keys")
        if not isinstance(excluded, list):
            failures.append(f"trap_{name}:excluded_keys_not_a_list")
        if not row.get("expected_outcome") or not row.get("check"):
            failures.append(f"trap_{name}:missing_outcome_or_check")
        if isinstance(valid, list) and isinstance(excluded, list):
            def span_key(entry: object) -> tuple[object, ...]:
                if isinstance(entry, Mapping):
                    return (
                        entry.get("source_record_id"),
                        entry.get("document_version"),
                        entry.get("byte_start"),
                        entry.get("byte_end"),
                    )
                return (str(entry),)

            if {span_key(item) for item in valid} & {span_key(item) for item in excluded}:
                failures.append(f"trap_{name}:valid_excluded_overlap")

    expected_structured = {
        "telemetry_gap_windows": FLEET_INCIDENT_COUNT,
        "unit_conversion": EXPECTED_BRONZE_SECONDS_ROWS,
        "timezone_offset_logs": EXPECTED_OFFSET_LOG_ROWS,
        "late_telemetry": EXPECTED_LATE_SAMPLES,
        "retry_logs": EXPECTED_RETRY_LOGS,
        "equal_timestamp_pairs": FLEET_INCIDENT_COUNT,
        "unresolved_alerts": FLEET_INCIDENT_COUNT,
        "alias_intervals": 5,
        "paired_deployments": FLEET_INCIDENT_COUNT,
        "two_service_incidents": FLEET_INCIDENT_COUNT,
    }
    facts = _structured_trap_facts(ctx)
    for name, expected in expected_structured.items():
        if facts.get(name) != expected:
            failures.append(f"structured_trap_{name}={facts.get(name)} expected={expected}")
    # Validity/availability pair and partial trace are the remaining two
    # structured families; recount their incident-level facts directly.
    pair_ok = 0
    for index in (0, 3):
        timing = fleet_incident_timing(index)
        if timing.secondary_cutoff_utc is None:
            continue
        try:
            fleet_document_pair(
                ctx.dataset.records,
                service_id=fleet_affected_service_id(index),
                primary_cutoff_utc=timing.primary_cutoff_utc,
                secondary_cutoff_utc=timing.secondary_cutoff_utc,
            )
            pair_ok += 1
        except Exception:
            pass
    if pair_ok != 2:
        failures.append(f"structured_trap_availability_pair={pair_ok} expected=2")
    partial_ok = 0
    if ctx.plan is not None:
        spans = _silver_rows(ctx.plan, "trace_span")
        for index in range(FLEET_INCIDENT_COUNT):
            timing = fleet_incident_timing(index)
            partial_id = _own_trace_ids(ctx.dataset.config, index)["partial"]
            own = [row for row in spans if str(row["trace_id"]) == partial_id]
            if own and derive_trace_coverage(own, cutoff_utc=timing.primary_cutoff_utc)[0].state == "PARTIAL":
                partial_ok += 1
    if partial_ok != FLEET_INCIDENT_COUNT:
        failures.append(f"structured_trap_partial_trace={partial_ok} expected={FLEET_INCIDENT_COUNT}")
    structured_rows = len(expected_structured) + 2
    if structured_rows + len(corpus_traps) != EXPECTED_TRAP_ROWS:
        failures.append(f"trap_rows={structured_rows + len(corpus_traps)} expected={EXPECTED_TRAP_ROWS}")

    try:
        labels = fleet_incident_evidence_labels(ctx.dataset)
    except Exception as error:
        failures.append(f"label_derivation:{type(error).__name__}")
        labels = []
    if len(labels) != FLEET_INCIDENT_COUNT:
        failures.append(f"label_rows={len(labels)}")
    group_counts = Counter(str(row.get("group")) for row in labels)
    if group_counts != Counter({"sufficient": 8, "insufficient": 8, "noisy_resolvable": 8}):
        failures.append(f"label_groups={dict(group_counts)}")
    for row in labels:
        index = int(str(row.get("incident_index", -1)))
        group = fleet_incident_group(index) if 0 <= index < FLEET_INCIDENT_COUNT else None
        missing = fleet_missing_condition(index) if group == "insufficient" else None
        gap_detail = row.get("gap_detail")
        if group == "insufficient":
            if missing is None or not isinstance(gap_detail, Mapping):
                failures.append(f"incident_{index}:insufficient_without_single_missing_condition")
            elif not isinstance(gap_detail.get("missing_evidence"), Mapping):
                failures.append(f"incident_{index}:missing_evidence_not_single_object")
        elif gap_detail is not None:
            failures.append(f"incident_{index}:non_insufficient_with_gap_detail")

        def evidence_key(entry: object) -> tuple[object, ...]:
            if isinstance(entry, Mapping):
                return (
                    entry.get("source_name"),
                    entry.get("source_record_id"),
                    entry.get("source_version"),
                )
            return (str(entry),)

        required_keys = row.get("required_evidence_keys") or []
        distractor_keys = row.get("distractor_evidence_keys") or []
        if isinstance(required_keys, list) and isinstance(distractor_keys, list):
            if {evidence_key(item) for item in required_keys} & {
                evidence_key(item) for item in distractor_keys
            }:
                failures.append(f"incident_{index}:same_scope_contradiction")
        if isinstance(distractor_keys, list):
            reasons_by_key: dict[tuple[object, ...], set[object]] = defaultdict(set)
            for item in distractor_keys:
                if isinstance(item, Mapping):
                    reasons_by_key[evidence_key(item)].add(item.get("reason"))
            if any(len(reasons) > 1 for reasons in reasons_by_key.values()):
                failures.append(f"incident_{index}:distractor_reason_conflict")
        if isinstance(required_keys, list):
            primary_keys = {_key(record) for record in ctx.dataset.records}
            for item in required_keys:
                if evidence_key(item) not in primary_keys:
                    failures.append(f"incident_{index}:required_key_unresolved")
    return _check(
        "traps_labels",
        failures,
        "22 trap rows (12 structured + 10 corpus) with keys/outcomes; no same-scope contradiction; insufficient incidents have exactly one missing condition",
        f"corpus_traps={len(corpus_traps)} structured={structured_rows} labels={len(labels)}",
        EXPECTED_TRAP_ROWS,
    )


def _check_label_leak(ctx: _FleetContext) -> CheckResult:
    failures: list[str] = []
    cached_names = ctx.derived.get("trap_names")
    if isinstance(cached_names, tuple):
        trap_names = list(cached_names)
    else:
        try:
            trap_names = [str(row.get("trap")) for row in fleet_corpus_trap_labels(ctx.dataset)]
        except Exception:
            trap_names = []
    forbidden = list(MISSING_CONDITIONS) + trap_names + ["INSUFFICIENT_EVIDENCE"]
    for record in ctx.dataset.records:
        payload = record.payload
        leaked_keys = _FORBIDDEN_PAYLOAD_KEYS & set(payload)
        if leaked_keys:
            failures.append(f"label_key_in_payload:{record.source_name}:{sorted(leaked_keys)}")
        for token in forbidden:
            if token in record.payload_json:
                failures.append(f"label_token_in_payload:{record.source_name}:{token}")
                break
        title = payload.get("title")
        if isinstance(title, str) and any(token in title for token in forbidden):
            failures.append(f"label_token_in_title:{record.source_record_id}")
    manifest_columns = {column.name for column in GOLD_MANIFEST_SPEC.columns}
    leaked_manifest = _FORBIDDEN_PAYLOAD_KEYS & manifest_columns
    if leaked_manifest:
        failures.append(f"label_key_in_manifest:{sorted(leaked_manifest)}")
    if manifest_columns & {"missing_condition", "answerability", "expected_outcome", "trap"}:
        failures.append("label_key_in_manifest_columns")
    return _check(
        "label_leak",
        failures,
        "no label keys/tokens in Bronze payloads, titles, or manifest columns",
        f"records_scanned={len(ctx.dataset.records)} manifest_columns={len(manifest_columns)}",
        len(ctx.dataset.records),
    )


def validate_fleet_dataset(
    dataset: SyntheticDataset,
    *,
    silver_plan: SilverPlan | None = None,
    alias_intervals: Sequence[ServiceAliasInterval] = SERVICE_ALIAS_INTERVALS,
    check_determinism: bool = True,
) -> ValidationReport:
    """Validate one generated fleet-v2 dataset as a local structural gate."""
    ctx = _fleet_context(dataset, silver_plan, alias_intervals)
    checks: list[CheckResult] = []
    if check_determinism:
        try:
            checks.append(_check_determinism(dataset))
        except Exception as error:
            checks.append(
                _check("determinism_identity", [type(error).__name__], "deterministic regeneration", "regeneration failed", len(dataset.records))
            )
    runners = (
        _check_grain_counts,
        _check_gold_cutoffs,
        _check_referential_integrity,
        _check_revision_intervals,
        _check_availability_validity,
        _check_trace_coverage,
        _check_telemetry_gap,
        _check_units_budget,
        _check_replay_correction,
        _check_traps_labels,
        _check_label_leak,
    )
    for runner in runners:
        try:
            checks.append(runner(ctx))
        except Exception as error:
            code = runner.__name__.removeprefix("_check_")
            checks.append(
                _check(code, [type(error).__name__], "structural check completed", "check raised", len(dataset.records))
            )
    counts = {
        "distinct_raw_records": EXPECTED_DISTINCT_RAW_COUNT
        if len({_key(r) for r in dataset.records}) == EXPECTED_DISTINCT_RAW_COUNT
        else len({_key(r) for r in dataset.records}),
        "raw_records": len(dataset.records),
        "valid_silver_records": len(ctx.plan.normalized_rows) if ctx.plan else 0,
        "quarantined_records": len(ctx.plan.quarantine_rows) if ctx.plan else 0,
        "gold_cutoffs": EXPECTED_GOLD_PAIR_COUNT,
        "documents": EXPECTED_DOCUMENT_COUNT,
        "document_files": len(ctx.by_source.get("document_version", [])),
        "sections": EXPECTED_SECTION_COUNT,
        "chunks": EXPECTED_CHUNK_COUNT,
        "trap_rows": EXPECTED_TRAP_ROWS,
    }
    # Section/chunk counts in the summary are measured by the units check;
    # recompute sections directly so the summary cannot drift from records.
    counts["sections"] = sum(
        len(section_spans(str(record.payload["body_text"]).encode("utf-8")))
        for record in ctx.by_source.get("document_version", [])
    )
    return ValidationReport(
        scope="fleet-v2",
        checks=tuple(checks),
        counts=counts,
        batch_id=dataset.batch_id,
        logical_sha256=dataset.logical_sha256,
    )

