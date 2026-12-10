"""Silver foreign-key, interval, and lineage reference checks."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime
from typing import cast

from .silver_contracts import (
    DependencyReference,
    SILVER_TABLES_BY_NAME,
    SILVER_TABLES_BY_SOURCE,
    ServiceReference,
    SilverReferenceIndex,
    SilverRow,
    SourceReference,
    SpanReference,
    QuarantineRow,
)

def _quarantine_from_silver(
    row: SilverRow,
    rule_code: str,
    detail: str,
) -> QuarantineRow:
    values = row.values
    return QuarantineRow(
        source_name=cast(str, values["source_name"]),
        source_record_id=cast(str, values["source_record_id"]),
        source_version=cast(int, values["source_version"]),
        rule_code=rule_code,
        source_batch_id=cast(str, values["source_batch_id"]),
        payload_sha256=cast(str, values["payload_sha256"]),
        source_available_at_utc=cast(datetime, values["source_available_at_utc"]),
        ingested_at_utc=cast(datetime, values["ingested_at_utc"]),
        detail=detail,
    )
def _reference(row: SilverRow) -> SourceReference:
    return SourceReference(
        cast(str, row.values["source_name"]),
        cast(str, row.values["source_record_id"]),
        cast(int, row.values["source_version"]),
    )


def _batch_of(row: SilverRow) -> str | None:
    value = row.values.get("source_batch_id")
    return value if isinstance(value, str) and value else None


def _service_reference(row: SilverRow) -> ServiceReference:
    return ServiceReference(
        cast(str, row.values["environment_id"]),
        cast(str, row.values["service_id"]),
        cast(datetime, row.values["valid_from_utc"]),
        cast(datetime | None, row.values["valid_to_utc"]),
        _reference(row),
        _batch_of(row),
    )


def _dependency_reference(row: SilverRow) -> DependencyReference:
    return DependencyReference(
        cast(str, row.values["environment_id"]),
        cast(str, row.values["caller_service_id"]),
        cast(str, row.values["dependency_service_id"]),
        cast(datetime, row.values["valid_from_utc"]),
        cast(datetime | None, row.values["valid_to_utc"]),
        _reference(row),
        _batch_of(row),
    )


def _active_service(
    services: Sequence[ServiceReference], environment_id: str, service_id: str, at: datetime
) -> bool:
    return any(
        item.environment_id == environment_id
        and item.service_id == service_id
        and item.valid_from_utc <= at
        and (item.valid_to_utc is None or at < item.valid_to_utc)
        for item in services
    )


def _service_covers_interval(
    services: Sequence[ServiceReference],
    environment_id: str,
    service_id: str,
    start: datetime,
    end: datetime | None,
) -> bool:
    return any(
        item.environment_id == environment_id
        and item.service_id == service_id
        and item.valid_from_utc <= start
        and (item.valid_to_utc is None or (end is not None and end <= item.valid_to_utc))
        for item in services
    )


def _active_dependency(
    dependencies: Sequence[DependencyReference],
    environment_id: str,
    caller: str,
    dependency: str,
    at: datetime,
) -> bool:
    return any(
        item.environment_id == environment_id
        and item.caller_service_id == caller
        and item.dependency_service_id == dependency
        and item.valid_from_utc <= at
        and (item.valid_to_utc is None or at < item.valid_to_utc)
        for item in dependencies
    )


def _intervals_overlap(
    first_start: datetime,
    first_end: datetime | None,
    second_start: datetime,
    second_end: datetime | None,
) -> bool:
    return (second_end is None or first_start < second_end) and (
        first_end is None or second_start < first_end
    )


def _service_overlap_sources(
    rows: Sequence[SilverRow], existing: Sequence[ServiceReference]
) -> frozenset[SourceReference]:
    references = [_service_reference(row) for row in rows]
    current_batch = references[0].source_batch_id if references else None
    conflicts: set[SourceReference] = set()
    for index, current in enumerate(references):
        for previous in existing:
            if (
                current_batch is not None
                and previous.source_batch_id is not None
                and previous.source_batch_id != current_batch
            ):
                continue
            same_key = (
                current.environment_id,
                current.service_id,
                current.valid_from_utc,
                current.source.source_version,
            ) == (
                previous.environment_id,
                previous.service_id,
                previous.valid_from_utc,
                previous.source.source_version,
            )
            if (
                not same_key
                and current.environment_id == previous.environment_id
                and current.service_id == previous.service_id
                and _intervals_overlap(
                    current.valid_from_utc,
                    current.valid_to_utc,
                    previous.valid_from_utc,
                    previous.valid_to_utc,
                )
            ):
                conflicts.add(current.source)
        for other in references[index + 1 :]:
            if (
                current.environment_id == other.environment_id
                and current.service_id == other.service_id
                and _intervals_overlap(
                    current.valid_from_utc,
                    current.valid_to_utc,
                    other.valid_from_utc,
                    other.valid_to_utc,
                )
            ):
                conflicts.add(current.source)
                conflicts.add(other.source)
    return frozenset(conflicts)


def _dependency_overlap_sources(
    rows: Sequence[SilverRow], existing: Sequence[DependencyReference]
) -> frozenset[SourceReference]:
    references = [_dependency_reference(row) for row in rows]
    current_batch = references[0].source_batch_id if references else None
    conflicts: set[SourceReference] = set()
    for index, current in enumerate(references):
        for previous in existing:
            if (
                current_batch is not None
                and previous.source_batch_id is not None
                and previous.source_batch_id != current_batch
            ):
                continue
            same_key = (
                current.environment_id,
                current.caller_service_id,
                current.dependency_service_id,
                current.valid_from_utc,
                current.source.source_version,
            ) == (
                previous.environment_id,
                previous.caller_service_id,
                previous.dependency_service_id,
                previous.valid_from_utc,
                previous.source.source_version,
            )
            if (
                not same_key
                and current.environment_id == previous.environment_id
                and current.caller_service_id == previous.caller_service_id
                and current.dependency_service_id == previous.dependency_service_id
                and _intervals_overlap(
                    current.valid_from_utc,
                    current.valid_to_utc,
                    previous.valid_from_utc,
                    previous.valid_to_utc,
                )
            ):
                conflicts.add(current.source)
        for other in references[index + 1 :]:
            if (
                current.environment_id == other.environment_id
                and current.caller_service_id == other.caller_service_id
                and current.dependency_service_id == other.dependency_service_id
                and _intervals_overlap(
                    current.valid_from_utc,
                    current.valid_to_utc,
                    other.valid_from_utc,
                    other.valid_to_utc,
                )
            ):
                conflicts.add(current.source)
                conflicts.add(other.source)
    return frozenset(conflicts)


def _make_row_quarantine(
    row: SilverRow, rule_code: str, detail: str
) -> QuarantineRow:
    return _quarantine_from_silver(row, rule_code, detail)


def _apply_reference_checks(
    rows: Sequence[SilverRow],
    existing: SilverReferenceIndex,
) -> tuple[tuple[SilverRow, ...], tuple[QuarantineRow, ...]]:
    valid: list[SilverRow] = []
    quarantine: list[QuarantineRow] = []

    by_source: dict[str, list[SilverRow]] = defaultdict(list)
    for row in rows:
        by_source[row.values["source_name"]].append(row)

    service_candidates = by_source["service"]
    service_conflicts = _service_overlap_sources(service_candidates, existing.services)
    service_valid: list[SilverRow] = []
    for row in service_candidates:
        if _reference(row) in service_conflicts:
            quarantine.append(
                _make_row_quarantine(
                    row,
                    "OVERLAPPING_SERVICE_INTERVAL",
                    "service validity overlaps another row for the same environment and service",
                )
            )
        else:
            service_valid.append(row)
            valid.append(row)
    services = existing.services + tuple(_service_reference(row) for row in service_valid)

    dependency_candidates: list[SilverRow] = []
    for row in by_source["service_dependency"]:
        values = row.values
        start = cast(datetime, values["valid_from_utc"])
        end = cast(datetime | None, values["valid_to_utc"])
        environment = cast(str, values["environment_id"])
        caller = cast(str, values["caller_service_id"])
        dependency = cast(str, values["dependency_service_id"])
        if not _service_covers_interval(services, environment, caller, start, end) or not _service_covers_interval(
            services, environment, dependency, start, end
        ):
            quarantine.append(
                _make_row_quarantine(
                    row,
                    "MISSING_FOREIGN_REFERENCE",
                    "service_dependency endpoint is not effective in the same environment and interval",
                )
            )
        else:
            dependency_candidates.append(row)
    dependency_conflicts = _dependency_overlap_sources(
        dependency_candidates, existing.dependencies
    )
    dependency_valid: list[SilverRow] = []
    for row in dependency_candidates:
        if _reference(row) in dependency_conflicts:
            quarantine.append(
                _make_row_quarantine(
                    row,
                    "OVERLAPPING_DEPENDENCY_INTERVAL",
                    "dependency validity overlaps the same directed edge",
                )
            )
        else:
            dependency_valid.append(row)
            valid.append(row)
    dependencies = existing.dependencies + tuple(
        _dependency_reference(row) for row in dependency_valid
    )

    incident_candidates: list[SilverRow] = []
    for row in by_source["incident"]:
        if not _active_service(
            services,
            cast(str, row.values["environment_id"]),
            cast(str, row.values["affected_service_id"]),
            cast(datetime, row.values["opened_at_utc"]),
        ):
            quarantine.append(
                _make_row_quarantine(
                    row,
                    "MISSING_FOREIGN_REFERENCE",
                    "incident affected service is not effective at opened_at_utc",
                )
            )
        else:
            incident_candidates.append(row)
            valid.append(row)
    incident_ids = set(existing.incidents)
    incident_ids.update(cast(str, row.values["incident_id"]) for row in incident_candidates)

    service_event_sources = {
        "deployment": "started_at_utc",
        "metric_sample": "event_time_utc",
        "log_event": "event_time_utc",
        "trace_span": "started_at_utc",
        "alert_event": "event_time_utc",
    }
    span_candidates: list[SilverRow] = []
    for source_name, event_field in service_event_sources.items():
        for row in by_source[source_name]:
            values = row.values
            if not _active_service(
                services,
                cast(str, values["environment_id"]),
                cast(str, values["service_id"]),
                cast(datetime, values[event_field]),
            ):
                quarantine.append(
                    _make_row_quarantine(
                        row,
                        "MISSING_FOREIGN_REFERENCE",
                        f"service_id is not effective at {event_field}",
                    )
                )
                continue
            if source_name == "metric_sample" and values["dependency_service_id"] is not None:
                dependency_id = cast(str, values["dependency_service_id"])
                event_time = cast(datetime, values["event_time_utc"])
                if not _active_service(
                    services,
                    cast(str, values["environment_id"]),
                    dependency_id,
                    event_time,
                ) or not _active_dependency(
                    dependencies,
                    cast(str, values["environment_id"]),
                    cast(str, values["service_id"]),
                    dependency_id,
                    event_time,
                ):
                    quarantine.append(
                        _make_row_quarantine(
                            row,
                            "MISSING_FOREIGN_REFERENCE",
                            "dependency_service_id is not an effective dependency at event_time_utc",
                        )
                    )
                    continue
            if source_name == "trace_span":
                span_candidates.append(row)
            else:
                valid.append(row)

    all_spans = set(existing.spans)
    all_spans.update(
        SpanReference(
            cast(str, row.values["trace_id"]), cast(str, row.values["span_id"])
        )
        for row in span_candidates
    )
    span_valid: list[SilverRow] = []
    for row in span_candidates:
        parent = row.values["parent_span_id"]
        if parent is not None and SpanReference(
            cast(str, row.values["trace_id"]), cast(str, parent)
        ) not in all_spans:
            quarantine.append(
                _make_row_quarantine(
                    row,
                    "MISSING_FOREIGN_REFERENCE",
                    "parent_span_id does not resolve within the same trace",
                )
            )
        else:
            span_valid.append(row)
            valid.append(row)

    current_source_refs = {_reference(row) for row in valid}
    evidence_refs = set(existing.evidence) | current_source_refs

    for row in by_source["incident_event"]:
        if cast(str, row.values["incident_id"]) not in incident_ids:
            quarantine.append(
                _make_row_quarantine(
                    row,
                    "MISSING_FOREIGN_REFERENCE",
                    "incident_id does not resolve to an incident",
                )
            )
        else:
            valid.append(row)
            current_source_refs.add(_reference(row))
            evidence_refs.add(_reference(row))

    service_ids = {item.service_id for item in services}
    for row in by_source["document_version"]:
        service_id = row.values["service_id"]
        if service_id is not None and cast(str, service_id) not in service_ids:
            quarantine.append(
                _make_row_quarantine(
                    row,
                    "MISSING_FOREIGN_REFERENCE",
                    "document service_id does not resolve to a service",
                )
            )
        else:
            valid.append(row)
            current_source_refs.add(_reference(row))
            evidence_refs.add(_reference(row))

    evidence_sources = set(SILVER_TABLES_BY_SOURCE) - {"incident", "incident_evidence_link"}
    for row in by_source["incident_evidence_link"]:
        values = row.values
        source_name = cast(str, values["evidence_source_name"])
        source_ref = SourceReference(
            source_name,
            cast(str, values["evidence_source_record_id"]),
            cast(int, values["evidence_source_version"]),
        )
        if cast(str, values["incident_id"]) not in incident_ids:
            detail = "incident_id does not resolve to an incident"
        elif source_name not in evidence_sources or source_ref not in evidence_refs:
            detail = "evidence source name and source key must resolve to one Silver row"
        else:
            valid.append(row)
            current_source_refs.add(_reference(row))
            continue
        quarantine.append(
            _make_row_quarantine(row, "MISSING_FOREIGN_REFERENCE", detail)
        )

    return tuple(valid), tuple(quarantine)
