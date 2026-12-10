"""Build bounded, provenance-preserving Gold diagnostics from Silver rows."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

from .gold_contracts import (
    DEFAULT_GOLD_TARGET,
    MAX_DIAGNOSTIC_ROWS,
    DiagnosticContext,
    ExpectedQuarantine,
    DiagnosticReadResult,
    GoldConflictError,
    GoldError,
    GoldPlan,
    GoldRow,
    GoldRunResult,
    GoldStore,
    GoldTarget,
    MissingTelemetry,
    validate_gold_inspection,
)
from .silver_contracts import SilverRow

EVIDENCE_TABLES = {
    "incident_event": "INCIDENT_EVENT",
    "deployment": "DEPLOYMENT",
    "metric_sample": "METRIC",
    "log_event": "LOG",
    "trace_span": "TRACE_SPAN",
    "alert_event": "ALERT_EVENT",
}
TELEMETRY_TYPES = ("METRIC", "LOG", "TRACE_SPAN")
_STRONG_LINK_BASES = frozenset({"SOURCE_REFERENCE", "CORRELATION_ID"})


class GoldPublisher:
    """Publish a fixed incident/cutoff snapshot through a guarded store."""

    def __init__(self, store: GoldStore, target: GoldTarget = DEFAULT_GOLD_TARGET) -> None:
        self._store = store
        self._target = target

    def publish(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        *,
        window_start_utc: datetime | None = None,
        window_end_utc: datetime | None = None,
        expected_quarantines: Sequence[ExpectedQuarantine] = (),
    ) -> GoldRunResult:
        self._target.validate()
        if not incident_id.strip():
            raise ValueError("incident_id must not be empty")
        cutoff = _utc_timestamp(diagnostic_cutoff_utc, "diagnostic_cutoff_utc")
        initial = self._store.inspect(self._target)
        validate_gold_inspection(self._target, initial)
        source_rows = self._store.load_context_rows(
            incident_id,
            cutoff,
            window_start_utc,
            window_end_utc,
        )
        plan = build_gold_plan(
            source_rows,
            incident_id,
            cutoff,
            window_start_utc=window_start_utc,
            window_end_utc=window_end_utc,
            target=self._target,
            expected_quarantines=expected_quarantines,
        )

        if not plan.rows:
            raise GoldError(
                "No in-window evidence is available; an empty Gold snapshot is not published"
            )
        self._store.preflight(plan, initial)
        self._store.create_missing(initial)

        current = self._store.inspect(self._target)
        validate_gold_inspection(self._target, current, require_timeline=True)
        self._store.merge_timeline(plan)
        self._store.verify(plan)
        counts = Counter(row.values["evidence_type"] for row in plan.rows)
        return GoldRunResult(
            incident_id=plan.context.incident_id,
            diagnostic_cutoff_utc=plan.context.diagnostic_cutoff_utc,
            window_start_utc=plan.context.window_start_utc,
            window_end_utc=plan.context.window_end_utc,
            timeline_count=len(plan.rows),
            evidence_counts=dict(sorted(counts.items())),
            scope_service_ids=plan.context.scope_service_ids,
            missing_telemetry=plan.context.missing_telemetry,
        )


class GoldDiagnosticReader:
    """Read a bounded published snapshot with its matching telemetry gaps."""

    def __init__(
        self,
        store: GoldStore,
        target: GoldTarget = DEFAULT_GOLD_TARGET,
        expected_quarantines: Sequence[ExpectedQuarantine] = (),
    ) -> None:
        self._store = store
        self._target = target
        self._expected_quarantines = tuple(expected_quarantines)

    def query(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        *,
        window_start_utc: datetime | None = None,
        window_end_utc: datetime | None = None,
        max_rows: int = MAX_DIAGNOSTIC_ROWS,
    ) -> DiagnosticReadResult:
        self._target.validate()
        if not incident_id.strip():
            raise ValueError("incident_id must not be empty")
        if not 0 < max_rows <= MAX_DIAGNOSTIC_ROWS:
            raise ValueError(f"max_rows must be between 1 and {MAX_DIAGNOSTIC_ROWS}")
        cutoff = _utc_timestamp(diagnostic_cutoff_utc, "diagnostic_cutoff_utc")
        inspection = self._store.inspect(self._target)
        validate_gold_inspection(self._target, inspection, require_timeline=True)
        source_rows = self._store.load_context_rows(
            incident_id,
            cutoff,
            window_start_utc,
            window_end_utc,
        )
        plan = build_gold_plan(
            source_rows,
            incident_id,
            cutoff,
            window_start_utc=window_start_utc,
            window_end_utc=window_end_utc,
            target=self._target,
            expected_quarantines=self._expected_quarantines,
        )

        if not plan.rows:
            raise GoldError(
                "No published timeline evidence is available for this incident/cutoff"
            )
        self._store.preflight(plan, inspection)
        timeline_rows = self._store.query_timeline(
            incident_id,
            cutoff,
            plan.context.window_start_utc,
            plan.context.window_end_utc,
            max_rows=max_rows,
            target=self._target,
        )
        expected = {row.key: dict(row.values) for row in plan.rows}
        actual = {row.key: dict(row.values) for row in timeline_rows}
        if len(actual) != len(timeline_rows) or actual != expected:
            raise GoldConflictError(
                "The current Silver context differs from the published Gold snapshot"
            )
        return DiagnosticReadResult(plan.context, timeline_rows)


def build_gold_plan(
    silver_rows: Sequence[SilverRow],
    incident_id: str,
    diagnostic_cutoff_utc: datetime,
    *,
    window_start_utc: datetime | None = None,
    window_end_utc: datetime | None = None,
    target: GoldTarget = DEFAULT_GOLD_TARGET,
    expected_quarantines: Sequence[ExpectedQuarantine] = (),
) -> GoldPlan:
    """Build one bounded as-of timeline without synthesizing evidence rows."""
    target.validate()
    if not incident_id.strip():
        raise ValueError("incident_id must not be empty")
    cutoff = _utc_timestamp(diagnostic_cutoff_utc, "diagnostic_cutoff_utc")
    visible = _visible_rows(silver_rows, cutoff)
    incident = _select_incident(visible, incident_id)
    incident_values = incident.values
    environment_id = _required_string(incident_values, "environment_id")
    affected_service_id = _required_string(incident_values, "affected_service_id")
    incident_window_start = _timestamp(incident_values, "window_start_utc")
    incident_window_end = _timestamp(incident_values, "window_end_utc")
    if incident_window_start >= incident_window_end:
        raise GoldError("The Silver incident window is not a non-empty UTC interval")
    start, end = _requested_window(
        incident_window_start,
        incident_window_end,
        window_start_utc,
        window_end_utc,
    )

    services = tuple(
        row
        for row in visible
        if row.table_name == "service"
        and row.values.get("environment_id") == environment_id
    )
    dependencies = tuple(
        row
        for row in visible
        if row.table_name == "service_dependency"
        and row.values.get("environment_id") == environment_id
    )
    scope_services, scope_edges = _scope_services(
        services,
        dependencies,
        environment_id,
        affected_service_id,
        start,
        end,
    )
    links = tuple(
        row
        for row in visible
        if row.table_name == "incident_evidence_link"
        and row.values.get("incident_id") == incident_id
    )
    link_bases, link_rows = _evidence_links(links)

    evidence_rows: list[GoldRow] = []
    used_rows: list[SilverRow] = [incident]
    used_rows.extend(
        row
        for row in services
        if row.values.get("service_id") in scope_services
        and _interval_overlaps(row, start, end)
    )
    used_rows.extend(
        row
        for row in dependencies
        if (
            row.values.get("caller_service_id") in scope_services
            and row.values.get("dependency_service_id") in scope_services
            and _interval_overlaps(row, start, end)
        )
    )

    for table_name, evidence_type in EVIDENCE_TABLES.items():
        for row in visible:
            if row.table_name != table_name:
                continue
            values = row.values
            if table_name == "incident_event":
                if values.get("incident_id") != incident_id:
                    continue
            elif values.get("environment_id") != environment_id:
                continue

            event_time = _event_time(row)
            if not start <= event_time < end:
                continue
            service_id = _service_id(row)
            in_service_path = _evidence_in_scope(
                row,
                table_name,
                services,
                dependencies,
                environment_id,
                affected_service_id,
                scope_services,
                event_time,
            )
            source_ref = _source_ref(row)
            link_basis = link_bases.get(source_ref)
            incident_linked = link_basis is not None
            explicitly_linked = link_basis in _STRONG_LINK_BASES
            # Service/time overlap alone does not assign evidence to this incident.
            if table_name != "incident_event" and not incident_linked:
                continue
            if (
                table_name != "incident_event"
                and not in_service_path
                and not explicitly_linked
            ):
                continue

            gold_row = _gold_evidence_row(
                row,
                incident_id,
                environment_id,
                evidence_type,
                service_id,
                event_time,
                cutoff,
            )
            evidence_rows.append(gold_row)
            used_rows.append(row)
            if incident_linked:
                used_rows.extend(link_rows.get(source_ref, ()))

    evidence_rows.sort(
        key=lambda row: (
            row.values["event_time_utc"],
            row.values["evidence_type"],
            row.values["evidence_id"],
            row.values["source_version"],
        )
    )
    _check_unique_timeline_keys(evidence_rows)
    missing = _missing_telemetry(
        evidence_rows,
        scope_services,
        start,
        end,
        cutoff,
    )
    context = DiagnosticContext(
        incident_id=incident_id,
        environment_id=environment_id,
        affected_service_id=affected_service_id,
        diagnostic_cutoff_utc=cutoff,
        window_start_utc=start,
        window_end_utc=end,
        scope_service_ids=tuple(sorted(scope_services)),
        dependency_edges=tuple(sorted(scope_edges)),
        timeline_rows=tuple(evidence_rows),
        missing_telemetry=missing,
    )
    used_rows = _deduplicate_source_rows(used_rows)
    batch_ids = tuple(
        sorted({_required_string(row.values, "source_batch_id") for row in used_rows})
    )
    return GoldPlan(
        target=target,
        context=context,
        source_rows=tuple(used_rows),
        source_batch_ids=batch_ids,
        expected_quarantines=_validate_expected_quarantines(expected_quarantines),
        rows=tuple(evidence_rows),
    )


def _visible_rows(rows: Sequence[SilverRow], cutoff: datetime) -> tuple[SilverRow, ...]:
    groups: dict[tuple[str, str], dict[int, SilverRow]] = defaultdict(dict)
    for row in rows:
        available = _timestamp(row.values, "source_available_at_utc")
        if available > cutoff:
            continue
        source_name = _required_string(row.values, "source_name")
        source_record_id = _required_string(row.values, "source_record_id")
        version = _integer(row.values, "source_version")
        versions = groups[(source_name, source_record_id)]
        if version in versions:
            raise GoldConflictError("Silver returned a duplicate source key/version")
        versions[version] = row
    return tuple(
        versions[max(versions)]
        for _, versions in sorted(groups.items())
        if versions
    )



def _validate_expected_quarantines(
    expected: Sequence[ExpectedQuarantine],
) -> tuple[ExpectedQuarantine, ...]:
    """Reject duplicate expectation keys; order is the caller's, not sorted here."""
    seen: set[tuple[str, str, str]] = set()
    for item in expected:
        if not isinstance(item, ExpectedQuarantine):
            raise ValueError("expected_quarantines must contain ExpectedQuarantine values")
        key = (item.batch_id, item.source_name, item.rule_code)
        if key in seen:
            raise ValueError(f"duplicate expected quarantine for {key}")
        seen.add(key)
    return tuple(expected)


def visible_source_version(
    rows: Sequence[SilverRow],
    source_name: str,
    source_record_id: str,
    diagnostic_cutoff_utc: datetime,
) -> int | None:
    """Return the highest ``source_version`` visible at a cutoff, or ``None``.

    This is the same as-of selection ``build_gold_plan`` applies to its whole
    Silver context before evidence filtering: rows available after the cutoff
    never win, and availability exactly at the cutoff counts. It lets a caller
    prove which version a snapshot context sees without requiring the row to
    be incident-linked timeline evidence.
    """
    cutoff = _utc_timestamp(diagnostic_cutoff_utc, "diagnostic_cutoff_utc")
    for row in _visible_rows(rows, cutoff):
        if (
            row.values.get("source_name") == source_name
            and row.values.get("source_record_id") == source_record_id
        ):
            return _integer(row.values, "source_version")
    return None

def _select_incident(rows: Sequence[SilverRow], incident_id: str) -> SilverRow:
    matches = [
        row
        for row in rows
        if row.table_name == "incident" and row.values.get("incident_id") == incident_id
    ]
    if len(matches) != 1:
        raise GoldError("The incident is not uniquely available in Silver at this cutoff")
    return matches[0]


def _requested_window(
    incident_start: datetime,
    incident_end: datetime,
    requested_start: datetime | None,
    requested_end: datetime | None,
) -> tuple[datetime, datetime]:
    if (requested_start is None) != (requested_end is None):
        raise ValueError("window_start_utc and window_end_utc must be supplied together")
    if requested_start is None or requested_end is None:
        return incident_start, incident_end
    start = _utc_timestamp(requested_start, "window_start_utc")
    end = _utc_timestamp(requested_end, "window_end_utc")
    if start >= end:
        raise ValueError("The requested event window must be a non-empty half-open interval")
    if start < incident_start or end > incident_end:
        raise ValueError("The requested event window must remain inside the incident window")
    return start, end


def _scope_services(
    services: Sequence[SilverRow],
    dependencies: Sequence[SilverRow],
    environment_id: str,
    affected_service_id: str,
    start: datetime,
    end: datetime,
) -> tuple[frozenset[str], frozenset[tuple[str, str]]]:
    active_service_ids = {
        _required_string(row.values, "service_id")
        for row in services
        if _interval_overlaps(row, start, end)
    }
    if affected_service_id not in active_service_ids:
        raise GoldError("The incident's affected service is not active in its requested window")
    edges = frozenset(
        (
            _required_string(row.values, "caller_service_id"),
            _required_string(row.values, "dependency_service_id"),
        )
        for row in dependencies
        if row.values.get("environment_id") == environment_id
        and _interval_overlaps(row, start, end)
        and row.values.get("caller_service_id") in active_service_ids
        and row.values.get("dependency_service_id") in active_service_ids
    )
    adjacency: dict[str, set[str]] = defaultdict(set)
    for caller, dependency in edges:
        adjacency[caller].add(dependency)
    reachable = {affected_service_id}
    frontier = [affected_service_id]
    while frontier:
        caller = frontier.pop()
        for dependency in adjacency[caller] - reachable:
            reachable.add(dependency)
            frontier.append(dependency)
    scoped_edges = frozenset(
        (caller, dependency)
        for caller, dependency in edges
        if caller in reachable and dependency in reachable
    )
    return frozenset(reachable), scoped_edges


def _evidence_in_scope(
    row: SilverRow,
    table_name: str,
    services: Sequence[SilverRow],
    dependencies: Sequence[SilverRow],
    environment_id: str,
    affected_service_id: str,
    scope_services: frozenset[str],
    event_time: datetime,
) -> bool:
    if table_name == "incident_event":
        return True
    service_id = _service_id(row)
    if service_id is None or service_id not in scope_services:
        return False
    if not _service_active(services, environment_id, service_id, event_time):
        return False
    reachable = _reachable_at(
        services,
        dependencies,
        environment_id,
        affected_service_id,
        event_time,
    )
    if service_id not in reachable:
        return False
    dependency_service_id = row.values.get("dependency_service_id")
    if table_name != "metric_sample" or dependency_service_id is None:
        return True
    if not isinstance(dependency_service_id, str) or dependency_service_id not in reachable:
        return False
    return any(
        dependency.values.get("environment_id") == environment_id
        and dependency.values.get("caller_service_id") == service_id
        and dependency.values.get("dependency_service_id") == dependency_service_id
        and _active_at(dependency, event_time)
        for dependency in dependencies
    )


def _reachable_at(
    services: Sequence[SilverRow],
    dependencies: Sequence[SilverRow],
    environment_id: str,
    affected_service_id: str,
    at: datetime,
) -> frozenset[str]:
    active = {
        _required_string(row.values, "service_id")
        for row in services
        if row.values.get("environment_id") == environment_id and _active_at(row, at)
    }
    if affected_service_id not in active:
        return frozenset()
    adjacency: dict[str, set[str]] = defaultdict(set)
    for row in dependencies:
        caller = row.values.get("caller_service_id")
        dependency = row.values.get("dependency_service_id")
        if (
            row.values.get("environment_id") == environment_id
            and caller in active
            and dependency in active
            and _active_at(row, at)
        ):
            adjacency[_required_string(row.values, "caller_service_id")].add(
                _required_string(row.values, "dependency_service_id")
            )
    reachable = {affected_service_id}
    frontier = [affected_service_id]
    while frontier:
        caller = frontier.pop()
        for dependency in adjacency[caller] - reachable:
            reachable.add(dependency)
            frontier.append(dependency)
    return frozenset(reachable)


def _service_active(
    services: Sequence[SilverRow], environment_id: str, service_id: str, at: datetime
) -> bool:
    return any(
        row.values.get("environment_id") == environment_id
        and row.values.get("service_id") == service_id
        and _active_at(row, at)
        for row in services
    )


def _active_at(row: SilverRow, at: datetime) -> bool:
    start = _timestamp(row.values, "valid_from_utc")
    end_value = row.values.get("valid_to_utc")
    if end_value is None:
        return start <= at
    end = _timestamp(row.values, "valid_to_utc")
    return start <= at < end


def _interval_overlaps(row: SilverRow, start: datetime, end: datetime) -> bool:
    valid_from = _timestamp(row.values, "valid_from_utc")
    valid_to_value = row.values.get("valid_to_utc")
    if valid_to_value is None:
        return valid_from < end
    valid_to = _timestamp(row.values, "valid_to_utc")
    return valid_from < end and start < valid_to


def _evidence_links(
    links: Sequence[SilverRow],
) -> tuple[dict[tuple[str, str, int], str], dict[tuple[str, str, int], tuple[SilverRow, ...]]]:
    bases: dict[tuple[str, str, int], str] = {}
    source_rows: dict[tuple[str, str, int], list[SilverRow]] = defaultdict(list)
    for row in links:
        values = row.values
        source_ref = (
            _required_string(values, "evidence_source_name"),
            _required_string(values, "evidence_source_record_id"),
            _integer(values, "evidence_source_version"),
        )
        basis = _required_string(values, "link_basis")
        existing = bases.get(source_ref)
        if existing is not None and existing != basis:
            raise GoldConflictError("One evidence reference has conflicting incident link bases")
        bases[source_ref] = basis
        source_rows[source_ref].append(row)
    return bases, {key: tuple(rows) for key, rows in source_rows.items()}


def _gold_evidence_row(
    row: SilverRow,
    incident_id: str,
    environment_id: str,
    evidence_type: str,
    service_id: str | None,
    event_time: datetime,
    cutoff: datetime,
) -> GoldRow:
    values = row.values
    table_name = row.table_name
    metric_name: str | None = None
    measurement_value: Decimal | None = None
    measurement_unit: str | None = None
    if table_name == "metric_sample":
        metric_name = _required_string(values, "metric_name")
        measurement_value = _decimal(values, "measurement_value")
        measurement_unit = _required_string(values, "measurement_unit")
        summary = f"Observed {metric_name} sample"
    elif table_name == "log_event":
        summary = _required_string(values, "message")
    elif table_name == "deployment":
        state = _required_string(values, "state")
        release = _required_string(values, "release_version")
        summary = f"Deployment {release} is {state}"
    elif table_name == "trace_span":
        summary = "Trace span observed"
    elif table_name == "alert_event":
        metric_name = _optional_string(values.get("metric_name"))
        summary = f"Alert {_required_string(values, 'state')} observed"
    else:
        summary = _required_string(values, "summary")

    evidence_id = _evidence_id(row)
    return GoldRow(
        {
            "incident_id": incident_id,
            "diagnostic_cutoff_utc": cutoff,
            "evidence_type": evidence_type,
            "evidence_id": evidence_id,
            "source_version": _integer(values, "source_version"),
            "environment_id": environment_id,
            "service_id": service_id,
            "event_time_utc": event_time,
            "source_available_at_utc": _timestamp(values, "source_available_at_utc"),
            "observation_summary": summary,
            "metric_name": metric_name,
            "measurement_value": measurement_value,
            "measurement_unit": measurement_unit,
            "source_name": _required_string(values, "source_name"),
            "source_record_id": _required_string(values, "source_record_id"),
            "source_batch_id": _required_string(values, "source_batch_id"),
            "payload_sha256": _required_string(values, "payload_sha256"),
            "business_sha256": _required_string(values, "business_sha256"),
            "contract_version": _required_string(values, "contract_version"),
            "generator_version": _required_string(values, "generator_version"),
            "seed": _integer(values, "seed"),
            "ingested_at_utc": _timestamp(values, "ingested_at_utc"),
        }
    )


def _evidence_id(row: SilverRow) -> str:
    values = row.values
    if row.table_name == "trace_span":
        return json.dumps(
            [
                _required_string(values, "trace_id"),
                _required_string(values, "span_id"),
            ],
            ensure_ascii=False,
            separators=(",", ":"),
        )
    name = {
        "incident_event": "incident_event_id",
        "deployment": "deployment_id",
        "metric_sample": "metric_sample_id",
        "log_event": "log_event_id",
        "alert_event": "alert_event_id",
    }[row.table_name]
    return _required_string(values, name)


def _event_time(row: SilverRow) -> datetime:
    column = "started_at_utc" if row.table_name in {"deployment"} else "event_time_utc"
    if row.table_name == "trace_span":
        column = "started_at_utc"
    return _timestamp(row.values, column)


def _service_id(row: SilverRow) -> str | None:
    if row.table_name == "incident_event":
        return None
    return _required_string(row.values, "service_id")


def _missing_telemetry(
    rows: Sequence[GoldRow],
    scope_services: frozenset[str],
    start: datetime,
    end: datetime,
    cutoff: datetime,
) -> tuple[MissingTelemetry, ...]:
    observed: set[tuple[str, str]] = set()
    for row in rows:
        values = row.values
        evidence_type = values["evidence_type"]
        service_id = values["service_id"]
        if evidence_type in TELEMETRY_TYPES and isinstance(service_id, str):
            observed.add((service_id, evidence_type))
    return tuple(
        MissingTelemetry(service_id, evidence_type, start, end, cutoff)
        for service_id in sorted(scope_services)
        for evidence_type in TELEMETRY_TYPES
        if (service_id, evidence_type) not in observed
    )


def _check_unique_timeline_keys(rows: Sequence[GoldRow]) -> None:
    keys = [row.key for row in rows]
    if len(keys) != len(set(keys)):
        raise GoldConflictError("More than one selected source row maps to a Gold timeline key")


def _deduplicate_source_rows(rows: Sequence[SilverRow]) -> list[SilverRow]:
    selected: dict[tuple[str, str, int], SilverRow] = {}
    for row in rows:
        key = _source_ref(row)
        existing = selected.get(key)
        if existing is not None and existing.values != row.values:
            raise GoldConflictError("A selected source reference has conflicting Silver rows")
        selected[key] = row
    return list(selected.values())


def _source_ref(row: SilverRow) -> tuple[str, str, int]:
    return (
        _required_string(row.values, "source_name"),
        _required_string(row.values, "source_record_id"),
        _integer(row.values, "source_version"),
    )


def _timestamp(values: Mapping[str, object], name: str) -> datetime:
    value = values.get(name)
    if not isinstance(value, datetime):
        raise GoldError(f"{name} is not a typed Silver timestamp")
    return _utc_timestamp(value, name)


def _utc_timestamp(value: datetime, label: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{label} must include an explicit UTC offset")
    return value.astimezone(UTC)


def _required_string(values: Mapping[str, object], name: str) -> str:
    value = values.get(name)
    if not isinstance(value, str) or not value:
        raise GoldError(f"{name} is missing or invalid in Silver")
    return value


def _optional_string(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise GoldError("An optional Silver string has an invalid type")
    return value


def _integer(values: Mapping[str, object], name: str) -> int:
    value = values.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise GoldError(f"{name} is missing or invalid in Silver")
    return value


def _decimal(values: Mapping[str, object], name: str) -> Decimal:
    value = values.get(name)
    if isinstance(value, bool) or not isinstance(value, (Decimal, int, str, float)):
        raise GoldError(f"{name} is missing or invalid in Silver")
    try:
        result = Decimal(str(value))
    except InvalidOperation as error:
        raise GoldError(f"{name} is not a valid DECIMAL(20,6) value") from error
    if not result.is_finite():
        raise GoldError(f"{name} is not a finite DECIMAL(20,6) value")
    return result
