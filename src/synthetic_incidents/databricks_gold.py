"""Guarded Databricks SQL adapter for Gold diagnostic publication and reads."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

from .bronze import ColumnMetadata, TableMetadata
from .databricks_silver import DatabricksSilverStore
from .databricks_sql import SqlExecutor
from .gold import GoldError, _utc_timestamp
from .gold_contracts import (
    DEFAULT_GOLD_TARGET,
    GOLD_SCHEMA,
    GOLD_TIMELINE_SPEC,
    GoldConflictError,
    GoldGuardError,
    GoldInspection,
    GoldPlan,
    GoldRow,
    GoldTarget,
    validate_gold_inspection,
)
from .gold_sql import (
    MAX_TIMELINE_QUERY_ROWS,
    build_create_timeline_sql,
    build_incident_candidates_sql,
    build_latest_visible_source_sql,
    build_merge_timeline_sql,
    build_snapshot_query_sql_for_plan,
    build_source_batch_status_sql,
    build_alert_dependency_context_sql,
    build_quarantine_breakdown_sql,
    build_timeline_query_sql,
    _sql_string,
    _sql_timestamp,
)
from .silver import parse_offset_timestamp
from .silver_contracts import (
    DEFAULT_SILVER_TARGET,
    SILVER_TABLES_BY_NAME,
    SilverRow,
    SilverTableSpec,
    validate_silver_inspection,
)


class DatabricksGoldStore:
    """Read guarded Silver context and write only the fixed Gold timeline."""

    def __init__(self, executor: SqlExecutor) -> None:
        self._executor = executor
        self._current_user: str | None = None

    def inspect(self, target: GoldTarget) -> GoldInspection:
        target.validate()
        current_user = self._current_user
        if current_user is None:
            silver = DatabricksSilverStore(self._executor).inspect(DEFAULT_SILVER_TARGET)
            validate_silver_inspection(
                DEFAULT_SILVER_TARGET,
                silver,
                require_all_tables=True,
            )
            current_user = silver.current_user
            self._current_user = current_user
        schema_rows = self._executor.query(
            "SELECT schema_name FROM ai_incident_commander.information_schema.schemata "
            f"WHERE schema_name = '{GOLD_SCHEMA}'"
        )
        if not schema_rows:
            return GoldInspection(current_user, False, ())

        table_rows = self._executor.query(
            "SELECT table_name, table_type, data_source_format, table_owner, comment "
            "FROM ai_incident_commander.information_schema.tables "
            f"WHERE table_schema = '{GOLD_SCHEMA}' "
            f"AND table_name = '{target.timeline_table}' ORDER BY table_name"
        )
        metadata: list[TableMetadata] = []
        for row in table_rows:
            name = _optional_string(row.get("table_name"))
            if name != target.timeline_table:
                raise GoldGuardError("Gold table inventory returned an unexpected target")
            columns = self._load_table_columns(name)
            metadata.append(
                TableMetadata(
                    name=name,
                    table_type=_optional_string(row.get("table_type")) or "",
                    data_source_format=_optional_string(row.get("data_source_format")),
                    owner=_optional_string(row.get("table_owner")),
                    comment=_optional_string(row.get("comment")),
                    columns=columns,
                )
            )
        return GoldInspection(current_user, True, tuple(metadata))

    def load_context_rows(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime | None,
        window_end_utc: datetime | None,
    ) -> tuple[SilverRow, ...]:
        cutoff = _utc_timestamp(diagnostic_cutoff_utc, "diagnostic_cutoff_utc")
        incident_candidates = self._load_query_rows(
            "incident",
            build_incident_candidates_sql(incident_id, cutoff),
        )
        incident = _select_incident(incident_candidates, incident_id, cutoff)
        environment_id = _required_string(
            incident.values.get("environment_id"), "environment_id"
        )
        incident_start = _timestamp(incident.values, "window_start_utc")
        incident_end = _timestamp(incident.values, "window_end_utc")
        start, end = _resolve_window(
            incident_start,
            incident_end,
            window_start_utc,
            window_end_utc,
        )

        context_rows: list[SilverRow] = list(incident_candidates)
        interval = (
            f"valid_from_utc < {_sql_timestamp(end)} "
            f"AND (valid_to_utc IS NULL OR valid_to_utc > {_sql_timestamp(start)})"
        )
        context_rows.extend(
            self._load_visible_source(
                "service",
                cutoff,
                f"environment_id = {_sql_string(environment_id)} AND {interval}",
            )
        )
        context_rows.extend(
            self._load_visible_source(
                "service_dependency",
                cutoff,
                f"environment_id = {_sql_string(environment_id)} AND {interval}",
            )
        )

        evidence_predicates = {
            "deployment": (
                f"environment_id = {_sql_string(environment_id)} "
                f"AND started_at_utc >= {_sql_timestamp(start)} "
                f"AND started_at_utc < {_sql_timestamp(end)}"
            ),
            "metric_sample": _event_predicate(environment_id, start, end),
            "log_event": _event_predicate(environment_id, start, end),
            "trace_span": _event_predicate(environment_id, start, end),
            "alert_event": _event_predicate(environment_id, start, end),
            "incident_event": (
                f"incident_id = {_sql_string(incident_id)} "
                f"AND event_time_utc >= {_sql_timestamp(start)} "
                f"AND event_time_utc < {_sql_timestamp(end)}"
            ),
            "incident_evidence_link": f"incident_id = {_sql_string(incident_id)}",
        }
        for table_name, predicate in evidence_predicates.items():
            context_rows.extend(self._load_visible_source(table_name, cutoff, predicate))
        return tuple(context_rows)

    def preflight(self, plan: GoldPlan, inspection: GoldInspection) -> None:
        existing = validate_gold_inspection(plan.target, inspection)
        if plan.source_batch_ids:
            statuses = self._executor.query(build_source_batch_status_sql(plan.source_batch_ids))
            if not statuses:
                raise GoldGuardError("No Bronze manifests resolve the selected Gold source batches")
            status_by_source: dict[tuple[str, str], str] = {}
            quarantined_by_source: dict[tuple[str, str], object] = {}
            for row in statuses:
                key = (
                    _required_string(row.get("batch_id"), "batch_id"),
                    _required_string(row.get("source_name"), "source_name"),
                )
                if key in status_by_source:
                    raise GoldConflictError("A Bronze batch has duplicate source manifests")
                status_by_source[key] = _required_string(row.get("status"), "status")
                # Only a PARTIAL source needs its quarantine count; complete
                # sources keep the historical status-only rule, so older
                # status rows without the count remain readable.
                quarantined_by_source[key] = row.get("quarantined_count")
            expected_sources = {
                (
                    _required_string(
                        source.values.get("source_batch_id"), "source_batch_id"
                    ),
                    _required_string(source.values.get("source_name"), "source_name"),
                )
                for source in plan.source_rows
            }
            for key in expected_sources:
                status = status_by_source.get(key)
                if status is None:
                    raise GoldGuardError(
                        f"No Bronze manifest resolves selected source {key[1]} in batch {key[0]}"
                    )
                if status == "SILVER_COMPLETE":
                    continue
                if status == "PARTIAL" and self._matches_expected_quarantine(
                    plan, key, quarantined_by_source.get(key)
                ):
                    continue
                raise GoldGuardError(
                    f"Gold cannot use source {key[1]} in batch {key[0]} in state {status}"
                )

        if GOLD_TIMELINE_SPEC.name not in existing:
            return
        existing_rows = self._executor.query(build_snapshot_query_sql_for_plan(plan))
        current = tuple(_gold_row(row) for row in existing_rows)
        if current and _row_signature(current) != _row_signature(plan.rows):
            raise GoldConflictError(
                "The incident/cutoff snapshot already exists with different evidence; it is immutable"
            )

    def _matches_expected_quarantine(
        self,
        plan: GoldPlan,
        key: tuple[str, str],
        quarantined_count_raw: object,
    ) -> bool:
        """Verify a PARTIAL source against the plan's exact expectation.

        The manifest quarantine count and the ``quarantine_record`` breakdown
        must both equal the expectation for this ``(batch_id, source_name)``;
        any missing, extra, or different rule row keeps the strict rejection.
        """
        batch_id, source_name = key
        expected = {
            (item.source_name, item.rule_code): item.count
            for item in plan.expected_quarantines
            if item.batch_id == batch_id and item.source_name == source_name
        }
        if not expected:
            return False
        try:
            manifest_count = _integer(quarantined_count_raw, "quarantined_count")
        except GoldError:
            return False
        if manifest_count != sum(expected.values()):
            return False
        rows = self._executor.query(build_quarantine_breakdown_sql(batch_id, source_name))
        actual: dict[tuple[str, str], int] = {}
        for row in rows:
            breakdown_key = (
                _required_string(row.get("source_name"), "source_name"),
                _required_string(row.get("rule_code"), "rule_code"),
            )
            if breakdown_key in actual:
                raise GoldConflictError("Quarantine breakdown returned a duplicate rule row")
            actual[breakdown_key] = _integer(row.get("quarantine_count"), "quarantine_count")
        return actual == expected

    def create_missing(self, inspection: GoldInspection) -> None:
        existing = validate_gold_inspection(DEFAULT_GOLD_TARGET, inspection)
        if GOLD_TIMELINE_SPEC.name not in existing:
            self._executor.execute(build_create_timeline_sql(DEFAULT_GOLD_TARGET))

    def merge_timeline(self, plan: GoldPlan) -> None:
        if plan.rows:
            self._executor.execute(build_merge_timeline_sql(plan))

    def verify(self, plan: GoldPlan) -> None:
        actual = tuple(
            _gold_row(row)
            for row in self._executor.query(build_snapshot_query_sql_for_plan(plan))
        )
        if _row_signature(actual) != _row_signature(plan.rows):
            raise GoldConflictError("Gold timeline read-back does not match the planned snapshot")

    def query_timeline(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime,
        window_end_utc: datetime,
        *,
        max_rows: int = MAX_TIMELINE_QUERY_ROWS,
        target: GoldTarget = DEFAULT_GOLD_TARGET,
    ) -> tuple[GoldRow, ...]:
        """Read one incident/cutoff inside its stored window with a hard row bound."""
        target.validate()
        cutoff = _utc_timestamp(diagnostic_cutoff_utc, "diagnostic_cutoff_utc")
        initial = self.inspect(target)
        validate_gold_inspection(target, initial, require_timeline=True)
        candidates = self._load_query_rows(
            "incident",
            build_incident_candidates_sql(incident_id, cutoff),
        )
        incident = _select_incident(candidates, incident_id, cutoff)
        _resolve_window(
            _timestamp(incident.values, "window_start_utc"),
            _timestamp(incident.values, "window_end_utc"),
            window_start_utc,
            window_end_utc,
        )
        start = _utc_timestamp(window_start_utc, "window_start_utc")
        end = _utc_timestamp(window_end_utc, "window_end_utc")
        if start >= end:
            raise ValueError("The requested event window must be a non-empty half-open interval")
        statement = build_timeline_query_sql(
            incident_id,
            cutoff,
            start,
            end,
            target=target,
            max_rows=max_rows,
        )
        rows = self._executor.query(statement)
        if len(rows) > max_rows:
            raise GoldError(
                f"Timeline query exceeded its {max_rows}-row bound; narrow the incident window"
            )
        counts = [_integer(row.get("_matching_row_count"), "_matching_row_count") for row in rows]
        if counts and counts[0] > max_rows:
            raise GoldError(
                f"Timeline query exceeded its {max_rows}-row bound; narrow the incident window"
            )
        return tuple(_gold_row(row) for row in rows)

    def query_alert_dependency_context(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime,
        window_end_utc: datetime,
        alert_event_id: str,
        *,
        max_rows: int = 1000,
        target: GoldTarget = DEFAULT_GOLD_TARGET,
    ) -> tuple[dict[str, object], ...]:
        """Read a bounded alert/service/dependency/metric context without cross-type fan-out."""
        target.validate()
        if not alert_event_id.strip():
            raise ValueError("alert_event_id must not be empty")
        cutoff = _utc_timestamp(diagnostic_cutoff_utc, "diagnostic_cutoff_utc")
        inspection = self.inspect(target)
        validate_gold_inspection(target, inspection, require_timeline=True)
        incident_rows = self._load_query_rows(
            "incident",
            build_incident_candidates_sql(incident_id, cutoff),
        )
        incident = _select_incident(incident_rows, incident_id, cutoff)
        start, end = _resolve_window(
            _timestamp(incident.values, "window_start_utc"),
            _timestamp(incident.values, "window_end_utc"),
            window_start_utc,
            window_end_utc,
        )
        statement = build_alert_dependency_context_sql(
            incident_id,
            cutoff,
            start,
            end,
            alert_event_id=alert_event_id,
            target=target,
            max_rows=max_rows,
        )
        rows = self._executor.query(statement)
        if len(rows) > max_rows:
            raise GoldError(
                f"Alert context query exceeded its {max_rows}-row bound; narrow the window"
            )
        counts = [_integer(row.get("_matching_row_count"), "_matching_row_count") for row in rows]
        if counts and counts[0] > max_rows:
            raise GoldError(
                f"Alert context query exceeded its {max_rows}-row bound; narrow the window"
            )
        return tuple(
            {name: value for name, value in row.items() if name != "_matching_row_count"}
            for row in rows
        )

    def _load_visible_source(
        self,
        table_name: str,
        cutoff: datetime,
        candidate_predicate: str,
    ) -> tuple[SilverRow, ...]:
        statement = build_latest_visible_source_sql(
            table_name,
            cutoff,
            candidate_predicate,
        )
        return self._load_query_rows(table_name, statement)

    def _load_query_rows(self, table_name: str, statement: str) -> tuple[SilverRow, ...]:
        spec = SILVER_TABLES_BY_NAME[table_name]
        rows = self._executor.query(statement)
        return tuple(_silver_row(spec, row) for row in rows)

    def _load_table_columns(self, table_name: str) -> tuple[ColumnMetadata, ...]:
        raw_columns = self._executor.query(
            "SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale "
            "FROM ai_incident_commander.information_schema.columns "
            f"WHERE table_schema = '{GOLD_SCHEMA}' AND table_name = '{table_name}' "
            "ORDER BY ordinal_position"
        )
        columns: list[ColumnMetadata] = []
        for column in raw_columns:
            name = _optional_string(column.get("column_name"))
            data_type = _optional_string(column.get("data_type"))
            nullable = _optional_string(column.get("is_nullable"))
            if name is None or data_type is None or nullable is None:
                raise GoldGuardError(f"{table_name} column metadata is incomplete")
            if nullable.upper() not in {"YES", "NO"}:
                raise GoldGuardError(f"{table_name}.{name} column nullability is unknown")
            if data_type.upper() == "DECIMAL":
                precision = _integer(column.get("numeric_precision"), "numeric_precision")
                scale = _integer(column.get("numeric_scale"), "numeric_scale")
                data_type = f"DECIMAL({precision},{scale})"
            columns.append(ColumnMetadata(name, data_type, nullable.upper() == "YES"))
        return tuple(columns)


def _event_predicate(environment_id: str, start: datetime, end: datetime) -> str:
    return (
        f"environment_id = {_sql_string(environment_id)} "
        f"AND event_time_utc >= {_sql_timestamp(start)} "
        f"AND event_time_utc < {_sql_timestamp(end)}"
    )


def _select_incident(
    rows: Sequence[SilverRow], incident_id: str, cutoff: datetime
) -> SilverRow:
    latest: dict[tuple[str, str], SilverRow] = {}
    for row in rows:
        available = _timestamp(row.values, "source_available_at_utc")
        if available > cutoff:
            continue
        if row.values.get("incident_id") != incident_id:
            continue
        key = (
            _required_string(row.values.get("source_name"), "source_name"),
            _required_string(row.values.get("source_record_id"), "source_record_id"),
        )
        current = latest.get(key)
        version = _integer(row.values.get("source_version"), "source_version")
        if current is None or version > _integer(
            current.values.get("source_version"), "source_version"
        ):
            latest[key] = row
        elif version == _integer(current.values.get("source_version"), "source_version"):
            raise GoldConflictError("Silver returned a duplicate incident source key/version")
    if len(latest) != 1:
        raise GoldError("The incident is not uniquely available in Silver at this cutoff")
    return next(iter(latest.values()))


def _resolve_window(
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


def _silver_row(spec: SilverTableSpec, row: Mapping[str, object]) -> SilverRow:
    values: dict[str, object] = {}
    for column in spec.columns:
        raw = row.get(column.name)
        if raw is None:
            values[column.name] = None
        elif column.data_type == "TIMESTAMP":
            values[column.name] = _timestamp_value(raw, f"{spec.name}.{column.name}")
        elif column.data_type.startswith("DECIMAL"):
            values[column.name] = _decimal(raw, f"{spec.name}.{column.name}")
        elif column.data_type in {"INT", "BIGINT"}:
            parsed = _integer(raw, f"{spec.name}.{column.name}")
            values[column.name] = parsed
        elif column.data_type == "STRING":
            if not isinstance(raw, str):
                raise GoldError(f"{spec.name}.{column.name} returned an invalid string")
            values[column.name] = raw
        else:
            raise GoldGuardError(f"Unsupported Silver column type {column.data_type}")
    return SilverRow(spec.name, values)


def _gold_row(row: Mapping[str, object]) -> GoldRow:
    values: dict[str, object] = {}
    for column in GOLD_TIMELINE_SPEC.columns:
        raw = row.get(column.name)
        if raw is None:
            values[column.name] = None
        elif column.data_type == "TIMESTAMP":
            values[column.name] = _timestamp_value(raw, f"Gold.{column.name}")
        elif column.data_type.startswith("DECIMAL"):
            values[column.name] = _decimal(raw, f"Gold.{column.name}")
        elif column.data_type in {"INT", "BIGINT"}:
            values[column.name] = _integer(raw, f"Gold.{column.name}")
        elif column.data_type == "STRING":
            if not isinstance(raw, str):
                raise GoldError(f"Gold.{column.name} returned an invalid string")
            values[column.name] = raw
        else:
            raise GoldGuardError(f"Unsupported Gold column type {column.data_type}")
    return GoldRow(values)


def _row_signature(rows: Sequence[GoldRow]) -> tuple[tuple[object, ...], ...]:
    names = tuple(column.name for column in GOLD_TIMELINE_SPEC.columns)
    return tuple(
        sorted(
            (tuple(row.values[name] for name in names) for row in rows),
            key=repr,
        )
    )


def _timestamp_value(value: object, label: str) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise GoldError(f"{label} returned a timezone-naive timestamp")
        return value.astimezone(UTC)
    if isinstance(value, str):
        try:
            return parse_offset_timestamp(value, label)
        except ValueError as error:
            raise GoldError(f"{label} returned an invalid timestamp") from error
    raise GoldError(f"{label} returned an invalid timestamp")


def _timestamp(values: Mapping[str, object], name: str) -> datetime:
    value = values.get(name)
    if not isinstance(value, datetime):
        raise GoldError(f"{name} is not a typed Silver timestamp")
    return _utc_timestamp(value, name)


def _decimal(value: object, label: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise GoldError(f"{label} returned an invalid decimal")
    try:
        parsed = Decimal(str(value))
    except InvalidOperation as error:
        raise GoldError(f"{label} returned an invalid decimal") from error
    if not parsed.is_finite():
        raise GoldError(f"{label} returned a non-finite decimal")
    return parsed


def _integer(value: object, label: str) -> int:
    if isinstance(value, bool):
        raise GoldError(f"{label} returned an invalid integer")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError as error:
            raise GoldError(f"{label} returned an invalid integer") from error
    raise GoldError(f"{label} returned an invalid integer")


def _required_string(value: object, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise GoldError(f"{label} is missing or invalid")
    return value


def _optional_string(value: object) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) else None
