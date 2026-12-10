"""Guarded Gold SQL rendering and bounded diagnostic read queries."""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import Decimal

from .bronze import sql_select_relation
from .gold_contracts import (
    DEFAULT_GOLD_TARGET,
    GOLD_TIMELINE_SPEC,
    MAX_DIAGNOSTIC_ROWS,
    MAX_STATEMENT_BYTES,
    GoldColumn,
    GoldError,
    GoldGuardError,
    GoldPlan,
    GoldTarget,
)
from .serialization import format_utc
from .silver_contracts import DEFAULT_SILVER_TARGET, SILVER_TABLES_BY_NAME

MAX_TIMELINE_QUERY_ROWS = MAX_DIAGNOSTIC_ROWS


def _sql_string(value: str) -> str:
    encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
    return f"decode(unbase64('{encoded}'), 'UTF-8')"


def _sql_timestamp(value: datetime) -> str:
    return "TIMESTAMP '" + format_utc(value) + "'"


def _sql_value(value: object, column: GoldColumn) -> str:
    if value is None:
        return f"CAST(NULL AS {column.data_type})"
    if isinstance(value, str):
        return _sql_string(value)
    if isinstance(value, datetime):
        return _sql_timestamp(value)
    if isinstance(value, Decimal):
        return f"CAST('{format(value, '.6f')}' AS DECIMAL(20,6))"
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    raise GoldError(f"Cannot encode Gold value for {column.name}")


def _sql_relation(
    rows: Sequence[Mapping[str, object]], columns: Sequence[GoldColumn]
) -> str:
    if not rows:
        raise ValueError("A SQL relation requires at least one Gold row")
    expressions = [
        tuple(_sql_value(row[column.name], column) for column in columns)
        for row in rows
    ]
    return sql_select_relation(expressions, tuple(column.name for column in columns))


def build_create_timeline_sql(target: GoldTarget = DEFAULT_GOLD_TARGET) -> str:
    target.validate()
    definitions = ",\n  ".join(
        f"{column.name} {column.data_type}{'' if column.nullable else ' NOT NULL'}"
        for column in GOLD_TIMELINE_SPEC.columns
    )
    return (
        f"CREATE TABLE {target.table_fqn()} (\n  {definitions}\n) USING DELTA "
        f"COMMENT '{GOLD_TIMELINE_SPEC.owner_comment}'"
    )


def build_merge_timeline_sql(
    plan: GoldPlan,
) -> str:
    """Build an insert-only merge that never updates published cutoff snapshots."""
    plan.target.validate()
    if not plan.rows:
        raise ValueError("Cannot render an empty Gold timeline merge")
    relation = _sql_relation(
        [row.values for row in plan.rows],
        GOLD_TIMELINE_SPEC.columns,
    )
    key = GOLD_TIMELINE_SPEC.business_key
    condition = " AND ".join(f"target.{name} = incoming.{name}" for name in key)
    names = ", ".join(column.name for column in GOLD_TIMELINE_SPEC.columns)
    values = ", ".join(f"incoming.{column.name}" for column in GOLD_TIMELINE_SPEC.columns)
    sql = (
        f"MERGE INTO {plan.target.table_fqn()} AS target\n"
        f"USING {relation} AS incoming\n"
        f"ON {condition}\n"
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )
    if len(sql.encode("utf-8")) > MAX_STATEMENT_BYTES:
        raise GoldError("Generated Gold SQL exceeds the Statement API limit; no write was attempted")
    return sql


def build_snapshot_query_sql(
    incident_id: str,
    diagnostic_cutoff_utc: datetime,
    target: GoldTarget = DEFAULT_GOLD_TARGET,
) -> str:
    target.validate()
    return (
        f"SELECT {', '.join(column.name for column in GOLD_TIMELINE_SPEC.columns)} "
        f"FROM {target.table_fqn()} "
        f"WHERE incident_id = {_sql_string(incident_id)} "
        f"AND diagnostic_cutoff_utc = {_sql_timestamp(diagnostic_cutoff_utc)} "
        "ORDER BY event_time_utc, evidence_type, evidence_id, source_version"
    )


def build_timeline_query_sql(
    incident_id: str,
    diagnostic_cutoff_utc: datetime,
    window_start_utc: datetime,
    window_end_utc: datetime,
    *,
    target: GoldTarget = DEFAULT_GOLD_TARGET,
    max_rows: int = MAX_TIMELINE_QUERY_ROWS,
) -> str:
    """Query one incident/cutoff and a half-open event-time window only."""
    target.validate()
    if not 0 < max_rows <= MAX_DIAGNOSTIC_ROWS:
        raise ValueError(f"max_rows must be between 1 and {MAX_DIAGNOSTIC_ROWS}")
    columns = ", ".join(f"t.{column.name}" for column in GOLD_TIMELINE_SPEC.columns)
    return (
        "WITH visible_timeline AS (\n"
        f"  SELECT {columns},\n"
        "         COUNT(*) OVER () AS _matching_row_count\n"
        f"  FROM {target.table_fqn()} AS t\n"
        f"  WHERE t.incident_id = {_sql_string(incident_id)}\n"
        f"    AND t.diagnostic_cutoff_utc = {_sql_timestamp(diagnostic_cutoff_utc)}\n"
        f"    AND t.source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}\n"
        f"    AND t.event_time_utc >= {_sql_timestamp(window_start_utc)}\n"
        f"    AND t.event_time_utc < {_sql_timestamp(window_end_utc)}\n"
        ")\n"
        f"SELECT * FROM visible_timeline ORDER BY event_time_utc, evidence_type, evidence_id, "
        f"source_version LIMIT {max_rows + 1}"
    )


def build_alert_dependency_context_sql(
    incident_id: str,
    diagnostic_cutoff_utc: datetime,
    window_start_utc: datetime,
    window_end_utc: datetime,
    *,
    alert_event_id: str | None = None,
    target: GoldTarget = DEFAULT_GOLD_TARGET,
    max_rows: int = 1000,
) -> str:
    """Read one alert-to-service/dependency path with one row per dependency metric."""
    target.validate()

    if not 0 < max_rows <= MAX_DIAGNOSTIC_ROWS:
        raise ValueError(f"max_rows must be between 1 and {MAX_DIAGNOSTIC_ROWS}")
    alert_event_filter = (
        "" if alert_event_id is None else (
            f" AND a.evidence_id = {_sql_string(alert_event_id)}"
        )
    )
    incident = DEFAULT_SILVER_TARGET.table_fqn("incident")
    service = DEFAULT_SILVER_TARGET.table_fqn("service")
    dependency = DEFAULT_SILVER_TARGET.table_fqn("service_dependency")
    timeline = target.table_fqn()
    return f"""WITH incident_candidates AS (
  SELECT i.*,
         ROW_NUMBER() OVER (
           PARTITION BY i.source_name, i.source_record_id
           ORDER BY i.source_version DESC
         ) AS version_rank
  FROM {incident} AS i
  WHERE i.incident_id = {_sql_string(incident_id)}
    AND i.source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}
),
selected_incident AS (
  SELECT incident_id, environment_id
  FROM incident_candidates
  WHERE version_rank = 1
),
service_candidates AS (
  SELECT s.*,
         ROW_NUMBER() OVER (
           PARTITION BY s.source_name, s.source_record_id
           ORDER BY s.source_version DESC
         ) AS version_rank
  FROM {service} AS s
  JOIN selected_incident AS i ON i.environment_id = s.environment_id
  WHERE s.source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}
),
visible_service AS (
  SELECT * FROM service_candidates WHERE version_rank = 1
),
dependency_candidates AS (
  SELECT d.*,
         ROW_NUMBER() OVER (
           PARTITION BY d.source_name, d.source_record_id
           ORDER BY d.source_version DESC
         ) AS version_rank
  FROM {dependency} AS d
  JOIN selected_incident AS i ON i.environment_id = d.environment_id
  WHERE d.source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}
),
visible_dependency AS (
  SELECT * FROM dependency_candidates WHERE version_rank = 1
),
visible_alert AS (
  SELECT a.*,
         ROW_NUMBER() OVER (
           PARTITION BY a.incident_id, a.diagnostic_cutoff_utc,
                        a.evidence_type, a.evidence_id
           ORDER BY a.source_version DESC
         ) AS version_rank
  FROM {timeline} AS a
  JOIN selected_incident AS i ON i.incident_id = a.incident_id
  WHERE a.evidence_type = 'ALERT_EVENT'
    {alert_event_filter}
    AND a.diagnostic_cutoff_utc = {_sql_timestamp(diagnostic_cutoff_utc)}
    AND a.source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}
    AND a.event_time_utc >= {_sql_timestamp(window_start_utc)}
    AND a.event_time_utc < {_sql_timestamp(window_end_utc)}
),
visible_metric AS (
  SELECT m.*,
         ROW_NUMBER() OVER (
           PARTITION BY m.incident_id, m.diagnostic_cutoff_utc,
                        m.evidence_type, m.evidence_id
           ORDER BY m.source_version DESC
         ) AS version_rank
  FROM {timeline} AS m
  JOIN selected_incident AS i ON i.incident_id = m.incident_id
  WHERE m.evidence_type = 'METRIC'
    AND m.diagnostic_cutoff_utc = {_sql_timestamp(diagnostic_cutoff_utc)}
    AND m.source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}
    AND m.event_time_utc >= {_sql_timestamp(window_start_utc)}
    AND m.event_time_utc < {_sql_timestamp(window_end_utc)}
)
SELECT COUNT(*) OVER () AS _matching_row_count,
       a.incident_id,
       a.evidence_id AS alert_event_id,
       a.event_time_utc AS alert_time_utc,
       s.service_id,
       s.service_name,
       d.dependency_service_id,
       m.evidence_id AS metric_sample_id,
       m.metric_name,
       m.measurement_value,
       m.measurement_unit,
       m.event_time_utc AS metric_time_utc,
       m.source_name AS metric_source_name,
       m.source_record_id AS metric_source_record_id,
       m.source_version AS metric_source_version,
       m.source_batch_id AS metric_source_batch_id,
       m.payload_sha256 AS metric_payload_sha256
FROM visible_alert AS a
JOIN visible_service AS s
  ON s.version_rank = 1
 AND s.environment_id = a.environment_id
 AND s.service_id = a.service_id
 AND a.event_time_utc >= s.valid_from_utc
 AND (s.valid_to_utc IS NULL OR a.event_time_utc < s.valid_to_utc)
LEFT JOIN visible_dependency AS d
  ON d.version_rank = 1
 AND d.environment_id = s.environment_id
 AND d.caller_service_id = s.service_id
 AND a.event_time_utc >= d.valid_from_utc
 AND (d.valid_to_utc IS NULL OR a.event_time_utc < d.valid_to_utc)
LEFT JOIN visible_metric AS m
  ON m.version_rank = 1
 AND m.environment_id = s.environment_id
 AND m.service_id = COALESCE(d.dependency_service_id, s.service_id)
 AND m.event_time_utc >= {_sql_timestamp(window_start_utc)}
 AND m.event_time_utc < {_sql_timestamp(window_end_utc)}
WHERE a.version_rank = 1
ORDER BY a.event_time_utc, d.dependency_service_id, m.event_time_utc, m.evidence_id
LIMIT {max_rows + 1}"""


def build_latest_visible_source_sql(
    table_name: str,
    diagnostic_cutoff_utc: datetime,
    candidate_predicate: str,
) -> str:
    """Select latest available versions for candidates found in a bounded interval."""
    if table_name not in SILVER_TABLES_BY_NAME:
        raise GoldGuardError("The Silver source table is not an approved contract table")
    spec = SILVER_TABLES_BY_NAME[table_name]
    fqn = DEFAULT_SILVER_TARGET.table_fqn(table_name)
    columns = ", ".join(f"source.{column.name}" for column in spec.columns)
    return (
        "WITH candidate_keys AS (\n"
        "  SELECT DISTINCT source_name, source_record_id\n"
        f"  FROM {fqn}\n"
        f"  WHERE source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}\n"
        f"    AND ({candidate_predicate})\n"
        "), ranked_visible AS (\n"
        "  SELECT "
        f"{columns},\n"
        "         ROW_NUMBER() OVER (\n"
        "           PARTITION BY source.source_name, source.source_record_id\n"
        "           ORDER BY source.source_version DESC\n"
        "         ) AS _gold_version_rank\n"
        f"  FROM {fqn} AS source\n"
        "  JOIN candidate_keys AS candidate\n"
        "    ON source.source_name = candidate.source_name\n"
        "   AND source.source_record_id = candidate.source_record_id\n"
        f"  WHERE source.source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}\n"
        ")\n"
        "SELECT "
        + ", ".join(f"{column.name}" for column in spec.columns)
        + " FROM ranked_visible WHERE _gold_version_rank = 1"
    )


def build_incident_candidates_sql(
    incident_id: str,
    diagnostic_cutoff_utc: datetime,
) -> str:
    spec = SILVER_TABLES_BY_NAME["incident"]
    fqn = DEFAULT_SILVER_TARGET.table_fqn("incident")
    columns = ", ".join(column.name for column in spec.columns)
    return (
        f"SELECT {columns} FROM {fqn} "
        f"WHERE incident_id = {_sql_string(incident_id)} "
        f"AND source_available_at_utc <= {_sql_timestamp(diagnostic_cutoff_utc)}"
    )


def build_source_batch_status_sql(batch_ids: Sequence[str]) -> str:
    if not batch_ids:
        raise ValueError("A batch status query requires at least one batch ID")
    relation = sql_select_relation(
        [(_sql_string(batch_id),) for batch_id in sorted(set(batch_ids))],
        ("batch_id",),
    )
    return (
        "SELECT manifest.batch_id, manifest.source_name, manifest.status, "
        "manifest.quarantined_count "
        "FROM ai_incident_commander.bronze_layer.ingest_batch AS manifest "
        f"JOIN ({relation}) AS selected ON selected.batch_id = manifest.batch_id "
        "ORDER BY manifest.batch_id, manifest.source_name"
    )


def build_quarantine_breakdown_sql(batch_id: str, source_name: str) -> str:
    """Aggregate stored quarantine rows for one batch/source pair.

    The Gold preflight uses this only to verify an explicitly expected
    ``PARTIAL`` breakdown; counts come from ``quarantine_record`` itself, never
    from the caller's expectation.
    """
    fqn = DEFAULT_SILVER_TARGET.table_fqn("quarantine_record")
    return (
        "SELECT source_name, rule_code, COUNT(*) AS quarantine_count "
        f"FROM {fqn} "
        f"WHERE source_batch_id = {_sql_string(batch_id)} "
        f"AND source_name = {_sql_string(source_name)} "
        "GROUP BY source_name, rule_code "
        "ORDER BY source_name, rule_code"
    )


def build_snapshot_query_sql_for_plan(plan: GoldPlan) -> str:
    return build_snapshot_query_sql(
        plan.context.incident_id,
        plan.context.diagnostic_cutoff_utc,
        plan.target,
    )
