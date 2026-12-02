"""Deterministic SQL rendering for guarded Silver writes."""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import Decimal

from .bronze import sql_select_relation
from .serialization import format_utc
from .silver_contracts import (
    MAX_STATEMENT_BYTES,
    QUARANTINE_SPEC,
    QUARANTINE_TABLE,
    SILVER_TABLES_BY_NAME,
    SILVER_TABLE_SPECS,
    QuarantineRow,
    SilverColumn,
    SilverError,
    SilverGuardError,
    SilverPlan,
    SilverRow,
    SilverTableSpec,
    SilverTarget,
)

def _sql_string(value: str) -> str:
    encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
    return f"decode(unbase64('{encoded}'), 'UTF-8')"


def _sql_value(value: object, column: SilverColumn) -> str:
    if value is None:
        return f"CAST(NULL AS {column.data_type})"
    if isinstance(value, str):
        return _sql_string(value)
    if isinstance(value, datetime):
        return "TIMESTAMP '" + format_utc(value) + "'"
    if isinstance(value, Decimal):
        return f"CAST('{format(value, '.6f')}' AS DECIMAL(20,6))"
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    raise SilverError(f"Cannot encode Silver value for {column.name}")


def _sql_relation(rows: Sequence[Mapping[str, object]], columns: Sequence[SilverColumn]) -> str:
    if not rows:
        raise ValueError("A SQL relation requires at least one Silver row")
    expressions = [
        tuple(_sql_value(row[column.name], column) for column in columns)
        for row in rows
    ]
    return sql_select_relation(expressions, tuple(column.name for column in columns))

def build_quarantine_lookup_relation(rows: Sequence[QuarantineRow]) -> str:
    """Render full quarantine metadata for preflight conflict checks."""
    if not rows:
        raise ValueError("Cannot render an empty quarantine lookup")
    columns = tuple(
        column
        for column in QUARANTINE_SPEC.columns
        if column.name != "quarantined_at_utc"
    )
    relation = _sql_relation([row.values() for row in rows], columns)
    if len(relation.encode("utf-8")) > MAX_STATEMENT_BYTES - 4096:
        raise SilverError("Generated quarantine lookup exceeds the Statement API limit")
    return relation



def build_merge_sql(
    spec: SilverTableSpec,
    target: SilverTarget,
    rows: Sequence[SilverRow],
) -> str:
    """Build insert-only MERGE SQL keyed by the contract business key and version."""
    target.validate()
    if spec not in SILVER_TABLE_SPECS or not rows:
        raise SilverGuardError("Cannot merge an empty or unapproved Silver table")
    projected = [row.values for row in rows]
    relation = _sql_relation(projected, spec.columns)
    key_columns = spec.business_key + ("source_version",)
    condition = " AND ".join(f"target.{name} = incoming.{name}" for name in key_columns)
    column_names = tuple(column.name for column in spec.columns)
    names = ", ".join(column_names)
    values = ", ".join(f"incoming.{name}" for name in column_names)
    sql = (
        f"MERGE INTO {target.table_fqn(spec.name)} AS target\n"
        f"USING {relation} AS incoming\n"
        f"ON {condition}\n"
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )
    if len(sql.encode("utf-8")) > MAX_STATEMENT_BYTES:
        raise SilverError("Generated Silver SQL exceeds the Statement API limit; no write was attempted")
    return sql


def build_quarantine_merge_sql(
    target: SilverTarget,
    rows: Sequence[QuarantineRow],
) -> str:
    """Build an idempotent insert-only merge for quarantined source keys and rules."""
    target.validate()
    if not rows:
        raise ValueError("Cannot merge an empty quarantine set")
    columns = tuple(column for column in QUARANTINE_SPEC.columns if column.name != "quarantined_at_utc")
    relation = _sql_relation([row.values() for row in rows], columns)
    key_names = QUARANTINE_SPEC.business_key
    condition = " AND ".join(f"target.{name} = incoming.{name}" for name in key_names)
    all_names = tuple(column.name for column in QUARANTINE_SPEC.columns)
    insert_names = ", ".join(all_names)
    insert_values = ", ".join(
        "CURRENT_TIMESTAMP()" if name == "quarantined_at_utc" else f"incoming.{name}"
        for name in all_names
    )
    sql = (
        f"MERGE INTO {target.table_fqn(QUARANTINE_TABLE)} AS target\n"
        f"USING {relation} AS incoming\n"
        f"ON {condition}\n"
        f"WHEN NOT MATCHED THEN INSERT ({insert_names}) VALUES ({insert_values})"
    )
    if len(sql.encode("utf-8")) > MAX_STATEMENT_BYTES:
        raise SilverError("Generated quarantine SQL exceeds the Statement API limit; no write was attempted")
    return sql


def build_status_merge_sql(plan: SilverPlan) -> str:
    """Render per-source status and quarantine counts for the selected batch only."""
    if not plan.received_by_source:
        raise SilverError("A Silver status update requires at least one source")
    rows: list[tuple[str, ...]] = []
    for source_name, _ in sorted(plan.received_by_source.items()):
        quarantined = plan.quarantined_by_source.get(source_name, 0)
        status = "PARTIAL" if quarantined else "SILVER_COMPLETE"
        rows.append(
            (
                _sql_string(source_name),
                str(quarantined),
                _sql_string(status),
            )
        )
    relation = sql_select_relation(rows, ("source_name", "quarantined_count", "status"))
    sql = (
        f"MERGE INTO ai_incident_commander.bronze_layer.ingest_batch AS target\n"
        f"USING {relation} AS incoming\n"
        f"ON target.batch_id = {_sql_string(plan.batch_id)} "
        "AND target.source_name = incoming.source_name\n"
        "WHEN MATCHED AND (target.status <> incoming.status "
        "OR target.quarantined_count <> incoming.quarantined_count) "
        "THEN UPDATE SET "
        "target.quarantined_count = incoming.quarantined_count, target.status = incoming.status"
    )
    if len(sql.encode("utf-8")) > MAX_STATEMENT_BYTES:
        raise SilverError("Generated status SQL exceeds the Statement API limit; no write was attempted")
    return sql


def build_reference_key_relation(
    rows: Sequence[SilverRow],
) -> tuple[str, tuple[SilverColumn, ...]]:
    """Render key/hash input for a guarded lookup of existing Silver conflicts."""
    if not rows:
        raise ValueError("Cannot render an empty Silver lookup")
    spec = SILVER_TABLES_BY_NAME[rows[0].table_name]
    if any(row.table_name != spec.name for row in rows):
        raise ValueError("A Silver lookup relation may contain only one table")
    columns = tuple(
        [next(column for column in spec.columns if column.name == name) for name in spec.business_key]
        + [next(column for column in spec.columns if column.name == "source_version")]
        + [next(column for column in spec.columns if column.name == "business_sha256")]
    )
    relation = _sql_relation([row.values for row in rows], columns)
    return relation, columns
