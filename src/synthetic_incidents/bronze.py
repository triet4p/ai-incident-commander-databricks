"""Guarded, idempotent Bronze ingestion over an injected SQL store."""

from __future__ import annotations

import base64
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from typing import Protocol

from .config import CONTRACT_VERSION, GENERATOR_VERSION
from .models import SourceRecord, SyntheticDataset
from .serialization import format_utc

PROJECT_CATALOG = "ai_incident_commander"
BRONZE_SCHEMA = "bronze_layer"
MAX_STATEMENT_BYTES = 16 * 1024 * 1024
VALID_BATCH_STATUSES = frozenset(
    {
        "STARTED",
        "BRONZE_COMPLETE",
        "SILVER_COMPLETE",
        "GOLD_COMPLETE",
        "PARTIAL",
        "FAILED",
    }
)


class BronzeIngestionError(RuntimeError):
    """Base class for safe-stop errors raised before or during Bronze ingestion."""


class BronzeGuardError(BronzeIngestionError):
    """The workspace target or an existing object failed its ownership guard."""


class BronzeConflictError(BronzeIngestionError):
    """The input conflicts with existing batch or source-version data."""


@dataclass(frozen=True)
class BronzeTarget:
    """The only supported project-owned Bronze namespace and table pair."""

    catalog: str = PROJECT_CATALOG
    schema: str = BRONZE_SCHEMA
    ingest_batch_table: str = "ingest_batch"
    source_record_table: str = "source_record"

    def validate(self) -> None:
        expected = (
            PROJECT_CATALOG,
            BRONZE_SCHEMA,
            "ingest_batch",
            "source_record",
        )
        actual = (
            self.catalog,
            self.schema,
            self.ingest_batch_table,
            self.source_record_table,
        )
        if actual != expected:
            raise BronzeGuardError(
                "Bronze writes are restricted to "
                "ai_incident_commander.bronze_layer.ingest_batch and "
                "ai_incident_commander.bronze_layer.source_record"
            )

    def table_fqn(self, table_name: str) -> str:
        self.validate()
        if table_name not in {self.ingest_batch_table, self.source_record_table}:
            raise BronzeGuardError("The table is not an approved Bronze target")
        return f"{self.catalog}.{self.schema}.{table_name}"


DEFAULT_BRONZE_TARGET = BronzeTarget()


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    data_type: str
    nullable: bool = False


@dataclass(frozen=True)
class BronzeTableSpec:
    name: str
    owner_comment: str
    columns: tuple[ColumnSpec, ...]


INGEST_BATCH_SPEC = BronzeTableSpec(
    name="ingest_batch",
    owner_comment="AI Incident Commander synthetic Bronze owner: ingest_batch v1",
    columns=(
        ColumnSpec("batch_id", "STRING"),
        ColumnSpec("source_name", "STRING"),
        ColumnSpec("contract_version", "STRING"),
        ColumnSpec("generator_version", "STRING"),
        ColumnSpec("seed", "BIGINT"),
        ColumnSpec("scenario_clock_utc", "TIMESTAMP"),
        ColumnSpec("config_sha256", "STRING"),
        ColumnSpec("started_at_utc", "TIMESTAMP"),
        ColumnSpec("completed_at_utc", "TIMESTAMP", nullable=True),
        ColumnSpec("received_count", "BIGINT"),
        ColumnSpec("quarantined_count", "BIGINT"),
        ColumnSpec("status", "STRING"),
    ),
)
SOURCE_RECORD_SPEC = BronzeTableSpec(
    name="source_record",
    owner_comment="AI Incident Commander synthetic Bronze owner: source_record v1",
    columns=(
        ColumnSpec("batch_id", "STRING"),
        ColumnSpec("source_name", "STRING"),
        ColumnSpec("source_record_id", "STRING"),
        ColumnSpec("source_version", "INT"),
        ColumnSpec("payload_json", "STRING"),
        ColumnSpec("payload_sha256", "STRING"),
        ColumnSpec("ingested_at_utc", "TIMESTAMP"),
    ),
)
BRONZE_TABLE_SPECS = (INGEST_BATCH_SPEC, SOURCE_RECORD_SPEC)


@dataclass(frozen=True)
class ColumnMetadata:
    name: str
    data_type: str
    nullable: bool


@dataclass(frozen=True)
class TableMetadata:
    name: str
    table_type: str
    data_source_format: str | None
    owner: str | None
    comment: str | None
    columns: tuple[ColumnMetadata, ...]


@dataclass(frozen=True)
class BronzeInspection:
    current_user: str
    schema_exists: bool
    tables: tuple[TableMetadata, ...]


@dataclass(frozen=True)
class BronzePlan:
    dataset: SyntheticDataset
    target: BronzeTarget
    manifest_merge_sql: str
    source_merge_sql: str


@dataclass(frozen=True)
class BronzeIngestResult:
    batch_id: str
    source_count: int
    record_count: int


class BronzeStore(Protocol):
    """Workspace operations required by the Bronze orchestration."""

    def inspect(self, target: BronzeTarget) -> BronzeInspection: ...

    def preflight(self, plan: BronzePlan, inspection: BronzeInspection) -> None: ...

    def create_missing(self, plan: BronzePlan, inspection: BronzeInspection) -> None: ...

    def merge_batch_manifest(self, plan: BronzePlan) -> None: ...

    def merge_source_records(self, plan: BronzePlan) -> None: ...

    def verify(self, plan: BronzePlan, *, require_complete: bool) -> None: ...

    def mark_batches_complete(self, plan: BronzePlan) -> None: ...


def validate_dataset(dataset: SyntheticDataset) -> None:
    """Reject invalid keys or payload hashes before querying a workspace."""
    if not dataset.batch_id:
        raise ValueError("batch_id must not be empty")
    if not dataset.records:
        raise ValueError("Bronze ingestion requires at least one source record")

    seen_keys: set[tuple[str, str, int]] = set()
    for record in dataset.records:
        if not record.source_name or not record.source_record_id:
            raise ValueError("source_name and source_record_id must not be empty")
        if record.source_version <= 0:
            raise ValueError("source_version must be positive")
        key = (record.source_name, record.source_record_id, record.source_version)
        if key in seen_keys:
            raise BronzeConflictError("The input contains a duplicate source key/version")
        seen_keys.add(key)
        actual_hash = sha256(record.payload_json.encode("utf-8")).hexdigest()
        if record.payload_sha256 != actual_hash:
            raise BronzeConflictError(
                f"Payload hash does not match source key {record.source_name}/{record.source_record_id}"
            )


def validate_inspection(
    target: BronzeTarget,
    inspection: BronzeInspection,
    *,
    require_all_tables: bool = False,
) -> frozenset[str]:
    """Check schema and every existing target before any DDL or data write."""
    target.validate()
    if not inspection.current_user.strip():
        raise BronzeGuardError("The Databricks SQL identity could not be determined")
    if not inspection.schema_exists:
        raise BronzeGuardError(
            "Required schema ai_incident_commander.bronze_layer is missing; no fallback is allowed"
        )

    specs = {spec.name: spec for spec in BRONZE_TABLE_SPECS}
    names: set[str] = set()
    for table in inspection.tables:
        if table.name not in specs:
            raise BronzeGuardError("An unexpected object appeared in the Bronze target inventory")
        if table.name in names:
            raise BronzeGuardError("The Bronze target inventory returned a duplicate object")
        names.add(table.name)
        spec = specs[table.name]
        if table.table_type.upper() != "MANAGED":
            raise BronzeGuardError(f"{table.name} is not a managed Unity Catalog table")
        if (table.data_source_format or "").upper() != "DELTA":
            raise BronzeGuardError(f"{table.name} is not a Delta table")
        if (table.owner or "").casefold() != inspection.current_user.casefold():
            raise BronzeGuardError(f"{table.name} is not owned by the active Databricks identity")
        if table.comment != spec.owner_comment:
            raise BronzeGuardError(f"{table.name} lacks the expected pipeline ownership marker")

        expected_columns = tuple(
            (column.data_type, column.name, column.nullable) for column in spec.columns
        )
        actual_columns = tuple(
            (_normalize_data_type(column.data_type), column.name, column.nullable)
            for column in table.columns
        )
        if actual_columns != expected_columns:
            raise BronzeGuardError(f"{table.name} does not match the Bronze contract schema")

    if require_all_tables and names != set(specs):
        raise BronzeGuardError("The approved Bronze tables were not both created and verified")
    return frozenset(names)


def _normalize_data_type(data_type: str) -> str:
    normalized = data_type.upper()
    return "BIGINT" if normalized == "LONG" else normalized


def _sql_string(value: str) -> str:
    """Encode strings so SQL parsing preserves exact UTF-8 content and hashes."""
    encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
    return f"decode(unbase64('{encoded}'), 'UTF-8')"

def sql_select_relation(
    rows: Sequence[Sequence[str]],
    columns: Sequence[str],
) -> str:
    """Render expression-bearing rows as a SELECT/UNION relation."""
    if not rows:
        raise ValueError("A SQL relation requires at least one row")
    if any(len(row) != len(columns) for row in rows):
        raise ValueError("SQL relation rows must match the column list")
    selects: list[str] = []
    for row_index, row in enumerate(rows):
        expressions = (
            f"{expression} AS {column}" if row_index == 0 else expression
            for column, expression in zip(columns, row, strict=True)
        )
        selects.append("SELECT " + ", ".join(expressions))
    return "(\n  " + "\n  UNION ALL\n  ".join(selects) + "\n)"


def _sql_timestamp(value: datetime) -> str:
    return "TIMESTAMP '" + format_utc(value) + "'"

def _manifest_merge_statement(dataset: SyntheticDataset, target: BronzeTarget) -> str:
    counts = Counter(record.source_name for record in dataset.records)
    batch_rows: list[tuple[str, ...]] = []
    for source_name, count in sorted(counts.items()):
        batch_rows.append(
            (
                _sql_string(dataset.batch_id),
                _sql_string(source_name),
                _sql_string(CONTRACT_VERSION),
                _sql_string(GENERATOR_VERSION),
                str(dataset.config.seed),
                _sql_timestamp(dataset.config.scenario_clock_utc),
                _sql_string(dataset.config.config_sha256),
                str(count),
            )
        )
    manifest_relation = sql_select_relation(
        batch_rows,
        (
            "batch_id",
            "source_name",
            "contract_version",
            "generator_version",
            "seed",
            "scenario_clock_utc",
            "config_sha256",
            "received_count",
        ),
    )
    return (
        f"MERGE INTO {target.table_fqn(target.ingest_batch_table)} AS target\n"
        f"USING {manifest_relation} AS incoming\n"
        "ON target.batch_id = incoming.batch_id AND target.source_name = incoming.source_name\n"
        "WHEN NOT MATCHED THEN INSERT (batch_id, source_name, contract_version, "
        "generator_version, seed, scenario_clock_utc, config_sha256, started_at_utc, "
        "completed_at_utc, received_count, quarantined_count, status)\n"
        "VALUES (incoming.batch_id, incoming.source_name, incoming.contract_version, "
        "incoming.generator_version, incoming.seed, incoming.scenario_clock_utc, "
        "incoming.config_sha256, CURRENT_TIMESTAMP(), NULL, incoming.received_count, 0, 'STARTED')"
    )


def _bronze_source_row(
    dataset: SyntheticDataset, record: SourceRecord
) -> tuple[str, ...]:
    return (
        _sql_string(dataset.batch_id),
        _sql_string(record.source_name),
        _sql_string(record.source_record_id),
        str(record.source_version),
        _sql_string(record.payload_json),
        _sql_string(record.payload_sha256),
    )


def _source_merge_statement(
    target: BronzeTarget, source_rows: Sequence[tuple[str, ...]]
) -> str:
    source_relation = sql_select_relation(
        source_rows,
        (
            "batch_id",
            "source_name",
            "source_record_id",
            "source_version",
            "payload_json",
            "payload_sha256",
        ),
    )
    return (
        f"MERGE INTO {target.table_fqn(target.source_record_table)} AS target\n"
        f"USING {source_relation} AS incoming\n"
        "ON target.batch_id = incoming.batch_id AND target.source_name = incoming.source_name "
        "AND target.source_record_id = incoming.source_record_id "
        "AND target.source_version = incoming.source_version\n"
        "WHEN NOT MATCHED THEN INSERT (batch_id, source_name, source_record_id, "
        "source_version, payload_json, payload_sha256, ingested_at_utc)\n"
        "VALUES (incoming.batch_id, incoming.source_name, incoming.source_record_id, "
        "incoming.source_version, incoming.payload_json, incoming.payload_sha256, CURRENT_TIMESTAMP())"
    )


def build_bronze_plan(
    dataset: SyntheticDataset,
    target: BronzeTarget = DEFAULT_BRONZE_TARGET,
) -> BronzePlan:
    """Build fixed-target, batch-scoped MERGEs without changing raw payloads."""
    target.validate()
    validate_dataset(dataset)

    manifest_sql = _manifest_merge_statement(dataset, target)
    source_rows = [_bronze_source_row(dataset, record) for record in dataset.records]
    source_sql = _source_merge_statement(target, source_rows)

    for statement in (manifest_sql, source_sql):
        if len(statement.encode("utf-8")) > MAX_STATEMENT_BYTES:
            raise ValueError(
                "Generated Bronze SQL exceeds the Statement API limit; no workspace write was attempted"
            )
    return BronzePlan(dataset, target, manifest_sql, source_sql)


def render_bronze_sql(
    dataset: SyntheticDataset,
    target: BronzeTarget = DEFAULT_BRONZE_TARGET,
) -> str:
    """Render an inspectable, data-only SQL preview for the guarded Bronze runner.

    The preview splits source rows into MERGE statements that each stay
    below the Statement API limit, so a large batch (for example the full
    fleet batch) still renders locally. The execution plan built by
    ``build_bronze_plan`` keeps its single-statement limit unchanged.
    """
    target.validate()
    validate_dataset(dataset)
    manifest_sql = _manifest_merge_statement(dataset, target)
    budget = MAX_STATEMENT_BYTES - 4096
    chunks: list[list[tuple[str, ...]]] = [[]]
    chunk_bytes = 0
    for record in dataset.records:
        row = _bronze_source_row(dataset, record)
        row_bytes = sum(len(cell) for cell in row) + 64
        if chunks[-1] and chunk_bytes + row_bytes > budget:
            chunks.append([])
            chunk_bytes = 0
        chunks[-1].append(row)
        chunk_bytes += row_bytes
    statements = [_source_merge_statement(target, chunk) for chunk in chunks]
    for statement in [manifest_sql, *statements]:
        if len(statement.encode("utf-8")) > MAX_STATEMENT_BYTES:
            raise ValueError(
                "Generated Bronze SQL exceeds the Statement API limit; no workspace write was attempted"
            )
    return (
        "-- Generated SQL preview; use the guarded ingest-bronze command for workspace writes.\n"
        "-- Targets are fixed to the project Bronze tables.\n\n"
        + manifest_sql
        + ";\n\n"
        + ";\n\n".join(statements)
        + ";\n"
    )


def render_create_table_sql(spec: BronzeTableSpec, target: BronzeTarget) -> str:
    target.validate()
    if spec not in BRONZE_TABLE_SPECS:
        raise BronzeGuardError("Cannot create an unapproved Bronze table")
    columns = ",\n  ".join(
        f"{column.name} {column.data_type}"
        + ("" if column.nullable else " NOT NULL")
        for column in spec.columns
    )
    return (
        f"CREATE TABLE {target.table_fqn(spec.name)} (\n  {columns}\n) "
        f"USING DELTA COMMENT '{spec.owner_comment}'"
    )


class BronzeIngestor:
    """Run preflight, create only verified owned tables, and merge one dataset."""

    def __init__(
        self,
        store: BronzeStore,
        target: BronzeTarget = DEFAULT_BRONZE_TARGET,
    ) -> None:
        self._store = store
        self._target = target

    def ingest(self, dataset: SyntheticDataset) -> BronzeIngestResult:
        plan = build_bronze_plan(dataset, self._target)
        initial = self._store.inspect(plan.target)
        validate_inspection(plan.target, initial)
        self._store.preflight(plan, initial)
        self._store.create_missing(plan, initial)

        current = self._store.inspect(plan.target)
        validate_inspection(plan.target, current, require_all_tables=True)
        self._store.merge_batch_manifest(plan)
        self._store.merge_source_records(plan)
        self._store.verify(plan, require_complete=False)
        self._store.mark_batches_complete(plan)
        self._store.verify(plan, require_complete=True)

        return BronzeIngestResult(
            batch_id=dataset.batch_id,
            source_count=len(Counter(record.source_name for record in dataset.records)),
            record_count=len(dataset.records),
        )
