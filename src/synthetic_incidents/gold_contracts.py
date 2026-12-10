"""Fixed Gold diagnostic schema, target, and typed pipeline values."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from .bronze import TableMetadata
from .silver_contracts import SilverRow

PROJECT_CATALOG = "ai_incident_commander"
GOLD_SCHEMA = "gold_layer"
TIMELINE_TABLE = "incident_timeline"
MAX_STATEMENT_BYTES = 16 * 1024 * 1024

MAX_DIAGNOSTIC_ROWS = 10_000


class GoldError(RuntimeError):
    """Base error raised when Gold cannot safely publish a diagnostic snapshot."""


class GoldGuardError(GoldError):
    """A fixed Gold or Silver target failed namespace, ownership, or schema checks."""


class GoldConflictError(GoldError):
    """An immutable incident/cutoff snapshot conflicts with existing Gold rows."""


@dataclass(frozen=True)
class GoldColumn:
    name: str
    data_type: str
    nullable: bool = False


@dataclass(frozen=True)
class GoldTableSpec:
    name: str
    owner_comment: str
    columns: tuple[GoldColumn, ...]
    business_key: tuple[str, ...]


GOLD_TIMELINE_SPEC = GoldTableSpec(
    name=TIMELINE_TABLE,
    owner_comment="synthetic-incident-gold-incident-timeline-v1",
    columns=(
        GoldColumn("incident_id", "STRING"),
        GoldColumn("diagnostic_cutoff_utc", "TIMESTAMP"),
        GoldColumn("evidence_type", "STRING"),
        GoldColumn("evidence_id", "STRING"),
        GoldColumn("source_version", "INT"),
        GoldColumn("environment_id", "STRING"),
        GoldColumn("service_id", "STRING", True),
        GoldColumn("event_time_utc", "TIMESTAMP"),
        GoldColumn("source_available_at_utc", "TIMESTAMP"),
        GoldColumn("observation_summary", "STRING"),
        GoldColumn("metric_name", "STRING", True),
        GoldColumn("measurement_value", "DECIMAL(20,6)", True),
        GoldColumn("measurement_unit", "STRING", True),
        GoldColumn("source_name", "STRING"),
        GoldColumn("source_record_id", "STRING"),
        GoldColumn("source_batch_id", "STRING"),
        GoldColumn("payload_sha256", "STRING"),
        GoldColumn("business_sha256", "STRING"),
        GoldColumn("contract_version", "STRING"),
        GoldColumn("generator_version", "STRING"),
        GoldColumn("seed", "BIGINT"),
        GoldColumn("ingested_at_utc", "TIMESTAMP"),
    ),
    business_key=(
        "incident_id",
        "diagnostic_cutoff_utc",
        "evidence_type",
        "evidence_id",
        "source_version",
    ),
)


@dataclass(frozen=True)
class GoldTarget:
    catalog: str = PROJECT_CATALOG
    schema: str = GOLD_SCHEMA
    timeline_table: str = TIMELINE_TABLE

    def validate(self) -> None:
        if (
            self.catalog != PROJECT_CATALOG
            or self.schema != GOLD_SCHEMA
            or self.timeline_table != TIMELINE_TABLE
        ):
            raise GoldGuardError("Gold supports only the fixed project incident_timeline target")

    def table_fqn(self, table_name: str = TIMELINE_TABLE) -> str:
        self.validate()
        if table_name != self.timeline_table:
            raise GoldGuardError("The Gold table is not an approved project target")
        return f"{self.catalog}.{self.schema}.{table_name}"


DEFAULT_GOLD_TARGET = GoldTarget()


@dataclass(frozen=True)
class GoldInspection:
    current_user: str
    schema_exists: bool
    tables: tuple[TableMetadata, ...]


@dataclass(frozen=True)
class GoldRow:
    values: Mapping[str, object]

    @property
    def key(self) -> tuple[object, ...]:
        return tuple(self.values[name] for name in GOLD_TIMELINE_SPEC.business_key)


@dataclass(frozen=True)
class MissingTelemetry:
    service_id: str
    evidence_type: str
    window_start_utc: datetime
    window_end_utc: datetime
    diagnostic_cutoff_utc: datetime


@dataclass(frozen=True)
class DiagnosticContext:
    incident_id: str
    environment_id: str
    affected_service_id: str
    diagnostic_cutoff_utc: datetime
    window_start_utc: datetime
    window_end_utc: datetime
    scope_service_ids: tuple[str, ...]
    dependency_edges: tuple[tuple[str, str], ...]
    timeline_rows: tuple[GoldRow, ...]
    missing_telemetry: tuple[MissingTelemetry, ...]


@dataclass(frozen=True)
class GoldPlan:
    target: GoldTarget
    context: DiagnosticContext
    source_rows: tuple[SilverRow, ...]
    source_batch_ids: tuple[str, ...]
    rows: tuple[GoldRow, ...]
    expected_quarantines: tuple[ExpectedQuarantine, ...] = ()


@dataclass(frozen=True)
class ExpectedQuarantine:
    """One durable quarantine breakdown a Gold plan is allowed to rely on.

    Empty by default: a plan without an expectation keeps the strict rule
    that every selected source batch must be ``SILVER_COMPLETE``. A caller
    may name the exact ``(batch_id, source_name, rule_code, count)`` rows it
    expects in ``quarantine_record``; the Databricks preflight then accepts a
    ``PARTIAL`` source only when the stored breakdown matches exactly.
    """

    batch_id: str
    source_name: str
    rule_code: str
    count: int

    def __post_init__(self) -> None:
        for name in ("batch_id", "source_name", "rule_code"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a non-empty string")
            object.__setattr__(self, name, value.strip())
        if not isinstance(self.count, int) or isinstance(self.count, bool) or self.count <= 0:
            raise ValueError("count must be a positive integer")


@dataclass(frozen=True)
class GoldRunResult:
    incident_id: str
    diagnostic_cutoff_utc: datetime
    window_start_utc: datetime
    window_end_utc: datetime
    timeline_count: int
    evidence_counts: Mapping[str, int]
    scope_service_ids: tuple[str, ...]
    missing_telemetry: tuple[MissingTelemetry, ...]


@dataclass(frozen=True)
class DiagnosticReadResult:
    context: DiagnosticContext
    timeline_rows: tuple[GoldRow, ...]


class GoldStore(Protocol):
    """Workspace operations required by the Gold publication stage."""

    def inspect(self, target: GoldTarget) -> GoldInspection: ...

    def load_context_rows(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime | None,
        window_end_utc: datetime | None,
    ) -> tuple[SilverRow, ...]: ...

    def query_timeline(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime,
        window_end_utc: datetime,
        *,
        max_rows: int = MAX_DIAGNOSTIC_ROWS,
        target: GoldTarget = DEFAULT_GOLD_TARGET,
    ) -> tuple[GoldRow, ...]: ...

    def preflight(self, plan: GoldPlan, inspection: GoldInspection) -> None: ...

    def create_missing(self, inspection: GoldInspection) -> None: ...

    def merge_timeline(self, plan: GoldPlan) -> None: ...

    def verify(self, plan: GoldPlan) -> None: ...


def validate_gold_inspection(
    target: GoldTarget,
    inspection: GoldInspection,
    *,
    require_timeline: bool = False,
) -> frozenset[str]:
    """Check the fixed Gold namespace and any existing timeline object."""
    target.validate()
    if not inspection.current_user.strip():
        raise GoldGuardError("The Databricks SQL identity could not be determined")
    if not inspection.schema_exists:
        raise GoldGuardError(
            "Required schema ai_incident_commander.gold_layer is missing; no fallback is allowed"
        )

    names: set[str] = set()
    for table in inspection.tables:
        if table.name != TIMELINE_TABLE:
            raise GoldGuardError("The Gold inventory returned an unexpected target object")
        if table.name in names:
            raise GoldGuardError("The Gold inventory returned a duplicate target object")
        names.add(table.name)
        if table.table_type.upper() != "MANAGED":
            raise GoldGuardError(f"{table.name} is not a managed Unity Catalog table")
        if (table.data_source_format or "").upper() != "DELTA":
            raise GoldGuardError(f"{table.name} is not a Delta table")
        if (table.owner or "").casefold() != inspection.current_user.casefold():
            raise GoldGuardError(f"{table.name} is not owned by the active Databricks identity")
        if table.comment != GOLD_TIMELINE_SPEC.owner_comment:
            raise GoldGuardError(f"{table.name} lacks the expected pipeline ownership marker")
        expected = tuple(
            (column.data_type, column.name, column.nullable)
            for column in GOLD_TIMELINE_SPEC.columns
        )
        actual = tuple(
            (_normalize_data_type(column.data_type), column.name, column.nullable)
            for column in table.columns
        )
        if actual != expected:
            raise GoldGuardError(f"{table.name} does not match the Gold contract schema")

    if require_timeline and names != {TIMELINE_TABLE}:
        raise GoldGuardError("The approved Gold incident_timeline table was not created and verified")
    return frozenset(names)


def _normalize_data_type(data_type: str) -> str:
    normalized = data_type.upper()
    return "BIGINT" if normalized == "LONG" else normalized
