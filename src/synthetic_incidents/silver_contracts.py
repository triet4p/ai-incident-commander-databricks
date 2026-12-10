"""Fixed Silver schemas and typed pipeline values."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from .bronze import TableMetadata


PROJECT_CATALOG = "ai_incident_commander"
SILVER_SCHEMA = "silver_layer"
QUARANTINE_TABLE = "quarantine_record"
MAX_STATEMENT_BYTES = 16 * 1024 * 1024


class SilverError(RuntimeError):
    """Base error raised when Silver cannot safely process a batch."""


class SilverGuardError(SilverError):
    """A fixed Silver or Bronze target failed ownership/schema preflight."""


class SilverConflictError(SilverError):
    """An existing source/business key conflicts with the proposed Silver row."""


@dataclass(frozen=True)
class SilverColumn:
    name: str
    data_type: str
    nullable: bool = False


@dataclass(frozen=True)
class SilverTableSpec:
    source_name: str
    name: str
    business_columns: tuple[SilverColumn, ...]
    business_key: tuple[str, ...]

    @property
    def owner_comment(self) -> str:
        return f"AI Incident Commander synthetic Silver owner: {self.name} v1"

    @property
    def columns(self) -> tuple[SilverColumn, ...]:
        return (
            self.business_columns
            if self.name == QUARANTINE_TABLE
            else self.business_columns + SILVER_LINEAGE_COLUMNS
        )


SILVER_LINEAGE_COLUMNS = (
    SilverColumn("source_name", "STRING"),
    SilverColumn("source_record_id", "STRING"),
    SilverColumn("source_version", "INT"),
    SilverColumn("source_batch_id", "STRING"),
    SilverColumn("payload_sha256", "STRING"),
    SilverColumn("business_sha256", "STRING"),
    SilverColumn("contract_version", "STRING"),
    SilverColumn("generator_version", "STRING"),
    SilverColumn("seed", "BIGINT"),
    SilverColumn("source_available_at_utc", "TIMESTAMP"),
    SilverColumn("ingested_at_utc", "TIMESTAMP"),
)


def _columns(*fields: tuple[str, str] | tuple[str, str, bool]) -> tuple[SilverColumn, ...]:
    return tuple(SilverColumn(*field) for field in fields)


SILVER_TABLE_SPECS = (
    SilverTableSpec(
        "incident",
        "incident",
        _columns(
            ("incident_id", "STRING"),
            ("environment_id", "STRING"),
            ("affected_service_id", "STRING"),
            ("opened_at_utc", "TIMESTAMP"),
            ("window_start_utc", "TIMESTAMP"),
            ("window_end_utc", "TIMESTAMP"),
            ("diagnostic_cutoff_utc", "TIMESTAMP"),
            ("status", "STRING"),
        ),
        ("incident_id",),
    ),
    SilverTableSpec(
        "service",
        "service",
        _columns(
            ("environment_id", "STRING"),
            ("service_id", "STRING"),
            ("service_name", "STRING"),
            ("valid_from_utc", "TIMESTAMP"),
            ("valid_to_utc", "TIMESTAMP", True),
        ),
        ("environment_id", "service_id", "valid_from_utc"),
    ),
    SilverTableSpec(
        "service_dependency",
        "service_dependency",
        _columns(
            ("environment_id", "STRING"),
            ("caller_service_id", "STRING"),
            ("dependency_service_id", "STRING"),
            ("valid_from_utc", "TIMESTAMP"),
            ("valid_to_utc", "TIMESTAMP", True),
        ),
        ("environment_id", "caller_service_id", "dependency_service_id", "valid_from_utc"),
    ),
    SilverTableSpec(
        "deployment",
        "deployment",
        _columns(
            ("deployment_id", "STRING"),
            ("environment_id", "STRING"),
            ("service_id", "STRING"),
            ("release_version", "STRING"),
            ("state", "STRING"),
            ("started_at_utc", "TIMESTAMP"),
            ("completed_at_utc", "TIMESTAMP", True),
        ),
        ("deployment_id",),
    ),
    SilverTableSpec(
        "metric_sample",
        "metric_sample",
        _columns(
            ("metric_sample_id", "STRING"),
            ("environment_id", "STRING"),
            ("service_id", "STRING"),
            ("dependency_service_id", "STRING", True),
            ("metric_name", "STRING"),
            ("measurement_value", "DECIMAL(20,6)"),
            ("measurement_unit", "STRING"),
            ("event_time_utc", "TIMESTAMP"),
        ),
        ("metric_sample_id",),
    ),
    SilverTableSpec(
        "log_event",
        "log_event",
        _columns(
            ("log_event_id", "STRING"),
            ("environment_id", "STRING"),
            ("service_id", "STRING"),
            ("severity", "STRING"),
            ("message", "STRING"),
            ("event_time_utc", "TIMESTAMP"),
            ("correlation_id", "STRING", True),
            ("trace_id", "STRING", True),
        ),
        ("log_event_id",),
    ),
    SilverTableSpec(
        "trace_span",
        "trace_span",
        _columns(
            ("trace_id", "STRING"),
            ("span_id", "STRING"),
            ("environment_id", "STRING"),
            ("service_id", "STRING"),
            ("started_at_utc", "TIMESTAMP"),
            ("ended_at_utc", "TIMESTAMP"),
            ("event_time_utc", "TIMESTAMP"),
            ("parent_span_id", "STRING", True),
            ("correlation_id", "STRING", True),
        ),
        ("trace_id", "span_id"),
    ),
    SilverTableSpec(
        "alert_event",
        "alert_event",
        _columns(
            ("alert_event_id", "STRING"),
            ("alert_id", "STRING"),
            ("environment_id", "STRING"),
            ("service_id", "STRING"),
            ("state", "STRING"),
            ("event_time_utc", "TIMESTAMP"),
            ("metric_name", "STRING", True),
        ),
        ("alert_event_id",),
    ),
    SilverTableSpec(
        "incident_event",
        "incident_event",
        _columns(
            ("incident_event_id", "STRING"),
            ("incident_id", "STRING"),
            ("event_type", "STRING"),
            ("event_time_utc", "TIMESTAMP"),
            ("summary", "STRING"),
        ),
        ("incident_event_id",),
    ),
    SilverTableSpec(
        "incident_evidence_link",
        "incident_evidence_link",
        _columns(
            ("incident_id", "STRING"),
            ("evidence_source_name", "STRING"),
            ("evidence_source_record_id", "STRING"),
            ("evidence_source_version", "INT"),
            ("link_basis", "STRING"),
        ),
        (
            "incident_id",
            "evidence_source_name",
            "evidence_source_record_id",
            "evidence_source_version",
        ),
    ),
    SilverTableSpec(
        "document_version",
        "document_version",
        _columns(
            ("document_id", "STRING"),
            ("document_version", "INT"),
            ("document_kind", "STRING"),
            ("title", "STRING"),
            ("body_text", "STRING"),
            ("body_sha256", "STRING"),
            ("topic", "STRING"),
            ("published_at_utc", "TIMESTAMP"),
            ("valid_from_utc", "TIMESTAMP"),
            ("valid_to_utc", "TIMESTAMP", True),
            ("service_id", "STRING", True),
        ),
        ("document_id", "document_version"),
    ),
)

SILVER_TABLES_BY_SOURCE = {spec.source_name: spec for spec in SILVER_TABLE_SPECS}
SILVER_TABLES_BY_NAME = {spec.name: spec for spec in SILVER_TABLE_SPECS}

QUARANTINE_SPEC = SilverTableSpec(
    "",
    QUARANTINE_TABLE,
    _columns(
        ("source_name", "STRING"),
        ("source_record_id", "STRING"),
        ("source_version", "INT"),
        ("rule_code", "STRING"),
        ("source_batch_id", "STRING"),
        ("payload_sha256", "STRING"),
        ("source_available_at_utc", "TIMESTAMP"),
        ("ingested_at_utc", "TIMESTAMP"),
        ("detail", "STRING"),
        ("quarantined_at_utc", "TIMESTAMP"),
    ),
    ("source_name", "source_record_id", "source_version", "rule_code"),
)
SILVER_ALL_TABLE_SPECS = SILVER_TABLE_SPECS + (QUARANTINE_SPEC,)


@dataclass(frozen=True)
class SilverTarget:
    catalog: str = PROJECT_CATALOG
    schema: str = SILVER_SCHEMA

    def validate(self) -> None:
        if (self.catalog, self.schema) != (PROJECT_CATALOG, SILVER_SCHEMA):
            raise SilverGuardError(
                "Silver writes are restricted to ai_incident_commander.silver_layer"
            )

    def table_fqn(self, table_name: str) -> str:
        self.validate()
        if table_name not in SILVER_TABLES_BY_NAME and table_name != QUARANTINE_TABLE:
            raise SilverGuardError("The table is not an approved Silver target")
        return f"{self.catalog}.{self.schema}.{table_name}"


DEFAULT_SILVER_TARGET = SilverTarget()


@dataclass(frozen=True)
class SilverInspection:
    current_user: str
    schema_exists: bool
    tables: tuple[TableMetadata, ...]


@dataclass(frozen=True)
class BronzeSourceRow:
    batch_id: str
    source_name: str
    source_record_id: str
    source_version: int
    payload_json: str
    payload_sha256: str
    ingested_at_utc: datetime
    contract_version: str
    generator_version: str
    seed: int
    received_count: int
    batch_status: str


@dataclass(frozen=True)
class SourceReference:
    source_name: str
    source_record_id: str
    source_version: int


@dataclass(frozen=True)
class ServiceReference:
    environment_id: str
    service_id: str
    valid_from_utc: datetime
    valid_to_utc: datetime | None
    source: SourceReference
    source_batch_id: str | None = None


@dataclass(frozen=True)
class DependencyReference:
    environment_id: str
    caller_service_id: str
    dependency_service_id: str
    valid_from_utc: datetime
    valid_to_utc: datetime | None
    source: SourceReference
    source_batch_id: str | None = None


@dataclass(frozen=True)
class SpanReference:
    trace_id: str
    span_id: str


@dataclass(frozen=True)
class SilverReferenceIndex:
    services: tuple[ServiceReference, ...] = ()
    dependencies: tuple[DependencyReference, ...] = ()
    incidents: frozenset[str] = frozenset()
    spans: frozenset[SpanReference] = frozenset()
    evidence: frozenset[SourceReference] = frozenset()


@dataclass(frozen=True)
class SilverRow:
    table_name: str
    values: Mapping[str, object]


@dataclass(frozen=True)
class QuarantineRow:
    source_name: str
    source_record_id: str
    source_version: int
    rule_code: str
    source_batch_id: str
    payload_sha256: str
    source_available_at_utc: datetime
    ingested_at_utc: datetime
    detail: str

    def values(self) -> Mapping[str, object]:
        return {
            "source_name": self.source_name,
            "source_record_id": self.source_record_id,
            "source_version": self.source_version,
            "rule_code": self.rule_code,
            "source_batch_id": self.source_batch_id,
            "payload_sha256": self.payload_sha256,
            "source_available_at_utc": self.source_available_at_utc,
            "ingested_at_utc": self.ingested_at_utc,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class SilverPlan:
    batch_id: str
    target: SilverTarget
    source_rows: tuple[BronzeSourceRow, ...]
    normalized_rows: tuple[SilverRow, ...]
    quarantine_rows: tuple[QuarantineRow, ...]
    received_by_source: Mapping[str, int]
    quarantined_by_source: Mapping[str, int]

    @property
    def status(self) -> str:
        return "PARTIAL" if any(self.quarantined_by_source.values()) else "SILVER_COMPLETE"

    @property
    def quarantined_count(self) -> int:
        return sum(self.quarantined_by_source.values())


@dataclass(frozen=True)
class SilverRunResult:
    batch_id: str
    status: str
    source_count: int
    normalized_count: int
    quarantined_count: int


class SilverStore(Protocol):
    """Workspace operations required by the Silver orchestration."""

    def inspect(self, target: SilverTarget) -> SilverInspection: ...

    def load_source_rows(self, batch_id: str) -> tuple[BronzeSourceRow, ...]: ...

    def load_references(self, inspection: SilverInspection) -> SilverReferenceIndex: ...

    def preflight(self, plan: SilverPlan, inspection: SilverInspection) -> None: ...

    def create_missing(self, inspection: SilverInspection) -> None: ...

    def merge_normalized(self, plan: SilverPlan) -> None: ...

    def merge_quarantine(self, plan: SilverPlan) -> None: ...

    def update_batch_status(self, plan: SilverPlan) -> None: ...

    def verify(self, plan: SilverPlan) -> None: ...
def validate_silver_inspection(
    target: SilverTarget,
    inspection: SilverInspection,
    *,
    require_all_tables: bool = False,
) -> frozenset[str]:
    """Check the fixed Silver namespace and all existing target objects."""
    target.validate()
    if not inspection.current_user.strip():
        raise SilverGuardError("The Databricks SQL identity could not be determined")
    if not inspection.schema_exists:
        raise SilverGuardError(
            "Required schema ai_incident_commander.silver_layer is missing; no fallback is allowed"
        )

    specs = {spec.name: spec for spec in SILVER_ALL_TABLE_SPECS}
    names: set[str] = set()
    for table in inspection.tables:
        if table.name not in specs:
            raise SilverGuardError("The Silver inventory returned an unexpected target object")
        if table.name in names:
            raise SilverGuardError("The Silver inventory returned a duplicate target object")
        names.add(table.name)
        spec = specs[table.name]
        if table.table_type.upper() != "MANAGED":
            raise SilverGuardError(f"{table.name} is not a managed Unity Catalog table")
        if (table.data_source_format or "").upper() != "DELTA":
            raise SilverGuardError(f"{table.name} is not a Delta table")
        if (table.owner or "").casefold() != inspection.current_user.casefold():
            raise SilverGuardError(f"{table.name} is not owned by the active Databricks identity")
        if table.comment != spec.owner_comment:
            raise SilverGuardError(f"{table.name} lacks the expected pipeline ownership marker")
        expected = tuple((column.data_type, column.name, column.nullable) for column in spec.columns)
        actual = tuple(
            (_normalize_data_type(column.data_type), column.name, column.nullable)
            for column in table.columns
        )
        if actual != expected:
            raise SilverGuardError(f"{table.name} does not match the Silver contract schema")

    if require_all_tables and names != set(specs):
        raise SilverGuardError("The approved Silver target tables were not all created and verified")
    return frozenset(names)


def _normalize_data_type(data_type: str) -> str:
    normalized = data_type.upper()
    return "BIGINT" if normalized == "LONG" else normalized

