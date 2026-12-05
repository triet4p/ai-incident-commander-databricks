"""Prepare a project-owned Delta chunk source for the conditional native path.

This is the offline half of the AI Search integration. It turns an already
verified retrieval snapshot into deterministic rows for a Delta table owned by
the project, states the change-data-feed and column requirements, and guards
the table's snapshot/config boundary. It never creates an endpoint or index,
never starts a sync, never queries a service, and never reads the corpus
Volume on behalf of an index; the only bytes it uses come from a
``VerifiedSnapshot``.

A target table holds exactly one snapshot and one unit configuration. A
different snapshot or configuration is a conflict that requires a new owned
table or an owner decision, never a silent delete or replace.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from hashlib import sha256
from types import MappingProxyType

from .retrieval_baseline import parse_utc_timestamp
from .retrieval_chunking import ChunkIndex
from .retrieval_delta_cdf import CdfRequirement, cdf_plan, cdf_requirement, evaluate_cdf
from .retrieval_delta_contract import (
    DELTA_SOURCE_CONTRACT_VERSION,
    MAX_EMBEDDING_SOURCE_BYTES,
    MAX_INDEX_COLUMNS,
    MAX_INDEX_ROW_BYTES,
    PRIMARY_KEY,
    PROJECT_CATALOG,
    PROJECT_SCHEMA,
    SHA256_HEX,
    SOURCE_TABLE_PREFIX,
    SQL_IDENTIFIER,
    STAGING_VIEW,
    TEXT_COLUMN,
    DeltaSourceError,
)
from .retrieval_delta_contract import (
    delta_error as _invalid,
)
from .retrieval_metadata import PROJECTED_FIELDS, MetadataIndex
from .retrieval_snapshot import VerifiedDocument, VerifiedSnapshot
from .serialization import canonical_json


@dataclass(frozen=True)
class SourceColumn:
    name: str
    sql_type: str
    nullable: bool
    role: str


# Positive allowlist. A column exists only to search (primary key/text), to
# filter the declared scope, or to return provenance. Evaluator labels and
# operational lineage such as ingested_at_utc have no role and no column.
SOURCE_COLUMNS: tuple[SourceColumn, ...] = (
    SourceColumn(PRIMARY_KEY, "STRING", False, "PRIMARY_KEY"),
    SourceColumn(TEXT_COLUMN, "STRING", False, "EMBEDDING_SOURCE"),
    SourceColumn("chunk_text_sha256", "STRING", False, "PROVENANCE"),
    SourceColumn("document_id", "STRING", False, "PROVENANCE"),
    SourceColumn("document_version", "INT", False, "FILTER"),
    SourceColumn("manifest_version", "STRING", False, "FILTER"),
    SourceColumn("source_version", "INT", False, "PROVENANCE"),
    SourceColumn("document_kind", "STRING", False, "FILTER"),
    SourceColumn("service_id", "STRING", True, "FILTER"),
    SourceColumn("service_binding", "STRING", False, "PROVENANCE"),
    SourceColumn("topic", "STRING", False, "FILTER"),
    SourceColumn("valid_from_utc", "TIMESTAMP", False, "FILTER"),
    SourceColumn("valid_to_utc", "TIMESTAMP", True, "FILTER"),
    SourceColumn("source_available_at_utc", "TIMESTAMP", False, "FILTER"),
    SourceColumn("content_sha256", "STRING", False, "PROVENANCE"),
    SourceColumn("uri", "STRING", False, "PROVENANCE"),
    SourceColumn("byte_start", "INT", False, "PROVENANCE"),
    SourceColumn("byte_end", "INT", False, "PROVENANCE"),
    SourceColumn("line_start", "INT", False, "PROVENANCE"),
    SourceColumn("line_end", "INT", False, "PROVENANCE"),
    SourceColumn("section_path", "ARRAY<STRING>", True, "PROVENANCE"),
    SourceColumn("unit_config_sha256", "STRING", False, "FILTER"),
    SourceColumn("snapshot_sha256", "STRING", False, "FILTER"),
    SourceColumn("source_name", "STRING", False, "PROVENANCE"),
    SourceColumn("source_record_id", "STRING", False, "PROVENANCE"),
    SourceColumn("payload_sha256", "STRING", False, "PROVENANCE"),
    SourceColumn("source_batch_id", "STRING", False, "PROVENANCE"),
    SourceColumn("metadata_contract_version", "STRING", False, "PROVENANCE"),
    SourceColumn("unit_kind", "STRING", False, "PROVENANCE"),
    SourceColumn("source_contract_version", "STRING", False, "PROVENANCE"),
)
SOURCE_COLUMN_NAMES = tuple(column.name for column in SOURCE_COLUMNS)
COLUMNS_TO_SYNC = SOURCE_COLUMN_NAMES
_TIMESTAMP_COLUMNS = frozenset(
    column.name for column in SOURCE_COLUMNS if column.sql_type == "TIMESTAMP"
)


def _quote(identifier: str) -> str:
    if SQL_IDENTIFIER.fullmatch(identifier) is None:
        raise _invalid("TARGET_INVALID", "TARGET", "A SQL identifier is invalid")
    return f"`{identifier}`"


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise _invalid("SOURCE_FIELD_INVALID", "SOURCE", f"Field {name} is invalid")
    return value


def _digest(value: object, name: str) -> str:
    text = _text(value, name)
    if SHA256_HEX.fullmatch(text) is None:
        raise _invalid(
            "SOURCE_FIELD_INVALID", "SOURCE", f"Field {name} is not a digest"
        )
    return text


def _non_negative_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _invalid(
            "SOURCE_FIELD_INVALID", "SOURCE", f"Field {name} is not non-negative"
        )
    return value


@dataclass(frozen=True)
class DeltaSourceTarget:
    """The only namespace and naming pattern this module may write to."""

    catalog: str
    schema: str
    table: str

    def __post_init__(self) -> None:
        for value in (self.catalog, self.schema, self.table):
            if not isinstance(value, str) or SQL_IDENTIFIER.fullmatch(value) is None:
                raise _invalid(
                    "TARGET_INVALID", "TARGET", "A target identifier is invalid"
                )
        if self.catalog != PROJECT_CATALOG or self.schema != PROJECT_SCHEMA:
            raise _invalid(
                "TARGET_OUT_OF_SCOPE",
                "TARGET",
                "The derived source must stay in the project gold schema",
            )
        if not self.table.startswith(SOURCE_TABLE_PREFIX):
            raise _invalid(
                "TARGET_NOT_OWNED",
                "TARGET",
                "The derived source name must use the project chunk prefix",
            )

    @classmethod
    def from_fqn(cls, value: str) -> DeltaSourceTarget:
        if not isinstance(value, str):
            raise _invalid("TARGET_INVALID", "TARGET", "A target name is required")
        parts = value.strip().split(".")
        if len(parts) != 3:
            raise _invalid(
                "TARGET_INVALID",
                "TARGET",
                "The target must be a three-level catalog.schema.table name",
            )
        return cls(parts[0], parts[1], parts[2])

    @property
    def fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table}"

    @property
    def quoted_fqn(self) -> str:
        return ".".join(
            _quote(part) for part in (self.catalog, self.schema, self.table)
        )


@dataclass(frozen=True)
class SourceRow:
    """One deterministic derived row; text is checked before it enters a plan."""

    values: Mapping[str, object]

    def __post_init__(self) -> None:
        if set(self.values) != set(SOURCE_COLUMN_NAMES):
            raise _invalid(
                "SOURCE_FIELD_FOREIGN",
                "SOURCE",
                "A source row does not match the fixed column allowlist",
            )
        object.__setattr__(self, "values", MappingProxyType(dict(self.values)))

    @property
    def unit_id(self) -> str:
        return str(self.values[PRIMARY_KEY])

    @property
    def chunk_text(self) -> str:
        return str(self.values[TEXT_COLUMN])

    @property
    def body_free_values(self) -> dict[str, object]:
        return {
            name: value for name, value in self.values.items() if name != TEXT_COLUMN
        }


@dataclass(frozen=True)
class SourcePlan:
    """A frozen, snapshot-locked derived source ready for a guarded write."""

    target: DeltaSourceTarget
    batch_id: str
    manifest_version: str
    snapshot_sha256: str
    unit_config_sha256: str
    metadata_sha256: str
    rows: tuple[SourceRow, ...]
    rows_sha256: str
    cdf: CdfRequirement

    @property
    def row_count(self) -> int:
        return len(self.rows)

    @property
    def columns_to_sync(self) -> tuple[str, ...]:
        return COLUMNS_TO_SYNC

    @property
    def max_chunk_text_bytes(self) -> int:
        return max(
            (len(row.chunk_text.encode("utf-8")) for row in self.rows), default=0
        )


def _validate_row_values(values: Mapping[str, object], row_number: int) -> None:
    for column in SOURCE_COLUMNS:
        value = values[column.name]
        if value is None:
            if not column.nullable:
                raise _invalid(
                    "SOURCE_FIELD_INVALID",
                    "SOURCE",
                    f"Row {row_number} has a null required field {column.name}",
                )
            continue
        if column.sql_type == "STRING":
            if column.name == TEXT_COLUMN:
                if not isinstance(value, str) or not value or "\x00" in value:
                    raise _invalid(
                        "SOURCE_FIELD_INVALID",
                        "SOURCE",
                        f"Row {row_number} has invalid chunk text",
                    )
            else:
                _text(value, column.name)
        elif column.sql_type == "INT":
            _non_negative_int(value, column.name)
        elif column.sql_type == "TIMESTAMP":
            try:
                parse_utc_timestamp(value, column.name)
            except Exception:  # noqa: BLE001 - convert to a body-free reason
                raise _invalid(
                    "SOURCE_FIELD_INVALID",
                    "SOURCE",
                    f"Row {row_number} has an invalid timestamp {column.name}",
                ) from None
        elif column.sql_type == "ARRAY<STRING>":
            if (
                isinstance(value, (str, bytes))
                or not isinstance(value, Sequence)
                or any(not isinstance(item, str) for item in value)
            ):
                raise _invalid(
                    "SOURCE_FIELD_INVALID",
                    "SOURCE",
                    f"Row {row_number} has an invalid array {column.name}",
                )
        else:
            raise _invalid(
                "SOURCE_FIELD_FOREIGN", "SOURCE", "Unsupported source column type"
            )


def _row_size_bytes(values: Mapping[str, object]) -> int:
    total = 0
    for column in SOURCE_COLUMNS:
        value = values[column.name]
        if value is None:
            continue
        if column.sql_type == "STRING":
            total += len(str(value).encode("utf-8"))
        elif column.sql_type == "ARRAY<STRING>":
            total += sum(len(item.encode("utf-8")) + 2 for item in value)  # type: ignore[union-attr]
        else:
            total += 8
    return total


def _rows_sha256(
    rows: Sequence[SourceRow], *, snapshot_sha256: str, unit_config_sha256: str
) -> str:
    signed = {
        "contract_version": DELTA_SOURCE_CONTRACT_VERSION,
        "snapshot_sha256": snapshot_sha256,
        "unit_config_sha256": unit_config_sha256,
        "row_count": len(rows),
        "rows": [row.body_free_values for row in rows],
    }
    return sha256(canonical_json(signed).encode("utf-8")).hexdigest()


def build_source_plan(
    snapshot: VerifiedSnapshot,
    chunk_index: ChunkIndex,
    metadata_index: MetadataIndex,
    target: DeltaSourceTarget,
    *,
    endpoint_type: str = "STANDARD",
) -> SourcePlan:
    """Build the locked source plan from an already verified snapshot.

    Every row re-derives its text from the verified document bytes and checks
    the chunk text hash, so the plan cannot borrow text from a different
    revision. A partial snapshot is rejected: an index source must be complete,
    while the local baseline/chunk path may still report partial results.
    """
    if not isinstance(snapshot, VerifiedSnapshot):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A verified snapshot is required")
    if not isinstance(chunk_index, ChunkIndex):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A chunk index is required")
    if not isinstance(metadata_index, MetadataIndex):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A metadata index is required")
    if not isinstance(target, DeltaSourceTarget):
        raise _invalid(
            "TARGET_INVALID", "TARGET", "A derived source target is required"
        )
    if snapshot.status != "VERIFIED":
        raise _invalid(
            "SOURCE_SNAPSHOT_PARTIAL",
            "SOURCE",
            "A partial snapshot cannot become an index source",
        )
    if metadata_index.snapshot_sha256 != snapshot.snapshot_sha256:
        raise _invalid(
            "SOURCE_PLAN_MISMATCH",
            "SOURCE",
            "Metadata was projected from a different snapshot",
        )
    if metadata_index.unit_config_sha256 != chunk_index.unit_config_sha256:
        raise _invalid(
            "SOURCE_PLAN_MISMATCH",
            "SOURCE",
            "Metadata and chunks use different unit configurations",
        )
    expected_fields = set(PROJECTED_FIELDS) | {TEXT_COLUMN, "source_contract_version"}
    if set(SOURCE_COLUMN_NAMES) != expected_fields:
        raise _invalid(
            "SOURCE_FIELD_FOREIGN",
            "SOURCE",
            "Source columns do not match the metadata projection allowlist",
        )
    if len(SOURCE_COLUMNS) > MAX_INDEX_COLUMNS:
        raise _invalid(
            "SOURCE_FIELD_FOREIGN",
            "SOURCE",
            "The source exceeds the published index column limit",
        )

    documents_by_revision: dict[tuple[object, ...], VerifiedDocument] = {
        document.revision_key: document for document in snapshot.documents
    }
    total_chunks = sum(len(chunks) for chunks in chunk_index.by_revision.values())
    rows: list[SourceRow] = []
    seen_units: set[str] = set()
    for unit_id, record in sorted(metadata_index.by_unit_id.items()):
        if unit_id in seen_units:
            raise _invalid("SOURCE_DUPLICATE_UNIT", "SOURCE", "A chunk key repeats")
        seen_units.add(unit_id)
        if set(record.fields) != set(PROJECTED_FIELDS):
            raise _invalid(
                "SOURCE_FIELD_FOREIGN",
                "SOURCE",
                "A projected record has fields outside the allowlist",
            )
        document = documents_by_revision.get(record.revision_key)
        if document is None:
            raise _invalid(
                "SOURCE_PLAN_MISMATCH",
                "SOURCE",
                "A chunk lineage does not match a verified document revision",
            )
        fields = dict(record.fields)
        if (
            fields["content_sha256"] != document.content_sha256
            or fields["uri"] != document.uri
            or fields["unit_id"] != unit_id
            or fields["unit_config_sha256"] != chunk_index.unit_config_sha256
            or fields["snapshot_sha256"] != snapshot.snapshot_sha256
        ):
            raise _invalid(
                "SOURCE_HASH_MISMATCH",
                "SOURCE",
                "A chunk lineage does not match its verified snapshot",
            )
        byte_start, byte_end = fields["byte_start"], fields["byte_end"]
        if (
            isinstance(byte_start, bool)
            or isinstance(byte_end, bool)
            or not isinstance(byte_start, int)
            or not isinstance(byte_end, int)
            or not 0 <= byte_start < byte_end <= len(document.content)
        ):
            raise _invalid(
                "SOURCE_SPAN_INVALID", "SOURCE", "A chunk span is outside the document"
            )
        segment = document.content[byte_start:byte_end]
        try:
            text = segment.decode("utf-8")
        except UnicodeDecodeError:
            raise _invalid(
                "SOURCE_SPAN_INVALID", "SOURCE", "A chunk span is not valid UTF-8"
            ) from None
        if sha256(segment).hexdigest() != fields["chunk_text_sha256"]:
            raise _invalid(
                "SOURCE_HASH_MISMATCH", "SOURCE", "A chunk text hash does not match"
            )
        if len(segment) > MAX_EMBEDDING_SOURCE_BYTES:
            raise _invalid(
                "SOURCE_ROW_TOO_LARGE",
                "SOURCE",
                "A chunk exceeds the published embedding source limit",
            )
        values = dict(fields)
        values[TEXT_COLUMN] = text
        values["source_contract_version"] = DELTA_SOURCE_CONTRACT_VERSION
        if _row_size_bytes(values) > MAX_INDEX_ROW_BYTES:
            raise _invalid(
                "SOURCE_ROW_TOO_LARGE",
                "SOURCE",
                "A chunk row exceeds the published Delta Sync row limit",
            )
        _validate_row_values(values, len(rows) + 1)
        rows.append(SourceRow(values))

    if len(rows) != total_chunks or not rows:
        raise _invalid(
            "SOURCE_PLAN_MISMATCH",
            "SOURCE",
            "The plan does not cover exactly the verified chunk index",
        )
    rows.sort(key=lambda row: row.unit_id)
    return SourcePlan(
        target=target,
        batch_id=snapshot.selector.batch_id,
        manifest_version=snapshot.selector.manifest_version,
        snapshot_sha256=snapshot.snapshot_sha256,
        unit_config_sha256=chunk_index.unit_config_sha256,
        metadata_sha256=metadata_index.metadata_sha256,
        rows=tuple(rows),
        rows_sha256=_rows_sha256(
            rows,
            snapshot_sha256=snapshot.snapshot_sha256,
            unit_config_sha256=chunk_index.unit_config_sha256,
        ),
        cdf=cdf_requirement(endpoint_type),
    )


def spark_schema_fields() -> tuple[dict[str, object], ...]:
    """Schema description for the notebook to convert into Spark types."""
    return tuple(
        {
            "name": column.name,
            "sql_type": column.sql_type,
            "nullable": column.nullable,
        }
        for column in SOURCE_COLUMNS
    )


def to_spark_record(row: SourceRow) -> dict[str, object]:
    """Convert canonical strings to values a Spark TimestampType accepts."""
    if not isinstance(row, SourceRow):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A source row is required")
    record: dict[str, object] = {}
    for column in SOURCE_COLUMNS:
        value = row.values[column.name]
        if column.name in _TIMESTAMP_COLUMNS and value is not None:
            value = parse_utc_timestamp(value, column.name)
        elif column.sql_type == "ARRAY<STRING>" and value is not None:
            value = list(value)  # type: ignore[arg-type]
        record[column.name] = value
    return record


def render_create_table_sql(plan: SourcePlan) -> str:
    """DDL for a new project-owned source with the required CDF property."""
    if not isinstance(plan, SourcePlan):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A source plan is required")
    column_lines = [
        f"  {_quote(column.name)} {column.sql_type}"
        + ("" if column.nullable else " NOT NULL")
        for column in SOURCE_COLUMNS
    ]
    properties = {
        "ai_incident_commander.retrieval_contract": DELTA_SOURCE_CONTRACT_VERSION,
        **dict(plan.cdf.table_properties),
    }
    property_sql = ", ".join(
        f"{_sql_literal(name)} = {_sql_literal(value)}"
        for name, value in sorted(properties.items())
    )
    comment = _sql_literal(
        "Project-owned retrieval chunk source derived from one verified snapshot"
    )
    return (
        f"CREATE TABLE IF NOT EXISTS {plan.target.quoted_fqn} (\n"
        + ",\n".join(column_lines)
        + f"\n)\nUSING DELTA\nCOMMENT {comment}\nTBLPROPERTIES ({property_sql})"
    )


def render_enable_cdf_sql(plan: SourcePlan) -> str:
    """The only ALTER this module can plan, and only for its own source table."""
    if not plan.cdf.required:
        raise _invalid(
            "CDF_INVALID", "CDF", "This endpoint type does not require change data feed"
        )
    properties = ", ".join(
        f"{_sql_literal(name)} = {_sql_literal(value)}"
        for name, value in sorted(dict(plan.cdf.table_properties).items())
    )
    return f"ALTER TABLE {plan.target.quoted_fqn} SET TBLPROPERTIES ({properties})"


def render_merge_sql(plan: SourcePlan, staging_view: str = STAGING_VIEW) -> str:
    """Idempotent upsert by primary key; it never deletes or replaces a table."""
    if not isinstance(plan, SourcePlan):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A source plan is required")
    columns = ", ".join(_quote(name) for name in SOURCE_COLUMN_NAMES)
    values = ", ".join(f"source.{_quote(name)}" for name in SOURCE_COLUMN_NAMES)
    updates = ", ".join(
        f"target.{_quote(name)} = source.{_quote(name)}"
        for name in SOURCE_COLUMN_NAMES
        if name != PRIMARY_KEY
    )
    return (
        f"MERGE INTO {plan.target.quoted_fqn} AS target\n"
        f"USING {_quote(staging_view)} AS source\n"
        f"ON target.{_quote(PRIMARY_KEY)} = source.{_quote(PRIMARY_KEY)}\n"
        "WHEN MATCHED AND target."
        + _quote("chunk_text_sha256")
        + " <> source."
        + _quote("chunk_text_sha256")
        + f" THEN UPDATE SET {updates}\n"
        f"WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})"
    )


def render_verification_sql(plan: SourcePlan) -> str:
    """Read-back checks for count, unique key and snapshot/config mixing."""
    return (
        "SELECT COUNT(*) AS row_count,\n"
        f"       COUNT(DISTINCT {_quote(PRIMARY_KEY)}) AS unique_units,\n"
        f"       COUNT(DISTINCT {_quote('snapshot_sha256')}) AS snapshot_versions,\n"
        f"       COUNT(DISTINCT {_quote('unit_config_sha256')}) AS unit_config_versions\n"
        f"FROM {plan.target.quoted_fqn}"
    )


@dataclass(frozen=True)
class TargetState:
    """Observed target state supplied by the notebook; the module never queries UC.

    The notebook reads the state and the module decides whether a write is safe,
    which keeps the guard testable without a workspace.
    """

    exists: bool
    row_count: int = 0
    unique_units: int = 0
    snapshot_versions: tuple[str, ...] = ()
    unit_config_versions: tuple[str, ...] = ()
    latest_delta_version: int | None = None
    properties: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.exists, bool):
            raise _invalid(
                "TARGET_INSPECTION_INVALID", "TARGET", "exists must be boolean"
            )
        for value in (self.row_count, self.unique_units):
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise _invalid(
                    "TARGET_INSPECTION_INVALID", "TARGET", "Counts must be non-negative"
                )
        if self.unique_units > self.row_count:
            raise _invalid(
                "TARGET_INSPECTION_INVALID",
                "TARGET",
                "Unique units cannot exceed the row count",
            )
        for versions in (self.snapshot_versions, self.unit_config_versions):
            if not isinstance(versions, tuple) or any(
                not isinstance(value, str) for value in versions
            ):
                raise _invalid(
                    "TARGET_INSPECTION_INVALID", "TARGET", "Versions must be strings"
                )
        if self.latest_delta_version is not None and (
            isinstance(self.latest_delta_version, bool)
            or not isinstance(self.latest_delta_version, int)
            or self.latest_delta_version < 0
        ):
            raise _invalid(
                "TARGET_INSPECTION_INVALID", "TARGET", "Delta version is invalid"
            )
        if not isinstance(self.properties, Mapping):
            raise _invalid(
                "TARGET_INSPECTION_INVALID", "TARGET", "Properties must be a mapping"
            )
        object.__setattr__(self, "properties", MappingProxyType(dict(self.properties)))


def _decision(
    decision: str,
    reason: str | None,
    can_write: bool,
    cdf: Mapping[str, object],
    actions: Sequence[str],
) -> dict[str, object]:
    return {
        "decision": decision,
        "reason": reason,
        "can_write": can_write,
        "cdf": dict(cdf),
        "actions": list(actions),
    }


def evaluate_target_state(plan: SourcePlan, state: TargetState) -> dict[str, object]:
    """Decide create/merge/idempotent/stop before a single row is written.

    A table holds exactly one snapshot and one unit configuration. Mixing two
    snapshots would make the index's provenance ambiguous, so the guard stops
    and asks for a new owned table instead of deleting or replacing evidence.
    """
    if not isinstance(plan, SourcePlan):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A source plan is required")
    if not isinstance(state, TargetState):
        raise _invalid("TARGET_INVALID", "TARGET", "A target state is required")
    if not state.exists:
        return _decision(
            "CREATE",
            None,
            True,
            cdf_plan(plan.cdf),
            ["create_table", "merge_rows", "verify_readback"],
        )
    cdf = evaluate_cdf(plan.cdf, state.properties)
    if state.unique_units != state.row_count:
        return _decision("STOP", "TARGET_DUPLICATE_KEY", False, cdf, [])
    if state.row_count == 0:
        # An empty owned table is an empty target, not a snapshot conflict.
        needed = plan.cdf.required and cdf["status"] != "SATISFIED"
        return _decision(
            "ENABLE_CDF" if needed else "MERGE_MISSING",
            None,
            True,
            cdf,
            ["enable_cdf", "merge_rows", "verify_readback"]
            if needed
            else ["merge_rows", "verify_readback"],
        )
    if set(state.snapshot_versions) != {plan.snapshot_sha256}:
        return _decision("STOP", "TARGET_SNAPSHOT_CONFLICT", False, cdf, [])
    if set(state.unit_config_versions) != {plan.unit_config_sha256}:
        return _decision("STOP", "TARGET_CONFIG_CONFLICT", False, cdf, [])
    if state.row_count > plan.row_count:
        return _decision("STOP", "TARGET_ROW_CONFLICT", False, cdf, [])
    if plan.cdf.required and cdf["status"] != "SATISFIED":
        return _decision(
            "ENABLE_CDF",
            None,
            True,
            cdf,
            ["enable_cdf", "merge_rows", "verify_readback"],
        )
    if state.row_count == plan.row_count:
        return _decision("IDEMPOTENT", None, True, cdf, ["verify_readback"])
    return _decision(
        "MERGE_MISSING", None, True, cdf, ["merge_rows", "verify_readback"]
    )


def plan_source_table(
    plan: SourcePlan, target_state: TargetState | None
) -> dict[str, object]:
    """Body-free write plan for the notebook and for review.

    ``target_state=None`` means "not inspected", so the decision is
    ``INSPECTION_REQUIRED`` rather than an assumption that the table is empty.
    """
    if not isinstance(plan, SourcePlan):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A source plan is required")
    decision = (
        {
            "decision": "INSPECTION_REQUIRED",
            "reason": None,
            "can_write": False,
            "cdf": cdf_plan(plan.cdf),
            "actions": [],
        }
        if target_state is None
        else evaluate_target_state(plan, target_state)
    )
    return {
        "status": "READY_FOR_DRY_RUN" if decision["can_write"] else "BLOCKED",
        "target": {
            "fqn": plan.target.fqn,
            "primary_key": PRIMARY_KEY,
            "text_column": TEXT_COLUMN,
            "columns": list(SOURCE_COLUMN_NAMES),
            "columns_to_sync": list(COLUMNS_TO_SYNC),
            "row_count": plan.row_count,
            "rows_sha256": plan.rows_sha256,
            "max_chunk_text_bytes": plan.max_chunk_text_bytes,
        },
        "snapshot": {
            "batch_id": plan.batch_id,
            "manifest_version": plan.manifest_version,
            "snapshot_sha256": plan.snapshot_sha256,
            "unit_config_sha256": plan.unit_config_sha256,
            "metadata_sha256": plan.metadata_sha256,
        },
        "cdf": cdf_plan(plan.cdf),
        "target_decision": decision,
        "sql": {
            "create_table": render_create_table_sql(plan),
            "enable_cdf": render_enable_cdf_sql(plan) if plan.cdf.required else None,
            "merge": render_merge_sql(plan),
            "verify": render_verification_sql(plan),
        },
        "resource_actions_executed": False,
    }


def source_plan_summary(
    plan: SourcePlan,
    *,
    native: Mapping[str, object] | None = None,
    readiness: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Shareable summary: hashes, keys and requirements — never chunk text."""
    if not isinstance(plan, SourcePlan):
        raise _invalid("SOURCE_INVALID", "SOURCE", "A source plan is required")
    summary: dict[str, object] = {
        "status": "PREPARED",
        "contract_version": DELTA_SOURCE_CONTRACT_VERSION,
        "target": plan.target.fqn,
        "snapshot": {
            "batch_id": plan.batch_id,
            "manifest_version": plan.manifest_version,
            "snapshot_sha256": plan.snapshot_sha256,
            "unit_config_sha256": plan.unit_config_sha256,
            "metadata_sha256": plan.metadata_sha256,
        },
        "row_count": plan.row_count,
        "rows_sha256": plan.rows_sha256,
        "max_chunk_text_bytes": plan.max_chunk_text_bytes,
        "primary_key": PRIMARY_KEY,
        "text_column": TEXT_COLUMN,
        "columns_to_sync": list(plan.columns_to_sync),
        "cdf": cdf_plan(plan.cdf),
        "resource_actions_executed": False,
    }
    if native is not None:
        summary["native"] = dict(native)
    if readiness is not None:
        summary["readiness"] = dict(readiness)
    return summary


def delta_source_error_summary(error: DeltaSourceError) -> dict[str, object]:
    """A body-free error envelope for a stopped notebook cell."""
    if not isinstance(error, DeltaSourceError):
        raise TypeError("a DeltaSourceError is required")
    return {
        "status": "ERROR",
        "reason_codes": [error.reason_code],
        "stage": error.stage,
        "resource_actions_executed": False,
    }
