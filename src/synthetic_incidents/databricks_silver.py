"""Guarded SQL Statements API adapter for Silver normalization."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from datetime import datetime
from typing import TypeVar

from .bronze import (
    DEFAULT_BRONZE_TARGET,
    ColumnMetadata,
    TableMetadata,
    sql_select_relation,
    validate_inspection,
)
from .databricks_sql import DatabricksBronzeStore, SqlExecutor
from .silver import parse_offset_timestamp
from .silver_contracts import (
    DEFAULT_SILVER_TARGET,
    QUARANTINE_SPEC,
    QUARANTINE_TABLE,
    SILVER_ALL_TABLE_SPECS,
    SILVER_SCHEMA,
    SILVER_TABLE_SPECS,
    BronzeSourceRow,
    DependencyReference,
    ServiceReference,
    SilverConflictError,
    SilverError,
    SilverInspection,
    SilverPlan,
    SilverReferenceIndex,
    SilverRow,
    SilverTableSpec,
    SilverTarget,
    SourceReference,
    SpanReference,
    _normalize_data_type,
    validate_silver_inspection,
)
from .silver_sql import (
    _sql_string,
    build_merge_sql,
    build_quarantine_merge_sql,
    build_reference_key_relation,
    build_status_merge_sql,
    build_quarantine_lookup_relation,
)

# Spark rejects very large inline VALUES relations at parse time
# (FAILED_TO_PARSE_TOO_COMPLEX); bound every generated relation.
MAX_ROWS_PER_STATEMENT = 1_000

_RowT = TypeVar("_RowT")


def _row_chunks(rows: Sequence[_RowT]) -> Iterator[Sequence[_RowT]]:
    """Yield bounded slices so generated VALUES relations stay parseable."""
    for start in range(0, len(rows), MAX_ROWS_PER_STATEMENT):
        yield rows[start : start + MAX_ROWS_PER_STATEMENT]


class DatabricksSilverStore:
    """Read Bronze and write only guarded, fixed Silver targets."""

    def __init__(self, executor: SqlExecutor) -> None:
        self._executor = executor

    def inspect(self, target: SilverTarget) -> SilverInspection:
        target.validate()
        bronze = DatabricksBronzeStore(self._executor).inspect(DEFAULT_BRONZE_TARGET)
        validate_inspection(DEFAULT_BRONZE_TARGET, bronze, require_all_tables=True)

        schema_rows = self._executor.query(
            "SELECT schema_name FROM ai_incident_commander.information_schema.schemata "
            f"WHERE schema_name = '{SILVER_SCHEMA}'"
        )
        if not schema_rows:
            return SilverInspection(bronze.current_user, False, ())

        table_names = tuple(spec.name for spec in SILVER_ALL_TABLE_SPECS)
        name_list = ", ".join(f"'{name}'" for name in table_names)
        table_rows = self._executor.query(
            "SELECT table_name, table_type, data_source_format, table_owner, comment "
            "FROM ai_incident_commander.information_schema.tables "
            f"WHERE table_schema = '{SILVER_SCHEMA}' AND table_name IN ({name_list}) "
            "ORDER BY table_name"
        )
        metadata: list[TableMetadata] = []
        expected_names = set(table_names)
        for row in table_rows:
            name = _optional_string(row.get("table_name"))
            if name is None:
                raise SilverError("Silver table inventory returned an invalid name")
            if name not in expected_names:
                raise SilverError("Silver table inventory returned an unexpected target")
            raw_columns = self._executor.query(
                "SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale "
                "FROM ai_incident_commander.information_schema.columns "
                f"WHERE table_schema = '{SILVER_SCHEMA}' AND table_name = '{name}' "
                "ORDER BY ordinal_position"
            )
            columns: list[ColumnMetadata] = []
            for column in raw_columns:
                column_name = _optional_string(column.get("column_name"))
                data_type = _optional_string(column.get("data_type"))
                nullable_value = _optional_string(column.get("is_nullable"))
                if column_name is None or data_type is None or nullable_value is None:
                    raise SilverError(f"{name} column metadata is incomplete")
                if nullable_value.upper() not in {"YES", "NO"}:
                    raise SilverError(f"{name} column nullability is unknown")
                if data_type.upper() == "DECIMAL":
                    precision = column.get("numeric_precision")
                    scale = column.get("numeric_scale")
                    if precision is None or scale is None:
                        raise SilverError(f"{name}.{column_name} decimal precision is unknown")
                    data_type = f"DECIMAL({_integer(precision)},{_integer(scale)})"
                columns.append(
                    ColumnMetadata(column_name, data_type, nullable_value.upper() == "YES")
                )
            metadata.append(
                TableMetadata(
                    name=name,
                    table_type=_optional_string(row.get("table_type")) or "",
                    data_source_format=_optional_string(row.get("data_source_format")),
                    owner=_optional_string(row.get("table_owner")),
                    comment=_optional_string(row.get("comment")),
                    columns=tuple(columns),
                )
            )
        return SilverInspection(bronze.current_user, True, tuple(metadata))

    def load_source_rows(self, batch_id: str) -> tuple[BronzeSourceRow, ...]:
        if not batch_id.strip():
            raise ValueError("batch_id must not be empty")
        bronze_target = DEFAULT_BRONZE_TARGET
        bronze_target.validate()
        manifest_rows = self._executor.query(
            "SELECT source_name, contract_version, generator_version, seed, received_count, status "
            f"FROM {bronze_target.table_fqn(bronze_target.ingest_batch_table)} "
            f"WHERE batch_id = {_sql_string(batch_id)} ORDER BY source_name"
        )
        if not manifest_rows:
            raise SilverError("The requested batch has no Bronze manifest rows")
        manifests: dict[str, tuple[str, str, int, int, str]] = {}
        for row in manifest_rows:
            source_name = _optional_string(row.get("source_name"))
            contract_version = _optional_string(row.get("contract_version"))
            generator_version = _optional_string(row.get("generator_version"))
            seed = _integer(row.get("seed"))
            received_count = _integer(row.get("received_count"))
            status = _optional_string(row.get("status"))
            if (
                source_name is None
                or contract_version is None
                or generator_version is None
                or seed is None
                or received_count is None
                or status is None
            ):
                raise SilverError("The Bronze manifest contains incomplete metadata")
            if source_name in manifests:
                raise SilverConflictError("The Bronze manifest contains duplicate source rows")
            if received_count <= 0:
                raise SilverConflictError("The Bronze manifest has a non-positive source count")
            if status not in {"BRONZE_COMPLETE", "SILVER_COMPLETE", "PARTIAL"}:
                raise SilverError("The requested batch is not complete through Bronze")
            manifests[source_name] = (
                contract_version,
                generator_version,
                seed,
                received_count,
                status,
            )

        selected_rows = self._executor.query(
            "SELECT r.batch_id, r.source_name, r.source_record_id, r.source_version, "
            "r.payload_json, r.payload_sha256, r.ingested_at_utc, "
            "b.contract_version, b.generator_version, b.seed, b.received_count, b.status "
            f"FROM {bronze_target.table_fqn(bronze_target.source_record_table)} AS r "
            f"JOIN {bronze_target.table_fqn(bronze_target.ingest_batch_table)} AS b "
            "ON r.batch_id = b.batch_id AND r.source_name = b.source_name "
            f"WHERE r.batch_id = {_sql_string(batch_id)} "
            "ORDER BY r.source_name, r.source_record_id, r.source_version"
        )
        selected = tuple(self._source_row(row) for row in selected_rows)
        selected_counts = Counter(row.source_name for row in selected)
        if set(selected_counts) != set(manifests):
            raise SilverConflictError("The Bronze manifest and source rows have different source names")
        for source_name, (_, _, _, count, _) in manifests.items():
            if selected_counts[source_name] != count:
                raise SilverConflictError(
                    f"The Bronze source row count does not match its manifest for {source_name}"
                )

        key_relation = (
            "(SELECT DISTINCT source_name, source_record_id, source_version "
            f"FROM {bronze_target.table_fqn(bronze_target.source_record_table)} "
            f"WHERE batch_id = {_sql_string(batch_id)})"
        )
        candidates = self._executor.query(
            "SELECT r.batch_id, r.source_name, r.source_record_id, r.source_version, "
            "r.payload_json, r.payload_sha256, r.ingested_at_utc, "
            "b.contract_version, b.generator_version, b.seed, b.received_count, b.status "
            f"FROM {bronze_target.table_fqn(bronze_target.source_record_table)} AS r "
            f"JOIN {bronze_target.table_fqn(bronze_target.ingest_batch_table)} AS b "
            "ON r.batch_id = b.batch_id AND r.source_name = b.source_name "
            f"JOIN {key_relation} AS selected ON r.source_name = selected.source_name "
            "AND r.source_record_id = selected.source_record_id "
            "AND r.source_version = selected.source_version "
            "WHERE b.status IN ('BRONZE_COMPLETE', 'SILVER_COMPLETE', 'PARTIAL') "
            "ORDER BY r.source_name, r.source_record_id, r.source_version, r.batch_id"
        )
        result = tuple(self._source_row(row) for row in candidates)
        selected_source_keys = {
            (row.source_name, row.source_record_id, row.source_version) for row in selected
        }
        found_source_keys = {
            (row.source_name, row.source_record_id, row.source_version)
            for row in result
            if row.batch_id == batch_id
        }
        if not selected_source_keys.issubset(found_source_keys):
            raise SilverConflictError(
                "A selected Bronze source row is missing from the complete-batch lookup"
            )
        return result

    def load_references(self, inspection: SilverInspection) -> SilverReferenceIndex:
        existing = validate_silver_inspection(DEFAULT_SILVER_TARGET, inspection)
        services: list[ServiceReference] = []
        dependencies: list[DependencyReference] = []
        incidents: set[str] = set()
        spans: set[SpanReference] = set()
        evidence: set[SourceReference] = set()
        source_key_counts: Counter[SourceReference] = Counter()

        if "service" in existing:
            rows = self._executor.query(
                "SELECT environment_id, service_id, valid_from_utc, valid_to_utc, "
                "source_name, source_record_id, source_version, source_batch_id "
                f"FROM {DEFAULT_SILVER_TARGET.table_fqn('service')}"
            )
            for row in rows:
                source = _source_reference(row)
                valid_from = _timestamp(row.get("valid_from_utc"), "service.valid_from_utc")
                valid_to = _optional_timestamp(row.get("valid_to_utc"), "service.valid_to_utc")
                environment = _required_string(row.get("environment_id"), "service.environment_id")
                service_id = _required_string(row.get("service_id"), "service.service_id")
                services.append(
                    ServiceReference(
                        environment,
                        service_id,
                        valid_from,
                        valid_to,
                        source,
                        _optional_string(row.get("source_batch_id")),
                    )
                )

        if "service_dependency" in existing:
            rows = self._executor.query(
                "SELECT environment_id, caller_service_id, dependency_service_id, "
                "valid_from_utc, valid_to_utc, source_name, source_record_id, source_version, "
                "source_batch_id "
                f"FROM {DEFAULT_SILVER_TARGET.table_fqn('service_dependency')}"
            )
            for row in rows:
                source = _source_reference(row)
                dependencies.append(
                    DependencyReference(
                        _required_string(row.get("environment_id"), "service_dependency.environment_id"),
                        _required_string(row.get("caller_service_id"), "service_dependency.caller_service_id"),
                        _required_string(row.get("dependency_service_id"), "service_dependency.dependency_service_id"),
                        _timestamp(row.get("valid_from_utc"), "service_dependency.valid_from_utc"),
                        _optional_timestamp(row.get("valid_to_utc"), "service_dependency.valid_to_utc"),
                        source,
                        _optional_string(row.get("source_batch_id")),
                    )
                )

        if "incident" in existing:
            rows = self._executor.query(
                "SELECT incident_id FROM "
                f"{DEFAULT_SILVER_TARGET.table_fqn('incident')}"
            )
            incidents.update(
                _required_string(row.get("incident_id"), "incident.incident_id") for row in rows
            )
        if "trace_span" in existing:
            rows = self._executor.query(
                "SELECT trace_id, span_id FROM "
                f"{DEFAULT_SILVER_TARGET.table_fqn('trace_span')}"
            )
            spans.update(
                SpanReference(
                    _required_string(row.get("trace_id"), "trace_span.trace_id"),
                    _required_string(row.get("span_id"), "trace_span.span_id"),
                )
                for row in rows
            )

        for spec in SILVER_TABLE_SPECS:
            if spec.name not in existing:
                continue
            rows = self._executor.query(
                f"SELECT source_name, source_record_id, source_version FROM "
                f"{DEFAULT_SILVER_TARGET.table_fqn(spec.name)}"
            )
            for row in rows:
                source = _source_reference(row)
                source_key_counts[source] += 1
                evidence.add(source)
        if any(count > 1 for count in source_key_counts.values()):
            raise SilverConflictError("Existing Silver rows contain duplicate source references")

        return SilverReferenceIndex(
            services=tuple(services),
            dependencies=tuple(dependencies),
            incidents=frozenset(incidents),
            spans=frozenset(spans),
            evidence=frozenset(evidence),
        )

    def preflight(self, plan: SilverPlan, inspection: SilverInspection) -> None:
        existing = validate_silver_inspection(plan.target, inspection)
        grouped = _group_rows_by_table(plan.normalized_rows)
        for table_name, rows in grouped.items():
            if table_name not in existing:
                continue
            spec = next(spec for spec in SILVER_TABLE_SPECS if spec.name == table_name)
            key_columns = spec.business_key + ("source_version",)
            condition = " AND ".join(
                f"target.{name} = incoming.{name}" for name in key_columns
            )
            result: list[Mapping[str, object]] = []
            for chunk in _row_chunks(rows):
                relation, columns = build_reference_key_relation(chunk)
                result.extend(
                    self._executor.query(
                        "SELECT target.business_sha256 AS existing_business_sha256, "
                        "incoming.business_sha256 AS incoming_business_sha256 "
                        f"FROM {plan.target.table_fqn(table_name)} AS target "
                        f"JOIN {relation} AS incoming ON {condition}"
                    )
                )
            if len(result) > len(rows):
                raise SilverConflictError(f"{table_name} contains duplicate existing business keys")
            if any(
                _required_string(row.get("existing_business_sha256"), "existing business hash")
                != _required_string(row.get("incoming_business_sha256"), "incoming business hash")
                for row in result
            ):
                raise SilverConflictError(
                    f"{table_name} already has a different business hash for the same key/version"
                )

        if plan.quarantine_rows and QUARANTINE_TABLE in existing:
            key_columns = QUARANTINE_SPEC.business_key
            condition = " AND ".join(
                f"target.{name} = incoming.{name}" for name in key_columns
            )
            target_fqn = plan.target.table_fqn(QUARANTINE_TABLE)
            matches: list[Mapping[str, object]] = []
            differences: list[Mapping[str, object]] = []
            for chunk in _row_chunks(plan.quarantine_rows):
                relation = build_quarantine_lookup_relation(chunk)
                matches.extend(
                    self._executor.query(
                        "SELECT target.source_name FROM "
                        f"{target_fqn} AS target JOIN {relation} AS incoming ON {condition}"
                    )
                )
                differences.extend(
                    self._executor.query(
                        "SELECT target.source_name FROM "
                        f"{target_fqn} AS target JOIN {relation} AS incoming ON {condition} "
                        "WHERE target.source_batch_id <> incoming.source_batch_id "
                        "OR target.payload_sha256 <> incoming.payload_sha256 "
                        "OR target.source_available_at_utc <> incoming.source_available_at_utc "
                        "OR target.ingested_at_utc <> incoming.ingested_at_utc "
                        "OR target.detail <> incoming.detail"
                    )
                )
            if len(matches) > len(plan.quarantine_rows):
                raise SilverConflictError("Quarantine contains duplicate existing source/rule keys")
            if differences:
                raise SilverConflictError(
                    "Quarantine already has different lineage or rule detail for the same key"
                )


    def create_missing(self, inspection: SilverInspection) -> None:
        existing = validate_silver_inspection(DEFAULT_SILVER_TARGET, inspection)
        for spec in SILVER_ALL_TABLE_SPECS:
            if spec.name not in existing:
                self._executor.execute(_create_table_sql(spec))

    def merge_normalized(self, plan: SilverPlan) -> None:
        for table_name, rows in _group_rows_by_table(plan.normalized_rows).items():
            spec = next(spec for spec in SILVER_TABLE_SPECS if spec.name == table_name)
            for chunk in _row_chunks(rows):
                self._executor.execute(build_merge_sql(spec, plan.target, chunk))

    def merge_quarantine(self, plan: SilverPlan) -> None:
        if plan.quarantine_rows:
            for chunk in _row_chunks(plan.quarantine_rows):
                self._executor.execute(build_quarantine_merge_sql(plan.target, chunk))

    def update_batch_status(self, plan: SilverPlan) -> None:
        self._executor.execute(build_status_merge_sql(plan))

    def verify(self, plan: SilverPlan) -> None:
        for table_name, rows in _group_rows_by_table(plan.normalized_rows).items():
            spec = next(spec for spec in SILVER_TABLE_SPECS if spec.name == table_name)
            key_columns = spec.business_key + ("source_version",)
            condition = " AND ".join(
                f"target.{name} = incoming.{name}" for name in key_columns
            )
            result: list[Mapping[str, object]] = []
            for chunk in _row_chunks(rows):
                relation, _ = build_reference_key_relation(chunk)
                result.extend(
                    self._executor.query(
                        "SELECT target.business_sha256 AS existing_business_sha256, "
                        "incoming.business_sha256 AS incoming_business_sha256 "
                        f"FROM {plan.target.table_fqn(table_name)} AS target "
                        f"JOIN {relation} AS incoming ON {condition}"
                    )
                )
            if len(result) != len(rows) or any(
                _required_string(row.get("existing_business_sha256"), "stored business hash")
                != _required_string(row.get("incoming_business_sha256"), "expected business hash")
                for row in result
            ):
                raise SilverConflictError(f"Silver read-back failed for {table_name}")

        self._verify_quarantine(plan)
        status_rows = self._executor.query(
            "SELECT source_name, status, quarantined_count "
            f"FROM ai_incident_commander.bronze_layer.ingest_batch "
            f"WHERE batch_id = {_sql_string(plan.batch_id)} ORDER BY source_name"
        )
        actual_status = {
            _required_string(row.get("source_name"), "batch source"): (
                _required_string(row.get("status"), "batch status"),
                _integer(row.get("quarantined_count")),
            )
            for row in status_rows
        }
        expected_status = {
            source_name: (
                "PARTIAL" if plan.quarantined_by_source.get(source_name, 0) else "SILVER_COMPLETE",
                plan.quarantined_by_source.get(source_name, 0),
            )
            for source_name in plan.received_by_source
        }
        if actual_status != expected_status:
            raise SilverConflictError("Silver status read-back does not match the planned result")

    def _verify_quarantine(self, plan: SilverPlan) -> None:
        if not plan.quarantine_rows:
            return
        result: list[Mapping[str, object]] = []
        for chunk in _row_chunks(plan.quarantine_rows):
            relation = sql_select_relation(
                [
                    (
                        _sql_string(row.source_name),
                        _sql_string(row.source_record_id),
                        str(row.source_version),
                        _sql_string(row.rule_code),
                    )
                    for row in chunk
                ],
                ("source_name", "source_record_id", "source_version", "rule_code"),
            )
            result.extend(
                self._executor.query(
                    "SELECT target.source_name, target.source_record_id, target.source_version, "
                    "target.rule_code, target.source_batch_id, target.payload_sha256, target.detail "
                    f"FROM {plan.target.table_fqn(QUARANTINE_TABLE)} AS target "
                    f"JOIN {relation} AS incoming ON target.source_name = incoming.source_name "
                    "AND target.source_record_id = incoming.source_record_id "
                    "AND target.source_version = incoming.source_version "
                    "AND target.rule_code = incoming.rule_code"
                )
            )
        expected = {
            (
                row.source_name,
                row.source_record_id,
                row.source_version,
                row.rule_code,
                row.source_batch_id,
                row.payload_sha256,
                row.detail,
            )
            for row in plan.quarantine_rows
        }
        actual_rows = [
            (
                _required_string(row.get("source_name"), "quarantine source"),
                _required_string(row.get("source_record_id"), "quarantine source ID"),
                _integer(row.get("source_version")),
                _required_string(row.get("rule_code"), "quarantine rule"),
                _required_string(row.get("source_batch_id"), "quarantine batch"),
                _required_string(row.get("payload_sha256"), "quarantine payload hash"),
                _required_string(row.get("detail"), "quarantine detail"),
            )
            for row in result
        ]
        actual = set(actual_rows)
        if len(actual_rows) != len(expected) or actual != expected:
            raise SilverConflictError("Quarantine read-back does not match the planned source references")

    def _source_row(self, row: Mapping[str, object]) -> BronzeSourceRow:
        batch_id = _required_string(row.get("batch_id"), "batch_id")
        source_name = _required_string(row.get("source_name"), "source_name")
        source_record_id = _required_string(row.get("source_record_id"), "source_record_id")
        source_version = _integer(row.get("source_version"))
        payload_json = _required_string(row.get("payload_json"), "payload_json")
        payload_sha256 = _required_string(row.get("payload_sha256"), "payload_sha256")
        ingested_at = _timestamp(row.get("ingested_at_utc"), "ingested_at_utc")
        contract_version = _required_string(row.get("contract_version"), "contract_version")
        generator_version = _required_string(row.get("generator_version"), "generator_version")
        seed = _integer(row.get("seed"))
        received_count = _integer(row.get("received_count"))
        status = _required_string(row.get("status"), "batch status")
        return BronzeSourceRow(
            batch_id=batch_id,
            source_name=source_name,
            source_record_id=source_record_id,
            source_version=source_version,
            payload_json=payload_json,
            payload_sha256=payload_sha256,
            ingested_at_utc=ingested_at,
            contract_version=contract_version,
            generator_version=generator_version,
            seed=seed,
            received_count=received_count,
            batch_status=status,
        )


def _group_rows_by_table(rows: Sequence[SilverRow]) -> dict[str, tuple[SilverRow, ...]]:
    grouped: dict[str, list[SilverRow]] = {}
    for row in rows:
        grouped.setdefault(row.table_name, []).append(row)
    return {name: tuple(values) for name, values in grouped.items()}



def _create_table_sql(spec: SilverTableSpec) -> str:
    if spec not in SILVER_ALL_TABLE_SPECS:
        raise SilverError("Cannot create an unapproved Silver object")
    columns = ",\n  ".join(
        f"{column.name} {column.data_type}"
        + ("" if column.nullable else " NOT NULL")
        for column in spec.columns
    )
    return (
        f"CREATE TABLE {DEFAULT_SILVER_TARGET.table_fqn(spec.name)} (\n  {columns}\n) "
        f"USING DELTA COMMENT '{spec.owner_comment}'"
    )


def _source_reference(row: Mapping[str, object]) -> SourceReference:
    return SourceReference(
        _required_string(row.get("source_name"), "source_name"),
        _required_string(row.get("source_record_id"), "source_record_id"),
        _integer(row.get("source_version")),
    )


def _required_string(value: object, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise SilverError(f"{label} is missing or invalid")
    return value


def _optional_string(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _integer(value: object) -> int:
    if isinstance(value, bool):
        raise SilverError("A SQL result contained an invalid integer")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            pass
    raise SilverError("A SQL result contained an invalid integer")


def _timestamp(value: object, label: str) -> datetime:
    try:
        return parse_offset_timestamp(value, label)
    except ValueError as error:
        raise SilverError(f"{label} returned an invalid timestamp") from error


def _optional_timestamp(value: object, label: str) -> datetime | None:
    return None if value is None else _timestamp(value, label)
