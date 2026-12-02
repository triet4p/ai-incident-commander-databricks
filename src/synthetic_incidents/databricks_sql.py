"""Databricks CLI Statements API adapter for guarded Bronze writes."""

from __future__ import annotations

import json
import subprocess
import tempfile
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol, cast

from .bronze import (
    BRONZE_TABLE_SPECS,
    BronzeGuardError,
    BronzeInspection,
    BronzePlan,
    BronzeStore,
    BronzeTarget,
    ColumnMetadata,
    TableMetadata,
    _sql_string,
    sql_select_relation,
    render_create_table_sql,
)
from .bronze_records import (
    optional_string,
    validate_persisted_batches,
    validate_persisted_records,
    validate_source_version_payloads,
)



class SqlExecutor(Protocol):
    """The minimal SQL operations shared by warehouse and notebook stores."""

    def query(self, statement: str) -> list[dict[str, object]]: ...

    def execute(self, statement: str) -> None: ...

class DatabricksStatementError(RuntimeError):
    """A Databricks CLI or SQL Statement API operation failed."""


class DatabricksCliSqlExecutor:
    """Submit SQL through the CLI's authenticated stable Statements API v1."""

    def __init__(
        self,
        profile: str,
        warehouse_id: str,
        *,
        timeout_seconds: float = 900,
        poll_interval_seconds: float = 1,
    ) -> None:
        if not profile.strip():
            raise ValueError("A Databricks CLI profile is required")
        if not warehouse_id.strip():
            raise ValueError("An explicit SQL warehouse ID is required")
        if timeout_seconds <= 0 or poll_interval_seconds <= 0:
            raise ValueError("SQL execution timeout and polling interval must be positive")
        self._profile = profile
        self._warehouse_id = warehouse_id
        self._timeout_seconds = timeout_seconds
        self._poll_interval_seconds = poll_interval_seconds

    def query(self, statement: str) -> list[dict[str, object]]:
        response = self._submit(statement)
        manifest = _mapping(response.get("manifest"), "statement manifest")
        schema = _mapping(manifest.get("schema"), "statement result schema")
        raw_columns = schema.get("columns")
        if not isinstance(raw_columns, list):
            raise DatabricksStatementError("Statement result did not include column metadata")
        column_names: list[str] = []
        for raw_column in raw_columns:
            column = _mapping(raw_column, "statement result column")
            name = column.get("name")
            if not isinstance(name, str):
                raise DatabricksStatementError("Statement result contains an invalid column name")
            column_names.append(name)
        if manifest.get("truncated") is True:
            raise DatabricksStatementError("Statement result was truncated; ingestion stopped safely")
        total_chunks = manifest.get("total_chunk_count", 0)
        if isinstance(total_chunks, int) and total_chunks > 1:
            raise DatabricksStatementError("Statement result exceeded one inline chunk; ingestion stopped safely")
        result_value = response.get("result")
        if result_value is None:
            return []
        result = _mapping(result_value, "statement result")
        raw_rows = result.get("data_array", [])
        if not isinstance(raw_rows, list):
            raise DatabricksStatementError("Statement result rows are not an array")
        rows: list[dict[str, object]] = []
        for raw_row in raw_rows:
            if not isinstance(raw_row, list) or len(raw_row) != len(column_names):
                raise DatabricksStatementError("Statement result row does not match its schema")
            rows.append(dict(zip(column_names, cast(list[object], raw_row), strict=True)))
        expected_rows = manifest.get("total_row_count")
        if isinstance(expected_rows, int) and expected_rows != len(rows):
            raise DatabricksStatementError("Statement result was incomplete; ingestion stopped safely")
        return rows

    def execute(self, statement: str) -> None:
        self._submit(statement)

    def _submit(self, statement: str) -> dict[str, object]:
        request: dict[str, object] = {
            "statement": statement,
            "warehouse_id": self._warehouse_id,
            "wait_timeout": "50s",
            "on_wait_timeout": "CONTINUE",
            "format": "JSON_ARRAY",
            "disposition": "INLINE",
        }
        response = self._api_call("post", "/api/2.0/sql/statements", request)
        statement_id = response.get("statement_id")
        if not isinstance(statement_id, str):
            raise DatabricksStatementError("Databricks did not return a statement ID")
        deadline = time.monotonic() + self._timeout_seconds
        while True:
            status = _mapping(response.get("status"), "statement status")
            state = status.get("state")
            if state == "SUCCEEDED":
                return response
            if state not in {"PENDING", "RUNNING"}:
                error = status.get("error")
                details = ""
                if isinstance(error, dict):
                    message = error.get("message")
                    if isinstance(message, str):
                        details = f": {message}"
                raise DatabricksStatementError(f"Databricks SQL statement ended in state {state!r}{details}")
            if time.monotonic() >= deadline:
                raise TimeoutError("Databricks SQL statement exceeded the configured timeout")
            time.sleep(self._poll_interval_seconds)
            response = self._api_call("get", f"/api/2.0/sql/statements/{statement_id}", None)

    def _api_call(
        self,
        method: str,
        endpoint: str,
        request: Mapping[str, object] | None,
    ) -> dict[str, object]:
        scratch = Path(".tmp")
        scratch.mkdir(parents=True, exist_ok=True)
        request_path: Path | None = None
        command = ["databricks", "-p", self._profile, "-o", "json", "api", method, endpoint]
        try:
            if request is not None:
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", suffix=".json", prefix="bronze-statement-",
                    dir=scratch, delete=False,
                ) as request_file:
                    json.dump(request, request_file, ensure_ascii=False, separators=(",", ":"))
                    request_path = Path(request_file.name)
                command.extend(["--json", f"@{request_path}"])
            try:
                completed = subprocess.run(
                    command, check=False, capture_output=True, text=True, encoding="utf-8",
                    timeout=self._timeout_seconds,
                )
            except subprocess.TimeoutExpired as error:
                raise TimeoutError("Databricks CLI API request exceeded the configured timeout") from error
            except OSError as error:
                raise DatabricksStatementError(
                    "Databricks CLI could not be started; install it and verify the named profile"
                ) from error
            if completed.returncode != 0:
                details = completed.stderr.strip() or f"CLI exited with code {completed.returncode}"
                raise DatabricksStatementError(f"Databricks CLI API request failed: {details}")
            try:
                return _mapping(json.loads(completed.stdout), "Databricks API response")
            except (json.JSONDecodeError, DatabricksStatementError) as error:
                raise DatabricksStatementError("Databricks CLI returned an unreadable API response") from error
        finally:
            if request_path is not None:
                request_path.unlink(missing_ok=True)


class DatabricksBronzeStore(BronzeStore):
    """Read and write only the fixed Bronze tables through SQL statements."""

    def __init__(self, executor: SqlExecutor) -> None:
        self._executor = executor

    def inspect(self, target: BronzeTarget) -> BronzeInspection:
        target.validate()
        identity_rows = self._executor.query("SELECT current_user() AS runtime_identity")
        current_user_value = (
            identity_rows[0].get("runtime_identity") if len(identity_rows) == 1 else None
        )
        if not isinstance(current_user_value, str):
            raise BronzeGuardError("Could not determine the SQL warehouse identity")
        current_user = current_user_value
        schema_rows = self._executor.query(
            "SELECT schema_name FROM ai_incident_commander.information_schema.schemata "
            "WHERE schema_name = 'bronze_layer'"
        )
        if not schema_rows:
            return BronzeInspection(current_user, False, ())
        table_rows = self._executor.query(
            "SELECT table_name, table_type, data_source_format, table_owner, comment "
            "FROM ai_incident_commander.information_schema.tables "
            "WHERE table_schema = 'bronze_layer' AND table_name IN ('ingest_batch', 'source_record') "
            "ORDER BY table_name"
        )
        metadata: list[TableMetadata] = []
        known_names = {spec.name for spec in BRONZE_TABLE_SPECS}
        for row in table_rows:
            name = optional_string(row.get("table_name"))
            if name is None:
                raise BronzeGuardError("Bronze table inventory returned an invalid name")
            columns: tuple[ColumnMetadata, ...] = ()
            if name in known_names:
                raw_columns = self._executor.query(
                    "SELECT column_name, data_type, is_nullable "
                    "FROM ai_incident_commander.information_schema.columns "
                    "WHERE table_schema = 'bronze_layer' "
                    f"AND table_name = '{name}' ORDER BY ordinal_position"
                )
                parsed_columns: list[ColumnMetadata] = []
                for column in raw_columns:
                    column_name = optional_string(column.get("column_name"))
                    data_type = optional_string(column.get("data_type"))
                    nullable_value = optional_string(column.get("is_nullable"))
                    if column_name is None or data_type is None or nullable_value is None:
                        raise BronzeGuardError(f"{name} column metadata is incomplete")
                    if nullable_value.upper() not in {"YES", "NO"}:
                        raise BronzeGuardError(f"{name} column nullability is unknown")
                    parsed_columns.append(
                        ColumnMetadata(column_name, data_type, nullable_value.upper() == "YES")
                    )
                columns = tuple(parsed_columns)
            metadata.append(
                TableMetadata(
                    name=name,
                    table_type=optional_string(row.get("table_type")) or "",
                    data_source_format=optional_string(row.get("data_source_format")),
                    owner=optional_string(row.get("table_owner")),
                    comment=optional_string(row.get("comment")),
                    columns=columns,
                )
            )
        return BronzeInspection(current_user, True, tuple(metadata))

    def preflight(self, plan: BronzePlan, inspection: BronzeInspection) -> None:
        plan.target.validate()
        existing = {table.name for table in inspection.tables}
        dataset = plan.dataset
        if "ingest_batch" in existing:
            batch_rows = self._executor.query(
                "SELECT batch_id, source_name, contract_version, generator_version, seed, "
                "scenario_clock_utc, config_sha256, received_count, status "
                f"FROM {plan.target.table_fqn('ingest_batch')} "
                f"WHERE batch_id = {_sql_string(dataset.batch_id)}"
            )
            validate_persisted_batches(dataset, batch_rows)
        if "source_record" in existing:
            source_rows = self._executor.query(
                "SELECT source_name, source_record_id, source_version, payload_json, payload_sha256 "
                f"FROM {plan.target.table_fqn('source_record')} "
                f"WHERE batch_id = {_sql_string(dataset.batch_id)}"
            )
            validate_persisted_records(dataset, source_rows, allow_missing=True)
            incoming_keys = [
                (
                    _sql_string(record.source_name),
                    _sql_string(record.source_record_id),
                    str(record.source_version),
                    _sql_string(record.payload_sha256),
                )
                for record in dataset.records
            ]
            incoming_relation = sql_select_relation(
                incoming_keys,
                ("source_name", "source_record_id", "source_version", "payload_sha256"),
            )
            conflicting_versions = self._executor.query(
                "SELECT DISTINCT existing.source_name, existing.source_record_id, "
                "existing.source_version, existing.payload_sha256, "
                "sha2(existing.payload_json, 256) AS calculated_payload_sha256 "
                f"FROM {plan.target.table_fqn('source_record')} AS existing "
                f"JOIN {incoming_relation} AS incoming "
                "ON existing.source_name = incoming.source_name "
                "AND existing.source_record_id = incoming.source_record_id "
                "AND existing.source_version = incoming.source_version "
                "WHERE existing.payload_sha256 <> incoming.payload_sha256 "
                "OR sha2(existing.payload_json, 256) <> existing.payload_sha256"
            )
            validate_source_version_payloads(dataset, conflicting_versions)

    def create_missing(self, plan: BronzePlan, inspection: BronzeInspection) -> None:
        plan.target.validate()
        existing = {table.name for table in inspection.tables}
        for spec in BRONZE_TABLE_SPECS:
            if spec.name not in existing:
                self._executor.execute(render_create_table_sql(spec, plan.target))

    def merge_batch_manifest(self, plan: BronzePlan) -> None:
        plan.target.validate()
        self._executor.execute(plan.manifest_merge_sql)

    def merge_source_records(self, plan: BronzePlan) -> None:
        plan.target.validate()
        self._executor.execute(plan.source_merge_sql)

    def verify(self, plan: BronzePlan, *, require_complete: bool) -> None:
        target = plan.target
        target.validate()
        batch_rows = self._executor.query(
            "SELECT batch_id, source_name, contract_version, generator_version, seed, "
            "scenario_clock_utc, config_sha256, received_count, status "
            f"FROM {target.table_fqn('ingest_batch')} "
            f"WHERE batch_id = {_sql_string(plan.dataset.batch_id)}"
        )
        validate_persisted_batches(
            plan.dataset,
            batch_rows,
            allow_missing=False,
            require_complete=require_complete,
        )
        source_rows = self._executor.query(
            "SELECT batch_id, source_name, source_record_id, source_version, payload_json, "
            "payload_sha256, sha2(payload_json, 256) AS calculated_payload_sha256 "
            f"FROM {target.table_fqn('source_record')} "
            f"WHERE batch_id = {_sql_string(plan.dataset.batch_id)}"
        )
        validate_persisted_records(
            plan.dataset,
            source_rows,
            allow_missing=False,
            include_batch_id=True,
        )

    def mark_batches_complete(self, plan: BronzePlan) -> None:
        plan.target.validate()
        self._executor.execute(
            f"UPDATE {plan.target.table_fqn('ingest_batch')} "
            "SET completed_at_utc = CURRENT_TIMESTAMP(), status = 'BRONZE_COMPLETE' "
            f"WHERE batch_id = {_sql_string(plan.dataset.batch_id)} AND status = 'STARTED'"
        )


def _mapping(value: object, label: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise DatabricksStatementError(f"{label} is not an object")
    return cast(Mapping[str, object], value)
