"""Spark and Volume adapters for the Bronze notebook.

Only this module talks to the notebook runtime: Spark SQL for the guarded
Bronze tables and ``dbutils.fs`` for the staged fixture. The orchestration in
``bronze_notebook`` decides what may happen and in which order.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from .bronze import (
    BRONZE_TABLE_SPECS,
    BronzeGuardError,
    BronzeInspection,
    BronzeTarget,
    ColumnMetadata,
    TableMetadata,
    render_create_table_sql,
)
from .bronze_records import optional_string
from .config import CONTRACT_VERSION, GENERATOR_VERSION
from .models import SyntheticDataset
from .staged_fixture import (
    MAX_STAGED_FILE_BYTES,
    StagedFile,
    StagedFixtureError,
    validate_batch_id,
)

_INCOMING_BATCH_VIEW = "_incoming_bronze_batch"
_INCOMING_RECORD_VIEW = "_incoming_bronze_record"
_INCOMING_VERSION_VIEW = "_incoming_bronze_source_versions"


class DatabricksBronzeNotebookStore:
    """Read and write only the fixed Bronze tables from a notebook session."""

    def __init__(self, spark: object) -> None:
        self._spark = spark

    def inspect(self, target: BronzeTarget) -> BronzeInspection:
        target.validate()
        identity_rows = self._collect("SELECT current_user() AS runtime_identity")
        if len(identity_rows) != 1 or not isinstance(
            identity_rows[0].get("runtime_identity"), str
        ):
            raise BronzeGuardError("Could not determine the notebook identity")
        current_user = str(identity_rows[0]["runtime_identity"])

        schema_rows = self._collect(
            "SELECT schema_name FROM ai_incident_commander.information_schema.schemata "
            "WHERE schema_name = 'bronze_layer'"
        )
        if not schema_rows:
            return BronzeInspection(current_user, False, ())

        table_rows = self._collect(
            "SELECT table_name, table_type, data_source_format, table_owner, comment "
            "FROM ai_incident_commander.information_schema.tables "
            "WHERE table_schema = 'bronze_layer' "
            "AND table_name IN ('ingest_batch', 'source_record') "
            "ORDER BY table_name"
        )
        metadata: list[TableMetadata] = []
        known_names = {spec.name for spec in BRONZE_TABLE_SPECS}
        for row in table_rows:
            name = optional_string(row.get("table_name"))
            if name is None or name not in known_names:
                raise BronzeGuardError("Bronze table inventory returned an unexpected object")
            columns = tuple(
                self._column_metadata(name, column)
                for column in self._collect(
                    "SELECT column_name, data_type, is_nullable "
                    "FROM ai_incident_commander.information_schema.columns "
                    "WHERE table_schema = 'bronze_layer' "
                    f"AND table_name = '{name}' ORDER BY ordinal_position"
                )
            )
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

    def create_missing(self, target: BronzeTarget, inspection: BronzeInspection) -> None:
        target.validate()
        existing = {table.name for table in inspection.tables}
        for spec in BRONZE_TABLE_SPECS:
            if spec.name not in existing:
                self._spark.sql(render_create_table_sql(spec, target))

    def read_batch_rows(self, batch_id: str) -> Sequence[Mapping[str, object]]:
        literal = _batch_literal(batch_id)
        rows = self._collect(
            "SELECT batch_id, source_name, contract_version, generator_version, seed, "
            "scenario_clock_utc, config_sha256, received_count, status "
            "FROM ai_incident_commander.bronze_layer.ingest_batch "
            f"WHERE batch_id = {literal}"
        )
        # Spark returns TIMESTAMP as a naive datetime in the UTC notebook session.
        for row in rows:
            timestamp = row.get("scenario_clock_utc")
            if isinstance(timestamp, datetime) and timestamp.tzinfo is None:
                row["scenario_clock_utc"] = timestamp.replace(tzinfo=UTC)
        return rows

    def read_source_rows(self, batch_id: str) -> Sequence[Mapping[str, object]]:
        literal = _batch_literal(batch_id)
        return self._collect(
            "SELECT batch_id, source_name, source_record_id, source_version, payload_json, "
            "payload_sha256, sha2(payload_json, 256) AS calculated_payload_sha256 "
            "FROM ai_incident_commander.bronze_layer.source_record "
            f"WHERE batch_id = {literal}"
        )

    def read_source_version_rows(
        self, dataset: SyntheticDataset
    ) -> Sequence[Mapping[str, object]]:
        """Return incoming source key/version rows that already exist with a bad hash.

        The key/version identity is global to Bronze, not batch-scoped: a replay
        under a new batch must still describe the same raw payload. The temporary
        view carries only keys and hashes, never the full uploaded payload set.
        """
        keys = [
            (
                record.source_name,
                record.source_record_id,
                record.source_version,
                record.payload_sha256,
            )
            for record in dataset.records
        ]
        frame = self._spark.createDataFrame(
            keys,
            "source_name STRING, source_record_id STRING, "
            "source_version INT, payload_sha256 STRING",
        )
        frame.createOrReplaceTempView(_INCOMING_VERSION_VIEW)
        try:
            return self._collect(
                "SELECT DISTINCT existing.source_name, existing.source_record_id, "
                "existing.source_version, existing.payload_sha256, "
                "sha2(existing.payload_json, 256) AS calculated_payload_sha256 "
                "FROM ai_incident_commander.bronze_layer.source_record AS existing "
                f"JOIN {_INCOMING_VERSION_VIEW} AS incoming "
                "ON existing.source_name = incoming.source_name "
                "AND existing.source_record_id = incoming.source_record_id "
                "AND existing.source_version = incoming.source_version "
                "WHERE existing.payload_sha256 <> incoming.payload_sha256 "
                "OR sha2(existing.payload_json, 256) <> existing.payload_sha256"
            )
        finally:
            self._spark.catalog.dropTempView(_INCOMING_VERSION_VIEW)

    def merge_batch_manifest(self, dataset: SyntheticDataset) -> None:
        counts = Counter(record.source_name for record in dataset.records)
        rows = [
            (
                dataset.batch_id,
                source_name,
                CONTRACT_VERSION,
                GENERATOR_VERSION,
                dataset.config.seed,
                dataset.config.scenario_clock_utc,
                dataset.config.config_sha256,
                count,
            )
            for source_name, count in sorted(counts.items())
        ]
        frame = self._spark.createDataFrame(
            rows,
            "batch_id STRING, source_name STRING, contract_version STRING, "
            "generator_version STRING, seed BIGINT, scenario_clock_utc TIMESTAMP, "
            "config_sha256 STRING, received_count BIGINT",
        )
        frame.createOrReplaceTempView(_INCOMING_BATCH_VIEW)
        try:
            self._spark.sql(
                "MERGE INTO ai_incident_commander.bronze_layer.ingest_batch AS target "
                f"USING {_INCOMING_BATCH_VIEW} AS incoming "
                "ON target.batch_id = incoming.batch_id "
                "AND target.source_name = incoming.source_name "
                "WHEN NOT MATCHED THEN INSERT (batch_id, source_name, contract_version, "
                "generator_version, seed, scenario_clock_utc, config_sha256, "
                "started_at_utc, completed_at_utc, received_count, quarantined_count, status) "
                "VALUES (incoming.batch_id, incoming.source_name, incoming.contract_version, "
                "incoming.generator_version, incoming.seed, incoming.scenario_clock_utc, "
                "incoming.config_sha256, current_timestamp(), NULL, incoming.received_count, "
                "0, 'STARTED')"
            )
        finally:
            self._spark.catalog.dropTempView(_INCOMING_BATCH_VIEW)

    def merge_source_records(self, dataset: SyntheticDataset) -> None:
        rows = [
            (
                dataset.batch_id,
                record.source_name,
                record.source_record_id,
                record.source_version,
                record.payload_json,
                record.payload_sha256,
            )
            for record in dataset.records
        ]
        frame = self._spark.createDataFrame(
            rows,
            "batch_id STRING, source_name STRING, source_record_id STRING, "
            "source_version INT, payload_json STRING, payload_sha256 STRING",
        )
        frame.createOrReplaceTempView(_INCOMING_RECORD_VIEW)
        try:
            self._spark.sql(
                "MERGE INTO ai_incident_commander.bronze_layer.source_record AS target "
                f"USING {_INCOMING_RECORD_VIEW} AS incoming "
                "ON target.batch_id = incoming.batch_id "
                "AND target.source_name = incoming.source_name "
                "AND target.source_record_id = incoming.source_record_id "
                "AND target.source_version = incoming.source_version "
                "WHEN NOT MATCHED THEN INSERT (batch_id, source_name, source_record_id, "
                "source_version, payload_json, payload_sha256, ingested_at_utc) "
                "VALUES (incoming.batch_id, incoming.source_name, incoming.source_record_id, "
                "incoming.source_version, incoming.payload_json, incoming.payload_sha256, "
                "current_timestamp())"
            )
        finally:
            self._spark.catalog.dropTempView(_INCOMING_RECORD_VIEW)

    def mark_batch_complete(self, dataset: SyntheticDataset) -> None:
        literal = _batch_literal(dataset.batch_id)
        self._spark.sql(
            "UPDATE ai_incident_commander.bronze_layer.ingest_batch "
            "SET completed_at_utc = current_timestamp(), status = 'BRONZE_COMPLETE' "
            f"WHERE batch_id = {literal} AND status = 'STARTED'"
        )

    def _collect(self, statement: str) -> tuple[dict[str, object], ...]:
        return tuple(row.asDict(recursive=True) for row in self._spark.sql(statement).collect())

    @staticmethod
    def _column_metadata(table_name: str, row: Mapping[str, object]) -> ColumnMetadata:
        column_name = optional_string(row.get("column_name"))
        data_type = optional_string(row.get("data_type"))
        nullable_value = optional_string(row.get("is_nullable"))
        if column_name is None or data_type is None or nullable_value is None:
            raise BronzeGuardError(f"{table_name} column metadata is incomplete")
        if nullable_value.upper() not in {"YES", "NO"}:
            raise BronzeGuardError(f"{table_name} column nullability is unknown")
        return ColumnMetadata(
            name=column_name,
            data_type=data_type,
            nullable=nullable_value.upper() == "YES",
        )


class VolumeStagedFiles:
    """Read a staged fixture from a Unity Catalog Volume through ``dbutils``.

    ``dbutils.fs.head`` is used because the serverless notebook probe proved
    that API on the project Volume. Files are bounded by the staged-fixture
    contract, so the read returns the whole file; the caller verifies the
    SHA-256 against the manifest before parsing anything.
    """

    def __init__(self, dbutils: object) -> None:
        self._dbutils = dbutils

    def list(self, directory: str) -> Sequence[StagedFile]:
        staged_files = []
        for entry in self._dbutils.fs.ls(directory):
            is_dir_value = entry.isDir
            is_directory = bool(
                is_dir_value() if callable(is_dir_value) else is_dir_value
            )
            name = entry.name.removesuffix("/") if is_directory else entry.name
            if not name or name in {".", ".."} or "/" in name or "\\" in name:
                raise StagedFixtureError(
                    "staged fixture listing contains a non-child entry"
                )
            expected_path = f"{_volume_path(directory).rstrip('/')}/{name}"
            if _volume_path(entry.path).removesuffix("/") != expected_path:
                raise StagedFixtureError("staged fixture listing contains a non-child path")
            staged_files.append(
                StagedFile(
                    name=name,
                    path=entry.path,
                    size_bytes=entry.size,
                    is_directory=is_directory,
                )
            )
        return tuple(staged_files)

    def read_bytes(self, path: str, size_bytes: int) -> bytes:
        if size_bytes > MAX_STAGED_FILE_BYTES:
            raise StagedFixtureError("staged file exceeds the supported size")
        content = self._dbutils.fs.head(path, size_bytes)
        if not isinstance(content, str):
            raise StagedFixtureError("staged file could not be read as UTF-8 text")
        return content.encode("utf-8")


def _volume_path(path: str) -> str:
    """Normalize the dbutils ``dbfs:`` alias when comparing listing paths."""
    return path.removeprefix("dbfs:")


def _batch_literal(batch_id: str) -> str:
    """Quote a validated batch ID; no other string from input reaches SQL."""
    return f"'{validate_batch_id(batch_id)}'"
