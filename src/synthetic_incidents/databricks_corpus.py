"""Guarded Databricks Volume and SQL adapter for retrieval corpus publication."""

from __future__ import annotations

import base64
import json
import re
import subprocess
import tempfile
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

from .bronze import ColumnMetadata, TableMetadata
from .corpus import (
    CorpusConflictError,
    CorpusGuardError,
    CorpusWorkspaceError,
    validate_corpus_inspection,
)
from .corpus_contracts import (
    BRONZE_SCHEMA,
    CORPUS_DOCUMENT_TABLE,
    CORPUS_VOLUME_COMMENT,
    CORPUS_VOLUME_DBFS_URI,
    CORPUS_VOLUME_NAME,
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
    GOLD_SCHEMA,
    MAX_CORPUS_DOCUMENTS,
    PROJECT_CATALOG,
    RETRIEVAL_MANIFEST_TABLE,
    CorpusInspection,
    CorpusManifestRow,
    CorpusPlan,
    CorpusVolumeMetadata,
)
from .corpus_sql import (
    build_create_manifest_sql,
    build_invalid_manifest_query_sql,
    build_manifest_query_sql,
    build_merge_manifest_sql,
)
from .databricks_silver import DatabricksSilverStore
from .databricks_sql import DatabricksCliSqlExecutor
from .silver import parse_offset_timestamp
from .silver_contracts import DEFAULT_SILVER_TARGET, SILVER_TABLES_BY_NAME, SilverRow, validate_silver_inspection


_DOC_SPEC = SILVER_TABLES_BY_NAME[CORPUS_DOCUMENT_TABLE]
_SAFE_CORPUS_FILENAME = re.compile(
    r"[A-Za-z0-9_-]{1,128}-v[1-9][0-9]*-s[1-9][0-9]*-[0-9a-f]{64}\.md\Z"
)
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")


def _sql_string(value: str) -> str:
    encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
    return f"decode(unbase64('{encoded}'), 'UTF-8')"


def _json_payload(stdout: bytes, operation: str) -> object:
    text = stdout.decode("utf-8", errors="replace")
    decoder = json.JSONDecoder()
    for index, character in enumerate(text):
        if character not in "[{":
            continue
        try:
            value, _ = decoder.raw_decode(text[index:])
        except json.JSONDecodeError:
            continue
        return value
    raise CorpusWorkspaceError(f"Databricks CLI {operation} returned unreadable JSON")


def _mapping(value: object, label: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise CorpusWorkspaceError(f"Databricks Volume {label} is not an object")
    return value


def _cli_detail(stderr: bytes) -> str:
    lines = [line.strip() for line in stderr.decode("utf-8", errors="replace").splitlines()]
    details = " ".join(line for line in lines if line)
    details = re.sub(r"(?i)(authorization|access[_ -]?token|token)(\\s*[:=]\\s*)\\S+", r"\\1\\2<redacted>", details)
    return details[:400] or "details unavailable"


class DatabricksVolumeClient:
    """Use the authenticated Databricks CLI only for the fixed managed Volume and files."""

    def __init__(self, profile: str, *, timeout_seconds: float = 180) -> None:
        if not profile.strip():
            raise ValueError("A Databricks CLI profile is required")
        if timeout_seconds <= 0:
            raise ValueError("The Volume CLI timeout must be positive")
        self._profile = profile
        self._timeout_seconds = timeout_seconds

    def inspect_volume(self) -> CorpusVolumeMetadata | None:
        command = [
            "databricks",
            "-p",
            self._profile,
            "-o",
            "json",
            "volumes",
            "list",
            PROJECT_CATALOG,
            BRONZE_SCHEMA,
            "--max-results",
            "100",
        ]
        stdout = self._run(command, "list Bronze Volumes")
        payload = _json_payload(stdout, "Volume inventory")
        next_page_token: object = None
        if isinstance(payload, list):
            raw_volumes = payload
        else:
            inventory = _mapping(payload, "inventory")
            raw_volumes = inventory.get("volumes")
            next_page_token = inventory.get("next_page_token")
        if not isinstance(raw_volumes, list):
            raise CorpusWorkspaceError("Databricks Volume inventory did not include a volume list")

        target_found = False
        for raw_volume in raw_volumes:
            value = _mapping(raw_volume, "inventory entry")
            name = value.get("name", value.get("volume_name"))
            full_name = value.get("full_name")
            if name == CORPUS_VOLUME_NAME or full_name == (
                f"{PROJECT_CATALOG}.{BRONZE_SCHEMA}.{CORPUS_VOLUME_NAME}"
            ):
                target_found = True
                break
        if not target_found:
            if next_page_token not in {None, ""}:
                raise CorpusWorkspaceError(
                    "Bronze Volume inventory is paginated; cannot safely prove the target is absent"
                )
            return None
        return self._read_volume()

    def ensure_volume(
        self,
        current_user: str,
        existing: CorpusVolumeMetadata | None,
    ) -> CorpusVolumeMetadata:
        if existing is None:
            command = [
                "databricks",
                "-p",
                self._profile,
                "-o",
                "json",
                "volumes",
                "create",
                PROJECT_CATALOG,
                BRONZE_SCHEMA,
                CORPUS_VOLUME_NAME,
                "MANAGED",
                "--comment",
                CORPUS_VOLUME_COMMENT,
            ]
            self._run(command, "create the managed Bronze corpus Volume")
        volume = self._read_volume()
        validate_corpus_inspection(CorpusInspection(current_user, volume, None))
        return volume

    def write_file(self, uri: str, content: bytes) -> None:
        filename = _validated_filename(uri)
        scratch = Path(".tmp")
        scratch.mkdir(parents=True, exist_ok=True)
        local_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb",
                prefix="corpus-",
                suffix=".md",
                dir=scratch,
                delete=False,
            ) as file:
                file.write(content)
                local_path = Path(file.name)
            command = [
                "databricks",
                "-p",
                self._profile,
                "fs",
                "cp",
                str(local_path),
                f"{CORPUS_VOLUME_DBFS_URI}/{filename}",
                "--overwrite=false",
            ]
            try:
                self._run(command, "copy a corpus document without overwriting")
            except CorpusWorkspaceError as copy_error:
                try:
                    existing = self.read_file(uri)
                except CorpusWorkspaceError as read_error:
                    raise CorpusWorkspaceError(
                        f"Volume file transfer and exact-path read-back failed: "
                        f"{copy_error}; {read_error}"
                    ) from copy_error
                if existing != content:
                    raise CorpusConflictError(
                        "The content-addressed Volume path already contains different bytes"
                    ) from copy_error
        finally:
            if local_path is not None:
                local_path.unlink(missing_ok=True)

    def read_file(self, uri: str) -> bytes:
        filename = _validated_filename(uri)
        command = [
            "databricks",
            "-p",
            self._profile,
            "fs",
            "cat",
            f"{CORPUS_VOLUME_DBFS_URI}/{filename}",
        ]
        return self._run(command, "read an exact corpus file path")

    def _read_volume(self) -> CorpusVolumeMetadata:
        full_name = f"{PROJECT_CATALOG}.{BRONZE_SCHEMA}.{CORPUS_VOLUME_NAME}"
        command = [
            "databricks",
            "-p",
            self._profile,
            "-o",
            "json",
            "volumes",
            "read",
            full_name,
        ]
        payload = _json_payload(self._run(command, "read the managed corpus Volume"), "Volume read")
        if isinstance(payload, dict) and isinstance(payload.get("volume"), dict):
            payload = payload["volume"]
        value = _mapping(payload, "metadata")
        catalog = _required_metadata_string(value, "catalog_name", "catalog")
        schema = _required_metadata_string(value, "schema_name", "schema")
        name = _required_metadata_string(value, "name", "volume_name")
        volume_type = _required_metadata_string(value, "volume_type")
        owner = _required_metadata_string(value, "owner", "volume_owner")
        comment_value = value.get("comment")
        if comment_value is not None and not isinstance(comment_value, str):
            raise CorpusWorkspaceError("Databricks Volume comment metadata is invalid")
        return CorpusVolumeMetadata(catalog, schema, name, volume_type, owner, comment_value)

    def _run(self, command: list[str], operation: str) -> bytes:
        try:
            completed = subprocess.run(
                command,
                check=False,
                capture_output=True,
                timeout=self._timeout_seconds,
            )
        except subprocess.TimeoutExpired as error:
            raise CorpusWorkspaceError(f"Databricks CLI {operation} exceeded its timeout") from error
        except OSError as error:
            raise CorpusWorkspaceError(
                "Databricks CLI could not be started; verify the installation and named profile"
            ) from error
        if completed.returncode != 0:
            raise CorpusWorkspaceError(
                f"Databricks CLI could not {operation} (exit {completed.returncode}): "
                f"{_cli_detail(completed.stderr)}"
            )
        return completed.stdout


def _required_metadata_string(
    value: Mapping[str, object],
    primary_name: str,
    alternate_name: str | None = None,
) -> str:
    raw = value.get(primary_name)
    if raw is None and alternate_name is not None:
        raw = value.get(alternate_name)
    if not isinstance(raw, str) or not raw.strip():
        raise CorpusWorkspaceError(f"Databricks Volume metadata lacks {primary_name}")
    return raw


def _validated_filename(uri: str) -> str:
    prefix = f"{CORPUS_VOLUME_URI}/"
    if not uri.startswith(prefix):
        raise CorpusGuardError("Corpus file URI is outside the fixed managed Bronze Volume")
    filename = uri[len(prefix) :]
    if _SAFE_CORPUS_FILENAME.fullmatch(filename) is None:
        raise CorpusGuardError("Corpus file URI does not use the content-addressed filename format")
    return filename


class DatabricksCorpusStore:
    """Read fixed Silver document versions and write only guarded Volume/Gold targets."""

    def __init__(self, executor: DatabricksCliSqlExecutor, profile: str) -> None:
        self._executor = executor
        self._volume_client = DatabricksVolumeClient(profile)
        self._current_user: str | None = None

    def inspect(self) -> CorpusInspection:
        silver = DatabricksSilverStore(self._executor).inspect(DEFAULT_SILVER_TARGET)
        validate_silver_inspection(
            DEFAULT_SILVER_TARGET,
            silver,
            require_all_tables=True,
        )
        current_user = silver.current_user
        volume = self._volume_client.inspect_volume()
        manifest_table = self._inspect_manifest(current_user)
        self._current_user = current_user
        inspection = CorpusInspection(current_user, volume, manifest_table)
        validate_corpus_inspection(inspection)
        return inspection

    def load_documents(self, batch_id: str) -> tuple[SilverRow, ...]:
        if not batch_id.strip():
            raise ValueError("batch_id must not be empty")
        source_batch = "ai_incident_commander.bronze_layer.ingest_batch"
        source_records = "ai_incident_commander.bronze_layer.source_record"
        batch_rows = self._executor.query(
            f"SELECT status FROM {source_batch} "
            f"WHERE batch_id = {_sql_string(batch_id)} "
            f"AND source_name = {_sql_string(CORPUS_DOCUMENT_TABLE)}"
        )
        if len(batch_rows) != 1:
            raise CorpusGuardError(
                "The selected Bronze batch has no unique document_version manifest"
            )
        status = batch_rows[0].get("status")
        if status != "SILVER_COMPLETE":
            raise CorpusGuardError(
                "Corpus publication requires a SILVER_COMPLETE document_version batch"
            )

        bronze_rows = self._executor.query(
            f"SELECT source_record_id, source_version, payload_sha256 FROM {source_records} "
            f"WHERE batch_id = {_sql_string(batch_id)} "
            f"AND source_name = {_sql_string(CORPUS_DOCUMENT_TABLE)} "
            f"ORDER BY source_record_id, source_version LIMIT {MAX_CORPUS_DOCUMENTS + 1}"
        )
        if not bronze_rows:
            raise CorpusError("The selected Bronze batch contains no document source records")
        if len(bronze_rows) > MAX_CORPUS_DOCUMENTS:
            raise CorpusGuardError("The selected batch exceeds the corpus document limit")
        bronze_keys: set[tuple[str, int, str]] = set()
        for row in bronze_rows:
            key = (
                _required_string(row, "source_record_id"),
                _integer_value(row.get("source_version"), "source_version"),
                _required_sha256(row.get("payload_sha256"), "payload_sha256"),
            )
            if key in bronze_keys:
                raise CorpusConflictError("Bronze contains duplicate document source keys")
            bronze_keys.add(key)

        silver_table = DEFAULT_SILVER_TARGET.table_fqn(CORPUS_DOCUMENT_TABLE)
        columns = ", ".join(f"document.{column.name}" for column in _DOC_SPEC.columns)
        silver_rows = self._executor.query(
            f"SELECT {columns} FROM {silver_table} AS document "
            f"INNER JOIN {source_records} AS bronze "
            "ON document.source_name = bronze.source_name "
            "AND document.source_record_id = bronze.source_record_id "
            "AND document.source_version = bronze.source_version "
            "AND document.payload_sha256 = bronze.payload_sha256 "
            f"WHERE bronze.batch_id = {_sql_string(batch_id)} "
            f"AND bronze.source_name = {_sql_string(CORPUS_DOCUMENT_TABLE)} "
            "ORDER BY document.document_id, document.document_version, document.source_version "
            f"LIMIT {MAX_CORPUS_DOCUMENTS + 1}"
        )
        if len(silver_rows) > MAX_CORPUS_DOCUMENTS:
            raise CorpusGuardError("The selected Silver batch exceeds the corpus document limit")
        decoded = tuple(_silver_document_row(row) for row in silver_rows)
        silver_keys = {
            (
                _required_string(row.values, "source_record_id"),
                _integer_value(row.values.get("source_version"), "source_version"),
                _required_sha256(row.values.get("payload_sha256"), "payload_sha256"),
            )
            for row in decoded
        }
        if len(silver_keys) != len(decoded) or silver_keys != bronze_keys:
            raise CorpusGuardError(
                "Every selected Bronze document must resolve to one matching Silver version"
            )
        return decoded

    def preflight_manifest(self, plan: CorpusPlan, inspection: CorpusInspection) -> None:
        validate_corpus_inspection(inspection)
        if inspection.manifest_table is None:
            return
        if self._executor.query(build_invalid_manifest_query_sql()):
            raise CorpusGuardError(
                "Existing Gold manifest contains a forbidden document kind, source, or URI"
            )
        current_rows = self._query_manifest(plan)
        expected = {row.key: row.values for row in plan.manifest_rows}
        observed: set[tuple[object, ...]] = set()
        for row in current_rows:
            if row.key in observed:
                raise CorpusConflictError("Gold manifest contains duplicate document-version keys")
            observed.add(row.key)
            if row.key not in expected:
                raise CorpusConflictError("Gold manifest query returned an unexpected document key")
            if row.values != expected[row.key]:
                raise CorpusConflictError(
                    "Gold manifest key already exists with different document metadata"
                )

    def ensure_volume(self, inspection: CorpusInspection) -> CorpusVolumeMetadata:
        volume = self._volume_client.ensure_volume(inspection.current_user, inspection.volume)
        validate_corpus_inspection(CorpusInspection(inspection.current_user, volume, None))
        return volume

    def write_document(self, uri: str, content: bytes) -> None:
        self._volume_client.write_file(uri, content)

    def read_document(self, uri: str) -> bytes:
        return self._volume_client.read_file(uri)

    def create_manifest_if_missing(self, inspection: CorpusInspection) -> None:
        if inspection.manifest_table is not None:
            return
        self._executor.execute(build_create_manifest_sql())
        table = self._inspect_manifest(inspection.current_user)
        if table is None:
            raise CorpusGuardError("Gold retrieval_document_manifest was not created")
        validate_corpus_inspection(CorpusInspection(inspection.current_user, None, table))

    def merge_manifest(self, plan: CorpusPlan) -> None:
        self._executor.execute(build_merge_manifest_sql(plan))

    def verify_manifest(self, plan: CorpusPlan) -> None:
        if self._executor.query(build_invalid_manifest_query_sql()):
            raise CorpusGuardError(
                "Gold manifest contains a forbidden document kind, source, or URI"
            )
        actual_rows = self._query_manifest(plan)
        expected = {row.key: row.values for row in plan.manifest_rows}
        actual: dict[tuple[object, ...], Mapping[str, object]] = {}
        for row in actual_rows:
            if row.key in actual:
                raise CorpusConflictError("Gold manifest read-back contains duplicate keys")
            actual[row.key] = row.values
        if actual != expected:
            raise CorpusConflictError("Gold retrieval manifest read-back differs from Silver")

    def _inspect_manifest(self, current_user: str) -> TableMetadata | None:
        schema_rows = self._executor.query(
            "SELECT schema_name FROM ai_incident_commander.information_schema.schemata "
            f"WHERE schema_name = '{GOLD_SCHEMA}'"
        )
        if len(schema_rows) != 1:
            raise CorpusGuardError(
                "Required schema ai_incident_commander.gold_layer is not available"
            )
        table_rows = self._executor.query(
            "SELECT table_name, table_type, data_source_format, table_owner, comment "
            "FROM ai_incident_commander.information_schema.tables "
            f"WHERE table_schema = '{GOLD_SCHEMA}' "
            f"AND table_name = '{RETRIEVAL_MANIFEST_TABLE}' ORDER BY table_name"
        )
        if not table_rows:
            return None
        if len(table_rows) != 1:
            raise CorpusGuardError("Gold manifest inventory returned duplicate target objects")
        row = table_rows[0]
        name = _required_string(row, "table_name")
        if name != RETRIEVAL_MANIFEST_TABLE:
            raise CorpusGuardError("Gold manifest inventory returned an unexpected object")
        columns = self._inspect_columns(name)
        table = TableMetadata(
            name=name,
            table_type=_optional_string(row.get("table_type")) or "",
            data_source_format=_optional_string(row.get("data_source_format")),
            owner=_optional_string(row.get("table_owner")),
            comment=_optional_string(row.get("comment")),
            columns=columns,
        )
        validate_corpus_inspection(CorpusInspection(current_user, None, table))
        return table

    def _inspect_columns(self, table_name: str) -> tuple[ColumnMetadata, ...]:
        rows = self._executor.query(
            "SELECT column_name, data_type, is_nullable "
            "FROM ai_incident_commander.information_schema.columns "
            f"WHERE table_schema = '{GOLD_SCHEMA}' AND table_name = '{table_name}' "
            "ORDER BY ordinal_position"
        )
        columns: list[ColumnMetadata] = []
        for row in rows:
            name = _optional_string(row.get("column_name"))
            data_type = _optional_string(row.get("data_type"))
            nullable = _optional_string(row.get("is_nullable"))
            if name is None or data_type is None or nullable is None:
                raise CorpusGuardError("Gold manifest column metadata is incomplete")
            if nullable.upper() not in {"YES", "NO"}:
                raise CorpusGuardError("Gold manifest column nullability is unknown")
            columns.append(ColumnMetadata(name, data_type, nullable.upper() == "YES"))
        return tuple(columns)

    def _query_manifest(self, plan: CorpusPlan) -> tuple[CorpusManifestRow, ...]:
        rows = self._executor.query(build_manifest_query_sql(plan.manifest_rows))
        return tuple(_manifest_row(row) for row in rows)


def _silver_document_row(row: Mapping[str, object]) -> SilverRow:
    values: dict[str, object] = {}
    for column in _DOC_SPEC.columns:
        value = row.get(column.name)
        if value is None:
            if not column.nullable:
                raise CorpusGuardError(f"Silver document column {column.name} is unexpectedly NULL")
            values[column.name] = None
        elif column.data_type.upper() == "TIMESTAMP":
            values[column.name] = _timestamp_value(value, column.name)
        elif column.data_type.upper() in {"INT", "BIGINT", "LONG"}:
            values[column.name] = _integer_value(value, column.name)
        elif column.data_type.upper() == "STRING" and isinstance(value, str):
            values[column.name] = value
        else:
            raise CorpusGuardError(f"Silver document column {column.name} has an invalid type")
    return SilverRow(CORPUS_DOCUMENT_TABLE, values)


def _manifest_row(row: Mapping[str, object]) -> CorpusManifestRow:
    values: dict[str, object] = {}
    for column in GOLD_MANIFEST_SPEC.columns:
        value = row.get(column.name)
        if value is None:
            if not column.nullable:
                raise CorpusGuardError(f"Gold manifest column {column.name} is unexpectedly NULL")
            values[column.name] = None
        elif column.data_type.upper() == "TIMESTAMP":
            values[column.name] = _timestamp_value(value, column.name)
        elif column.data_type.upper() in {"INT", "BIGINT", "LONG"}:
            values[column.name] = _integer_value(value, column.name)
        elif column.data_type.upper() == "STRING" and isinstance(value, str):
            values[column.name] = value
        else:
            raise CorpusGuardError(f"Gold manifest column {column.name} has an invalid type")
    return CorpusManifestRow(values)


def _timestamp_value(value: object, label: str) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise CorpusGuardError(f"{label} is not an offset-aware timestamp")
        return value.astimezone(UTC)
    if isinstance(value, str):
        return parse_offset_timestamp(value, label)
    raise CorpusGuardError(f"{label} is not a timestamp")


def _integer_value(value: object, label: str) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError as error:
            raise CorpusGuardError(f"{label} is not an integer") from error
    raise CorpusGuardError(f"{label} is not an integer")


def _required_string(row: Mapping[str, object], label: str) -> str:
    value = row.get(label)
    if not isinstance(value, str) or not value.strip():
        raise CorpusGuardError(f"{label} is missing or invalid")
    return value


def _optional_string(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    raise CorpusGuardError("Databricks metadata contains a non-string value")


def _required_sha256(value: object, label: str) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise CorpusGuardError(f"{label} is not a SHA-256 digest")
    return value
