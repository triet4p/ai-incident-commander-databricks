"""Databricks notebook adapter for the fixed retrieval corpus Volume."""

from __future__ import annotations

from typing import Protocol

from .corpus import (
    CorpusConflictError,
    CorpusGuardError,
    CorpusWorkspaceError,
    validate_corpus_inspection,
)
from .corpus_contracts import (
    BRONZE_SCHEMA,
    CORPUS_VOLUME_NAME,
    CORPUS_VOLUME_URI,
    PROJECT_CATALOG,
    CorpusInspection,
    CorpusVolumeMetadata,
)
from .databricks_corpus import DatabricksCorpusStore, _validated_filename
from .databricks_spark_sql import DatabricksSparkSqlExecutor, SparkSession


class VolumeFileSystem(Protocol):
    """The exact-path file operations exposed by notebook dbutils.fs."""

    def put(self, path: str, contents: str, overwrite: bool = False) -> bool: ...

    def head(self, path: str, max_bytes: int = 65536) -> str: ...


class NotebookVolumeFiles:
    """Read/write only content-addressed files at the fixed managed Volume URI."""

    def __init__(self, executor: DatabricksSparkSqlExecutor, fs: VolumeFileSystem) -> None:
        self._executor = executor
        self._fs = fs

    def inspect_volume(self) -> CorpusVolumeMetadata | None:
        rows = self._executor.query(f"SHOW VOLUMES IN {PROJECT_CATALOG}.{BRONZE_SCHEMA}")
        target_names = {
            str(row.get("volume_name", row.get("volumeName", row.get("name", ""))))
            for row in rows
        }
        if CORPUS_VOLUME_NAME not in target_names:
            return None

        description = self._executor.query(
            f"DESCRIBE VOLUME {PROJECT_CATALOG}.{BRONZE_SCHEMA}.{CORPUS_VOLUME_NAME}"
        )
        details: dict[str, str] = {}
        for row in description:
            key = row.get("info_name", row.get("infoName"))
            value = row.get("info_value", row.get("infoValue"))
            if isinstance(key, str) and isinstance(value, str):
                details[key.strip().lower()] = value.strip()
            for field in (
                "catalog",
                "database",
                "name",
                "volume_type",
                "owner",
                "comment",
            ):
                flat_value = row.get(field)
                if isinstance(flat_value, str):
                    details[field] = flat_value.strip()
        return CorpusVolumeMetadata(
            catalog=details.get("catalog_name", details.get("catalog", "")),
            schema=details.get(
                "schema_name",
                details.get("schema", details.get("database", "")),
            ),
            name=details.get("volume_name", details.get("name", "")),
            volume_type=details.get("volume_type", ""),
            owner=details.get("owner", ""),
            comment=details.get("comment") or None,
        )

    def ensure_volume(
        self,
        current_user: str,
        existing: CorpusVolumeMetadata | None,
    ) -> CorpusVolumeMetadata:
        volume = self.inspect_volume()
        if volume is None:
            raise CorpusGuardError(
                f"The required managed corpus Volume {CORPUS_VOLUME_URI} does not exist"
            )
        validate_corpus_inspection(CorpusInspection(current_user, volume, None))
        return volume

    def write_file(self, uri: str, content: bytes) -> None:
        _validated_filename(uri)
        try:
            self._fs.put(uri, content.decode("utf-8"), overwrite=False)
        except Exception as write_error:
            # An existing content-addressed path is safe only when its exact bytes match.
            try:
                existing = self.read_file(uri)
            except Exception as read_error:
                raise CorpusWorkspaceError(
                    "Volume write failed and exact-path read-back was unavailable"
                ) from read_error
            if existing != content:
                raise CorpusConflictError(
                    "The content-addressed Volume path already contains different bytes"
                ) from write_error

    def read_file(self, uri: str) -> bytes:
        _validated_filename(uri)
        try:
            contents = self._fs.head(uri, 1_048_577)
        except Exception as error:
            raise CorpusWorkspaceError("Could not read the exact corpus Volume URI") from error
        return contents.encode("utf-8")


class DatabricksSparkCorpusStore(DatabricksCorpusStore):
    """Run the shared corpus guards using notebook Spark and dbutils, not a local CLI."""

    def __init__(self, spark: SparkSession, fs: VolumeFileSystem) -> None:
        executor = DatabricksSparkSqlExecutor(spark)
        self._executor = executor
        self._volume_client = NotebookVolumeFiles(executor, fs)
        self._current_user: str | None = None

    def inspect(self) -> CorpusInspection:
        inspection = super().inspect()
        if inspection.volume is None:
            raise CorpusGuardError(
                f"The required managed corpus Volume {CORPUS_VOLUME_URI} does not exist"
            )
        return inspection

    def ensure_volume(self, inspection: CorpusInspection) -> CorpusVolumeMetadata:
        return self._volume_client.ensure_volume(inspection.current_user, inspection.volume)

    def write_document(self, uri: str, content: bytes) -> None:
        self._volume_client.write_file(uri, content)

    def read_document(self, uri: str) -> bytes:
        return self._volume_client.read_file(uri)
