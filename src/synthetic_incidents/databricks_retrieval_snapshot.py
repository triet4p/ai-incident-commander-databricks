"""Notebook adapter that reads a verified retrieval snapshot from Spark and a Volume."""

from __future__ import annotations

from typing import Protocol

from .corpus_contracts import MAX_CORPUS_DOCUMENT_BYTES
from .databricks_spark_sql import DatabricksSparkSqlExecutor, SparkSession
from .retrieval_snapshot import (
    SnapshotError,
    SnapshotSelector,
    VerifiedSnapshot,
    read_snapshot,
)
from .retrieval_snapshot_sql import build_snapshot_query_sql


class VolumeHeadReader(Protocol):
    """The exact-path read operation exposed by notebook ``dbutils.fs``."""

    def head(self, path: str, max_bytes: int = 65536) -> str: ...


class DatabricksSnapshotReader:
    """Combine notebook Spark SQL and ``dbutils.fs`` with the shared snapshot guards."""

    def __init__(self, spark: SparkSession, fs: VolumeHeadReader) -> None:
        self._executor = DatabricksSparkSqlExecutor(spark)
        self._fs = fs

    def read(
        self,
        selector: SnapshotSelector,
        *,
        expected_snapshot_sha256: str | None = None,
    ) -> VerifiedSnapshot:
        try:
            rows = self._executor.query(
                build_snapshot_query_sql(selector.batch_id, selector.manifest_version)
            )
        except Exception as query_error:  # noqa: BLE001 - surface a safe reason only
            # Surface a safe reason: the underlying SQL error may quote metadata.
            del query_error
            raise SnapshotError(
                "SNAPSHOT_NOT_FOUND",
                "SNAPSHOT",
                "The retrieval manifest could not be read in this workspace",
            ) from None
        return read_snapshot(
            selector,
            rows,
            self._read_bytes,
            expected_snapshot_sha256=expected_snapshot_sha256,
        )

    def _read_bytes(self, uri: str) -> bytes:
        text = self._fs.head(uri, MAX_CORPUS_DOCUMENT_BYTES + 1)
        return text.encode("utf-8")
