"""Small SQL execution bridge for Databricks notebook Spark sessions."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Protocol

from .serialization import format_utc


class SparkRow(Protocol):
    """The row shape returned by Spark DataFrame.collect()."""

    def asDict(self, recursive: bool = True) -> Mapping[str, object]: ...


class SparkDataFrame(Protocol):
    """The Spark result operations used by the SQL store adapter."""

    def collect(self) -> list[SparkRow]: ...


class SparkSession(Protocol):
    """The notebook session interface needed to run a SQL statement."""

    def sql(self, statement: str) -> SparkDataFrame: ...


class DatabricksSparkSqlExecutor:
    """Adapt Spark SQL results to the mappings expected by guarded stores.

    The caller sets ``spark.sql.session.timeZone`` to UTC before using this
    adapter. Spark exposes TIMESTAMP values as naive datetimes in that session;
    convert them to explicit-offset text because the shared Silver validation
    path deliberately rejects timestamps with an unknown timezone.
    """

    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark

    def query(self, statement: str) -> list[dict[str, object]]:
        rows = self._spark.sql(statement).collect()
        return [
            {
                name: _serialize_spark_value(value)
                for name, value in row.asDict(recursive=True).items()
            }
            for row in rows
        ]

    def execute(self, statement: str) -> None:
        self._spark.sql(statement)


def _serialize_spark_value(value: object) -> object:
    if not isinstance(value, datetime):
        return value
    timestamp = value.replace(tzinfo=UTC) if value.tzinfo is None else value
    return format_utc(timestamp)
