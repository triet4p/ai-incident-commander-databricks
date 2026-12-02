from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta, timezone

from synthetic_incidents.databricks_spark_sql import DatabricksSparkSqlExecutor


class FakeRow:
    def __init__(self, values: Mapping[str, object]) -> None:
        self._values = values

    def asDict(self, recursive: bool = True) -> Mapping[str, object]:
        return self._values


class FakeDataFrame:
    def __init__(self, rows: list[FakeRow]) -> None:
        self._rows = rows

    def collect(self) -> list[FakeRow]:
        return self._rows


class FakeSpark:
    def __init__(self, result: FakeDataFrame) -> None:
        self.result = result
        self.statements: list[str] = []

    def sql(self, statement: str) -> FakeDataFrame:
        self.statements.append(statement)
        return self.result


def test_query_serializes_spark_timestamps_as_explicit_utc_offsets() -> None:
    spark = FakeSpark(
        FakeDataFrame(
            [
                FakeRow(
                    {
                        "utc_value": datetime(2030, 4, 15, 14, 20),
                        "other_value": "kept",
                    }
                ),
                FakeRow(
                    {
                        "offset_value": datetime(
                            2030, 4, 15, 16, 20, tzinfo=timezone(timedelta(hours=2))
                        )
                    }
                ),
            ]
        )
    )

    rows = DatabricksSparkSqlExecutor(spark).query("SELECT values")

    assert rows == [
        {"utc_value": "2030-04-15T14:20:00Z", "other_value": "kept"},
        {"offset_value": "2030-04-15T14:20:00Z"},
    ]
    assert spark.statements == ["SELECT values"]


def test_execute_submits_statement_to_notebook_spark_session() -> None:
    spark = FakeSpark(FakeDataFrame([]))

    DatabricksSparkSqlExecutor(spark).execute("MERGE INTO target")

    assert spark.statements == ["MERGE INTO target"]
