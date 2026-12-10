"""Live-scale statement chunking for the Databricks Silver store.

The fleet batch carries 32,024 source rows; rendering them as one inline
VALUES/UNION relation exceeds Spark's parser limit
(FAILED_TO_PARSE_TOO_COMPLEX). These tests pin the bounded-chunk behavior
and the subquery-based source loader without a workspace.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from synthetic_incidents import databricks_silver
from synthetic_incidents.databricks_silver import (
    DatabricksSilverStore,
    _row_chunks,
)
from synthetic_incidents.silver_contracts import (
    DEFAULT_SILVER_TARGET,
    SILVER_TABLES_BY_NAME,
    SilverPlan,
    SilverRow,
)


class RecordingExecutor:
    """SqlExecutor fake: records statements, serves canned rows by SQL shape."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.queries: list[str] = []

    def execute(self, statement: str) -> None:
        self.statements.append(statement)

    def query(self, statement: str) -> list[dict[str, object]]:
        self.queries.append(statement)
        if "SELECT source_name, status, quarantined_count" in statement:
            return [
                {
                    "source_name": "service",
                    "status": "SILVER_COMPLETE",
                    "quarantined_count": 0,
                }
            ]
        if "SELECT DISTINCT source_name" in statement:
            return [_source_row_dict("batch-x", "svc-1"), _source_row_dict("batch-x", "svc-2")]
        if "WHERE r.batch_id" in statement:
            return [_source_row_dict("batch-x", "svc-1"), _source_row_dict("batch-x", "svc-2")]
        if "ingest_batch" in statement:
            return [
                {
                    "source_name": "service",
                    "contract_version": "c1",
                    "generator_version": "g1",
                    "seed": 42,
                    "received_count": 2,
                    "status": "BRONZE_COMPLETE",
                }
            ]
        # Reference-key read-back: one matching hash pair per relation row.
        row_count = statement.count("UNION ALL") + 1
        return [
            {"existing_business_sha256": "h", "incoming_business_sha256": "h"}
            for _ in range(row_count)
        ]


def _source_row_dict(batch_id: str, record_id: str) -> dict[str, object]:
    return {
        "batch_id": batch_id,
        "source_name": "service",
        "source_record_id": record_id,
        "source_version": 1,
        "payload_json": "{}",
        "payload_sha256": "a" * 64,
        "ingested_at_utc": "2030-01-01T00:00:00Z",
        "contract_version": "c1",
        "generator_version": "g1",
        "seed": 42,
        "received_count": 2,
        "status": "BRONZE_COMPLETE",
    }


def _service_values(index: int) -> dict[str, object]:
    spec = SILVER_TABLES_BY_NAME["service"]
    values: dict[str, object] = {}
    for column in spec.columns:
        if column.data_type == "TIMESTAMP":
            values[column.name] = datetime(2030, 1, 1, tzinfo=UTC)
        elif column.data_type.startswith("DECIMAL"):
            values[column.name] = Decimal("1.5")
        elif "INT" in column.data_type:
            values[column.name] = index
        elif column.data_type == "BOOLEAN":
            values[column.name] = None
        else:
            values[column.name] = f"v{index}-{column.name}"
    return values


def _service_plan(row_count: int) -> SilverPlan:
    return SilverPlan(
        batch_id="batch-x",
        target=DEFAULT_SILVER_TARGET,
        source_rows=(),
        normalized_rows=tuple(
            SilverRow(table_name="service", values=_service_values(i))
            for i in range(row_count)
        ),
        quarantine_rows=(),
        received_by_source={"service": row_count},
        quarantined_by_source={},
    )


def test_row_chunks_bounds_each_statement() -> None:
    rows = list(range(2_500))
    chunks = [list(chunk) for chunk in _row_chunks(rows)]
    assert [len(chunk) for chunk in chunks] == [1_000, 1_000, 500]
    assert [row for chunk in chunks for row in chunk] == rows


def test_load_source_rows_uses_subquery_not_inline_values() -> None:
    executor = RecordingExecutor()
    store = DatabricksSilverStore(executor)  # type: ignore[arg-type]
    loaded = store.load_source_rows("batch-x")
    candidates_sql = next(q for q in executor.queries if "SELECT DISTINCT" in q)
    assert "batch-x" not in candidates_sql or "decode(unbase64" in candidates_sql
    assert "UNION ALL" not in candidates_sql
    assert [row.source_record_id for row in loaded] == ["svc-1", "svc-2"]


def test_merge_normalized_chunks_statements_at_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(databricks_silver, "MAX_ROWS_PER_STATEMENT", 3)
    executor = RecordingExecutor()
    store = DatabricksSilverStore(executor)  # type: ignore[arg-type]
    store.merge_normalized(_service_plan(7))
    assert len(executor.statements) == 3
    assert [s.count("UNION ALL") for s in executor.statements] == [2, 2, 0]


def test_verify_reads_back_in_bounded_chunks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(databricks_silver, "MAX_ROWS_PER_STATEMENT", 3)
    executor = RecordingExecutor()
    store = DatabricksSilverStore(executor)  # type: ignore[arg-type]
    plan = _service_plan(7)
    # verify() also reads ingest_batch status; serve it via the manifest branch.
    store.verify(plan)
    reference_queries = [q for q in executor.queries if "existing_business_sha256" in q]
    assert len(reference_queries) == 3
