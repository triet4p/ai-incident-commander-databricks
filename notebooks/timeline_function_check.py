# Databricks notebook source
"""Contract check for the pinned read-only timeline UC function.

Run from the Databricks Git folder checkout on serverless compute. The harness
calls the function directly on a SQL warehouse and asserts the positive slice,
the reference fields, and fail-closed behavior for out-of-contract arguments.
It prints one summary line per case and exits with a JSON verdict; it never
prints row payloads beyond the pinned reference fields.
"""

from __future__ import annotations

import json

try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import Format
except ImportError:  # pragma: no cover - exercised only on compute
    WorkspaceClient = None  # type: ignore[assignment]
    Format = None  # type: ignore[assignment]

# One harness serves every pinned timeline-function version: the version is
# selected by widgets (function_name + the three slice identity fields),
# each defaulting to the first version so a widget-less run checks that
# version unchanged. The closed enum pins (evidence type, environment,
# service) are identical across versions and stay fixed here.
DEFAULT_FUNCTION_NAME = "ai_incident_commander.gold_layer.read_incident_timeline_v1"
DEFAULT_EXPECTED = {
    "incident_id": "incident-5241db878f60ca5dc457b525",
    "evidence_id": "alert-event-7833dcfaab20766eff32d196",
    "source_batch_id": "batch-53eee30947ff7e5efef6a515",
}


def _widget(name: str, default: str) -> str:
    try:
        value = dbutils.widgets.get(name)  # noqa: F821 - compute only
    except Exception:
        return default
    return value or default


def _cases(function_name: str):
    return (
        ("positive_default", f"SELECT * FROM {function_name}()", 1),
        (
            "positive_explicit",
            f"SELECT * FROM {function_name}('ALERT_EVENT', 'checkout-api')",
            1,
        ),
        (
            "deny_other_evidence_type",
            f"SELECT * FROM {function_name}('METRIC', 'checkout-api')",
            0,
        ),
        (
            "deny_other_service",
            f"SELECT * FROM {function_name}('ALERT_EVENT', 'payments-api')",
            0,
        ),
        (
            "deny_sql_text_argument",
            f"SELECT * FROM {function_name}('ALERT_EVENT'' OR 1=1 --', 'checkout-api')",
            0,
        ),
    )


def _run_statement(client, warehouse_id: str, statement: str) -> dict:
    executed = client.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=statement,
        wait_timeout="50s",
        format=Format.JSON_ARRAY,
    )
    status = executed.status.state if executed.status else None
    columns = []
    rows = []
    result = executed.result
    if result is not None and result.data_array:
        rows = result.data_array
    manifest = executed.manifest
    if manifest is not None and manifest.schema is not None and manifest.schema.columns:
        columns = [column.name for column in manifest.schema.columns]
    return {"state": str(status), "columns": columns, "rows": rows, "statement_id": executed.statement_id}


def main() -> None:
    if WorkspaceClient is None:
        raise RuntimeError("databricks-sdk is required on compute")
    warehouse_id = dbutils.widgets.get("warehouse_id")  # noqa: F821 - compute only
    function_name = _widget("function_name", DEFAULT_FUNCTION_NAME)
    expected = {
        "incident_id": _widget("expected_incident_id", DEFAULT_EXPECTED["incident_id"]),
        "evidence_type": "ALERT_EVENT",
        "evidence_id": _widget("expected_evidence_id", DEFAULT_EXPECTED["evidence_id"]),
        "environment_id": "synthetic-production",
        "service_id": "checkout-api",
        "source_batch_id": _widget(
            "expected_source_batch_id", DEFAULT_EXPECTED["source_batch_id"]
        ),
    }
    client = WorkspaceClient()
    verdicts = []
    for name, statement, expected_rows in _cases(function_name):
        outcome = _run_statement(client, warehouse_id, statement)
        row_count = len(outcome["rows"])
        passed = outcome["state"].endswith("SUCCEEDED") and row_count == expected_rows
        if name.startswith("positive") and passed and outcome["rows"]:
            row = dict(zip(outcome["columns"], outcome["rows"][0], strict=False))
            passed = all(row.get(key) == value for key, value in expected.items())
        verdicts.append(
            {
                "case": name,
                "statement_id": outcome["statement_id"],
                "state": outcome["state"],
                "rows": row_count,
                "pass": passed,
            }
        )
    summary = {"function": function_name, "cases": verdicts, "pass": all(v["pass"] for v in verdicts)}
    print(json.dumps(summary, sort_keys=True))
    dbutils.notebook.exit(json.dumps(summary, sort_keys=True))  # noqa: F821 - compute only


if __name__ == "__main__":
    main()
