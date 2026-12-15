"""Contract guard for the second pinned read-only timeline UC function DDL.

The DDL is the server-side contract: if a later edit widens a pin, reorders
the Gold projection, adds an open argument or changes the fixed page limit,
these checks fail before the function is redeployed. The second version is a
separate function object pinned to a different incident/batch slice; the
first version's DDL must stay untouched by this guard.
"""

from __future__ import annotations

import re
from pathlib import Path

from incident_investigation.gold_query import GOLD_TIMELINE_TABLE, TIMELINE_COLUMNS

DDL_PATH = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "incident_investigation"
    / "timeline_read_function_v2.sql"
)
V1_DDL_PATH = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "incident_investigation"
    / "timeline_read_function.sql"
)
FUNCTION_NAME = "ai_incident_commander.gold_layer.read_incident_timeline_v2"


def _ddl() -> str:
    return DDL_PATH.read_text(encoding="utf-8")


def test_function_identity_and_closed_signature() -> None:
    ddl = _ddl()
    assert f"CREATE OR REPLACE FUNCTION {FUNCTION_NAME}(" in ddl
    parameters = re.search(
        r"read_incident_timeline_v2\((.*?)\)\s*RETURNS TABLE", ddl, re.DOTALL
    )
    assert parameters is not None
    signature = parameters.group(1)
    assert "p_evidence_type STRING DEFAULT 'ALERT_EVENT'" in signature
    assert "p_service_id STRING DEFAULT 'checkout-api'" in signature
    # No open-scope argument may enter the signature.
    for forbidden in ("incident", "cutoff", "window", "cursor", "page", "batch", "sql"):
        assert forbidden not in signature.lower()


def test_projection_matches_gold_columns_in_order() -> None:
    ddl = _ddl()
    returns = re.search(r"RETURNS TABLE \((.*?)\)\s*LANGUAGE SQL", ddl, re.DOTALL)
    assert returns is not None
    declared = [
        line.strip().split()[0]
        for line in returns.group(1).strip().splitlines()
        if line.strip()
    ]
    assert tuple(declared) == TIMELINE_COLUMNS
    body = ddl.split("\nRETURN\n", 1)[1]
    selected = [
        item.strip()
        for item in body.split("FROM", 1)[0].replace("SELECT", "", 1)
        .split(",")
    ]
    selected = [item for item in selected if item]
    assert tuple(selected) == TIMELINE_COLUMNS


def test_slice_is_pinned_and_read_only() -> None:
    ddl = _ddl()
    body = ddl.split("\nRETURN\n", 1)[1]
    assert f"FROM {GOLD_TIMELINE_TABLE}" in body
    for pin in (
        "incident_id = 'incident-b516f1abb361d29196c56f57'",
        "environment_id = 'synthetic-production'",
        "diagnostic_cutoff_utc = CAST('2030-04-15T14:20:00Z' AS TIMESTAMP)",
        "source_batch_id = 'batch-aeed29fa8bfe485b047bf8c8'",
        "evidence_type = 'ALERT_EVENT'",
        "service_id = 'checkout-api'",
        "event_time_utc >= CAST('2030-04-15T13:45:00Z' AS TIMESTAMP)",
        "event_time_utc < CAST('2030-04-15T14:30:00Z' AS TIMESTAMP)",
        "source_available_at_utc <= CAST('2030-04-15T14:20:00Z' AS TIMESTAMP)",
        "(p_evidence_type IS NULL OR p_evidence_type = 'ALERT_EVENT')",
        "(p_service_id IS NULL OR p_service_id = 'checkout-api')",
        "ORDER BY event_time_utc, evidence_type, evidence_id, source_version",
        "LIMIT 1;",
    ):
        assert pin in body
    for write_keyword in ("INSERT ", "UPDATE ", "DELETE ", "DROP ", "MERGE "):
        assert write_keyword not in body.upper()


def test_versions_pin_disjoint_slices() -> None:
    v2 = _ddl()
    v1 = V1_DDL_PATH.read_text(encoding="utf-8")
    # Each version pins exactly its own incident/batch; neither may contain
    # the other version's slice identity.
    assert "incident-5241db878f60ca5dc457b525" not in v2
    assert "batch-53eee30947ff7e5efef6a515" not in v2
    assert "incident-b516f1abb361d29196c56f57" not in v1
    assert "batch-aeed29fa8bfe485b047bf8c8" not in v1
