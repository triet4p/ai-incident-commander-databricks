"""Local contracts for the producer bundle Lakebase store.

Everything here uses a fake in-memory connection: these tests prove the
versioning, guarded-append and readback logic of the store without
contacting Databricks or reading project data. They are not platform
evidence.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "apps"
    / "ai-incident-commander"
    / "producer_bundle_store.py"
)
_spec = importlib.util.spec_from_file_location(
    "incident_producer_bundle_store_test", _MODULE_PATH
)
assert _spec is not None and _spec.loader is not None
store = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = store
_spec.loader.exec_module(store)


class FakeCursor:
    def __init__(self, rows: dict, executed: list) -> None:
        self._rows = rows
        self._executed = executed
        self._row = None
        self.rowcount = 0

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: tuple = ()) -> None:
        self._executed.append(sql)
        if sql.startswith("CREATE"):
            self.rowcount = 0
            return
        if "MAX(bundle_version)" in sql and sql.startswith("SELECT COALESCE(MAX"):
            self._row = (max(self._rows, default=0),)
            return
        if "ORDER BY bundle_version DESC" in sql:
            if not self._rows:
                self._row = None
            else:
                latest = self._rows[max(self._rows)]
                self._row = tuple(latest[column] for column in store._COLUMNS)
            return
        if sql.startswith("INSERT"):
            values, expected = params[:-1], params[-1]
            current = max(self._rows, default=0)
            if current != expected:
                self.rowcount = 0
                return
            record = dict(zip(store._COLUMNS, values, strict=True))
            self._rows[record["bundle_version"]] = record
            self.rowcount = 1
            return
        raise AssertionError(f"unexpected SQL: {sql}")

    def fetchone(self) -> object:
        return self._row


class FakeConnection:
    def __init__(self, rows: dict) -> None:
        self._rows = rows
        self.closed = False
        self.executed: list[str] = []

    def cursor(self) -> FakeCursor:
        return FakeCursor(self._rows, self.executed)

    def commit(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


def _factory(rows: dict | None = None):
    shared = {} if rows is None else rows
    return (lambda: FakeConnection(shared)), shared


def _bundle(run_id: str = "run_" + "a" * 32) -> dict[str, object]:
    return {
        "schema": "answer-producer-output/v1",
        "split": "dev",
        "cases": [
            {
                "case_id": "incident-5241db878f60ca5dc457b525",
                "split": "dev",
                "status": "PUBLISHED",
                "pins": {"run_id": run_id, "mcp_call_id": "call_" + "c" * 32},
                "claims": [],
                "grants": {},
                "delivered_evidence_keys": [],
                "trace_complete": False,
                "gap_claim_present": False,
                "trace_event": {
                    "kind": "PRODUCER_OUTPUT",
                    "run_id": run_id,
                    "citation_id": "cite_" + "e" * 24,
                },
            }
        ],
    }


def test_append_versions_and_read_latest_roundtrips() -> None:
    connect, rows = _factory()
    bundles = store.ProducerBundleStore(connect)

    first = bundles.append(_bundle())
    second = bundles.append(_bundle(run_id="run_" + "b" * 32))

    assert first["bundle_version"] == 1
    assert second["bundle_version"] == 2
    assert first["bundle_sha256"] == store.bundle_sha256_of(_bundle())

    latest = bundles.read_latest()
    assert latest is not None
    assert latest["bundle_version"] == 2
    assert latest["run_id"] == "run_" + "b" * 32
    assert latest["mcp_call_id"] == "call_" + "c" * 32
    assert latest["citation_id"] == "cite_" + "e" * 24
    parsed = json.loads(str(latest["bundle_json"]))
    assert parsed["cases"][0]["pins"]["run_id"] == "run_" + "b" * 32
    trace = json.loads(str(latest["trace_event_json"]))
    assert trace["run_id"] == "run_" + "b" * 32
    assert set(rows) == {1, 2}


def test_read_latest_empty_store_returns_none() -> None:
    connect, _rows = _factory()
    assert store.ProducerBundleStore(connect).read_latest() is None


def test_append_rejects_malformed_bundle_closed() -> None:
    connect, rows = _factory()
    bad = _bundle()
    bad["cases"] = []
    try:
        store.ProducerBundleStore(connect).append(bad)
    except store.StoreUnavailable as error:
        assert error.stage == "invalid_bundle"
    else:
        raise AssertionError("malformed bundle must fail closed")
    assert rows == {}


def test_broken_connect_collapses_to_closed_stage() -> None:
    def broken() -> object:
        raise RuntimeError("dial tcp: token=must-not-leak")

    bundles = store.ProducerBundleStore(broken)
    try:
        bundles.append(_bundle())
    except store.StoreUnavailable as error:
        assert error.stage == "connect"
        assert "token" not in str(error)
    else:
        raise AssertionError("broken connect must fail closed")


def test_ensure_schema_creates_app_owned_table() -> None:
    connect, _rows = _factory()
    connection = connect()
    bundles = store.ProducerBundleStore(connect)
    bundles.ensure_schema(connection)
    executed = "\n".join(connection.executed)  # type: ignore[attr-defined]
    assert "CREATE SCHEMA IF NOT EXISTS incident_memory_app" in executed
    assert "producer_bundles_v1" in executed
    assert "PRIMARY KEY (bundle_version)" in executed
