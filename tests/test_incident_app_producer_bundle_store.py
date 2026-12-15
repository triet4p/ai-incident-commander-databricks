"""Local contracts for the producer bundle Lakebase store.

Everything here uses a fake in-memory connection: these tests prove the
versioning, guarded-append, exact-key readback and placement-key matching
logic of the store without contacting Databricks or reading project data.
They are not platform evidence.
"""

from __future__ import annotations

import importlib.util
import json
import re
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

CASE_ID = "incident-5241db878f60ca5dc457b525"
RUN_A = "run_" + "a" * 32
RUN_B = "run_" + "b" * 32
CALL_A = "call_" + "c" * 32
CITATION_A = "cite_" + "e" * 24
REF_A = "ref_" + "d" * 24
EVIDENCE_A = "alert-event-7833dcfa0000000000000001"


class FakeCursor:
    def __init__(self, rows: dict, executed: list) -> None:
        self._rows = rows
        self._executed = executed
        self._row = None
        self._matched: list[tuple] = []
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
        if sql.startswith("SELECT") and "WHERE" in sql and "producer_bundles_v1" in sql:
            columns = re.findall(r"(\w+) = %s", sql)
            filters = dict(zip(columns, params, strict=True))
            matched = [
                record
                for record in self._rows.values()
                if all(record[column] == value for column, value in filters.items())
            ]
            matched.sort(key=lambda record: record["bundle_version"], reverse=True)
            self._matched = [tuple(r[column] for column in store._COLUMNS) for r in matched[:2]]
            self._row = self._matched[0] if self._matched else None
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

    def fetchall(self) -> list[tuple]:
        return list(self._matched)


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


def _bundle(
    run_id: str = RUN_A,
    *,
    mode: str = "preload",
    mcp_call_id: str | None = CALL_A,
    citation_id: str = CITATION_A,
    ref_id: str = REF_A,
    split: str = "dev",
    evidence_id: str = EVIDENCE_A,
) -> dict[str, object]:
    return {
        "schema": "answer-producer-output/v1",
        "split": split,
        "cases": [
            {
                "case_id": CASE_ID,
                "split": split,
                "status": "PUBLISHED",
                "pins": {
                    "run_id": run_id,
                    "mcp_call_id": mcp_call_id,
                    "mode": mode,
                },
                "claims": [
                    {
                        "claim_id": f"claim_{evidence_id}",
                        "section": "TIMELINE",
                        "citations": [
                            {"citation_id": citation_id, "evidence_key": evidence_id}
                        ],
                    }
                ],
                "grants": {citation_id: evidence_id},
                "delivered_evidence_keys": [evidence_id],
                "trace_complete": False,
                "gap_claim_present": False,
                "trace_event": {
                    "kind": "INVESTIGATE_RUN",
                    "run_id": run_id,
                    "mcp_call_id": mcp_call_id,
                    "mode": mode,
                    "citation_id": citation_id,
                    "ref_id": ref_id,
                    "evidence_id": evidence_id,
                },
            }
        ],
    }


def _assert_unavailable(stage: str, thunk) -> None:
    try:
        thunk()
    except store.StoreUnavailable as error:
        assert error.stage == stage
    else:
        raise AssertionError(f"expected StoreUnavailable({stage!r})")


def _stored_row(bundle: dict[str, object]):
    connect, _rows = _factory()
    bundles = store.ProducerBundleStore(connect)
    bundles.append(bundle)
    case = bundle["cases"][0]  # type: ignore[index]
    return bundles.read_by_key(case["pins"]["run_id"])  # type: ignore[index]


def _match(row, **overrides):
    key = {
        "case_id": CASE_ID,
        "split": "dev",
        "arm": "preload",
        "run_id": RUN_A,
        "mcp_call_id": CALL_A,
        "citation_id": CITATION_A,
        "ref_id": REF_A,
    }
    key.update(overrides)
    return store.match_bundle_row(row, **key)


def test_append_versions_and_read_by_key_roundtrips() -> None:
    connect, rows = _factory()
    bundles = store.ProducerBundleStore(connect)

    first = bundles.append(_bundle())
    second = bundles.append(_bundle(run_id=RUN_B))

    assert first["bundle_version"] == 1
    assert second["bundle_version"] == 2
    assert first["bundle_sha256"] == store.bundle_sha256_of(_bundle())

    picked = bundles.read_by_key(RUN_A)
    assert picked is not None
    assert picked["bundle_version"] == 1
    assert picked["run_id"] == RUN_A
    assert picked["mcp_call_id"] == CALL_A
    assert picked["citation_id"] == CITATION_A
    parsed = json.loads(str(picked["bundle_json"]))
    assert parsed["cases"][0]["pins"]["run_id"] == RUN_A
    assert parsed["cases"][0]["pins"]["mode"] == "preload"
    trace = json.loads(str(picked["trace_event_json"]))
    assert trace["run_id"] == RUN_A
    assert set(rows) == {1, 2}


def test_read_by_key_returns_exact_row_not_newest() -> None:
    connect, _rows = _factory()
    bundles = store.ProducerBundleStore(connect)
    bundles.append(_bundle(run_id=RUN_A))
    bundles.append(_bundle(run_id=RUN_B))

    # The newer RUN_B row must not shadow the intended RUN_A bundle.
    picked = bundles.read_by_key(RUN_A, mcp_call_id=CALL_A)
    assert picked is not None
    assert picked["run_id"] == RUN_A
    assert picked["bundle_version"] == 1
    newest = bundles.read_by_key(RUN_B)
    assert newest is not None
    assert newest["bundle_version"] == 2


def test_read_by_key_wrong_key_returns_none() -> None:
    connect, _rows = _factory()
    bundles = store.ProducerBundleStore(connect)
    bundles.append(_bundle(run_id=RUN_A))

    assert bundles.read_by_key(RUN_B) is None
    assert bundles.read_by_key(RUN_A, mcp_call_id="call_" + "9" * 32) is None
    assert bundles.read_by_key(RUN_A, case_id="incident-other") is None
    assert bundles.read_by_key(RUN_A, citation_id="cite_" + "9" * 24) is None


def test_read_by_key_empty_store_and_missing_run() -> None:
    connect, _rows = _factory()
    bundles = store.ProducerBundleStore(connect)
    assert bundles.read_by_key(RUN_A) is None
    _assert_unavailable("key_incomplete", lambda: bundles.read_by_key(""))
    _assert_unavailable("key_incomplete", lambda: bundles.read_by_key(None))


def test_read_by_key_ambiguous_duplicate_key_rejected() -> None:
    connect, _rows = _factory()
    bundles = store.ProducerBundleStore(connect)
    bundles.append(_bundle(run_id=RUN_A))
    bundles.append(_bundle(run_id=RUN_A))

    _assert_unavailable("ambiguous_key", lambda: bundles.read_by_key(RUN_A))


def test_match_right_key_returns_bundle() -> None:
    bundle = _bundle()
    row = _stored_row(bundle)

    matched = _match(row, bundle_sha256=store.bundle_sha256_of(bundle))

    assert matched["bundle"] == bundle
    assert matched["case_id"] == CASE_ID
    assert matched["split"] == "dev"
    assert matched["arm"] == "preload"
    assert matched["run_id"] == RUN_A
    assert matched["mcp_call_id"] == CALL_A
    assert matched["citation_id"] == CITATION_A
    assert matched["ref_id"] == REF_A
    assert matched["stored_sha256"] == matched["bundle_sha256"]


def test_match_wrong_key_parts_rejected() -> None:
    row = _stored_row(_bundle())

    for overrides in (
        {"arm": "direct"},
        {"arm": "on-demand"},
        {"run_id": RUN_B},
        {"mcp_call_id": "call_" + "9" * 32},
        {"citation_id": "cite_" + "9" * 24},
        {"ref_id": "ref_" + "9" * 24},
        {"case_id": "incident-other"},
        {"bundle_sha256": "0" * 64},
    ):
        _assert_unavailable("key_mismatch", lambda o=overrides: _match(row, **o))


def test_match_incomplete_key_rejected() -> None:
    row = _stored_row(_bundle())

    _assert_unavailable("key_incomplete", lambda: _match(row, ref_id=""))
    _assert_unavailable("key_incomplete", lambda: _match(row, mcp_call_id=""))
    _assert_unavailable("key_incomplete", lambda: _match(row, run_id=""))
    _assert_unavailable("key_incomplete", lambda: _match(row, arm="smoke"))
    _assert_unavailable("split_not_approved", lambda: _match(row, split="staging"))
    _assert_unavailable("no_bundle_row", lambda: _match(None))


def test_match_holdout_requires_approval() -> None:
    row = _stored_row(_bundle(split="holdout"))

    _assert_unavailable(
        "holdout_not_approved",
        lambda: _match(row, split="holdout", holdout_approved=False),
    )
    matched = _match(row, split="holdout", holdout_approved=True)
    assert matched["split"] == "holdout"


def test_match_dev_bundle_named_as_holdout_rejected() -> None:
    row = _stored_row(_bundle(split="dev"))

    _assert_unavailable(
        "key_mismatch",
        lambda: _match(row, split="holdout", holdout_approved=True),
    )


def test_match_direct_arm_without_call() -> None:
    row = _stored_row(_bundle(mode="direct", mcp_call_id=None))

    matched = _match(row, arm="direct", mcp_call_id="")
    assert matched["arm"] == "direct"
    assert matched["mcp_call_id"] is None
    _assert_unavailable(
        "key_mismatch",
        lambda: _match(row, arm="direct", mcp_call_id=CALL_A),
    )


def test_match_armless_bundle_rejected() -> None:
    bundle = _bundle()
    case = bundle["cases"][0]  # type: ignore[index]
    del case["pins"]["mode"]  # type: ignore[index]
    del case["trace_event"]["mode"]  # type: ignore[index]
    row = _stored_row(bundle)

    _assert_unavailable("key_mismatch", lambda: _match(row))


def test_match_tampered_stored_bytes_rejected() -> None:
    row = dict(_stored_row(_bundle()))
    row["bundle_json"] = str(row["bundle_json"]) + " "

    _assert_unavailable("stored_sha_mismatch", lambda: _match(row))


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
