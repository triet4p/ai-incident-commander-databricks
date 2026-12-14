"""Local contracts for the app's cross-session memory checkpoint routes.

Everything here uses inline pins and a fake in-memory connection: these
tests prove the guard logic (incident isolation, service/batch/snapshot/
reference verification, TTL expiry, tamper rejection, fail-closed store
handling) without contacting Databricks or reading any project data.
They are not platform evidence.
"""

from __future__ import annotations

import http.client
import importlib.util
import json
import sys
import threading
from datetime import UTC, datetime, timedelta
from http.server import ThreadingHTTPServer
from pathlib import Path

_MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "apps"
    / "ai-incident-commander"
    / "memory_checkpoint.py"
)
_spec = importlib.util.spec_from_file_location("incident_memory_checkpoint_test", _MODULE_PATH)
memory = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = memory
_spec.loader.exec_module(memory)

_APP_PATH = (
    Path(__file__).resolve().parents[1] / "apps" / "ai-incident-commander" / "app.py"
)
_app_spec = importlib.util.spec_from_file_location("incident_probe_app_for_memory", _APP_PATH)
app = importlib.util.module_from_spec(_app_spec)
_app_spec.loader.exec_module(app)

_CREATED = datetime(2030, 4, 15, 14, 30, tzinfo=UTC)
_SNAPSHOT = "e527a26a74f765e72a6db7e864d20dc508f232fbe7ec7212b1a7bcbd34169ba1"
_CONTENT = "1c8e6950a19eb39ccbb743ba36eaf068c1ed392b9dfb3fc63dff32872e80323f"
_FAKE_TOKEN = "fake-short-lived-token-must-not-leak"


def _payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "session_id": "session-a-1",
        "incident_id": "incident-5241db878f60ca5dc457b525",
        "affected_service_id": "checkout-api",
        "batch_id": "batch-53eee30947ff7e5efef6a515",
        "retrieval_snapshot_sha256": _SNAPSHOT,
        "evidence_refs": [
            {
                "evidence_key": "alert-event-7833dcfaab20766eff32d196",
                "evidence_kind": "ALERT_EVENT",
                "content_sha256": _CONTENT,
                "source_pointer": (
                    "ai_incident_commander.gold_layer.incident_timeline"
                    "@batch-53eee30947ff7e5efef6a515"
                ),
            }
        ],
        "ttl_seconds": 3600,
    }
    payload.update(overrides)
    return payload


def _resume_query(**overrides: str) -> dict[str, str]:
    query = {
        "incident_id": "incident-5241db878f60ca5dc457b525",
        "affected_service_id": "checkout-api",
        "batch_id": "batch-53eee30947ff7e5efef6a515",
        "retrieval_snapshot_sha256": _SNAPSHOT,
        "evidence_refs": f"alert-event-7833dcfaab20766eff32d196:{_CONTENT}",
    }
    query.update(overrides)
    return query


class FakeCursor:
    def __init__(self, store: dict, executed: list | None = None) -> None:
        self._store = store
        self._executed = executed if executed is not None else []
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
        if sql.startswith("SELECT"):
            namespace, incident = params
            rows = self._store.get((namespace, incident), [])
            latest = max(rows, key=lambda r: r["checkpoint_version"], default=None)
            self._row = (
                tuple(latest[column] for column in memory._COLUMNS)
                if latest is not None
                else None
            )
            return
        if sql.startswith("INSERT"):
            values, namespace, incident, expected = params[:-3], *params[-3:]
            rows = self._store.setdefault((namespace, incident), [])
            current = max((r["checkpoint_version"] for r in rows), default=0)
            if current != expected:
                self.rowcount = 0
                return
            rows.append(dict(zip(memory._COLUMNS, values, strict=True)))
            self.rowcount = 1
            return
        raise AssertionError(f"unexpected SQL: {sql}")

    def fetchone(self) -> object:
        return self._row


class FakeConnection:
    def __init__(self, store: dict) -> None:
        self._store = store
        self.closed = False
        self.executed: list[str] = []

    def cursor(self) -> FakeCursor:
        return FakeCursor(self._store, self.executed)

    def close(self) -> None:
        self.closed = True


def _factory(store: dict | None = None):
    shared = {} if store is None else store
    return (lambda: FakeConnection(shared)), shared


def _broken_factory(message: str = "dial tcp: token=private-value"):
    def connect() -> object:
        raise RuntimeError(message)

    return connect


# --- happy path: write in session A, resume in a clean session B ---------


def test_write_then_clean_resume_returns_fresh_checkpoint():
    connect, _store = _factory()
    written = memory.write_checkpoint(connect, _payload(), now_utc=_CREATED)
    assert written["status"] == "WRITTEN"
    assert written["checkpoint_version"] == 1
    assert written["citation_allowed"] is False

    resumed = memory.resume_checkpoint(
        connect, _resume_query(), now_utc=_CREATED + timedelta(seconds=60)
    )
    assert resumed["status"] == "FOUND_FRESH"
    assert resumed["citation_allowed"] is True
    assert resumed["checkpoint_id"] == written["checkpoint_id"]
    assert resumed["evidence_refs"][0]["content_sha256"] == _CONTENT
    assert resumed["evidence_refs"][0]["evidence_key"] == (
        "alert-event-7833dcfaab20766eff32d196"
    )


def test_ensure_schema_creates_app_owned_schema_only():
    connections: list[FakeConnection] = []

    def factory() -> FakeConnection:
        conn = FakeConnection({})
        connections.append(conn)
        return conn

    result = memory.write_checkpoint(factory, _payload(), now_utc=_CREATED)
    assert result["status"] == "WRITTEN"
    sqls = [sql for conn in connections for sql in conn.executed]
    assert "CREATE SCHEMA IF NOT EXISTS incident_memory_app" in sqls
    assert any(
        "CREATE TABLE IF NOT EXISTS incident_memory_app.memory_checkpoints_v1" in sql
        for sql in sqls
    )
    assert not any("checkpoint_lab" in sql for sql in sqls)


def test_second_write_appends_next_version():
    connect, _store = _factory()
    first = memory.write_checkpoint(connect, _payload(), now_utc=_CREATED)
    second = memory.write_checkpoint(
        connect, _payload(session_id="session-a-2"), now_utc=_CREATED
    )
    assert first["checkpoint_version"] == 1
    assert second["checkpoint_version"] == 2
    resumed = memory.resume_checkpoint(
        connect, _resume_query(), now_utc=_CREATED + timedelta(seconds=1)
    )
    assert resumed["checkpoint_version"] == 2
    assert resumed["session_id"] == "session-a-2"


# --- isolation and scope guards -------------------------------------------


def test_other_incident_same_service_sees_nothing():
    connect, _store = _factory()
    memory.write_checkpoint(connect, _payload(), now_utc=_CREATED)
    resumed = memory.resume_checkpoint(
        connect,
        _resume_query(incident_id="incident-000000000000000000000000"),
        now_utc=_CREATED + timedelta(seconds=60),
    )
    assert resumed["status"] == "ABSENT"
    assert resumed["citation_allowed"] is False
    assert "evidence_refs" not in resumed
    assert "checkpoint_id" not in resumed


def test_wrong_service_batch_snapshot_and_ref_are_stale_without_bytes():
    connect, _store = _factory()
    memory.write_checkpoint(connect, _payload(), now_utc=_CREATED)
    later = _CREATED + timedelta(seconds=60)
    cases = (
        (_resume_query(affected_service_id="payments-api"), "SERVICE_MISMATCH"),
        (_resume_query(batch_id="batch-000000000000000000000000"), "BATCH_MISMATCH"),
        (_resume_query(retrieval_snapshot_sha256="0" * 64), "SNAPSHOT_MISMATCH"),
        (
            _resume_query(
                evidence_refs="alert-event-7833dcfaab20766eff32d196:" + "0" * 64
            ),
            "REF_MISMATCH",
        ),
    )
    for query, reason in cases:
        resumed = memory.resume_checkpoint(connect, query, now_utc=later)
        assert resumed["status"] == "STALE", reason
        assert resumed["reason"] == reason
        assert resumed["citation_allowed"] is False
        assert "evidence_refs" not in resumed


def test_tampered_stored_ref_fails_integrity():
    connect, store = _factory()
    memory.write_checkpoint(connect, _payload(), now_utc=_CREATED)
    rows = next(iter(store.values()))
    rows[0]["retrieval_snapshot_sha256"] = "f" * 64
    resumed = memory.resume_checkpoint(
        connect, _resume_query(), now_utc=_CREATED + timedelta(seconds=60)
    )
    assert resumed["status"] == "STALE"
    assert resumed["reason"] == "SNAPSHOT_MISMATCH"
    assert resumed["citation_allowed"] is False


def test_ttl_boundary_expires_exactly_at_expiry():
    connect, _store = _factory()
    memory.write_checkpoint(connect, _payload(ttl_seconds=60), now_utc=_CREATED)
    fresh = memory.resume_checkpoint(
        connect, _resume_query(), now_utc=_CREATED + timedelta(seconds=59)
    )
    assert fresh["status"] == "FOUND_FRESH"
    expired = memory.resume_checkpoint(
        connect, _resume_query(), now_utc=_CREATED + timedelta(seconds=60)
    )
    assert expired["status"] == "STALE"
    assert expired["reason"] == "EXPIRED"
    assert expired["citation_allowed"] is False
    assert "evidence_refs" not in expired


# --- fail-closed validation and store handling -----------------------------


def test_invalid_write_payloads_are_rejected_before_any_connection():
    calls = {"count": 0}

    def counting_factory() -> object:
        calls["count"] += 1
        return FakeConnection({})

    bad_payloads = [
        _payload(extra_field="nope"),
        _payload(retrieval_snapshot_sha256="not-hex"),
        _payload(ttl_seconds=0),
        _payload(ttl_seconds=True),
        _payload(evidence_refs=[]),
        _payload(
            evidence_refs=[
                {
                    "evidence_key": "ev-1",
                    "evidence_kind": "ALERT_EVENT",
                    "content_sha256": _CONTENT,
                    "source_pointer": "a.b@c",
                    "extra": 1,
                }
            ]
        ),
        _payload(
            evidence_refs=[
                {
                    "evidence_key": "ev-1",
                    "evidence_kind": "ALERT_EVENT",
                    "content_sha256": _CONTENT,
                    "source_pointer": "a.b@c",
                },
                {
                    "evidence_key": "ev-1",
                    "evidence_kind": "ALERT_EVENT",
                    "content_sha256": _CONTENT,
                    "source_pointer": "a.b@c",
                },
            ]
        ),
        "not-a-mapping",
    ]
    for payload in bad_payloads:
        result = memory.write_checkpoint(counting_factory, payload, now_utc=_CREATED)
        assert result["status"] == "REJECTED"
        assert result["citation_allowed"] is False
    assert calls["count"] == 0


def test_store_unavailable_fails_closed_without_leaking_error_text():
    written = memory.write_checkpoint(
        _broken_factory(), _payload(), now_utc=_CREATED
    )
    assert written["status"] == "STORE_UNAVAILABLE"
    assert written["stage"] == "connect"
    assert "private-value" not in json.dumps(written)

    resumed = memory.resume_checkpoint(
        _broken_factory(), _resume_query(), now_utc=_CREATED
    )
    assert resumed["status"] == "STORE_UNAVAILABLE"
    assert resumed["citation_allowed"] is False
    assert "evidence_refs" not in resumed
    assert "private-value" not in json.dumps(resumed)


def test_missing_binding_fails_closed_before_mint():
    mint_calls = []

    def minter(endpoint: str) -> str:
        mint_calls.append(endpoint)
        return _FAKE_TOKEN

    try:
        memory.make_connect_from_env(
            {"LAKEBASE_ENDPOINT": "projects/x/branches/y/endpoints/primary"},
            credential_minter=minter,
            connector=lambda **kwargs: object(),
        )
    except memory.StoreUnavailable as error:
        assert error.stage == "connect"
        assert error.code == "BINDING_MISSING"
    else:
        raise AssertionError("missing binding must fail closed")
    assert mint_calls == []


def test_factory_mints_and_passes_token_only_to_connector():
    seen: dict[str, object] = {}

    def connector(**kwargs: object) -> object:
        seen.update(kwargs)
        return object()

    connect = memory.make_connect_from_env(
        {
            "PGHOST": "db.example.invalid",
            "PGPORT": "5432",
            "PGDATABASE": "databricks_postgres",
            "PGUSER": "app-role",
            "LAKEBASE_ENDPOINT": "projects/x/branches/y/endpoints/primary",
        },
        credential_minter=lambda endpoint: _FAKE_TOKEN,
        connector=connector,
    )
    connect()
    assert seen["password"] == _FAKE_TOKEN
    assert seen["host"] == "db.example.invalid"


def test_resume_query_validation_rejects_malformed_input():
    connect, _store = _factory()
    memory.write_checkpoint(connect, _payload(), now_utc=_CREATED)
    for query in (
        {},
        {**_resume_query(), "extra": "1"},
        _resume_query(evidence_refs="no-colon-here"),
        _resume_query(evidence_refs="ev-1:not-hex"),
        _resume_query(retrieval_snapshot_sha256="short"),
    ):
        resumed = memory.resume_checkpoint(
            connect, query, now_utc=_CREATED + timedelta(seconds=1)
        )
        assert resumed["status"] == "REJECTED"
        assert resumed["citation_allowed"] is False


# --- HTTP surface -----------------------------------------------------------


def _http_server(monkeypatch, connect):
    monkeypatch.setattr(app, "_memory_connect", lambda: connect)
    server = ThreadingHTTPServer(("127.0.0.1", 0), app.ProbeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def _request(server, method: str, path: str, body: dict | None = None):
    conn = http.client.HTTPConnection(
        "127.0.0.1", server.server_address[1], timeout=5
    )
    try:
        conn.request(
            method,
            path,
            body=json.dumps(body) if body is not None else None,
            headers={"Content-Type": "application/json"} if body is not None else {},
        )
        response = conn.getresponse()
        return response.status, json.loads(response.read().decode("utf-8"))
    finally:
        conn.close()


def test_http_write_and_resume_roundtrip(monkeypatch):
    connect, _store = _factory()
    server = _http_server(monkeypatch, connect)
    try:
        status, written = _request(
            server, "POST", "/probe/memory/checkpoint", _payload()
        )
        assert status == 200
        assert written["status"] == "WRITTEN"
        query = "&".join(f"{k}={v}" for k, v in _resume_query().items())
        status, resumed = _request(server, "GET", f"/probe/memory/resume?{query}")
        assert status == 200
        assert resumed["status"] == "FOUND_FRESH"
        assert resumed["citation_allowed"] is True
        assert resumed["checkpoint_id"] == written["checkpoint_id"]
    finally:
        server.shutdown()
        server.server_close()


def test_http_resume_without_params_is_closed_rejection(monkeypatch):
    connect, _store = _factory()
    server = _http_server(monkeypatch, connect)
    try:
        status, resumed = _request(server, "GET", "/probe/memory/resume")
        assert status == 200
        assert resumed["status"] == "REJECTED"
        assert resumed["citation_allowed"] is False
    finally:
        server.shutdown()
        server.server_close()
