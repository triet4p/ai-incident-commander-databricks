"""Local contracts for the app's Lakebase (Postgres) binding probe.

Everything here uses inline PG* settings and fake mint/connect objects: these
tests prove the probe fails closed without the runtime-injected binding,
mints only through the injected minter, never copies the token or exception
text into its output, and reports only the observed identity/database
privileges. They never contact Databricks and are not platform evidence.
"""

from __future__ import annotations

import hashlib
import http.client
import importlib.util
import json
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

_MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "apps"
    / "ai-incident-commander"
    / "lakebase_probe.py"
)
_spec = importlib.util.spec_from_file_location("incident_lakebase_probe_test", _MODULE_PATH)
probe = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(probe)

_APP_PATH = (
    Path(__file__).resolve().parents[1] / "apps" / "ai-incident-commander" / "app.py"
)
_app_spec = importlib.util.spec_from_file_location("incident_probe_app_for_lakebase", _APP_PATH)
app = importlib.util.module_from_spec(_app_spec)
_app_spec.loader.exec_module(app)

_FAKE_TOKEN = "fake-short-lived-token-must-not-leak"
_FAKE_USER = "11111111-2222-3333-4444-555555555555"
_ENDPOINT = "projects/example/branches/main/endpoints/primary"


def _env(**overrides: str) -> dict[str, str]:
    env = {
        "PGHOST": "ep-example.database.invalid",
        "PGPORT": "5432",
        "PGDATABASE": "databricks_postgres",
        "PGUSER": _FAKE_USER,
        "PGSSLMODE": "require",
        "LAKEBASE_ENDPOINT": _ENDPOINT,
    }
    env.update(overrides)
    return env


class FakeCursor:
    def __init__(self, rows: list, *, fail_on_execute: int | None = None) -> None:
        self.rows = list(rows)
        self.fail_on_execute = fail_on_execute
        self.executes = 0
        self.statements: list[str] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, statement: str) -> None:
        self.executes += 1
        self.statements.append(statement)
        if self.fail_on_execute == self.executes:
            raise RuntimeError("capability query exploded")

    def fetchone(self):
        return self.rows.pop(0)


class FakeConnection:
    def __init__(self, cursor: FakeCursor) -> None:
        self._cursor = cursor
        self.closed = False

    def cursor(self) -> FakeCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


def _capability_row(**overrides: object) -> tuple:
    row = {
        "user": _FAKE_USER,
        "database": "databricks_postgres",
        "connect": True,
        "create": True,
        "can_login": True,
        "superuser": False,
        "createdb": False,
        "createrole": False,
        "bypassrls": False,
    }
    row.update(overrides)
    return (
        row["user"],
        row["database"],
        row["connect"],
        row["create"],
        row["can_login"],
        row["superuser"],
        row["createdb"],
        row["createrole"],
        row["bypassrls"],
    )


def _forbidden(*args: object, **kwargs: object) -> object:
    raise AssertionError("must not be called when configuration is missing")


# --- fail-closed configuration -----------------------------------------------


def test_missing_pg_vars_fail_closed_without_mint_or_connect():
    env = _env()
    del env["PGHOST"]
    del env["PGUSER"]
    result = probe.run_lakebase_probe(
        env, credential_minter=_forbidden, connector=_forbidden
    )
    assert result["status"] == "LAKEBASE_BINDING_MISSING"
    assert result["error_class"] == "NOT_ATTEMPTED"
    assert result["missing_pg_vars"] == ["PGHOST", "PGUSER"]


def test_missing_endpoint_fails_closed_without_mint_or_connect():
    env = _env()
    del env["LAKEBASE_ENDPOINT"]
    result = probe.run_lakebase_probe(
        env, credential_minter=_forbidden, connector=_forbidden
    )
    assert result["status"] == "LAKEBASE_ENDPOINT_MISSING"
    assert result["error_class"] == "CONFIGURATION_MISSING"


def test_invalid_pgport_fails_closed_without_mint_or_connect():
    result = probe.run_lakebase_probe(
        _env(PGPORT="not-a-port"),
        credential_minter=_forbidden,
        connector=_forbidden,
    )
    assert result["status"] == "LAKEBASE_CONFIG_INVALID"
    assert result["error_class"] == "CONFIGURATION_MISSING"


# --- happy path ---------------------------------------------------------------


def test_probe_mints_via_injected_minter_and_reports_observed_capability():
    cursor = FakeCursor([(1,), _capability_row()])
    connection = FakeConnection(cursor)
    minted_for: list[str] = []
    connect_kwargs: dict[str, object] = {}

    def minter(endpoint: str) -> str:
        minted_for.append(endpoint)
        return _FAKE_TOKEN

    def connector(**kwargs: object) -> FakeConnection:
        connect_kwargs.update(kwargs)
        return connection

    result = probe.run_lakebase_probe(
        _env(), credential_minter=minter, connector=connector
    )

    assert minted_for == [_ENDPOINT]
    assert connect_kwargs["password"] == _FAKE_TOKEN
    assert connect_kwargs["host"] == "ep-example.database.invalid"
    assert connect_kwargs["port"] == 5432
    assert connect_kwargs["dbname"] == "databricks_postgres"
    assert connect_kwargs["user"] == _FAKE_USER
    assert connect_kwargs["sslmode"] == "require"
    assert result["status"] == "OK"
    assert result["error_class"] == "NONE"
    assert result["select_1_ok"] is True
    assert result["database_privileges"] == {"connect": True, "create": True}
    assert result["role_attributes"] == {
        "can_login": True,
        "superuser": False,
        "createdb": False,
        "createrole": False,
        "bypassrls": False,
    }
    assert result["identity"]["matches_runtime_pguser"] is True
    assert result["database"]["current_database"] == "databricks_postgres"
    assert result["database"]["matches_runtime_pgdatabase"] is True
    assert cursor.statements[0] == "SELECT 1"
    assert connection.closed is True
    dumped = json.dumps(result)
    assert _FAKE_TOKEN not in dumped
    assert _FAKE_USER not in dumped
    assert result["identity"]["current_user_reduced"] == {
        "sha256_prefix16": hashlib.sha256(_FAKE_USER.encode()).hexdigest()[:16],
        "suffix4": _FAKE_USER[-4:],
    }


def test_probe_reports_identity_mismatch_instead_of_hiding_it():
    cursor = FakeCursor([(1,), _capability_row(user="someone-else@example.invalid")])
    result = probe.run_lakebase_probe(
        _env(),
        credential_minter=lambda endpoint: _FAKE_TOKEN,
        connector=lambda **kwargs: FakeConnection(cursor),
    )
    assert result["status"] == "OK"
    assert result["identity"]["matches_runtime_pguser"] is False


# --- closed error labels --------------------------------------------------------


def test_mint_failure_reduces_message_and_never_leaks_token_material():
    message = f"mint rejected token={_FAKE_TOKEN}"
    expected = hashlib.sha256(message.encode()).hexdigest()[:16]

    def broken_minter(endpoint: str) -> str:
        raise RuntimeError(message)

    result = probe.run_lakebase_probe(
        _env(), credential_minter=broken_minter, connector=_forbidden
    )
    assert result["status"] == "CREDENTIAL_MINT_FAILED"
    assert result["error_class"] == "AUTH_FAILED"
    assert result["error_type"] == "RuntimeError"
    assert result["error_message_reduced"] == f"sha256:{expected}"
    assert _FAKE_TOKEN not in json.dumps(result)
    assert message not in json.dumps(result)


def test_empty_minted_token_fails_closed_before_connect():
    result = probe.run_lakebase_probe(
        _env(), credential_minter=lambda endpoint: "", connector=_forbidden
    )
    assert result["status"] == "CREDENTIAL_MINT_FAILED"
    assert result["error_type"] == "EmptyCredential"


def test_connect_failure_keeps_sqlstate_and_drops_message():
    class FakeOperationalError(Exception):
        sqlstate = "28000"

    def broken_connector(**kwargs: object) -> object:
        raise FakeOperationalError(f"auth failed password={_FAKE_TOKEN}")

    result = probe.run_lakebase_probe(
        _env(),
        credential_minter=lambda endpoint: _FAKE_TOKEN,
        connector=broken_connector,
    )
    assert result["status"] == "CONNECT_FAILED"
    assert result["error_class"] == "CONNECT_FAILED"
    assert result["error_type"] == "FakeOperationalError"
    assert result["sqlstate"] == "28000"
    assert _FAKE_TOKEN not in json.dumps(result)


def test_unexpected_select_1_value_is_a_closed_failure():
    cursor = FakeCursor([(2,), _capability_row()])
    connection = FakeConnection(cursor)
    result = probe.run_lakebase_probe(
        _env(),
        credential_minter=lambda endpoint: _FAKE_TOKEN,
        connector=lambda **kwargs: connection,
    )
    assert result["status"] == "SELECT_1_UNEXPECTED"
    assert result["error_class"] == "QUERY_FAILED"
    assert connection.closed is True


def test_capability_query_failure_is_a_closed_failure():
    cursor = FakeCursor([(1,), _capability_row()], fail_on_execute=2)
    connection = FakeConnection(cursor)
    result = probe.run_lakebase_probe(
        _env(),
        credential_minter=lambda endpoint: _FAKE_TOKEN,
        connector=lambda **kwargs: connection,
    )
    assert result["status"] == "QUERY_FAILED"
    assert result["error_class"] == "QUERY_FAILED"
    assert result["error_type"] == "RuntimeError"
    assert "capability query exploded" not in json.dumps(result)
    assert connection.closed is True


# --- HTTP surface ---------------------------------------------------------------


def test_http_lakebase_probe_without_binding_is_closed_label(monkeypatch):
    for name in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGSSLMODE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LAKEBASE_ENDPOINT", _ENDPOINT)
    server = ThreadingHTTPServer(("127.0.0.1", 0), app.ProbeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        conn = http.client.HTTPConnection(
            "127.0.0.1", server.server_address[1], timeout=5
        )
        try:
            conn.request("GET", "/probe/lakebase")
            response = conn.getresponse()
            body = json.loads(response.read().decode("utf-8"))
            assert response.status == 200
        finally:
            conn.close()
    finally:
        server.shutdown()
        server.server_close()
    assert body["status"] == "LAKEBASE_BINDING_MISSING"
    assert body["missing_pg_vars"] == ["PGHOST", "PGPORT", "PGDATABASE", "PGUSER"]
