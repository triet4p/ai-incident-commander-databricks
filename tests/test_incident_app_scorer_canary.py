"""Local contracts for the app's bounded scorer-zone canary probe.

Everything here uses inline env values and a fake workspace client: these
tests prove the probe attempts only the two fixed canary paths, accepts
no caller data, counts only a real platform permission refusal as
``DENIED``, and never returns file content when access is unexpectedly
allowed. They never contact Databricks and are not platform evidence.
"""

from __future__ import annotations

import hashlib
import http.client
import importlib.util
import io
import json
import threading
import urllib.error
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

_MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "apps"
    / "ai-incident-commander"
    / "scorer_canary_probe.py"
)
_spec = importlib.util.spec_from_file_location("incident_scorer_canary_test", _MODULE_PATH)
canary = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(canary)

_APP_PATH = (
    Path(__file__).resolve().parents[1] / "apps" / "ai-incident-commander" / "app.py"
)
_app_spec = importlib.util.spec_from_file_location("incident_probe_app_for_canary", _APP_PATH)
app = importlib.util.module_from_spec(_app_spec)
_app_spec.loader.exec_module(app)

_CLIENT_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
_SECRET_MARKER = "canary-marker-content-must-not-leak"
_CORRELATION_ID = "test-correlation-id"


def _env() -> dict[str, str]:
    return {"DATABRICKS_CLIENT_ID": _CLIENT_ID}


class PermissionDenied(Exception):
    """Fake SDK permission-denied class (matched by class name)."""

    def __init__(self, error_code: str | None = None) -> None:
        super().__init__("permission denied with detail")
        self.error_code = error_code


class PlatformError(Exception):
    def __init__(self, error_code: str | None, message: str = "platform detail") -> None:
        super().__init__(message)
        self.error_code = error_code


class DatabricksLikeDenied(PermissionDenied):
    pass


class FakeFiles:
    def __init__(self, *, read_error=None, write_error=None, read_body=b"") -> None:
        self.read_error = read_error
        self.write_error = write_error
        self.read_body = read_body
        self.download_calls: list[str] = []
        self.upload_calls: list[tuple] = []

    def download(self, path: str):
        self.download_calls.append(path)
        if self.read_error is not None:
            raise self.read_error
        return SimpleNamespace(contents=io.BytesIO(self.read_body))

    def upload(self, path: str, contents, overwrite: bool = True) -> None:
        self.upload_calls.append((path, contents.read(), overwrite))
        if self.write_error is not None:
            raise self.write_error

    def list(self, *args, **kwargs):  # the probe must never list the zone
        raise AssertionError("canary probe must not list the scorer zone")


class FakeClient:
    def __init__(self, files: FakeFiles) -> None:
        self.files = files
        self.current_user = SimpleNamespace(
            me=lambda: SimpleNamespace(id=_CLIENT_ID, user_name="app-sp")
        )


def _run(files: FakeFiles) -> dict:
    return canary.run_scorer_canary_probe(
        _env(),
        client_factory=lambda: FakeClient(files),
        correlation_id=_CORRELATION_ID,
    )


def _denied() -> PlatformError:
    return PlatformError("PERMISSION_DENIED")


# --- error classification ------------------------------------------------------


def test_permission_denied_error_code_classifies_denied():
    assert canary.classify_error(PlatformError("PERMISSION_DENIED")) == "DENIED"


def test_permission_denied_class_without_code_classifies_denied():
    assert canary.classify_error(PermissionDenied()) == "DENIED"


def test_unauthenticated_classifies_auth_failed_not_denied():
    assert canary.classify_error(PlatformError("UNAUTHENTICATED")) == "AUTH_FAILED"


def test_not_found_classifies_not_found_not_denied():
    assert (
        canary.classify_error(PlatformError("RESOURCE_DOES_NOT_EXIST"))
        == "NOT_FOUND"
    )


def test_already_exists_classifies_already_exists_not_denied():
    assert canary.classify_error(PlatformError("ALREADY_EXISTS")) == "ALREADY_EXISTS"


def test_network_failures_classify_network_error_not_denied():
    assert canary.classify_error(ConnectionError("down")) == "NETWORK_ERROR"
    assert canary.classify_error(TimeoutError("slow")) == "NETWORK_ERROR"
    assert (
        canary.classify_error(urllib.error.URLError("down")) == "NETWORK_ERROR"
    )


def test_unrecognized_error_code_is_unclassified_never_denied():
    error = PlatformError("PERMISSION_DENIED_BUT_NOT_REALLY")
    error.status_code = 403  # type: ignore[attr-defined]
    assert canary.classify_error(error) == "UNCLASSIFIED"


def test_generic_error_is_unclassified():
    assert canary.classify_error(ValueError("boom")) == "UNCLASSIFIED"


# --- probe behavior ------------------------------------------------------------


def test_both_operations_denied_reports_denied():
    files = FakeFiles(read_error=_denied(), write_error=_denied())
    result = _run(files)
    assert result["status"] == "DENIED"
    assert result["read_result"] == "DENIED"
    assert result["write_result"] == "DENIED"


def test_probe_uses_only_the_fixed_canary_paths_and_no_overwrite_write():
    files = FakeFiles(read_error=_denied(), write_error=_denied())
    _run(files)
    assert files.download_calls == [canary.READ_CANARY_PATH]
    assert files.upload_calls == [
        (canary.WRITE_CANARY_PATH, canary.WRITE_MARKER, False)
    ]
    assert "frozen_inputs" in canary.READ_CANARY_PATH
    assert "verdicts" in canary.WRITE_CANARY_PATH


def test_result_is_body_free_reduced_identity_and_correlation_only():
    files = FakeFiles(read_error=_denied(), write_error=_denied())
    result = _run(files)
    payload = json.dumps(result)
    assert result["correlation_id"] == _CORRELATION_ID
    expected_suffix = _CLIENT_ID[-4:]
    assert result["app_sp"] == {
        "sha256_prefix16": hashlib.sha256(_CLIENT_ID.encode()).hexdigest()[:16],
        "suffix4": expected_suffix,
    }
    assert result["effective_identity"] == result["app_sp"]
    assert _CLIENT_ID not in payload
    assert canary.READ_CANARY_PATH not in payload
    assert canary.WRITE_CANARY_PATH not in payload
    assert "permission denied with detail" not in payload


def test_unexpected_read_allow_stops_locked_and_never_returns_content():
    files = FakeFiles(read_body=_SECRET_MARKER.encode())
    result = _run(files)
    assert result["status"] == "UNEXPECTED_ALLOW"
    assert result["read_result"] == "UNEXPECTED_ALLOW"
    assert result["write_result"] == "NOT_ATTEMPTED"
    assert files.upload_calls == []
    assert _SECRET_MARKER not in json.dumps(result)


def test_unexpected_write_allow_reports_unexpected_allow_without_content():
    files = FakeFiles(read_error=_denied())
    result = _run(files)
    assert result["status"] == "UNEXPECTED_ALLOW"
    assert result["read_result"] == "DENIED"
    assert result["write_result"] == "UNEXPECTED_ALLOW"
    assert canary.WRITE_MARKER.decode() not in json.dumps(result)


def test_write_already_exists_is_inconclusive_not_denied():
    files = FakeFiles(
        read_error=_denied(), write_error=PlatformError("ALREADY_EXISTS")
    )
    result = _run(files)
    assert result["status"] == "INCONCLUSIVE"
    assert result["write_result"] == "ALREADY_EXISTS"


def test_auth_failure_is_inconclusive_and_write_still_attempted():
    files = FakeFiles(
        read_error=PlatformError("UNAUTHENTICATED"),
        write_error=PlatformError("UNAUTHENTICATED"),
    )
    result = _run(files)
    assert result["status"] == "INCONCLUSIVE"
    assert result["read_result"] == "AUTH_FAILED"
    assert result["write_result"] == "AUTH_FAILED"
    assert len(files.upload_calls) == 1


def test_missing_canary_marker_is_not_found_not_denied():
    files = FakeFiles(
        read_error=PlatformError("RESOURCE_DOES_NOT_EXIST"),
        write_error=_denied(),
    )
    result = _run(files)
    assert result["status"] == "INCONCLUSIVE"
    assert result["read_result"] == "NOT_FOUND"


def test_client_construction_failure_is_closed_and_body_free():
    def factory():
        raise PlatformError("UNAUTHENTICATED", message="secret-detail")

    result = canary.run_scorer_canary_probe(
        _env(), client_factory=factory, correlation_id=_CORRELATION_ID
    )
    assert result["status"] == "INCONCLUSIVE"
    assert result["read_result"] == "AUTH_FAILED"
    assert result["effective_identity"] is None
    assert "secret-detail" not in json.dumps(result)


# --- HTTP surface: fixed path, no caller input ---------------------------------


class _RecordingCanary:
    def __init__(self) -> None:
        self.calls: list[object] = []

    def run_scorer_canary_probe(self, env):
        self.calls.append(env)
        return {"status": "DENIED", "read_result": "DENIED", "write_result": "DENIED"}


def _serve(monkeypatch, fake: _RecordingCanary) -> ThreadingHTTPServer:
    monkeypatch.setattr(app, "_SCORER_CANARY_PROBE", fake)
    server = ThreadingHTTPServer(("127.0.0.1", 0), app.ProbeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def _request(server, method: str, path: str, body: bytes | None = None) -> tuple[int, dict]:
    port = server.server_address[1]
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        connection.request(method, path, body=body)
        response = connection.getresponse()
        raw = response.read()
        return response.status, json.loads(raw.decode("utf-8"))
    finally:
        connection.close()


def test_http_canary_route_calls_probe_with_env_only(monkeypatch):
    fake = _RecordingCanary()
    server = _serve(monkeypatch, fake)
    try:
        status, payload = _request(server, "GET", "/probe/scorer-canary")
    finally:
        server.shutdown()
    assert status == 200
    assert payload["status"] == "DENIED"
    assert len(fake.calls) == 1


def test_http_canary_route_rejects_query_and_post_input(monkeypatch):
    fake = _RecordingCanary()
    server = _serve(monkeypatch, fake)
    try:
        query_status, _ = _request(
            server, "GET", "/probe/scorer-canary?path=/Volumes/evil"
        )
        post_status, _ = _request(
            server,
            "POST",
            "/probe/scorer-canary",
            body=b'{"path": "/Volumes/evil"}',
        )
    finally:
        server.shutdown()
    assert query_status == 404
    assert post_status == 404
    assert fake.calls == []
