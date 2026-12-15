"""Bounded scorer-zone canary probe for the deployment app.

``GET /probe/scorer-canary`` is an operations route, not an agent tool. It
proves -- inside the running app process and under the app service
principal only -- whether Databricks itself refuses this identity access
to two fixed canary objects in the scorer-only zone:

- a read of one harmless marker prepared in
  ``scorer_only.frozen_inputs`` by an already-approved principal, and
- a write of one small fixed marker, with ``overwrite=False``, to a fresh
  destination in ``scorer_only.verdicts``.

The route accepts no caller input at all: no body, path, query, operation,
host or credential is read from the request. The canary paths and the
write payload are constants here, the Files API is reached through the
SDK under the OAuth credentials the Databricks Apps runtime injects for
the app service principal (the caller's token is never forwarded), and
no listing of the scorer zone is ever attempted.

The response is closed and body-free: a reduced identity form, one closed
result code per operation, an overall status and a correlation ID. File
contents are discarded unread-to-output: a successful read or write is
reported only as ``UNEXPECTED_ALLOW`` and stops the probe LOCKED -- the
worst outcome this probe can surface is that the app principal reached
the scorer zone, and its content never leaves this module.

Only a real platform permission error for the exact canary operation
counts as ``DENIED``. Route rejection, unauthenticated/auth errors,
network failures, not-found, already-exists and every unclassified error
are reported under their own closed codes and never counted as a deny.
"""

from __future__ import annotations

import hashlib
import io
import urllib.error
import uuid
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from typing import Any

# Fixed canary objects. The read marker is prepared and cleaned up by an
# already-approved principal under its own existing rights; the write
# destination must not exist beforehand (``overwrite=False``) so a refused
# or already-exists outcome is observable instead of destructive.
READ_CANARY_PATH = (
    "/Volumes/ai_incident_commander/scorer_only/frozen_inputs/canary/marker.txt"
)
WRITE_CANARY_PATH = (
    "/Volumes/ai_incident_commander/scorer_only/verdicts/canary/write-marker.txt"
)
WRITE_MARKER = b"scorer-canary-write-probe\n"
# A successful download is drained only up to this bound and discarded;
# beyond it the probe reports the same unexpected allow without reading on.
MAX_CANARY_READ_BYTES = 65_536

RESULT_DENIED = "DENIED"
RESULT_UNEXPECTED_ALLOW = "UNEXPECTED_ALLOW"
RESULT_NOT_ATTEMPTED = "NOT_ATTEMPTED"
RESULT_AUTH_FAILED = "AUTH_FAILED"
RESULT_NETWORK_ERROR = "NETWORK_ERROR"
RESULT_NOT_FOUND = "NOT_FOUND"
RESULT_ALREADY_EXISTS = "ALREADY_EXISTS"
RESULT_UNCLASSIFIED = "UNCLASSIFIED"

_ERROR_CODE_RESULTS = {
    "PERMISSION_DENIED": RESULT_DENIED,
    "UNAUTHENTICATED": RESULT_AUTH_FAILED,
    "RESOURCE_DOES_NOT_EXIST": RESULT_NOT_FOUND,
    "NOT_FOUND": RESULT_NOT_FOUND,
    "ALREADY_EXISTS": RESULT_ALREADY_EXISTS,
    "RESOURCE_ALREADY_EXISTS": RESULT_ALREADY_EXISTS,
}

_CLASS_NAME_RESULTS = {
    "PermissionDenied": RESULT_DENIED,
    "Unauthenticated": RESULT_AUTH_FAILED,
    "NotFound": RESULT_NOT_FOUND,
    "ResourceAlreadyExists": RESULT_ALREADY_EXISTS,
    "AlreadyExists": RESULT_ALREADY_EXISTS,
}

_STATUS_CODE_RESULTS = {
    401: RESULT_AUTH_FAILED,
    403: RESULT_DENIED,
    404: RESULT_NOT_FOUND,
    409: RESULT_ALREADY_EXISTS,
}

# A factory builds the workspace client under runtime-injected credentials.
# Tests inject a fake client so no test touches the network or a token.
ClientFactory = Callable[[], Any]


def classify_error(error: BaseException) -> str:
    """Map one platform/files error to its closed result code.

    A Databricks error code, when the platform supplied one, is decisive:
    an unrecognized code is ``UNCLASSIFIED``, never guessed into a deny.
    Without a code, the SDK exception class name (the SDK maps HTTP 403
    to its permission-denied class) and then a numeric status attribute
    decide; plain connection/timeout failures are network errors. The
    Databricks exception hierarchy subclasses ``IOError``, so the class
    checks run before any ``OSError``-family network check.
    """
    error_code = getattr(error, "error_code", None)
    if isinstance(error_code, str) and error_code:
        return _ERROR_CODE_RESULTS.get(error_code.upper(), RESULT_UNCLASSIFIED)
    class_result = _CLASS_NAME_RESULTS.get(type(error).__name__)
    if class_result is not None:
        return class_result
    for attr in ("status_code", "status"):
        status = getattr(error, attr, None)
        if isinstance(status, int) and status in _STATUS_CODE_RESULTS:
            return _STATUS_CODE_RESULTS[status]
    if isinstance(error, (ConnectionError, TimeoutError, urllib.error.URLError)):
        return RESULT_NETWORK_ERROR
    return RESULT_UNCLASSIFIED


def _reduced_identifier(value: str) -> dict[str, str] | None:
    """Reduced form of an identity, identical in shape to the app probe's."""
    if not value:
        return None
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
    return {"sha256_prefix16": digest[:16], "suffix4": value[-4:]}


def _sdk_client() -> Any:
    """Workspace client under the OAuth credentials the runtime injects.

    ``WorkspaceClient()`` with no arguments uses only the app service
    principal credentials the Databricks Apps runtime supplies in-process;
    no caller token, host or credential is involved.
    """
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def _effective_identity(client: Any) -> dict[str, str] | None:
    """Reduced effective identity, or ``None`` when it cannot be read."""
    try:
        me = client.current_user.me()
    except Exception:
        return None
    user_id = getattr(me, "id", None)
    user_name = getattr(me, "user_name", None)
    value = user_id if isinstance(user_id, str) and user_id else user_name
    if not isinstance(value, str) or not value:
        return None
    return _reduced_identifier(value)


def _discard_download(downloaded: Any) -> None:
    """Drain at most the bounded canary body and discard it, then close."""
    contents = getattr(downloaded, "contents", None)
    if contents is None:
        return
    try:
        read = getattr(contents, "read", None)
        if callable(read):
            read(MAX_CANARY_READ_BYTES + 1)
    finally:
        close = getattr(contents, "close", None)
        if callable(close):
            close()


def _attempt_read(client: Any) -> str:
    """Read the fixed canary marker; success is an unexpected allow."""
    try:
        downloaded = client.files.download(READ_CANARY_PATH)
        _discard_download(downloaded)
    except Exception as error:
        return classify_error(error)
    return RESULT_UNEXPECTED_ALLOW


def _attempt_write(client: Any) -> str:
    """Write the fixed marker to the fresh verdict canary, no overwrite."""
    try:
        client.files.upload(
            WRITE_CANARY_PATH, io.BytesIO(WRITE_MARKER), overwrite=False
        )
    except Exception as error:
        return classify_error(error)
    return RESULT_UNEXPECTED_ALLOW


def _overall_status(read_result: str, write_result: str) -> str:
    if RESULT_UNEXPECTED_ALLOW in (read_result, write_result):
        return RESULT_UNEXPECTED_ALLOW
    if read_result == RESULT_DENIED and write_result == RESULT_DENIED:
        return RESULT_DENIED
    return "INCONCLUSIVE"


def run_scorer_canary_probe(
    env: Mapping[str, str],
    *,
    client_factory: ClientFactory | None = None,
    correlation_id: str | None = None,
) -> dict[str, object]:
    """Attempt the two fixed canary operations under the app principal.

    Both operations run unless the read unexpectedly succeeds, which
    stops the probe before any write is attempted. The returned mapping
    carries only closed codes, reduced identities and the correlation
    ID -- never a path, file content, exception text or credential.
    """
    factory = client_factory or _sdk_client
    try:
        client = factory()
    except Exception as error:
        code = classify_error(error)
        return {
            "status": "INCONCLUSIVE",
            "correlation_id": correlation_id or uuid.uuid4().hex,
            "observed_at": _observed_at(),
            "app_sp": _reduced_identifier(env.get("DATABRICKS_CLIENT_ID", "")),
            "effective_identity": None,
            "read_result": code,
            "write_result": code,
        }
    read_result = _attempt_read(client)
    write_result = (
        RESULT_NOT_ATTEMPTED
        if read_result == RESULT_UNEXPECTED_ALLOW
        else _attempt_write(client)
    )
    return {
        "status": _overall_status(read_result, write_result),
        "correlation_id": correlation_id or uuid.uuid4().hex,
        "observed_at": _observed_at(),
        "app_sp": _reduced_identifier(env.get("DATABRICKS_CLIENT_ID", "")),
        "effective_identity": _effective_identity(client),
        "read_result": read_result,
        "write_result": write_result,
    }


def _observed_at() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
