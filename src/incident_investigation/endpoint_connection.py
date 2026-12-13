"""Endpoint host ordering and closed auth-failure classification.

The checkpoint preflight connects to a managed PostgreSQL endpoint whose
control surface publishes two hostnames for the same endpoint: a direct
host and a pooled host.  Ordering those hosts here (direct first, pooled
as fallback) and classifying an authenticated-connect failure into a
closed code set are diagnostic decisions, kept free of any credential:
classification reads the exception type, its SQLSTATE/errno fields and,
in memory only, whether the driver message carries a known libpq
phrasing.  The failing message text itself is never returned, logged or
stored.
"""

from __future__ import annotations

import errno as errno_module
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

from .checkpoint_store import PreflightConnection

AUTH_REJECTED = "AUTH_REJECTED"
SERVER_CLOSED = "SERVER_CLOSED"
LIBPQ_TLS_FAILED = "LIBPQ_TLS_FAILED"
AUTH_UNSPECIFIED = "AUTH_UNSPECIFIED"

_TLS_TYPE_MARKERS = ("ssl", "tls", "certificate")
_AUTH_TYPE_MARKERS = ("invalidpassword", "authentication", "authorization", "auth")
_TLS_MESSAGE_MARKERS = (
    "ssl error",
    "ssl/tls",
    "tls handshake",
    "tls negotiation",
    "server certificate",
    "certificate verif",
)
_AUTH_MESSAGE_MARKERS = (
    "password authentication failed",
    "authentication failed",
    "auth failed",
    "invalid authorization",
    "no password supplied",
    "fe_sendauth",
)
_CLOSED_MESSAGE_MARKERS = (
    "server closed",
    "server has closed",
    "closed the connection",
    "connection closed",
    "connection was closed",
    "connection has been closed",
    "connection reset",
    "broken pipe",
)
_CLOSED_ERRNOS = {
    errno_module.EPIPE,
    errno_module.ECONNRESET,
    errno_module.ECONNABORTED,
}


def ordered_endpoint_hosts(
    direct_host: object, pooled_host: object
) -> list[tuple[str, str]]:
    """Endpoint hosts in fallback order: direct first, then pooled.

    Either value may be missing or blank (the control surface does not
    always publish both); a pooled host identical to the direct host is
    dropped so the fallback never retries the same front door.
    """
    ordered: list[tuple[str, str]] = []
    seen: set[str] = set()
    for kind, host in (("direct", direct_host), ("pooled", pooled_host)):
        value = host.strip() if isinstance(host, str) else ""
        if value and value not in seen:
            seen.add(value)
            ordered.append((kind, value))
    return ordered


def _cause_chain(error: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    seen: set[int] = set()
    current: BaseException | None = error
    for _ in range(5):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        chain.append(current)
        current = current.__cause__ or current.__context__
    return chain


def _sqlstate(error: BaseException) -> str | None:
    candidate = getattr(error, "sqlstate", None) or getattr(error, "pgcode", None)
    return str(candidate) if candidate else None


def classify_auth_error(error: BaseException | None) -> str:
    """Closed classification of one authenticated-connect failure.

    Returns exactly one of ``AUTH_REJECTED`` (the server answered with an
    authorization SQLSTATE, class 28, or the driver names an auth
    failure), ``LIBPQ_TLS_FAILED`` (the driver's own TLS layer failed),
    ``SERVER_CLOSED`` (the connection was closed or reset before/during
    auth, with no server-sent SQLSTATE), or ``AUTH_UNSPECIFIED`` when
    none of those signals is present.  ``None`` (no underlying error,
    e.g. a credential-mint refusal) returns ``""`` so callers omit the
    field.  Message text is only scanned in memory to pick the code; it
    is never part of the result.
    """
    if error is None:
        return ""
    chain = _cause_chain(error)

    # A server-sent authorization SQLSTATE is authoritative over any
    # local wording wrapped around it.
    for node in chain:
        sqlstate = _sqlstate(node)
        if sqlstate is not None and sqlstate.startswith("28"):
            return AUTH_REJECTED

    for node in chain:
        type_name = type(node).__name__.lower()
        if any(marker in type_name for marker in _TLS_TYPE_MARKERS):
            return LIBPQ_TLS_FAILED
        if any(marker in type_name for marker in _AUTH_TYPE_MARKERS):
            return AUTH_REJECTED

    for node in chain:
        message = str(node).lower()
        if any(marker in message for marker in _TLS_MESSAGE_MARKERS):
            return LIBPQ_TLS_FAILED
        if any(marker in message for marker in _AUTH_MESSAGE_MARKERS):
            return AUTH_REJECTED
        if any(marker in message for marker in _CLOSED_MESSAGE_MARKERS):
            return SERVER_CLOSED

    for node in chain:
        if isinstance(
            node, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError)
        ):
            return SERVER_CLOSED
        node_errno = getattr(node, "errno", None)
        if isinstance(node_errno, int) and node_errno in _CLOSED_ERRNOS:
            return SERVER_CLOSED

    # The PostgreSQL driver's connection-level error with no server
    # SQLSTATE and no wording above is a transport failure in the auth
    # exchange, not a server-sent rejection.
    for node in chain:
        if type(node).__name__.lower() == "operationalerror":
            return SERVER_CLOSED

    return AUTH_UNSPECIFIED


@dataclass(frozen=True)
class OrderedHostsOutcome:
    """Result of trying endpoint hosts in fallback order.

    ``failures`` holds one closed record per failed host, in attempt
    order.  ``first_*`` describes the first (primary) failure when every
    host failed; ``chosen_*`` describes the host that connected.
    """

    connection: object | None
    chosen_target: Mapping[str, str] | None
    chosen_staged: PreflightConnection | None
    first_target: Mapping[str, str] | None
    first_staged: PreflightConnection | None
    failures: tuple[dict[str, object], ...]


def attempt_ordered_hosts(
    targets: Sequence[Mapping[str, str]],
    connect_one: Callable[[Mapping[str, str]], PreflightConnection],
) -> OrderedHostsOutcome:
    """Run ``connect_one`` per target until one connects.

    Each target carries at least ``host`` and ``host_kind``.  Attempts
    stop at the first success; every failure is recorded with its host
    kind, the host actually used, the failing stage and reason, and —
    for an ``auth``-stage failure — its closed auth classification.
    """
    if not targets:
        raise ValueError("at least one endpoint host target is required")
    failures: list[dict[str, object]] = []
    first_target: Mapping[str, str] | None = None
    first_staged: PreflightConnection | None = None
    for target in targets:
        staged = connect_one(target)
        if staged.connection is not None:
            return OrderedHostsOutcome(
                staged.connection,
                target,
                staged,
                first_target,
                first_staged,
                tuple(failures),
            )
        record: dict[str, object] = {
            "host_kind": target["host_kind"],
            "host_used": target["host"],
            "failed_stage": staged.failed_stage or "auth",
            "reason": staged.reason,
        }
        if staged.failed_stage == "auth":
            code = classify_auth_error(staged.error)
            if code:
                record["auth_error_code"] = code
        failures.append(record)
        if first_staged is None:
            first_target = target
            first_staged = staged
    return OrderedHostsOutcome(
        None, None, None, first_target, first_staged, tuple(failures)
    )
