"""Local contracts for endpoint host ordering and auth-failure codes."""

from __future__ import annotations

import ssl

import pytest

from incident_investigation import (
    PreflightConnection,
    attempt_ordered_hosts,
    classify_auth_error,
    ordered_endpoint_hosts,
)


class OperationalError(Exception):
    """Stand-in carrying the driver connection-error type name."""


class InvalidPassword(Exception):
    """Stand-in carrying a driver auth-error type name."""


class _SqlstateError(Exception):
    def __init__(self, message: str, sqlstate: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


class _OddError(Exception):
    """An error shape with no recognised closed classification signal."""


def _target(kind: str, host: str) -> dict[str, str]:
    return {
        "host": host,
        "host_kind": kind,
        "dbname": "appdb",
        "user": "svc@example.invalid",
    }


def _staged(
    *,
    failed_stage: str | None = None,
    error: BaseException | None = None,
    connection: object | None = None,
) -> PreflightConnection:
    return PreflightConnection(
        connection,
        {"auth_ms": 1},
        "private",
        failed_stage,
        "STORE_UNREACHABLE" if failed_stage else "",
        error,
    )


# --- ordered_endpoint_hosts -------------------------------------------------


def test_ordered_hosts_direct_first_then_pooled() -> None:
    assert ordered_endpoint_hosts("direct.example.test", "pooled.example.test") == [
        ("direct", "direct.example.test"),
        ("pooled", "pooled.example.test"),
    ]


def test_ordered_hosts_skips_missing_blank_and_duplicate_values() -> None:
    assert ordered_endpoint_hosts("direct.example.test", None) == [
        ("direct", "direct.example.test")
    ]
    assert ordered_endpoint_hosts("  ", "pooled.example.test") == [
        ("pooled", "pooled.example.test")
    ]
    assert ordered_endpoint_hosts("same.example.test", "same.example.test") == [
        ("direct", "same.example.test")
    ]
    assert ordered_endpoint_hosts(None, None) == []


def test_ordered_hosts_strips_surrounding_whitespace() -> None:
    assert ordered_endpoint_hosts(" direct.example.test ", " pooled.example.test") == [
        ("direct", "direct.example.test"),
        ("pooled", "pooled.example.test"),
    ]


# --- classify_auth_error ----------------------------------------------------


def test_classify_none_error_is_omitted() -> None:
    assert classify_auth_error(None) == ""


def test_classify_server_authorization_sqlstate_is_auth_rejected() -> None:
    error = _SqlstateError("password authentication failed markertext", "28000")
    code = classify_auth_error(error)
    assert code == "AUTH_REJECTED"
    assert "markertext" not in code


def test_classify_sqlstate_in_cause_chain_wins_over_wrapper_wording() -> None:
    try:
        try:
            raise _SqlstateError("inner markertext", "28P01")
        except _SqlstateError as inner:
            raise OperationalError("connection failed markertext") from inner
    except OperationalError as error:
        assert classify_auth_error(error) == "AUTH_REJECTED"


def test_classify_invalid_password_type_name_is_auth_rejected() -> None:
    assert classify_auth_error(InvalidPassword("markertext")) == "AUTH_REJECTED"


def test_classify_libpq_ssl_message_is_tls_failed() -> None:
    error = OperationalError("SSL error: tlsv1 alert markertext")
    code = classify_auth_error(error)
    assert code == "LIBPQ_TLS_FAILED"
    assert "markertext" not in code


def test_classify_ssl_type_name_is_tls_failed() -> None:
    assert classify_auth_error(ssl.SSLError("markertext")) == "LIBPQ_TLS_FAILED"


def test_classify_server_closed_message_is_server_closed() -> None:
    error = OperationalError(
        "connection failed: server closed the connection unexpectedly"
    )
    assert classify_auth_error(error) == "SERVER_CLOSED"


def test_classify_connection_reset_errno_is_server_closed() -> None:
    assert classify_auth_error(ConnectionResetError(104, "markertext")) == "SERVER_CLOSED"


def test_classify_opaque_operational_error_is_server_closed() -> None:
    # Connection-level driver failure with no server SQLSTATE and no
    # recognisable wording: transport failure, not a server rejection.
    assert classify_auth_error(OperationalError("markertext")) == "SERVER_CLOSED"


def test_classify_connection_sqlstate_is_not_auth_rejected() -> None:
    error = _SqlstateError("markertext", "08006")
    assert classify_auth_error(error) == "AUTH_UNSPECIFIED"


def test_classify_unrecognised_error_is_unspecified() -> None:
    code = classify_auth_error(_OddError("markertext"))
    assert code == "AUTH_UNSPECIFIED"
    assert "markertext" not in code


# --- attempt_ordered_hosts --------------------------------------------------


def test_attempt_stops_at_first_successful_host() -> None:
    sentinel = object()
    calls: list[str] = []

    def connect_one(target):
        calls.append(target["host_kind"])
        return _staged(connection=sentinel)

    targets = [
        _target("direct", "direct.example.test"),
        _target("pooled", "pooled.example.test"),
    ]
    outcome = attempt_ordered_hosts(targets, connect_one)

    assert outcome.connection is sentinel
    assert outcome.chosen_target is not None
    assert outcome.chosen_target["host_kind"] == "direct"
    assert outcome.chosen_target["host"] == "direct.example.test"
    assert outcome.failures == ()
    assert calls == ["direct"]


def test_attempt_falls_back_to_pooled_and_records_direct_auth_failure() -> None:
    sentinel = object()
    calls: list[str] = []

    def connect_one(target):
        calls.append(target["host_kind"])
        if target["host_kind"] == "direct":
            return _staged(
                failed_stage="auth",
                error=OperationalError("SSL error: markertext"),
            )
        return _staged(connection=sentinel)

    targets = [
        _target("direct", "direct.example.test"),
        _target("pooled", "pooled.example.test"),
    ]
    outcome = attempt_ordered_hosts(targets, connect_one)

    assert outcome.connection is sentinel
    assert outcome.chosen_target is not None
    assert outcome.chosen_target["host_kind"] == "pooled"
    assert outcome.chosen_target["host"] == "pooled.example.test"
    assert calls == ["direct", "pooled"]
    assert outcome.failures == (
        {
            "host_kind": "direct",
            "host_used": "direct.example.test",
            "failed_stage": "auth",
            "reason": "STORE_UNREACHABLE",
            "auth_error_code": "LIBPQ_TLS_FAILED",
        },
    )


def test_attempt_all_hosts_fail_reports_first_failure_and_every_attempt() -> None:
    direct_staged = _staged(
        failed_stage="auth",
        error=OperationalError("server closed the connection unexpectedly"),
    )
    pooled_staged = _staged(
        failed_stage="auth", error=_SqlstateError("markertext", "28000")
    )
    staged_by_kind = {"direct": direct_staged, "pooled": pooled_staged}

    def connect_one(target):
        return staged_by_kind[target["host_kind"]]

    targets = [
        _target("direct", "direct.example.test"),
        _target("pooled", "pooled.example.test"),
    ]
    outcome = attempt_ordered_hosts(targets, connect_one)

    assert outcome.connection is None
    assert outcome.chosen_target is None
    assert outcome.first_target is not None
    assert outcome.first_target["host_kind"] == "direct"
    assert outcome.first_staged is direct_staged
    assert [record["auth_error_code"] for record in outcome.failures] == [
        "SERVER_CLOSED",
        "AUTH_REJECTED",
    ]
    assert [record["host_used"] for record in outcome.failures] == [
        "direct.example.test",
        "pooled.example.test",
    ]


def test_attempt_non_auth_failure_record_has_no_auth_code() -> None:
    sentinel = object()

    def connect_one(target):
        if target["host_kind"] == "direct":
            return _staged(failed_stage="tls", error=ssl.SSLError("markertext"))
        return _staged(connection=sentinel)

    targets = [
        _target("direct", "direct.example.test"),
        _target("pooled", "pooled.example.test"),
    ]
    outcome = attempt_ordered_hosts(targets, connect_one)

    assert outcome.connection is sentinel
    assert outcome.failures == (
        {
            "host_kind": "direct",
            "host_used": "direct.example.test",
            "failed_stage": "tls",
            "reason": "STORE_UNREACHABLE",
        },
    )


def test_attempt_requires_at_least_one_target() -> None:
    with pytest.raises(ValueError, match="at least one endpoint host"):
        attempt_ordered_hosts([], lambda target: _staged(connection=object()))
