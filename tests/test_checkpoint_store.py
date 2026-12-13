"""Local contracts for the cross-session checkpoint record and store."""

from __future__ import annotations

import socket
import ssl
from datetime import UTC, datetime, timedelta

import pytest

from incident_investigation import checkpoint_store
from incident_investigation.checkpoint_store import (
    CheckpointRejected,
    Hypothesis,
    LakebaseCheckpointStore,
    RefCandidate,
    StoreUnavailable,
    build_record,
    classify_record,
    connect_staged,
    payload_bytes_of,
    raw_error_fields,
    record_sha256_of,
    ref_from_delivery_record,
    ref_matches_record,
    select_refs,
)
from incident_investigation.delivery import DeliveryRecord
from incident_investigation.scope import InvestigationScope

_CREATED = datetime(2030, 4, 15, 12, 0, tzinfo=UTC)
_HEX = "a" * 64


def _scope() -> InvestigationScope:
    return InvestigationScope.from_mapping(
        {
            "scope_policy_version": "investigation-scope-v1",
            "investigation_id": "inv-test-1",
            "incident_id": "incident-test-1",
            "environment_id": "synthetic-production",
            "affected_service_id": "checkout-api",
            "service_scope": ["checkout-api", "search-api"],
            "window_start_utc": "2030-04-15T11:00:00Z",
            "window_end_utc": "2030-04-15T13:00:00Z",
            "diagnostic_cutoff_utc": "2030-04-15T12:30:00Z",
            "batch_id": "batch-test",
            "manifest_version": "manifest-test-v1",
            "retrieval_snapshot_sha256": _HEX,
            "retrieval_engine": {
                "schema": "retrieval-engine-v1",
                "kind": "LOCAL_CHUNK",
                "id": "local-lexical-chunk-v1",
                "config_sha256": "b" * 64,
            },
            "unit_config_sha256": "c" * 64,
            "ranking_config_sha256": "d" * 64,
            "validity_policy": "CURRENT_AT_AS_OF",
            "native_retrieval": False,
        }
    )


def _delivery(key: str) -> DeliveryRecord:
    return DeliveryRecord(
        scope_sha256=_scope().scope_sha256,
        evidence_key=key,
        citation_id="cit1_" + "e" * 64,
        envelope_sha256="env1_" + "f" * 64,
        source_call_id="call-test",
        document_key=("doc-1", "v1", "manifest-test-v1", "src-1"),
        content_sha256=_HEX,
        uri="dbfs:/documents/doc-1",
        byte_start=0,
        byte_end=128,
        chunk_text_sha256="9" * 64,
        source_available_at_utc="2030-04-15T11:00:00Z",
        valid_from_utc="2030-04-15T00:00:00Z",
        valid_to_utc=None,
        validity_state="CURRENT",
    )


def _record(ttl: int = 3600) -> dict[str, object]:
    refs, excluded = select_refs(
        [RefCandidate(record=_delivery("ev-1"), first_turn_index=0, support_count=1)]
    )
    assert excluded == 0
    return build_record(
        scope=_scope(),
        namespace_alias="lab-checkpoint",
        checkpoint_version=1,
        created_at_utc=_CREATED,
        ttl_seconds=ttl,
        refs=refs,
        hypotheses=(
            Hypothesis(
                hypothesis_key="hyp-1",
                statement="Synthetic hypothesis for the local contract test.",
                status="OPEN",
                evidence_keys=("ev-1",),
            ),
        ),
        excluded_ref_count=excluded,
    )


def test_built_record_classifies_fresh_inside_ttl() -> None:
    result = classify_record(
        _record(), scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=60),
    )
    assert result.state == "FOUND_FRESH"
    assert result.record is not None


def test_absent_and_expired_boundary_are_closed() -> None:
    assert classify_record(
        None, scope=_scope(), namespace_alias="lab-checkpoint", now_utc=_CREATED
    ).state == "ABSENT"
    at_expiry = classify_record(
        _record(), scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=3600),
    )
    assert (at_expiry.state, at_expiry.reason) == ("STALE", "EXPIRED")


def test_tampered_hash_and_scope_mismatch_never_fresh() -> None:
    record = _record()
    record["excluded_ref_count"] = 7
    tampered = classify_record(
        record, scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=1),
    )
    assert (tampered.state, tampered.reason) == ("STALE", "PROVENANCE_MISMATCH")

    other = _scope().model_copy(update={"incident_id": "incident-other"})
    wrong_scope = classify_record(
        _record(), scope=other, namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=1),
    )
    assert wrong_scope.state == "STALE"
    assert wrong_scope.reason == "SCOPE_MISMATCH"


def test_extra_field_and_bad_version_are_stale() -> None:
    record = _record()
    record["unexpected"] = "x"
    extra = classify_record(
        record, scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=1),
    )
    assert (extra.state, extra.reason) == ("STALE", "INVALID_RECORD")

    record = _record()
    record["record_schema_version"] = "checkpoint-v99"
    record["record_sha256"] = record_sha256_of(record)
    versioned = classify_record(
        record, scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=1),
    )
    assert (versioned.state, versioned.reason) == ("STALE", "VERSION_UNSUPPORTED")


def test_selection_order_cap_and_excluded_count() -> None:
    candidates = [
        RefCandidate(
            record=_delivery(f"ev-{index:02d}"),
            first_turn_index=0,
            support_count=index,
        )
        for index in range(18)
    ]
    refs, excluded = select_refs(candidates)
    assert excluded == 2
    assert [ref["evidence_key"] for ref in refs[:2]] == ["ev-17", "ev-16"]
    assert refs[0]["stored_order_index"] == 0


def test_writer_rejects_unknown_hypothesis_ref_and_overlimit() -> None:
    refs, _ = select_refs(
        [RefCandidate(record=_delivery("ev-1"), first_turn_index=0, support_count=0)]
    )
    with pytest.raises(CheckpointRejected, match="HYPOTHESIS_REF_UNKNOWN"):
        build_record(
            scope=_scope(), namespace_alias="lab-checkpoint", checkpoint_version=1,
            created_at_utc=_CREATED, ttl_seconds=60, refs=refs,
            hypotheses=(
                Hypothesis(
                    hypothesis_key="hyp-x", statement="x" * 10, status="OPEN",
                    evidence_keys=("ev-absent",),
                ),
            ),
            excluded_ref_count=0,
        )
    with pytest.raises(CheckpointRejected, match="HYPOTHESIS_LIMIT"):
        build_record(
            scope=_scope(), namespace_alias="lab-checkpoint", checkpoint_version=1,
            created_at_utc=_CREATED, ttl_seconds=60, refs=refs,
            hypotheses=tuple(
                Hypothesis(
                    hypothesis_key=f"hyp-{index}", statement="s" * 10, status="OPEN",
                    evidence_keys=("ev-1",),
                )
                for index in range(9)
            ),
            excluded_ref_count=0,
        )


def test_ref_projection_matches_fresh_delivery_binding() -> None:
    fresh = _delivery("ev-1")
    ref = ref_from_delivery_record(fresh, stored_order_index=0, support_count=1)
    assert ref_matches_record(ref, fresh)
    changed = fresh.__class__(
        **{**fresh.__dict__, "content_sha256": "0" * 64}
    )
    assert not ref_matches_record(ref, changed)


def test_payload_cap_is_enforced_at_build() -> None:
    assert payload_bytes_of(_record()) <= 65_536


class _FakeCursor:
    def __init__(self, connection: _FakeConnection) -> None:
        self.connection = connection
        self.rowcount = 0

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: object = None) -> None:
        self.connection.sql.append(sql)
        if sql.startswith("INSERT"):
            self.rowcount = self.connection.insert_rowcount

    def fetchone(self) -> object:
        return self.connection.row

    def fetchall(self) -> list[object]:
        return list(self.connection.rows)


class _FakeConnection:
    def __init__(self, row: object = None, insert_rowcount: int = 1) -> None:
        self.row = row
        self.rows: list[object] = []
        self.insert_rowcount = insert_rowcount
        self.sql: list[str] = []
        self.closed = False
        self.committed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def commit(self) -> None:
        self.committed = True

    def close(self) -> None:
        self.closed = True


def test_store_read_current_maps_columns_and_absent() -> None:
    record = _record()
    from incident_investigation.checkpoint_store import _COLUMNS

    row = tuple(record[column] for column in _COLUMNS)
    connection = _FakeConnection(row=row)
    store = LakebaseCheckpointStore(lambda: connection)
    current = store.read_current("lab-checkpoint", "incident-test-1")
    assert current is not None and current["record_sha256"] == record["record_sha256"]
    assert connection.closed

    absent = LakebaseCheckpointStore(lambda: _FakeConnection())
    assert absent.read_current("lab-checkpoint", "incident-test-1") is None


def test_store_append_guards_expected_version() -> None:
    record = _record()
    connection = _FakeConnection(insert_rowcount=1)
    store = LakebaseCheckpointStore(lambda: connection)
    result = store.append(record, expected_current_version=0)
    assert result.appended and result.version == 1 and connection.committed

    conflict_conn = _FakeConnection(insert_rowcount=0)
    conflict = LakebaseCheckpointStore(lambda: conflict_conn).append(
        record, expected_current_version=0
    )
    assert not conflict.appended and conflict.reason == "VERSION_CONFLICT"

    wrong = LakebaseCheckpointStore(lambda: _FakeConnection()).append(
        record, expected_current_version=3
    )
    assert not wrong.appended and wrong.reason == "VERSION_CONFLICT"


def test_store_connect_failure_is_unavailable_not_absent() -> None:
    def broken() -> object:
        raise RuntimeError("credential mint failed")

    store = LakebaseCheckpointStore(broken)
    with pytest.raises(StoreUnavailable) as caught:
        store.read_current("lab-checkpoint", "incident-test-1")
    assert caught.value.stage == "connect"


class _FakeRawSocket:
    def __init__(
        self,
        state: dict[str, object],
        *,
        ssl_response: bytes = b"S",
        ssl_error: BaseException | None = None,
    ) -> None:
        self._state = state
        self._ssl_response = ssl_response
        self._ssl_error = ssl_error
        self.timeouts: list[float] = []
        self.closed = False
        self.sent: list[bytes] = []
        self.recv_sizes: list[int] = []

    def settimeout(self, timeout: float) -> None:
        self.timeouts.append(timeout)

    def sendall(self, data: bytes) -> None:
        self.sent.append(data)
        self._state["events"].append("sendall")  # type: ignore[attr-defined]

    def recv(self, size: int) -> bytes:
        self.recv_sizes.append(size)
        self._state["events"].append("recv")  # type: ignore[attr-defined]
        if self._ssl_error is not None:
            raise self._ssl_error  # type: ignore[misc]
        return self._ssl_response

    def close(self) -> None:
        self.closed = True


class _FakeTlsSocket:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class _FakeTlsContext:
    def __init__(self, state: dict[str, object]) -> None:
        self._state = state
        self.check_hostname = True
        self.verify_mode = ssl.CERT_REQUIRED

    def wrap_socket(self, sock: object, server_hostname: str | None = None) -> object:
        self._state["events"].append("wrap")  # type: ignore[attr-defined]
        self._state["wrap_calls"] = [
            (server_hostname, self.check_hostname, self.verify_mode)
        ]
        if self._state.get("tls_error") is not None:
            raise self._state["tls_error"]  # type: ignore[misc]
        tls_socket = _FakeTlsSocket()
        self._state["tls_socket"] = tls_socket
        return tls_socket


def _install_probes(
    monkeypatch: pytest.MonkeyPatch,
    *,
    ip: str = "93.184.216.34",
    dns_error: BaseException | None = None,
    tcp_error: BaseException | None = None,
    tls_error: BaseException | None = None,
    ssl_response: bytes = b"S",
    ssl_error: BaseException | None = None,
) -> dict[str, object]:
    state: dict[str, object] = {"tls_error": tls_error, "events": []}
    raw_socket = _FakeRawSocket(
        state, ssl_response=ssl_response, ssl_error=ssl_error
    )
    state["raw_socket"] = raw_socket

    def fake_getaddrinfo(
        host: str, port: int, type: int = 0
    ) -> list[tuple[object, ...]]:
        if dns_error is not None:
            raise dns_error
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port))]

    def fake_create_connection(
        address: tuple[str, int], timeout: float | None = None
    ) -> _FakeRawSocket:
        state["tcp_address"] = address
        state["tcp_timeout"] = timeout
        if tcp_error is not None:
            raise tcp_error
        return raw_socket

    monkeypatch.setattr(checkpoint_store.socket, "getaddrinfo", fake_getaddrinfo)
    monkeypatch.setattr(
        checkpoint_store.socket, "create_connection", fake_create_connection
    )
    monkeypatch.setattr(
        checkpoint_store.ssl,
        "create_default_context",
        lambda: _FakeTlsContext(state),
    )
    return state


def test_connect_staged_success_probes_then_authenticates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _install_probes(monkeypatch)
    sentinel = object()
    calls: list[str] = []

    def open_connection() -> object:
        calls.append("auth")
        return sentinel

    result = connect_staged("db.example.test", open_connection=open_connection)

    assert result.connection is sentinel
    assert result.failed_stage is None
    assert result.dns_address_class == "public"
    assert set(result.phases_ms) == {
        "dns_ms",
        "tcp_ms",
        "sslrequest_ms",
        "tls_ms",
        "auth_ms",
    }
    assert all(
        isinstance(value, int) and value >= 0 for value in result.phases_ms.values()
    )
    assert calls == ["auth"]
    assert state["tcp_address"] == ("db.example.test", 5432)
    assert state["raw_socket"].timeouts == [30.0]  # type: ignore[attr-defined]
    assert state["raw_socket"].closed is False  # type: ignore[attr-defined]
    assert state["tls_socket"].closed is True  # type: ignore[attr-defined]
    # The PostgreSQL SSLRequest preamble (8-byte length, code 80877103)
    # goes out and its one-byte answer is read before the TLS handshake.
    assert state["raw_socket"].sent == [b"\x00\x00\x00\x08\x04\xd2\x16\x2f"]  # type: ignore[attr-defined]
    assert state["raw_socket"].recv_sizes == [1]  # type: ignore[attr-defined]
    assert state["events"] == ["sendall", "recv", "wrap"]
    # sslmode=require equivalent: encryption without certificate verification.
    assert state["wrap_calls"] == [("db.example.test", False, ssl.CERT_NONE)]


def test_connect_staged_dns_failure_never_calls_auth_or_leaks_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_probes(
        monkeypatch, dns_error=socket.gaierror(-2, "no such host markertext")
    )
    calls: list[str] = []
    result = connect_staged(
        "db.example.test", open_connection=lambda: calls.append("auth")
    )

    assert result.failed_stage == "dns"
    assert result.connection is None
    assert result.dns_address_class is None
    assert set(result.phases_ms) == {"dns_ms"}
    assert calls == []
    fields = raw_error_fields(result.error)
    assert fields == {
        "error_class": "gaierror",
        "error_sqlstate": None,
        "error_errno": -2,
    }
    assert "markertext" not in str(fields)


def test_connect_staged_tcp_failure_records_private_address_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_probes(
        monkeypatch,
        ip="10.1.2.3",
        tcp_error=ConnectionRefusedError(111, "refused markertext location"),
    )
    calls: list[str] = []
    result = connect_staged(
        "db.example.test", open_connection=lambda: calls.append("auth")
    )

    assert result.failed_stage == "tcp"
    assert result.dns_address_class == "private"
    assert set(result.phases_ms) == {"dns_ms", "tcp_ms"}
    assert calls == []
    assert raw_error_fields(result.error)["error_errno"] == 111
    assert "markertext" not in str(raw_error_fields(result.error))


def test_connect_staged_tls_failure_closes_raw_socket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _install_probes(monkeypatch, tls_error=ssl.SSLError("handshake markertext"))
    calls: list[str] = []
    result = connect_staged(
        "db.example.test", open_connection=lambda: calls.append("auth")
    )

    assert result.failed_stage == "tls"
    assert set(result.phases_ms) == {"dns_ms", "tcp_ms", "sslrequest_ms", "tls_ms"}
    # The handshake failed only after a correct preamble was accepted.
    assert state["events"] == ["sendall", "recv", "wrap"]
    assert state["raw_socket"].closed is True  # type: ignore[attr-defined]
    assert calls == []
    assert raw_error_fields(result.error)["error_class"] == "SSLError"


def test_connect_staged_sslrequest_refused_never_starts_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _install_probes(monkeypatch, ssl_response=b"N")
    calls: list[str] = []
    result = connect_staged(
        "db.example.test", open_connection=lambda: calls.append("auth")
    )

    assert result.failed_stage == "sslrequest"
    assert set(result.phases_ms) == {"dns_ms", "tcp_ms", "sslrequest_ms"}
    assert state["events"] == ["sendall", "recv"]
    assert "wrap_calls" not in state
    assert state["raw_socket"].closed is True  # type: ignore[attr-defined]
    assert calls == []
    assert raw_error_fields(result.error)["error_class"] == "_SslRequestRefused"


def test_connect_staged_sslrequest_transport_failure_is_not_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _install_probes(
        monkeypatch,
        ssl_error=ConnectionResetError(104, "reset markertext"),
    )
    calls: list[str] = []
    result = connect_staged(
        "db.example.test", open_connection=lambda: calls.append("auth")
    )

    assert result.failed_stage == "sslrequest"
    assert set(result.phases_ms) == {"dns_ms", "tcp_ms", "sslrequest_ms"}
    assert "wrap_calls" not in state
    assert state["raw_socket"].closed is True  # type: ignore[attr-defined]
    assert calls == []
    fields = raw_error_fields(result.error)
    assert fields["error_errno"] == 104
    assert "markertext" not in str(fields)


class _PgAuthError(Exception):
    sqlstate = "28000"


def test_connect_staged_auth_failure_keeps_sqlstate_and_mint_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_probes(monkeypatch)

    def sqlstate_failure() -> object:
        try:
            raise _PgAuthError("auth markertext message")
        except _PgAuthError as error:
            raise StoreUnavailable("connect") from error

    result = connect_staged("db.example.test", open_connection=sqlstate_failure)
    assert result.failed_stage == "auth"
    assert result.reason == "STORE_UNREACHABLE"
    assert set(result.phases_ms) == {
        "dns_ms",
        "tcp_ms",
        "sslrequest_ms",
        "tls_ms",
        "auth_ms",
    }
    fields = raw_error_fields(result.error)
    assert fields["error_class"] == "_PgAuthError"
    assert fields["error_sqlstate"] == "28000"
    assert "markertext" not in str(fields)

    def mint_failure() -> object:
        raise StoreUnavailable("resolve", "CREDENTIAL_MINT_FAILED")

    mint_result = connect_staged("db.example.test", open_connection=mint_failure)
    assert mint_result.failed_stage == "auth"
    assert mint_result.reason == "CREDENTIAL_MINT_FAILED"
    assert mint_result.error is None
    assert raw_error_fields(mint_result.error) == {}
