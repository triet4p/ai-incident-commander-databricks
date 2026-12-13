"""Cross-session investigation checkpoints over a PostgreSQL store.

A checkpoint record is a body-free pointer set: scope identity, content
hashes and byte ranges of evidence a finished session actually delivered,
plus short open hypotheses.  It is never evidence by itself and never
enters a model context directly.  A later session may use it only after
the pure gates here classify it ``FOUND_FRESH`` and every reference is
re-delivered through that session's own read-only dispatcher and compared
field by field.

This module owns record construction, the closed field allowlist, the
writer selection policy, freshness classification and the append-only
store round trip.  It performs no DDL, grants no privilege and is not
registered as a tool: writing is a runtime act after a real investigation
turn, reading is a runtime act before one.  Connections are injected so
the credential lifecycle stays with the notebook runtime, which obtains
a short-lived database credential in memory under the job identity.
"""

from __future__ import annotations

import hashlib
import ipaddress
import re
import socket
import ssl
import struct
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field

from synthetic_incidents.retrieval_baseline import parse_utc_timestamp
from synthetic_incidents.serialization import canonical_json, format_utc

from .delivery import DeliveryRecord
from .scope import InvestigationScope

RECORD_SCHEMA_VERSION = "checkpoint-v1"
SELECTION_POLICY_VERSION = "checkpoint-select-v1"
DEFAULT_TTL_SECONDS = 86_400
MIN_TTL_SECONDS = 1
MAX_TTL_SECONDS = 604_800
MAX_EVIDENCE_REFS = 16
MAX_HYPOTHESES = 8
MAX_STATEMENT_CHARS = 280
MAX_PAYLOAD_BYTES = 65_536

_RECORD_FIELDS = {
    "namespace_alias",
    "incident_id",
    "checkpoint_version",
    "record_schema_version",
    "scope_sha256",
    "scope_policy_version",
    "investigation_id",
    "environment_id",
    "affected_service_id",
    "diagnostic_cutoff_utc",
    "retrieval_snapshot_sha256",
    "batch_id",
    "manifest_version",
    "validity_policy",
    "selection_policy_version",
    "created_at_utc",
    "ttl_seconds",
    "expires_at_utc",
    "evidence_refs",
    "hypotheses",
    "excluded_ref_count",
    "record_sha256",
}
_REF_FIELDS = {
    "evidence_key",
    "evidence_kind",
    "document_key",
    "content_sha256",
    "chunk_text_sha256",
    "uri",
    "byte_start",
    "byte_end",
    "source_available_at_utc",
    "valid_from_utc",
    "valid_to_utc",
    "validity_state",
    "source_envelope_sha256",
    "source_citation_id",
    "stored_order_index",
    "support_count_at_write",
}
_HYPOTHESIS_FIELDS = {"hypothesis_key", "statement", "status", "evidence_keys"}
_REF_KINDS = {"OBSERVATION", "DOCUMENT_UNIT"}
_STATES = {"FOUND_FRESH", "ABSENT", "STALE", "UNAVAILABLE"}
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_SCOPE_ID = re.compile(r"^sc1_[0-9a-f]{64}$")
_RECORD_ID = re.compile(r"^chk1_[0-9a-f]{64}$")


def record_sha256_of(record: Mapping[str, object]) -> str:
    """Integrity hash over the canonical record minus the hash field itself."""
    body = {key: value for key, value in record.items() if key != "record_sha256"}
    digest = hashlib.sha256(canonical_json(body).encode("utf-8")).hexdigest()
    return f"chk1_{digest}"


def payload_bytes_of(record: Mapping[str, object]) -> int:
    """Canonical payload size compared against the load cap."""
    return len(canonical_json(dict(record)).encode("utf-8"))


class Hypothesis(BaseModel):
    """One short writer-authored hypothesis carried across sessions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    hypothesis_key: str = Field(min_length=1)
    statement: str = Field(min_length=1, max_length=MAX_STATEMENT_CHARS)
    status: str = Field(pattern=r"^(OPEN|CLOSED)$")
    evidence_keys: tuple[str, ...] = ()

    def mapping(self) -> dict[str, object]:
        return {
            "hypothesis_key": self.hypothesis_key,
            "statement": self.statement,
            "status": self.status,
            "evidence_keys": list(self.evidence_keys),
        }


class CheckpointRejected(ValueError):
    """A fixed writer-side code; no record content is echoed."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def validate_hypotheses(
    hypotheses: Sequence[Hypothesis], known_keys: set[str]
) -> tuple[Hypothesis, ...]:
    """Enforce the whole-array cap and the reference subset rule."""
    if len(hypotheses) > MAX_HYPOTHESES:
        raise CheckpointRejected("HYPOTHESIS_LIMIT")
    keys = [item.hypothesis_key for item in hypotheses]
    if len(set(keys)) != len(keys):
        raise CheckpointRejected("HYPOTHESIS_KEY_DUPLICATE")
    for item in hypotheses:
        if any(key not in known_keys for key in item.evidence_keys):
            raise CheckpointRejected("HYPOTHESIS_REF_UNKNOWN")
    return tuple(hypotheses)


def ref_from_delivery_record(
    record: DeliveryRecord,
    *,
    stored_order_index: int,
    support_count: int,
) -> dict[str, object]:
    """Project one delivered registry record into the closed ref shape.

    Only content fields are copied.  The source citation and envelope hash
    stay as provenance; they never become citations in a later session.
    """
    return {
        "evidence_key": record.evidence_key,
        "evidence_kind": "DOCUMENT_UNIT",
        "document_key": list(record.document_key),
        "content_sha256": record.content_sha256,
        "chunk_text_sha256": record.chunk_text_sha256,
        "uri": record.uri,
        "byte_start": record.byte_start,
        "byte_end": record.byte_end,
        "source_available_at_utc": record.source_available_at_utc,
        "valid_from_utc": record.valid_from_utc,
        "valid_to_utc": record.valid_to_utc,
        "validity_state": record.validity_state,
        "source_envelope_sha256": record.envelope_sha256,
        "source_citation_id": record.citation_id,
        "stored_order_index": stored_order_index,
        "support_count_at_write": support_count,
    }


@dataclass(frozen=True)
class RefCandidate:
    """One delivered record competing under the deterministic selection order."""

    record: DeliveryRecord
    first_turn_index: int
    support_count: int


def select_refs(
    candidates: Sequence[RefCandidate],
) -> tuple[tuple[dict[str, object], ...], int]:
    """Apply the fixed writer order and cap; overflow is counted, never silent."""
    ordered = sorted(
        candidates,
        key=lambda item: (
            -item.support_count,
            item.first_turn_index,
            item.record.evidence_key,
        ),
    )
    kept = ordered[:MAX_EVIDENCE_REFS]
    refs = tuple(
        ref_from_delivery_record(
            item.record,
            stored_order_index=index,
            support_count=item.support_count,
        )
        for index, item in enumerate(kept)
    )
    return refs, len(ordered) - len(kept)


def build_record(
    *,
    scope: InvestigationScope,
    namespace_alias: str,
    checkpoint_version: int,
    created_at_utc: datetime,
    ttl_seconds: int,
    refs: Sequence[Mapping[str, object]],
    hypotheses: Sequence[Hypothesis],
    excluded_ref_count: int,
) -> dict[str, object]:
    """Build one closed record for append; the hash covers every other field."""
    if not namespace_alias.strip():
        raise CheckpointRejected("NAMESPACE_INVALID")
    if checkpoint_version < 1:
        raise CheckpointRejected("VERSION_INVALID")
    if not MIN_TTL_SECONDS <= ttl_seconds <= MAX_TTL_SECONDS:
        raise CheckpointRejected("TTL_OUT_OF_RANGE")
    if len(refs) > MAX_EVIDENCE_REFS:
        raise CheckpointRejected("REF_LIMIT")
    known = {str(ref["evidence_key"]) for ref in refs}
    checked = validate_hypotheses(hypotheses, known)
    created = created_at_utc.astimezone(UTC)
    record: dict[str, object] = {
        "namespace_alias": namespace_alias,
        "incident_id": scope.incident_id,
        "checkpoint_version": checkpoint_version,
        "record_schema_version": RECORD_SCHEMA_VERSION,
        "scope_sha256": scope.scope_sha256,
        "scope_policy_version": scope.scope_policy_version,
        "investigation_id": scope.investigation_id,
        "environment_id": scope.environment_id,
        "affected_service_id": scope.affected_service_id,
        "diagnostic_cutoff_utc": format_utc(scope.diagnostic_cutoff_utc),
        "retrieval_snapshot_sha256": scope.retrieval_snapshot_sha256,
        "batch_id": scope.batch_id,
        "manifest_version": scope.manifest_version,
        "validity_policy": scope.validity_policy,
        "selection_policy_version": SELECTION_POLICY_VERSION,
        "created_at_utc": format_utc(created),
        "ttl_seconds": ttl_seconds,
        "expires_at_utc": format_utc(created + timedelta(seconds=ttl_seconds)),
        "evidence_refs": [dict(ref) for ref in refs],
        "hypotheses": [item.mapping() for item in checked],
        "excluded_ref_count": excluded_ref_count,
    }
    record["record_sha256"] = record_sha256_of(record)
    if payload_bytes_of(record) > MAX_PAYLOAD_BYTES:
        raise CheckpointRejected("PAYLOAD_TOO_LARGE")
    return record


@dataclass(frozen=True)
class Classification:
    """Filtered read outcome; a stale or absent record loads zero bytes."""

    state: str
    reason: str = ""
    record: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        if self.state not in _STATES:
            raise ValueError("unknown checkpoint classification state")


def _stale(reason: str) -> Classification:
    return Classification(state="STALE", reason=reason)


def _parse_ts(value: object) -> datetime | None:
    try:
        return parse_utc_timestamp(value, "checkpoint timestamp")
    except Exception:
        return None


def classify_record(
    raw: Mapping[str, object] | None,
    *,
    scope: InvestigationScope,
    namespace_alias: str,
    now_utc: datetime,
) -> Classification:
    """Classify the current stored row against a frozen scope, failing closed.

    Only ``FOUND_FRESH`` may proceed to per-reference revalidation.  Every
    other state loads zero bytes: an absent row is not an error, and a
    stale row is never partially used or repaired by the reader.
    """
    if raw is None:
        return Classification(state="ABSENT")
    if set(raw) != _RECORD_FIELDS:
        return _stale("INVALID_RECORD")
    if raw.get("namespace_alias") != namespace_alias or raw.get("incident_id") != scope.incident_id:
        return _stale("SCOPE_MISMATCH")
    if (
        raw.get("record_schema_version") != RECORD_SCHEMA_VERSION
        or raw.get("scope_policy_version") != scope.scope_policy_version
        or raw.get("selection_policy_version") != SELECTION_POLICY_VERSION
    ):
        return _stale("VERSION_UNSUPPORTED")
    if not isinstance(raw.get("scope_sha256"), str) or not _SCOPE_ID.fullmatch(
        str(raw["scope_sha256"])
    ):
        return _stale("INVALID_RECORD")
    if raw["scope_sha256"] != scope.scope_sha256:
        return _stale("SCOPE_MISMATCH")
    component_checks = (
        ("investigation_id", scope.investigation_id, "SCOPE_MISMATCH"),
        ("environment_id", scope.environment_id, "ENVIRONMENT_MISMATCH"),
        ("affected_service_id", scope.affected_service_id, "SERVICE_MISMATCH"),
        ("batch_id", scope.batch_id, "SCOPE_MISMATCH"),
        ("manifest_version", scope.manifest_version, "SNAPSHOT_MISMATCH"),
        ("retrieval_snapshot_sha256", scope.retrieval_snapshot_sha256, "SNAPSHOT_MISMATCH"),
        ("validity_policy", scope.validity_policy, "SCOPE_MISMATCH"),
    )
    for field, expected, reason in component_checks:
        if raw.get(field) != expected:
            return _stale(reason)
    if _parse_ts(raw.get("diagnostic_cutoff_utc")) != scope.diagnostic_cutoff_utc:
        return _stale("CUTOFF_MISMATCH")
    ttl = raw.get("ttl_seconds")
    if not isinstance(ttl, int) or isinstance(ttl, bool) or not (
        MIN_TTL_SECONDS <= ttl <= MAX_TTL_SECONDS
    ):
        return _stale("PROVENANCE_MISMATCH")
    created = _parse_ts(raw.get("created_at_utc"))
    expires = _parse_ts(raw.get("expires_at_utc"))
    if created is None or expires is None or expires != created + timedelta(seconds=ttl):
        return _stale("PROVENANCE_MISMATCH")
    if not isinstance(raw.get("record_sha256"), str) or not _RECORD_ID.fullmatch(
        str(raw["record_sha256"])
    ):
        return _stale("INVALID_RECORD")
    if record_sha256_of(raw) != raw["record_sha256"]:
        return _stale("PROVENANCE_MISMATCH")
    refs = raw.get("evidence_refs")
    hypotheses = raw.get("hypotheses")
    if not isinstance(refs, list) or len(refs) > MAX_EVIDENCE_REFS:
        return _stale("INVALID_RECORD")
    if not isinstance(hypotheses, list) or len(hypotheses) > MAX_HYPOTHESES:
        return _stale("INVALID_RECORD")
    for ref in refs:
        if not isinstance(ref, Mapping) or set(ref) != _REF_FIELDS:
            return _stale("INVALID_RECORD")
        if ref.get("evidence_kind") not in _REF_KINDS:
            return _stale("INVALID_RECORD")
        if not isinstance(ref.get("document_key"), list):
            return _stale("INVALID_RECORD")
        start, end = ref.get("byte_start"), ref.get("byte_end")
        if (
            not isinstance(start, int)
            or not isinstance(end, int)
            or isinstance(start, bool)
            or isinstance(end, bool)
            or start < 0
            or end <= start
        ):
            return _stale("INVALID_RECORD")
        for field in ("content_sha256", "chunk_text_sha256"):
            if not isinstance(ref.get(field), str) or not _HEX64.fullmatch(str(ref[field])):
                return _stale("INVALID_RECORD")
    known = {str(ref["evidence_key"]) for ref in refs}
    for item in hypotheses:
        if not isinstance(item, Mapping) or set(item) != _HYPOTHESIS_FIELDS:
            return _stale("INVALID_RECORD")
        statement = item.get("statement")
        if not isinstance(statement, str) or not statement or len(statement) > MAX_STATEMENT_CHARS:
            return _stale("INVALID_RECORD")
        keys = item.get("evidence_keys")
        if not isinstance(keys, list) or any(key not in known for key in keys):
            return _stale("INVALID_RECORD")
    excluded = raw.get("excluded_ref_count")
    if not isinstance(excluded, int) or isinstance(excluded, bool) or excluded < 0:
        return _stale("INVALID_RECORD")
    version = raw.get("checkpoint_version")
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        return _stale("INVALID_RECORD")
    if payload_bytes_of(raw) > MAX_PAYLOAD_BYTES:
        return _stale("PAYLOAD_TOO_LARGE")
    now = now_utc.astimezone(UTC)
    if now < created:
        return _stale("CREATED_IN_FUTURE")
    if now >= expires:
        return _stale("EXPIRED")
    return Classification(state="FOUND_FRESH", record=dict(raw))


def ref_matches_record(ref: Mapping[str, object], fresh: DeliveryRecord) -> bool:
    """Compare one stored ref against a freshly delivered registry record.

    This is the same content binding the delivery registry enforces; the
    stored citation and envelope stay provenance and are never compared.
    """
    return (
        list(fresh.document_key) == ref.get("document_key")
        and fresh.content_sha256 == ref.get("content_sha256")
        and fresh.uri == ref.get("uri")
        and fresh.byte_start == ref.get("byte_start")
        and fresh.byte_end == ref.get("byte_end")
        and fresh.chunk_text_sha256 == ref.get("chunk_text_sha256")
        and fresh.source_available_at_utc == ref.get("source_available_at_utc")
        and fresh.valid_from_utc == ref.get("valid_from_utc")
        and fresh.valid_to_utc == ref.get("valid_to_utc")
        and fresh.validity_state == ref.get("validity_state")
    )


class StoreUnavailable(RuntimeError):
    """The store could not be read or appended; the failing stage is named."""

    def __init__(self, stage: str, code: str = "STORE_UNREACHABLE") -> None:
        super().__init__(code)
        self.stage = stage
        self.code = code


@dataclass(frozen=True)
class AppendResult:
    """Outcome of one guarded append; a conflict changes nothing."""

    appended: bool
    version: int
    reason: str = ""


class CheckpointStore(Protocol):
    """The two operations the runtime needs; no authority is implied."""

    def read_current(
        self, namespace_alias: str, incident_id: str
    ) -> Mapping[str, object] | None: ...

    def append(
        self, record: Mapping[str, object], *, expected_current_version: int
    ) -> AppendResult: ...


_COLUMNS = (
    "namespace_alias",
    "incident_id",
    "checkpoint_version",
    "record_schema_version",
    "scope_sha256",
    "scope_policy_version",
    "investigation_id",
    "environment_id",
    "affected_service_id",
    "diagnostic_cutoff_utc",
    "retrieval_snapshot_sha256",
    "batch_id",
    "manifest_version",
    "validity_policy",
    "selection_policy_version",
    "created_at_utc",
    "ttl_seconds",
    "expires_at_utc",
    "evidence_refs",
    "hypotheses",
    "excluded_ref_count",
    "record_sha256",
)


class LakebaseCheckpointStore:
    """Append-only PostgreSQL store over an injected connection factory.

    The factory opens a fresh connection per operation, so a short-lived
    credential is requested by the caller at connect time and never kept
    in this object.  Reads fetch exactly the current row of one key.
    Appends insert a new version guarded by the expected current version;
    a mismatch inserts nothing and reports ``VERSION_CONFLICT``.
    """

    def __init__(
        self,
        connect: Callable[[], object],
        *,
        schema: str = "checkpoint_lab",
        table: str = "checkpoint_records_v1",
    ) -> None:
        self._connect = connect
        self._schema = schema
        self._table = table

    @property
    def _qualified(self) -> str:
        return f"{self._schema}.{self._table}"

    def _open(self) -> object:
        try:
            return self._connect()
        except StoreUnavailable:
            raise
        except Exception as error:
            raise StoreUnavailable("connect") from error

    def read_current(
        self, namespace_alias: str, incident_id: str
    ) -> Mapping[str, object] | None:
        connection = self._open()
        try:
            with connection.cursor() as cursor:  # type: ignore[attr-defined]
                cursor.execute(
                    "SELECT " + ", ".join(_COLUMNS) + f" FROM {self._qualified} "
                    "WHERE namespace_alias = %s AND incident_id = %s "
                    "ORDER BY checkpoint_version DESC LIMIT 1",
                    (namespace_alias, incident_id),
                )
                row = cursor.fetchone()
        except StoreUnavailable:
            raise
        except Exception as error:
            raise StoreUnavailable("query") from error
        finally:
            connection.close()  # type: ignore[attr-defined]
        if row is None:
            return None
        return dict(zip(_COLUMNS, row, strict=True))

    def append(
        self, record: Mapping[str, object], *, expected_current_version: int
    ) -> AppendResult:
        version = record.get("checkpoint_version")
        if not isinstance(version, int) or version != expected_current_version + 1:
            return AppendResult(False, expected_current_version, "VERSION_CONFLICT")
        values = [record.get(column) for column in _COLUMNS]
        placeholders = ", ".join(["%s"] * len(_COLUMNS))
        guarded = (
            f"INSERT INTO {self._qualified} ({', '.join(_COLUMNS)}) "
            f"SELECT {placeholders} WHERE (SELECT COALESCE(MAX(checkpoint_version), 0) "
            f"FROM {self._qualified} WHERE namespace_alias = %s AND incident_id = %s) = %s"
        )
        connection = self._open()
        try:
            with connection.cursor() as cursor:  # type: ignore[attr-defined]
                cursor.execute(
                    guarded,
                    (
                        *values,
                        record["namespace_alias"],
                        record["incident_id"],
                        expected_current_version,
                    ),
                )
                inserted = cursor.rowcount
            commit = getattr(connection, "commit", None)
            if callable(commit):
                commit()
        except StoreUnavailable:
            raise
        except Exception as error:
            raise StoreUnavailable("query") from error
        finally:
            connection.close()  # type: ignore[attr-defined]
        if inserted != 1:
            return AppendResult(False, expected_current_version, "VERSION_CONFLICT")
        return AppendResult(True, version)


def preflight_summary(
    connection: object,
    *,
    schema: str = "checkpoint_lab",
    table: str = "checkpoint_records_v1",
) -> dict[str, object]:
    """Metadata-only effective-privilege check; no checkpoint payload is read.

    Effective privileges are evaluated for the connection's own Postgres
    user, including inherited roles and PUBLIC, because a table grant
    alone does not prove the session can connect, traverse the schema
    and read or append as intended.
    """
    summary: dict[str, object] = {
        "schema": schema,
        "table": table,
        "stage": "query",
    }
    try:
        with connection.cursor() as cursor:  # type: ignore[attr-defined]
            cursor.execute("SELECT current_user")
            row = cursor.fetchone()
            summary["postgres_user_present"] = bool(row and row[0])
            cursor.execute(
                "SELECT EXISTS (SELECT 1 FROM information_schema.schemata "
                "WHERE schema_name = %s)",
                (schema,),
            )
            summary["schema_exists"] = bool(cursor.fetchone()[0])
            cursor.execute(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = %s AND table_name = %s)",
                (schema, table),
            )
            summary["table_exists"] = bool(cursor.fetchone()[0])
            if not summary["table_exists"]:
                return summary
            cursor.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s",
                (schema, table),
            )
            present = {str(item[0]) for item in cursor.fetchall()}
            summary["columns_match"] = present == set(_COLUMNS)
            qualified = f"{schema}.{table}"
            for privilege in ("SELECT", "INSERT"):
                cursor.execute(
                    "SELECT has_table_privilege(current_user, %s, %s)",
                    (qualified, privilege),
                )
                summary[f"table_{privilege.lower()}"] = bool(cursor.fetchone()[0])
            cursor.execute(
                "SELECT has_schema_privilege(current_user, %s, 'USAGE')",
                (schema,),
            )
            summary["schema_usage"] = bool(cursor.fetchone()[0])
            cursor.execute("SELECT has_database_privilege(current_user, 'CONNECT')")
            summary["database_connect"] = bool(cursor.fetchone()[0])
    except Exception as error:
        raise StoreUnavailable("query") from error
    return summary


@dataclass(frozen=True)
class PreflightConnection:
    """Outcome of one staged preflight connection attempt.

    ``phases_ms`` holds elapsed milliseconds for every phase that was
    attempted, including the failing one.  ``error`` is the raw cause of
    the failing phase; callers expose only :func:`raw_error_fields` of
    it, never its message.
    """

    connection: object | None
    phases_ms: dict[str, int]
    dns_address_class: str | None
    failed_stage: str | None
    reason: str
    error: BaseException | None


def _address_class(address: str) -> str:
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError:
        return "other"
    if parsed.is_loopback:
        return "loopback"
    if parsed.is_global:
        return "public"
    if parsed.is_private:
        return "private"
    return "other"


def raw_error_fields(error: BaseException | None) -> dict[str, object]:
    """Closed raw classification of ``error``: class, SQLSTATE, errno.

    Walks the cause chain (bounded, cycle-safe) for the first SQLSTATE /
    pgcode and errno found.  Error messages are never included.
    """
    if error is None:
        return {}
    sqlstate: str | None = None
    errno_value: int | None = None
    current: BaseException | None = error
    seen: set[int] = set()
    for _ in range(5):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        if sqlstate is None:
            candidate = getattr(current, "sqlstate", None) or getattr(
                current, "pgcode", None
            )
            if candidate:
                sqlstate = str(candidate)
        if errno_value is None:
            candidate_errno = getattr(current, "errno", None)
            if isinstance(candidate_errno, int):
                errno_value = candidate_errno
        current = current.__cause__ or current.__context__
    return {
        "error_class": type(error).__name__,
        "error_sqlstate": sqlstate,
        "error_errno": errno_value,
    }


# PostgreSQL SSLRequest preamble: an 8-byte length-prefixed request code
# (80877103). The server answers a single byte, ``S`` to accept the TLS
# upgrade or ``N`` to decline it, before any TLS handshake begins.
_SSL_REQUEST = struct.pack("!ii", 8, 80877103)


class _SslRequestRefused(ConnectionError):
    """The server closed the connection or declined the SSLRequest preamble."""


def connect_staged(
    host: str,
    *,
    open_connection: Callable[[], object],
    port: int = 5432,
    timeout_s: float = 30.0,
) -> PreflightConnection:
    """Probe DNS, TCP, SSLRequest and TLS in order, then run ``open_connection``.

    The probes send no query or credential data: DNS is a name lookup, TCP
    a bare connect, the SSLRequest preamble the 8-byte PostgreSQL upgrade
    request awaiting the server's ``S`` answer, and TLS a handshake
    matching ``sslmode=require`` (encryption without certificate
    verification), each socket closed immediately. ``tls`` is reported
    only when the handshake itself fails after a correct preamble.
    ``open_connection`` performs the real authenticated connect (mint +
    driver connect in the notebook) and runs only once every probe has
    passed, so a failure names exactly one closed phase — ``dns``,
    ``tcp``, ``sslrequest``, ``tls`` or ``auth`` — instead of one opaque
    connect error.  A ``StoreUnavailable`` from ``open_connection`` keeps
    its reason code and its raw cause.
    """
    phases_ms: dict[str, int] = {}

    def _mark(phase: str, started: float) -> None:
        phases_ms[phase] = int((time.perf_counter() - started) * 1000)

    def _fail(
        stage: str,
        error: BaseException | None,
        address_class: str | None = None,
        *,
        reason: str = "STORE_UNREACHABLE",
    ) -> PreflightConnection:
        return PreflightConnection(
            None, phases_ms, address_class, stage, reason, error
        )

    started = time.perf_counter()
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except Exception as error:
        _mark("dns_ms", started)
        return _fail("dns", error)
    _mark("dns_ms", started)
    if not infos:
        return _fail("dns", socket.gaierror(-2, "no address"))
    address_class = _address_class(str(infos[0][4][0]))

    started = time.perf_counter()
    try:
        raw_socket = socket.create_connection((host, port), timeout=timeout_s)
    except Exception as error:
        _mark("tcp_ms", started)
        return _fail("tcp", error, address_class)
    _mark("tcp_ms", started)

    started = time.perf_counter()
    try:
        raw_socket.settimeout(timeout_s)
        raw_socket.sendall(_SSL_REQUEST)
        if raw_socket.recv(1) != b"S":
            raise _SslRequestRefused("SSLRequest preamble refused or closed")
    except Exception as error:
        _mark("sslrequest_ms", started)
        raw_socket.close()
        return _fail("sslrequest", error, address_class)
    _mark("sslrequest_ms", started)

    started = time.perf_counter()
    try:
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        tls_socket = context.wrap_socket(raw_socket, server_hostname=host)
    except Exception as error:
        _mark("tls_ms", started)
        raw_socket.close()
        return _fail("tls", error, address_class)
    _mark("tls_ms", started)
    tls_socket.close()

    started = time.perf_counter()
    try:
        connection = open_connection()
    except StoreUnavailable as error:
        _mark("auth_ms", started)
        return _fail("auth", error.__cause__, address_class, reason=error.code)
    except Exception as error:
        _mark("auth_ms", started)
        return _fail("auth", error, address_class)
    _mark("auth_ms", started)
    return PreflightConnection(connection, phases_ms, address_class, None, "", None)
