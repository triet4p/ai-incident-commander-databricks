"""Cross-session investigation checkpoint memory over the bound Lakebase DB.

One checkpoint written by a finished session lets a later, unrelated
session resume the investigation without any in-process state: the later
session reads the stored record back, re-verifies every scope field and
evidence reference against the values it presents, and may cite evidence
only when the record classifies ``FOUND_FRESH``.

Storage is append-only and keyed by ``(namespace_alias, incident_id,
checkpoint_version)`` in the bound ``databricks_postgres`` database --
never by process, connection, or any local file.  A new write appends
``max_version + 1`` under a guarded insert, so a conflicting writer
changes nothing.  Reads always filter by incident id in SQL, and the
classification re-checks incident, service, Gold batch, retrieval
snapshot and every expected evidence reference before anything is
returned: a record for another incident (even on the same service), a
wrong snapshot, a wrong reference, an expired TTL, or a tampered record
loads zero bytes and allows no citation.  A store that cannot be reached
fails closed the same way; there is no fallback memory.

Connections are injected.  The app wiring builds the factory from the
runtime-injected ``PG*`` settings and a credential the app service
principal mints itself through the SDK; the token exists only in memory
for one connection and is never logged, persisted, echoed, or accepted
from request input.  Responses carry closed status/reason labels and,
only on a fresh classification, the stored checkpoint identity and its
evidence references.  No exception message ever leaves this module.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

NAMESPACE_ALIAS = "incident-memory-v1"
SCHEMA = "incident_memory_app"
TABLE = "memory_checkpoints_v1"
RECORD_SCHEMA_VERSION = "memory-checkpoint-v1"
DEFAULT_TTL_SECONDS = 3_600
MIN_TTL_SECONDS = 1
MAX_TTL_SECONDS = 604_800
MAX_EVIDENCE_REFS = 16
MAX_PAYLOAD_BYTES = 65_536
MAX_BODY_BYTES = 16_384

_PG_REQUIRED_VARS = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER")

_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_RECORD_ID = re.compile(r"^chk1_[0-9a-f]{64}$")
_KIND = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_POINTER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-/@:]{0,511}$")

_RECORD_FIELDS = {
    "namespace_alias",
    "incident_id",
    "session_id",
    "checkpoint_version",
    "record_schema_version",
    "affected_service_id",
    "batch_id",
    "retrieval_snapshot_sha256",
    "evidence_refs",
    "record_sha256",
    "created_at_utc",
    "ttl_seconds",
    "expires_at_utc",
}
_COLUMNS = (
    "namespace_alias",
    "incident_id",
    "session_id",
    "checkpoint_version",
    "record_schema_version",
    "affected_service_id",
    "batch_id",
    "retrieval_snapshot_sha256",
    "evidence_refs",
    "record_sha256",
    "created_at_utc",
    "ttl_seconds",
    "expires_at_utc",
)
_REF_FIELDS = {"evidence_key", "evidence_kind", "content_sha256", "source_pointer"}
_WRITE_FIELDS = {
    "session_id",
    "incident_id",
    "affected_service_id",
    "batch_id",
    "retrieval_snapshot_sha256",
    "evidence_refs",
    "ttl_seconds",
}
_WRITE_REQUIRED = _WRITE_FIELDS - {"ttl_seconds"}
_RESUME_FIELDS = {
    "incident_id",
    "affected_service_id",
    "batch_id",
    "retrieval_snapshot_sha256",
    "evidence_refs",
}
_STATES = {"FOUND_FRESH", "ABSENT", "STALE"}


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _format_ts(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _parse_ts(value: object) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def record_sha256_of(record: Mapping[str, object]) -> str:
    """Integrity hash over the canonical record minus the hash field itself."""
    body = {key: value for key, value in record.items() if key != "record_sha256"}
    return "chk1_" + hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()


def payload_bytes_of(record: Mapping[str, object]) -> int:
    return len(_canonical(dict(record)).encode("utf-8"))


class MemoryRejected(ValueError):
    """A fixed writer/reader-side code; no request content is echoed."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class StoreUnavailable(RuntimeError):
    """The store could not be used; only the failing stage is named."""

    def __init__(self, stage: str, code: str = "STORE_UNREACHABLE") -> None:
        super().__init__(code)
        self.stage = stage
        self.code = code


@dataclass(frozen=True)
class Classification:
    """Filtered read outcome; only ``FOUND_FRESH`` carries a record."""

    state: str
    reason: str = ""
    record: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        if self.state not in _STATES:
            raise ValueError("unknown checkpoint classification state")


@dataclass(frozen=True)
class AppendResult:
    appended: bool
    version: int
    reason: str = ""


def _check_id(value: object) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise MemoryRejected("INVALID_REQUEST")
    return value


def _check_hex64(value: object, code: str) -> str:
    if not isinstance(value, str) or not _HEX64.fullmatch(value):
        raise MemoryRejected(code)
    return value


def _validate_refs(value: object) -> tuple[dict[str, object], ...]:
    if not isinstance(value, list) or not value:
        raise MemoryRejected("REF_EMPTY")
    if len(value) > MAX_EVIDENCE_REFS:
        raise MemoryRejected("REF_LIMIT")
    refs: list[dict[str, object]] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, Mapping) or set(item) != _REF_FIELDS:
            raise MemoryRejected("INVALID_REQUEST")
        key = _check_id(item["evidence_key"])
        if key in seen:
            raise MemoryRejected("REF_KEY_DUPLICATE")
        seen.add(key)
        kind = item["evidence_kind"]
        if not isinstance(kind, str) or not _KIND.fullmatch(kind):
            raise MemoryRejected("INVALID_REQUEST")
        pointer = item["source_pointer"]
        if not isinstance(pointer, str) or not _POINTER.fullmatch(pointer):
            raise MemoryRejected("INVALID_REQUEST")
        refs.append(
            {
                "evidence_key": key,
                "evidence_kind": kind,
                "content_sha256": _check_hex64(
                    item["content_sha256"], "INVALID_REQUEST"
                ),
                "source_pointer": pointer,
            }
        )
    return tuple(refs)


def validate_write_payload(payload: object) -> dict[str, object]:
    """Closed allowlist validation; runs before any connection is opened."""
    if not isinstance(payload, Mapping):
        raise MemoryRejected("INVALID_REQUEST")
    keys = set(payload)
    if not _WRITE_REQUIRED.issubset(keys) or not keys.issubset(_WRITE_FIELDS):
        raise MemoryRejected("INVALID_REQUEST")
    ttl = payload.get("ttl_seconds", DEFAULT_TTL_SECONDS)
    if (
        not isinstance(ttl, int)
        or isinstance(ttl, bool)
        or not MIN_TTL_SECONDS <= ttl <= MAX_TTL_SECONDS
    ):
        raise MemoryRejected("TTL_OUT_OF_RANGE")
    return {
        "session_id": _check_id(payload["session_id"]),
        "incident_id": _check_id(payload["incident_id"]),
        "affected_service_id": _check_id(payload["affected_service_id"]),
        "batch_id": _check_id(payload["batch_id"]),
        "retrieval_snapshot_sha256": _check_hex64(
            payload["retrieval_snapshot_sha256"], "SNAPSHOT_INVALID"
        ),
        "evidence_refs": _validate_refs(payload["evidence_refs"]),
        "ttl_seconds": ttl,
    }


def validate_resume_query(query: Mapping[str, object]) -> dict[str, object]:
    """Validate the resume presentation: scope pins plus expected refs.

    ``evidence_refs`` is ``evidence_key:content_sha256`` pairs joined by
    commas.  The presenting session must name exactly the references it
    expects to cite; the stored record is compared field by field.
    """
    if not isinstance(query, Mapping) or set(query) != _RESUME_FIELDS:
        raise MemoryRejected("INVALID_REQUEST")
    encoded = query["evidence_refs"]
    if not isinstance(encoded, str) or not encoded:
        raise MemoryRejected("REF_EMPTY")
    expected: dict[str, str] = {}
    for part in encoded.split(","):
        pieces = part.split(":")
        if len(pieces) != 2:
            raise MemoryRejected("INVALID_REQUEST")
        key = _check_id(pieces[0])
        if key in expected:
            raise MemoryRejected("REF_KEY_DUPLICATE")
        expected[key] = _check_hex64(pieces[1], "INVALID_REQUEST")
    if len(expected) > MAX_EVIDENCE_REFS:
        raise MemoryRejected("REF_LIMIT")
    return {
        "incident_id": _check_id(query["incident_id"]),
        "affected_service_id": _check_id(query["affected_service_id"]),
        "batch_id": _check_id(query["batch_id"]),
        "retrieval_snapshot_sha256": _check_hex64(
            query["retrieval_snapshot_sha256"], "SNAPSHOT_INVALID"
        ),
        "expected_refs": expected,
    }


def build_record(
    normalized: Mapping[str, object],
    *,
    version: int,
    now_utc: datetime,
) -> dict[str, object]:
    """Build one closed record for append; the hash covers every other field."""
    created = now_utc.astimezone(UTC)
    ttl = int(normalized["ttl_seconds"])  # type: ignore[arg-type]
    record: dict[str, object] = {
        "namespace_alias": NAMESPACE_ALIAS,
        "incident_id": normalized["incident_id"],
        "session_id": normalized["session_id"],
        "checkpoint_version": version,
        "record_schema_version": RECORD_SCHEMA_VERSION,
        "affected_service_id": normalized["affected_service_id"],
        "batch_id": normalized["batch_id"],
        "retrieval_snapshot_sha256": normalized["retrieval_snapshot_sha256"],
        "evidence_refs": [dict(ref) for ref in normalized["evidence_refs"]],  # type: ignore[union-attr]
        "created_at_utc": _format_ts(created),
        "ttl_seconds": ttl,
        "expires_at_utc": _format_ts(created + timedelta(seconds=ttl)),
    }
    record["record_sha256"] = record_sha256_of(record)
    if payload_bytes_of(record) > MAX_PAYLOAD_BYTES:
        raise MemoryRejected("PAYLOAD_TOO_LARGE")
    return record


def _stale(reason: str) -> Classification:
    return Classification(state="STALE", reason=reason)


def classify_record(
    raw: Mapping[str, object] | None,
    *,
    expected: Mapping[str, object],
    now_utc: datetime,
) -> Classification:
    """Classify the stored row against the presenting session's pins.

    Only ``FOUND_FRESH`` may proceed to citation.  Every other state
    loads zero bytes: an absent row is not an error, and a stale row is
    never partially used or repaired by the reader.
    """
    if raw is None:
        return Classification(state="ABSENT")
    if set(raw) != _RECORD_FIELDS:
        return _stale("INVALID_RECORD")
    if raw.get("namespace_alias") != NAMESPACE_ALIAS or raw.get(
        "incident_id"
    ) != expected["incident_id"]:
        return _stale("SCOPE_MISMATCH")
    if raw.get("record_schema_version") != RECORD_SCHEMA_VERSION:
        return _stale("VERSION_UNSUPPORTED")
    if raw.get("affected_service_id") != expected["affected_service_id"]:
        return _stale("SERVICE_MISMATCH")
    if raw.get("batch_id") != expected["batch_id"]:
        return _stale("BATCH_MISMATCH")
    stored_snapshot = raw.get("retrieval_snapshot_sha256")
    if not isinstance(stored_snapshot, str) or not _HEX64.fullmatch(stored_snapshot):
        return _stale("INVALID_RECORD")
    if stored_snapshot != expected["retrieval_snapshot_sha256"]:
        return _stale("SNAPSHOT_MISMATCH")
    ttl = raw.get("ttl_seconds")
    if (
        not isinstance(ttl, int)
        or isinstance(ttl, bool)
        or not MIN_TTL_SECONDS <= ttl <= MAX_TTL_SECONDS
    ):
        return _stale("PROVENANCE_MISMATCH")
    created = _parse_ts(raw.get("created_at_utc"))
    expires = _parse_ts(raw.get("expires_at_utc"))
    if created is None or expires is None or expires != created + timedelta(
        seconds=ttl
    ):
        return _stale("PROVENANCE_MISMATCH")
    if not isinstance(raw.get("record_sha256"), str) or not _RECORD_ID.fullmatch(
        str(raw["record_sha256"])
    ):
        return _stale("INVALID_RECORD")
    if record_sha256_of(raw) != raw["record_sha256"]:
        return _stale("PROVENANCE_MISMATCH")
    refs = raw.get("evidence_refs")
    if not isinstance(refs, list) or not refs or len(refs) > MAX_EVIDENCE_REFS:
        return _stale("INVALID_RECORD")
    stored_refs: dict[str, str] = {}
    for ref in refs:
        if not isinstance(ref, Mapping) or set(ref) != _REF_FIELDS:
            return _stale("INVALID_RECORD")
        key = ref.get("evidence_key")
        if not isinstance(key, str) or not _ID.fullmatch(key) or key in stored_refs:
            return _stale("INVALID_RECORD")
        if not isinstance(ref.get("evidence_kind"), str) or not _KIND.fullmatch(
            str(ref["evidence_kind"])
        ):
            return _stale("INVALID_RECORD")
        if not isinstance(ref.get("source_pointer"), str) or not _POINTER.fullmatch(
            str(ref["source_pointer"])
        ):
            return _stale("INVALID_RECORD")
        if not isinstance(ref.get("content_sha256"), str) or not _HEX64.fullmatch(
            str(ref["content_sha256"])
        ):
            return _stale("INVALID_RECORD")
        stored_refs[key] = str(ref["content_sha256"])
    if stored_refs != expected["expected_refs"]:
        return _stale("REF_MISMATCH")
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


class LakebaseMemoryStore:
    """Append-only PostgreSQL store over an injected connection factory.

    The factory opens a fresh connection per operation, so a short-lived
    credential is minted by the caller at connect time and never kept in
    this object.  Reads fetch exactly the current row of one incident.
    """

    def __init__(
        self,
        connect: Callable[[], object],
        *,
        schema: str = SCHEMA,
        table: str = TABLE,
    ) -> None:
        self._connect = connect
        self._schema = schema
        self._table = table

    @property
    def _qualified(self) -> str:
        return f"{self._schema}.{self._table}"

    def open(self) -> object:
        try:
            return self._connect()
        except StoreUnavailable:
            raise
        except Exception as error:
            raise StoreUnavailable("connect") from error

    def ensure_schema(self, connection: object) -> None:
        try:
            with connection.cursor() as cursor:  # type: ignore[attr-defined]
                cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {self._schema}")
                cursor.execute(
                    f"CREATE TABLE IF NOT EXISTS {self._qualified} ("
                    "namespace_alias TEXT NOT NULL, "
                    "incident_id TEXT NOT NULL, "
                    "session_id TEXT NOT NULL, "
                    "checkpoint_version BIGINT NOT NULL, "
                    "record_schema_version TEXT NOT NULL, "
                    "affected_service_id TEXT NOT NULL, "
                    "batch_id TEXT NOT NULL, "
                    "retrieval_snapshot_sha256 TEXT NOT NULL, "
                    "evidence_refs JSONB NOT NULL, "
                    "record_sha256 TEXT NOT NULL, "
                    "created_at_utc TIMESTAMPTZ NOT NULL, "
                    "ttl_seconds INTEGER NOT NULL, "
                    "expires_at_utc TIMESTAMPTZ NOT NULL, "
                    "PRIMARY KEY (namespace_alias, incident_id, "
                    "checkpoint_version))"
                )
        except Exception as error:
            raise StoreUnavailable("ensure_schema") from error

    def read_current(
        self, connection: object, namespace_alias: str, incident_id: str
    ) -> Mapping[str, object] | None:
        try:
            with connection.cursor() as cursor:  # type: ignore[attr-defined]
                cursor.execute(
                    "SELECT " + ", ".join(_COLUMNS) + f" FROM {self._qualified} "
                    "WHERE namespace_alias = %s AND incident_id = %s "
                    "ORDER BY checkpoint_version DESC LIMIT 1",
                    (namespace_alias, incident_id),
                )
                row = cursor.fetchone()
        except Exception as error:
            raise StoreUnavailable("query") from error
        if row is None:
            return None
        record = dict(zip(_COLUMNS, row, strict=True))
        refs = record["evidence_refs"]
        if isinstance(refs, str):
            try:
                record["evidence_refs"] = json.loads(refs)
            except (TypeError, ValueError):
                record["evidence_refs"] = refs
        record["created_at_utc"] = _format_ts(_parse_ts(record["created_at_utc"])) if _parse_ts(record["created_at_utc"]) is not None else record["created_at_utc"]
        record["expires_at_utc"] = _format_ts(_parse_ts(record["expires_at_utc"])) if _parse_ts(record["expires_at_utc"]) is not None else record["expires_at_utc"]
        return record

    def append(
        self,
        connection: object,
        record: Mapping[str, object],
        *,
        expected_current_version: int,
    ) -> AppendResult:
        version = record.get("checkpoint_version")
        if not isinstance(version, int) or version != expected_current_version + 1:
            return AppendResult(False, expected_current_version, "VERSION_CONFLICT")
        stored = dict(record)
        stored["evidence_refs"] = _canonical(record["evidence_refs"])
        values = [stored.get(column) for column in _COLUMNS]
        placeholders = ", ".join(["%s"] * len(_COLUMNS))
        guarded = (
            f"INSERT INTO {self._qualified} ({', '.join(_COLUMNS)}) "
            f"SELECT {placeholders} WHERE (SELECT COALESCE(MAX(checkpoint_version), 0) "
            f"FROM {self._qualified} WHERE namespace_alias = %s AND incident_id = %s) = %s"
        )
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
        except Exception as error:
            raise StoreUnavailable("query") from error
        if inserted != 1:
            return AppendResult(False, expected_current_version, "VERSION_CONFLICT")
        return AppendResult(True, version)


def make_connect_from_env(
    env: Mapping[str, str],
    *,
    credential_minter: Callable[[str], str],
    connector: Callable[..., object],
    connect_timeout_s: float = 30.0,
) -> Callable[[], object]:
    """Build a per-request connection factory from runtime-injected settings.

    Fails closed with a closed stage/code before any mint or connection
    attempt when the binding settings are missing or malformed.  The
    minted token lives only inside one factory call.
    """
    missing = [name for name in _PG_REQUIRED_VARS if not env.get(name, "")]
    if missing:
        raise StoreUnavailable("connect", "BINDING_MISSING")
    endpoint = env.get("LAKEBASE_ENDPOINT", "")
    if not endpoint:
        raise StoreUnavailable("connect", "ENDPOINT_MISSING")
    try:
        port = int(env["PGPORT"])
    except ValueError:
        raise StoreUnavailable("connect", "CONFIG_INVALID") from None

    def connect() -> object:
        try:
            token = credential_minter(endpoint)
        except Exception as error:
            raise StoreUnavailable("connect", "CREDENTIAL_MINT_FAILED") from error
        if not isinstance(token, str) or not token:
            raise StoreUnavailable("connect", "CREDENTIAL_MINT_FAILED")
        try:
            return connector(
                host=env["PGHOST"],
                port=port,
                dbname=env["PGDATABASE"],
                user=env["PGUSER"],
                password=token,
                sslmode=env.get("PGSSLMODE") or "require",
                connect_timeout_s=connect_timeout_s,
            )
        except Exception as error:
            raise StoreUnavailable("connect", "CONNECT_FAILED") from error

    return connect


def _observed_at() -> str:
    return _format_ts(datetime.now(UTC))


def _rejected(base: dict[str, object], started: float, clock: Callable[[], float], code: str) -> dict[str, object]:
    return {
        **base,
        "status": "REJECTED",
        "error_class": "INVALID_REQUEST",
        "reason": code,
        "citation_allowed": False,
        "latency_ms": round((clock() - started) * 1000),
    }


def _unavailable(
    base: dict[str, object],
    started: float,
    clock: Callable[[], float],
    error: StoreUnavailable,
) -> dict[str, object]:
    return {
        **base,
        "status": "STORE_UNAVAILABLE",
        "error_class": "STORE_UNAVAILABLE",
        "reason": error.code,
        "stage": error.stage,
        "citation_allowed": False,
        "latency_ms": round((clock() - started) * 1000),
    }


def _close(connection: object) -> None:
    try:
        connection.close()  # type: ignore[attr-defined]
    except Exception:
        pass


def write_checkpoint(
    connect: Callable[[], object],
    payload: object,
    *,
    now_utc: datetime | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Append one checkpoint for its incident; validation precedes any I/O."""
    base: dict[str, object] = {"observed_at": _observed_at()}
    started = clock()
    try:
        normalized = validate_write_payload(payload)
    except MemoryRejected as error:
        return _rejected(base, started, clock, error.code)
    store = LakebaseMemoryStore(connect)
    try:
        connection = store.open()
        try:
            store.ensure_schema(connection)
            current = store.read_current(
                connection, NAMESPACE_ALIAS, str(normalized["incident_id"])
            )
            expected_version = (
                int(current["checkpoint_version"]) if current is not None else 0
            )
            record = build_record(
                normalized,
                version=expected_version + 1,
                now_utc=now_utc or datetime.now(UTC),
            )
            result = store.append(
                connection, record, expected_current_version=expected_version
            )
        finally:
            _close(connection)
    except MemoryRejected as error:
        return _rejected(base, started, clock, error.code)
    except StoreUnavailable as error:
        return _unavailable(base, started, clock, error)
    if not result.appended:
        return {
            **base,
            "status": "REJECTED",
            "error_class": "VERSION_CONFLICT",
            "reason": result.reason,
            "citation_allowed": False,
            "latency_ms": round((clock() - started) * 1000),
        }
    return {
        **base,
        "status": "WRITTEN",
        "error_class": "NONE",
        "reason": "",
        "citation_allowed": False,
        "checkpoint_id": record["record_sha256"],
        "namespace_alias": NAMESPACE_ALIAS,
        "incident_id": record["incident_id"],
        "session_id": record["session_id"],
        "checkpoint_version": record["checkpoint_version"],
        "affected_service_id": record["affected_service_id"],
        "batch_id": record["batch_id"],
        "retrieval_snapshot_sha256": record["retrieval_snapshot_sha256"],
        "created_at_utc": record["created_at_utc"],
        "expires_at_utc": record["expires_at_utc"],
        "ttl_seconds": record["ttl_seconds"],
        "evidence_ref_count": len(record["evidence_refs"]),  # type: ignore[arg-type]
        "latency_ms": round((clock() - started) * 1000),
    }


def resume_checkpoint(
    connect: Callable[[], object],
    query: Mapping[str, object],
    *,
    now_utc: datetime | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Read back the current checkpoint and classify it against the pins.

    Only a ``FOUND_FRESH`` classification returns the checkpoint identity
    and references and sets ``citation_allowed``; every other outcome
    returns no record bytes.
    """
    base: dict[str, object] = {"observed_at": _observed_at()}
    started = clock()
    try:
        expected = validate_resume_query(query)
    except MemoryRejected as error:
        return _rejected(base, started, clock, error.code)
    store = LakebaseMemoryStore(connect)
    try:
        connection = store.open()
        try:
            store.ensure_schema(connection)
            raw = store.read_current(
                connection, NAMESPACE_ALIAS, str(expected["incident_id"])
            )
        finally:
            _close(connection)
    except StoreUnavailable as error:
        return _unavailable(base, started, clock, error)
    outcome = classify_record(
        raw, expected=expected, now_utc=now_utc or datetime.now(UTC)
    )
    result: dict[str, object] = {
        **base,
        "status": outcome.state,
        "error_class": "NONE" if outcome.state == "FOUND_FRESH" else "NOT_FRESH",
        "reason": outcome.reason,
        "citation_allowed": outcome.state == "FOUND_FRESH",
        "latency_ms": round((clock() - started) * 1000),
    }
    if outcome.state == "FOUND_FRESH" and outcome.record is not None:
        record = outcome.record
        result.update(
            checkpoint_id=record["record_sha256"],
            namespace_alias=record["namespace_alias"],
            incident_id=record["incident_id"],
            session_id=record["session_id"],
            checkpoint_version=record["checkpoint_version"],
            affected_service_id=record["affected_service_id"],
            batch_id=record["batch_id"],
            retrieval_snapshot_sha256=record["retrieval_snapshot_sha256"],
            created_at_utc=record["created_at_utc"],
            expires_at_utc=record["expires_at_utc"],
            ttl_seconds=record["ttl_seconds"],
            evidence_refs=list(record["evidence_refs"]),  # type: ignore[arg-type]
        )
    return result
