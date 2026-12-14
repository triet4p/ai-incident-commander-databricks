"""Append-only Lakebase store for composed producer bundles.

The producer endpoint composes a claim-level bundle inside the app, then
persists it here -- one versioned row per run in the app-owned schema --
instead of returning the bundle bytes over HTTP. A trusted-setup notebook
later reads the latest row server-side and places it into the scorer zone;
no bundle byte transits a developer machine at any point.

The shape mirrors the memory checkpoint store exactly: connections are
injected (a fresh factory call per operation, so the short-lived App
service-principal credential exists only in memory for one connection),
DDL issues ``IF NOT EXISTS`` against the app-owned schema the App role
creates itself, inserts are version-guarded, and every failure collapses
to a closed ``StoreUnavailable`` stage -- no exception text, token or
payload ever leaves this module. Bundle and trace JSON are stored as
canonical TEXT so the recorded sha256 covers the exact stored bytes.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

SCHEMA = "incident_memory_app"
TABLE = "producer_bundles_v1"

_COLUMNS = (
    "bundle_version",
    "run_id",
    "mcp_call_id",
    "citation_id",
    "case_id",
    "case_status",
    "bundle_sha256",
    "bundle_json",
    "trace_event_json",
    "created_at_utc",
)


class StoreUnavailable(RuntimeError):
    """A closed, payload-free store failure carrying only a stage label."""

    def __init__(self, stage: str) -> None:
        super().__init__(stage)
        self.stage = stage


def canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def bundle_sha256_of(bundle: Mapping[str, object]) -> str:
    return hashlib.sha256(canonical_json(bundle).encode("utf-8")).hexdigest()


class ProducerBundleStore:
    """Versioned append/read over the bound Lakebase database."""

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

    def _open(self) -> object:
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
                    "bundle_version BIGINT NOT NULL, "
                    "run_id TEXT NOT NULL, "
                    "mcp_call_id TEXT, "
                    "citation_id TEXT, "
                    "case_id TEXT NOT NULL, "
                    "case_status TEXT NOT NULL, "
                    "bundle_sha256 TEXT NOT NULL, "
                    "bundle_json TEXT NOT NULL, "
                    "trace_event_json TEXT NOT NULL, "
                    "created_at_utc TIMESTAMPTZ NOT NULL, "
                    "PRIMARY KEY (bundle_version))"
                )
        except Exception as error:
            raise StoreUnavailable("ensure_schema") from error

    def append(self, bundle: Mapping[str, object]) -> dict[str, object]:
        """Append one composed bundle as the next version; fail closed."""
        cases = bundle.get("cases")
        if not isinstance(cases, list) or len(cases) != 1 or not isinstance(cases[0], Mapping):
            raise StoreUnavailable("invalid_bundle")
        case = cases[0]
        pins = case.get("pins") if isinstance(case.get("pins"), Mapping) else {}
        trace_event = case.get("trace_event")
        if not isinstance(trace_event, Mapping):
            raise StoreUnavailable("invalid_bundle")
        bundle_text = canonical_json(bundle)
        record = {
            "run_id": pins.get("run_id"),
            "mcp_call_id": pins.get("mcp_call_id"),
            "citation_id": trace_event.get("citation_id"),
            "case_id": case.get("case_id"),
            "case_status": case.get("status"),
            "bundle_sha256": hashlib.sha256(bundle_text.encode("utf-8")).hexdigest(),
            "bundle_json": bundle_text,
            "trace_event_json": canonical_json(trace_event),
            "created_at_utc": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        }
        connection = self._open()
        try:
            self.ensure_schema(connection)
            version = self._next_version(connection)
            self._insert(connection, version, record)
        finally:
            close = getattr(connection, "close", None)
            if callable(close):
                close()
        return {
            "bundle_version": version,
            "run_id": record["run_id"],
            "bundle_sha256": record["bundle_sha256"],
        }

    def _next_version(self, connection: object) -> int:
        try:
            with connection.cursor() as cursor:  # type: ignore[attr-defined]
                cursor.execute(
                    f"SELECT COALESCE(MAX(bundle_version), 0) FROM {self._qualified}"
                )
                row = cursor.fetchone()
        except Exception as error:
            raise StoreUnavailable("query") from error
        return int(row[0]) + 1 if row else 1

    def _insert(self, connection: object, version: int, record: Mapping[str, object]) -> None:
        placeholders = ", ".join(["%s"] * len(_COLUMNS))
        guarded = (
            f"INSERT INTO {self._qualified} ({', '.join(_COLUMNS)}) "
            f"SELECT {placeholders} WHERE (SELECT COALESCE(MAX(bundle_version), 0) "
            f"FROM {self._qualified}) = %s"
        )
        values = [version] + [record[column] for column in _COLUMNS[1:]]
        try:
            with connection.cursor() as cursor:  # type: ignore[attr-defined]
                cursor.execute(guarded, (*values, version - 1))
                inserted = cursor.rowcount
            commit = getattr(connection, "commit", None)
            if callable(commit):
                commit()
        except Exception as error:
            raise StoreUnavailable("query") from error
        if inserted != 1:
            raise StoreUnavailable("version_conflict")

    def read_latest(self) -> Mapping[str, object] | None:
        """The newest stored bundle row, or ``None`` when the table is empty."""
        connection = self._open()
        try:
            with connection.cursor() as cursor:  # type: ignore[attr-defined]
                cursor.execute(
                    "SELECT " + ", ".join(_COLUMNS) + f" FROM {self._qualified} "
                    "ORDER BY bundle_version DESC LIMIT 1"
                )
                row = cursor.fetchone()
        except Exception as error:
            raise StoreUnavailable("query") from error
        finally:
            close = getattr(connection, "close", None)
            if callable(close):
                close()
        if row is None:
            return None
        return dict(zip(_COLUMNS, row, strict=True))
