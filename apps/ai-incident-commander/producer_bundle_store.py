"""Append-only Lakebase store for composed producer bundles.

The producer endpoint composes a claim-level bundle inside the app, then
persists it here -- one versioned row per run in the app-owned schema --
instead of returning the bundle bytes over HTTP. A trusted-setup notebook
later reads one row server-side by its exact join key (case/split/arm/
run/call/citation/ref/hash) and places it into the scorer zone; no bundle
byte transits a developer machine at any point. Selection is never by
recency: a newer row planted after the intended run must not be picked.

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

# Arms a keyed placement may name. A bundle minted outside the bounded
# investigation route carries no arm pin and can never match a keyed read.
ARMS = ("direct", "preload", "on-demand")

# Splits a keyed placement may name. ``holdout`` additionally requires the
# explicit approval flag at the placement entrypoint; without it a holdout
# bundle is refused here, so an unapproved holdout can never be staged for
# the scorer through this path.
APPROVED_SPLITS = ("dev", "holdout")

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


def _expected(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def match_bundle_row(
    row: Mapping[str, object] | None,
    *,
    case_id: object,
    split: object,
    arm: object,
    run_id: object,
    mcp_call_id: object = "",
    citation_id: object = "",
    ref_id: object = "",
    bundle_sha256: object = "",
    holdout_approved: bool = False,
) -> dict[str, object]:
    """Match one stored row against the full placement key, fail closed.

    The caller names the exact bundle it intends to place: case, split,
    arm, run, call, citation, result ref and (optionally) the stored hash.
    The row is accepted only when the stored bytes hash to the recorded
    sha, the bundle and its single matching case carry that split/arm,
    and run/call/citation/ref agree across row columns, case pins and the
    trace event. Any missing expected field, wrong key part, unapproved
    holdout split or broken join raises ``StoreUnavailable`` with a closed
    stage label -- no payload text ever leaves this function. ``direct``
    may omit the expected call id (its leg join is still checked across
    pins/trace/row); the MCP arms must name it.
    """
    case_key = _expected(case_id)
    split_key = _expected(split)
    arm_key = _expected(arm)
    run_key = _expected(run_id)
    call_key = _expected(mcp_call_id)
    citation_key = _expected(citation_id)
    ref_key = _expected(ref_id)
    hash_key = _expected(bundle_sha256)
    if not case_key or not run_key or not ref_key:
        raise StoreUnavailable("key_incomplete")
    if split_key not in APPROVED_SPLITS:
        raise StoreUnavailable("split_not_approved")
    if split_key == "holdout" and not holdout_approved:
        raise StoreUnavailable("holdout_not_approved")
    if arm_key not in ARMS:
        raise StoreUnavailable("key_incomplete")
    if arm_key != "direct" and not call_key:
        raise StoreUnavailable("key_incomplete")
    if row is None:
        raise StoreUnavailable("no_bundle_row")

    bundle_text_stored = row.get("bundle_json")
    stored_sha = row.get("bundle_sha256")
    if (
        not isinstance(bundle_text_stored, str)
        or not bundle_text_stored
        or hashlib.sha256(bundle_text_stored.encode("utf-8")).hexdigest() != stored_sha
    ):
        raise StoreUnavailable("stored_sha_mismatch")
    if hash_key and hash_key != stored_sha:
        raise StoreUnavailable("key_mismatch")
    try:
        bundle = json.loads(bundle_text_stored)
        trace_event = json.loads(str(row.get("trace_event_json") or ""))
    except Exception as error:
        raise StoreUnavailable("stored_json_invalid") from error
    if not isinstance(bundle, dict) or not isinstance(trace_event, dict):
        raise StoreUnavailable("shape_invalid")
    if bundle.get("schema") != "answer-producer-output/v1":
        raise StoreUnavailable("shape_invalid")

    bundle_split = bundle.get("split")
    if bundle_split == "holdout" and not holdout_approved:
        raise StoreUnavailable("holdout_not_approved")
    if bundle_split != split_key:
        raise StoreUnavailable("key_mismatch")
    cases = bundle.get("cases")
    if (
        not isinstance(cases, list)
        or not cases
        or not all(isinstance(case, dict) for case in cases)
    ):
        raise StoreUnavailable("shape_invalid")
    matching = [case for case in cases if case.get("case_id") == case_key]
    if len(matching) != 1:
        raise StoreUnavailable("key_mismatch")
    case = matching[0]
    if case.get("split") != split_key:
        raise StoreUnavailable("key_mismatch")
    claims = case.get("claims")
    grants = case.get("grants")
    delivered = case.get("delivered_evidence_keys")
    if (
        not isinstance(claims, list)
        or not isinstance(grants, dict)
        or not isinstance(delivered, list)
    ):
        raise StoreUnavailable("shape_invalid")
    pins = case.get("pins") if isinstance(case.get("pins"), dict) else {}

    if pins.get("mode") != arm_key or trace_event.get("mode") != arm_key:
        raise StoreUnavailable("key_mismatch")
    if (
        pins.get("run_id") != run_key
        or trace_event.get("run_id") != run_key
        or row.get("run_id") != run_key
    ):
        raise StoreUnavailable("key_mismatch")
    if row.get("case_id") != case_key:
        raise StoreUnavailable("key_mismatch")

    pins_call = pins.get("mcp_call_id")
    if pins_call != trace_event.get("mcp_call_id") or pins_call != row.get("mcp_call_id"):
        raise StoreUnavailable("join_keys_invalid")
    if call_key and call_key != pins_call:
        raise StoreUnavailable("key_mismatch")
    if arm_key != "direct" and not pins_call:
        raise StoreUnavailable("join_keys_invalid")

    citation = trace_event.get("citation_id")
    if not isinstance(citation, str) or not citation:
        raise StoreUnavailable("join_keys_invalid")
    if row.get("citation_id") != citation:
        raise StoreUnavailable("join_keys_invalid")
    if citation_key and citation_key != citation:
        raise StoreUnavailable("key_mismatch")

    ref = trace_event.get("ref_id")
    if not isinstance(ref, str) or not ref:
        raise StoreUnavailable("join_keys_invalid")
    if ref_key != ref:
        raise StoreUnavailable("key_mismatch")

    evidence_id = trace_event.get("evidence_id")
    if evidence_id is not None and (
        grants.get(citation) != evidence_id or evidence_id not in delivered
    ):
        raise StoreUnavailable("join_keys_invalid")

    return {
        "bundle": bundle,
        "trace_event": trace_event,
        "case": case,
        "case_id": case_key,
        "split": split_key,
        "arm": arm_key,
        "run_id": run_key,
        "mcp_call_id": pins_call,
        "citation_id": citation,
        "ref_id": ref,
        "bundle_version": row.get("bundle_version"),
        "stored_sha256": stored_sha,
        "bundle_sha256": bundle_sha256_of(bundle),
    }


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

    def read_by_key(
        self,
        run_id: object,
        *,
        case_id: object = None,
        mcp_call_id: object = None,
        citation_id: object = None,
    ) -> Mapping[str, object] | None:
        """The single stored row under an exact key, or ``None``.

        ``run_id`` is required; ``case_id``/``mcp_call_id``/``citation_id``
        narrow the match when given (``None`` or empty means unfiltered --
        the full key including arm/split/ref/hash is then enforced by
        :func:`match_bundle_row` on the parsed bundle). Selection is by
        key equality only, never recency. More than one matching row is
        ambiguous and fails closed instead of silently picking one.
        """
        filters: list[tuple[str, str]] = [("run_id", _expected(run_id))]
        if not filters[0][1]:
            raise StoreUnavailable("key_incomplete")
        for column, value in (
            ("case_id", case_id),
            ("mcp_call_id", mcp_call_id),
            ("citation_id", citation_id),
        ):
            text = _expected(value)
            if text:
                filters.append((column, text))
        where = " AND ".join(f"{column} = %s" for column, _text in filters)
        params = tuple(text for _column, text in filters)
        connection = self._open()
        try:
            with connection.cursor() as cursor:  # type: ignore[attr-defined]
                cursor.execute(
                    "SELECT " + ", ".join(_COLUMNS) + f" FROM {self._qualified} "
                    f"WHERE {where} ORDER BY bundle_version DESC LIMIT 2",
                    params,
                )
                rows = cursor.fetchall()
        except StoreUnavailable:
            raise
        except Exception as error:
            raise StoreUnavailable("query") from error
        finally:
            close = getattr(connection, "close", None)
            if callable(close):
                close()
        if not rows:
            return None
        if len(rows) > 1:
            raise StoreUnavailable("ambiguous_key")
        return dict(zip(_COLUMNS, rows[0], strict=True))
