"""Read-only Gold sources behind one typed boundary.

The adapter never receives SQL or a connection string from a caller.  It builds
a :class:`TimelineFetch` and a source returns rows for that fetch.  The in-memory
fixture is an independent oracle for local checks; the Spark implementation
renders the same fixed SQL on notebook compute.  Neither source writes, grants,
creates objects or follows links found in data.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Protocol, cast

from synthetic_incidents.serialization import canonical_json, format_utc

from .evidence import EvidenceType, SnapshotMetadata, SnapshotState
from .gold_query import (
    SNAPSHOT_STATE_SQL,
    TimelineFetch,
    key_from_row,
    render_snapshot_identity_sql,
    render_timeline_sql,
)
from .spark_timestamp import (
    TimestampContextError,
    spark_value_to_utc,
    verify_utc_context,
)


class TimelineSourceError(RuntimeError):
    """Base class whose ``error_class`` is safe to put in a tool envelope."""

    error_class = "SOURCE_ERROR"


class SnapshotNotPublished(TimelineSourceError):
    error_class = "SNAPSHOT_NOT_PUBLISHED"


class SnapshotDrift(TimelineSourceError):
    error_class = "SNAPSHOT_DRIFT"


class SourcePermissionDenied(TimelineSourceError):
    error_class = "PERMISSION_DENIED"


class SourceTimedOut(TimelineSourceError):
    error_class = "TIMEOUT"


class SourceTimestampContextError(TimelineSourceError):
    """Naive Spark timestamps cannot be interpreted without a verified zone."""

    error_class = "TIMEZONE_UNVERIFIED"


class TimelineSource(Protocol):
    """The only operations the observation adapter is allowed to perform."""

    def snapshot_state(
        self, incident_id: str, diagnostic_cutoff_utc: datetime
    ) -> SnapshotMetadata: ...

    def fetch(
        self,
        fetch: TimelineFetch,
        scope_service_ids: tuple[str, ...],
    ) -> Sequence[Mapping[str, object]]: ...


def _identity_digest(rows: Sequence[Mapping[str, object]]) -> str:
    """Fingerprint ordered keys and integrity hashes, never observation text."""
    projection = []
    for row in rows:
        projection.append(
            {
                "incident_id": row["incident_id"],
                "diagnostic_cutoff_utc": format_utc(
                    cast(datetime, row["diagnostic_cutoff_utc"])
                ),
                "evidence_type": str(row["evidence_type"]),
                "evidence_id": row["evidence_id"],
                "source_version": row["source_version"],
                "payload_sha256": row["payload_sha256"],
                "business_sha256": row["business_sha256"],
            }
        )
    return (
        "sn1_" + hashlib.sha256(canonical_json(projection).encode("utf-8")).hexdigest()
    )


class FixtureTimelineSource:
    """In-memory Gold rows for deterministic local and learner checks.

    It deliberately filters with ordinary Python predicates, not by executing
    the rendered SQL.  Agreement between this oracle and the SQL builder is a
    test concern; agreement with live Gold is reserved for a later runtime gate.
    """

    def __init__(
        self,
        rows: Sequence[Mapping[str, object]],
        *,
        state: SnapshotState = SnapshotState.PUBLISHED,
        snapshot_sha256: str | None = None,
        fetch_error: TimelineSourceError | None = None,
        snapshot_error: TimelineSourceError | None = None,
    ) -> None:
        self._rows = tuple(dict(row) for row in rows)
        self._state = state
        self._snapshot_sha256 = snapshot_sha256
        self._fetch_error = fetch_error
        self._snapshot_error = snapshot_error
        self.fetch_calls: list[TimelineFetch] = []
        self.snapshot_calls: int = 0

    def snapshot_state(
        self, incident_id: str, diagnostic_cutoff_utc: datetime
    ) -> SnapshotMetadata:
        self.snapshot_calls += 1
        if self._snapshot_error is not None:
            raise self._snapshot_error
        if self._state is SnapshotState.NOT_PUBLISHED:
            return SnapshotMetadata(SnapshotState.NOT_PUBLISHED, None, 0)
        slice_rows = [
            row
            for row in self._rows
            if row["incident_id"] == incident_id
            and row["diagnostic_cutoff_utc"] == diagnostic_cutoff_utc
        ]
        return SnapshotMetadata(
            SnapshotState.PUBLISHED,
            self._snapshot_sha256 or _identity_digest(slice_rows),
            len(slice_rows),
        )

    def fetch(
        self,
        fetch: TimelineFetch,
        scope_service_ids: tuple[str, ...],
    ) -> Sequence[Mapping[str, object]]:
        self.fetch_calls.append(fetch)
        if self._fetch_error is not None:
            raise self._fetch_error
        requested = set(fetch.evidence_types)
        selected = set(fetch.service_ids)
        candidates = [
            row
            for row in self._rows
            if row["incident_id"] == fetch.incident_id
            and row["diagnostic_cutoff_utc"] == fetch.diagnostic_cutoff_utc
            and (not requested or row["evidence_type"] in requested)
            and (not selected or row["service_id"] in selected)
            and (
                fetch.after is None or key_from_row(row).values() > fetch.after.values()
            )
        ]
        candidates.sort(key=lambda item: key_from_row(item).values())
        return [dict(row) for row in candidates[: fetch.limit]]


class SparkTimelineSource:
    """Read the fixed Gold slice through a notebook Spark session.

    ``session`` is duck-typed so this module imports no Spark and can be tested
    without a cluster.  Notebook wiring supplies the real session later; the
    SQL text and parameters always come from this module.
    """

    def __init__(
        self, session: object, *, max_snapshot_identity_rows: int = 1000
    ) -> None:
        if not 1 <= max_snapshot_identity_rows <= 1000:
            raise ValueError("Snapshot identity row cap must be between 1 and 1000")
        self._session = session
        self._max_identity_rows = max_snapshot_identity_rows
        self._context_verified = False

    def _query(
        self, statement: str, parameters: Mapping[str, object]
    ) -> list[dict[str, object]]:
        if not self._context_verified:
            try:
                verify_utc_context(self._session)
            except TimestampContextError as error:
                raise SourceTimestampContextError(
                    "Spark timestamp context is not verified as UTC"
                ) from error
            self._context_verified = True
        sql = self._session.sql  # type: ignore[attr-defined]
        result = sql(statement, args=dict(parameters))
        collected = result.collect()
        rows: list[dict[str, object]] = []
        for item in collected:
            if hasattr(item, "asDict"):
                values = dict(item.asDict())  # type: ignore[attr-defined]
            else:
                values = dict(cast(Mapping[str, object], item))
            rows.append(
                {name: spark_value_to_utc(value) for name, value in values.items()}
            )
        return rows

    def snapshot_state(
        self, incident_id: str, diagnostic_cutoff_utc: datetime
    ) -> SnapshotMetadata:
        parameters = {"incident_id": incident_id, "cutoff": diagnostic_cutoff_utc}
        counts = self._query(SNAPSHOT_STATE_SQL, parameters)
        if len(counts) != 1 or "row_count" not in counts[0]:
            raise SnapshotDrift("Snapshot identity query returned an unexpected shape")
        raw_count = counts[0]["row_count"]
        if not isinstance(raw_count, (int, str)) or isinstance(raw_count, bool):
            raise SnapshotDrift(
                "Snapshot identity query returned an unexpected row count"
            )
        row_count = int(raw_count)
        if row_count == 0:
            return SnapshotMetadata(SnapshotState.NOT_PUBLISHED, None, 0)
        identity = self._query(
            render_snapshot_identity_sql(self._max_identity_rows), parameters
        )
        if len(identity) > self._max_identity_rows:
            raise SnapshotDrift("Snapshot exceeds the frozen identity read cap")
        return SnapshotMetadata(
            SnapshotState.PUBLISHED, _identity_digest(identity), row_count
        )

    def fetch(
        self,
        fetch: TimelineFetch,
        scope_service_ids: tuple[str, ...],
    ) -> Sequence[Mapping[str, object]]:
        statement, parameters = render_timeline_sql(fetch, scope_service_ids)
        return self._query(statement, parameters)


def requested_types(values: tuple[str, ...]) -> tuple[EvidenceType, ...]:
    """Convert already-validated names to the closed enum, without new values."""
    return tuple(EvidenceType(value) for value in values)
