"""The read-only ``read_incident_timeline`` adapter.

Callers supply a frozen scope, closed arguments, a call ID and a source.  They
cannot supply SQL, a URL, a path, a table name, a cutoff or an incident: those
live in the scope and in the fixed query builder.  The adapter is the single
place that decides eligibility and builds the envelope; a source row that fails
any check is counted and dropped before an observation (or any future citation)
can exist.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict, Field, model_validator

from synthetic_incidents.serialization import format_utc

from .envelope import (
    Counts,
    Limits,
    ReasonCode,
    TimelineEnvelope,
    ToolStatus,
)
from .evidence import (
    EvidenceType,
    SnapshotState,
    TimelineObservation,
    measurement_text,
    observation_key,
)
from .gold_query import (
    EXCLUDED_REASONS,
    TIMELINE_COLUMNS,
    InvalidCursor,
    TimelineFetch,
    decode_cursor,
    encode_cursor,
    key_from_row,
)
from .gold_source import (
    SnapshotDrift,
    SnapshotNotPublished,
    SourceTimedOut,
    TimelineSource,
    TimelineSourceError,
)
from .scope import InvestigationScope, require_utc
from .tool_registry import TIMELINE_PAGE_SIZE_CAP

MAX_PAGE_SIZE = 100


class ArgsRejected(ValueError):
    """Invalid closed arguments, carrying the contract reason code."""

    def __init__(self, reason: ReasonCode, message: str) -> None:
        super().__init__(message)
        self.reason = reason


class TimelineQueryArgs(BaseModel):
    """Closed model-proposed arguments; every field is validated before I/O."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    evidence_types: tuple[EvidenceType, ...] | None = None
    service_ids: tuple[str, ...] | None = None
    page_size: int = Field(default=50, ge=1)
    cursor: str | None = None

    @model_validator(mode="after")
    def _explicit_filters_are_nonempty(self) -> TimelineQueryArgs:
        if self.evidence_types is not None and not self.evidence_types:
            raise ValueError(
                "evidence_types must be omitted or contain at least one value"
            )
        if self.service_ids is not None and not self.service_ids:
            raise ValueError(
                "service_ids must be omitted or contain at least one service"
            )
        return self

    @classmethod
    def from_mapping(
        cls, value: Mapping[str, object], *, max_rows_per_call: int
    ) -> TimelineQueryArgs:
        """Convert a proposed JSON object without forwarding its raw strings."""
        allowed = {"evidence_types", "service_ids", "page_size", "cursor"}
        if set(value) - allowed:
            raise ArgsRejected(ReasonCode.ARGS_INVALID, "unknown timeline argument")
        prepared: dict[str, object] = {}
        if "evidence_types" in value:
            raw_types = value["evidence_types"]
            if not isinstance(raw_types, (list, tuple)):
                raise ArgsRejected(
                    ReasonCode.ARGS_INVALID, "evidence_types must be an array"
                )
            prepared["evidence_types"] = tuple(raw_types)
        if "service_ids" in value:
            raw_services = value["service_ids"]
            if not isinstance(raw_services, (list, tuple)):
                raise ArgsRejected(
                    ReasonCode.ARGS_INVALID, "service_ids must be an array"
                )
            prepared["service_ids"] = tuple(raw_services)
        if "page_size" in value:
            page_size = value["page_size"]
            if not isinstance(page_size, int) or isinstance(page_size, bool):
                raise ArgsRejected(
                    ReasonCode.ARGS_INVALID, "page_size must be an integer"
                )
            prepared["page_size"] = page_size
        if "cursor" in value:
            cursor = value["cursor"]
            if not isinstance(cursor, str):
                raise ArgsRejected(
                    ReasonCode.ARGS_INVALID, "cursor must be an opaque string"
                )
            prepared["cursor"] = cursor
        try:
            args = cls.model_validate(prepared)
        except ValueError as error:
            raise ArgsRejected(
                ReasonCode.ARGS_INVALID, "timeline arguments are invalid"
            ) from error
        if args.page_size > min(
            MAX_PAGE_SIZE, TIMELINE_PAGE_SIZE_CAP, max_rows_per_call
        ):
            raise ArgsRejected(
                ReasonCode.ARGS_INVALID, "page_size exceeds the applied cap"
            )
        return args


class TimelineReadConfig(BaseModel):
    """Runtime-owned budgets and the optional frozen structural snapshot digest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    max_rows_per_call: int = Field(default=100, ge=2, le=1000)
    expected_snapshot_sha256: str | None = None


class TimelineObservationAdapter:
    """Turn one validated call into an envelope of eligible Gold observations."""

    def __init__(
        self,
        source: TimelineSource,
        config: TimelineReadConfig | None = None,
    ) -> None:
        self._source = source
        self._config = config or TimelineReadConfig()

    def read_from_mapping(
        self,
        *,
        scope: InvestigationScope,
        args_mapping: Mapping[str, object],
        call_id: str,
        created_at_utc: datetime | None = None,
    ) -> TimelineEnvelope:
        """Validate a proposed JSON call before any source operation occurs."""
        try:
            args = TimelineQueryArgs.from_mapping(
                args_mapping, max_rows_per_call=self._config.max_rows_per_call
            )
        except ArgsRejected as error:
            return self._error(
                scope=scope,
                call_id=call_id,
                created=require_utc(
                    created_at_utc or datetime.now(UTC), "created_at_utc"
                ),
                requested=tuple(EvidenceType),
                page_size=1,
                base_limits=Limits(
                    1, self._config.max_rows_per_call, len(TIMELINE_COLUMNS), 0, False
                ),
                reason=error.reason,
                error_class=error.reason.value,
                snapshot_state=SnapshotState.UNKNOWN,
            )
        return self.read(
            scope=scope, args=args, call_id=call_id, created_at_utc=created_at_utc
        )

    def read(
        self,
        *,
        scope: InvestigationScope,
        args: TimelineQueryArgs,
        call_id: str,
        created_at_utc: datetime | None = None,
    ) -> TimelineEnvelope:
        """Read one scope-bound page; never mutate the scope or the source."""
        created = require_utc(created_at_utc or datetime.now(UTC), "created_at_utc")
        requested = self._requested_types(args)
        base_limits = Limits(
            page_size=args.page_size,
            max_rows_per_call=self._config.max_rows_per_call,
            selected_columns=len(TIMELINE_COLUMNS),
            lookahead_rows=0,
            cursor_issued=False,
        )

        def fail(
            reason: ReasonCode,
            error_class: str,
            state: SnapshotState = SnapshotState.UNKNOWN,
        ) -> TimelineEnvelope:
            return self._error(
                scope=scope,
                call_id=call_id,
                created=created,
                requested=requested,
                page_size=args.page_size,
                base_limits=base_limits,
                reason=reason,
                error_class=error_class,
                snapshot_state=state,
            )

        if not call_id.strip():
            return fail(ReasonCode.ARGS_INVALID, "INVALID_CALL_ID")
        if args.service_ids is not None and not set(args.service_ids) <= set(
            scope.service_scope
        ):
            return fail(ReasonCode.SCOPE_DENIED, "SERVICE_OUT_OF_SCOPE")
        if args.page_size > min(
            MAX_PAGE_SIZE, TIMELINE_PAGE_SIZE_CAP, self._config.max_rows_per_call
        ):
            return fail(ReasonCode.ARGS_INVALID, "PAGE_SIZE_OUT_OF_RANGE")
        try:
            cursor_key = (
                decode_cursor(args.cursor, scope.scope_sha256) if args.cursor else None
            )
        except InvalidCursor:
            return fail(ReasonCode.ARGS_INVALID, "INVALID_CURSOR")

        try:
            metadata = self._source.snapshot_state(
                scope.incident_id, scope.diagnostic_cutoff_utc
            )
        except Exception as error:  # noqa: BLE001 - a source may raise any I/O error
            reason, error_class = self._classify_source_error(error)
            return fail(reason, error_class)

        if metadata.state is not SnapshotState.PUBLISHED:
            return fail(
                ReasonCode.SNAPSHOT_NOT_PUBLISHED,
                "SNAPSHOT_NOT_PUBLISHED",
                metadata.state,
            )
        expected = self._config.expected_snapshot_sha256
        if expected is not None and (
            metadata.snapshot_sha256 is None or metadata.snapshot_sha256 != expected
        ):
            return fail(ReasonCode.SNAPSHOT_DRIFT, "SNAPSHOT_DRIFT", metadata.state)

        fetch = TimelineFetch(
            incident_id=scope.incident_id,
            environment_id=scope.environment_id,
            diagnostic_cutoff_utc=scope.diagnostic_cutoff_utc,
            window_start_utc=scope.window_start_utc,
            window_end_utc=scope.window_end_utc,
            evidence_types=requested,
            service_ids=tuple(args.service_ids or ()),
            # One lookahead row tells us whether a gap is authoritative.
            limit=args.page_size + 1,
            after=cursor_key,
        )
        try:
            rows = self._source.fetch(fetch, scope.service_scope)
        except Exception as error:  # noqa: BLE001 - a source may raise any I/O error
            reason, error_class = self._classify_source_error(error)
            return fail(reason, error_class, metadata.state)

        try:
            evidence, excluded = self._classify_rows(
                rows[: args.page_size], scope, requested, args.service_ids
            )
        except (KeyError, TypeError, ValueError):
            return fail(ReasonCode.READ_FAILED, "SOURCE_ERROR", metadata.state)

        has_more = len(rows) > args.page_size
        next_cursor = (
            encode_cursor(key_from_row(rows[args.page_size - 1]), scope.scope_sha256)
            if has_more and rows
            else None
        )
        by_type = {item.value: 0 for item in requested}
        for item in evidence:
            by_type[item.evidence_type.value] += 1
        gaps = (
            tuple(sorted(name for name, count in by_type.items() if count == 0))
            if next_cursor is None
            else ()
        )
        counts = Counts(
            requested=args.page_size,
            returned=len(evidence),
            by_evidence_type=by_type,
            excluded=excluded,
            gaps=gaps,
        )
        if evidence:
            status, reasons = ToolStatus.HIT, ()
        elif next_cursor is not None:
            status, reasons = ToolStatus.PARTIAL, (ReasonCode.COVERAGE_UNPROVEN,)
        else:
            status, reasons = ToolStatus.EMPTY, (ReasonCode.NO_OBSERVATIONS_IN_WINDOW,)
        limits = Limits(
            page_size=args.page_size,
            max_rows_per_call=self._config.max_rows_per_call,
            selected_columns=len(TIMELINE_COLUMNS),
            lookahead_rows=1 if has_more else 0,
            cursor_issued=next_cursor is not None,
        )
        return TimelineEnvelope(
            call_id=call_id,
            scope_sha256=scope.scope_sha256,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            created_at_utc=format_utc(created),
            status=status,
            reason_codes=reasons,
            counts=counts,
            limits=limits,
            snapshot_state=metadata.state.value,
            evidence=evidence,
            next_cursor=next_cursor,
            usage={
                "rows_fetched": len(rows),
                "rows_delivered": len(evidence),
                "rows_excluded": sum(excluded.values()),
            },
        )

    @staticmethod
    def _requested_types(args: TimelineQueryArgs) -> tuple[EvidenceType, ...]:
        return (
            tuple(args.evidence_types)
            if args.evidence_types is not None
            else tuple(EvidenceType)
        )

    @staticmethod
    def _classify_source_error(error: Exception) -> tuple[ReasonCode, str]:
        """Map source faults to closed classes; never copy a raw error message."""
        if isinstance(error, SnapshotNotPublished):
            return ReasonCode.SNAPSHOT_NOT_PUBLISHED, "SNAPSHOT_NOT_PUBLISHED"
        if isinstance(error, SnapshotDrift):
            return ReasonCode.SNAPSHOT_DRIFT, "SNAPSHOT_DRIFT"
        if isinstance(error, (SourceTimedOut, TimeoutError)):
            return ReasonCode.TIMEOUT, "TIMEOUT"
        if isinstance(error, PermissionError):
            return ReasonCode.READ_FAILED, "PERMISSION_DENIED"
        if isinstance(error, TimelineSourceError):
            return ReasonCode.READ_FAILED, getattr(error, "error_class", "SOURCE_ERROR")
        return ReasonCode.READ_FAILED, "SOURCE_ERROR"

    @staticmethod
    def _classify_rows(
        rows: Sequence[Mapping[str, object]],
        scope: InvestigationScope,
        requested: tuple[EvidenceType, ...],
        selected_services: tuple[str, ...] | None,
    ) -> tuple[tuple[TimelineObservation, ...], dict[str, int]]:
        """Apply the as-of and membership invariants to the fetched rows."""
        excluded = {name: 0 for name in EXCLUDED_REASONS}
        evidence: list[TimelineObservation] = []
        seen: set[str] = set()
        allowed_services = set(scope.service_scope)
        selected = set(selected_services) if selected_services is not None else None
        for values in rows:
            evidence_type = EvidenceType(str(values["evidence_type"]))
            if evidence_type not in requested:
                continue
            service_id = values["service_id"]
            if (
                values["incident_id"] != scope.incident_id
                or values["environment_id"] != scope.environment_id
                or values["diagnostic_cutoff_utc"] != scope.diagnostic_cutoff_utc
                or (service_id is not None and service_id not in allowed_services)
                or (
                    service_id is None
                    and evidence_type is not EvidenceType.INCIDENT_EVENT
                )
                or (selected is not None and service_id not in selected)
            ):
                excluded["out_of_scope"] += 1
                continue
            available = require_utc(
                values["source_available_at_utc"], "source_available_at_utc"
            )
            if available > scope.diagnostic_cutoff_utc:
                excluded["not_yet_available"] += 1
                continue
            event_time = require_utc(values["event_time_utc"], "event_time_utc")
            if not (scope.window_start_utc <= event_time < scope.window_end_utc):
                excluded["out_of_window"] += 1
                continue
            source_version = values["source_version"]
            evidence_id = values["evidence_id"]
            if not isinstance(source_version, int) or isinstance(source_version, bool):
                raise TypeError("source_version must be an integer")
            if not isinstance(evidence_id, str) or not evidence_id:
                raise ValueError("evidence_id must be a non-empty string")
            key = observation_key(
                incident_id=scope.incident_id,
                diagnostic_cutoff_utc=scope.diagnostic_cutoff_utc,
                evidence_type=evidence_type,
                evidence_id=evidence_id,
                source_version=source_version,
            )
            if key in seen:
                continue
            seen.add(key)
            evidence.append(
                TimelineObservation(
                    evidence_key=key,
                    evidence_type=evidence_type,
                    evidence_id=evidence_id,
                    source_version=source_version,
                    incident_id=str(values["incident_id"]),
                    environment_id=str(values["environment_id"]),
                    service_id=None if service_id is None else str(service_id),
                    event_time_utc=event_time,
                    source_available_at_utc=available,
                    observation_summary=str(values["observation_summary"]),
                    metric_name=(
                        None
                        if values["metric_name"] is None
                        else str(values["metric_name"])
                    ),
                    measurement_value=measurement_text(values["measurement_value"]),
                    measurement_unit=(
                        None
                        if values["measurement_unit"] is None
                        else str(values["measurement_unit"])
                    ),
                    source_name=str(values["source_name"]),
                    source_record_id=str(values["source_record_id"]),
                    source_batch_id=str(values["source_batch_id"]),
                    payload_sha256=str(values["payload_sha256"]),
                    business_sha256=str(values["business_sha256"]),
                    contract_version=str(values["contract_version"]),
                    generator_version=str(values["generator_version"]),
                    seed=TimelineObservationAdapter._as_int(values["seed"], "seed"),
                    ingested_at_utc=(
                        None
                        if values["ingested_at_utc"] is None
                        else require_utc(values["ingested_at_utc"], "ingested_at_utc")
                    ),
                )
            )
        return tuple(evidence), excluded

    @staticmethod
    def _as_int(value: object, label: str) -> int:
        if not isinstance(value, int) or isinstance(value, bool):
            raise TypeError(f"{label} must be an integer")
        return value

    @staticmethod
    def _error(
        *,
        scope: InvestigationScope,
        call_id: str,
        created: datetime,
        requested: tuple[EvidenceType, ...],
        page_size: int,
        base_limits: Limits,
        reason: ReasonCode,
        error_class: str,
        snapshot_state: SnapshotState,
    ) -> TimelineEnvelope:
        """An invalid call or failed read yields no evidence and no citation."""
        counts = Counts(
            requested=page_size,
            returned=0,
            by_evidence_type={item.value: 0 for item in requested},
            excluded={name: 0 for name in EXCLUDED_REASONS},
            gaps=(),
        )
        return TimelineEnvelope(
            call_id=call_id,
            scope_sha256=scope.scope_sha256,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            created_at_utc=format_utc(created),
            status=ToolStatus.ERROR,
            reason_codes=(reason,),
            counts=counts,
            limits=base_limits,
            snapshot_state=snapshot_state.value,
            error_class=error_class,
        )
