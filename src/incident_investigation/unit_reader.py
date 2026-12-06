"""The read-only ``read_evidence_unit`` adapter.

It rereads the exact content-addressed URI from a delivered record, checks the
whole document hash and the exact span hash, and returns only a UTF-8 slice
that reconstructs to the same bytes.  The original citation and source call id
are preserved: this tool never creates a new evidence key or citation, and a
hash mismatch returns no text at all.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict, Field

from synthetic_incidents.retrieval_baseline import parse_utc_timestamp
from synthetic_incidents.serialization import format_utc

from .delivery import DeliveryRecord, DeliveryRegistry
from .envelope import ReasonCode, ToolStatus
from .retrieval_evidence import UnitReadEnvelope
from .retrieval_source import RetrievalSource
from .scope import InvestigationScope, require_utc


class UnitReadArgs(BaseModel):
    """Closed arguments: a delivered unit id and an optional byte cap."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    unit_id: str = Field(min_length=1)
    max_bytes: int | None = Field(default=None, ge=1)

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> UnitReadArgs:
        allowed = {"unit_id", "max_bytes"}
        if not isinstance(value, Mapping) or set(value) - allowed:
            raise ValueError("unknown unit-read argument")
        if "unit_id" not in value:
            raise ValueError("unit_id is required")
        if not isinstance(value["unit_id"], str):
            raise TypeError("unit_id must be a string")
        prepared: dict[str, object] = {"unit_id": value["unit_id"]}
        if "max_bytes" in value:
            cap = value["max_bytes"]
            if not isinstance(cap, int) or isinstance(cap, bool):
                raise TypeError("max_bytes must be an integer")
            prepared["max_bytes"] = cap
        return cls.model_validate(prepared)


class UnitReader:
    """Resolve a delivered unit to bytes without widening what was delivered."""

    def __init__(
        self,
        source: RetrievalSource,
        registry: DeliveryRegistry,
        *,
        max_unit_bytes: int = 16384,
    ) -> None:
        self._source = source
        self._registry = registry
        self._max_unit_bytes = max_unit_bytes

    def read_from_mapping(
        self,
        *,
        scope: InvestigationScope,
        args_mapping: Mapping[str, object],
        call_id: str,
        created_at_utc: datetime | None = None,
    ) -> UnitReadEnvelope:
        """Validate arguments before a registry lookup or any byte read."""
        created = require_utc(created_at_utc or datetime.now(UTC), "created_at_utc")
        try:
            args = UnitReadArgs.from_mapping(args_mapping)
        except (ValueError, TypeError):
            return self._error(
                scope, call_id, None, ReasonCode.ARGS_INVALID, "ARGS_INVALID", created
            )
        return self.read(
            scope=scope, args=args, call_id=call_id, created_at_utc=created
        )

    def read(
        self,
        *,
        scope: InvestigationScope,
        args: UnitReadArgs,
        call_id: str,
        created_at_utc: datetime | None = None,
    ) -> UnitReadEnvelope:
        """Return the verified span, or an error envelope with no text."""
        created = require_utc(created_at_utc or datetime.now(UTC), "created_at_utc")
        if not call_id.strip():
            return self._error(
                scope,
                call_id,
                args,
                ReasonCode.ARGS_INVALID,
                "INVALID_CALL_ID",
                created,
            )
        cap = args.max_bytes if args.max_bytes is not None else self._max_unit_bytes
        if cap > self._max_unit_bytes:
            return self._error(
                scope, call_id, args, ReasonCode.ARGS_INVALID, "CAP_EXCEEDED", created
            )

        record = self._registry.get(scope.scope_sha256, args.unit_id)
        if record is None:
            return self._error(
                scope,
                call_id,
                args,
                ReasonCode.CITATION_UNKNOWN,
                "UNIT_NOT_DELIVERED",
                created,
            )
        reason = self._scope_reason(scope, record)
        if reason is not None:
            return self._error(
                scope, call_id, args, reason, "DELIVERY_SCOPE_INVALID", created
            )

        try:
            content = self._source.read_bytes(record.uri)
        except Exception as error:  # noqa: BLE001 - a source may raise any I/O error
            del error
            return self._error(
                scope, call_id, args, ReasonCode.READ_FAILED, "SOURCE_ERROR", created
            )
        if not isinstance(content, bytes):
            return self._error(
                scope, call_id, args, ReasonCode.READ_FAILED, "SOURCE_ERROR", created
            )
        if hashlib.sha256(content).hexdigest() != record.content_sha256:
            return self._error(
                scope, call_id, args, ReasonCode.HASH_MISMATCH, "HASH_MISMATCH", created
            )
        if not 0 <= record.byte_start < record.byte_end <= len(content):
            return self._error(
                scope, call_id, args, ReasonCode.ARGS_INVALID, "SPAN_INVALID", created
            )
        segment = content[record.byte_start : record.byte_end]
        if hashlib.sha256(segment).hexdigest() != record.chunk_text_sha256:
            return self._error(
                scope, call_id, args, ReasonCode.HASH_MISMATCH, "HASH_MISMATCH", created
            )

        returned = segment
        truncated = False
        if cap < len(segment):
            end = cap
            while end > 0 and segment[end] & 0xC0 == 0x80:
                end -= 1
            if end == 0:
                return self._error(
                    scope,
                    call_id,
                    args,
                    ReasonCode.BUDGET_EXHAUSTED,
                    "CAP_SPLITS_CODE_POINT",
                    created,
                )
            returned = segment[:end]
            truncated = True
        try:
            text = returned.decode("utf-8")
        except UnicodeDecodeError:
            return self._error(
                scope, call_id, args, ReasonCode.HASH_MISMATCH, "DECODE_FAILED", created
            )
        if text.encode("utf-8") != returned:
            return self._error(
                scope, call_id, args, ReasonCode.HASH_MISMATCH, "DECODE_FAILED", created
            )

        return UnitReadEnvelope(
            call_id=call_id,
            scope_sha256=scope.scope_sha256,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            created_at_utc=format_utc(created),
            status=ToolStatus.HIT,
            reason_codes=(),
            unit_id=args.unit_id,
            citation_id=record.citation_id,
            source_call_id=record.source_call_id,
            text=text,
            content_sha256=record.content_sha256,
            chunk_text_sha256=record.chunk_text_sha256,
            byte_start=record.byte_start,
            byte_end=record.byte_end,
            bytes_returned=len(returned),
            truncated=truncated,
        )

    @staticmethod
    def _scope_reason(
        scope: InvestigationScope, record: DeliveryRecord
    ) -> ReasonCode | None:
        """Re-check as-of at read time; a changed cutoff is a different scope."""
        cutoff = scope.diagnostic_cutoff_utc
        available = parse_utc_timestamp(record.source_available_at_utc, "availability")
        valid_from = parse_utc_timestamp(record.valid_from_utc, "valid_from")
        valid_to = (
            None
            if record.valid_to_utc is None
            else parse_utc_timestamp(record.valid_to_utc, "valid_to")
        )
        if (
            available > cutoff
            or valid_from > cutoff
            or (valid_to is not None and cutoff >= valid_to)
        ):
            return ReasonCode.SCOPE_DENIED
        if (
            record.validity_state == "EXPIRED"
            and scope.validity_policy != "INCLUDE_HISTORICAL"
        ):
            return ReasonCode.SCOPE_DENIED
        return None

    def _error(
        self,
        scope: InvestigationScope,
        call_id: str,
        args: UnitReadArgs | None,
        reason: ReasonCode,
        error_class: str,
        created: datetime,
    ) -> UnitReadEnvelope:
        return UnitReadEnvelope(
            call_id=call_id,
            scope_sha256=scope.scope_sha256,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            created_at_utc=format_utc(created),
            status=ToolStatus.ERROR,
            reason_codes=(reason,),
            unit_id=args.unit_id if args is not None else "",
            citation_id=None,
            source_call_id=None,
            text=None,
            content_sha256=None,
            chunk_text_sha256=None,
            byte_start=0,
            byte_end=0,
            bytes_returned=0,
            truncated=False,
            error_class=error_class,
        )
