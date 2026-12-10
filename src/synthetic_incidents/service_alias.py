"""Resolve reused service aliases to canonical service IDs over time.

Alias intervals are query-side vocabulary: persistent payloads, Silver rows,
Gold rows, and corpus manifests always carry canonical service IDs. An
interval record mirrors the existing Silver ``service`` read shape
(environment, canonical ID, half-open validity interval, and source
availability) plus the alias string it answers for, so a caller can build
intervals from service read rows without any schema change.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import pairwise

from .catalog import ENVIRONMENT_ID

ALIAS_NOT_FOUND = "ALIAS_NOT_FOUND"
ALIAS_NOT_EFFECTIVE = "ALIAS_NOT_EFFECTIVE"
ALIAS_NOT_AVAILABLE = "ALIAS_NOT_AVAILABLE"
ALIAS_AMBIGUOUS = "ALIAS_AMBIGUOUS"


class ServiceAliasResolutionError(ValueError):
    """An alias did not resolve to exactly one canonical service ID."""

    def __init__(self, reason_code: str, detail: str) -> None:
        super().__init__(detail)
        self.reason_code = reason_code


@dataclass(frozen=True)
class ServiceAliasInterval:
    """One alias pointing at one canonical service for one interval."""

    environment_id: str
    alias: str
    service_id: str
    valid_from_utc: datetime
    valid_to_utc: datetime | None
    source_available_at_utc: datetime

    def __post_init__(self) -> None:
        for name in ("environment_id", "alias", "service_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must not be empty")
        for name in ("valid_from_utc", "source_available_at_utc"):
            value = getattr(self, name)
            if value.tzinfo is None or value.utcoffset() is None:
                raise ValueError(f"{name} must include a UTC offset")
        if self.valid_to_utc is not None:
            if (
                self.valid_to_utc.tzinfo is None
                or self.valid_to_utc.utcoffset() is None
            ):
                raise ValueError("valid_to_utc must include a UTC offset")
            if self.valid_to_utc <= self.valid_from_utc:
                raise ValueError("valid_to_utc must follow valid_from_utc")

    def is_effective_at(self, moment: datetime) -> bool:
        """Return whether the half-open validity interval covers ``moment``."""
        return self.valid_from_utc <= moment and (
            self.valid_to_utc is None or moment < self.valid_to_utc
        )

    @classmethod
    def from_service_read_row(
        cls, values: Mapping[str, object], alias: str
    ) -> ServiceAliasInterval:
        """Build an interval from one Silver ``service`` row plus its alias.

        The row supplies ``environment_id``, ``service_id``,
        ``valid_from_utc``, ``valid_to_utc``, and the lineage column
        ``source_available_at_utc``; only the alias itself is extra input.
        """
        valid_from = values["valid_from_utc"]
        valid_to = values.get("valid_to_utc")
        available_at = values["source_available_at_utc"]
        environment_id = values["environment_id"]
        service_id = values["service_id"]
        if not isinstance(valid_from, datetime) or not isinstance(
            available_at, datetime
        ):
            raise TypeError("service row timestamps must be datetime values")
        if valid_to is not None and not isinstance(valid_to, datetime):
            raise TypeError("valid_to_utc must be a datetime or None")
        if not isinstance(environment_id, str) or not isinstance(service_id, str):
            raise TypeError("service row environment_id and service_id must be strings")
        return cls(
            environment_id=environment_id,
            alias=alias,
            service_id=service_id,
            valid_from_utc=valid_from,
            valid_to_utc=valid_to,
            source_available_at_utc=available_at,
        )


_BATCH_START_UTC = datetime(2030, 4, 15, tzinfo=UTC)
_YEAR_BEFORE_BATCH = _BATCH_START_UTC - timedelta(days=365)

# Frozen alias vocabulary. An interval becomes known at its own start, so
# source_available_at_utc equals valid_from_utc for every interval. Reused
# aliases partition time without overlap: edge moves at +6h, pay at +3h.
SERVICE_ALIAS_INTERVALS: tuple[ServiceAliasInterval, ...] = (
    ServiceAliasInterval(
        ENVIRONMENT_ID,
        "edge",
        "edge-gateway",
        _YEAR_BEFORE_BATCH,
        _BATCH_START_UTC.replace(hour=6),
        _YEAR_BEFORE_BATCH,
    ),
    ServiceAliasInterval(
        ENVIRONMENT_ID,
        "edge",
        "search-api",
        _BATCH_START_UTC.replace(hour=6),
        None,
        _BATCH_START_UTC.replace(hour=6),
    ),
    ServiceAliasInterval(
        ENVIRONMENT_ID,
        "pay",
        "payments-adapter",
        _YEAR_BEFORE_BATCH,
        _BATCH_START_UTC.replace(hour=3),
        _YEAR_BEFORE_BATCH,
    ),
    ServiceAliasInterval(
        ENVIRONMENT_ID,
        "pay",
        "payment-provider-sim",
        _BATCH_START_UTC.replace(hour=3),
        None,
        _BATCH_START_UTC.replace(hour=3),
    ),
    ServiceAliasInterval(
        ENVIRONMENT_ID,
        "checkout",
        "checkout-api",
        _YEAR_BEFORE_BATCH,
        None,
        _YEAR_BEFORE_BATCH,
    ),
)


def validate_service_alias_intervals(intervals: Sequence[ServiceAliasInterval]) -> None:
    """Reject overlapping effective intervals for one environment and alias.

    Intervals that only touch at an endpoint are valid because validity is
    half-open: ``[valid_from_utc, valid_to_utc)``.
    """
    by_alias: dict[tuple[str, str], list[ServiceAliasInterval]] = {}
    for interval in intervals:
        by_alias.setdefault((interval.environment_id, interval.alias), []).append(
            interval
        )
    for (environment_id, alias), group in by_alias.items():
        ordered = sorted(group, key=lambda item: item.valid_from_utc)
        for previous, current in pairwise(ordered):
            if (
                previous.valid_to_utc is None
                or current.valid_from_utc < previous.valid_to_utc
            ):
                raise ValueError(
                    f"alias intervals overlap for environment_id={environment_id} alias={alias}"
                )


def resolve_service_alias(
    intervals: Sequence[ServiceAliasInterval],
    *,
    environment_id: str,
    alias: str,
    effective_at_utc: datetime,
    cutoff_utc: datetime,
) -> str:
    """Resolve ``alias`` in order: environment, effective interval, availability.

    ``effective_at_utc`` is the moment the alias is asked about (for example
    an event time); ``cutoff_utc`` is the diagnostic cutoff the answer must
    be available at. The canonical ``service_id`` is returned only when one
    interval passes both legs.
    """
    if not environment_id.strip() or not alias.strip():
        raise ServiceAliasResolutionError(
            ALIAS_NOT_FOUND, "environment_id and alias must not be empty"
        )
    for name, moment in (
        ("effective_at_utc", effective_at_utc),
        ("cutoff_utc", cutoff_utc),
    ):
        if moment.tzinfo is None or moment.utcoffset() is None:
            raise ValueError(f"{name} must include a UTC offset")
    in_environment = [
        interval
        for interval in intervals
        if interval.environment_id == environment_id and interval.alias == alias
    ]
    if not in_environment:
        raise ServiceAliasResolutionError(
            ALIAS_NOT_FOUND,
            f"no alias interval for environment_id={environment_id} alias={alias}",
        )
    effective = [
        interval
        for interval in in_environment
        if interval.is_effective_at(effective_at_utc)
    ]
    if not effective:
        raise ServiceAliasResolutionError(
            ALIAS_NOT_EFFECTIVE,
            f"alias={alias} has no interval effective at {effective_at_utc.isoformat()}",
        )
    available = [
        interval
        for interval in effective
        if interval.source_available_at_utc <= cutoff_utc
    ]
    if not available:
        raise ServiceAliasResolutionError(
            ALIAS_NOT_AVAILABLE,
            f"alias={alias} interval is not available at cutoff {cutoff_utc.isoformat()}",
        )
    if len(available) > 1:
        raise ServiceAliasResolutionError(
            ALIAS_AMBIGUOUS, f"alias={alias} resolves to multiple canonical services"
        )
    return available[0].service_id
