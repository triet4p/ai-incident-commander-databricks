"""Establish the Python-side meaning of naive Spark ``TIMESTAMP`` values.

PySpark's ``TimestampType.fromInternal`` builds a naive ``datetime`` with
``datetime.fromtimestamp(...)``, i.e. in the **driver's local timezone**.  The
SQL session timezone alone does not determine that Python wall clock.  This
module therefore attaches ``UTC`` to a naive value only after both the Spark
session and the driver have been verified as UTC-equivalent.  Otherwise it
fails closed: a local datetime is never silently labelled UTC.

Aware values already carry an instant and are converted with ``astimezone``;
they need no timezone assumption.  The project's shared ``format_utc`` keeps
rejecting naive values, so no other boundary has to relax its contract.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

SESSION_TIMEZONE_KEY = "spark.sql.session.timeZone"

# Representative instants across the year.  A DST-observing driver differs from
# UTC in at least one of them, so passing every probe means UTC-equivalence.
_PROBE_INSTANTS = (
    datetime(1970, 1, 1, 12, tzinfo=UTC),
    datetime(2030, 1, 15, 12, tzinfo=UTC),
    datetime(2030, 4, 15, 12, tzinfo=UTC),
    datetime(2030, 7, 15, 12, tzinfo=UTC),
    datetime(2030, 10, 15, 12, tzinfo=UTC),
)
_ZERO_ALIASES = frozenset(
    {"Z", "UTC", "Etc/UTC", "GMT", "Etc/GMT", "UCT", "Etc/UCT", "Universal"}
)
_OFFSET_PATTERN = re.compile(r"^([+-])(\d{1,2})(?::?(\d{2}))?(?::?(\d{2}))?$")


class TimestampContextError(RuntimeError):
    """A timezone needed to interpret a naive Spark timestamp is not established."""


def verify_utc_context(session: object) -> None:
    """Require a UTC-equivalent Spark session and driver before normalization."""
    verify_utc_session(session)
    verify_utc_driver()


def verify_utc_session(session: object) -> None:
    """Read the session timezone from the runtime; never default it to UTC."""
    conf = getattr(session, "conf", None)
    getter = getattr(conf, "get", None)
    if not callable(getter):
        raise TimestampContextError("Spark session timezone is not available")
    if not _is_utc_zone(getter(SESSION_TIMEZONE_KEY)):
        raise TimestampContextError("Spark session timezone is not verified UTC")


def driver_is_utc() -> bool:
    """Check that Python's local wall clock matches UTC across the year."""
    return all(
        datetime.fromtimestamp(instant.timestamp()) == instant.replace(tzinfo=None)
        for instant in _PROBE_INSTANTS
    )


def verify_utc_driver() -> None:
    if not driver_is_utc():
        raise TimestampContextError("Spark driver local timezone is not verified UTC")


def spark_value_to_utc(value: object) -> object:
    """Convert one collected Spark value without changing its instant.

    Call only after :func:`verify_utc_context` has succeeded: the naive branch
    is valid only because the driver's local wall clock was shown to be UTC.
    """
    if not isinstance(value, datetime):
        return value
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _is_utc_zone(value: object) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    zone = value.strip()
    if zone in _ZERO_ALIASES:
        return True
    match = _OFFSET_PATTERN.fullmatch(zone)
    if match is not None:
        _, hours, minutes, seconds = match.groups()
        return all(int(part) == 0 for part in (hours, minutes or "0", seconds or "0"))
    try:
        tz = ZoneInfo(zone)
    except (ZoneInfoNotFoundError, ValueError):
        return False
    return all(
        instant.astimezone(tz).utcoffset() == timedelta(0)
        for instant in _PROBE_INSTANTS
    )
