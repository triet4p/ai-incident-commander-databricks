"""Canonical serialization helpers for deterministic fixture content."""

from __future__ import annotations

import json
from datetime import UTC, datetime


def canonical_json(value: object) -> str:
    """Serialize JSON-compatible values without platform-dependent whitespace."""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def format_utc(value: datetime) -> str:
    """Render an aware timestamp in UTC with an explicit ``Z`` offset."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must include a UTC offset")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
