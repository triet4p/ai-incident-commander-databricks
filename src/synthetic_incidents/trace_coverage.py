"""Derive trace coverage at a cutoff from Silver-shaped span rows.

Silver already guarantees that a valid span's parent exists in Silver; it
does not record whether that parent is visible at a given cutoff. Coverage
is therefore derived, not stored: a visible span whose parent exists in the
input set but is not yet available at the cutoff is ``PARTIAL``, a span
whose parent is absent from the set is ``ORPHAN`` (such rows are already
quarantined by Silver and are never promoted by this derivation), and a
visible span with a visible parent chain is ``COMPLETE``. A span that is
itself not yet available is reported ``NOT_VISIBLE`` at span level and
makes its trace ``PARTIAL`` at trace level.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

SpanCoverageState = Literal["COMPLETE", "PARTIAL", "ORPHAN", "NOT_VISIBLE"]
TraceCoverageState = Literal["COMPLETE", "PARTIAL", "ORPHAN"]


@dataclass(frozen=True)
class SpanCoverage:
    """Coverage of one span at the requested cutoff."""

    trace_id: str
    span_id: str
    parent_span_id: str | None
    state: SpanCoverageState


@dataclass(frozen=True)
class TraceCoverage:
    """Rolled-up coverage of one trace at the requested cutoff."""

    trace_id: str
    state: TraceCoverageState


@dataclass(frozen=True)
class _SpanFacts:
    parent_span_id: str | None
    source_available_at_utc: datetime


def _span_facts(values: Mapping[str, object]) -> tuple[str, str, _SpanFacts]:
    trace_id = values.get("trace_id")
    span_id = values.get("span_id")
    parent_span_id = values.get("parent_span_id")
    available_at = values.get("source_available_at_utc")
    if not isinstance(trace_id, str) or not trace_id.strip():
        raise ValueError("trace_id must not be empty")
    if not isinstance(span_id, str) or not span_id.strip():
        raise ValueError("span_id must not be empty")
    if parent_span_id is not None and not isinstance(parent_span_id, str):
        raise TypeError("parent_span_id must be a string or None")
    if not isinstance(available_at, datetime):
        raise TypeError("source_available_at_utc must be a datetime")
    if available_at.tzinfo is None or available_at.utcoffset() is None:
        raise ValueError("source_available_at_utc must include a UTC offset")
    return trace_id, span_id, _SpanFacts(parent_span_id, available_at)


def derive_span_coverage(
    spans: Sequence[Mapping[str, object]],
    *,
    cutoff_utc: datetime,
) -> tuple[SpanCoverage, ...]:
    """Label every span ``COMPLETE``, ``PARTIAL``, ``ORPHAN``, or ``NOT_VISIBLE``.

    ``spans`` are Silver-shaped rows (``row.values`` of valid Silver rows, or
    candidate rows under assessment for orphans). Visibility is the existing
    availability rule: ``source_available_at_utc <= cutoff_utc``. ``ORPHAN``
    takes precedence over ``NOT_VISIBLE`` because a missing parent is the
    quarantine reason regardless of availability.
    """
    if cutoff_utc.tzinfo is None or cutoff_utc.utcoffset() is None:
        raise ValueError("cutoff_utc must include a UTC offset")
    facts: dict[tuple[str, str], _SpanFacts] = {}
    for values in spans:
        trace_id, span_id, span_facts = _span_facts(values)
        key = (trace_id, span_id)
        if key in facts:
            raise ValueError(
                f"duplicate span for trace_id={trace_id} span_id={span_id}"
            )
        facts[key] = span_facts

    coverage: list[SpanCoverage] = []
    for (trace_id, span_id), span_facts in facts.items():
        parent_id = span_facts.parent_span_id
        parent = facts.get((trace_id, parent_id)) if parent_id is not None else None
        if parent_id is not None and parent is None:
            state: SpanCoverageState = "ORPHAN"
        elif span_facts.source_available_at_utc > cutoff_utc:
            state = "NOT_VISIBLE"
        elif parent is not None and parent.source_available_at_utc > cutoff_utc:
            state = "PARTIAL"
        else:
            state = "COMPLETE"
        coverage.append(SpanCoverage(trace_id, span_id, parent_id, state))
    return tuple(sorted(coverage, key=lambda item: (item.trace_id, item.span_id)))


def derive_trace_coverage(
    spans: Sequence[Mapping[str, object]],
    *,
    cutoff_utc: datetime,
) -> tuple[TraceCoverage, ...]:
    """Roll span coverage up per trace: ORPHAN, then PARTIAL, else COMPLETE.

    A trace is ``PARTIAL`` when any span is ``PARTIAL`` (visible span with a
    parent present in Silver but not visible at the cutoff) or
    ``NOT_VISIBLE`` (Silver holds a span beyond the cutoff).
    """
    by_trace: dict[str, list[SpanCoverageState]] = {}
    for span_coverage in derive_span_coverage(spans, cutoff_utc=cutoff_utc):
        by_trace.setdefault(span_coverage.trace_id, []).append(span_coverage.state)
    traces: list[TraceCoverage] = []
    for trace_id in sorted(by_trace):
        states = by_trace[trace_id]
        if "ORPHAN" in states:
            state: TraceCoverageState = "ORPHAN"
        elif "PARTIAL" in states or "NOT_VISIBLE" in states:
            state = "PARTIAL"
        else:
            state = "COMPLETE"
        traces.append(TraceCoverage(trace_id, state))
    return tuple(traces)
