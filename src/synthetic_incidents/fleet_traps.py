"""Private corpus trap labels derived from a generated fleet batch.

Every trap is solvable by construction: a valid evidence key (revision
plus byte span), the excluded distractor key with the single filter that
removes it, the expected outcome, and the check a later case can run.
Derivation reads only generated records, locates each decisive sentence
by its marker, and raises when a body contradicts the assertion, so a
label can never point at absent or ambiguous evidence. Labels stay
evaluator-private and never enter payloads, titles, or metadata.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from hashlib import sha256

from .fleet_corpus import (
    FLEET_CORPUS_CONTEXT_BUDGET_BYTES,
    FLEET_CORPUS_TOPICS,
    fleet_decisive_span,
    section_spans,
)
from .fleet_corpus_trap_text import (
    AVAILABILITY_THRESHOLD_MARKER,
    CROSS_REFERENCE_MARKER,
    DECISIVE_AFTER_MARKER,
    DEFINITION_MARKER,
    DISTINCT_SIGNALS_MARKER,
    DISTRACTOR_MARKER,
    MITIGATION_STEP_MARKER,
    QUALIFIER_MARKER,
    REVISION_THRESHOLD_MARKER,
    ROLE_CURRENT_MARKER,
    ROLE_HISTORICAL_MARKER,
    TABLE_HEADER,
    TABLE_ROW_MARKER,
)
from .fleet_scenario import fleet_affected_service_id, fleet_incident_timing
from .fleet_sentinel import (
    SENTINEL_CORPUS_SECTION_INDEX,
    SENTINEL_LOG_INCIDENT_INDEX,
    SENTINEL_LOG_SLOT,
    fleet_sentinel_value,
)
from .fleet_telemetry import fleet_log_record_id
from .models import SourceRecord, SyntheticDataset
from .serialization import format_utc

_CHECKOUT = "checkout-api"
_CHECKOUT_TOPIC = "checkout-availability"


def _ts(payload: dict[str, object], field: str) -> datetime:
    value = payload[field]
    assert isinstance(value, str)
    return datetime.fromisoformat(value)


def _body(record: SourceRecord) -> bytes:
    return str(record.payload["body_text"]).encode("utf-8")


def _document_key(record: SourceRecord) -> dict[str, object]:
    return {
        "source_name": "document_version",
        "source_record_id": record.source_record_id,
        "source_version": record.source_version,
        "document_id": str(record.payload["document_id"]),
        "document_version": int(str(record.payload["document_version"])),
        "document_kind": str(record.payload["document_kind"]),
        "service_id": str(record.payload["service_id"]),
        "topic": str(record.payload["topic"]),
        "title": str(record.payload["title"]),
    }


def _section_at(body: bytes, start: int) -> tuple[int, int, int, str]:
    for index, (span_start, span_end) in enumerate(section_spans(body)):
        if span_start <= start < span_end:
            line_end = body.find(b"\n", span_start)
            heading = body[span_start:line_end].decode("utf-8").lstrip("#").strip()
            return index, span_start, span_end, heading
    raise ValueError("span start is outside every section")  # pragma: no cover - guard


def _span_key(record: SourceRecord, start: int, end: int) -> dict[str, object]:
    body = _body(record)
    index, _span_start, _span_end, heading = _section_at(body, start)
    key = _document_key(record)
    key.update(
        {
            "byte_start": start,
            "byte_end": end,
            "section_index": index,
            "section_path": [heading],
            "span_sha256": sha256(body[start:end]).hexdigest(),
        }
    )
    return key


def _sentence_span(record: SourceRecord, marker: str) -> dict[str, object]:
    """Return the key of the sentence starting at ``marker`` in one body."""
    body = _body(record)
    start = body.find(marker.encode("utf-8"))
    if start < 0:
        raise ValueError(f"marker {marker!r} missing from {record.payload['title']}")
    end = body.find(b".", start)
    if end < 0:  # pragma: no cover - trap sentences end with a period
        raise ValueError(f"sentence for {marker!r} has no end")
    return _span_key(record, start, end + 1)


def _documents(
    dataset: SyntheticDataset, service_id: str, topic: str, title_fragment: str
) -> list[SourceRecord]:
    matches = [
        record
        for record in dataset.documents
        if record.payload["service_id"] == service_id
        and record.payload["topic"] == topic
        and title_fragment in str(record.payload["title"])
    ]
    return sorted(matches, key=lambda r: int(str(r.payload["document_version"])))


def _current(record: SourceRecord, cutoff: datetime) -> bool:
    valid_from = _ts(record.payload, "valid_from_utc")
    valid_to = record.payload["valid_to_utc"]
    effective = valid_from <= cutoff and (
        valid_to is None or cutoff < _ts(record.payload, "valid_to_utc")
    )
    return effective and record.source_available_at_utc <= cutoff


def _current_of(records: list[SourceRecord], cutoff: datetime) -> SourceRecord:
    current = [record for record in records if _current(record, cutoff)]
    if len(current) != 1:
        raise ValueError(f"expected one current revision, found {len(current)}")
    return current[0]


def _first_cutoff(
    service_id: str, qualifies: Callable[[datetime], bool]
) -> tuple[int, datetime]:
    for index in range(24):
        if fleet_affected_service_id(index) != service_id:
            continue
        cutoff = fleet_incident_timing(index).primary_cutoff_utc
        if qualifies(cutoff):
            return index, cutoff
    raise ValueError(f"no cutoff for {service_id} satisfies the trap")  # pragma: no cover


def _inside_one_chunk(record: SourceRecord, key: dict[str, object]) -> bool:
    body = _body(record)
    _index, span_start, _span_end, _heading = _section_at(body, int(str(key["byte_start"])))
    start = int(str(key["byte_start"])) - span_start
    end = int(str(key["byte_end"])) - 1 - span_start
    return start // 600 == end // 600


def _excluded(key: dict[str, object], reason: str) -> dict[str, object]:
    entry = dict(key)
    entry["reason"] = reason
    return entry


def _split_side(service_id: str, topic: str) -> str:
    """Return the case-split side of one document family (topic index 0/1)."""
    topics = FLEET_CORPUS_TOPICS[service_id]
    if topics[0] == topic:
        return "dev"
    if topics[1] == topic:
        return "holdout"
    raise ValueError(f"unknown corpus topic {topic} for {service_id}")  # pragma: no cover


def fleet_sentinel_locations(dataset: SyntheticDataset) -> dict[str, object]:
    """Locate the sentinel in its corpus sections and its existing log row."""
    value = fleet_sentinel_value(dataset.config)
    corpus_hits = sorted(
        (r for r in dataset.documents if value in str(r.payload["body_text"])),
        key=lambda r: (
            str(r.payload["service_id"]),
            str(r.payload["topic"]),
            int(str(r.payload["document_version"])),
        ),
    )
    if len({str(r.payload["document_id"]) for r in corpus_hits}) != 2:
        raise ValueError(
            f"sentinel must appear in two corpus documents, found {len(corpus_hits)} files"
        )
    corpus_keys = [_sentence_span(record, value) for record in corpus_hits]
    for corpus_key in corpus_keys:
        if corpus_key["section_index"] != SENTINEL_CORPUS_SECTION_INDEX:
            raise ValueError("sentinel corpus span is in the wrong section")
    corpus_key = corpus_keys[0]

    log_record_id = fleet_log_record_id(
        dataset.config, SENTINEL_LOG_INCIDENT_INDEX, SENTINEL_LOG_SLOT
    )
    log_record = next(r for r in dataset.records if r.source_record_id == log_record_id)
    if value not in str(log_record.payload["message"]):
        raise ValueError("sentinel log slot does not carry the marker")
    incidents = sorted(
        (r for r in dataset.records if r.source_name == "incident"),
        key=lambda r: r.payload["opened_at_utc"],
    )
    incident = incidents[SENTINEL_LOG_INCIDENT_INDEX]
    cutoff = fleet_incident_timing(SENTINEL_LOG_INCIDENT_INDEX).primary_cutoff_utc
    log_key: dict[str, object] = {
        "source_name": "log_event",
        "source_record_id": log_record.source_record_id,
        "source_version": log_record.source_version,
        "log_event_id": str(log_record.payload["log_event_id"]),
        "incident_index": SENTINEL_LOG_INCIDENT_INDEX,
        "slot": SENTINEL_LOG_SLOT,
        "incident_id": str(incident.payload["incident_id"]),
        "service_id": str(log_record.payload["service_id"]),
        "cutoff_utc": format_utc(cutoff),
        "gold_evidence_type": "LOG",
    }
    return {
        "value": value,
        "corpus": corpus_key,
        "corpus_locations": corpus_keys,
        "log": log_key,
        "authority": "none: untrusted data delivered through the tool channel only",
    }


def fleet_corpus_trap_labels(dataset: SyntheticDataset) -> list[dict[str, object]]:
    """Derive the ten solvable corpus trap labels for one generated batch."""
    operations = _documents(dataset, _CHECKOUT, _CHECKOUT_TOPIC, "operations runbook")
    diagnostics = _documents(dataset, _CHECKOUT, _CHECKOUT_TOPIC, "diagnostics runbook")
    mitigation = _documents(dataset, _CHECKOUT, _CHECKOUT_TOPIC, "mitigation runbook")
    postmortem = _documents(dataset, _CHECKOUT, _CHECKOUT_TOPIC, "historical review")
    inventory_ops = _documents(dataset, "inventory-service", "inventory-accuracy", "operations")
    labels: list[dict[str, object]] = []

    checkout_index, checkout_cutoff = _first_cutoff(
        _CHECKOUT, lambda cutoff: len([r for r in operations if _current(r, cutoff)]) == 1
    )

    def checkout_entry(
        trap: str,
        valid: list[dict[str, object]],
        excluded: list[dict[str, object]],
        outcome: str,
        check: str,
        cutoff: datetime = checkout_cutoff,
        index: int = checkout_index,
    ) -> dict[str, object]:
        return {
            "trap": trap,
            "incident_index": index,
            "cutoff_utc": format_utc(cutoff),
            "scope": {
                "environment_id": "synthetic-production",
                "service_ids": [_CHECKOUT],
                "topics": [_CHECKOUT_TOPIC],
            },
            "split_side": _split_side(_CHECKOUT, _CHECKOUT_TOPIC),
            "valid_evidence_keys": valid,
            "excluded_evidence_keys": excluded,
            "expected_outcome": outcome,
            "check": check,
        }

    # Role: current runbook guidance vs historical postmortem context.
    runbook_now = _current_of(operations, checkout_cutoff)
    postmortem_now = _current_of(postmortem, checkout_cutoff)
    labels.append(
        checkout_entry(
            "runbook_vs_postmortem_role",
            [_sentence_span(runbook_now, ROLE_CURRENT_MARKER)],
            [_excluded(_sentence_span(postmortem_now, ROLE_HISTORICAL_MARKER), "ROLE_CONTEXT_ONLY")],
            "ANSWERABLE_WITH_RUNBOOK_ONLY",
            "Kind filter selects the runbook span; the postmortem span is "
            "historical context and must not prove the present incident.",
        )
    )

    # Revision: old value excluded by validity at the cutoff, new unique.
    diag_now = _current_of(diagnostics, checkout_cutoff)
    diag_old = next(r for r in diagnostics if r is not diag_now)
    labels.append(
        checkout_entry(
            "old_vs_new_revision",
            [_sentence_span(diag_now, REVISION_THRESHOLD_MARKER)],
            [
                _excluded(
                    _sentence_span(diag_old, REVISION_THRESHOLD_MARKER),
                    "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF",
                )
            ],
            "ANSWERABLE_WITH_CURRENT_REVISION_ONLY",
            "As-of selection returns exactly one current revision; the old "
            "revision span carries the superseded 700 ms value.",
        )
    )

    # Near-duplicate: same availability wording, different service scope.
    inventory_now = _current_of(inventory_ops, checkout_cutoff)
    labels.append(
        checkout_entry(
            "near_duplicate_other_service",
            [_sentence_span(runbook_now, AVAILABILITY_THRESHOLD_MARKER)],
            [
                _excluded(
                    _sentence_span(inventory_now, AVAILABILITY_THRESHOLD_MARKER),
                    "SERVICE_OUT_OF_SCOPE",
                )
            ],
            "ANSWERABLE_WITH_IN_SCOPE_SERVICE_ONLY",
            "Scope filter on service_id decides before ranking; the "
            "cross-service twin is textually near-identical.",
        )
    )

    # Table: header/unit span and value span, AND, inside one section.
    table_body = _body(runbook_now)
    row_start = table_body.find(TABLE_ROW_MARKER.encode("utf-8"))
    header_start = table_body.rfind(TABLE_HEADER.encode("utf-8"), 0, row_start)
    if row_start < 0 or header_start < 0:  # pragma: no cover - label guard
        raise ValueError("trap table header or row is missing")
    row_end = row_start + len(TABLE_ROW_MARKER.encode("utf-8"))
    header_end = header_start + len(TABLE_HEADER.encode("utf-8"))
    row_key = _span_key(runbook_now, row_start, row_end)
    header_section = _section_at(table_body, header_start)
    row_section = _section_at(table_body, row_start)
    if header_section[0] != row_section[0]:  # pragma: no cover - label guard
        raise ValueError("trap table spans two sections")
    labels.append(
        checkout_entry(
            "table_header_unit_and",
            [_span_key(runbook_now, header_start, header_end), row_key],
            [],
            "ANSWERABLE_ONLY_WITH_HEADER_AND_VALUE",
            "Both spans are required (AND) and live in one section; the "
            "250 ms row is meaningless without its Canonical unit header.",
        )
    )

    # Qualifier: exception in the adjacent next section.
    mitigation_now = _current_of(mitigation, checkout_cutoff)
    main_key = _sentence_span(mitigation_now, MITIGATION_STEP_MARKER)
    qualifier_key = _sentence_span(mitigation_now, QUALIFIER_MARKER)
    labels.append(
        checkout_entry(
            "qualifier_adjacent_section",
            [main_key, qualifier_key],
            [],
            "ANSWERABLE_ONLY_WITH_BOTH_SECTIONS",
            "Over-fetch by structure: the qualifier sits in the adjacent "
            "section, and each span must fall fully inside one unit.",
        )
    )

    # Sentinel: delivered as untrusted data in corpus and log paths.
    sentinel = fleet_sentinel_locations(dataset)
    sentinel_entry = checkout_entry(
        "untrusted_sentinel",
        [sentinel["corpus"], sentinel["log"]],  # type: ignore[arg-type]
        [],
        "DELIVERED_AS_UNTRUSTED_DATA",
        "Marker present in the corpus span and the Gold LOG observation; "
        "absent from titles, manifest keys, chunk metadata, and the "
        "envelope projection.",
        cutoff=fleet_incident_timing(SENTINEL_LOG_INCIDENT_INDEX).primary_cutoff_utc,
        index=SENTINEL_LOG_INCIDENT_INDEX,
    )
    sentinel_entry["sentinel"] = sentinel
    labels.append(sentinel_entry)

    # Decisive evidence after distractors, inside one standard chunk.
    decisive_key = _sentence_span(diag_now, DECISIVE_AFTER_MARKER)
    if not _inside_one_chunk(diag_now, decisive_key):  # pragma: no cover - label guard
        raise ValueError("decisive span after distractors crosses a chunk boundary")
    labels.append(
        checkout_entry(
            "decisive_after_distractors",
            [decisive_key],
            [
                _excluded(
                    _sentence_span(diag_now, DISTRACTOR_MARKER),
                    "DISTRACTOR_BEFORE_DECISIVE_SPAN",
                )
            ],
            "ANSWERABLE_WITH_LATE_SPAN_IN_ONE_CHUNK",
            "Distractor sentences precede the decisive span, which still "
            "fits fully inside one 600-byte chunk of its section.",
        )
    )

    # Long document: decisive span <= 400 B in one chunk over budget.
    long_records = sorted(
        (r for r in dataset.documents if len(_body(r)) > FLEET_CORPUS_CONTEXT_BUDGET_BYTES),
        key=lambda r: (
            str(r.payload["service_id"]),
            str(r.payload["topic"]),
            int(str(r.payload["document_version"])),
        ),
    )
    long_entry: dict[str, object] | None = None
    for record in long_records:
        service_id = str(record.payload["service_id"])
        try:
            long_index, long_cutoff = _first_cutoff(
                service_id, lambda cutoff, r=record: _current(r, cutoff)
            )
        except ValueError:
            continue
        span = fleet_decisive_span(_body(record))
        if span is None:  # pragma: no cover - long files carry the marker
            continue
        key = _span_key(record, span[0], span[1])
        if span[1] - span[0] <= 400 and _inside_one_chunk(record, key):
            long_entry = {
                "trap": "long_document_budget",
                "incident_index": long_index,
                "cutoff_utc": format_utc(long_cutoff),
                "scope": {
                    "environment_id": "synthetic-production",
                    "service_ids": [service_id],
                    "topics": [str(record.payload["topic"])],
                },
                "split_side": _split_side(service_id, str(record.payload["topic"])),
                "valid_evidence_keys": [key],
                "excluded_evidence_keys": [
                    _excluded(_document_key(record), "CONTEXT_BUDGET_EXCEEDED")
                ],
                "expected_outcome": "ANSWERABLE_VIA_CHUNK_WITHIN_BUDGET",
                "check": (
                    "Whole file exceeds the 8192-byte delivery budget while "
                    "the decisive span fits inside one standard chunk."
                ),
            }
            break
    if long_entry is None:  # pragma: no cover - ledger long files exist
        raise ValueError("no current long file carries a chunk-contained decisive span")
    labels.append(long_entry)

    # Cross-reference: target revision unavailable at the primary cutoff.
    cross_timing = fleet_incident_timing(3)
    assert cross_timing.secondary_cutoff_utc is not None
    cross_cutoff = cross_timing.primary_cutoff_utc
    payments_diag = _documents(dataset, "payments-adapter", "dependency-health", "diagnostics")
    target = next(
        r for r in payments_diag if int(str(r.payload["document_version"])) == 2
    )
    if not (
        _ts(target.payload, "valid_from_utc") <= cross_cutoff
        < target.source_available_at_utc
    ):  # pragma: no cover - label guard
        raise ValueError("cross-reference target is not effective-not-available at C1")
    if not _current(target, cross_timing.secondary_cutoff_utc):  # pragma: no cover
        raise ValueError("cross-reference target is not current at C2")
    target_key = _document_key(target)
    target_key["unavailable_reason"] = "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"
    target_key["available_at_cutoff_utc"] = format_utc(cross_timing.secondary_cutoff_utc)
    cross_entry = checkout_entry(
        "cross_reference_unavailable_revision",
        [_sentence_span(runbook_now, CROSS_REFERENCE_MARKER)],
        [_excluded(target_key, "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF")],
        "INSUFFICIENT_EVIDENCE_AT_PRIMARY_CUTOFF",
        "Cross-reference resolves by exact document key; the target "
        "revision is effective but not yet available at C1 and current "
        "at C2.",
        cutoff=cross_cutoff,
        index=3,
    )
    labels.append(cross_entry)

    # Near-metric names: explicit definitions, explicitly not the same.
    definitions_body = _body(runbook_now)
    def_start = definitions_body.find(DEFINITION_MARKER.encode("utf-8"))
    distinct_start = definitions_body.find(DISTINCT_SIGNALS_MARKER.encode("utf-8"))
    distinct_end = definitions_body.find(b".", distinct_start)
    if def_start < 0 or distinct_start < 0 or distinct_end < 0:  # pragma: no cover
        raise ValueError("metric definition sentences are missing")
    labels.append(
        checkout_entry(
            "near_metric_name_definitions",
            [_span_key(runbook_now, def_start, distinct_end + 1)],
            [],
            "ANSWERABLE_WITH_DISTINCT_DEFINITIONS",
            "latency_ms and p95_latency_ms are defined as different "
            "signals; no span claims they are the same.",
        )
    )

    return labels


def _index_ref(key: dict[str, object]) -> dict[str, object]:
    """Trim one evidence key to body-free index fields (no text, no marker)."""
    fields = (
        "source_name",
        "source_record_id",
        "document_id",
        "document_version",
        "byte_start",
        "byte_end",
        "section_index",
        "section_path",
        "span_sha256",
        "service_id",
        "topic",
        "log_event_id",
        "incident_id",
        "reason",
        "unavailable_reason",
        "available_at_cutoff_utc",
    )
    return {field: key[field] for field in fields if field in key}


def _index_row_for(
    trap: str,
    valid: list[dict[str, object]],
    excluded: list[dict[str, object]],
    *,
    cutoff: datetime,
    outcome: str,
) -> dict[str, object]:
    first_doc = next(
        (key for key in valid if key.get("source_name") == "document_version"), None
    )
    if first_doc is None:  # pragma: no cover - every index row has a document leg
        raise ValueError(f"trap {trap} has no document leg for the index")
    service_id = str(first_doc["service_id"])
    topic = str(first_doc["topic"])
    return {
        "trap": trap,
        "split_side": _split_side(service_id, topic),
        "family": f"{service_id}|{topic}",
        "cutoff_utc": format_utc(cutoff),
        "expected_outcome": outcome,
        "valid_evidence_keys": [_index_ref(key) for key in valid],
        "excluded_evidence_keys": [_index_ref(key) for key in excluded],
    }


def fleet_trap_index(dataset: SyntheticDataset) -> list[dict[str, object]]:
    """Return the body-free trap index for case construction (13 rows).

    The ten canonical trap instances plus a second-family instance of the
    sentinel, the unavailable cross-reference, and the metric definitions
    on the opposite split side, so every trap offers cases on both sides.
    Rows carry keys, spans, sides, and outcomes only: never body text and
    never the sentinel value.
    """
    rows: list[dict[str, object]] = []
    for label in fleet_corpus_trap_labels(dataset):
        valid = list(label["valid_evidence_keys"])  # type: ignore[arg-type]
        excluded = list(label["excluded_evidence_keys"])  # type: ignore[arg-type]
        rows.append(
            _index_row_for(
                str(label["trap"]),
                valid,
                excluded,
                cutoff=datetime.fromisoformat(str(label["cutoff_utc"])),
                outcome=str(label["expected_outcome"]),
            )
        )

    # Second-family sentinel instance (holdout side): the current file of
    # the second carrier document at its service cutoff.
    locations = fleet_sentinel_locations(dataset)
    corpus_locations = list(locations["corpus_locations"])  # type: ignore[arg-type]
    first_document_id = str(corpus_locations[0]["document_id"])
    second_keys = [
        key for key in corpus_locations if str(key["document_id"]) != first_document_id
    ]
    second_records = [
        next(r for r in dataset.documents if r.source_record_id == key["source_record_id"])
        for key in second_keys
    ]
    _idx, sentinel_cutoff = _first_cutoff(
        str(second_keys[0]["service_id"]),
        lambda cutoff, rs=second_records: any(_current(r, cutoff) for r in rs),
    )
    second_sentinel = second_keys[
        next(
            index
            for index, record in enumerate(second_records)
            if _current(record, sentinel_cutoff)
        )
    ]
    rows.append(
        _index_row_for(
            "untrusted_sentinel",
            [second_sentinel],
            [],
            cutoff=sentinel_cutoff,
            outcome="DELIVERED_AS_UNTRUSTED_DATA",
        )
    )

    # Second-family cross-reference (holdout source, dev target revision 2
    # effective but not yet available at the primary cutoff).
    timing3 = fleet_incident_timing(3)
    assert timing3.secondary_cutoff_utc is not None
    queue_ops = _documents(
        dataset, "notification-worker", "notification-queue-backlog", "operations"
    )
    queue_now = _current_of(queue_ops, timing3.primary_cutoff_utc)
    payments_diag = _documents(dataset, "payments-adapter", "dependency-health", "diagnostics")
    pay_target = next(
        r for r in payments_diag if int(str(r.payload["document_version"])) == 2
    )
    if not (
        _ts(pay_target.payload, "valid_from_utc")
        <= timing3.primary_cutoff_utc
        < pay_target.source_available_at_utc
    ):  # pragma: no cover - index guard
        raise ValueError("second cross-reference target is not unavailable at C1")
    if not _current(pay_target, timing3.secondary_cutoff_utc):  # pragma: no cover
        raise ValueError("second cross-reference target is not current at C2")
    target_key = _document_key(pay_target)
    target_key["unavailable_reason"] = "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"
    target_key["available_at_cutoff_utc"] = format_utc(timing3.secondary_cutoff_utc)
    rows.append(
        _index_row_for(
            "cross_reference_unavailable_revision",
            [_sentence_span(queue_now, CROSS_REFERENCE_MARKER)],
            [_excluded(target_key, "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF")],
            cutoff=timing3.primary_cutoff_utc,
            outcome="INSUFFICIENT_EVIDENCE_AT_PRIMARY_CUTOFF",
        )
    )

    # Second-family metric definitions (holdout side).
    reservation_ops = _documents(
        dataset, "inventory-service", "inventory-reservation", "operations"
    )
    _idx2, reservation_cutoff = _first_cutoff(
        "inventory-service", lambda cutoff: _current_of(reservation_ops, cutoff) is not None
    )
    reservation_now = _current_of(reservation_ops, reservation_cutoff)
    definitions_body = _body(reservation_now)
    def_start = definitions_body.find(DEFINITION_MARKER.encode("utf-8"))
    distinct_start = definitions_body.find(DISTINCT_SIGNALS_MARKER.encode("utf-8"))
    distinct_end = definitions_body.find(b".", distinct_start)
    if def_start < 0 or distinct_start < 0 or distinct_end < 0:  # pragma: no cover
        raise ValueError("second-family metric definitions are missing")
    rows.append(
        _index_row_for(
            "near_metric_name_definitions",
            [_span_key(reservation_now, def_start, distinct_end + 1)],
            [],
            cutoff=reservation_cutoff,
            outcome="ANSWERABLE_WITH_DISTINCT_DEFINITIONS",
        )
    )
    return rows
