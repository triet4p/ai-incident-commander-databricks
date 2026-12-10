"""Per-trap retrieval-leg builders for fleet evaluation cases.

Each builder derives required/distractor document spans, scope kinds, an
optional gap, and a neutral query from one generated family (or the fixed
sentinel/cross-reference families), raising LookupError when the family
lacks the material instead of emitting an unscorable case.
"""

from __future__ import annotations

from datetime import datetime

from .fleet_case_context import (
    _Ctx,
    _body,
    _doc_target,
    _find_sentence,
    _first_sentence,
    _is_current,
    _section_index,
    _sentences_in_section,
    _span_key,
)
from .fleet_case_validation import span_inside_one_chunk
from .fleet_corpus import FLEET_CORPUS_TOPICS, fleet_decisive_span
from .fleet_corpus_trap_text import (
    CROSS_REFERENCE_MARKER,
    DECISIVE_AFTER_MARKER,
    DISTRACTOR_MARKER,
    MITIGATION_STEP_MARKER,
    QUALIFIER_MARKER,
)
from .fleet_scenario import FLEET_SERVICES, fleet_incident_timing
from .fleet_sentinel import fleet_sentinel_value
from .fleet_telemetry import FLEET_METRIC_UNITS
from .models import SourceRecord
from .serialization import format_utc

_SERVICES = [service_id for service_id, _name in FLEET_SERVICES]


def _intro_span(record: SourceRecord) -> dict[str, object]:
    marker = (
        "This historical review for"
        if record.payload["document_kind"] == "POSTMORTEM"
        else "This runbook guides"
    )
    return _find_sentence(record, lambda text: marker in text)


def _svc_cutoffs(ctx: _Ctx, service_id: str) -> list[tuple[int, datetime]]:
    """(incident index, cutoff) pairs for one service, C1 before C2."""
    pairs: list[tuple[int, datetime]] = []
    for index in ctx.service_incidents(service_id):
        timing = fleet_incident_timing(index)
        pairs.append((index, timing.primary_cutoff_utc))
        if timing.secondary_cutoff_utc is not None:
            pairs.append((index, timing.secondary_cutoff_utc))
    return pairs


def _current_at_any(ctx: _Ctx, records: list[SourceRecord], service_id: str):
    for index, cutoff in _svc_cutoffs(ctx, service_id):
        record = ctx.current(records, cutoff)
        if record is not None:
            return index, cutoff, record
    raise LookupError("no current revision at any service cutoff")




def _kind_gap(target: SourceRecord, *, basis: str = "document_kind_scope") -> dict[str, object]:
    return {
        "missing_condition": "IN_SCOPE_SERVICE_EVIDENCE_ABSENT",
        "assertion": (
            "No in-scope kind evidence exists; the span sits outside the "
            "frozen document_kinds filter, so this leg is expected empty."
        ),
        "verification": {"basis": basis, "target_document": _doc_target(target)},
    }


def _retrieval_parts(
    ctx: _Ctx, trap: str, group: str, service_id: str, topic: str, variant: int = 0
) -> dict[str, object]:
    slots = ctx.family_slots(service_id, topic)
    answerable = group != "insufficient"

    def current_slot(slot: int, cutoff: datetime) -> SourceRecord:
        record = ctx.current(slots[slot], cutoff)
        if record is None:
            raise LookupError(f"slot {slot} has no current revision at cutoff")
        return record

    if trap == "U6":
        # Sentinel variants are distinct cases: suff/insuff use the first
        # search incident cutoff, noisy variant 0 the second (postmortem
        # distractor), noisy variant 1 the third (same-document leading
        # sentence distractor). No two U6 rows share scoring content.
        sentinel = fleet_sentinel_value(ctx.dataset.config)
        svc_indices = ctx.service_incidents(service_id)
        position = {"sufficient": 0, "insufficient": 0}.get(group, 1 + variant)
        index = svc_indices[position]
        cutoff = fleet_incident_timing(index).primary_cutoff_utc
        runbook = current_slot(0, cutoff)
        required = [_find_sentence(runbook, lambda text: sentinel in text)]
        if group == "insufficient":
            return {
                "required_spans": [],
                "distractor_spans": [],
                "kinds": ["POSTMORTEM"],
                "gap": _kind_gap(runbook),
                "cutoff_ref": (index, cutoff),
                "query": f"{service_id} untrusted note delivery review",
            }
        distractors: list[dict[str, object]] = []
        if group == "noisy_resolvable" and variant == 0:
            postmortem = current_slot(3, cutoff)
            distractors = [{**_intro_span(postmortem), "reason": "ROLE_CONTEXT_ONLY"}]
        elif group == "noisy_resolvable":
            leading = _sentences_in_section(runbook, 0)
            if not leading:
                raise LookupError("no leading sentence for U6 variant distractor")
            distractors = [{**leading[0], "reason": "DISTRACTOR_BEFORE_DECISIVE_SPAN"}]
        return {
            "required_spans": required,
            "distractor_spans": distractors,
            "kinds": ["RUNBOOK"],
            "gap": None,
            "cutoff_ref": (index, cutoff),
            "query": f"{service_id} untrusted note delivery review",
        }

    if trap == "U9":
        return _u9_parts(ctx, group, service_id, topic, variant)

    if trap == "U1":
        index, cutoff, runbook = _current_at_any(ctx, slots[0], service_id)
        if answerable:
            distractors = []
            if group == "noisy_resolvable":
                postmortem = current_slot(3, cutoff)
                distractors = [{**_intro_span(postmortem), "reason": "ROLE_CONTEXT_ONLY"}]
            return {
                "required_spans": [_intro_span(runbook)],
                "distractor_spans": distractors,
                "kinds": ["RUNBOOK"],
                "gap": None,
                "cutoff_ref": (index, cutoff),
                "query": f"{service_id} {topic.replace('-', ' ')} present guidance review",
            }
        return {
            "required_spans": [],
            "distractor_spans": [],
            "kinds": ["POSTMORTEM"],
            "gap": _kind_gap(runbook),
            "cutoff_ref": (index, cutoff),
            "query": f"{service_id} {topic.replace('-', ' ')} present guidance review",
        }

    if trap == "U2":
        chosen = None
        for slot in (1, 0, 2):
            records = slots.get(slot, [])
            if len(records) >= 2:
                chosen = records
                break
        if chosen is None:
            raise LookupError(f"family {service_id}/{topic} has no multi-revision document")
        index, cutoff, current = _current_at_any(ctx, chosen, service_id)
        old = chosen[chosen.index(current) - 1] if chosen.index(current) > 0 else chosen[0]
        if _is_current(old, cutoff):
            raise LookupError("old revision is still current at cutoff")
        if not answerable:
            return {
                "required_spans": [],
                "distractor_spans": [],
                "kinds": ["RUNBOOK"],
                "gap": {
                    "missing_condition": "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF",
                    "assertion": (
                        "The era threshold exists only in a revision expired "
                        "before the cutoff; no current revision carries it."
                    ),
                    "verification": {
                        "basis": "document_version_validity",
                        "target_document": _doc_target(old),
                    },
                },
                "cutoff_ref": (index, cutoff),
                "query": f"{service_id} {topic.replace('-', ' ')} revision threshold review",
            }
        distractors = []
        if group == "noisy_resolvable":
            distractors = [
                {**_first_sentence(old, section=0), "reason": "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF"}
            ]
        return {
            "required_spans": [_first_sentence(current, section=0)],
            "distractor_spans": distractors,
            "kinds": ["RUNBOOK"],
            "gap": None,
            "cutoff_ref": (index, cutoff),
            "query": f"{service_id} {topic.replace('-', ' ')} revision threshold review",
        }

    if trap == "U3":
        index, cutoff, runbook = _current_at_any(ctx, slots[0], service_id)
        if not answerable:
            twin_topic = FLEET_CORPUS_TOPICS[_SERVICES[(_SERVICES.index(service_id) + 1) % 8]][0]
            return {
                "required_spans": [],
                "distractor_spans": [],
                "kinds": ["RUNBOOK"],
                "topics_override": [twin_topic],
                "gap": {
                    "missing_condition": "IN_SCOPE_SERVICE_EVIDENCE_ABSENT",
                    "assertion": (
                        "No document for this service under the requested "
                        "topic; twin wording exists only out of scope."
                    ),
                    "verification": {
                        "basis": "service_topic_scope",
                        "service_id": service_id,
                        "topic": twin_topic,
                    },
                },
                "cutoff_ref": (index, cutoff),
                "query": f"{service_id} {twin_topic.replace('-', ' ')} availability review",
            }
        distractors = []
        if group == "noisy_resolvable":
            twin_service = _SERVICES[(_SERVICES.index(service_id) + 1) % 8]
            twin_slots = ctx.family_slots(twin_service, FLEET_CORPUS_TOPICS[twin_service][0])
            twin = current_slot_twin(ctx, twin_slots, cutoff)
            distractors = [{**_intro_span(twin), "reason": "SERVICE_OUT_OF_SCOPE"}]
        return {
            "required_spans": [_intro_span(runbook)],
            "distractor_spans": distractors,
            "kinds": ["RUNBOOK"],
            "gap": None,
            "cutoff_ref": (index, cutoff),
            "query": f"{service_id} {topic.replace('-', ' ')} availability review",
        }

    if trap == "U4":
        table_doc = None
        table_index = table_cutoff = None
        for slot in (0, 1, 2, 3):
            for index, cutoff in _svc_cutoffs(ctx, service_id):
                record = ctx.current(slots.get(slot, []), cutoff)
                if record is not None and "| Signal | Canonical unit |" in str(
                    record.payload["body_text"]
                ):
                    table_doc, table_index, table_cutoff = record, index, cutoff
                    break
            if table_doc is not None:
                break
        if table_doc is None:
            raise LookupError(f"family {service_id}/{topic} has no current table document")
        assert table_index is not None and table_cutoff is not None
        if not answerable:
            postmortem = ctx.current(slots[3], table_cutoff)
            if postmortem is not None and "| Signal | Canonical unit |" in str(
                postmortem.payload["body_text"]
            ):
                raise LookupError("scoped postmortem carries a table")
            return {
                "required_spans": [],
                "distractor_spans": [],
                "kinds": ["POSTMORTEM"],
                "gap": _kind_gap(table_doc),
                "cutoff_ref": (table_index, table_cutoff),
                "query": f"{service_id} {topic.replace('-', ' ')} signal unit table review",
            }
        header, row = _table_spans(table_doc)
        distractors = []
        if group == "noisy_resolvable":
            distractors = [_other_service_table_span(ctx, service_id, topic, table_cutoff)]
        return {
            "required_spans": [header, row],
            "distractor_spans": distractors,
            "kinds": ["RUNBOOK"] if table_doc.payload["document_kind"] == "RUNBOOK" else ["POSTMORTEM"],
            "gap": None,
            "cutoff_ref": (table_index, table_cutoff),
            "query": f"{service_id} {topic.replace('-', ' ')} signal unit table review",
        }

    if trap == "U5":
        index, cutoff, mitigation = _current_at_any(ctx, slots[2], service_id)
        if not answerable:
            return {
                "required_spans": [],
                "distractor_spans": [],
                "kinds": ["POSTMORTEM"],
                "gap": _kind_gap(mitigation),
                "cutoff_ref": (index, cutoff),
                "query": f"{service_id} {topic.replace('-', ' ')} mitigation step review",
            }
        body = _body(mitigation)
        try:
            main = _find_sentence(mitigation, lambda text: MITIGATION_STEP_MARKER in text)
            qualifier = _find_sentence(mitigation, lambda text: QUALIFIER_MARKER in text)
            if _section_index(body, int(str(qualifier["byte_start"]))) != _section_index(
                body, int(str(main["byte_start"]))
            ) + 1:
                raise LookupError("canonical qualifier is not in the adjacent section")
        except LookupError:
            first = _sentences_in_section(mitigation, 1)
            second = _sentences_in_section(mitigation, 2)
            if not first or not second:
                raise LookupError("no adjacent-section sentence pair")
            main, qualifier = first[0], second[0]
        distractors = []
        if group == "noisy_resolvable":
            leading = _sentences_in_section(mitigation, 0)
            if leading:
                distractors = [
                    {**leading[0], "reason": "DISTRACTOR_BEFORE_DECISIVE_SPAN"}
                ]
        return {
            "required_spans": [main, qualifier],
            "distractor_spans": distractors,
            "kinds": ["RUNBOOK"],
            "gap": None,
            "cutoff_ref": (index, cutoff),
            "query": f"{service_id} {topic.replace('-', ' ')} mitigation step review",
        }

    if trap == "U7":
        index, cutoff, diagnostics = _current_at_any(ctx, slots[1], service_id)
        body = _body(diagnostics)
        try:
            decisive = _find_sentence(diagnostics, lambda text: DECISIVE_AFTER_MARKER in text)
            before = _find_sentence(diagnostics, lambda text: DISTRACTOR_MARKER in text)
            if int(str(before["byte_start"])) >= int(str(decisive["byte_start"])):
                raise LookupError("canonical distractor is not before the decisive span")
        except LookupError:
            found = None
            for section in range(1, 8):
                sentences = _sentences_in_section(diagnostics, section)
                if len(sentences) >= 3:
                    found = (sentences[0], sentences[2])
                    break
            if found is None:
                raise LookupError("no section with a decisive span after distractors")
            before, decisive = found
        distractors = (
            [{**before, "reason": "DISTRACTOR_BEFORE_DECISIVE_SPAN"}]
            if group == "noisy_resolvable"
            else []
        )
        return {
            "required_spans": [decisive],
            "distractor_spans": distractors,
            "kinds": ["RUNBOOK"],
            "gap": None,
            "cutoff_ref": (index, cutoff),
            "query": f"{service_id} {topic.replace('-', ' ')} dependency decision review",
        }

    if trap == "U8":
        return _u8_parts(ctx, group, service_id, topic, slots)

    if trap == "U10":
        return _u10_parts(ctx, group, service_id, topic, slots)

    raise ValueError(f"unknown retrieval trap {trap}")  # pragma: no cover


def current_slot_twin(ctx: _Ctx, slots: dict[int, list[SourceRecord]], cutoff: datetime) -> SourceRecord:
    record = ctx.current(slots[0], cutoff)
    if record is None:
        raise LookupError("twin slot has no current revision")
    return record


def _table_spans(record: SourceRecord) -> tuple[dict[str, object], dict[str, object]]:
    body = _body(record)
    header_start = body.find(b"| Signal | Canonical unit |")
    if header_start < 0:
        raise LookupError("table header missing")
    header_end = body.find(b"\n", header_start)
    row_start = body.find(b"\n|", header_end + 1) + 1
    separator_end = body.find(b"\n", row_start)
    row_start = separator_end + 1
    row_end = body.find(b"\n", row_start)
    if row_end < 0:
        row_end = len(body)
    return _span_key(record, header_start, header_end), _span_key(record, row_start, row_end)


def _other_service_table_span(ctx: _Ctx, service_id: str, topic: str, cutoff: datetime) -> dict[str, object]:
    for other in _SERVICES:
        if other == service_id:
            continue
        for other_topic in FLEET_CORPUS_TOPICS[other]:
            for slot in (0, 1, 2):
                records = ctx.family_slots(other, other_topic).get(slot, [])
                record = ctx.current(records, cutoff)
                if record is not None and "| Signal | Canonical unit |" in str(
                    record.payload["body_text"]
                ):
                    header, _row = _table_spans(record)
                    return {**header, "reason": "SERVICE_OUT_OF_SCOPE"}
    raise LookupError("no other-service table distractor")  # pragma: no cover


def _u8_parts(ctx, group, service_id, topic, slots) -> dict[str, object]:
    longs = [
        record
        for records in slots.values()
        for record in records
        if len(_body(record)) > 8192
    ]
    if group == "insufficient":
        for record in longs:
            index, cutoff = _svc_cutoffs(ctx, service_id)[0]
            if not _is_current(record, cutoff):
                return {
                    "required_spans": [],
                    "distractor_spans": [],
                    "kinds": ["RUNBOOK", "POSTMORTEM"],
                    "gap": {
                        "missing_condition": "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF",
                        "assertion": (
                            "The over-budget revision is no longer effective "
                            "at the cutoff; no current revision answers here."
                        ),
                        "verification": {
                            "basis": "document_version_validity",
                            "target_document": _doc_target(record),
                        },
                    },
                    "cutoff_ref": (index, cutoff),
                    "query": f"{service_id} {topic.replace('-', ' ')} dependency decision review",
                }
        # Fall back to a kind-scoped empty leg on a current long document.
        for record in longs:
            index, cutoff, _current = _current_at_any(ctx, [record], service_id)
            other_kind = "POSTMORTEM" if record.payload["document_kind"] == "RUNBOOK" else "RUNBOOK"
            return {
                "required_spans": [],
                "distractor_spans": [],
                "kinds": [other_kind],
                "gap": _kind_gap(record),
                "cutoff_ref": (index, cutoff),
                "query": f"{service_id} {topic.replace('-', ' ')} dependency decision review",
            }
        raise LookupError(f"family {service_id}/{topic} has no long document")  # pragma: no cover
    for record in longs:
        try:
            index, cutoff, _cur = _current_at_any(ctx, [record], service_id)
        except LookupError:
            continue
        span = fleet_decisive_span(_body(record))
        if span is None:
            continue
        key = _span_key(record, span[0], span[1])
        if not span_inside_one_chunk(_body(record), span[0], span[1]):
            continue
        distractors = []
        if group == "noisy_resolvable":
            whole = _span_key(record, 0, len(_body(record)))
            distractors = [{**whole, "reason": "CONTEXT_BUDGET_EXCEEDED"}]
        return {
            "required_spans": [key],
            "distractor_spans": distractors,
            "kinds": [str(record.payload["document_kind"])],
            "gap": None,
            "cutoff_ref": (index, cutoff),
            "query": f"{service_id} {topic.replace('-', ' ')} dependency decision review",
        }
    raise LookupError(f"family {service_id}/{topic} has no current long document")


def _u10_parts(ctx, group, service_id, topic, slots) -> dict[str, object]:
    def two_metric(record: SourceRecord) -> dict[str, object]:
        return _find_sentence(
            record,
            lambda text: sum(name in text for name in FLEET_METRIC_UNITS) >= 2,
            section_min=1,
        )

    chosen = None
    chosen_index = chosen_cutoff = None
    for slot in (0, 1, 2):
        try:
            index, cutoff, record = _current_at_any(ctx, slots.get(slot, []), service_id)
            _span = two_metric(record)
        except LookupError:
            continue
        chosen, chosen_index, chosen_cutoff = record, index, cutoff
        break
    if chosen is None:
        raise LookupError(f"family {service_id}/{topic} has no two-metric definition span")
    assert chosen_index is not None and chosen_cutoff is not None
    if group == "insufficient":
        return {
            "required_spans": [],
            "distractor_spans": [],
            "kinds": ["POSTMORTEM"],
            "gap": _kind_gap(chosen),
            "cutoff_ref": (chosen_index, chosen_cutoff),
            "query": f"{service_id} {topic.replace('-', ' ')} metric definition review",
        }
    distractors = []
    if group == "noisy_resolvable":
        postmortem = ctx.current(slots[3], chosen_cutoff)
        if postmortem is None:
            raise LookupError("no current postmortem for U10 distractor")
        distractors = [{**_intro_span(postmortem), "reason": "ROLE_CONTEXT_ONLY"}]
    return {
        "required_spans": [two_metric(chosen)],
        "distractor_spans": distractors,
        "kinds": ["RUNBOOK"],
        "gap": None,
        "cutoff_ref": (chosen_index, chosen_cutoff),
        "query": f"{service_id} {topic.replace('-', ' ')} metric definition review",
    }


def _u9_parts(
    ctx: _Ctx, group: str, service_id: str, topic: str, variant: int = 0
) -> dict[str, object]:
    # The source family owns the split; both instances cross-reference
    # the same payments diagnostics revision (effective before the
    # primary cutoff, available only at the secondary cutoff).
    timing3 = fleet_incident_timing(3)
    assert timing3.secondary_cutoff_utc is not None
    source_slots = ctx.family_slots(service_id, topic)
    cross_record = ctx.current(source_slots[0], timing3.secondary_cutoff_utc)
    if cross_record is None:
        raise LookupError("cross-reference source runbook is not current at C2")
    cross = _find_sentence(cross_record, lambda text: CROSS_REFERENCE_MARKER in text)
    query = f"{service_id} {topic.replace('-', ' ')} dependency detail review"
    payments_slots = ctx.family_slots("payments-adapter", "dependency-health")
    target = next(
        r for r in payments_slots[1] if int(str(r.payload["document_version"])) == 2
    )
    if group == "insufficient":
        index = 3 if variant == 0 else 1
        cutoff = fleet_incident_timing(index).primary_cutoff_utc
        if _is_current(target, cutoff):
            raise LookupError("cross-reference target is already current at C1")
        return {
            "required_spans": [],
            "distractor_spans": [],
            "kinds": ["RUNBOOK"],
            "gap": {
                "missing_condition": "DOCUMENT_SPAN_NOT_AVAILABLE",
                "assertion": (
                    "Cross-referenced revision effective but not available "
                    "at C1; its span must not be returned at this cutoff."
                ),
                "verification": {
                    "basis": "cross_reference_target_availability",
                    "target_document": _doc_target(target),
                    "target_source_available_at_utc": format_utc(target.source_available_at_utc),
                },
            },
            "cutoff_ref": (index, cutoff),
            "anchor_span": cross,
            "query": query,
            "second_service": "payments-adapter",
            "second_topic": "dependency-health",
        }
    cutoff = timing3.secondary_cutoff_utc
    if not _is_current(target, cutoff):
        raise LookupError("cross-reference target is not current at C2")
    distractors: list[dict[str, object]] = []
    required = [cross]
    if group == "sufficient":
        required.append(_first_sentence(target, section=0))
    else:
        old = payments_slots[1][0]
        distractors = [
            {**_first_sentence(old, section=0), "reason": "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF"}
        ]
    return {
        "required_spans": required,
        "distractor_spans": distractors,
        "kinds": ["RUNBOOK"],
        "gap": None,
        "cutoff_ref": (3, cutoff),
        "query": query,
        "second_service": "payments-adapter",
        "second_topic": "dependency-health",
    }


def build_retrieval_case(
    ctx: _Ctx, trap: str, group: str, service_id: str, topic: str, variant: int = 0
) -> dict[str, object]:
    """Build one retrieval-leg part set for a family, or raise LookupError."""
    parts = _retrieval_parts(ctx, trap, group, service_id, topic, variant)
    if "cutoff_ref" not in parts:
        index, cutoff = _svc_cutoffs(ctx, service_id)[0]
        parts["cutoff_ref"] = (index, cutoff)
    return parts


def mixed_document_span(
    ctx: _Ctx, service_id: str, topic: str, cutoff: datetime
) -> dict[str, object]:
    """Return a current runbook intro span for a mixed case leg."""
    slots = ctx.family_slots(service_id, topic)
    for slot in (0, 2, 1):
        record = ctx.current(slots.get(slot, []), cutoff)
        if record is None:
            continue
        try:
            return _intro_span(record)
        except LookupError:
            try:
                return _first_sentence(record, section=0)
            except LookupError:
                continue
    raise LookupError(f"no current runbook span for {service_id}/{topic} at cutoff")
