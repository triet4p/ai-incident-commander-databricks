"""Assemble the frozen 96-case fleet evaluation set from generated records.

Every case is derived from the generated fleet batch plus the private
incident/trap label derivations; nothing is authored from a baseline result
and no case points at evidence that does not resolve in the batch. The
per-incident source-correction deliveries are part of the record universe
for the late-source trap (they are generated records of the same batch,
available at C1 + 30 minutes). Selection is deterministic: fixed trap
quotas, fixed incident/family splits, preference-ordered candidate pools,
and finders that raise instead of emitting an unscorable case.
"""

from __future__ import annotations


from .fleet_case_context import (
    _Ctx,
    _as_key,
    _is_current,
    _key,
    _with_reason,
)
from .fleet_case_documents import _intro_span, build_retrieval_case, mixed_document_span
from .fleet_cases import (
    MIXED_GROUP_ALLOCATION,
    TRAP_QUOTAS,
    build_freeze,
    family_id,
    incident_split,
)
from .fleet_corpus import (
    AVAILABLE_NOT_EFFECTIVE,
    EFFECTIVE_NOT_AVAILABLE,
    fleet_document_leg,
)
from .fleet_corpus import FLEET_CORPUS_TOPICS
from .fleet_scenario import (
    FLEET_DEPENDENCIES,
    fleet_affected_service_id,
    fleet_incident_group,
    fleet_incident_timing,
    fleet_missing_condition,
    fleet_unrelated_service_id,
)
from .fleet_telemetry import fleet_gap_window, payload_timestamp
from .models import SourceRecord, SyntheticDataset
from .serialization import format_utc

_GROUPS = ("sufficient", "insufficient", "noisy_resolvable")


def _related_service(ctx: _Ctx, index: int) -> str:
    affected = fleet_affected_service_id(index)
    unrelated = fleet_unrelated_service_id(index)
    candidates = [dep for caller, dep in FLEET_DEPENDENCIES if caller == affected]
    candidates += [caller for caller, dep in FLEET_DEPENDENCIES if dep == affected]
    for candidate in candidates:
        if candidate != unrelated:
            return candidate
    raise LookupError(f"no related service for incident {index}")  # pragma: no cover


def _special_document(ctx: _Ctx, service_id: str, cutoff: datetime):
    """Return (record, reason) of a special revision excluded at cutoff."""
    for direction, reason in (
        (EFFECTIVE_NOT_AVAILABLE, "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"),
        (AVAILABLE_NOT_EFFECTIVE, "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF"),
    ):
        try:
            record = fleet_document_leg(
                ctx.dataset.records,
                service_id=service_id,
                cutoff_utc=cutoff,
                direction=direction,
            )
        except ValueError:
            continue
        return record, reason
    raise LookupError(f"no special document leg for {service_id} at cutoff")

def _expired_document(ctx: _Ctx, service_id: str, cutoff: datetime) -> SourceRecord:
    """Return an expired older revision of a multi-revision document."""
    by_document: dict[str, list[SourceRecord]] = {}
    for record in ctx.documents:
        if record.payload["service_id"] == service_id:
            by_document.setdefault(str(record.payload["document_id"]), []).append(record)
    for document_id in sorted(by_document):
        revisions = sorted(by_document[document_id], key=lambda r: int(str(r.payload["document_version"])))
        for record in revisions[:-1]:
            if record.source_available_at_utc <= cutoff and not _is_current(record, cutoff):
                return record
    raise LookupError(f"no expired revision for {service_id} at cutoff")


def _structured_leg(
    ctx: _Ctx, trap: str, group: str, index: int
) -> dict[str, object]:
    """Return required/distractor observation keys for one structured case."""
    timing = fleet_incident_timing(index)
    cutoff = timing.primary_cutoff_utc
    affected = fleet_affected_service_id(index)
    required: list[dict[str, object]] = []
    distractors: list[dict[str, object]] = []
    scope_extra: dict[str, object] = {}
    counter: dict[str, object] = {
        "source_name": "metric_sample",
        "service_id": affected,
        "window": [format_utc(timing.window_start_utc), format_utc(timing.window_end_utc)],
        "order_by": "event_time_utc",
        "limit": 50,
        "offset": 0,
    }

    def noisy(entry: dict[str, object]) -> None:
        if group == "noisy_resolvable":
            distractors.append(entry)

    def insuff(entry: dict[str, object]) -> None:
        if group == "insufficient":
            distractors.append(entry)

    if trap == "S1":
        sample = ctx.first_metric(index, affected, "dependency_latency_ms", available_by=cutoff)
        if sample.payload.get("measurement_unit") != "s":
            raise LookupError(f"incident {index} dependency latency is not seconds-sourced")
        required = [_key(sample)]
        other = "payment-provider-sim" if affected == "payments-adapter" else "payments-adapter"
        twin = ctx.first_metric(index, other, "dependency_latency_ms", available_by=cutoff)
        noisy(_with_reason(_key(twin), "SERVICE_OUT_OF_SCOPE"))
        counter.update({"source_name": "metric_sample", "metric_name": "dependency_latency_ms"})
    elif trap == "S2":
        chosen = None
        for slot in range(18):
            record = ctx.log(index, slot)
            if (
                record.payload["service_id"] == affected
                and "+07" in str(record.payload["event_time_utc"])
                and record.source_available_at_utc <= cutoff
            ):
                chosen = record
                break
        if chosen is None:
            raise LookupError(f"incident {index} has no +07:00 affected log")
        required = [_key(chosen)]
        noisy(ctx.distractor(index, "NO_CORRELATION_ID"))
        insuff(ctx.distractor(index, "MISSING_FOREIGN_REFERENCE"))
        counter.update({"source_name": "log_event"})
    elif trap == "S3":
        if group == "sufficient":
            if timing.secondary_cutoff_utc is None:
                raise LookupError(f"incident {index} has no second cutoff for the pair case")
            pair = ctx.trap_keys(index).get("availability_validity_pair")
            if not isinstance(pair, dict):
                raise LookupError(f"incident {index} has no validity/availability pair")
            cutoff = timing.secondary_cutoff_utc
            required = [
                _as_key(pair["effective_not_available"]),
                _as_key(pair["available_not_effective"]),
            ]
            counter.update({"source_name": "document_version", "limit": 2})
        elif group == "noisy_resolvable":
            required = [ctx.required(index, "deployment")]
            try:
                special, reason = _special_document(ctx, affected, cutoff)
            except LookupError:
                special = _expired_document(ctx, affected, cutoff)
                reason = "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF"
            distractors = [_with_reason(_key(special), reason)]
            counter.update({"source_name": "deployment"})
        else:
            required = [ctx.required(index, "metric_sample")]
            try:
                special, reason = _special_document(ctx, affected, cutoff)
                distractors = [_with_reason(_key(special), reason)]
            except LookupError:
                distractors = [ctx.distractor(index, "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF")]
            counter.update({"source_name": "metric_sample", "metric_name": "latency_ms"})
    elif trap == "S4":
        correction = ctx.corrections[index]
        if group == "sufficient":
            if timing.secondary_cutoff_utc is None:
                raise LookupError(f"incident {index} has no second cutoff for S4")
            cutoff = timing.secondary_cutoff_utc
            required = [_key(correction)]
            counter.update({"source_name": "metric_sample", "metric_name": "latency_ms", "source_version": 2})
        else:
            required = [ctx.required(index, "metric_sample")]
            late = ctx.trap_keys(index).get("late_latency_sample")
            if group == "insufficient" and isinstance(late, dict):
                distractors = [_with_reason(_as_key(late), "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF")]
            else:
                distractors = [_with_reason(_key(correction), "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF")]
            counter.update({"source_name": "metric_sample", "metric_name": "latency_ms"})
    elif trap == "S5":
        retry = ctx.trap_keys(index)["retry_logs"]
        assert isinstance(retry, list) and len(retry) >= 2
        required = [_as_key(retry[0]), _as_key(retry[1])]
        chosen = ctx.required(index, "deployment")  # material sanity anchor
        del chosen
        noisy(ctx.distractor(index, "MISSING_FOREIGN_REFERENCE"))
        insuff(ctx.distractor(index, "MISSING_FOREIGN_REFERENCE"))
        counter.update({"source_name": "log_event"})
    elif trap == "S6":
        gap_start, gap_end = fleet_gap_window(index)
        series = [
            r
            for r in ctx.metric_series(affected, "latency_ms")
            if r.source_available_at_utc <= cutoff
        ]
        before = next(
            (r for r in reversed(series) if payload_timestamp(r.payload, "event_time_utc") < gap_start),
            None,
        )
        after = next(
            (r for r in series if payload_timestamp(r.payload, "event_time_utc") >= gap_end),
            None,
        )
        if before is None or after is None:
            raise LookupError(f"incident {index} gap is not bracketed at cutoff")
        required = [_key(before), _key(after)]
        noisy(ctx.distractor(index, "UNRELATED_DEPLOYMENT"))
        counter.update({"source_name": "metric_sample", "metric_name": "latency_ms"})
    elif trap == "S7":
        firing = ctx.alert_event(index, 5, "FIRING")
        latest = ctx.alert_event(index, 4, "FIRING")
        required = [_key(latest), _key(firing)]
        twin = ctx.alert_event(index, 3, "FIRING")
        noisy(_with_reason(_key(twin), "SERVICE_OUT_OF_SCOPE"))
        insuff(_with_reason(_key(twin), "SERVICE_OUT_OF_SCOPE"))
        counter.update(
            {"source_name": "alert_event", "limit": 5, "offset": 0, "page": "first-5-firing"}
        )
    elif trap == "S8":
        tie = ctx.trap_keys(index)["tie_pair_logs"]
        assert isinstance(tie, list) and len(tie) >= 2
        required = [_as_key(tie[0]), _as_key(tie[1])]
        noisy(ctx.distractor(index, "NO_CORRELATION_ID"))
        insuff(ctx.distractor(index, "MISSING_FOREIGN_REFERENCE"))
        counter.update({"source_name": "log_event", "order_by": "event_time_utc,log_event_id"})
    elif trap == "S9":
        alias, old_service = (
            ("edge", "edge-gateway") if affected == "search-api" else ("pay", "payments-adapter")
        )
        if affected not in ("search-api", "payment-provider-sim"):
            raise LookupError(f"incident {index} affected service has no reused alias")
        try:
            required = [ctx.required(index, "log_event")]
        except LookupError:
            required = [ctx.required(index, "metric_sample")]
        scope_extra = {"alias": {"alias": alias, "resolved_service_id": affected}}
        old = ctx.first_metric(index, old_service, "latency_ms", available_by=cutoff)
        noisy(_with_reason(_key(old), "ALIAS_NOT_EFFECTIVE_AT_CUTOFF"))
        insuff(_with_reason(_key(old), "ALIAS_NOT_EFFECTIVE_AT_CUTOFF"))
        counter.update({"source_name": "log_event", "alias": alias})
    elif trap == "S10":
        required = [ctx.required(index, "deployment")]
        noisy(ctx.distractor(index, "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"))
        insuff(ctx.distractor(index, "UNRELATED_DEPLOYMENT"))
        counter.update({"source_name": "deployment"})
    elif trap == "S11":
        related = _related_service(ctx, index)
        scope_extra = {"service_ids": [affected, related]}
        first = ctx.required(index, "metric_sample")
        second = ctx.first_metric(index, related, "latency_ms", available_by=cutoff)
        required = [first, _key(second)]
        noisy(ctx.distractor(index, "UNRELATED_DEPLOYMENT"))
        counter.update({"source_name": "metric_sample", "metric_name": "latency_ms"})
    elif trap == "S12":
        child, parent = ctx.partial_spans(index)
        if group == "sufficient":
            if timing.secondary_cutoff_utc is None:
                raise LookupError(f"incident {index} has no second cutoff for S12")
            cutoff = timing.secondary_cutoff_utc
            required = [_key(child), _key(parent)]
        else:
            required = [_key(child)]
            distractors = [_with_reason(_key(parent), "TRACE_PARENT_NOT_VISIBLE")]
        counter.update({"source_name": "trace_span"})
    else:  # pragma: no cover - trap vocabulary is closed
        raise ValueError(f"unknown structured trap {trap}")
    if group == "sufficient":
        distractors = []
    return {
        "required": required,
        "distractors": distractors,
        "cutoff": cutoff,
        "scope_extra": scope_extra,
        "counter_query": counter,
    }


def _group_indices(group: str) -> list[int]:
    return [i for i in range(24) if fleet_incident_group(i) == group]


_POOL_PREFERENCE: dict[tuple[str, str], list[int]] = {
    ("S1", "sufficient"): [3, 12],
    ("S1", "insufficient"): [4, 19],
    ("S1", "noisy_resolvable"): [11, 20],
    ("S3", "sufficient"): [0, 3],
    ("S3", "insufficient"): [4, 13, 1, 22, 7, 10, 16, 19],
    ("S3", "noisy_resolvable"): [5, 11, 17, 2, 8, 14, 20, 23],
    ("S4", "sufficient"): [0, 3],
    ("S4", "insufficient"): [1, 16, 22, 10, 7, 13, 19, 4],
    ("S4", "noisy_resolvable"): [8, 17, 2, 5, 11, 14, 20, 23],
    ("S6", "insufficient"): [7, 1, 10, 13, 16, 19, 22, 4],
    ("S9", "sufficient"): [6, 12],
    ("S9", "insufficient"): [22, 4],
    ("S9", "noisy_resolvable"): [14, 20],
    ("S12", "sufficient"): [0, 3],
    ("S12", "insufficient"): [10, 22, 1, 7, 13, 16, 19, 4],
}


def _pool_for(trap: str, group: str) -> list[int]:
    restricted = {
        ("S1", "sufficient"), ("S1", "insufficient"), ("S1", "noisy_resolvable"),
        ("S9", "sufficient"), ("S9", "insufficient"), ("S9", "noisy_resolvable"),
        ("S3", "sufficient"), ("S12", "sufficient"), ("S4", "sufficient"),
    }
    preference = _POOL_PREFERENCE.get((trap, group), [])
    if (trap, group) in restricted:
        return list(preference)
    ordered = [i for i in preference if i in _group_indices(group)]
    ordered += [i for i in _group_indices(group) if i not in ordered]
    return ordered


# --- Assembly -----------------------------------------------------------------

_RETRIEVAL_DEV_ALLOCATION: dict[str, tuple[int, int, int]] = {
    # (dev sufficient, dev insufficient, dev noisy) per retrieval trap.
    # Every trap keeps exactly 2 dev cases; the vectors sum to the mirrored
    # dev retrieval quota (6 sufficient, 5 insufficient, 9 noisy). U6/U9
    # holdout cases come from their second families (sentinel carrier /
    # cross-reference source on the holdout side), and the holdout U9
    # sufficient slot is avoided: its required target span lives in the
    # dev-side payments family, so holdout U9 is insufficient + noisy.
    "U1": (0, 0, 2),
    "U2": (0, 0, 2),
    "U3": (0, 0, 2),
    "U4": (0, 1, 1),
    "U5": (0, 0, 2),
    "U6": (1, 1, 0),
    "U7": (2, 0, 0),
    "U8": (1, 1, 0),
    "U9": (1, 1, 0),
    "U10": (1, 1, 0),
}


def _answerability(group: str) -> str:
    return "INSUFFICIENT_EVIDENCE" if group == "insufficient" else "ANSWERABLE"


def _case_id(track: str, trap: str, seq: int) -> str:
    prefix = {"structured": "st", "retrieval": "re", "mixed": "mx"}[track]
    return f"case-{prefix}-{trap.lower()}-{seq:03d}"


# Per-trap dev counts per (track, group) cell. Solved once from the pool
# side sizes so each side lands on structured 6/5/5 and mixed 4/6/2 while
# every trap keeps its ledger dev total. Values are (mixed, structured)
# dev counts per group, in sufficient/insufficient/noisy order.
STRUCTURED_DEV_ALLOCATION: dict[str, dict[str, tuple[int, int]]] = {
    "S1": {"sufficient": (1, 1), "insufficient": (0, 1), "noisy_resolvable": (0, 0)},
    "S2": {"sufficient": (0, 0), "insufficient": (1, 1), "noisy_resolvable": (0, 1)},
    "S3": {"sufficient": (0, 1), "insufficient": (0, 0), "noisy_resolvable": (0, 2)},
    "S4": {"sufficient": (0, 1), "insufficient": (0, 0), "noisy_resolvable": (0, 1)},
    "S5": {"sufficient": (0, 1), "insufficient": (0, 1), "noisy_resolvable": (0, 1)},
    "S6": {"sufficient": (0, 0), "insufficient": (1, 1), "noisy_resolvable": (0, 0)},
    "S7": {"sufficient": (1, 0), "insufficient": (1, 0), "noisy_resolvable": (0, 0)},
    "S8": {"sufficient": (0, 0), "insufficient": (0, 1), "noisy_resolvable": (1, 0)},
    "S9": {"sufficient": (1, 0), "insufficient": (1, 0), "noisy_resolvable": (0, 0)},
    "S10": {"sufficient": (0, 0), "insufficient": (1, 0), "noisy_resolvable": (1, 0)},
    "S11": {"sufficient": (1, 0), "insufficient": (1, 0), "noisy_resolvable": (0, 0)},
    "S12": {"sufficient": (0, 2), "insufficient": (0, 0), "noisy_resolvable": (0, 0)},
}


def _structured_slots(trap: str) -> list[tuple[str, str]]:
    _total, suff, insuff, noisy, _dev, _hold = TRAP_QUOTAS[trap]
    quotas = {"sufficient": suff, "insufficient": insuff, "noisy_resolvable": noisy}
    slots: list[tuple[str, str]] = []
    for group in _GROUPS:
        mixed_n = MIXED_GROUP_ALLOCATION[trap][group]
        slots += [("mixed", group)] * mixed_n
        slots += [("structured", group)] * (quotas[group] - mixed_n)
    return slots


def _mixed_doc_distractor(ctx: _Ctx, service_id: str, topic: str, cutoff: datetime):
    slots = ctx.family_slots(service_id, topic)
    postmortem = ctx.current(slots.get(3, []), cutoff)
    if postmortem is None:
        raise LookupError("no current postmortem for mixed distractor")
    return {**_intro_span(postmortem), "reason": "ROLE_CONTEXT_ONLY"}


def _build_structured_cases(ctx: _Ctx, seq: int) -> tuple[list[dict[str, object]], int]:
    cases: list[dict[str, object]] = []
    for trap_number in range(1, 13):
        trap = f"S{trap_number}"
        dev_quota = TRAP_QUOTAS[trap][4]
        slots = _structured_slots(trap)
        cache: dict[tuple[str, str, int], object] = {}

        def attempt(track: str, group: str, index: int):
            key = (track, group, index)
            if key in cache:
                return cache[key]
            result = None
            try:
                leg = _structured_leg(ctx, trap, group, index)
                affected = fleet_affected_service_id(index)
                side = incident_split(index)
                topic = FLEET_CORPUS_TOPICS[affected][0 if side == "dev" else 1]
                doc_spans: list[dict[str, object]] = []
                doc_distractors: list[dict[str, object]] = []
                if track == "mixed" and group != "insufficient":
                    doc_spans = [mixed_document_span(ctx, affected, topic, leg["cutoff"])]  # type: ignore[arg-type]
                    if group == "noisy_resolvable":
                        doc_distractors = [_mixed_doc_distractor(ctx, affected, topic, leg["cutoff"])]  # type: ignore[arg-type]
                result = (leg, affected, topic, doc_spans, doc_distractors)
            except LookupError:
                result = None
            cache[key] = result
            return result

        chosen: list[tuple[str, str, int, object]] = []
        allocation = STRUCTURED_DEV_ALLOCATION[trap]

        def cell_target(track: str, group: str) -> int:
            mixed_dev, structured_dev = allocation[group]
            return mixed_dev if track == "mixed" else structured_dev

        def search(
            position: int,
            dev_in_cell: int,
            used: frozenset[int],
        ) -> bool:
            if position == len(slots):
                return True
            track, group = slots[position]
            target = cell_target(track, group)
            if dev_in_cell > target:
                return False
            remaining_in_cell = sum(
                1 for later in slots[position:] if later == (track, group)
            )
            if dev_in_cell + remaining_in_cell < target:
                return False
            pool = [i for i in _pool_for(trap, group) if i not in used]
            wanted = "dev" if dev_in_cell < target else "holdout"
            ordered = [i for i in pool if incident_split(i) == wanted] + [
                i for i in pool if incident_split(i) != wanted
            ]
            for index in ordered:
                built = attempt(track, group, index)
                if built is None:
                    continue
                is_dev = incident_split(index) == "dev"
                next_dev = dev_in_cell + (1 if is_dev else 0)
                if next_dev > target:
                    continue
                at_cell_end = position + 1 == len(slots) or slots[position + 1] != (track, group)
                if at_cell_end and next_dev != target:
                    continue
                chosen.append((track, group, index, built))
                if search(position + 1, 0 if at_cell_end else next_dev, used | {index}):
                    return True
                chosen.pop()
            return False

        if not search(0, 0, frozenset()):
            raise RuntimeError(f"no incident assignment meets trap {trap} dev quota {dev_quota}")
        for track, group, index, built in chosen:
            leg, affected, topic, doc_spans, doc_distractors = built  # type: ignore[misc]
            timing = fleet_incident_timing(index)
            scope_extra = leg["scope_extra"]
            assert isinstance(scope_extra, dict)
            services = scope_extra.get("service_ids") or [affected]
            scope: dict[str, object] = {
                "environment_id": "synthetic-production",
                "service_ids": list(services),  # type: ignore[arg-type]
                "document_kinds": ["RUNBOOK"] if track == "mixed" else [],
                "topics": [topic] if track == "mixed" else [],
            }
            if "alias" in scope_extra:
                scope["alias"] = scope_extra["alias"]
            gap = None
            if group == "insufficient":
                detail = ctx.labels[index]["gap_detail"]
                assert isinstance(detail, dict)
                gap = {
                    "missing_condition": fleet_missing_condition(index),
                    "assertion": detail["assertion"],
                    "verification": detail["missing_evidence"],
                }
            seq += 1
            cases.append(
                {
                    "case_id": _case_id(track, trap, seq),
                    "track": track,
                    "incident_group": group,
                    "answerability": _answerability(group),
                    "primary_trap": trap,
                    "secondary_traps": ["U1"] if doc_distractors else [],
                    "scope": scope,
                    "cutoff_utc": format_utc(leg["cutoff"]),  # type: ignore[arg-type]
                    "window": {
                        "start": format_utc(timing.window_start_utc),
                        "end": format_utc(timing.window_end_utc),
                    },
                    "incident_id": ctx.incident_ids[index],
                    "required_observation_keys": leg["required"],
                    "required_document_spans": doc_spans,
                    "distractor_observation_keys": leg["distractors"],
                    "distractor_document_spans": doc_distractors,
                    "gap": gap,
                    "split": incident_split(index),
                    "split_unit_id": ctx.incident_ids[index],
                    "query": (
                        f"{affected} {topic.replace('-', ' ')} review window"
                        if track == "mixed"
                        else None
                    ),
                    "counter_query": leg["counter_query"],
                    "expected_retrieval_empty": track == "mixed" and group == "insufficient",
                }
            )
    return cases, seq

    return cases, seq


def _build_retrieval_cases(ctx: _Ctx, seq: int) -> tuple[list[dict[str, object]], int]:
    from .fleet_case_documents import _SERVICES

    cases: list[dict[str, object]] = []
    for trap_number in range(1, 11):
        trap = f"U{trap_number}"
        _total, suff, insuff, noisy, _dev, _hold = TRAP_QUOTAS[trap]
        quotas = {"sufficient": suff, "insufficient": insuff, "noisy_resolvable": noisy}
        dev_allocation = dict(zip(_GROUPS, _RETRIEVAL_DEV_ALLOCATION[trap], strict=True))
        used_families: set[tuple[str, str]] = set()
        slots: list[tuple[str, str]] = []
        for group in _GROUPS:
            slots += [(group, "dev")] * dev_allocation[group]
            slots += [(group, "holdout")] * (quotas[group] - dev_allocation[group])
        # Sentinel and cross-reference cases must come from the trap's own
        # carrier/source families: dev topic 0 on the dev side, the
        # second-family instance on the holdout side.
        fixed_families = {
            ("U6", "dev"): ("search-api", "search-index-health"),
            ("U6", "holdout"): ("search-api", "search-query-latency"),
            ("U9", "dev"): ("checkout-api", "checkout-availability"),
            ("U9", "holdout"): ("notification-worker", "notification-queue-backlog"),
        }
        variant_counts: dict[str, int] = {}
        for group, side in slots:
            fixed_family = fixed_families.get((trap, side))
            if fixed_family is not None:
                candidates = [fixed_family]
            else:
                topic_index = 0 if side == "dev" else 1
                candidates = [
                    (service_id, FLEET_CORPUS_TOPICS[service_id][topic_index])
                    for service_id in _SERVICES
                    if (service_id, FLEET_CORPUS_TOPICS[service_id][topic_index])
                    not in used_families
                ]
                if trap == "U10" and side == "holdout":
                    # The first holdout near-metric case must use the
                    # second-family definitions instance.
                    second = ("inventory-service", "inventory-reservation")
                    if second not in used_families:
                        candidates = [second] + [
                            c for c in candidates if c != second
                        ]
            built = None
            for service_id, topic in candidates:
                try:
                    variant = variant_counts.get(group, 0)
                    parts = build_retrieval_case(ctx, trap, group, service_id, topic, variant)
                except LookupError:
                    continue
                built = (service_id, topic, parts)
                break
            if built is None:
                raise RuntimeError(f"no candidate family for {trap}/{group}/{side}")
            service_id, topic, parts = built
            variant_counts[group] = variant_counts.get(group, 0) + 1
            used_families.add((service_id, topic))
            index, cutoff = parts["cutoff_ref"]  # type: ignore[misc]
            timing = fleet_incident_timing(index)
            services = [service_id]
            topics = list(parts.get("topics_override") or [topic])
            if parts.get("second_service") is not None:
                services.append(str(parts["second_service"]))
                topics.append(str(parts["second_topic"]))
            seq += 1
            cases.append(
                {
                    "case_id": _case_id("retrieval", trap, seq),
                    "track": "retrieval",
                    "incident_group": group,
                    "answerability": _answerability(group),
                    "primary_trap": trap,
                    "secondary_traps": [],
                    "scope": {
                        "environment_id": "synthetic-production",
                        "service_ids": services,
                        "document_kinds": list(parts["kinds"]),  # type: ignore[arg-type]
                        "topics": topics,
                    },
                    "cutoff_utc": format_utc(cutoff),
                    "window": {
                        "start": format_utc(timing.window_start_utc),
                        "end": format_utc(timing.window_end_utc),
                    },
                    "incident_id": None,
                    "required_observation_keys": [],
                    "required_document_spans": parts["required_spans"],
                    "distractor_observation_keys": [],
                    "distractor_document_spans": parts["distractor_spans"],
                    "gap": parts["gap"],
                    "split": side,
                    "split_unit_id": family_id(service_id, topic),
                    "query": parts["query"],
                    "counter_query": None,
                    "expected_retrieval_empty": group == "insufficient",
                }
            )
    return cases, seq


def build_fleet_cases(
    dataset: SyntheticDataset,
) -> tuple[list[dict[str, object]], dict[str, object]]:
    """Build the frozen 96-case set and freeze manifest for one batch."""
    ctx = _Ctx(dataset)
    structured, seq = _build_structured_cases(ctx, 0)
    retrieval, _seq = _build_retrieval_cases(ctx, seq)
    cases = structured + retrieval
    freeze = build_freeze(dataset, cases)
    return cases, freeze


def _report(cases: list[dict[str, object]], freeze: dict[str, object]) -> dict[str, object]:
    """Body-free validation report: counts and identities only."""
    from collections import Counter as _Counter

    trap_sums = {
        str(trap): sum(1 for case in cases if case["primary_trap"] == trap)
        for trap in sorted({str(case["primary_trap"]) for case in cases})
    }
    return {
        "schema": "fleet-case-report/v1",
        "case_count": len(cases),
        "track_group": {
            f"{track}/{group}": count
            for (track, group), count in sorted(
                _Counter((str(c["track"]), str(c["incident_group"])) for c in cases).items()
            )
        },
        "trap_sums": trap_sums,
        "split_counts": dict(sorted(_Counter(str(c["split"]) for c in cases).items())),
        "required_observation_keys": sum(
            len(case["required_observation_keys"]) for case in cases  # type: ignore[arg-type]
        ),
        "required_document_spans": sum(
            len(case["required_document_spans"]) for case in cases  # type: ignore[arg-type]
        ),
        "distractor_observation_keys": sum(
            len(case["distractor_observation_keys"]) for case in cases  # type: ignore[arg-type]
        ),
        "distractor_document_spans": sum(
            len(case["distractor_document_spans"]) for case in cases  # type: ignore[arg-type]
        ),
        "freeze": {
            "freeze_id": freeze["freeze_id"],
            "batch_id": freeze["batch_id"],
            "manifest_version": freeze["manifest_version"],
            "snapshot_sha256": freeze["snapshot_sha256"],
            "case_set_sha256": freeze["case_set_sha256"],
            "chunk_config": freeze["chunk_config"],
            "corpus_counts": freeze["corpus_counts"],
            "k": freeze["k"],
            "calibration_executed": freeze["calibration_executed"],
        },
        "validation": "PASS",
    }


def main(argv: list[str] | None = None) -> int:
    """Build, validate, and write the private case set plus freeze/report."""
    import argparse
    import json
    from pathlib import Path as _Path

    from .config import GeneratorConfig
    from .fleet_case_validation import validate_fleet_cases
    from .generator import generate_dataset

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases-out", required=True)
    parser.add_argument("--freeze-out", required=True)
    parser.add_argument("--report-json", required=True)
    parser.add_argument("--report-md", required=True)
    args = parser.parse_args(argv)

    dataset = generate_dataset(GeneratorConfig(scenario="fleet-v2"))
    cases, freeze = build_fleet_cases(dataset)
    validate_fleet_cases(cases, freeze, dataset)
    report = _report(cases, freeze)
    for path_text, payload in (
        (args.cases_out, {"schema": "fleet-evaluation-cases/v1", "cases": cases}),
        (args.freeze_out, freeze),
        (args.report_json, report),
    ):
        path = _Path(path_text)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
    md_path = _Path(args.report_md)
    md_path.parent.mkdir(parents=True, exist_ok=True)
    md_path.write_text(
        "# Fleet evaluation case-set report (body-free)\n\n"
        f"- cases: {report['case_count']}\n"
        f"- freeze_id: `{freeze['freeze_id']}`\n"
        f"- batch_id: `{freeze['batch_id']}`\n"
        f"- manifest_version: `{freeze['manifest_version']}`\n"
        f"- snapshot_sha256: `{freeze['snapshot_sha256']}`\n"
        f"- case_set_sha256: `{freeze['case_set_sha256']}`\n"
        f"- corpus counts: {freeze['corpus_counts']}\n"
        f"- validation: PASS (no baseline/calibration run)\n",
        encoding="utf-8",
    )
    print(f"wrote {len(cases)} cases; freeze_id={freeze['freeze_id']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
