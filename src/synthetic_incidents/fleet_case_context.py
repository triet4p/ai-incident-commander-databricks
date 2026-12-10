"""Indexed corpus context and span helpers for fleet evaluation cases.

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

from collections import defaultdict
from datetime import datetime, timedelta
from hashlib import sha256

from .fleet_case_validation import (
    section_path_at,
    section_spans,
    sentence_spans,
    span_inside_one_chunk,
)
from .fleet_labels import fleet_incident_evidence_labels
from .fleet_scenario import (
    FLEET_SERVICES,
    fleet_affected_service_id,
    fleet_incident_timing,
)
from .fleet_telemetry import (
    fleet_correction_deliveries,
    fleet_log_record_id,
    payload_timestamp,
)
from .models import SourceRecord, SyntheticDataset, synthetic_record_id

_GROUPS = ("sufficient", "insufficient", "noisy_resolvable")
_SERVICES = [service_id for service_id, _name in FLEET_SERVICES]


def _key(record: SourceRecord) -> dict[str, object]:
    return {
        "source_name": record.source_name,
        "source_record_id": record.source_record_id,
        "source_version": record.source_version,
    }


def _as_key(entry: object) -> dict[str, object]:
    assert isinstance(entry, dict)
    return {
        "source_name": str(entry["source_name"]),
        "source_record_id": str(entry["source_record_id"]),
        "source_version": int(str(entry["source_version"])),
    }


def _with_reason(key: dict[str, object], reason: str) -> dict[str, object]:
    return {**key, "reason": reason}


class _Ctx:
    """Indexed views over one generated batch, built once per build."""

    def __init__(self, dataset: SyntheticDataset) -> None:
        self.dataset = dataset
        self.labels = fleet_incident_evidence_labels(dataset)
        self.by_source: dict[str, list[SourceRecord]] = defaultdict(list)
        self.by_id: dict[str, SourceRecord] = {}
        for record in dataset.records:
            self.by_source[record.source_name].append(record)
            self.by_id.setdefault(record.source_record_id, record)
        incidents = sorted(
            self.by_source["incident"], key=lambda r: str(r.payload["opened_at_utc"])
        )
        self.incident_ids = [str(r.payload["incident_id"]) for r in incidents]
        self.corrections = {
            index: record
            for index, record in enumerate(fleet_correction_deliveries(dataset))
        }
        self.metrics: dict[tuple[str, str], list[SourceRecord]] = defaultdict(list)
        for record in self.by_source["metric_sample"]:
            self.metrics[
                (str(record.payload["service_id"]), str(record.payload["metric_name"]))
            ].append(record)
        for series in self.metrics.values():
            series.sort(key=lambda r: payload_timestamp(r.payload, "event_time_utc"))
        self.alert_events: dict[tuple[str, str], SourceRecord] = {}
        for record in self.by_source["alert_event"]:
            self.alert_events[
                (str(record.payload["alert_id"]), str(record.payload["state"]))
            ] = record
        self.documents = list(self.by_source["document_version"])
        self._required: list[dict[str, dict[str, object]]] = []
        self._distractor: list[dict[str, dict[str, object]]] = []
        for label in self.labels:
            required: dict[str, dict[str, object]] = {}
            for entry in label["required_evidence_keys"]:  # type: ignore[union-attr]
                required.setdefault(str(entry["source_name"]), entry)  # type: ignore[arg-type]
            self._required.append(required)
            distractors: dict[str, dict[str, object]] = {}
            for entry in label["distractor_evidence_keys"]:  # type: ignore[union-attr]
                distractors.setdefault(str(entry["reason"]), entry)  # type: ignore[arg-type]
            self._distractor.append(distractors)

    def required(self, index: int, source_name: str) -> dict[str, object]:
        entry = self._required[index].get(source_name)
        if entry is None:
            raise LookupError(f"incident {index} has no required {source_name}")
        return _as_key(entry)

    def distractor(self, index: int, reason: str) -> dict[str, object]:
        entry = self._distractor[index].get(reason)
        if entry is None:
            raise LookupError(f"incident {index} has no {reason} distractor")
        return _with_reason(_as_key(entry), reason)

    def trap_keys(self, index: int) -> dict[str, object]:
        result = self.labels[index]["trap_evidence_keys"]
        assert isinstance(result, dict)
        return result

    def log(self, index: int, slot: int) -> SourceRecord:
        return self.by_id[fleet_log_record_id(self.dataset.config, index, slot)]

    def metric_series(self, service_id: str, metric: str) -> list[SourceRecord]:
        return self.metrics.get((service_id, metric), [])

    def first_metric(
        self, index: int, service_id: str, metric: str, *, available_by: datetime
    ) -> SourceRecord:
        timing = fleet_incident_timing(index)
        for record in self.metric_series(service_id, metric):
            moment = payload_timestamp(record.payload, "event_time_utc")
            if timing.window_start_utc <= moment < available_by and (
                record.source_available_at_utc <= available_by
            ):
                return record
        raise LookupError(f"no {metric} sample for {service_id} in incident {index} window")

    def alert_event(self, index: int, slot: int, state: str) -> SourceRecord:
        alert_id = synthetic_record_id(
            self.dataset.config, "alert", f"fleet-incident-{index:02d}|alert-{slot}"
        )
        record = self.alert_events.get((alert_id, state))
        if record is None:
            raise LookupError(f"incident {index} alert slot {slot} {state} missing")
        return record

    def partial_spans(self, index: int) -> tuple[SourceRecord, SourceRecord]:
        """Return (child S3, parent S4) of the incident partial trace."""
        timing = fleet_incident_timing(index)
        trace_id = synthetic_record_id(
            self.dataset.config, "trace", f"fleet-incident-{index:02d}|partial"
        )
        spans = [
            r for r in self.by_source["trace_span"] if r.payload["trace_id"] == trace_id
        ]
        parent = next(
            (
                r
                for r in spans
                if r.source_available_at_utc == timing.primary_cutoff_utc + timedelta(minutes=20)
            ),
            None,
        )
        if parent is None:
            raise LookupError(f"incident {index} partial parent missing")
        child = next(
            (r for r in spans if r.payload["parent_span_id"] == parent.payload["span_id"]),
            None,
        )
        if child is None:
            raise LookupError(f"incident {index} partial child missing")
        return child, parent

    # -- document helpers ------------------------------------------------------
    def family_slots(self, service_id: str, topic: str) -> dict[int, list[SourceRecord]]:
        slots: dict[int, list[SourceRecord]] = defaultdict(list)
        for record in self.documents:
            if record.payload["service_id"] != service_id or record.payload["topic"] != topic:
                continue
            title = str(record.payload["title"])
            if title.endswith("historical review"):
                slot = 3
            elif title.endswith("operations runbook"):
                slot = 0
            elif title.endswith("diagnostics runbook"):
                slot = 1
            elif title.endswith("mitigation runbook"):
                slot = 2
            else:  # pragma: no cover - title taxonomy is closed
                raise ValueError(f"unexpected document title {title}")
            slots[slot].append(record)
        for records in slots.values():
            records.sort(key=lambda r: int(str(r.payload["document_version"])))
        return dict(slots)

    def current(self, records: list[SourceRecord], cutoff: datetime) -> SourceRecord | None:
        matches = [r for r in records if _is_current(r, cutoff)]
        return matches[0] if len(matches) == 1 else None

    def service_incidents(self, service_id: str) -> list[int]:
        return [
            index
            for index in range(24)
            if fleet_affected_service_id(index) == service_id
        ]


def _is_current(record: SourceRecord, cutoff: datetime) -> bool:
    valid_from = _ts(record.payload["valid_from_utc"])
    valid_to = record.payload["valid_to_utc"]
    effective = valid_from <= cutoff and (
        valid_to is None or cutoff < _ts(valid_to)
    )
    return effective and record.source_available_at_utc <= cutoff


def _ts(value: object) -> datetime:
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _body(record: SourceRecord) -> bytes:
    return str(record.payload["body_text"]).encode("utf-8")


def _span_key(record: SourceRecord, start: int, end: int) -> dict[str, object]:
    body = _body(record)
    return {
        "document_id": str(record.payload["document_id"]),
        "document_version": int(str(record.payload["document_version"])),
        "source_name": "document_version",
        "source_record_id": record.source_record_id,
        "source_version": record.source_version,
        "byte_start": start,
        "byte_end": end,
        "section_path": section_path_at(body, start),
        "content_sha256": sha256(body).hexdigest(),
    }


def _find_sentence(
    record: SourceRecord, predicate, *, section_min: int = 0
) -> dict[str, object]:
    body = _body(record)
    for start, end, text in sentence_spans(body):
        if not predicate(text):
            continue
        section_index = _section_index(body, start)
        if section_index < section_min:
            continue
        if span_inside_one_chunk(body, start, end):
            return _span_key(record, start, end)
    raise LookupError("no chunk-contained sentence matches the predicate")


def _section_index(body: bytes, start: int) -> int:
    _spans = section_spans

    for index, (span_start, span_end) in enumerate(_spans(body)):
        if span_start <= start < span_end:
            return index
    return -1


def _first_sentence(record: SourceRecord, *, section: int | None = None) -> dict[str, object]:
    body = _body(record)
    for start, end, _text in sentence_spans(body):
        if section is not None and _section_index(body, start) != section:
            continue
        if span_inside_one_chunk(body, start, end):
            return _span_key(record, start, end)
    raise LookupError("no chunk-contained first sentence")


def _sentences_in_section(record: SourceRecord, section: int) -> list[dict[str, object]]:
    body = _body(record)
    found = []
    for start, end, _text in sentence_spans(body):
        if _section_index(body, start) == section and span_inside_one_chunk(body, start, end):
            found.append(_span_key(record, start, end))
    return found


def _doc_target(record: SourceRecord) -> dict[str, object]:
    return {
        "document_id": str(record.payload["document_id"]),
        "document_version": int(str(record.payload["document_version"])),
        "source_name": "document_version",
        "source_record_id": record.source_record_id,
        "source_version": record.source_version,
    }
