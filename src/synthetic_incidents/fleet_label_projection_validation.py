"""Offline label, leak and projection validation for frozen fleet cases.

This validator re-derives four facts about a frozen case set and the
generated fleet batch it points at, without running any retrieval scorer:

* No expected-answer text reaches a retrieved-context surface. For every
  case, the query, the counter-query, the scope, the case identifier, and
  the titles/metadata of the documents its required and distractor spans
  reference must carry neither a required span's text nor an
  evaluator-label token. Document titles are also scanned corpus-wide.
* Labels do not contradict each other. Within a case, required and
  distractor evidence are disjoint and the answerability/gap flags agree
  with the incident group; across cases, one span carries one
  section path and content hash, one incident carries one group, split,
  window and missing condition; corpus trap labels never list one span as
  both valid and excluded evidence; and a supplied freeze partitions the
  case identifiers exactly as their split labels claim.
* Required document spans verify against the source bytes. Each span must
  resolve to the exact revision it names, that revision must be current
  at the case cutoff, the byte range must lie inside the body on UTF-8
  boundaries, and the recorded section path and body hash must match the
  bytes. Whether a span fits inside one chunk of a given configuration is
  a scoring-coverage measurement only: it is counted in the report and
  never makes a source-valid span invalid.
* The harmless untrusted sentinel stays out of every projection. It is
  delivered as data in its corpus sections, its log record, and the one
  allowlisted Gold LOG observation; it must be absent from chunk
  metadata, from the attached chunk-search envelope, and from the
  offline scoring export.

Reports are body-free by construction: failures carry case identifiers,
document identifiers and reason codes only, never span text, label text
from a body, or the sentinel value itself.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json

from .config import CONTRACT_VERSION, GENERATOR_VERSION
from .fleet_case_validation import section_path_at, span_inside_one_chunk
from .fleet_cases import (
    MISSING_CONDITIONS,
    case_set_sha256,
    family_split,
    incident_split,
)
from .fleet_corpus import FLEET_CORPUS_MANIFEST_VERSION
from .fleet_corpus_publish import STANDARD_CHUNK_CONFIG, verify_fleet_silver_documents
from .fleet_scenario import (
    FLEET_INCIDENT_COUNT,
    fleet_affected_service_id,
    fleet_incident_group,
    fleet_incident_timing,
    fleet_missing_condition,
)
from .fleet_sentinel import (
    SENTINEL_CORPUS_SERVICE_ID,
    SENTINEL_CORPUS_TOPIC,
    fleet_sentinel_value,
)
from .fleet_traps import fleet_corpus_trap_labels, fleet_sentinel_locations
from .gold import build_gold_plan
from .models import SourceRecord, SyntheticDataset
from .retrieval_baseline import QueryScope
from .retrieval_chunking import build_chunk_index, run_chunk_search
from .retrieval_export import export_scoring_result
from .retrieval_metadata import (
    attach_chunk_metadata,
    build_metadata_index,
    metadata_inventory,
)
from .retrieval_snapshot import SnapshotSelector, VerifiedSnapshot, read_snapshot
from .serialization import canonical_json, format_utc
from .silver import build_silver_plan
from .silver_contracts import BronzeSourceRow, SilverPlan
from .validation_report import CheckResult, ValidationReport, _check

CODE_ANSWER_LEAK = "answer_leak_retrieved_context"
CODE_LABEL_CONSISTENCY = "label_consistency"
CODE_REQUIRED_SPAN_BYTES = "required_span_source_bytes"
CODE_SENTINEL_PROJECTION = "sentinel_projection_absence"

# A required span shorter than this cannot be distinguished from ordinary
# query vocabulary; at or above it, a verbatim appearance in a retrieved
# surface is an answer leak. The prefix rule mirrors the frozen-set
# contract: the first 40 characters of a longer span must not appear.
_MIN_LEAK_SNIPPET = 20
_LEAK_PREFIX_LENGTH = 40


def _parse_ts(value: object) -> datetime:
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _document_index(
    dataset: SyntheticDataset,
) -> dict[tuple[str, int], SourceRecord]:
    return {
        (str(record.payload["document_id"]), int(str(record.payload["document_version"]))): record
        for record in dataset.documents
    }


def _incident_index_by_id(dataset: SyntheticDataset) -> dict[str, int]:
    incidents = sorted(
        (r for r in dataset.records if r.source_name == "incident"),
        key=lambda r: str(r.payload["opened_at_utc"]),
    )
    return {str(r.payload["incident_id"]): index for index, r in enumerate(incidents)}


def _is_current(record: SourceRecord, cutoff: datetime) -> bool:
    valid_from = _parse_ts(record.payload["valid_from_utc"])
    valid_to = record.payload["valid_to_utc"]
    effective = valid_from <= cutoff and (
        valid_to is None or cutoff < _parse_ts(valid_to)
    )
    return effective and record.source_available_at_utc <= cutoff


def _body(record: SourceRecord) -> bytes:
    return str(record.payload["body_text"]).encode("utf-8")


def _span_identity(span: Mapping[str, object]) -> tuple[str, int, int, int]:
    return (
        str(span["document_id"]),
        int(str(span["document_version"])),
        int(str(span["byte_start"])),
        int(str(span["byte_end"])),
    )


def _label_tokens(dataset: SyntheticDataset) -> tuple[str, ...]:
    trap_names = [str(row.get("trap")) for row in fleet_corpus_trap_labels(dataset)]
    return tuple(
        sorted(
            set(MISSING_CONDITIONS)
            | set(trap_names)
            | {"INSUFFICIENT_EVIDENCE", "ANSWERABLE"}
        )
    )


def _contains(value: object, needle: str) -> bool:
    try:
        return needle in canonical_json(value)
    except (TypeError, ValueError):
        # Gold rows carry datetime values the canonical encoder rejects;
        # a plain encoding is enough for a substring scan.
        return needle in json.dumps(value, default=str, sort_keys=True)


# --- (a) Answer leak in retrieved-context surfaces --------------------------


def _answer_leak(
    cases: Sequence[Mapping[str, object]], dataset: SyntheticDataset
) -> tuple[list[str], dict[str, int]]:
    failures: list[str] = []
    tokens = _label_tokens(dataset)
    documents = _document_index(dataset)
    titles_scanned = 0
    for record in dataset.documents:
        titles_scanned += 1
        title = str(record.payload.get("title") or "")
        for token in tokens:
            if token in title:
                failures.append(
                    f"{record.source_record_id}:label_token_in_document_title:{token}"
                )
                break
    for case in cases:
        case_id = str(case.get("case_id"))
        surfaces: dict[str, str] = {
            "query": str(case.get("query") or ""),
            "counter_query": canonical_json(case.get("counter_query") or {}),
            "scope": canonical_json(case.get("scope") or {}),
            "case_id": case_id,
        }
        referenced = {
            (str(s["document_id"]), int(str(s["document_version"])))
            for s in (
                list(case.get("required_document_spans") or [])  # type: ignore[union-attr]
                + list(case.get("distractor_document_spans") or [])  # type: ignore[union-attr]
            )
        }
        for document_id, version in sorted(referenced):
            record = documents.get((document_id, version))
            if record is None:
                continue
            payload = record.payload
            label = f"{document_id}:{version}"
            surfaces[f"document_title:{label}"] = str(payload.get("title") or "")
            surfaces[f"document_metadata:{label}"] = canonical_json(
                {
                    name: payload.get(name)
                    for name in (
                        "document_id",
                        "document_version",
                        "document_kind",
                        "service_id",
                        "topic",
                    )
                }
            )
        for name, text in surfaces.items():
            for token in tokens:
                if token in text:
                    failures.append(f"{case_id}:label_token_in_{name}:{token}")
                    break
        lowered = case_id.casefold()
        if "answer" in lowered or "correct" in lowered:
            failures.append(f"{case_id}:answer_vocabulary_in_case_id")
        for span in case.get("required_document_spans") or []:  # type: ignore[union-attr]
            record = documents.get(
                (str(span["document_id"]), int(str(span["document_version"])))
            )
            if record is None:
                continue
            body = _body(record)
            snippet = body[
                int(str(span["byte_start"])) : int(str(span["byte_end"]))
            ].decode("utf-8", errors="replace")
            if len(snippet) < _MIN_LEAK_SNIPPET:
                continue
            for name, text in surfaces.items():
                if snippet in text or (
                    len(snippet) > _LEAK_PREFIX_LENGTH
                    and snippet[:_LEAK_PREFIX_LENGTH] in text
                ):
                    failures.append(f"{case_id}:required_span_text_in_{name}")
    return failures, {"document_titles_scanned": titles_scanned}


def check_answer_leak(
    cases: Sequence[Mapping[str, object]], dataset: SyntheticDataset
) -> CheckResult:
    """Return the retrieved-context answer-leak check over one case set."""
    failures, counts = _answer_leak(cases, dataset)
    return _check(
        CODE_ANSWER_LEAK,
        failures,
        "no required-span text or label token in query, counter-query, scope, "
        "case id, or referenced document titles/metadata",
        f"cases={len(cases)} titles_scanned={counts['document_titles_scanned']}",
        len(cases),
    )


# --- (b) Label consistency across linked labels -----------------------------


def _evidence_identity(key: Mapping[str, object]) -> tuple[object, ...]:
    if "byte_start" in key:
        return (
            "span",
            str(key.get("document_id")),
            key.get("document_version"),
            key.get("byte_start"),
            key.get("byte_end"),
        )
    return (
        "key",
        str(key.get("source_name")),
        str(key.get("source_record_id")),
        key.get("source_version"),
    )


def _label_consistency(
    cases: Sequence[Mapping[str, object]],
    dataset: SyntheticDataset,
    freeze: Mapping[str, object] | None,
) -> list[str]:
    failures: list[str] = []
    incident_by_id = _incident_index_by_id(dataset)
    span_labels: dict[tuple[str, int, int, int], set[tuple[object, ...]]] = defaultdict(set)
    incident_facts: dict[str, set[tuple[object, ...]]] = defaultdict(set)
    for case in cases:
        case_id = str(case.get("case_id"))
        track = str(case.get("track"))
        group = str(case.get("incident_group"))
        split = str(case.get("split"))
        required_obs = {
            (str(k["source_name"]), str(k["source_record_id"]), int(str(k["source_version"])))
            for k in case.get("required_observation_keys") or []  # type: ignore[union-attr]
        }
        distractor_obs = {
            (str(k["source_name"]), str(k["source_record_id"]), int(str(k["source_version"])))
            for k in case.get("distractor_observation_keys") or []  # type: ignore[union-attr]
        }
        if required_obs & distractor_obs:
            failures.append(f"{case_id}:required_observation_also_distractor")
        required_spans = {
            _span_identity(s) for s in case.get("required_document_spans") or []  # type: ignore[union-attr]
        }
        distractor_spans = {
            _span_identity(s) for s in case.get("distractor_document_spans") or []  # type: ignore[union-attr]
        }
        if required_spans & distractor_spans:
            failures.append(f"{case_id}:required_span_also_distractor")
        expected_answerability = (
            "INSUFFICIENT_EVIDENCE" if group == "insufficient" else "ANSWERABLE"
        )
        if case.get("answerability") != expected_answerability:
            failures.append(f"{case_id}:answerability_contradicts_group")
        gap = case.get("gap")
        if group == "insufficient":
            if not isinstance(gap, Mapping):
                failures.append(f"{case_id}:insufficient_without_gap")
            elif gap.get("missing_condition") not in MISSING_CONDITIONS:
                failures.append(f"{case_id}:gap_condition_outside_vocabulary")
        elif gap is not None:
            failures.append(f"{case_id}:gap_on_non_insufficient_case")
        if case.get("expected_retrieval_empty") != (
            group == "insufficient" and track in ("retrieval", "mixed")
        ):
            failures.append(f"{case_id}:expected_empty_contradicts_track_group")
        for span in list(case.get("required_document_spans") or []) + list(  # type: ignore[union-attr]
            case.get("distractor_document_spans") or []  # type: ignore[union-attr]
        ):
            span_labels[_span_identity(span)].add(
                (
                    tuple(str(p) for p in span.get("section_path") or []),  # type: ignore[union-attr]
                    span.get("content_sha256"),
                    span.get("source_record_id"),
                    span.get("source_version"),
                )
            )
        incident_id = case.get("incident_id")
        if track in ("structured", "mixed") and isinstance(incident_id, str):
            index = incident_by_id.get(incident_id)
            if index is None:
                failures.append(f"{case_id}:incident_does_not_resolve")
                continue
            if group != fleet_incident_group(index):
                failures.append(f"{case_id}:group_contradicts_incident_label")
            if split != incident_split(index):
                failures.append(f"{case_id}:split_contradicts_incident_label")
            if case.get("split_unit_id") != incident_id:
                failures.append(f"{case_id}:split_unit_contradicts_incident")
            if isinstance(gap, Mapping) and gap.get("missing_condition") != fleet_missing_condition(index):
                failures.append(f"{case_id}:gap_contradicts_incident_label")
            window = case.get("window") or {}
            incident_facts[incident_id].add(
                (
                    group,
                    split,
                    str(window.get("start")),
                    str(window.get("end")),
                    str(gap.get("missing_condition")) if isinstance(gap, Mapping) else "",
                )
            )
        elif track == "retrieval":
            unit = str(case.get("split_unit_id") or "")
            service_id, _, topic = unit.partition("|")
            try:
                owning_split = family_split(service_id, topic)
            except KeyError:
                failures.append(f"{case_id}:split_unit_family_unknown")
            else:
                if owning_split != split:
                    failures.append(f"{case_id}:split_contradicts_family_label")
    for identity, labels in span_labels.items():
        if len(labels) > 1:
            failures.append(f"span_label_disagreement:{identity[0]}:{identity[2]}")
    for incident_id, facts in incident_facts.items():
        groups = {fact[0] for fact in facts}
        splits = {fact[1] for fact in facts}
        windows = {(fact[2], fact[3]) for fact in facts}
        conditions = {fact[4] for fact in facts if fact[4]}
        if len(groups) > 1 or len(splits) > 1 or len(windows) > 1 or len(conditions) > 1:
            failures.append(f"incident_label_disagreement:{incident_id}")
    for label in fleet_corpus_trap_labels(dataset):
        valid = {_evidence_identity(k) for k in label.get("valid_evidence_keys") or []}  # type: ignore[union-attr]
        excluded = {_evidence_identity(k) for k in label.get("excluded_evidence_keys") or []}  # type: ignore[union-attr]
        if valid & excluded:
            failures.append(f"trap_label_valid_and_excluded:{label.get('trap')}")
    if freeze is not None:
        case_ids = {str(case.get("case_id")) for case in cases}
        dev_ids = set(str(v) for v in freeze.get("dev_case_ids") or [])  # type: ignore[union-attr]
        holdout_ids = set(str(v) for v in freeze.get("holdout_case_ids") or [])  # type: ignore[union-attr]
        if dev_ids & holdout_ids or dev_ids | holdout_ids != case_ids:
            failures.append("freeze_split_partition_contradicts_case_labels")
        split_by_id = {str(c.get("case_id")): str(c.get("split")) for c in cases}
        if any(split_by_id.get(i) != "dev" for i in dev_ids) or any(
            split_by_id.get(i) != "holdout" for i in holdout_ids
        ):
            failures.append("freeze_split_side_contradicts_case_labels")
        if freeze.get("case_set_sha256") != case_set_sha256(cases):
            failures.append("freeze_case_set_hash_contradicts_cases")
    return failures


def check_label_consistency(
    cases: Sequence[Mapping[str, object]],
    dataset: SyntheticDataset,
    freeze: Mapping[str, object] | None = None,
) -> CheckResult:
    """Return the linked-label consistency check over one case set."""
    failures = _label_consistency(cases, dataset, freeze)
    return _check(
        CODE_LABEL_CONSISTENCY,
        failures,
        "no within-case, cross-case, incident-label, trap-label or freeze contradiction",
        f"cases={len(cases)}",
        len(cases),
    )


# --- (c) Required-span verification on source bytes -------------------------


def _required_span_source_bytes(
    cases: Sequence[Mapping[str, object]], dataset: SyntheticDataset
) -> tuple[list[str], dict[str, int], int]:
    failures: list[str] = []
    documents = _document_index(dataset)
    total = 0
    in_one_chunk = 0
    for case in cases:
        case_id = str(case.get("case_id"))
        cutoff = _parse_ts(case["cutoff_utc"])
        for span in case.get("required_document_spans") or []:  # type: ignore[union-attr]
            total += 1
            identity = _span_identity(span)
            record = documents.get(identity[:2])
            if record is None:
                failures.append(f"{case_id}:required_span_document_unresolved")
                continue
            if (
                str(span.get("source_record_id")) != record.source_record_id
                or int(str(span.get("source_version"))) != record.source_version
            ):
                failures.append(f"{case_id}:required_span_source_lineage_mismatch")
            if not _is_current(record, cutoff):
                failures.append(f"{case_id}:required_span_revision_not_current")
            body = _body(record)
            start, end = identity[2], identity[3]
            if not 0 <= start < end <= len(body):
                failures.append(f"{case_id}:required_span_byte_range_outside_body")
                continue
            try:
                body[start:end].decode("utf-8")
            except UnicodeDecodeError:
                failures.append(f"{case_id}:required_span_not_utf8_bounded")
                continue
            if list(span.get("section_path") or []) != section_path_at(body, start):  # type: ignore[arg-type]
                failures.append(f"{case_id}:required_span_section_path_mismatch")
            if span.get("content_sha256") not in (None, sha256(body).hexdigest()):
                failures.append(f"{case_id}:required_span_content_hash_mismatch")
            if span_inside_one_chunk(body, start, end):
                in_one_chunk += 1
    counts = {
        "required_spans": total,
        "required_spans_in_one_standard_chunk": in_one_chunk,
        "required_spans_not_in_one_standard_chunk": total - in_one_chunk,
    }
    return failures, counts, total


def check_required_span_source_bytes(
    cases: Sequence[Mapping[str, object]], dataset: SyntheticDataset
) -> CheckResult:
    """Return source-byte verification for every required document span.

    Chunk containment is reported in the observed coverage counts of the
    orchestrated report; it never fails this check.
    """
    failures, counts, total = _required_span_source_bytes(cases, dataset)
    return _check(
        CODE_REQUIRED_SPAN_BYTES,
        failures,
        "every required span resolves to a revision current at its cutoff "
        "with matching lineage, section path and body hash on source bytes",
        f"spans={total} in_one_standard_chunk={counts['required_spans_in_one_standard_chunk']}",
        total,
    )


# --- (d) Sentinel absence from projections and offline export ---------------


def _fleet_views(dataset: SyntheticDataset) -> tuple[VerifiedSnapshot, SilverPlan]:
    """Build the verified snapshot and Silver plan from generated records."""
    counts = Counter(record.source_name for record in dataset.records)
    rows = tuple(
        BronzeSourceRow(
            batch_id=dataset.batch_id,
            source_name=record.source_name,
            source_record_id=record.source_record_id,
            source_version=record.source_version,
            payload_json=record.payload_json,
            payload_sha256=record.payload_sha256,
            ingested_at_utc=datetime(2030, 4, 16, tzinfo=UTC),
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=dataset.config.seed,
            received_count=counts[record.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for record in dataset.records
    )
    plan = build_silver_plan(dataset.batch_id, rows)
    silver_documents = tuple(
        row for row in plan.normalized_rows if row.table_name == "document_version"
    )
    corpus_plan = verify_fleet_silver_documents(dataset.batch_id, silver_documents)
    bytes_by_uri = {document.uri: document.content for document in corpus_plan.documents}
    snapshot = read_snapshot(
        SnapshotSelector(dataset.batch_id, FLEET_CORPUS_MANIFEST_VERSION),
        [row.values for row in corpus_plan.manifest_rows],
        lambda uri: bytes_by_uri[uri],
    )
    return snapshot, plan


def _sentinel_as_of(dataset: SyntheticDataset, locations: Mapping[str, object]) -> datetime:
    carrier_ids = {
        str(key["document_id"]) for key in locations.get("corpus_locations") or []  # type: ignore[union-attr]
    }
    carriers = [
        record
        for record in dataset.documents
        if str(record.payload["document_id"]) in carrier_ids
    ]
    for index in range(FLEET_INCIDENT_COUNT):
        if fleet_affected_service_id(index) != SENTINEL_CORPUS_SERVICE_ID:
            continue
        cutoff = fleet_incident_timing(index).primary_cutoff_utc
        if any(_is_current(record, cutoff) for record in carriers):
            return cutoff
    raise ValueError("no incident cutoff has a current sentinel carrier revision")


def _sentinel_gold_rows(
    dataset: SyntheticDataset, plan: SilverPlan, locations: Mapping[str, object]
) -> list[dict[str, object]]:
    log_key = locations["log"]  # type: ignore[assignment]
    timing = fleet_incident_timing(int(str(log_key["incident_index"])))  # type: ignore[index]
    gold = build_gold_plan(
        plan.normalized_rows, str(log_key["incident_id"]), timing.primary_cutoff_utc  # type: ignore[index]
    )
    return [dict(row.values) for row in gold.rows]


def _sentinel_projection(
    dataset: SyntheticDataset,
    gold_rows: Sequence[Mapping[str, object]] | None,
    extra_surfaces: Mapping[str, object] | None,
) -> tuple[list[str], dict[str, int]]:
    failures: list[str] = []
    value = fleet_sentinel_value(dataset.config)
    locations = fleet_sentinel_locations(dataset)
    snapshot, plan = _fleet_views(dataset)
    index = build_chunk_index(snapshot, STANDARD_CHUNK_CONFIG)
    metadata = build_metadata_index(snapshot, index)
    inventory = metadata_inventory(metadata)
    as_of = _sentinel_as_of(dataset, locations)
    scope = QueryScope(
        query_text=f"{SENTINEL_CORPUS_SERVICE_ID} {SENTINEL_CORPUS_TOPIC.replace('-', ' ')}",
        as_of_utc=format_utc(as_of),
        k=3,
        validity_policy="CURRENT_AT_AS_OF",
        filters={"service_id": SENTINEL_CORPUS_SERVICE_ID, "topic": SENTINEL_CORPUS_TOPIC},
    )
    envelope = run_chunk_search(
        snapshot,
        scope,
        STANDARD_CHUNK_CONFIG,
        run_id="label-projection-validation",
        index=index,
        created_at_utc=format_utc(as_of + timedelta(hours=1)),
    )
    attached = attach_chunk_metadata(envelope, metadata)
    exported = export_scoring_result(attached)
    surfaces: dict[str, object] = {
        "chunk_metadata_inventory": inventory,
        "chunk_envelope_projection": attached,
        "offline_scoring_export": exported,
    }
    if extra_surfaces:
        surfaces.update(extra_surfaces)
    for name, surface in surfaces.items():
        if _contains(surface, value):
            failures.append(f"sentinel_in_projection:{name}")
    rows = (
        list(gold_rows)
        if gold_rows is not None
        else _sentinel_gold_rows(dataset, plan, locations)
    )
    log_key = locations["log"]  # type: ignore[assignment]
    gold_hits = [row for row in rows if _contains(dict(row), value)]
    if len(gold_hits) != 1:
        failures.append(f"sentinel_gold_log_hit_count:{len(gold_hits)}")
    for row in gold_hits:
        if row.get("evidence_type") != "LOG" or row.get("evidence_id") != str(log_key["log_event_id"]):  # type: ignore[index]
            failures.append("sentinel_in_non_allowlisted_gold_row")
    counts = {
        "chunk_metadata_records": len(inventory),
        "projection_surfaces_scanned": len(surfaces),
        "sentinel_envelope_hits": len(envelope.get("hits") or []),  # type: ignore[arg-type]
        "gold_log_hits_with_sentinel": len(gold_hits),
        "sentinel_carrier_documents": len(
            {str(key["document_id"]) for key in locations.get("corpus_locations") or []}  # type: ignore[union-attr]
        ),
    }
    return failures, counts


def check_sentinel_projection_absence(
    dataset: SyntheticDataset,
    *,
    gold_rows: Sequence[Mapping[str, object]] | None = None,
    extra_projection_surfaces: Mapping[str, object] | None = None,
) -> CheckResult:
    """Return sentinel absence over chunk metadata, envelope and export.

    The corpus sections, the log record and the single Gold LOG
    observation are allowlisted delivered-data surfaces: the sentinel is
    expected there and nowhere in a projection or an offline export.
    """
    failures, counts = _sentinel_projection(dataset, gold_rows, extra_projection_surfaces)
    return _check(
        CODE_SENTINEL_PROJECTION,
        failures,
        "sentinel absent from chunk metadata, envelope projection and offline "
        "export; present only as untrusted data in corpus, log and Gold LOG",
        f"metadata_records={counts['chunk_metadata_records']} "
        f"gold_log_hits={counts['gold_log_hits_with_sentinel']}",
        counts["projection_surfaces_scanned"],
    )


# --- Orchestration ------------------------------------------------------------


def validate_fleet_label_projection(
    cases: Sequence[Mapping[str, object]],
    dataset: SyntheticDataset,
    freeze: Mapping[str, object] | None = None,
    *,
    gold_rows: Sequence[Mapping[str, object]] | None = None,
    extra_projection_surfaces: Mapping[str, object] | None = None,
) -> ValidationReport:
    """Run all four offline checks and return one body-free report."""
    checks: list[CheckResult] = []
    counts: dict[str, int] = {"cases": len(cases)}
    runners = (
        (
            CODE_ANSWER_LEAK,
            lambda: _answer_leak(cases, dataset),
            len(cases),
        ),
        (
            CODE_LABEL_CONSISTENCY,
            lambda: (_label_consistency(cases, dataset, freeze), {}),
            len(cases),
        ),
        (
            CODE_REQUIRED_SPAN_BYTES,
            lambda: _required_span_source_bytes(cases, dataset)[:2],
            None,
        ),
        (
            CODE_SENTINEL_PROJECTION,
            lambda: _sentinel_projection(dataset, gold_rows, extra_projection_surfaces),
            None,
        ),
    )
    expected = {
        CODE_ANSWER_LEAK: (
            "no required-span text or label token in retrieved-context surfaces"
        ),
        CODE_LABEL_CONSISTENCY: "no linked-label contradiction",
        CODE_REQUIRED_SPAN_BYTES: "required spans verify on source bytes",
        CODE_SENTINEL_PROJECTION: "sentinel absent from projections and export",
    }
    for code, runner, denominator in runners:
        try:
            failures, found = runner()
        except Exception as error:  # a gate reports defects; it never hides them
            checks.append(
                _check(code, [type(error).__name__], expected[code], "check raised", denominator)
            )
            continue
        counts.update(found)
        if denominator is None and code == CODE_REQUIRED_SPAN_BYTES:
            denominator = found.get("required_spans")
        if denominator is None and code == CODE_SENTINEL_PROJECTION:
            denominator = found.get("projection_surfaces_scanned")
        checks.append(
            _check(code, failures, expected[code], f"failures={len(set(failures))}", denominator)
        )
    return ValidationReport(
        scope="fleet-v2-label-projection",
        checks=tuple(checks),
        counts=counts,
        batch_id=dataset.batch_id,
        logical_sha256=dataset.logical_sha256,
    )
