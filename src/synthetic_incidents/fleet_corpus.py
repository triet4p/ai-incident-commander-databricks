"""Fleet corpus documents: the unstructured slice of the v2 batch.

Sixty-four documents (six runbooks and two postmortems per service, grouped
into sixteen service/topic families of four) carry 108 revision files on the
existing ``document_version`` schema. Revision intervals for one
``document_id`` never overlap: an older revision ends before the next one
begins. Six runbook revisions also pin the two directions of the
validity/availability distinction at their published cutoffs (effective but
not yet available, and available but not yet effective), together with the
two deferred document legs for the incidents whose missing condition is a
document condition. Bodies are plain operational prose for their service and
topic; later work adds distractors and other traps on top of these texts.
Ground-truth keys for the special revisions are derived from the generated
records by the helpers at the bottom of this module and stay out of payloads.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256

from .config import GeneratorConfig
from .fleet_corpus_text import (
    DIAGNOSTIC_SENTENCES,
    HEADING_PLANS,
    MITIGATION_SENTENCES,
    OPERATIONS_SENTENCES,
    POSTMORTEM_SENTENCES,
)
from .fleet_corpus_trap_text import corpus_trap_sentences, corpus_trap_table
from .fleet_scenario import (
    FLEET_BATCH_START_UTC,
    FLEET_DEPENDENCIES,
    FLEET_SERVICES,
    fleet_incident_timing,
)
from .fleet_telemetry import FLEET_METRIC_UNITS
from .models import SourceRecord, make_source_record, synthetic_record_id
from .serialization import format_utc

# --- Corpus ledger -----------------------------------------------------------

FLEET_CORPUS_MANIFEST_VERSION = "retrieval-corpus-v2"
FLEET_CORPUS_CONTEXT_BUDGET_BYTES = 8_192
FLEET_CORPUS_TOKEN_METHOD = "bytes_div_4_ceil_v1"

FLEET_DOCUMENT_COUNT = 64
FLEET_DOCUMENT_FILE_COUNT = 108
FLEET_SECTION_COUNT = 528
FLEET_CHUNK_COUNT = 888

# Two topic clusters per service; each cluster is one document family.
FLEET_CORPUS_TOPICS: Mapping[str, tuple[str, str]] = {
    "edge-gateway": ("edge-routing", "edge-traffic-protection"),
    "checkout-api": ("checkout-availability", "checkout-order-integrity"),
    "inventory-service": ("inventory-accuracy", "inventory-reservation"),
    "payments-adapter": ("dependency-health", "payment-retry-safety"),
    "payment-provider-sim": ("response-behavior", "timeout-handling"),
    "profile-service": ("profile-read-path", "profile-change-propagation"),
    "search-api": ("search-index-health", "search-query-latency"),
    "notification-worker": ("notification-delivery", "notification-queue-backlog"),
}

# Document slots inside one family: three runbooks and one postmortem.
_SLOT_SUFFIXES: tuple[str, ...] = ("operations", "diagnostics", "mitigation", "historical-review")
_SLOT_KINDS: tuple[str, ...] = ("RUNBOOK", "RUNBOOK", "RUNBOOK", "POSTMORTEM")

# Revision-count patterns, repeated over the kind enumeration. The runbook
# pattern yields 24/16/8 documents with 1/2/3 revisions; the postmortem
# pattern yields 8/4/4. Both patterns are fixed so the ledger counts hold for
# every seed; only body wording varies with the seed.
_RUNBOOK_REVISION_PATTERN: tuple[int, ...] = (1, 2, 1, 2, 1, 3)
_POSTMORTEM_REVISION_PATTERN: tuple[int, ...] = (1, 2, 1, 3)

# Section counts per revision file, repeated over the file enumeration:
# per nine files one 3-section, three 4-section, three 5-section, one
# 6-section, and one 8-section (long) file.
_SECTION_COUNT_PATTERN: tuple[int, ...] = (3, 4, 5, 8, 4, 6, 5, 4, 5)

# Byte classes for one section span (heading through the byte before the next
# heading). Bodies are ASCII, so one character is one byte and the chunk
# count at section/600/overlap 0 is exactly ceil(span_bytes / 600).
_SECTION_CLASS_RANGES: Mapping[str, tuple[int, int]] = {
    "small": (200, 600),
    "medium": (601, 1_200),
    "large": (1_201, 1_800),
}
_SECTION_CLASS_TARGETS: Mapping[str, int] = {"small": 340, "medium": 780, "large": 1_320}
# Medium-section positions before rotation, by section count: the remaining
# sections are small. Rotating keeps the class totals (264 small, 168 medium)
# while varying where the medium sections sit inside a file.
_MEDIUM_POSITIONS: Mapping[int, tuple[int, ...]] = {
    3: (1, 2),
    4: (3,),
    5: (3, 4),
    6: (3, 4, 5),
}

_VALID_FROM_BY_REVISION: Mapping[int, datetime] = {
    1: FLEET_BATCH_START_UTC - timedelta(days=180),
    2: FLEET_BATCH_START_UTC - timedelta(days=60),
    3: FLEET_BATCH_START_UTC - timedelta(days=14),
}

_HEADING_RE = re.compile(rb"(?m)^(#{1,3})[ \t]+([^\r\n]+?)[ \t]*\r?$")
_DECISIVE_MARKER = b"Decision point:"

# Special revisions keyed by (service_id, family_index, slot_index). Each one
# is revision 2 of a two-revision runbook. The incident index names the
# published cutoffs the revision is pinned against.
_EFFECTIVE_NOT_AVAILABLE = "effective_not_available"
_AVAILABLE_NOT_EFFECTIVE = "available_not_effective"
EFFECTIVE_NOT_AVAILABLE = _EFFECTIVE_NOT_AVAILABLE
AVAILABLE_NOT_EFFECTIVE = _AVAILABLE_NOT_EFFECTIVE
_SPECIAL_REVISIONS: Mapping[tuple[str, int, int], tuple[str, int]] = {
    ("edge-gateway", 0, 1): (_EFFECTIVE_NOT_AVAILABLE, 0),
    ("edge-gateway", 1, 0): (_AVAILABLE_NOT_EFFECTIVE, 0),
    ("payments-adapter", 0, 1): (_EFFECTIVE_NOT_AVAILABLE, 3),
    ("payments-adapter", 1, 0): (_AVAILABLE_NOT_EFFECTIVE, 3),
    ("payment-provider-sim", 0, 1): (_AVAILABLE_NOT_EFFECTIVE, 4),
    ("profile-service", 0, 1): (_EFFECTIVE_NOT_AVAILABLE, 13),
}


@dataclass(frozen=True)
class _DocumentSpec:
    """One logical document: identity, family placement, and revision count."""

    slug: str
    service_id: str
    service_name: str
    topic: str
    kind: str
    slot_index: int
    family_index: int
    revision_count: int
    title: str


@dataclass(frozen=True)
class _RevisionTiming:
    """Validity and availability for one revision file."""

    valid_from_utc: datetime
    valid_to_utc: datetime | None
    published_at_utc: datetime
    available_at_utc: datetime


def estimated_tokens(byte_count: int) -> int:
    """Return the pinned token estimate: ``ceil(bytes / 4)``."""
    return -(-byte_count // 4)


def nearest_rank(values: Sequence[int], percentile: float) -> int:
    """Return the nearest-rank percentile of a non-empty byte sample."""
    if not values:
        raise ValueError("nearest-rank percentile needs at least one value")
    ordered = sorted(values)
    rank = math.ceil(percentile * len(ordered))
    return ordered[max(rank, 1) - 1]


def fleet_document_id(config: GeneratorConfig, slug: str) -> str:
    """Return the stable document identity for one corpus slug."""
    return synthetic_record_id(config, "document", slug)


def _document_specs() -> tuple[_DocumentSpec, ...]:
    """Enumerate the 64 corpus documents in fixed service/family/slot order."""
    specs: list[_DocumentSpec] = []
    runbook_index = 0
    postmortem_index = 0
    for service_id, service_name in FLEET_SERVICES:
        for family_index, topic in enumerate(FLEET_CORPUS_TOPICS[service_id]):
            topic_phrase = topic.replace("-", " ")
            for slot_index, suffix in enumerate(_SLOT_SUFFIXES):
                kind = _SLOT_KINDS[slot_index]
                if kind == "RUNBOOK":
                    revision_count = _RUNBOOK_REVISION_PATTERN[
                        runbook_index % len(_RUNBOOK_REVISION_PATTERN)
                    ]
                    runbook_index += 1
                else:
                    revision_count = _POSTMORTEM_REVISION_PATTERN[
                        postmortem_index % len(_POSTMORTEM_REVISION_PATTERN)
                    ]
                    postmortem_index += 1
                slug = f"{service_id}-{topic}-{suffix}"
                if slot_index == 3:
                    title = f"{service_name} {topic_phrase} historical review"
                else:
                    title = f"{service_name} {topic_phrase} {suffix} runbook"
                specs.append(
                    _DocumentSpec(
                        slug=slug,
                        service_id=service_id,
                        service_name=service_name,
                        topic=topic,
                        kind=kind,
                        slot_index=slot_index,
                        family_index=family_index,
                        revision_count=revision_count,
                        title=title,
                    )
                )
    return tuple(specs)


def _revision_timings(spec: _DocumentSpec) -> tuple[_RevisionTiming, ...]:
    """Return non-overlapping validity windows for every revision of a document."""
    timings: list[_RevisionTiming] = []
    special = _SPECIAL_REVISIONS.get((spec.service_id, spec.family_index, spec.slot_index))
    if special is not None and spec.revision_count != 2:  # pragma: no cover - plan guard
        raise ValueError(f"special revision document {spec.slug} must have two revisions")
    for revision in range(1, spec.revision_count + 1):
        valid_from = _VALID_FROM_BY_REVISION[revision]
        published_at = valid_from
        available_at = valid_from
        if special is not None and revision == 2:
            direction, incident_index = special
            timing = fleet_incident_timing(incident_index)
            primary = timing.primary_cutoff_utc
            if direction == _EFFECTIVE_NOT_AVAILABLE:
                # Effective since the day before C1, but the source reaches
                # the snapshot between C1 and C2.
                valid_from = primary - timedelta(days=1)
                available_at = primary + timedelta(minutes=15)
            else:
                # Published the day before C1, effective between C1 and C2.
                available_at = primary - timedelta(days=1)
                valid_from = primary + timedelta(minutes=15)
            published_at = available_at
            if timing.secondary_cutoff_utc is not None and not (
                available_at <= timing.secondary_cutoff_utc
                and valid_from <= timing.secondary_cutoff_utc
            ):  # pragma: no cover - plan guard
                raise ValueError(f"special revision {spec.slug} misses its cutoff pair")
        valid_to: datetime | None = None
        if revision < spec.revision_count:
            if special is not None and revision == 1:
                # The older revision ends shortly before the special one
                # begins, so the two windows never overlap.
                direction, incident_index = special
                primary = fleet_incident_timing(incident_index).primary_cutoff_utc
                next_from = (
                    primary - timedelta(days=1)
                    if direction == _EFFECTIVE_NOT_AVAILABLE
                    else primary + timedelta(minutes=15)
                )
                valid_to = next_from - timedelta(hours=1)
            else:
                valid_to = _VALID_FROM_BY_REVISION[revision + 1] - timedelta(days=1)
        timings.append(
            _RevisionTiming(
                valid_from_utc=valid_from,
                valid_to_utc=valid_to,
                published_at_utc=published_at,
                available_at_utc=available_at,
            )
        )
    return tuple(timings)


def _dependency_label(service_id: str) -> str:
    """Return a dependency a sentence can name for this service."""
    for caller, dependency in FLEET_DEPENDENCIES:
        if caller == service_id:
            return dependency
    for caller, dependency in FLEET_DEPENDENCIES:
        if dependency == service_id:
            return caller
    return "deployment pipeline"  # pragma: no cover - fleet catalog is connected


def _pick(key: str, options: Sequence[str]) -> str:
    """Pick one option deterministically from a stable hash of ``key``."""
    digest = sha256(key.encode("utf-8")).digest()
    return options[int.from_bytes(digest[:8], "big") % len(options)]


def _sentence(
    config: GeneratorConfig,
    spec: _DocumentSpec,
    revision: int,
    section_index: int,
    ordinal: int,
) -> str:
    """Build one operational sentence for a section, seeded by its position."""
    key = (
        f"{config.seed}|{config.scenario}|{spec.slug}|v{revision}"
        f"|s{section_index}|n{ordinal}"
    )
    metric = _pick(key + "|metric", tuple(FLEET_METRIC_UNITS))
    values = {
        "service_id": spec.service_id,
        "service_name": spec.service_name,
        "topic": spec.topic.replace("-", " "),
        "metric": metric,
        "unit": FLEET_METRIC_UNITS[metric],
        "dependency": _dependency_label(spec.service_id),
        "other_metric": _pick(key + "|other", tuple(FLEET_METRIC_UNITS)),
    }
    if spec.kind == "POSTMORTEM":
        templates = POSTMORTEM_SENTENCES
    elif spec.slot_index == 1:
        templates = DIAGNOSTIC_SENTENCES
    elif spec.slot_index == 2:
        templates = MITIGATION_SENTENCES
    else:
        templates = OPERATIONS_SENTENCES
    return _pick(key + "|template", templates).format(**values)



def _section_classes(section_count: int, file_index: int) -> tuple[str, ...]:
    """Return the byte class of every section in one revision file."""
    if section_count == 8:
        return ("large",) * 8
    rotation = file_index % section_count
    medium = {(position + rotation) % section_count for position in _MEDIUM_POSITIONS[section_count]}
    return tuple("medium" if index in medium else "small" for index in range(section_count))


def _table_block(
    config: GeneratorConfig,
    spec: _DocumentSpec,
    revision: int,
    section_index: int,
    *,
    compact: bool,
) -> str:
    """Build a small signal/unit table whose header cannot be lost."""
    key = f"{config.seed}|{config.scenario}|{spec.slug}|v{revision}|s{section_index}|table"
    metrics = tuple(FLEET_METRIC_UNITS)
    first = _pick(key + "|a", metrics)
    second = _pick(key + "|b", metrics)
    rows = [
        f"| {first} | {FLEET_METRIC_UNITS[first]} | Compare like with like in the same window |",
        f"| {second} | {FLEET_METRIC_UNITS[second]} | Keep the dependency reading separate |",
    ]
    if not compact:
        third = _pick(key + "|c", metrics)
        rows.append(f"| {third} | {FLEET_METRIC_UNITS[third]} | Record gaps as gaps, never as zero |")
    return "\n".join(
        [
            "| Signal | Canonical unit | Review note |",
            "| --- | --- | --- |",
            *rows,
        ]
    )


def _code_block(spec: _DocumentSpec, metric: str) -> str:
    """Build a fenced query example for reading one metric series."""
    return "\n".join(
        [
            "```sql",
            "SELECT event_time_utc, measurement_value, measurement_unit",
            "FROM ai_incident_commander.silver_layer.metric_sample",
            f"WHERE service_id = '{spec.service_id}'",
            f"  AND metric_name = '{metric}'",
            "ORDER BY event_time_utc",
            "```",
        ]
    )


def _feature_kind(section_class: str, file_index: int, section_index: int) -> str | None:
    """Place tables and code blocks in a controlled subset of sections."""
    global_index = file_index * 8 + section_index
    if section_class == "large" and section_index % 4 == 0:
        return "code" if (file_index + section_index) % 2 == 0 else "table"
    if section_class == "medium" and section_index % 5 == 2:
        return "table" if (file_index + section_index) % 2 == 0 else "code"
    if section_class == "small" and global_index % 19 == 0:
        return "compact_table"
    return None


def _render_section(
    heading: tuple[int, str],
    sentences: list[str],
    extra_blocks: list[str],
    *,
    leading_block: str | None = None,
) -> str:
    """Render one section span: heading, paragraphs, and optional blocks."""
    paragraphs: list[str] = []
    if leading_block is not None:
        paragraphs.append(leading_block)
    for start in range(0, len(sentences), 2):
        paragraphs.append(" ".join(sentences[start : start + 2]))
    insert_at = 2 if leading_block is not None else 1
    for offset, block in enumerate(extra_blocks):
        paragraphs.insert(min(insert_at + offset, len(paragraphs)), block)
    level, title = heading
    return f"{'#' * level} {title}\n\n" + "\n\n".join(paragraphs) + "\n"


def _build_section(
    config: GeneratorConfig,
    spec: _DocumentSpec,
    revision: int,
    file_index: int,
    section_index: int,
    section_count: int,
    is_long_file: bool,
) -> str:
    """Build one section whose span lands inside its assigned byte class."""
    section_class = _section_classes(section_count, file_index)[section_index]
    low, high = _SECTION_CLASS_RANGES[section_class]
    target = _SECTION_CLASS_TARGETS[section_class]
    level, title_template = HEADING_PLANS[spec.slot_index][section_index]
    heading = (level, title_template.format(title=spec.title))
    feature = _feature_kind(section_class, file_index, section_index)
    metric_key = f"{config.seed}|{config.scenario}|{spec.slug}|v{revision}|s{section_index}|metric"
    featured_metric = _pick(metric_key, tuple(FLEET_METRIC_UNITS))

    extra_blocks: list[str] = []
    trap_table = corpus_trap_table(spec, section_index)
    if trap_table is not None:
        extra_blocks.append(trap_table)
    elif feature == "code":
        extra_blocks.append(_code_block(spec, featured_metric))
    elif feature in {"table", "compact_table"}:
        extra_blocks.append(
            _table_block(
                config, spec, revision, section_index, compact=feature == "compact_table"
            )
        )

    leading_block: str | None = None
    sentences: list[str] = []
    if is_long_file and section_index == 2:
        # The decisive paragraph sits at the top of its section, so it ends
        # well inside the first 600-byte chunk of that section.
        leading_block = (
            "Decision point: when the reviewed signal for "
            f"{spec.service_id} stays elevated across two consecutive checks "
            f"and { _dependency_label(spec.service_id)} shows the same pattern in the same window, "
            "treat the dependency path as the deciding evidence and record both windows before changing traffic."
        )
    if section_index == 0:
        if spec.kind == "POSTMORTEM":
            intro = (
                f"This historical review for {spec.topic.replace('-', ' ')} covers "
                f"{spec.service_name} during an earlier period; revision {revision} "
                "preserves the record as it was kept then."
            )
        else:
            intro = (
                f"This runbook guides the {spec.topic.replace('-', ' ')} review for "
                f"{spec.service_name}; revision {revision} is the text to follow for that review."
            )
        sentences.append(intro)
    trap_sentences = corpus_trap_sentences(spec, revision, section_index, config)
    core_count = 0 if trap_sentences else (1 if feature == "compact_table" else 2)
    ordinal = len(sentences) + core_count

    def next_sentence(start: int) -> tuple[str, int]:
        """Return the next unused sentence for this section and its ordinal."""
        candidate_ordinal = start
        while True:
            candidate = _sentence(config, spec, revision, section_index, candidate_ordinal)
            candidate_ordinal += 1
            if candidate not in sentences:
                return candidate, candidate_ordinal

    while core_count > 0:
        sentence, ordinal = next_sentence(ordinal - core_count)
        sentences.append(sentence)
        core_count -= 1
    sentences.extend(trap_sentences)
    text = _render_section(heading, sentences, extra_blocks, leading_block=leading_block)
    if len(text) > high and trap_table is None and extra_blocks:
        # The feature block (table/code) is optional decoration sized for an
        # average core; when this section's own sentences run long, the block
        # alone can push the span outside its byte class for some seeds.
        # Dropping the block keeps every required trap sentence and lands the
        # span back in class; configurations that fit keep the block, so
        # their output is unchanged.
        extra_blocks = []
        text = _render_section(heading, sentences, extra_blocks, leading_block=leading_block)
    attempt = ordinal
    while len(text) < target:
        candidate, attempt = next_sentence(attempt)
        trial = _render_section(
            heading, [*sentences, candidate], extra_blocks, leading_block=leading_block
        )
        if len(trial) > high:
            if len(text) >= low:
                break
            continue  # pragma: no cover - core text stays below the class ceiling
        sentences.append(candidate)
        text = trial
    if not low <= len(text) <= high:  # pragma: no cover - plan guard
        raise ValueError(
            f"section {spec.slug} v{revision} s{section_index} length {len(text)} "
            f"outside class {section_class} [{low}, {high}]"
        )
    return text


def _build_body(
    config: GeneratorConfig,
    spec: _DocumentSpec,
    revision: int,
    file_index: int,
    section_count: int,
) -> str:
    """Build one revision body with no preamble and headings H1-H3 only."""
    is_long_file = section_count == 8
    body = "".join(
        _build_section(
            config, spec, revision, file_index, section_index, section_count, is_long_file
        )
        for section_index in range(section_count)
    )
    if not body.isascii() or not body.startswith("# "):  # pragma: no cover - plan guard
        raise ValueError(f"corpus body for {spec.slug} v{revision} must be ASCII under an H1")
    heading_levels = [len(match.group(1)) for match in _HEADING_RE.finditer(body.encode("utf-8"))]
    if len(heading_levels) != section_count or heading_levels[0] != 1:  # pragma: no cover
        raise ValueError(f"corpus body for {spec.slug} v{revision} has unexpected headings")
    return body


def fleet_decisive_span(body: bytes) -> tuple[int, int] | None:
    """Return the byte span of the decision paragraph in a long file, if present."""
    start = body.find(_DECISIVE_MARKER)
    if start < 0:
        return None
    end = body.find(b"\n", start)
    return (start, len(body) if end < 0 else end)


def section_spans(body: bytes) -> tuple[tuple[int, int], ...]:
    """Return the half-open byte span of every H1-H3 section in a body."""
    headings = [match.start() for match in _HEADING_RE.finditer(body)]
    if not headings or headings[0] != 0:
        return ()
    return tuple(
        (start, headings[index + 1] if index + 1 < len(headings) else len(body))
        for index, start in enumerate(headings)
    )


def fleet_corpus_statistics(
    records: Sequence[SourceRecord],
) -> dict[str, object]:
    """Measure a generated corpus slice against the pinned ledger shape.

    Counts documents, revision files, sections, byte classes, and chunks at
    the standard section/600/overlap-0 configuration, plus body and chunk
    byte percentiles by nearest rank and token estimates by the pinned
    ``bytes_div_4_ceil_v1`` method.
    """
    documents = [record for record in records if record.source_name == "document_version"]
    files_per_document: Counter[str] = Counter()
    kind_by_document: dict[str, str] = {}
    families: Counter[tuple[str, str]] = Counter()
    body_lengths: list[int] = []
    section_lengths: list[int] = []
    section_count_by_file: Counter[int] = Counter()
    class_counts: Counter[str] = Counter()
    chunk_lengths: list[int] = []
    long_bodies: list[int] = []
    table_sections = 0
    code_sections = 0
    decisive_spans_ok = 0
    for record in documents:
        payload = record.payload
        document_id = str(payload["document_id"])
        files_per_document[document_id] += 1
        if document_id not in kind_by_document:
            kind_by_document[document_id] = str(payload["document_kind"])
            families[(str(payload["service_id"]), str(payload["topic"]))] += 1
        body = str(payload["body_text"]).encode("utf-8")
        body_lengths.append(len(body))
        spans = section_spans(body)
        section_count_by_file[len(spans)] += 1
        for span_start, span_end in spans:
            span = body[span_start:span_end]
            section_lengths.append(len(span))
            if len(span) <= 600:
                class_counts["small"] += 1
            elif len(span) <= 1_200:
                class_counts["medium"] += 1
            else:
                class_counts["large"] += 1
            if b"\n| --- |" in span:
                table_sections += 1
            if b"\n```" in span:
                code_sections += 1
            for chunk_start in range(span_start, span_end, 600):
                chunk_lengths.append(min(chunk_start + 600, span_end) - chunk_start)
        if len(body) > FLEET_CORPUS_CONTEXT_BUDGET_BYTES:
            long_bodies.append(len(body))
            span = fleet_decisive_span(body)
            if span is not None and span[1] - span[0] <= 400:
                for span_start, span_end in spans:
                    if span_start <= span[0] and span[1] <= span_end:
                        inside_one_chunk = (span[0] - span_start) // 600 == (
                            span[1] - 1 - span_start
                        ) // 600
                        if inside_one_chunk:
                            decisive_spans_ok += 1
                        break
    revision_distribution: Counter[int] = Counter(files_per_document.values())
    revision_by_kind: dict[str, Counter[int]] = {}
    for kind in ("RUNBOOK", "POSTMORTEM"):
        per_document = Counter(
            count
            for document_id, count in files_per_document.items()
            if kind_by_document[document_id] == kind
        )
        revision_by_kind[kind] = per_document
    tokens_body = sum(estimated_tokens(length) for length in body_lengths)
    tokens_chunks = sum(estimated_tokens(length) for length in chunk_lengths)
    return {
        "document_count": len(files_per_document),
        "runbook_document_count": sum(
            1 for kind in kind_by_document.values() if kind == "RUNBOOK"
        ),
        "postmortem_document_count": sum(
            1 for kind in kind_by_document.values() if kind == "POSTMORTEM"
        ),
        "family_count": len(families),
        "documents_per_family": sorted(set(families.values())),
        "file_count": len(documents),
        "revision_distribution": {
            str(count): revision_distribution[count] for count in sorted(revision_distribution)
        },
        "revision_distribution_by_kind": {
            kind: {str(count): per_document[count] for count in sorted(per_document)}
            for kind, per_document in revision_by_kind.items()
        },
        "section_count": len(section_lengths),
        "section_count_distribution": {
            str(count): section_count_by_file[count] for count in sorted(section_count_by_file)
        },
        "section_byte_classes": dict(sorted(class_counts.items())),
        "table_sections": table_sections,
        "code_sections": code_sections,
        "body_bytes": {
            "p50": nearest_rank(body_lengths, 0.50),
            "p95": nearest_rank(body_lengths, 0.95),
            "max": max(body_lengths),
            "min": min(body_lengths),
        },
        "chunk_count": len(chunk_lengths),
        "chunk_bytes": {
            "p50": nearest_rank(chunk_lengths, 0.50),
            "p95": nearest_rank(chunk_lengths, 0.95),
            "max": max(chunk_lengths),
            "min": min(chunk_lengths),
        },
        "long_file_count": len(long_bodies),
        "long_body_bytes": {
            "min": min(long_bodies) if long_bodies else None,
            "max": max(long_bodies) if long_bodies else None,
        },
        "non_long_max_body_bytes": max(
            (length for length in body_lengths if length <= FLEET_CORPUS_CONTEXT_BUDGET_BYTES),
            default=None,
        ),
        "decisive_span_files": decisive_spans_ok,
        "context_budget_bytes": FLEET_CORPUS_CONTEXT_BUDGET_BYTES,
        "token_method": FLEET_CORPUS_TOKEN_METHOD,
        "estimated_body_tokens": tokens_body,
        "estimated_chunk_tokens": tokens_chunks,
    }


def add_fleet_documents(records: list[SourceRecord], config: GeneratorConfig) -> None:
    """Append the 108 corpus revision files to a fleet batch in place."""
    file_index = 0
    for spec in _document_specs():
        document_id = fleet_document_id(config, spec.slug)
        timings = _revision_timings(spec)
        for revision, timing in enumerate(timings, start=1):
            section_count = _SECTION_COUNT_PATTERN[
                file_index % len(_SECTION_COUNT_PATTERN)
            ]
            body = _build_body(config, spec, revision, file_index, section_count)
            source_record_id = synthetic_record_id(
                config, "document-record", f"{document_id}|{revision}"
            )
            records.append(
                make_source_record(
                    "document_version",
                    source_record_id,
                    timing.available_at_utc,
                    {
                        "document_id": document_id,
                        "document_version": revision,
                        "document_kind": spec.kind,
                        "title": spec.title,
                        "body_text": body,
                        "body_sha256": sha256(body.encode("utf-8")).hexdigest(),
                        "topic": spec.topic,
                        "published_at_utc": format_utc(timing.published_at_utc),
                        "valid_from_utc": format_utc(timing.valid_from_utc),
                        "valid_to_utc": (
                            format_utc(timing.valid_to_utc)
                            if timing.valid_to_utc is not None
                            else None
                        ),
                        "service_id": spec.service_id,
                    },
                )
            )
            file_index += 1
    if file_index != FLEET_DOCUMENT_FILE_COUNT:  # pragma: no cover - plan guard
        raise ValueError(f"fleet corpus must emit 108 files, emitted {file_index}")


def _document_records(records: Sequence[SourceRecord]) -> list[SourceRecord]:
    return [record for record in records if record.source_name == "document_version"]


def _payload_ts(payload: Mapping[str, object], field: str) -> datetime:
    value = payload[field]
    assert isinstance(value, str)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def fleet_document_pair(
    records: Sequence[SourceRecord],
    *,
    service_id: str,
    primary_cutoff_utc: datetime,
    secondary_cutoff_utc: datetime,
) -> tuple[SourceRecord, SourceRecord]:
    """Return the (effective-not-available, available-not-effective) pair at C1.

    Both revisions are excluded at ``primary_cutoff_utc`` for different
    reasons and both are included at ``secondary_cutoff_utc``; the derivation
    verifies all four facts against the generated records.
    """
    effective_first: list[SourceRecord] = []
    available_first: list[SourceRecord] = []
    for record in _document_records(records):
        payload = record.payload
        if payload["service_id"] != service_id:
            continue
        valid_from = _payload_ts(payload, "valid_from_utc")
        valid_to = payload["valid_to_utc"]
        available_at = record.source_available_at_utc
        both_valid_at_c2 = (
            valid_from <= secondary_cutoff_utc
            and (valid_to is None or secondary_cutoff_utc < _payload_ts(payload, "valid_to_utc"))
            and available_at <= secondary_cutoff_utc
        )
        if not both_valid_at_c2:
            continue
        if valid_from <= primary_cutoff_utc < available_at:
            effective_first.append(record)
        elif available_at <= primary_cutoff_utc < valid_from:
            available_first.append(record)
    if len(effective_first) != 1 or len(available_first) != 1:
        raise ValueError(
            f"expected one validity/availability pair for {service_id}, "
            f"found {len(effective_first)} and {len(available_first)}"
        )
    return effective_first[0], available_first[0]


def fleet_document_leg(
    records: Sequence[SourceRecord],
    *,
    service_id: str,
    cutoff_utc: datetime,
    direction: str,
) -> SourceRecord:
    """Return the single document revision pinned against one cutoff leg."""
    matches: list[SourceRecord] = []
    for record in _document_records(records):
        payload = record.payload
        if payload["service_id"] != service_id:
            continue
        valid_from = _payload_ts(payload, "valid_from_utc")
        valid_to = payload["valid_to_utc"]
        available_at = record.source_available_at_utc
        effective_at_cutoff = valid_from <= cutoff_utc and (
            valid_to is None or cutoff_utc < _payload_ts(payload, "valid_to_utc")
        )
        if direction == _EFFECTIVE_NOT_AVAILABLE and effective_at_cutoff and cutoff_utc < available_at:
            matches.append(record)
        elif (
            direction == _AVAILABLE_NOT_EFFECTIVE
            and available_at <= cutoff_utc < valid_from
        ):
            matches.append(record)
    if len(matches) != 1:
        raise ValueError(
            f"expected one {direction} document leg for {service_id}, found {len(matches)}"
        )
    return matches[0]
