"""Cut verified snapshot documents into byte-exact chunks for retrieval practice.

Chunking changes only the evidence unit. The snapshot selector, availability,
validity, scope filters and lexical score rule are shared with the document
baseline, so a comparison can name exactly one changed factor instead of
attributing every difference to "chunk quality".

Byte spans are authoritative: every chunk is a half-open ``[byte_start,
byte_end)`` range over the exact verified file bytes, decoded as strict UTF-8
and re-hashed from that range. Unit identifiers come from document identity,
the verified content hash, the span and the chunk configuration only; run ids,
ranks, scores and timestamps never affect them.
"""

from __future__ import annotations

import itertools
import re
from bisect import bisect_left
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from types import MappingProxyType

from .retrieval_baseline import (
    RANKING_CONFIG_SHA256,
    RANKING_TIE_BREAK,
    RETRIEVAL_CONTRACT_VERSION,
    SCORE_RULE,
    TOKEN_RULE,
    QueryScope,
    document_fields,
    parse_utc_timestamp,
    query_tokens,
    select_eligible_documents,
)
from .retrieval_snapshot import VerifiedDocument, VerifiedSnapshot
from .serialization import canonical_json, format_utc

CHUNK_SCHEMA = "retrieval-chunk-v1"
CHUNK_ENGINE_ID = "local-lexical-chunk-v1"
CHUNK_STRATEGIES = ("section", "size")
CHUNK_BOUNDARY = "utf8"
MIN_CHUNK_BYTES = 4

_CASE_ID = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
# A Markdown heading at the start of a line; the CRLF form is accepted because
# the corpus may be opened on Windows before it is published.
_HEADING = re.compile(rb"(?m)^(#{1,6})[ \t]+([^\r\n]+?)[ \t]*\r?$")


def _config_sha256(config: Mapping[str, object]) -> str:
    return sha256(canonical_json(config).encode("utf-8")).hexdigest()


class ChunkError(RuntimeError):
    """A chunk configuration, span or comparison guard failed.

    Messages contain only reason text: never document bytes, spans of secrets or
    query text.
    """

    def __init__(self, reason_code: str, stage: str, message: str) -> None:
        self.reason_code = reason_code
        self.stage = stage
        super().__init__(message)


def _invalid_config(message: str) -> ChunkError:
    return ChunkError("SCOPE_INVALID", "CHUNK", message)


def _invalid_span(message: str) -> ChunkError:
    return ChunkError("CHUNK_SPAN_INVALID", "CHUNK", message)


@dataclass(frozen=True)
class ChunkConfig:
    """Published granularity and overlap for one chunk unit configuration.

    Size is expressed in bytes so a span can be checked without re-encoding a
    character count. Boundaries are moved back to a UTF-8 code-point boundary;
    the realized overlap is therefore at most the declared byte overlap. A
    section strategy keeps each short Markdown section in its own unit and only
    splits a section that exceeds the byte budget.
    """

    strategy: str = "section"
    max_bytes: int = 600
    overlap_bytes: int = 0
    boundary: str = CHUNK_BOUNDARY

    def __post_init__(self) -> None:
        if self.strategy not in CHUNK_STRATEGIES:
            raise _invalid_config("strategy must be section or size")
        if self.boundary != CHUNK_BOUNDARY:
            raise _invalid_config("boundary must be utf8")
        if (
            isinstance(self.max_bytes, bool)
            or not isinstance(self.max_bytes, int)
            or self.max_bytes < MIN_CHUNK_BYTES
        ):
            raise _invalid_config("max_bytes must be an integer of at least 4")
        if (
            isinstance(self.overlap_bytes, bool)
            or not isinstance(self.overlap_bytes, int)
            or self.overlap_bytes < 0
            or self.overlap_bytes >= self.max_bytes
        ):
            raise _invalid_config("overlap_bytes must be between 0 and max_bytes")

    @property
    def values(self) -> dict[str, object]:
        """Canonical configuration that is hashed into every unit id."""
        return {
            "boundary": self.boundary,
            "max_bytes": self.max_bytes,
            "overlap_bytes": self.overlap_bytes,
            "schema": CHUNK_SCHEMA,
            "strategy": self.strategy,
        }

    @property
    def unit_config_sha256(self) -> str:
        return _config_sha256(self.values)


@dataclass(frozen=True)
class Chunk:
    """One byte-exact evidence unit inside a verified document."""

    byte_start: int
    byte_end: int
    line_start: int
    line_end: int
    section_path: tuple[str, ...] | None
    text_sha256: str
    unit_id: str


@dataclass(frozen=True)
class ChunkIndex:
    """Chunks for every verified document, keyed by content revision."""

    unit_config_sha256: str
    by_revision: Mapping[tuple[object, ...], tuple[Chunk, ...]]


def _line_offsets(content: bytes) -> list[int]:
    """Newline byte offsets, so chunk line numbers do not rescan the document."""
    return [match.start() for match in re.finditer(rb"\n", content)]


def _line_at(newlines: list[int], offset: int) -> int:
    """1-based line containing a byte offset."""
    return bisect_left(newlines, offset) + 1


def _unit_id(
    document: VerifiedDocument,
    unit_config_sha256: str,
    byte_start: int,
    byte_end: int,
) -> str:
    """Contract unit id: identity and span only, never run or ranking fields."""
    signed = {
        "byte_start": byte_start,
        "byte_end": byte_end,
        "content_sha256": document.content_sha256,
        "document_id": document.values["document_id"],
        "document_version": document.values["document_version"],
        "manifest_version": document.values["manifest_version"],
        "unit_config_sha256": unit_config_sha256,
        "unit_kind": "CHUNK",
    }
    return "chk1_" + _config_sha256(signed)


def _make_chunk(
    document: VerifiedDocument,
    unit_config_sha256: str,
    byte_start: int,
    byte_end: int,
    section_path: tuple[str, ...] | None,
    newlines: list[int],
) -> Chunk:
    content = document.content
    segment = content[byte_start:byte_end]
    try:
        segment.decode("utf-8")
    except UnicodeDecodeError:
        raise _invalid_span("A chunk boundary split a UTF-8 code point") from None
    return Chunk(
        byte_start=byte_start,
        byte_end=byte_end,
        line_start=_line_at(newlines, byte_start),
        line_end=_line_at(newlines, byte_end - 1),
        section_path=section_path,
        text_sha256=sha256(segment).hexdigest(),
        unit_id=_unit_id(document, unit_config_sha256, byte_start, byte_end),
    )


def _snap_back(content: bytes, lower: int, end: int) -> int:
    """Move an exclusive end back to the nearest UTF-8 code-point boundary."""
    while end > lower and end < len(content) and content[end] & 0xC0 == 0x80:
        end -= 1
    return end


def _snap_forward(content: bytes, start: int) -> int:
    """Move a start forward to the nearest UTF-8 code-point boundary."""
    while start < len(content) and content[start] & 0xC0 == 0x80:
        start += 1
    return start


def _split_span(
    document: VerifiedDocument,
    unit_config_sha256: str,
    config: ChunkConfig,
    span_start: int,
    span_end: int,
    section_path: tuple[str, ...] | None,
    newlines: list[int],
) -> list[Chunk]:
    """Cover one region with non-empty chunks and a declared byte overlap."""
    content = document.content
    chunks: list[Chunk] = []
    position = span_start
    while position < span_end:
        stop = _snap_back(content, position, min(position + config.max_bytes, span_end))
        if stop <= position:
            # A code point wider than the byte budget: keep the span valid.
            stop = _snap_forward(content, position + 1)
            stop = min(max(stop, position + 1), span_end)
        chunks.append(
            _make_chunk(
                document,
                unit_config_sha256,
                position,
                stop,
                section_path,
                newlines,
            )
        )
        if stop >= span_end:
            break
        next_position = max(position + 1, stop - config.overlap_bytes)
        next_position = _snap_forward(content, next_position)
        position = min(next_position, stop)
    return chunks


def _section_spans(content: bytes) -> list[tuple[int, int, tuple[str, ...]]]:
    """Return heading-delimited spans, including a possible preamble span."""
    headings = list(_HEADING.finditer(content))
    if not headings:
        return [(0, len(content), ())]

    spans: list[tuple[int, int, tuple[str, ...]]] = []
    if headings[0].start() > 0:
        spans.append((0, headings[0].start(), ()))

    stack: list[tuple[int, str]] = []
    for index, heading in enumerate(headings):
        level = len(heading.group(1))
        title = heading.group(2).decode("utf-8").strip()
        while stack and stack[-1][0] >= level:
            stack.pop()
        stack.append((level, title))
        end = headings[index + 1].start() if index + 1 < len(headings) else len(content)
        spans.append((heading.start(), end, tuple(item[1] for item in stack)))
    return spans


def build_chunks(document: VerifiedDocument, config: ChunkConfig) -> tuple[Chunk, ...]:
    """Cut one verified document and verify every resulting span before use."""
    if not isinstance(document, VerifiedDocument):
        raise _invalid_config("A verified document is required")
    if not isinstance(config, ChunkConfig):
        raise _invalid_config("A ChunkConfig is required")
    try:
        document.content.decode("utf-8")
    except UnicodeDecodeError:
        raise _invalid_span("The document bytes are not valid UTF-8") from None
    if not document.content:
        raise _invalid_span("An empty document cannot form a non-empty span")

    unit_config_sha256 = config.unit_config_sha256
    newlines = _line_offsets(document.content)
    chunks: list[Chunk] = []
    if config.strategy == "section":
        for start, end, section_path in _section_spans(document.content):
            chunks.extend(
                _split_span(
                    document,
                    unit_config_sha256,
                    config,
                    start,
                    end,
                    section_path,
                    newlines,
                )
            )
    else:
        chunks.extend(
            _split_span(
                document,
                unit_config_sha256,
                config,
                0,
                len(document.content),
                None,
                newlines,
            )
        )
    result = tuple(chunks)
    verify_chunks(document, result, config)
    return result


def verify_chunks(
    document: VerifiedDocument, chunks: tuple[Chunk, ...], config: ChunkConfig
) -> None:
    """Back-map every chunk to the exact bytes and reject gaps or drift.

    This is the guard used before a chunk can become a hit: coverage starts at
    byte 0, every next span begins no later than the previous end, the final
    span reaches the end of the file, and each recorded text hash is recomputed
    from the verified bytes rather than trusted from a separate text field.
    """
    if not isinstance(config, ChunkConfig):
        raise _invalid_config("A ChunkConfig is required")
    if not chunks:
        raise _invalid_span("A document must produce at least one chunk")

    content = document.content
    newlines = _line_offsets(content)
    previous_start = -1
    previous_end = 0
    for index, chunk in enumerate(chunks):
        if (
            isinstance(chunk.byte_start, bool)
            or isinstance(chunk.byte_end, bool)
            or chunk.byte_start < 0
            or chunk.byte_end <= chunk.byte_start
            or chunk.byte_end > len(content)
        ):
            raise _invalid_span("A chunk span is outside the verified document")
        if index == 0 and chunk.byte_start != 0:
            raise _invalid_span("Chunk coverage must start at byte 0")
        if chunk.byte_start < previous_start or chunk.byte_start > previous_end:
            raise _invalid_span("Chunks must be ordered and may not skip bytes")
        if index > 0 and chunk.byte_end <= previous_end:
            raise _invalid_span("Every chunk must advance the covered bytes")

        segment = content[chunk.byte_start : chunk.byte_end]
        try:
            segment.decode("utf-8")
        except UnicodeDecodeError:
            raise _invalid_span("A chunk span is not valid UTF-8") from None
        if sha256(segment).hexdigest() != chunk.text_sha256:
            raise _invalid_span("A chunk text hash does not match its bytes")
        if chunk.line_start != _line_at(newlines, chunk.byte_start):
            raise _invalid_span("A chunk line start is inconsistent with its bytes")
        if chunk.line_end != _line_at(newlines, chunk.byte_end - 1):
            raise _invalid_span("A chunk line end is inconsistent with its bytes")
        if config.strategy == "section" and chunk.section_path is None:
            raise _invalid_span("Section chunks must carry their heading path")
        if config.strategy == "size" and chunk.section_path is not None:
            raise _invalid_span("Size chunks must not claim a heading path")
        expected_id = _unit_id(
            document,
            config.unit_config_sha256,
            chunk.byte_start,
            chunk.byte_end,
        )
        if chunk.unit_id != expected_id:
            raise _invalid_span("A chunk unit id does not match its identity")

        previous_start = chunk.byte_start
        previous_end = chunk.byte_end

    if previous_end != len(content):
        raise _invalid_span("Chunk coverage must reach the end of the document")


def build_chunk_index(snapshot: VerifiedSnapshot, config: ChunkConfig) -> ChunkIndex:
    """Build every chunk once so each query reuses the same verified units."""
    if not isinstance(snapshot, VerifiedSnapshot):
        raise _invalid_config("A verified snapshot is required")
    if not isinstance(config, ChunkConfig):
        raise _invalid_config("A ChunkConfig is required")
    by_revision = {
        document.revision_key: build_chunks(document, config)
        for document in snapshot.documents
    }
    return ChunkIndex(
        unit_config_sha256=config.unit_config_sha256,
        by_revision=MappingProxyType(by_revision),
    )


def _overlap_count(chunks: tuple[Chunk, ...]) -> int:
    return sum(
        1
        for previous, current in itertools.pairwise(chunks)
        if current.byte_start < previous.byte_end
    )


def chunk_unit_fields(chunk: Chunk, unit_config_sha256: str) -> dict[str, object]:
    """Body-free unit record shared by chunk search and later ranking passes."""
    return {
        "unit_kind": "CHUNK",
        "unit_id": chunk.unit_id,
        "unit_config_sha256": unit_config_sha256,
        "byte_start": chunk.byte_start,
        "byte_end": chunk.byte_end,
        "line_start": chunk.line_start,
        "line_end": chunk.line_end,
        "section_path": (
            None if chunk.section_path is None else list(chunk.section_path)
        ),
        "chunk_text_sha256": chunk.text_sha256,
    }


def chunk_inventory(
    snapshot: VerifiedSnapshot, index: ChunkIndex
) -> list[dict[str, object]]:
    """Body-free chunk metadata for the notebook output and back-mapping."""
    if not isinstance(snapshot, VerifiedSnapshot):
        raise _invalid_config("A verified snapshot is required")
    if not isinstance(index, ChunkIndex):
        raise _invalid_config("A chunk index is required")
    inventory: list[dict[str, object]] = []
    for document in snapshot.documents:
        chunks = index.by_revision.get(document.revision_key)
        if chunks is None:
            raise _invalid_config("The chunk index does not match the snapshot")
        values = document.values
        inventory.append(
            {
                "document_id": values["document_id"],
                "document_version": values["document_version"],
                "manifest_version": values["manifest_version"],
                "source_version": values["source_version"],
                "content_sha256": document.content_sha256,
                "uri": document.uri,
                "chunk_count": len(chunks),
                "overlapping_chunks": _overlap_count(chunks),
                "chunks": [
                    chunk_unit_fields(chunk, index.unit_config_sha256)
                    for chunk in chunks
                ],
            }
        )
    return inventory


def _engine_config(config: ChunkConfig) -> dict[str, object]:
    return {
        "engine_kind": "LOCAL_CHUNK",
        "engine_id": CHUNK_ENGINE_ID,
        "score_kind": "LEXICAL",
        "score_rule": SCORE_RULE,
        "tokenization": TOKEN_RULE,
        "tie_break": list(RANKING_TIE_BREAK),
        "unit_kind": "CHUNK",
        "unit_config_sha256": config.unit_config_sha256,
        "strategy": config.strategy,
        "max_bytes": config.max_bytes,
        "overlap_bytes": config.overlap_bytes,
        "boundary": config.boundary,
        "score_cutoff": None,
    }


def lexical_unit_score(
    document: VerifiedDocument, chunk: Chunk, query_terms: frozenset[str]
) -> int:
    """Count distinct query tokens present in exactly one verified chunk span."""
    text = document.content[chunk.byte_start : chunk.byte_end].decode("utf-8")
    return len(query_terms & query_tokens(text))


def run_chunk_search(
    snapshot: VerifiedSnapshot,
    scope: QueryScope,
    config: ChunkConfig,
    *,
    run_id: str,
    index: ChunkIndex | None = None,
    case_id: str | None = None,
    created_at_utc: str | None = None,
) -> dict[str, object]:
    """Rank chunks with the document baseline's score rule and tie-break.

    The same eligibility selection and filter scope run first. Only the unit
    definition changes, so a document/chunk comparison never has to guess
    whether a filter or an as-of rule differed.
    """
    if not isinstance(snapshot, VerifiedSnapshot):
        raise _invalid_config("A verified snapshot is required")
    if not isinstance(scope, QueryScope):
        raise _invalid_config("A normalized QueryScope is required")
    if not isinstance(config, ChunkConfig):
        raise _invalid_config("A ChunkConfig is required")
    if not isinstance(run_id, str) or not run_id.strip():
        raise _invalid_config("run_id is empty")
    if case_id is not None and _CASE_ID.fullmatch(case_id) is None:
        raise _invalid_config("The query case identifier is invalid")
    created_at = (
        format_utc(parse_utc_timestamp(created_at_utc, "created_at_utc"))
        if created_at_utc is not None
        else format_utc(datetime.now(UTC))
    )
    if index is None:
        index = build_chunk_index(snapshot, config)
    elif index.unit_config_sha256 != config.unit_config_sha256:
        raise _invalid_config("The chunk index was built with another configuration")

    eligibility = select_eligible_documents(snapshot, scope)
    excluded = eligibility.excluded
    query_terms = query_tokens(scope.query_text)

    scored: list[tuple[int, VerifiedDocument, Chunk, str, str]] = []
    chunks_total = 0
    overlapping_chunks = 0
    for candidate in eligibility.documents:
        document = candidate.document
        chunks = index.by_revision.get(document.revision_key)
        if chunks is None:
            raise _invalid_config("The chunk index does not match the snapshot")
        chunks_total += len(chunks)
        overlapping_chunks += _overlap_count(chunks)
        for chunk in chunks:
            score = lexical_unit_score(document, chunk, query_terms)
            if score == 0:
                continue
            scored.append(
                (
                    score,
                    document,
                    chunk,
                    candidate.validity_state,
                    candidate.revision_state,
                )
            )
    scored.sort(
        key=lambda item: (
            -item[0],
            str(item[1].values["document_id"]),
            int(item[1].values["document_version"]),
            str(item[1].content_sha256),
            item[2].byte_start,
            item[2].unit_id,
        )
    )

    hits: list[dict[str, object]] = []
    for rank, (score, document, chunk, validity_state, revision_state) in enumerate(
        scored[: scope.k], start=1
    ):
        hits.append(
            {
                "rank": rank,
                "score": score,
                "score_kind": "LEXICAL",
                "score_comparability": "WITHIN_RUN_ONLY",
                "document": document_fields(document),
                "unit": chunk_unit_fields(chunk, index.unit_config_sha256),
                "validity_state": validity_state,
                "revision_state": revision_state,
            }
        )

    reason_codes: list[str] = []
    if snapshot.unverified:
        reason_codes.append("DOCUMENT_UNVERIFIED")
    if not hits:
        if eligibility.valid_documents == 0:
            reason_codes.append("NO_ELIGIBLE_DOCUMENTS")
        elif not eligibility.documents and excluded["FILTERED"]:
            reason_codes.append("ALL_FILTERED_OUT")
        else:
            reason_codes.append("NO_MATCH")
    status = "PARTIAL" if snapshot.unverified else ("HIT" if hits else "EMPTY")

    query_fields: dict[str, object] = {
        "query_id": scope.query_id,
        "text_sha256": scope.text_sha256,
    }
    if case_id is not None:
        query_fields["case_id"] = case_id
    return {
        "retrieval_contract_version": RETRIEVAL_CONTRACT_VERSION,
        "run_id": run_id,
        "engine": {
            "kind": "LOCAL_CHUNK",
            "id": CHUNK_ENGINE_ID,
            "config_sha256": _config_sha256(_engine_config(config)),
        },
        "snapshot": {
            "batch_id": snapshot.selector.batch_id,
            "manifest_version": snapshot.selector.manifest_version,
            "snapshot_sha256": snapshot.snapshot_sha256,
        },
        "query": query_fields,
        "as_of_utc": scope.as_of_utc,
        "validity_policy": scope.validity_policy,
        "filters": dict(scope.filters),
        "k": scope.k,
        "unit_config": {
            "unit_kind": "CHUNK",
            "unit_config_sha256": config.unit_config_sha256,
            "strategy": config.strategy,
            "max_bytes": config.max_bytes,
            "overlap_bytes": config.overlap_bytes,
            "boundary": config.boundary,
        },
        "ranking": {
            "config_sha256": RANKING_CONFIG_SHA256,
            "score_kind": "LEXICAL",
        },
        "created_at_utc": created_at,
        "status": status,
        "reason_codes": reason_codes,
        "counts": {
            "manifest_rows": len(snapshot.documents) + len(snapshot.unverified),
            "verified_documents": len(snapshot.documents),
            "unverified_documents": len(snapshot.unverified),
            "merged_replays": snapshot.merged_replays,
            "available_documents": eligibility.available_documents,
            "valid_documents": eligibility.valid_documents,
            "historical_included": eligibility.historical_included,
            "eligible_documents": len(eligibility.documents),
            "eligible_units": chunks_total,
            "chunks_total": chunks_total,
            "overlapping_chunks": overlapping_chunks,
            "matched_units": len(scored),
            "returned": len(hits),
            "excluded": dict(excluded),
        },
        "hits": hits,
        "unverified": [
            {
                "document_id": item.document_id,
                "document_version": item.document_version,
                "stage": item.stage,
                "reason_code": item.reason_code,
            }
            for item in snapshot.unverified
        ],
    }
