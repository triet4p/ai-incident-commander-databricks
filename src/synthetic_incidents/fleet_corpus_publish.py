"""Fleet-v2 corpus publication verification and structural chunk materialization.

This module is the runtime-independent half of fleet corpus publication. It
owns the fleet guards that sit on top of the shared corpus/chunk contracts
and are not part of the v1 read ABI:

* the Silver ``document_version`` rows selected for publication must resolve
  to exactly the fleet batch's 108 revision files under the
  ``retrieval-corpus-v2`` selector (kinds, size, hash and
  ``published_at <= source_available`` are already enforced by
  ``build_corpus_plan``; this module adds the fleet count and batch checks);
* a verified snapshot must read back as 108 hash-verified documents with no
  unverified or replay-merged rows before any chunk is trusted;
* chunks are materialized only at the pinned structural configuration
  (``section`` / 600 bytes / overlap 0 / UTF-8 boundary) and the rebuild
  must be byte-identical, so a rerun is a deterministic no-op proof;
* decisive-span retrieval cost is measured, never optimized here: for each
  required span set, the bytes and ``bytes_div_4_ceil_v1`` tokens of the
  chunk units needed to cover it. No agent behavior changes and no
  retrieval-quality claim is made.

Nothing here opens a workspace connection. Live Volume/SQL writes stay in
the guarded stores and notebooks; the live run executes them.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256

from .corpus import CorpusError, CorpusPublisher, build_corpus_plan
from .corpus_contracts import (
    CORPUS_VOLUME_URI,
    MAX_CORPUS_DOCUMENT_BYTES,
    RETRIEVAL_DOCUMENT_KINDS,
    CorpusPlan,
    CorpusStore,
)
from .fleet_corpus import (
    FLEET_CHUNK_COUNT,
    FLEET_CORPUS_CONTEXT_BUDGET_BYTES,
    FLEET_CORPUS_MANIFEST_VERSION,
    FLEET_DOCUMENT_FILE_COUNT,
    estimated_tokens,
    fleet_decisive_span,
    nearest_rank,
)
from .fleet_ledger import ChunkReadbackEntry, CorpusReadbackEntry
from .retrieval_chunking import (
    ChunkConfig,
    ChunkIndex,
    build_chunk_index,
    chunk_inventory,
)
from .retrieval_snapshot import (
    SnapshotSelector,
    VerifiedDocument,
    VerifiedSnapshot,
    read_snapshot,
)
from .silver_contracts import SilverRow

STANDARD_CHUNK_CONFIG = ChunkConfig(
    strategy="section", max_bytes=600, overlap_bytes=0, boundary="utf8"
)
FLEET_CORPUS_DOCUMENT_COUNT = FLEET_DOCUMENT_FILE_COUNT
FLEET_EXPECTED_CHUNK_COUNT = FLEET_CHUNK_COUNT


class FleetCorpusPublishError(RuntimeError):
    """A fleet corpus/chunk guard failed; no partial stage may be reported done."""


@dataclass(frozen=True)
class SpanRef:
    """One required evidence span inside a verified fleet document."""

    document_id: str
    document_version: int
    manifest_version: str
    byte_start: int
    byte_end: int

    @property
    def revision(self) -> tuple[str, int, str]:
        return (self.document_id, self.document_version, self.manifest_version)


@dataclass(frozen=True)
class SpanSetCost:
    """Retrieval cost of covering one required span set with chunk units."""

    label: str
    span_count: int
    unit_ids: tuple[str, ...]
    byte_count: int
    estimated_tokens: int

    def as_dict(self) -> dict[str, object]:
        return {
            "label": self.label,
            "span_count": self.span_count,
            "unit_count": len(self.unit_ids),
            "bytes": self.byte_count,
            "estimated_tokens": self.estimated_tokens,
            "token_method": "bytes_div_4_ceil_v1",
            "unit_ids": list(self.unit_ids),
        }


@dataclass(frozen=True)
class FleetChunkMaterialization:
    """Verified chunks for the whole fleet snapshot plus read-back ledger rows."""

    snapshot: VerifiedSnapshot
    index: ChunkIndex
    inventory: tuple[dict[str, object], ...]
    corpus_entries: tuple[CorpusReadbackEntry, ...]
    chunk_entries: tuple[ChunkReadbackEntry, ...]
    total_chunks: int


def verify_fleet_silver_documents(
    batch_id: str,
    source_rows: Sequence[SilverRow],
    *,
    manifest_version: str = FLEET_CORPUS_MANIFEST_VERSION,
) -> CorpusPlan:
    """Resolve Silver rows to the fleet batch's 108 corpus files under v2.

    ``build_corpus_plan`` enforces the shared guards (allowlisted kinds,
    UTF-8 content hash, content size limit, ``published_at`` not after
    availability, URI shape). This fleet layer adds the pinned ledger
    checks: exactly 108 rows, every row's lineage pointing at ``batch_id``,
    and the v2 selector only, so a v1 selector can never drift into the
    fleet manifest.
    """
    if manifest_version != FLEET_CORPUS_MANIFEST_VERSION:
        raise FleetCorpusPublishError(
            "fleet corpus publication requires manifest_version="
            f"{FLEET_CORPUS_MANIFEST_VERSION}, got {manifest_version!r}"
        )
    if len(source_rows) != FLEET_CORPUS_DOCUMENT_COUNT:
        raise FleetCorpusPublishError(
            f"fleet Silver documents must resolve to "
            f"{FLEET_CORPUS_DOCUMENT_COUNT} document_version rows, "
            f"got {len(source_rows)}"
        )
    try:
        plan = build_corpus_plan(batch_id, manifest_version, source_rows)
    except CorpusError as error:
        raise FleetCorpusPublishError(str(error)) from error
    if len(plan.documents) != FLEET_CORPUS_DOCUMENT_COUNT:
        raise FleetCorpusPublishError(
            f"fleet corpus plan must hold {FLEET_CORPUS_DOCUMENT_COUNT} files, "
            f"got {len(plan.documents)}"
        )
    for row in plan.manifest_rows:
        if row.values["source_batch_id"] != batch_id:
            raise FleetCorpusPublishError(
                "a Silver document row belongs to a different batch than the "
                "fleet batch being published"
            )
        if row.values["document_kind"] not in RETRIEVAL_DOCUMENT_KINDS:
            raise FleetCorpusPublishError(
                "a fleet document kind is outside the RUNBOOK/POSTMORTEM allowlist"
            )
    return plan


def _check_verified_snapshot(snapshot: VerifiedSnapshot) -> None:
    if not isinstance(snapshot, VerifiedSnapshot):
        raise FleetCorpusPublishError("a verified snapshot is required")
    if snapshot.selector.manifest_version != FLEET_CORPUS_MANIFEST_VERSION:
        raise FleetCorpusPublishError(
            "fleet chunk materialization reads only the "
            f"{FLEET_CORPUS_MANIFEST_VERSION} selector"
        )
    if snapshot.status != "VERIFIED" or snapshot.unverified or snapshot.merged_replays:
        raise FleetCorpusPublishError(
            "fleet snapshot read-back is not fully verified "
            f"(status={snapshot.status}, unverified={len(snapshot.unverified)}, "
            f"merged_replays={snapshot.merged_replays})"
        )
    if len(snapshot.documents) != FLEET_CORPUS_DOCUMENT_COUNT:
        raise FleetCorpusPublishError(
            f"fleet snapshot must verify {FLEET_CORPUS_DOCUMENT_COUNT} documents, "
            f"got {len(snapshot.documents)}"
        )
    keys: set[tuple[object, ...]] = set()
    for document in snapshot.documents:
        if document.document_key in keys:
            raise FleetCorpusPublishError("fleet snapshot has a duplicate document key")
        keys.add(document.document_key)
        values = document.values
        if values.get("document_kind") not in RETRIEVAL_DOCUMENT_KINDS:
            raise FleetCorpusPublishError(
                "a fleet document kind is outside the RUNBOOK/POSTMORTEM allowlist"
            )
        if values.get("source_name") != "document_version":
            raise FleetCorpusPublishError(
                "a fleet manifest row does not lineage to document_version"
            )
        if len(document.content) > MAX_CORPUS_DOCUMENT_BYTES:
            raise FleetCorpusPublishError("a fleet document exceeds the content limit")
        if sha256(document.content).hexdigest() != document.content_sha256:
            raise FleetCorpusPublishError(
                "a fleet document file read-back hash does not match its manifest row"
            )
        if values.get("content_sha256") != document.content_sha256:
            raise FleetCorpusPublishError(
                "a fleet document manifest hash does not match its verified bytes"
            )
        expected_uri = (
            f"{CORPUS_VOLUME_URI}/{values['document_id']}-v{values['document_version']}"
            f"-s{values['source_version']}-{document.content_sha256}.md"
        )
        if document.uri != expected_uri:
            raise FleetCorpusPublishError(
                "a fleet document URI is not the pinned content-addressed path"
            )


def materialize_fleet_chunks(
    snapshot: VerifiedSnapshot,
    config: ChunkConfig = STANDARD_CHUNK_CONFIG,
) -> FleetChunkMaterialization:
    """Materialize the 888 structural chunks and prove a deterministic rerun.

    ``build_chunks`` (via ``build_chunk_index``) already verifies every
    span: half-open byte coverage from 0 to EOF, UTF-8 chunk boundaries,
    recomputed text hashes, heading paths and unit ids. This layer adds
    the fleet counts, rebuilds the index a second time, and requires the
    two inventories to be identical before reporting the stage complete.
    """
    if config != STANDARD_CHUNK_CONFIG:
        raise FleetCorpusPublishError(
            "fleet chunk materialization is pinned to section/600/overlap-0/utf8"
        )
    _check_verified_snapshot(snapshot)
    index = build_chunk_index(snapshot, config)
    rerun = build_chunk_index(snapshot, config)
    inventory = chunk_inventory(snapshot, index)
    if chunk_inventory(snapshot, rerun) != inventory:
        raise FleetCorpusPublishError(
            "chunk materialization is not deterministic across a rerun"
        )
    total = sum(len(chunks) for chunks in index.by_revision.values())
    if total != FLEET_EXPECTED_CHUNK_COUNT:
        raise FleetCorpusPublishError(
            f"fleet snapshot must materialize {FLEET_EXPECTED_CHUNK_COUNT} chunks, "
            f"got {total}"
        )
    corpus_entries: list[CorpusReadbackEntry] = []
    chunk_entries: list[ChunkReadbackEntry] = []
    for document in snapshot.documents:
        values = document.values
        corpus_entries.append(
            CorpusReadbackEntry(
                document_id=str(values["document_id"]),
                document_version=int(str(values["document_version"])),
                source_version=int(str(values["source_version"])),
                document_kind=str(values["document_kind"]),
                content_sha256=document.content_sha256,
                uri=document.uri,
            )
        )
        chunk_entries.append(
            ChunkReadbackEntry(
                document_id=str(values["document_id"]),
                document_version=int(str(values["document_version"])),
                source_version=int(str(values["source_version"])),
                content_sha256=document.content_sha256,
                chunk_count=len(index.by_revision[document.revision_key]),
                unit_config_sha256=index.unit_config_sha256,
            )
        )
    return FleetChunkMaterialization(
        snapshot=snapshot,
        index=index,
        inventory=tuple(inventory),
        corpus_entries=tuple(corpus_entries),
        chunk_entries=tuple(chunk_entries),
        total_chunks=total,
    )


def publish_fleet_corpus(
    store: CorpusStore, batch_id: str
) -> FleetChunkMaterialization:
    """Publish through ``CorpusPublisher`` and read back files + manifest.

    Local/fake-store path used by tests and the offline evidence run: the
    Silver rows are fleet-verified before any write, the shared publisher
    writes each content-addressed file without overwrite, reads every file
    back against its hash, and merges/verifies the manifest. The snapshot
    is then re-read from the manifest rows through ``read_snapshot`` so
    file hashes and UTF-8 are verified a second time from the read side,
    and chunks are materialized from that verified snapshot. A read-back
    failure at any step raises and no materialization is returned.
    """
    source_rows = store.load_documents(batch_id)
    plan = verify_fleet_silver_documents(batch_id, source_rows)
    result = CorpusPublisher(store).publish(batch_id, FLEET_CORPUS_MANIFEST_VERSION)
    if result.document_count != FLEET_CORPUS_DOCUMENT_COUNT:
        raise FleetCorpusPublishError(
            f"published fleet corpus holds {result.document_count} files, "
            f"expected {FLEET_CORPUS_DOCUMENT_COUNT}"
        )
    selector = SnapshotSelector(batch_id, FLEET_CORPUS_MANIFEST_VERSION)
    snapshot = read_snapshot(
        selector,
        [dict(row.values) for row in plan.manifest_rows],
        store.read_document,
    )
    return materialize_fleet_chunks(snapshot)


def measure_span_set_costs(
    snapshot: VerifiedSnapshot,
    index: ChunkIndex,
    span_sets: Mapping[str, Sequence[SpanRef]],
) -> tuple[SpanSetCost, ...]:
    """Price covering each required span set with the chunk units it needs.

    The units needed for a span are every chunk overlapping it (for the
    designed decisive spans that is exactly one chunk). Costs sum the
    needed chunk byte lengths and the per-chunk ``ceil(bytes / 4)`` token
    estimates; overlapping chunks are counted once per set. A span that
    the chunk partition does not fully cover is an error, not a silent
    partial retrieval.
    """
    if not isinstance(snapshot, VerifiedSnapshot) or not isinstance(index, ChunkIndex):
        raise FleetCorpusPublishError("a verified snapshot and chunk index are required")
    by_revision: dict[tuple[str, int, str], VerifiedDocument] = {}
    for document in snapshot.documents:
        values = document.values
        by_revision[
            (
                str(values["document_id"]),
                int(str(values["document_version"])),
                str(values["manifest_version"]),
            )
        ] = document
    costs: list[SpanSetCost] = []
    for label in sorted(span_sets):
        spans = span_sets[label]
        needed: dict[str, int] = {}
        for span in spans:
            document = by_revision.get(span.revision)
            if document is None:
                raise FleetCorpusPublishError(
                    f"span set {label!r} names a document outside the snapshot"
                )
            if not (0 <= span.byte_start < span.byte_end <= len(document.content)):
                raise FleetCorpusPublishError(
                    f"span set {label!r} has a span outside its document"
                )
            try:
                document.content[span.byte_start : span.byte_end].decode("utf-8")
            except UnicodeDecodeError:
                raise FleetCorpusPublishError(
                    f"span set {label!r} has a span that is not valid UTF-8"
                ) from None
            chunks = index.by_revision[document.revision_key]
            covering = [
                chunk
                for chunk in chunks
                if chunk.byte_start < span.byte_end and span.byte_start < chunk.byte_end
            ]
            if (
                not covering
                or covering[0].byte_start > span.byte_start
                or covering[-1].byte_end < span.byte_end
            ):
                raise FleetCorpusPublishError(
                    f"span set {label!r} is not covered by the chunk partition"
                )
            for chunk in covering:
                needed[chunk.unit_id] = chunk.byte_end - chunk.byte_start
        byte_count = sum(needed.values())
        costs.append(
            SpanSetCost(
                label=label,
                span_count=len(spans),
                unit_ids=tuple(sorted(needed)),
                byte_count=byte_count,
                estimated_tokens=sum(estimated_tokens(length) for length in needed.values()),
            )
        )
    return tuple(costs)


def summarize_span_costs(costs: Sequence[SpanSetCost]) -> dict[str, object]:
    """Nearest-rank p50/p95/max over span-set byte and token costs."""
    if not costs:
        raise FleetCorpusPublishError("no span-set costs to summarize")
    byte_values = [cost.byte_count for cost in costs]
    token_values = [cost.estimated_tokens for cost in costs]
    return {
        "set_count": len(costs),
        "token_method": "bytes_div_4_ceil_v1",
        "bytes": {
            "p50": nearest_rank(byte_values, 0.50),
            "p95": nearest_rank(byte_values, 0.95),
            "max": max(byte_values),
            "min": min(byte_values),
        },
        "estimated_tokens": {
            "p50": nearest_rank(token_values, 0.50),
            "p95": nearest_rank(token_values, 0.95),
            "max": max(token_values),
            "min": min(token_values),
        },
    }


def long_document_span_sets(
    snapshot: VerifiedSnapshot,
) -> dict[str, tuple[SpanRef, ...]]:
    """One decisive-span set per over-budget file, from verified bytes only."""
    result: dict[str, tuple[SpanRef, ...]] = {}
    for document in snapshot.documents:
        if len(document.content) <= FLEET_CORPUS_CONTEXT_BUDGET_BYTES:
            continue
        span = fleet_decisive_span(document.content)
        if span is None:
            raise FleetCorpusPublishError(
                "an over-budget fleet file carries no decisive span marker"
            )
        values = document.values
        label = (
            f"long:{values['document_id']}:v{values['document_version']}"
        )
        result[label] = (
            SpanRef(
                document_id=str(values["document_id"]),
                document_version=int(str(values["document_version"])),
                manifest_version=str(values["manifest_version"]),
                byte_start=span[0],
                byte_end=span[1],
            ),
        )
    return result


def trap_span_sets(
    labels: Sequence[Mapping[str, object]],
    *,
    manifest_version: str = FLEET_CORPUS_MANIFEST_VERSION,
) -> dict[str, tuple[SpanRef, ...]]:
    """Extract required document span sets from offline fleet trap labels.

    Only keys that are document spans (``source_name=document_version``
    with byte bounds) belong to the corpus retrieval cost; log keys in a
    mixed trap (the sentinel) are priced on their own surface elsewhere.
    Labels carry no manifest version, so the fleet v2 selector is applied
    explicitly here rather than inferred.
    """
    result: dict[str, tuple[SpanRef, ...]] = {}
    for label in labels:
        name = str(label.get("trap", "unknown"))
        refs: list[SpanRef] = []
        for key in label.get("valid_evidence_keys") or ():  # type: ignore[union-attr]
            if not isinstance(key, Mapping):
                continue
            if key.get("source_name") != "document_version":
                continue
            if "byte_start" not in key or "byte_end" not in key:
                continue
            refs.append(
                SpanRef(
                    document_id=str(key["document_id"]),
                    document_version=int(str(key["document_version"])),
                    manifest_version=manifest_version,
                    byte_start=int(str(key["byte_start"])),
                    byte_end=int(str(key["byte_end"])),
                )
            )
        if refs:
            result[name] = tuple(refs)
    return result
