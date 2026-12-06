"""Read-only source boundary for the pinned retrieval snapshot.

Snapshot verification is not duplicated here: S03 already validates selector,
kind, URI, duplicate keys, fingerprint, exact bytes and UTF-8.  This module
only chooses that verified snapshot from the frozen investigation scope and
keeps an exact-path byte reader for the later provenance re-read.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol

from synthetic_incidents.corpus_contracts import MAX_CORPUS_DOCUMENT_BYTES
from synthetic_incidents.databricks_retrieval_snapshot import (
    DatabricksSnapshotReader,
    VolumeHeadReader,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotSelector,
    VerifiedSnapshot,
    read_snapshot,
)

from .scope import InvestigationScope


class RetrievalSource(Protocol):
    """Two reads only: the verified snapshot and one exact content-addressed URI."""

    def verified_snapshot(self, scope: InvestigationScope) -> VerifiedSnapshot: ...

    def read_bytes(self, uri: str) -> bytes: ...


class FixtureRetrievalSource:
    """In-memory oracle for deterministic tests; never guesses a nearby file."""

    def __init__(
        self,
        rows: Sequence[Mapping[str, object]],
        files: Mapping[str, bytes],
    ) -> None:
        self._rows = tuple(rows)
        self._files = dict(files)

    def verified_snapshot(self, scope: InvestigationScope) -> VerifiedSnapshot:
        return read_snapshot(
            SnapshotSelector(scope.batch_id, scope.manifest_version),
            self._rows,
            self.read_bytes,
            expected_snapshot_sha256=scope.retrieval_snapshot_sha256,
        )

    def read_bytes(self, uri: str) -> bytes:
        try:
            return self._files[uri]
        except KeyError as error:
            raise FileNotFoundError("The exact manifest URI has no bytes") from error


class NotebookRetrievalSource:
    """Use the S03 notebook reader and ``dbutils.fs`` under notebook identity."""

    def __init__(
        self,
        reader: DatabricksSnapshotReader,
        fs: VolumeHeadReader,
    ) -> None:
        self._reader = reader
        self._fs = fs

    def verified_snapshot(self, scope: InvestigationScope) -> VerifiedSnapshot:
        return self._reader.read(
            SnapshotSelector(scope.batch_id, scope.manifest_version),
            expected_snapshot_sha256=scope.retrieval_snapshot_sha256,
        )

    def read_bytes(self, uri: str) -> bytes:
        # The head limit matches the corpus contract; a longer file is still
        # rejected by the byte/hash guard rather than silently truncated.
        text = self._fs.head(uri, MAX_CORPUS_DOCUMENT_BYTES + 1)
        return text.encode("utf-8")
