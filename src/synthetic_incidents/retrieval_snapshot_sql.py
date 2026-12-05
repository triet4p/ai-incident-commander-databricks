"""Read-only SQL for one explicitly selected retrieval manifest snapshot."""

from __future__ import annotations

from base64 import b64encode

from .corpus_contracts import GOLD_MANIFEST_SPEC
from .corpus_sql import GOLD_MANIFEST_FQN


def _sql_string(value: str) -> str:
    """Encode a selector as UTF-8 bytes so widget text cannot alter the statement."""
    encoded = b64encode(value.encode("utf-8")).decode("ascii")
    return f"decode(unbase64('{encoded}'), 'UTF-8')"


def build_snapshot_query_sql(batch_id: str, manifest_version: str) -> str:
    """Select exactly one `(batch_id, manifest_version)` in a stable order.

    The reader still rechecks both selector fields on every returned row; the
    WHERE clause is a read boundary, not a substitute for the manifest guards.
    """
    columns = ", ".join(column.name for column in GOLD_MANIFEST_SPEC.columns)
    return (
        f"SELECT {columns} FROM {GOLD_MANIFEST_FQN} "
        f"WHERE source_batch_id = {_sql_string(batch_id)} "
        f"AND manifest_version = {_sql_string(manifest_version)} "
        "ORDER BY document_id, document_version, source_version"
    )
