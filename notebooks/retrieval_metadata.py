# Databricks notebook source
# MAGIC %md
# MAGIC # Project retrieval metadata onto verified chunks
# MAGIC
# MAGIC This notebook reuses the read-only snapshot reader and the chunk index, then
# MAGIC projects a small, explicit set of manifest fields onto every chunk. Only
# MAGIC fields used for search, declared scope filtering or source tracing are
# MAGIC copied. A `NULL` service stays `null` with `service_binding = UNASSIGNED`; it
# MAGIC is never turned into an empty service name or a wider scope.
# MAGIC
# MAGIC Projection is a separate pass: rank, score, unit id and span come from the
# MAGIC chunk search and are left untouched. The notebook checks that attaching
# MAGIC metadata preserves the ordering, and publishes a body-free inventory keyed
# MAGIC by unit id and content revision so two revisions of one document cannot
# MAGIC share lineage. It writes no table, index, source file or evaluator record.
# MAGIC A Databricks run is required to claim runtime behavior; local tests only
# MAGIC prove the domain contract.

# COMMAND ----------

# dbutils and spark are injected by the Databricks notebook runtime, not imported.
# ruff: noqa: F821

dbutils.widgets.text("batch_id", "", "Gold retrieval manifest batch ID")
dbutils.widgets.text("manifest_version", "", "Gold retrieval manifest version")
dbutils.widgets.text(
    "expected_snapshot_sha256",
    "",
    "Optional pinned snapshot fingerprint from a previous verified run",
)
dbutils.widgets.text(
    "project_src_path",
    "",
    "Optional repository src directory synced with this notebook",
)
dbutils.widgets.text("as_of_utc", "", "Investigation cutoff with UTC offset")
dbutils.widgets.text("k", "3", "Maximum number of results per query")
dbutils.widgets.text(
    "validity_policy",
    "CURRENT_AT_AS_OF",
    "CURRENT_AT_AS_OF or INCLUDE_HISTORICAL",
)
dbutils.widgets.text("strategy", "section", "section or size")
dbutils.widgets.text("max_bytes", "600", "Byte budget for one chunk")
dbutils.widgets.text("overlap_bytes", "0", "Declared byte overlap between chunks")
dbutils.widgets.text(
    "query_set_path",
    "",
    "Optional local data/ JSON path: [{case_id, query_text}, ...]",
)

# COMMAND ----------

import json
import sys
from datetime import UTC, datetime
from pathlib import Path


def project_source_root() -> Path:
    """Find the synced package without relying on a user-specific workspace path."""
    candidates: list[Path] = []
    override = dbutils.widgets.get("project_src_path").strip()
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for candidate in candidates:
        if (candidate / "synthetic_incidents" / "__init__.py").is_file():
            return candidate
        if (candidate / "src" / "synthetic_incidents" / "__init__.py").is_file():
            return candidate / "src"
    raise RuntimeError(
        "Cannot find synthetic_incidents; sync the repository and set project_src_path"
    )


source_root = project_source_root()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

# COMMAND ----------

from synthetic_incidents.databricks_retrieval_snapshot import DatabricksSnapshotReader
from synthetic_incidents.retrieval_baseline import (
    DEMO_QUERIES,
    BaselineError,
    BaselineQuery,
    QueryScope,
    parse_query_set,
)
from synthetic_incidents.retrieval_chunking import (
    ChunkConfig,
    ChunkError,
    build_chunk_index,
    run_chunk_search,
)
from synthetic_incidents.retrieval_comparison import chunk_error_summary
from synthetic_incidents.retrieval_metadata import (
    METADATA_CONTRACT_VERSION,
    PROJECTED_FIELDS,
    RANK_EFFECT,
    MetadataError,
    attach_chunk_metadata,
    build_metadata_index,
    metadata_error_summary,
    metadata_inventory,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotError,
    SnapshotSelector,
    snapshot_summary,
)
from synthetic_incidents.serialization import format_utc

spark.conf.set("spark.sql.session.timeZone", "UTC")


def load_query_set(raw_path: str) -> tuple[BaselineQuery, ...]:
    """Read only an approved ignored-data path; never accept evaluator fields."""
    if not raw_path:
        return DEMO_QUERIES
    repository_root = source_root.parent if source_root.name == "src" else source_root
    data_root = (repository_root / "data").resolve()
    requested = Path(raw_path)
    if not requested.is_absolute():
        requested = Path.cwd() / requested
    resolved = requested.resolve()
    if not resolved.is_relative_to(data_root) or not resolved.is_file():
        raise BaselineError(
            "SCOPE_INVALID", "SCOPE", "Query set must be a file inside local data/"
        )
    try:
        payload = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise BaselineError(
            "SCOPE_INVALID", "SCOPE", "Query set is not valid JSON"
        ) from None
    return parse_query_set(payload)


def integer_widget(name: str) -> int:
    """Parse a numeric widget without letting a raw ValueError escape the cell."""
    try:
        return int(dbutils.widgets.get(name).strip())
    except ValueError:
        raise ChunkError(
            "SCOPE_INVALID", "CHUNK", f"{name} must be an integer"
        ) from None


def ranking_order(envelope: dict[str, object]) -> list[dict[str, object]]:
    """Observed order only: ids, span and rank, never a raw cross-run score."""
    return [
        {
            "rank": hit["rank"],
            "unit_id": hit["unit"]["unit_id"],
            "content_sha256": hit["document"]["content_sha256"],
            "document_version": hit["document"]["document_version"],
            "byte_start": hit["unit"]["byte_start"],
        }
        for hit in envelope["hits"]
    ]


# COMMAND ----------

try:
    selector = SnapshotSelector(
        batch_id=dbutils.widgets.get("batch_id").strip(),
        manifest_version=dbutils.widgets.get("manifest_version").strip(),
    )
    expected = dbutils.widgets.get("expected_snapshot_sha256").strip().lower() or None
    as_of_utc = dbutils.widgets.get("as_of_utc").strip()
    policy = dbutils.widgets.get("validity_policy").strip()
    k = integer_widget("k")
    chunk_config = ChunkConfig(
        strategy=dbutils.widgets.get("strategy").strip(),
        max_bytes=integer_widget("max_bytes"),
        overlap_bytes=integer_widget("overlap_bytes"),
    )
    queries = load_query_set(dbutils.widgets.get("query_set_path").strip())
    scopes = [
        (
            query.case_id,
            QueryScope(
                query_text=query.text,
                as_of_utc=as_of_utc,
                k=k,
                validity_policy=policy,
            ),
        )
        for query in queries
    ]

    snapshot = DatabricksSnapshotReader(spark, dbutils.fs).read(
        selector, expected_snapshot_sha256=expected
    )
    chunk_index = build_chunk_index(snapshot, chunk_config)
    metadata = build_metadata_index(snapshot, chunk_index)
    created_at_utc = format_utc(datetime.now(UTC))
    run_id = f"metadata-{snapshot.snapshot_sha256[:12]}-{created_at_utc}"

    results = []
    for case_id, scope in scopes:
        chunk_result = run_chunk_search(
            snapshot,
            scope,
            chunk_config,
            run_id=run_id,
            index=chunk_index,
            case_id=case_id,
            created_at_utc=created_at_utc,
        )
        projected = attach_chunk_metadata(chunk_result, metadata)
        if ranking_order(chunk_result) != ranking_order(projected):
            raise MetadataError(
                "METADATA_RANK_CHANGED",
                "METADATA",
                "Projection changed the observed chunk ordering",
            )
        results.append(
            {
                "case_id": case_id,
                "ranking": ranking_order(projected),
                "projected": projected,
            }
        )

    payload = {
        "snapshot": snapshot_summary(snapshot),
        "chunk_config": {
            **chunk_config.values,
            "unit_config_sha256": chunk_index.unit_config_sha256,
        },
        "metadata_config": {
            "metadata_contract_version": METADATA_CONTRACT_VERSION,
            "metadata_sha256": metadata.metadata_sha256,
            "projected_fields": sorted(PROJECTED_FIELDS),
            "rank_effect": RANK_EFFECT,
            "note": (
                "Metadata describes scope and source only; filters decide "
                "eligibility and ranking orders eligible units."
            ),
        },
        "inventory": metadata_inventory(metadata),
        "queries": [{"case_id": case_id} for case_id, _ in scopes],
        "results": results,
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
except (SnapshotError, BaselineError, ChunkError, MetadataError) as error:
    if isinstance(error, MetadataError):
        print(json.dumps(metadata_error_summary(error), sort_keys=True))
    else:
        print(json.dumps(chunk_error_summary(error), sort_keys=True))
    raise

# COMMAND ----------

dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
