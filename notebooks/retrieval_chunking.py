# Databricks notebook source
# MAGIC %md
# MAGIC # Byte-exact chunking over one verified snapshot
# MAGIC
# MAGIC This notebook reuses the read-only snapshot reader and cuts each verified
# MAGIC document into chunks under an explicitly hashed configuration. Every chunk
# MAGIC is a half-open byte span over the verified file bytes; its text hash is
# MAGIC recomputed from that span, and its id depends only on document identity,
# MAGIC content hash, span and chunk configuration.
# MAGIC
# MAGIC The second half compares the document baseline with the chunk search on the
# MAGIC **same** snapshot, question, cutoff, `k`, filters and ranking configuration.
# MAGIC Only the evidence unit changes. The output records that single changed
# MAGIC factor and deliberately computes no quality metric: scores are within-run
# MAGIC only and overlapping chunks can repeat the same evidence.
# MAGIC
# MAGIC No index, Delta table, prompt, evaluator label or source file is written.
# MAGIC A Databricks run is required to claim workspace behavior; local tests only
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
    BASELINE_ENGINE_ID,
    DEMO_QUERIES,
    RANKING_CONFIG_SHA256,
    UNIT_CONFIG_SHA256,
    BaselineError,
    BaselineQuery,
    QueryScope,
    parse_query_set,
)
from synthetic_incidents.retrieval_chunking import (
    CHUNK_ENGINE_ID,
    ChunkConfig,
    ChunkError,
    build_chunk_index,
    chunk_inventory,
)
from synthetic_incidents.retrieval_comparison import (
    chunk_error_summary,
    compare_document_and_chunk,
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
    created_at_utc = format_utc(datetime.now(UTC))
    run_id = f"chunk-{snapshot.snapshot_sha256[:12]}-{created_at_utc}"

    results = [
        {
            "case_id": case_id,
            **compare_document_and_chunk(
                snapshot,
                scope,
                chunk_config,
                run_id=run_id,
                index=chunk_index,
                case_id=case_id,
                created_at_utc=created_at_utc,
            ),
        }
        for case_id, scope in scopes
    ]
    comparison_record = {
        "frozen_at_utc": created_at_utc,
        "comparison_ids": [
            item["comparison"]["comparison_id"] for item in results
        ],
        "snapshot": snapshot_summary(snapshot),
        "queries": [
            {
                "case_id": case_id,
                "query_id": scope.query_id,
                "query_text_sha256": scope.text_sha256,
                "as_of_utc": scope.as_of_utc,
                "validity_policy": scope.validity_policy,
                "filters": dict(scope.filters),
                "k": scope.k,
            }
            for case_id, scope in scopes
        ],
        "configs": {
            "document": {
                "engine_id": BASELINE_ENGINE_ID,
                "unit_kind": "DOCUMENT",
                "unit_config_sha256": UNIT_CONFIG_SHA256,
                "ranking_config_sha256": RANKING_CONFIG_SHA256,
                "score_kind": "LEXICAL",
            },
            "chunk": {
                "engine_id": CHUNK_ENGINE_ID,
                "unit_kind": "CHUNK",
                "unit_config_sha256": chunk_config.unit_config_sha256,
                "chunk_config": chunk_config.values,
                "ranking_config_sha256": RANKING_CONFIG_SHA256,
                "score_kind": "LEXICAL",
            },
        },
        "change_log": "UNIT_KIND_ONLY",
        "scoring_status": "STRUCTURAL_ONLY",
        "metrics": "NOT_COMPUTED",
        "matching_rule_version": "span-containment-v1",
        "note": (
            "Only the evidence unit changed. Later independent scoring must use "
            "the frozen private expectations and deduplicate overlapping chunks."
        ),
    }

    payload = {
        "snapshot": snapshot_summary(snapshot),
        "chunk_config": {
            **chunk_config.values,
            "unit_config_sha256": chunk_config.unit_config_sha256,
        },
        "documents": chunk_inventory(snapshot, chunk_index),
        "comparison_record": comparison_record,
        "queries": [{"case_id": case_id} for case_id, _ in scopes],
        "results": results,
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
except (SnapshotError, BaselineError, ChunkError) as error:
    print(json.dumps(chunk_error_summary(error), sort_keys=True))
    raise

# COMMAND ----------

dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
