# Databricks notebook source
# MAGIC %md
# MAGIC # Baseline lexical retrieval over one verified snapshot
# MAGIC
# MAGIC This notebook calls the read-only snapshot notebook's shared reader, then
# MAGIC scores every verified `DOCUMENT` with a published formula: the count of
# MAGIC distinct query terms that also occur in the body. Metadata never changes
# MAGIC the score; no term overlap returns an empty result rather than a padded top-k.
# MAGIC
# MAGIC All eligibility guards (snapshot selector, allowlist, URI, hash, availability,
# MAGIC validity, scope filters and revision disambiguation) run before ranking.
# MAGIC Nothing here creates an index, writes data, sends a prompt to a model, reads
# MAGIC evaluator data, or verifies native AI Search. A Databricks run is required to
# MAGIC claim workspace behavior; local tests only prove the domain contract.
# MAGIC
# MAGIC The default question set is synthetic inline text for a dry run. To compare
# MAGIC real public questions, point `query_set_path` at a JSON list under this
# MAGIC repository's ignored `data/` directory containing only `case_id` and
# MAGIC `query_text`; expected evidence and private labels are deliberately rejected.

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
    error_summary,
    parse_query_set,
    run_baseline,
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


# COMMAND ----------

try:
    selector = SnapshotSelector(
        batch_id=dbutils.widgets.get("batch_id").strip(),
        manifest_version=dbutils.widgets.get("manifest_version").strip(),
    )
    expected = dbutils.widgets.get("expected_snapshot_sha256").strip().lower() or None
    as_of_utc = dbutils.widgets.get("as_of_utc").strip()
    policy = dbutils.widgets.get("validity_policy").strip()
    raw_k = dbutils.widgets.get("k").strip()
    try:
        k = int(raw_k)
    except ValueError:
        raise BaselineError("SCOPE_INVALID", "SCOPE", "k must be an integer") from None
    queries = load_query_set(dbutils.widgets.get("query_set_path").strip())

    snapshot = DatabricksSnapshotReader(spark, dbutils.fs).read(
        selector, expected_snapshot_sha256=expected
    )
    created_at_utc = format_utc(datetime.now(UTC))
    run_id = f"baseline-{snapshot.snapshot_sha256[:12]}-{created_at_utc}"
    results = []
    for query in queries:
        scope = QueryScope(
            query_text=query.text,
            as_of_utc=as_of_utc,
            k=k,
            validity_policy=policy,
        )
        results.append(
            run_baseline(
                snapshot,
                scope,
                run_id=run_id,
                case_id=query.case_id,
                created_at_utc=created_at_utc,
            )
        )

    payload = {
        "snapshot": snapshot_summary(snapshot),
        "queries": [{"case_id": query.case_id} for query in queries],
        "results": results,
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
except (SnapshotError, BaselineError) as error:
    print(json.dumps(error_summary(error), sort_keys=True))
    raise

# COMMAND ----------

dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
