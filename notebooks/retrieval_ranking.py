# Databricks notebook source
# MAGIC %md
# MAGIC # Tách thay đổi xếp hạng khỏi lọc ứng viên
# MAGIC
# MAGIC Notebook lấy lại snapshot đã xác minh, chỉ số đoạn và metadata đã chiếu ở các
# MAGIC bước trước, rồi áp **hai lần xếp hạng trên đúng một tập ứng viên đã lọc**.
# MAGIC Lần một dùng điểm lexical đã khóa từ baseline; lần hai là pass thứ hai, tính
# MAGIC lại điểm với bonus cho các term truy vấn đứng liền nhau và sắp xếp lại.
# MAGIC Filter/cutoff/`k`/đơn vị/spans không đổi; không lấy thêm ứng viên, không gọi
# MAGIC native reranker và không suy kết luận chất lượng từ thứ tự quan sát được.
# MAGIC Output chỉ là khóa, span, số đếm và bảng đối chiếu, không có body hay nhãn.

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
dbutils.widgets.text("strategy", "section", "section or size, as in the chunk step")
dbutils.widgets.text("max_bytes", "600", "Byte budget for one chunk")
dbutils.widgets.text("overlap_bytes", "0", "Declared byte overlap between chunks")
dbutils.widgets.text(
    "ranking_case_path",
    "",
    "Optional local data/ JSON path: [{case_id, query_text, filters}, ...]",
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
from synthetic_incidents.retrieval_baseline import BaselineError, QueryScope
from synthetic_incidents.retrieval_chunking import (
    ChunkConfig,
    ChunkError,
    build_chunk_index,
)
from synthetic_incidents.retrieval_filters import (
    FILTER_CONTRACT_VERSION,
    PRE_RANKING_STAGE,
    FilterError,
    filter_candidates,
)
from synthetic_incidents.retrieval_metadata import (
    MetadataError,
    attach_chunk_metadata,
    build_metadata_index,
)
from synthetic_incidents.retrieval_ranking import (
    CONTROL_STRATEGY,
    EVIDENCE_COUNT_RULE,
    NATIVE_RERANKER_CLAIM,
    RANKING_CONTRACT_VERSION,
    RERANK_STRATEGY,
    RankingError,
    build_ranked_pool,
    compare_ranking_pools,
    ranking_envelope,
    ranking_error_summary,
    rerank_candidates,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotError,
    SnapshotSelector,
    snapshot_summary,
)
from synthetic_incidents.serialization import format_utc

spark.conf.set("spark.sql.session.timeZone", "UTC")

# Synthetic inline questions and declared scopes only; no expected evidence.
DEMO_RANKING_CASES = (
    {
        "case_id": "rank-adjacent",
        "query_text": "checkout latency",
        "filters": {},
    },
    {
        "case_id": "rank-single-term",
        "query_text": "checkout",
        "filters": {},
    },
    {
        "case_id": "rank-scoped",
        "query_text": "checkout latency",
        "filters": {"document_kinds": ["RUNBOOK"]},
    },
)

_CASE_FIELDS = frozenset({"case_id", "query_text", "filters"})


def load_ranking_cases(raw_path: str) -> tuple[dict[str, object], ...]:
    """Read only an allowed local data/ JSON file of questions and scope filters."""
    if not raw_path:
        return DEMO_RANKING_CASES
    repository_root = source_root.parent if source_root.name == "src" else source_root
    data_root = (repository_root / "data").resolve()
    requested = Path(raw_path)
    if not requested.is_absolute():
        requested = Path.cwd() / requested
    resolved = requested.resolve()
    if not resolved.is_relative_to(data_root) or not resolved.is_file():
        raise RankingError(
            "SCOPE_INVALID", "RANKING", "Cases must be a file inside data/"
        )
    try:
        payload = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise RankingError(
            "SCOPE_INVALID", "RANKING", "Case file is not valid JSON"
        ) from None
    if not isinstance(payload, list) or not payload:
        raise RankingError(
            "SCOPE_INVALID", "RANKING", "Case file must be a non-empty list"
        )
    cases: list[dict[str, object]] = []
    for entry in payload:
        if not isinstance(entry, dict) or set(entry) - _CASE_FIELDS:
            raise RankingError(
                "SCOPE_INVALID", "RANKING", "A case has unsupported fields"
            )
        if not isinstance(entry.get("case_id"), str) or not isinstance(
            entry.get("query_text"), str
        ):
            raise RankingError("SCOPE_INVALID", "RANKING", "A case lacks a question")
        if "filters" in entry and not isinstance(entry["filters"], dict):
            raise RankingError("SCOPE_INVALID", "RANKING", "Filters must be an object")
        cases.append(dict(entry))
    return tuple(cases)


def integer_widget(name: str) -> int:
    """Parse a numeric widget without letting a raw ValueError escape the cell."""
    try:
        return int(dbutils.widgets.get(name).strip())
    except ValueError:
        raise RankingError(
            "SCOPE_INVALID", "RANKING", f"{name} must be an integer"
        ) from None


def unit_keys(envelope: dict[str, object]) -> list[tuple[object, ...]]:
    """Identity only, so comparisons never depend on raw scores or text."""
    return [
        (
            hit["document"]["document_id"],
            hit["document"]["document_version"],
            hit["document"]["manifest_version"],
            hit["document"]["source_version"],
            hit["unit"]["unit_id"],
            hit["unit"]["byte_start"],
        )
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
    cases = load_ranking_cases(dbutils.widgets.get("ranking_case_path").strip())

    snapshot = DatabricksSnapshotReader(spark, dbutils.fs).read(
        selector, expected_snapshot_sha256=expected
    )
    chunk_index = build_chunk_index(snapshot, chunk_config)
    metadata = build_metadata_index(snapshot, chunk_index)
    created_at_utc = format_utc(datetime.now(UTC))
    run_id = f"ranking-{snapshot.snapshot_sha256[:12]}-{created_at_utc}"

    results = []
    for case in cases:
        case_id = str(case["case_id"])
        scope = QueryScope(
            query_text=str(case["query_text"]),
            as_of_utc=as_of_utc,
            k=k,
            validity_policy=policy,
            filters=dict(case.get("filters", {})),
        )
        candidates = filter_candidates(snapshot, scope)
        control_pool = build_ranked_pool(
            snapshot, scope, chunk_config, chunk_index, strategy=CONTROL_STRATEGY
        )
        reranked_pool = rerank_candidates(control_pool, strategy=RERANK_STRATEGY)
        comparison = compare_ranking_pools(control_pool, reranked_pool)[
            "ranking_comparison"
        ]
        control = ranking_envelope(
            control_pool,
            run_id=run_id,
            case_id=case_id,
            created_at_utc=created_at_utc,
        )
        reranked = ranking_envelope(
            reranked_pool,
            run_id=run_id,
            case_id=case_id,
            created_at_utc=created_at_utc,
        )
        control_before = unit_keys(control)
        reranked_before = unit_keys(reranked)
        control = attach_chunk_metadata(control, metadata)
        reranked = attach_chunk_metadata(reranked, metadata)
        if (
            unit_keys(control) != control_before
            or unit_keys(reranked) != reranked_before
        ):
            raise RankingError(
                "METADATA_RANK_CHANGED", "RANKING", "Metadata changed a ranking order"
            )

        results.append(
            {
                "case_id": case_id,
                "candidates": {
                    "status": candidates.status,
                    "reason_codes": list(candidates.reason_codes),
                    "counts": dict(candidates.counts),
                },
                "control": {
                    "status": control["status"],
                    "ranking": control["ranking"],
                    "hits": unit_keys(control),
                },
                "reranked": {
                    "status": reranked["status"],
                    "ranking": reranked["ranking"],
                    "hits": unit_keys(reranked),
                },
                "evidence_accounting": reranked["evidence_accounting"],
                "comparison": comparison,
            }
        )

    payload = {
        "snapshot": snapshot_summary(snapshot),
        "chunk_config": {
            **chunk_config.values,
            "unit_config_sha256": chunk_index.unit_config_sha256,
        },
        "ranking_config": {
            "contract_version": RANKING_CONTRACT_VERSION,
            "control_strategy": CONTROL_STRATEGY,
            "rerank_strategy": RERANK_STRATEGY,
            "filter_stage": PRE_RANKING_STAGE,
            "filter_contract_version": FILTER_CONTRACT_VERSION,
            "native_reranker_claim": NATIVE_RERANKER_CLAIM,
            "evidence_count_rule": EVIDENCE_COUNT_RULE,
            "as_of_utc": as_of_utc,
            "validity_policy": policy,
            "k": k,
        },
        "cases": results,
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
except (
    SnapshotError,
    BaselineError,
    ChunkError,
    MetadataError,
    FilterError,
    RankingError,
) as error:
    print(json.dumps(ranking_error_summary(error), sort_keys=True))
    raise

# COMMAND ----------

dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
