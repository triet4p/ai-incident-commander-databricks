# Databricks notebook source
# MAGIC %md
# MAGIC # Lọc ứng viên truy hồi theo scope và thời điểm
# MAGIC
# MAGIC Notebook dùng lại snapshot đã xác minh, chỉ số đoạn và metadata chiếu ở các
# MAGIC bước trước. Với mỗi case, nó chạy cùng một câu hỏi/cutoff/`k`/policy ở hai scope:
# MAGIC scope rộng (không filter) và scope hẹp do widget khai báo. Chỉ filter thay đổi;
# MAGIC đơn vị, scoring và tie-break giữ nguyên. Bước lọc trước xếp hạng chỉ giữ tài
# MAGIC liệu đã khả dụng tại cutoff, còn hiệu lực và khớp service/kind/topic.
# MAGIC
# MAGIC Notebook cũng tạo một **mô phỏng lọc sau xếp hạng** từ kết quả scope rộng để
# MAGIC ghi trung thực trường hợp dịch vụ chỉ lọc được sau retrieval hoặc trả thiếu
# MAGIC `k`: hit ngoài scope bị bỏ, không lấy thêm hit thay thế, rank gốc được giữ.
# MAGIC Đây là phép thử cục bộ, **không phải bằng chứng AI Search native**.
# MAGIC Mọi output ở đây là metadata/khóa/span, không có body hay nhãn chấm.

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
    "filter_case_path",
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
    NATIVE_CAPABILITY_CLAIM,
    POSTFILTER_RECALL_NOTE,
    PRE_RANKING_STAGE,
    FilterError,
    compare_filter_scopes,
    filter_candidates,
    filter_error_summary,
    run_filtered_chunk_search,
    simulate_postfilter,
)
from synthetic_incidents.retrieval_metadata import (
    MetadataError,
    build_metadata_index,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotError,
    SnapshotSelector,
    snapshot_summary,
)
from synthetic_incidents.serialization import format_utc

spark.conf.set("spark.sql.session.timeZone", "UTC")

# Synthetic inline cases: a query and a declared scope, never expected evidence.
DEMO_FILTER_CASES = (
    {
        "case_id": "scope-service",
        "query_text": "checkout latency",
        "filters": {"service_id": "svc_checkout"},
    },
    {
        "case_id": "scope-kind",
        "query_text": "checkout latency",
        "filters": {"document_kinds": ["RUNBOOK"]},
    },
    {
        "case_id": "scope-unassigned",
        "query_text": "runbook onboarding",
        "filters": {"service_id": None},
    },
)

_CASE_FIELDS = frozenset({"case_id", "query_text", "filters"})


def load_filter_cases(raw_path: str) -> tuple[dict[str, object], ...]:
    """Read only an allowed local data/ JSON file of questions and scope filters."""
    if not raw_path:
        return DEMO_FILTER_CASES
    repository_root = source_root.parent if source_root.name == "src" else source_root
    data_root = (repository_root / "data").resolve()
    requested = Path(raw_path)
    if not requested.is_absolute():
        requested = Path.cwd() / requested
    resolved = requested.resolve()
    if not resolved.is_relative_to(data_root) or not resolved.is_file():
        raise FilterError(
            "SCOPE_INVALID", "FILTER", "Cases must be a file inside data/"
        )
    try:
        payload = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise FilterError(
            "SCOPE_INVALID", "FILTER", "Case file is not valid JSON"
        ) from None
    if not isinstance(payload, list) or not payload:
        raise FilterError(
            "SCOPE_INVALID", "FILTER", "Case file must be a non-empty list"
        )
    cases: list[dict[str, object]] = []
    for entry in payload:
        if not isinstance(entry, dict) or set(entry) - _CASE_FIELDS:
            raise FilterError(
                "SCOPE_INVALID", "FILTER", "A case has unsupported fields"
            )
        if not isinstance(entry.get("case_id"), str) or not isinstance(
            entry.get("query_text"), str
        ):
            raise FilterError("SCOPE_INVALID", "FILTER", "A case lacks a question")
        if "filters" in entry and not isinstance(entry["filters"], dict):
            raise FilterError("SCOPE_INVALID", "FILTER", "Filters must be an object")
        cases.append(dict(entry))
    return tuple(cases)


def integer_widget(name: str) -> int:
    """Parse a numeric widget without letting a raw ValueError escape the cell."""
    try:
        return int(dbutils.widgets.get(name).strip())
    except ValueError:
        raise FilterError(
            "SCOPE_INVALID", "FILTER", f"{name} must be an integer"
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
    cases = load_filter_cases(dbutils.widgets.get("filter_case_path").strip())

    snapshot = DatabricksSnapshotReader(spark, dbutils.fs).read(
        selector, expected_snapshot_sha256=expected
    )
    chunk_index = build_chunk_index(snapshot, chunk_config)
    metadata = build_metadata_index(snapshot, chunk_index)
    created_at_utc = format_utc(datetime.now(UTC))
    run_id = f"filters-{snapshot.snapshot_sha256[:12]}-{created_at_utc}"

    results = []
    for case in cases:
        case_id = str(case["case_id"])
        query_text = str(case["query_text"])
        filters = dict(case.get("filters", {}))
        broad_scope = QueryScope(
            query_text=query_text, as_of_utc=as_of_utc, k=k, validity_policy=policy
        )
        narrow_scope = QueryScope(
            query_text=query_text,
            as_of_utc=as_of_utc,
            k=k,
            validity_policy=policy,
            filters=filters,
        )
        candidates = filter_candidates(snapshot, narrow_scope)
        broad = run_filtered_chunk_search(
            snapshot,
            broad_scope,
            chunk_config,
            run_id=run_id,
            index=chunk_index,
            metadata=metadata,
            case_id=case_id,
            created_at_utc=created_at_utc,
        )
        narrow = run_filtered_chunk_search(
            snapshot,
            narrow_scope,
            chunk_config,
            run_id=run_id,
            index=chunk_index,
            metadata=metadata,
            case_id=case_id,
            created_at_utc=created_at_utc,
        )
        postfiltered = simulate_postfilter(broad, narrow_scope)
        if not set(unit_keys(postfiltered)) <= set(unit_keys(narrow)):
            raise FilterError(
                "FILTER_LEAK", "FILTER", "A post-filtered hit was not eligible"
            )
        results.append(
            {
                "case_id": case_id,
                "candidates": {
                    "status": candidates.status,
                    "reason_codes": list(candidates.reason_codes),
                    "counts": dict(candidates.counts),
                },
                "broad_status": broad["status"],
                "narrow_status": narrow["status"],
                "postfiltered_status": postfiltered["status"],
                "broad_filter_stage": broad["filter_stage"],
                "narrow_filter_stage": narrow["filter_stage"],
                "postfilter_stage": postfiltered["filter_stage"],
                "broad_hits": unit_keys(broad),
                "narrow_hits": unit_keys(narrow),
                "postfiltered_hits": unit_keys(postfiltered),
                "comparison": compare_filter_scopes(
                    broad, narrow, postfiltered=postfiltered
                )["filter_comparison"],
            }
        )

    payload = {
        "snapshot": snapshot_summary(snapshot),
        "chunk_config": {
            **chunk_config.values,
            "unit_config_sha256": chunk_index.unit_config_sha256,
        },
        "filter_config": {
            "contract_version": FILTER_CONTRACT_VERSION,
            "pre_ranking_stage": PRE_RANKING_STAGE,
            "native_capability_claim": NATIVE_CAPABILITY_CLAIM,
            "postfilter_recall_note": POSTFILTER_RECALL_NOTE,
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
) as error:
    print(json.dumps(filter_error_summary(error), sort_keys=True))
    raise

# COMMAND ----------

dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
