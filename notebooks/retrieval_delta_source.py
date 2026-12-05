# Databricks notebook source
# MAGIC %md
# MAGIC # Prepare a project-owned Delta chunk source (conditional native path)
# MAGIC
# MAGIC This notebook reuses the **already verified** retrieval snapshot, the byte-exact
# MAGIC chunk index and the body-free metadata projection, then builds a deterministic
# MAGIC Delta source table owned by the project. It is the offline preparation step for
# MAGIC a conditional AI Search Delta Sync index.
# MAGIC
# MAGIC Defaults are safe: `dry_run = true` and `authorize_write = false` print the
# MAGIC planned DDL/DML, hashes, CDF requirement and native readiness contract without
# MAGIC changing a table. A write runs only when both switches are changed explicitly,
# MAGIC and only into `ai_incident_commander.gold_layer.retrieval_chunks_*`.
# MAGIC
# MAGIC The notebook **never** creates an endpoint or index, starts a sync, runs an
# MAGIC embedding or queries AI Search. It never reads the corpus Volume on behalf of an
# MAGIC index and never modifies the S02 manifest, corpus files or foreign indexes.
# MAGIC Native creation/sync/query, and any endpoint change, remain separate authorized
# MAGIC steps with their own evidence. A proposed endpoint name is configuration, not
# MAGIC permission: the planner stays blocked until an authorization reference is given.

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
dbutils.widgets.text("strategy", "section", "section or size")
dbutils.widgets.text("max_bytes", "600", "Byte budget for one chunk")
dbutils.widgets.text("overlap_bytes", "0", "Declared byte overlap between chunks")
dbutils.widgets.text(
    "target_table",
    "ai_incident_commander.gold_layer.retrieval_chunks_lab",
    "Project-owned Delta chunk source (gold_layer, retrieval_chunks_* only)",
)
dbutils.widgets.text("endpoint_type", "STANDARD", "STANDARD or STORAGE_OPTIMIZED")
dbutils.widgets.text("sync_mode", "TRIGGERED", "TRIGGERED or CONTINUOUS")
dbutils.widgets.text(
    "endpoint_name",
    "",
    "Optional endpoint chosen by the owner; empty means not configured",
)
dbutils.widgets.text(
    "index_name",
    "",
    "Optional project index FQN; empty means not configured",
)
dbutils.widgets.text(
    "embedding_model_endpoint_name",
    "",
    "Optional managed embedding endpoint used by the future index",
)
dbutils.widgets.text(
    "authorization_ref",
    "",
    "Explicit owner/user decision reference for the native resource",
)
dbutils.widgets.text("dry_run", "true", "true prints the plan only")
dbutils.widgets.text(
    "authorize_write",
    "false",
    "true permits writing the owned source table (not the index)",
)
dbutils.widgets.text(
    "observed_index_state",
    "",
    "Optional read-only index state (ONLINE/READY/...) from an authorized check",
)
dbutils.widgets.text(
    "expected_source_table_version",
    "",
    "Optional Delta version the index must be locked to; blank uses the latest table version",
)
dbutils.widgets.text(
    "observed_source_table_version",
    "",
    "Optional Delta version the index reports it was synced from",
)
dbutils.widgets.text(
    "observed_indexed_row_count", "", "Optional indexed row count reported by the index"
)
dbutils.widgets.text(
    "observed_synced_snapshot_sha256",
    "",
    "Optional snapshot fingerprint reported by the index",
)
dbutils.widgets.text(
    "observed_synced_unit_config_sha256",
    "",
    "Optional unit-config hash reported by the index",
)
dbutils.widgets.text(
    "observed_synced_at_utc", "", "Optional sync timestamp with UTC offset"
)

# COMMAND ----------

import json
import sys
from pathlib import Path

from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def project_source_root() -> Path:
    """Find the synced package without relying on a user-specific workspace path."""
    configured = dbutils.widgets.get("project_src_path").strip()
    if configured:
        return Path(configured)
    current = Path.cwd().resolve()
    for candidate in [current, *current.parents]:
        if (candidate / "synthetic_incidents").is_dir():
            return candidate / "src"
        if (candidate / "src" / "synthetic_incidents").is_dir():
            return candidate / "src"
    raise RuntimeError("Set project_src_path to the synced repository src directory")


source_root = project_source_root()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

# COMMAND ----------

from synthetic_incidents.databricks_retrieval_snapshot import DatabricksSnapshotReader
from synthetic_incidents.retrieval_chunking import (
    ChunkConfig,
    ChunkError,
    build_chunk_index,
)
from synthetic_incidents.retrieval_delta_cdf import evaluate_cdf
from synthetic_incidents.retrieval_delta_contract import (
    STAGING_VIEW,
    DeltaSourceError,
)
from synthetic_incidents.retrieval_delta_source import (
    DeltaSourceTarget,
    TargetState,
    build_source_plan,
    delta_source_error_summary,
    evaluate_target_state,
    render_create_table_sql,
    render_enable_cdf_sql,
    render_merge_sql,
    render_verification_sql,
    source_plan_summary,
    spark_schema_fields,
    to_spark_record,
)
from synthetic_incidents.retrieval_metadata import MetadataError, build_metadata_index
from synthetic_incidents.retrieval_native_index import (
    IndexExpectation,
    IndexObservation,
    NativeIndexConfig,
    check_index_readiness,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotError,
    SnapshotSelector,
    snapshot_summary,
)

spark.conf.set("spark.sql.session.timeZone", "UTC")


def boolean_widget(name: str) -> bool:
    value = dbutils.widgets.get(name).strip().lower()
    if value not in {"true", "false"}:
        raise DeltaSourceError(
            "SCOPE_INVALID", "WIDGET", f"Widget {name} must be true or false"
        )
    return value == "true"


def integer_widget(name: str) -> int:
    raw = dbutils.widgets.get(name).strip()
    try:
        return int(raw)
    except ValueError:
        raise DeltaSourceError(
            "SCOPE_INVALID", "WIDGET", f"Widget {name} must be an integer"
        ) from None


def optional_widget(name: str) -> str | None:
    value = dbutils.widgets.get(name).strip()
    return value or None


def error_envelope(error: Exception) -> dict[str, object]:
    """Keep snapshot/chunk/metadata failures body-free at the notebook boundary."""
    if isinstance(error, DeltaSourceError):
        return delta_source_error_summary(error)
    return {
        "status": "ERROR",
        "reason_codes": [getattr(error, "reason_code", "ENGINE_FAILURE")],
        "stage": getattr(error, "stage", "SOURCE"),
        "resource_actions_executed": False,
    }


def spark_type(sql_type: str):
    """Map the module schema to Spark types without duplicating names by hand."""
    mapping = {
        "STRING": StringType(),
        "INT": IntegerType(),
        "TIMESTAMP": TimestampType(),
        "ARRAY<STRING>": ArrayType(StringType()),
    }
    return mapping[sql_type]


def spark_schema() -> StructType:
    return StructType(
        [
            StructField(field["name"], spark_type(field["sql_type"]), field["nullable"])
            for field in spark_schema_fields()
        ]
    )


def load_target_state(target: DeltaSourceTarget, exists: bool) -> TargetState:
    """Read only the project table; never inspect or change a foreign resource."""
    if not exists:
        return TargetState(exists=False)
    try:
        counts = (
            spark.sql(
                "SELECT COUNT(*) AS row_count, "
                "COUNT(DISTINCT `unit_id`) AS unique_units, "
                "COUNT(DISTINCT `snapshot_sha256`) AS snapshot_versions, "
                "COUNT(DISTINCT `unit_config_sha256`) AS unit_config_versions "
                f"FROM {target.quoted_fqn}"
            )
            .collect()[0]
            .asDict()
        )
        snapshot_versions: tuple[str, ...] = ()
        if int(counts["snapshot_versions"]) > 0:
            snapshot_versions = tuple(
                str(row.asDict()["snapshot_sha256"])
                for row in spark.sql(
                    f"SELECT DISTINCT `snapshot_sha256` FROM {target.quoted_fqn}"
                ).collect()
            )
        unit_config_versions: tuple[str, ...] = ()
        if int(counts["unit_config_versions"]) > 0:
            unit_config_versions = tuple(
                str(row.asDict()["unit_config_sha256"])
                for row in spark.sql(
                    f"SELECT DISTINCT `unit_config_sha256` FROM {target.quoted_fqn}"
                ).collect()
            )
        history = spark.sql(f"DESCRIBE HISTORY {target.quoted_fqn} LIMIT 1").collect()
        latest_version = int(history[0].asDict()["version"]) if history else None
        properties = {
            str(row.asDict()["key"]): str(row.asDict()["value"])
            for row in spark.sql(f"SHOW TBLPROPERTIES {target.quoted_fqn}").collect()
        }
        return TargetState(
            exists=True,
            row_count=int(counts["row_count"]),
            unique_units=int(counts["unique_units"]),
            snapshot_versions=snapshot_versions,
            unit_config_versions=unit_config_versions,
            latest_delta_version=latest_version,
            properties=properties,
        )
    except Exception:  # noqa: BLE001 - surface a safe reason only
        raise DeltaSourceError(
            "TARGET_INSPECTION_FAILED",
            "TARGET",
            "The project source table could not be inspected",
        ) from None


def read_readiness(
    config: NativeIndexConfig,
    plan,
    state: TargetState,
) -> dict[str, object]:
    """Use only observed values; never query an endpoint or index from this cell."""
    observed = [
        optional_widget(name)
        for name in (
            "observed_index_state",
            "observed_source_table_version",
            "observed_indexed_row_count",
            "observed_synced_snapshot_sha256",
            "observed_synced_unit_config_sha256",
        )
    ]
    expected_text = optional_widget("expected_source_table_version")
    try:
        expected_version = (
            int(expected_text)
            if expected_text is not None
            else state.latest_delta_version
        )
    except ValueError:
        raise DeltaSourceError(
            "READINESS_INVALID",
            "READINESS",
            "The expected source version must be an integer",
        ) from None
    expected = {
        "index_fqn": config.index_name,
        "source_table": plan.target.fqn,
        "source_table_version": expected_version,
        "snapshot_sha256": plan.snapshot_sha256,
        "unit_config_sha256": plan.unit_config_sha256,
        "row_count": plan.row_count,
    }
    if not config.configured:
        return {"status": "NOT_CONFIGURED", "expected_contract": expected}
    if not any(observed):
        return {"status": "NOT_OBSERVED", "expected_contract": expected}
    observed_text = optional_widget("observed_source_table_version")
    try:
        observed_version = int(observed_text) if observed_text is not None else None
    except ValueError:
        raise DeltaSourceError(
            "READINESS_INVALID",
            "READINESS",
            "The observed version must be an integer",
        ) from None
    row_text = optional_widget("observed_indexed_row_count")
    try:
        row_count = int(row_text) if row_text is not None else None
    except ValueError:
        raise DeltaSourceError(
            "READINESS_INVALID",
            "READINESS",
            "The observed row count must be an integer",
        ) from None
    observation = IndexObservation(
        index_fqn=config.index_name,
        state=optional_widget("observed_index_state") or "UNKNOWN",
        source_table=plan.target.fqn,
        source_table_version=observed_version,
        indexed_row_count=row_count,
        snapshot_sha256=optional_widget("observed_synced_snapshot_sha256"),
        unit_config_sha256=optional_widget("observed_synced_unit_config_sha256"),
        synced_at_utc=optional_widget("observed_synced_at_utc"),
    )
    expectation = IndexExpectation.from_plan(
        plan,
        config.index_name,
        source_table_version=expected_version,
    )
    return check_index_readiness(expectation, observation)


# COMMAND ----------

try:
    batch_id = dbutils.widgets.get("batch_id").strip()
    manifest_version = dbutils.widgets.get("manifest_version").strip()
    if not batch_id or not manifest_version:
        raise DeltaSourceError(
            "SCOPE_INVALID", "WIDGET", "batch_id and manifest_version are required"
        )
    strategy = dbutils.widgets.get("strategy").strip()
    chunk_config = ChunkConfig(
        strategy=strategy,
        max_bytes=integer_widget("max_bytes"),
        overlap_bytes=integer_widget("overlap_bytes"),
    )
    target = DeltaSourceTarget.from_fqn(dbutils.widgets.get("target_table"))
    config = NativeIndexConfig(
        endpoint_name=optional_widget("endpoint_name"),
        index_name=optional_widget("index_name"),
        endpoint_type=dbutils.widgets.get("endpoint_type").strip(),
        sync_mode=dbutils.widgets.get("sync_mode").strip(),
        embedding_model_endpoint_name=optional_widget("embedding_model_endpoint_name"),
        authorization_ref=optional_widget("authorization_ref"),
    )
    dry_run = boolean_widget("dry_run")
    authorize_write = boolean_widget("authorize_write")

    snapshot = DatabricksSnapshotReader(spark, dbutils.fs).read(
        SnapshotSelector(batch_id, manifest_version),
        expected_snapshot_sha256=optional_widget("expected_snapshot_sha256"),
    )
    chunk_index = build_chunk_index(snapshot, chunk_config)
    metadata = build_metadata_index(snapshot, chunk_index)
    plan = build_source_plan(
        snapshot,
        chunk_index,
        metadata,
        target,
        endpoint_type=config.endpoint_type,
    )
    try:
        target_exists = spark.catalog.tableExists(target.fqn)
    except Exception:  # noqa: BLE001 - surface a safe reason only
        raise DeltaSourceError(
            "TARGET_INSPECTION_FAILED",
            "TARGET",
            "The project source table existence could not be read",
        ) from None
    state = load_target_state(target, target_exists)
    decision = evaluate_target_state(plan, state)
    native = config.plan(plan)
    readiness = read_readiness(config, plan, state)

    output: dict[str, object] = {
        "status": "DRY_RUN" if dry_run else "WRITE_REQUESTED",
        "snapshot": snapshot_summary(snapshot),
        "chunk_config": {
            "values": chunk_config.values,
            "unit_config_sha256": chunk_config.unit_config_sha256,
        },
        "source": source_plan_summary(plan, native=native, readiness=readiness),
        "target_state": {
            "exists": state.exists,
            "row_count": state.row_count,
            "unique_units": state.unique_units,
            "snapshot_versions": list(state.snapshot_versions),
            "unit_config_versions": list(state.unit_config_versions),
            "latest_delta_version": state.latest_delta_version,
            "cdf": evaluate_cdf(plan.cdf, state.properties),
        },
        "target_decision": decision,
        "write_authorized": authorize_write,
        "resource_actions_executed": False,
    }

    if not dry_run:
        if not authorize_write:
            raise DeltaSourceError(
                "WRITE_NOT_AUTHORIZED",
                "WRITE",
                "Set authorize_write=true only after the owner approves this table",
            )
        if not decision["can_write"]:
            raise DeltaSourceError(
                str(decision["reason"] or "TARGET_BLOCKED"),
                "WRITE",
                "The target guard stopped before any write",
            )
        if decision["decision"] == "CREATE":
            spark.sql(render_create_table_sql(plan))
        elif decision["decision"] == "ENABLE_CDF":
            spark.sql(render_enable_cdf_sql(plan))

        if decision["decision"] not in {"IDEMPOTENT"}:
            frame = spark.createDataFrame(
                [to_spark_record(row) for row in plan.rows],
                schema=spark_schema(),
            )
            frame.createOrReplaceTempView(STAGING_VIEW)
            spark.sql(render_merge_sql(plan))

        readback = spark.sql(render_verification_sql(plan)).collect()[0].asDict()
        if (
            int(readback["row_count"]) != plan.row_count
            or int(readback["unique_units"]) != plan.row_count
            or int(readback["snapshot_versions"]) != 1
            or int(readback["unit_config_versions"]) != 1
        ):
            raise DeltaSourceError(
                "READBACK_MISMATCH",
                "WRITE",
                "The written source does not match the locked plan",
            )
        history = spark.sql(f"DESCRIBE HISTORY {target.quoted_fqn} LIMIT 1").collect()
        output["status"] = "WRITTEN"
        output["resource_actions_executed"] = True
        output["readback"] = readback
        output["source_table_version"] = (
            int(history[0].asDict()["version"]) if history else None
        )
        output["next_step"] = (
            "Index creation, sync and query are separate authorized steps; "
            "lock the index to this source table version and re-check readiness."
        )

    print(json.dumps(output, sort_keys=True, default=str))
except (SnapshotError, ChunkError, MetadataError, DeltaSourceError) as error:
    print(json.dumps(error_envelope(error), sort_keys=True))
    raise

# COMMAND ----------

dbutils.notebook.exit(json.dumps(output, sort_keys=True, default=str))
