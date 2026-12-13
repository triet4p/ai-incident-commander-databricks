# Databricks notebook source
# MAGIC %md
# MAGIC # Cross-session investigation memory entry point
# MAGIC
# MAGIC Thin bootstrap over the reviewed investigation core. One notebook, three
# MAGIC explicit modes:
# MAGIC - `preflight` — read-only: resolve the job identity, mint a short-lived
# MAGIC   database credential in memory, connect, and report whether the
# MAGIC   checkpoint schema, table and effective privileges are present.
# MAGIC   The connect is staged (DNS, TCP, TLS, auth) so a failure names the
# MAGIC   closed phase with per-phase timings and the raw error class /
# MAGIC   SQLSTATE / errno — never an error message, token or DSN. The
# MAGIC   resolved login `user` is reported alongside the stage timings. An
# MAGIC   auth-stage failure also carries a closed auth code
# MAGIC   (AUTH_REJECTED, SERVER_CLOSED, LIBPQ_TLS_FAILED or
# MAGIC   AUTH_UNSPECIFIED). Endpoint hosts are tried direct first, then
# MAGIC   pooled; the host actually used is named in the output.
# MAGIC   No checkpoint payload is read and no model is called.
# MAGIC - `write` — run one real investigation turn, then append a checkpoint
# MAGIC   built only from evidence that turn actually delivered, guarded by the
# MAGIC   expected current version. The append is a runtime act, never a tool
# MAGIC   the model can call.
# MAGIC - `resume` — read the current checkpoint and classify it against the
# MAGIC   frozen scope. Only `FOUND_FRESH` proceeds: a fresh investigation turn
# MAGIC   re-delivers evidence through the read-only dispatcher, and every stored
# MAGIC   reference is compared against what that turn delivered before any
# MAGIC   citation from the new session may be used. Any other state loads
# MAGIC   zero bytes and calls no model.
# MAGIC
# MAGIC Credentials exist only in driver memory for the life of one connection;
# MAGIC no token, password or DSN is accepted from a widget, parameter, log or
# MAGIC output. This notebook performs no DDL and grants nothing.

# COMMAND ----------
# ruff: noqa: F821 - dbutils/spark are supplied by the Databricks runtime

dbutils.widgets.text("mode", "preflight", "preflight, write or resume")
dbutils.widgets.text("scope_config_json", "", "Frozen scope mapping JSON; required for write/resume")
dbutils.widgets.text("namespace_alias", "lab-checkpoint", "Logical checkpoint namespace alias")
dbutils.widgets.text("lakebase_endpoint", "projects/s07-memory-lab/branches/production/endpoints/primary", "Full Lakebase endpoint resource name")
dbutils.widgets.text("lakebase_schema", "checkpoint_lab", "Checkpoint schema name")
dbutils.widgets.text("lakebase_table", "checkpoint_records_v1", "Checkpoint table name")
dbutils.widgets.text("checkpoint_ttl_seconds", "86400", "Write TTL seconds (1-604800)")
dbutils.widgets.text("hypotheses_json", "[]", "Writer hypotheses JSON list")
dbutils.widgets.text("run_probe", "false", "Explicit model probe switch (false/true)")
dbutils.widgets.text("run_id", "", "Run id, e.g. run-memory-01")
dbutils.widgets.text("model_adapter_config_id", "", "Approved adapter config name")
dbutils.widgets.text("secret_scope", "", "Secret scope name, never a value")
dbutils.widgets.text("secret_key", "", "Secret key name, never a value")
dbutils.widgets.text("question", "", "Neutral question; empty uses the fixture prompt")
dbutils.widgets.text(
    "max_rounds", "8", "Model rounds per turn (1-64)"
)
dbutils.widgets.text(
    "max_tool_calls", "16", "Tool calls per turn (1-256)"
)
dbutils.widgets.text(
    "max_session_tool_calls", "32", "Total calls across session (1-1024)"
)
dbutils.widgets.text(
    "max_payload_bytes", "262144", "Payload bytes per turn (1-1048576)"
)
dbutils.widgets.text(
    "wall_clock_timeout_s", "300", "Custom: total seconds per turn (1-3600)"
)
dbutils.widgets.text(
    "model_request_timeout_s", "60", "Seconds per model request (1-3600)"
)
dbutils.widgets.text("project_src_path", "", "Optional repository src directory in the Git folder")

# COMMAND ----------

import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path


def _exit(summary: dict[str, object]) -> None:
    dbutils.notebook.exit(json.dumps(summary, sort_keys=True))


def project_source_root() -> Path:
    """Find the synced package without depending on a user-specific path."""
    candidates: list[Path] = []
    override = dbutils.widgets.get("project_src_path").strip()
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for base in candidates:
        package = base / "src" / "incident_investigation"
        if package.is_dir():
            return base / "src"
    raise RuntimeError("PROJECT_SRC_NOT_FOUND: sync src/ into this Git folder")


source_root = project_source_root()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

# COMMAND ----------

from incident_investigation import (
    MLFLOW_AVAILABLE,
    CheckpointRejected,
    ContextMode,
    Hypothesis,
    InMemoryDeliveryRegistry,
    InvestigationEntrypoint,
    InvestigationResponsesAgent,
    InvestigationScope,
    LakebaseCheckpointStore,
    NotebookConfig,
    NotebookRetrievalSource,
    OpenCodeGoChatAdapter,
    RefCandidate,
    RunBudget,
    SparkTimelineSource,
    StoreUnavailable,
    ToolDispatcher,
    attempt_ordered_hosts,
    build_neutral_scenarios,
    build_record,
    classify_auth_error,
    classify_record,
    connect_staged,
    ordered_endpoint_hosts,
    payload_bytes_of,
    preflight_summary,
    raw_error_fields,
    ref_matches_record,
    select_refs,
)
from synthetic_incidents.databricks_retrieval_snapshot import DatabricksSnapshotReader

mode = dbutils.widgets.get("mode").strip().lower()
endpoint_name = dbutils.widgets.get("lakebase_endpoint").strip()
schema_name = dbutils.widgets.get("lakebase_schema").strip()
table_name = dbutils.widgets.get("lakebase_table").strip()
namespace_alias = dbutils.widgets.get("namespace_alias").strip()
if mode not in {"preflight", "write", "resume"}:
    _exit({"stop": "BLOCKED", "reason": "MODE_INVALID"})
if not endpoint_name or not schema_name or not table_name or not namespace_alias:
    _exit({"stop": "BLOCKED", "reason": "LAKEBASE_CONFIG_MISSING"})

# COMMAND ----------
# Credential resolution stays in the driver under the job identity. The SDK
# mints a short-lived database credential for the pinned endpoint; the token
# is used as the PostgreSQL password for one connection and never printed,
# stored in a widget, or returned. Endpoint host and database name are
# resolved from the Lakebase control surface, not from operator input.


def _workspace_client():
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def _resolve_targets(client) -> list[dict[str, str]]:
    endpoint = client.postgres.get_endpoint(endpoint_name)
    hosts = getattr(getattr(endpoint, "status", None), "hosts", None)
    candidates = ordered_endpoint_hosts(
        getattr(hosts, "host", None),
        getattr(hosts, "read_write_pooled_host", None),
    )
    if not candidates:
        raise StoreUnavailable("resolve", "ENDPOINT_HOST_MISSING")
    branch = endpoint_name.rsplit("/endpoints/", 1)[0]
    database_name = ""
    for database in client.postgres.list_databases(branch):
        resource = getattr(database, "name", "") or ""
        if resource:
            database_name = resource.rsplit("/", 1)[-1]
            break
    if not database_name:
        raise StoreUnavailable("resolve", "DATABASE_MISSING")
    me = client.current_user.me()
    user = getattr(me, "user_name", None) or getattr(me, "display_name", None)
    if not user:
        raise StoreUnavailable("resolve", "IDENTITY_MISSING")
    return [
        {
            "host": host,
            "host_kind": kind,
            "dbname": database_name,
            "user": str(user),
        }
        for kind, host in candidates
    ]


def _resolve_target(client) -> dict[str, str]:
    # Primary (direct-first) target only; the pooled fallback is a
    # preflight diagnostic, so write/resume keep the previous host choice.
    return _resolve_targets(client)[0]


def _connect(client, target: dict[str, str]):
    import psycopg

    credential = client.postgres.generate_database_credential(endpoint=endpoint_name)
    token = getattr(credential, "token", None)
    if not token:
        raise StoreUnavailable("resolve", "CREDENTIAL_MINT_FAILED")
    try:
        return psycopg.connect(
            host=target["host"],
            port=5432,
            dbname=target["dbname"],
            user=target["user"],
            password=str(token),
            sslmode="require",
            connect_timeout=30,
        )
    except Exception as error:
        raise StoreUnavailable("connect") from error


def _open_store(client) -> tuple[LakebaseCheckpointStore, dict[str, int]]:
    marks = {"resolve_ms": 0, "connect_ms": 0}
    started = time.perf_counter()
    target = _resolve_target(client)
    marks["resolve_ms"] = int((time.perf_counter() - started) * 1000)
    started = time.perf_counter()
    probe = _connect(client, target)
    probe.close()
    marks["connect_ms"] = int((time.perf_counter() - started) * 1000)
    return (
        LakebaseCheckpointStore(
            lambda: _connect(client, target), schema=schema_name, table=table_name
        ),
        marks,
    )


# COMMAND ----------

if mode == "preflight":
    client = _workspace_client()
    marks: dict[str, int] = {}
    dns_address_class: str | None = None
    resolved_user: str | None = None

    def _unavailable(
        stage: str,
        code: str,
        cause: BaseException | None = None,
        extra: dict[str, object] | None = None,
    ) -> None:
        payload: dict[str, object] = {
            "mode": mode,
            "state": "UNAVAILABLE",
            "failed_stage": stage,
            "reason": code,
            **marks,
        }
        if dns_address_class is not None:
            payload["dns_address_class"] = dns_address_class
        if resolved_user is not None:
            payload["user"] = resolved_user
        if stage == "auth" and cause is not None:
            auth_code = classify_auth_error(cause)
            if auth_code:
                payload["auth_error_code"] = auth_code
        payload.update(raw_error_fields(cause))
        if extra:
            payload.update(extra)
        _exit(payload)

    started = time.perf_counter()
    try:
        targets = _resolve_targets(client)
    except StoreUnavailable as error:
        marks["resolve_ms"] = int((time.perf_counter() - started) * 1000)
        _unavailable(error.stage, error.code, error.__cause__)
    marks["resolve_ms"] = int((time.perf_counter() - started) * 1000)
    resolved_user = targets[0]["user"]

    def _connect_one(target):
        return connect_staged(
            target["host"], open_connection=lambda: _connect(client, target)
        )

    outcome = attempt_ordered_hosts(targets, _connect_one)
    if outcome.connection is None:
        first_target = outcome.first_target
        first_staged = outcome.first_staged
        if first_target is not None and first_staged is not None:
            marks.update(first_staged.phases_ms)
            dns_address_class = first_staged.dns_address_class
            _unavailable(
                first_staged.failed_stage or "auth",
                first_staged.reason,
                first_staged.error,
                extra={
                    "host_kind": first_target["host_kind"],
                    "host_used": first_target["host"],
                    "host_attempts": list(outcome.failures),
                },
            )
        _unavailable("auth", "STORE_UNREACHABLE")
    chosen_staged = outcome.chosen_staged
    chosen_target = outcome.chosen_target
    if chosen_staged is not None:
        marks.update(chosen_staged.phases_ms)
        dns_address_class = chosen_staged.dns_address_class
    connection = outcome.connection
    marks["connect_ms"] = marks["auth_ms"]
    started = time.perf_counter()
    try:
        summary = preflight_summary(
            connection, schema=schema_name, table=table_name
        )
    except StoreUnavailable as error:
        connection.close()
        marks["query_ms"] = int((time.perf_counter() - started) * 1000)
        _unavailable(
            error.stage,
            error.code,
            error.__cause__,
            extra=(
                {
                    "host_kind": chosen_target["host_kind"],
                    "host_used": chosen_target["host"],
                }
                if chosen_target is not None
                else None
            ),
        )
    marks["query_ms"] = int((time.perf_counter() - started) * 1000)
    connection.close()
    summary.update({"mode": mode, **marks})
    if chosen_target is not None:
        summary["host_kind"] = chosen_target["host_kind"]
        summary["host_used"] = chosen_target["host"]
    if outcome.failures:
        summary["host_attempts"] = list(outcome.failures)
    if dns_address_class is not None:
        summary["dns_address_class"] = dns_address_class
    if resolved_user is not None:
        summary["user"] = resolved_user
    _exit(summary)

# COMMAND ----------
# write / resume need the frozen scope before any model or store payload
# decision. An empty scope widget is a hard stop, never a fixture fallback:
# silently investigating a demo scope would mint a checkpoint under the
# wrong identity.

raw_scope = dbutils.widgets.get("scope_config_json").strip()
if not raw_scope:
    _exit({"stop": "BLOCKED", "reason": "SCOPE_REQUIRED"})
try:
    scope = InvestigationScope.from_mapping(json.loads(raw_scope))
except Exception:
    _exit({"stop": "BLOCKED", "reason": "SCOPE_INVALID"})

try:
    ttl_seconds = int(dbutils.widgets.get("checkpoint_ttl_seconds").strip())
except ValueError:
    _exit({"stop": "BLOCKED", "reason": "TTL_INVALID"})
if not 1 <= ttl_seconds <= 604_800:
    _exit({"stop": "BLOCKED", "reason": "TTL_INVALID"})

probe_enabled = dbutils.widgets.get("run_probe").strip().lower() == "true"
if not probe_enabled:
    _exit({"stop": "BLOCKED", "reason": "PROBE_REQUIRED"})
if not MLFLOW_AVAILABLE:
    _exit({"stop": "BLOCKED", "reason": "MLFLOW_UNAVAILABLE"})
secret_scope = dbutils.widgets.get("secret_scope").strip()
secret_key = dbutils.widgets.get("secret_key").strip()
adapter_config = dbutils.widgets.get("model_adapter_config_id").strip()
if not secret_scope or not secret_key or not adapter_config:
    _exit({"stop": "BLOCKED", "reason": "MODEL_CONFIG_MISSING"})

client = _workspace_client()
try:
    store, _marks = _open_store(client)
except StoreUnavailable as error:
    _exit(
        {
            "mode": mode,
            "state": "UNAVAILABLE",
            "failed_stage": error.stage,
            "reason": error.code,
            "loaded_bytes": 0,
        }
    )

current_raw = None
if mode == "resume":
    try:
        current_raw = store.read_current(namespace_alias, scope.incident_id)
    except StoreUnavailable as error:
        _exit(
            {
                "mode": mode,
                "state": "UNAVAILABLE",
                "failed_stage": error.stage,
                "reason": error.code,
                "loaded_bytes": 0,
            }
        )
    classification = classify_record(
        current_raw,
        scope=scope,
        namespace_alias=namespace_alias,
        now_utc=datetime.now(UTC),
    )
    if classification.state != "FOUND_FRESH":
        # Zero bytes loaded, no model call, no source read from the record.
        _exit(
            {
                "mode": mode,
                "state": classification.state,
                "reason": classification.reason,
                "loaded_bytes": 0,
                "scope_sha256": scope.scope_sha256,
            }
        )

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")
budget = RunBudget.from_widget_values(
    {
        name: dbutils.widgets.get(name).strip()
        for name in (
            "max_rounds",
            "max_tool_calls",
            "max_session_tool_calls",
            "max_payload_bytes",
            "wall_clock_timeout_s",
            "model_request_timeout_s",
        )
    },
    profile="custom",
)
delivery_registry = InMemoryDeliveryRegistry()
dispatcher = ToolDispatcher(
    scope=scope,
    timeline_source=SparkTimelineSource(spark),
    retrieval_source=NotebookRetrievalSource(
        DatabricksSnapshotReader(spark, dbutils.fs), dbutils.fs
    ),
    delivery=delivery_registry,
    max_tool_calls=budget.max_session_tool_calls,
)
config = NotebookConfig(
    scope=scope,
    strategy=ContextMode.ON_DEMAND,
    budget=budget,
    run_id=dbutils.widgets.get("run_id").strip() or "run-memory-preview",
    model_adapter_config_id=adapter_config,
    secret_scope=secret_scope,
    secret_key=secret_key,
    probe_enabled=True,
)
observed_usage: dict[str, int] = {}


def observe_usage(counts: dict[str, int]) -> None:
    for key in ("input_tokens", "output_tokens", "total_tokens"):
        value = counts.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            observed_usage[key] = value


def resolve_credential() -> str:
    # Reference lookup only; the value never reaches a field, log or output.
    return dbutils.secrets.get(scope=config.secret_scope, key=config.secret_key)


model = OpenCodeGoChatAdapter(
    session_id="ses_" + config.run_id.replace("run-", ""),
    usage_observer=observe_usage,
    credential=resolve_credential,
    timeout_s=budget.model_request_timeout_s,
)
entrypoint = InvestigationEntrypoint(config=config, dispatcher=dispatcher, model=model)
agent = InvestigationResponsesAgent(entrypoint=entrypoint)
scenario = build_neutral_scenarios()[0]
question = dbutils.widgets.get("question").strip() or scenario.case.agent_input.question
agent.predict({"input": [{"role": "user", "content": question}]})
entrypoint.merge_usage(observed_usage)
session = entrypoint.session

if mode == "resume":
    record = classification.record or {}
    stored_refs = list(record.get("evidence_refs") or [])
    revalidated = 0
    dropped: dict[str, int] = {}
    revalidated_bytes = 0
    for ref in stored_refs:
        fresh = delivery_registry.get(scope.scope_sha256, str(ref.get("evidence_key", "")))
        if fresh is not None and ref_matches_record(ref, fresh):
            revalidated += 1
            revalidated_bytes += int(ref["byte_end"]) - int(ref["byte_start"])
        else:
            reason = "SOURCE_CHANGED" if fresh is not None else "NOT_REDELIVERED"
            dropped[reason] = dropped.get(reason, 0) + 1
    _exit(
        {
            "mode": mode,
            "state": "FOUND_FRESH",
            "scope_sha256": scope.scope_sha256,
            "checkpoint_version": record.get("checkpoint_version"),
            "payload_bytes": payload_bytes_of(record),
            "revalidated_refs": revalidated,
            "dropped_refs": dropped,
            "revalidated_bytes": revalidated_bytes,
            "usage": observed_usage,
        }
    )

# COMMAND ----------
# write: candidates are only registry records this session's dispatcher
# actually delivered and cited. Timeline observations have no registry
# record in the reviewed core, so they are reported as not checkpointed
# rather than invented into ref shape. Hypotheses come from the operator
# widget (runtime configuration), validated against the selected refs.

try:
    hypotheses = tuple(
        Hypothesis.model_validate(item)
        for item in json.loads(dbutils.widgets.get("hypotheses_json").strip() or "[]")
    )
except Exception:
    _exit({"stop": "BLOCKED", "reason": "HYPOTHESES_INVALID"})

try:
    supported: dict[str, int] = {}
    for item in hypotheses:
        for key in item.evidence_keys:
            supported[key] = supported.get(key, 0) + 1
    first_turn: dict[str, int] = {}
    for delivery in session.deliveries:
        for key in delivery.evidence_keys:
            first_turn.setdefault(key, delivery.turn_index)
    candidates: list[RefCandidate] = []
    timeline_not_checkpointed = 0
    for delivery in session.deliveries:
        if not delivery.citable:
            continue
        for key in delivery.evidence_keys:
            delivered = delivery_registry.get(scope.scope_sha256, key)
            if delivered is None:
                timeline_not_checkpointed += 1
                continue
            candidates.append(
                RefCandidate(
                    record=delivered,
                    first_turn_index=first_turn.get(key, delivery.turn_index),
                    support_count=supported.get(key, 0),
                )
            )
    if not candidates:
        _exit(
            {
                "mode": mode,
                "stop": "BLOCKED",
                "reason": "NO_DELIVERED_REFS",
                "timeline_refs_not_checkpointed": timeline_not_checkpointed,
            }
        )
    deduped: dict[str, RefCandidate] = {}
    for candidate in candidates:
        prior = deduped.get(candidate.record.evidence_key)
        if prior is None or candidate.first_turn_index < prior.first_turn_index:
            deduped[candidate.record.evidence_key] = candidate
    refs, excluded = select_refs(list(deduped.values()))
    try:
        current_raw = store.read_current(namespace_alias, scope.incident_id)
    except StoreUnavailable as error:
        _exit(
            {
                "mode": mode,
                "state": "UNAVAILABLE",
                "failed_stage": error.stage,
                "reason": error.code,
                "loaded_bytes": 0,
            }
        )
    current_version = int(current_raw["checkpoint_version"]) if current_raw else 0
    record = build_record(
        scope=scope,
        namespace_alias=namespace_alias,
        checkpoint_version=current_version + 1,
        created_at_utc=datetime.now(UTC),
        ttl_seconds=ttl_seconds,
        refs=refs,
        hypotheses=hypotheses,
        excluded_ref_count=excluded,
    )
    result = store.append(record, expected_current_version=current_version)
except CheckpointRejected as error:
    _exit({"stop": "BLOCKED", "reason": error.code})
except StoreUnavailable as error:
    _exit(
        {
            "mode": mode,
            "state": "UNAVAILABLE",
            "failed_stage": error.stage,
            "reason": error.code,
        }
    )

_exit(
    {
        "mode": mode,
        "appended": result.appended,
        "reason": result.reason,
        "checkpoint_version": result.version,
        "scope_sha256": scope.scope_sha256,
        "record_sha256": record["record_sha256"],
        "payload_bytes": payload_bytes_of(record),
        "refs_selected": len(refs),
        "refs_excluded_over_cap": excluded,
        "timeline_refs_not_checkpointed": timeline_not_checkpointed,
        "ttl_seconds": ttl_seconds,
        "usage": observed_usage,
    }
)
