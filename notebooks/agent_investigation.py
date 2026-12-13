# Databricks notebook source
# MAGIC %md
# MAGIC # Read-only incident investigation entry point
# MAGIC
# MAGIC This notebook is a thin bootstrap for the single-agent baseline. It wires the
# MAGIC reviewed core (scope, policy, read-only dispatcher, one tool loop, citation
# MAGIC gate, session, body-free trace) into the official MLflow `ResponsesAgent`
# MAGIC request/response interface. It adds no second orchestration, no server, no
# MAGIC model registry, no endpoint and no cross-session memory.
# MAGIC
# MAGIC **Nothing calls a model, a provider or a trace sink by default.** `run_probe`
# MAGIC is an explicit operator switch. Before it can be enabled, the notebook needs
# MAGIC a valid run id, a model adapter config id and a secret *reference* (scope and
# MAGIC key names). The value is resolved from Databricks secrets only at request
# MAGIC time and is never printed, stored in a widget or sent through chat.
# MAGIC
# MAGIC Native retrieval stays off. Trace capture is projected locally by default;
# MAGIC export is opt-in and only uses the owner-approved experiment after the client
# MAGIC filter is installed and SDK logging/debug raw dumps are confirmed off. This
# MAGIC change does not perform a trace write/readback. Do not enable export until T12
# MAGIC review, checkpoint, sync and the later T17 authorization are complete.
# MAGIC Jobs API ``get-run-output`` returns a notebook task's
# MAGIC ``dbutils.notebook.exit`` value, not cell ``print()`` output. The last
# MAGIC cell therefore exits with an allowlisted summary of the turns that
# MAGIC actually ran; a terminated ``SUCCESS`` alone proves only completion.

# COMMAND ----------
# ruff: noqa: F821 - dbutils/spark are supplied by the Databricks runtime

# Widgets are runtime configuration, not model input. Changing the scope, cutoff
# or batch creates a *different* investigation identity; changing `question`
# only changes untrusted request text inside the frozen scope.
dbutils.widgets.text("run_probe", "false", "Explicit model probe switch (false/true)")
dbutils.widgets.text("run_follow_up", "false", "Follow-up in this same session")
dbutils.widgets.text("context_strategy", "PRELOADED", "PRELOADED or ON_DEMAND")
dbutils.widgets.text(
    "preload_plan_json", "", "PRELOADED only: JSON list of tool proposals; empty = no preload"
)
dbutils.widgets.text(
    "handoff_enabled", "false", "Opt-in coordinator/specialist handoff (false/true)"
)
dbutils.widgets.text("handoff_id", "", "Handoff id when enabled, e.g. handoff-run-01")
dbutils.widgets.text("handoff_task", "", "Bounded specialist subtask when enabled")
dbutils.widgets.text(
    "handoff_specialist_tools",
    "",
    "Comma-separated preload tool names forming the specialist subset",
)
dbutils.widgets.text(
    "demo_synthetic_observation", "false", "Demo only: synthetic sentinel timeline source"
)
dbutils.widgets.dropdown(
    "budget_profile", "probe", ["probe", "custom"], "Small probe or custom limits"
)
dbutils.widgets.text("max_rounds", "12", "Custom: model rounds per turn (1-64)")
dbutils.widgets.text("max_tool_calls", "24", "Custom: tool calls per turn (1-256)")
dbutils.widgets.text(
    "max_session_tool_calls", "48", "Custom: total calls across session (1-1024)"
)
dbutils.widgets.text(
    "max_payload_bytes", "262144", "Custom: payload bytes per turn (1-1048576)"
)
dbutils.widgets.text(
    "wall_clock_timeout_s", "300", "Custom: total seconds per turn (1-3600)"
)
dbutils.widgets.text(
    "model_request_timeout_s", "20", "Custom: seconds per model request (1-3600)"
)
dbutils.widgets.text("run_id", "", "Run id, e.g. run-probe-01")
dbutils.widgets.text("model_adapter_config_id", "", "Approved adapter config name")
dbutils.widgets.text("secret_scope", "", "Secret scope name, never a value")
dbutils.widgets.text("secret_key", "", "Secret key name, never a value")
dbutils.widgets.text("trace_sink_id", "", "Approved trace sink name, or empty")
dbutils.widgets.text(
    "trace_export_approved", "false", "Operator assertion; requires approved sink and safety confirmations"
)
dbutils.widgets.text(
    "trace_sdk_logging_disabled", "false", "Confirm automatic SDK logging integrations are off"
)
dbutils.widgets.text(
    "trace_raw_dump_disabled", "false", "Confirm SDK/debug raw dumps are off"
)
dbutils.widgets.text("question", "", "Neutral question; empty uses the fixture prompt")
dbutils.widgets.text(
    "prove_public_read", "false", "Optional one-row synthetic proof projection"
)
dbutils.widgets.text(
    "scope_config_json", "", "Optional validated scope mapping; empty uses fixture"
)
dbutils.widgets.text(
    "project_src_path", "", "Optional repository src directory in the Git folder"
)

# COMMAND ----------

import json
import sys
from pathlib import Path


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
    ContextMode,
    DemoSyntheticTimelineSource,
    EntrypointRejected,
    InvestigationEntrypoint,
    InvestigationResponsesAgent,
    InvestigationScope,
    MlflowExperimentTraceSink,
    NotebookConfig,
    NotebookRetrievalSource,
    OpenCodeGoChatAdapter,
    RunBudget,
    SparkTimelineSource,
    ToolDispatcher,
    ProbeProofContract,
    ProbeProofTracker,
    TraceBridgeRejected,
    build_neutral_scenarios,
    build_probe_exit_result,
    export_filtered,
    install_approved_mlflow_export,
    parse_preload_plan_json,
)
from incident_investigation.probe_proof import (
    ProbeScopeNotPublished,
    require_published_probe_snapshot,
)
from incident_investigation.timeline_tool import TimelineReadConfig
from synthetic_incidents.databricks_retrieval_snapshot import DatabricksSnapshotReader

spark.conf.set("spark.sql.session.timeZone", "UTC")

# One neutral fixture case supplies a body-free scope and prompt. A live run
# replaces the scope mapping via the widget after verifying batch, manifest and
# fingerprints; the notebook never picks the newest snapshot by itself.
scenario = build_neutral_scenarios()[0]
raw_scope = dbutils.widgets.get("scope_config_json").strip()
if raw_scope:
    scope = InvestigationScope.from_mapping(json.loads(raw_scope))
else:
    scope = scenario.comparison.scope
strategy = ContextMode(dbutils.widgets.get("context_strategy").strip().upper())
preload_plan = parse_preload_plan_json(dbutils.widgets.get("preload_plan_json"))
demo_synthetic_observation = (
    dbutils.widgets.get("demo_synthetic_observation").strip().lower() == "true"
)
question = dbutils.widgets.get("question").strip() or scenario.case.agent_input.question
prove_public_read = dbutils.widgets.get("prove_public_read").strip().lower() == "true"
if prove_public_read:
    question = (
        "Read exactly one ALERT_EVENT for the in-scope service using "
        "evidence_types=[ALERT_EVENT], service_ids=[the in-scope service], "
        "and page_size=1. After the read, report its observation_summary "
        "verbatim as an observed claim and cite that read. Do not infer "
        "additional facts."
    )

# COMMAND ----------

# The probe preset is deliberately small; custom values remain bounded by
# RunBudget validation, independently of caller/model input.
budget_profile = dbutils.widgets.get("budget_profile").strip().lower()
budget_values = {
    name: dbutils.widgets.get(name).strip()
    for name in (
        "max_rounds",
        "max_tool_calls",
        "max_session_tool_calls",
        "max_payload_bytes",
        "wall_clock_timeout_s",
        "model_request_timeout_s",
    )
}
budget = RunBudget.from_widget_values(budget_values, profile=budget_profile)
handoff_enabled = (
    dbutils.widgets.get("handoff_enabled").strip().lower() == "true"
)
handoff_specialist_tools = tuple(
    name.strip()
    for name in dbutils.widgets.get("handoff_specialist_tools").split(",")
    if name.strip()
)
try:
    config = NotebookConfig(
        scope=scope,
        strategy=strategy,
        budget=budget,
        run_id=dbutils.widgets.get("run_id").strip() or "run-notebook-preview",
        model_adapter_config_id=(
            dbutils.widgets.get("model_adapter_config_id").strip()
            or "adapter-unselected"
        ),
        secret_scope=dbutils.widgets.get("secret_scope").strip() or "unset-scope",
        secret_key=dbutils.widgets.get("secret_key").strip() or "unset-key",
        trace_sink_id=dbutils.widgets.get("trace_sink_id").strip(),
        trace_export_approved=(
            dbutils.widgets.get("trace_export_approved").strip().lower() == "true"
        ),
        probe_enabled=dbutils.widgets.get("run_probe").strip().lower() == "true",
        preload_plan=preload_plan,
        handoff_enabled=handoff_enabled,
        handoff_id=dbutils.widgets.get("handoff_id").strip(),
        handoff_task=dbutils.widgets.get("handoff_task").strip(),
        handoff_specialist_tools=handoff_specialist_tools,
    )
except EntrypointRejected as error:
    dbutils.notebook.exit(json.dumps({"stop": "BLOCKED", "reason": error.code}))
trace_bridge = None
if config.trace_export_approved:
    try:
        trace_bridge = install_approved_mlflow_export(
            sink_id=config.trace_sink_id,
            sdk_logging_disabled=(
                dbutils.widgets.get("trace_sdk_logging_disabled").strip().lower()
                == "true"
            ),
            raw_dump_disabled=(
                dbutils.widgets.get("trace_raw_dump_disabled").strip().lower()
                == "true"
            ),
        )
    except TraceBridgeRejected as error:
        dbutils.notebook.exit(json.dumps({"stop": "BLOCKED", "reason": error.code}))
proof_tracker = (
    ProbeProofTracker(
        ProbeProofContract(
            expected_tool_name="read_incident_timeline",
            expected_arguments={
                "evidence_types": ["ALERT_EVENT"],
                "service_ids": [scope.affected_service_id],
                "page_size": 1,
            },
        )
    )
    if prove_public_read
    else None
)

# Fail closed before any source read or model request. The preview run id is
# valid for inspection only; probe_enabled still defaults to false.
blocked = None
if prove_public_read and strategy is not ContextMode.ON_DEMAND:
    blocked = "PROOF_REQUIRES_ON_DEMAND"
if demo_synthetic_observation and prove_public_read:
    # The demo source is not evidence and can never satisfy the published
    # Gold proof; refuse both switches together before any source read.
    blocked = "DEMO_SOURCE_NOT_EVIDENCE"
if config.probe_enabled:
    if not MLFLOW_AVAILABLE:
        blocked = "MLFLOW_UNAVAILABLE"
    elif config.secret_scope == "unset-scope" or config.secret_key == "unset-key":
        blocked = "SECRET_REF_MISSING"
    elif config.model_adapter_config_id == "adapter-unselected":
        blocked = "ADAPTER_CONFIG_MISSING"
if blocked is not None:
    dbutils.notebook.exit(json.dumps({"stop": "BLOCKED", "reason": blocked}))

# Pin the optional proof to one verified published Gold slice before any model
# request. The timeline adapter repeats this fingerprint check on the real call.
# Demo only: the synthetic source replaces the timeline source solely when
# the operator explicitly set demo_synthetic_observation=true. It performs
# no SQL/DBFS/network access and is not an evidence source; without the
# widget the real Spark Gold source below is always used.
timeline_source = (
    DemoSyntheticTimelineSource(enabled=True)
    if demo_synthetic_observation
    else SparkTimelineSource(spark)
)
timeline_config = None
if prove_public_read and config.probe_enabled:
    try:
        proof_snapshot_sha256 = require_published_probe_snapshot(
            scope, timeline_source
        )
    except ProbeScopeNotPublished as error:
        dbutils.notebook.exit(
            json.dumps({"stop": "BLOCKED", "reason": error.code})
        )
    proof_tracker.observe_scope_verified(proof_snapshot_sha256)
    timeline_config = TimelineReadConfig(
        expected_snapshot_sha256=proof_snapshot_sha256
    )

# COMMAND ----------

# Real read sources under notebook identity: fixed SQL for Gold, exact verified
# snapshot bytes for retrieval. Neither source can be widened by request text.
dispatcher = ToolDispatcher(
    scope=scope,
    timeline_source=timeline_source,
    retrieval_source=NotebookRetrievalSource(
        DatabricksSnapshotReader(spark, dbutils.fs), dbutils.fs
    ),
    timeline_config=timeline_config,
    max_tool_calls=budget.max_session_tool_calls,
)

# Usage is observed only if the route reports counters. No cost is inferred or
# capped here; the ledger never holds a request, header or credential value.
observed_usage: dict[str, int] = {}


def observe_usage(counts: dict[str, int]) -> None:
    for key in ("input_tokens", "output_tokens", "total_tokens"):
        value = counts.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            observed_usage[key] = value


# The resolver is a reference lookup, not a value. No print, repr, exception or
# trace field ever receives the resolved credential.
def resolve_credential() -> str:
    return dbutils.secrets.get(scope=config.secret_scope, key=config.secret_key)


model = OpenCodeGoChatAdapter(
    session_id="ses_" + config.run_id.replace("run-", ""),
    usage_observer=observe_usage,
    credential=resolve_credential,
    timeout_s=budget.model_request_timeout_s,
)
# The specialist is a second provider session behind the same secret
# reference; its usage is observed separately and never merged into the
# coordinator counters.
specialist_usage: dict[str, int] = {}
specialist_model = None
if config.handoff_enabled:
    def observe_specialist_usage(counts: dict[str, int]) -> None:
        for key in ("input_tokens", "output_tokens", "total_tokens"):
            value = counts.get(key)
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                specialist_usage[key] = value

    specialist_model = OpenCodeGoChatAdapter(
        session_id="ses_" + config.run_id.replace("run-", "") + "-specialist",
        usage_observer=observe_specialist_usage,
        credential=resolve_credential,
        timeout_s=budget.model_request_timeout_s,
    )
entrypoint = InvestigationEntrypoint(
    config=config,
    dispatcher=dispatcher,
    model=model,
    proof_tracker=proof_tracker,
    specialist_model=specialist_model,
)
agent = InvestigationResponsesAgent(entrypoint=entrypoint)

# MLflow auto-wraps subclass predict/predict_stream with tracing. With no
# approved sink the wrapper disables that tracing here and on every call, so
# the only capture surface is the body-free project_trace() cell below.

# COMMAND ----------

# One bounded probe through the chosen interface. The official request shape is
# used exactly; no route shortcut and no second orchestration. Only allowlisted
# metadata is displayed, never raw prompts, evidence bodies, headers or labels.
if config.probe_enabled:
    response = agent.predict({"input": [{"role": "user", "content": question}]})
    entrypoint.merge_usage(observed_usage)
    print(json.dumps(InvestigationResponsesAgent.caller_summary(response), indent=2))
else:
    print(json.dumps({"stop": "PROBE_NOT_RUN", "reason": "run_probe=false"}))

# COMMAND ----------

follow_up_question = "Does the same cutoff still support that distinction?"
if (
    config.probe_enabled
    and dbutils.widgets.get("run_follow_up").strip().lower() == "true"
):
    follow_up = agent.predict(
        {"input": [{"role": "user", "content": follow_up_question}]}
    )
    entrypoint.merge_usage(observed_usage)
    print(json.dumps(InvestigationResponsesAgent.caller_summary(follow_up), indent=2))
else:
    print(json.dumps({"stop": "FOLLOW_UP_NOT_RUN"}))

# COMMAND ----------

# Capture the body-free projection; export only through the protected bridge.
trace_bridge = globals().get("trace_bridge")
probe_exit = build_probe_exit_result(
    entrypoint=entrypoint,
    trace=entrypoint.project_trace(),
)
if probe_exit.get("handoff"):
    probe_exit["handoff"]["specialist_usage"] = dict(sorted(specialist_usage.items()))
if trace_bridge is None:
    probe_exit["trace"]["export_state"] = "EXPORT_DISABLED"
elif not entrypoint.session.turns:
    probe_exit["trace"]["export_state"] = "NO_TRACE_TO_EXPORT"
else:
    try:
        import mlflow

        trace_sink = MlflowExperimentTraceSink(trace_bridge.experiment_id)
        with mlflow.start_run(experiment_id=trace_bridge.experiment_id):
            export_filtered(
                entrypoint.project_trace(), config=trace_bridge, sink=trace_sink
            )
        probe_exit["trace"]["export_state"] = "FILTERED_ARTIFACT_EXPORTED"
    except TraceBridgeRejected as error:
        probe_exit["trace"]["export_state"] = error.code
    except Exception:
        # Avoid SDK exceptions containing artifact paths or payload context.
        probe_exit["trace"]["export_state"] = "TRACE_EXPORT_FAILED"
dbutils.notebook.exit(json.dumps(probe_exit, sort_keys=True))
