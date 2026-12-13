# Databricks notebook source
# MAGIC %md
# MAGIC # Context compaction comparison entry point (opt-in)
# MAGIC
# MAGIC Thin bootstrap over the reviewed investigation core. Compaction is an
# MAGIC opt-in comparison only: it changes no default strategy, scope, budget
# MAGIC or citation rule of the single-agent baseline.
# MAGIC
# MAGIC One real, operator-pinned prefix (ordered turn groups of read-only tool
# MAGIC proposals) is built once through the dispatcher, then projected three
# MAGIC ways and run as three independent sessions from the same prefix, the
# MAGIC same pinned follow-up question and the same caps:
# MAGIC - `FULL` — the whole prefix, verbatim. Over the pinned history cap it
# MAGIC   stops with `HISTORY_EXCEEDS_CAP`; it is never silently trimmed.
# MAGIC - `TRIM` — only the newest groups, dropped whole (a tool call is never
# MAGIC   separated from its result). No summary is written.
# MAGIC - `COMPACT` — newest groups verbatim plus one structured summary of the
# MAGIC   older groups. Summary references are pointers (evidence keys,
# MAGIC   citations, envelope hashes), not citations: a summarized fact can be
# MAGIC   cited only after this run re-reads it through the dispatcher.
# MAGIC
# MAGIC Modes:
# MAGIC - `zone_check` (default) — scorer-identity probe: source identity,
# MAGIC   contract imports, zone listings and denial probes. No model, no data
# MAGIC   read, no scoring.
# MAGIC - `run_modes` — build the prefix, run the three modes, measure every
# MAGIC   model request at the model boundary, and emit one body-free verdict.
# MAGIC   Requires `run_probe=true`; the prefix build itself makes no model call.
# MAGIC - `score` — isolated re-scoring: reads one run verdict, re-scores each
# MAGIC   mode on the rubric (verdict, citation, uncertainty, gap, next step,
# MAGIC   ref-trace) and checks broken refs without building any source,
# MAGIC   dispatcher or model adapter. Run it as the scorer identity.
# MAGIC
# MAGIC The cross-session checkpoint is an optional pinned input. When no
# MAGIC checkpoint record is provided the verdict records a checkpoint `GAP`;
# MAGIC nothing is simulated or loaded from local state. A provided record is
# MAGIC classified against the frozen scope, and `require_checkpoint=true`
# MAGIC stops the run unless it classifies `FOUND_FRESH`.
# MAGIC
# MAGIC Outputs are body-free: counts, hashes, citation/evidence identifiers
# MAGIC and statuses only — never claim text, evidence bodies, question text
# MAGIC beyond the pinned framing, credentials or verdict labels.

# COMMAND ----------
# ruff: noqa: F821 - dbutils/spark are supplied by the Databricks runtime

dbutils.widgets.text("mode", "zone_check", "zone_check, run_modes or score")
dbutils.widgets.text("scope_config_json", "", "Frozen scope mapping JSON; required for run_modes")
dbutils.widgets.text("prefix_plan_json", "", "Ordered groups: [{label, proposals:[{tool_name, arguments, proposal_id}]}]")
dbutils.widgets.text("pinned_question", "", "Pinned follow-up question asked in all three modes")
dbutils.widgets.text("keep_recent_groups", "1", "Newest groups kept verbatim by TRIM and COMPACT (1..groups-1)")
dbutils.widgets.text("max_history_bytes", "131072", "History cap: kept tool bytes + summary bytes per mode")
dbutils.widgets.text("run_probe", "false", "Explicit model-run switch (false/true); run_modes requires true")
dbutils.widgets.text("run_id", "", "Base run id, e.g. run-compact-01; per-mode suffixes are appended")
dbutils.widgets.text("model_adapter_config_id", "", "Approved adapter config name")
dbutils.widgets.text("secret_scope", "", "Secret scope name, never a value")
dbutils.widgets.text("secret_key", "", "Secret key name, never a value")
dbutils.widgets.text("max_rounds", "8", "Model rounds per turn (1-64)")
dbutils.widgets.text("max_tool_calls", "16", "Tool calls per turn (1-256)")
dbutils.widgets.text("max_session_tool_calls", "32", "Total calls across session (1-1024)")
dbutils.widgets.text("max_payload_bytes", "262144", "Payload bytes per turn (1-1048576)")
dbutils.widgets.text("wall_clock_timeout_s", "300", "Seconds per turn (1-3600)")
dbutils.widgets.text("model_request_timeout_s", "60", "Seconds per model request (1-3600)")
dbutils.widgets.text("checkpoint_record_json", "", "Optional pinned checkpoint record JSON; empty records a GAP")
dbutils.widgets.text("checkpoint_namespace_alias", "", "Checkpoint namespace alias for classification")
dbutils.widgets.text("checkpoint_now_utc", "", "Optional classification clock, ISO-8601 UTC; empty uses runtime UTC")
dbutils.widgets.text("require_checkpoint", "false", "Stop unless a provided checkpoint classifies FOUND_FRESH")
dbutils.widgets.text("output_dir", "", "Optional /Volumes directory for compaction-verdict.json (run_modes)")
dbutils.widgets.text(
    "score_input_path",
    "/Volumes/ai_incident_commander/scorer_only/verdicts/compaction-verdict.json",
    "Run verdict JSON read by score mode",
)
dbutils.widgets.text("project_src_path", "", "Optional repository src directory in the Git folder")

# COMMAND ----------

import json
import sys
from datetime import UTC, datetime
from pathlib import Path

ZONE_ROOT = "/Volumes/ai_incident_commander/scorer_only"
VERDICT_SCHEMA = "context-compaction-verdict/v1"
SCORE_SCHEMA = "context-compaction-score/v1"
_FORBIDDEN_VERDICT_TEXT = (
    "expected_evidence",
    "label_text",
    "span_text",
    "body_text",
    "payload_json",
)


def widget(name: str) -> str:
    return dbutils.widgets.get(name).strip()


def exit_json(payload: dict[str, object]) -> None:
    dbutils.notebook.exit(json.dumps(payload, sort_keys=True))


def blocked(reason: str) -> None:
    exit_json({"stop": "BLOCKED", "reason": reason})


def project_source_root() -> Path:
    """Find the synced package without depending on a user-specific path."""
    candidates: list[Path] = []
    override = widget("project_src_path")
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for base in candidates:
        package = base / "src" / "incident_investigation"
        if package.is_dir():
            return base / "src"
    blocked("PROJECT_SRC_NOT_FOUND")
    raise RuntimeError("unreachable")  # pragma: no cover


source_root = project_source_root()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

from incident_investigation import (
    MLFLOW_AVAILABLE,
    ContextMode,
    FinalAnswer,
    HistoryGroup,
    HistoryMode,
    InvestigationEntrypoint,
    InvestigationScope,
    InvestigationSession,
    ModeEvidence,
    ModelStepResult,
    NotebookConfig,
    OpenCodeGoChatAdapter,
    ProjectionRejected,
    ProposedToolCall,
    RunBudget,
    ToolDispatcher,
    classify_record,
    measure_model_request,
    project_history,
    score_mode_evidence,
)

# COMMAND ----------


def _ls_count(path: str) -> object:
    try:
        return {"status": "OK", "entries": len(list(dbutils.fs.ls(path)))}
    except Exception:  # noqa: BLE001 - probe outcome is a closed label only
        return {"status": "DENIED"}


def _probe(label: str, fn) -> dict[str, object]:
    try:
        fn()
    except Exception as error:  # noqa: BLE001 - class name only, never the message
        return {"probe": label, "outcome": "DENIED", "error_class": type(error).__name__}
    return {"probe": label, "outcome": "ALLOWED"}


def run_zone_check() -> None:
    """Scorer-identity gate: imports, zone reach, and negative probes."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    module_files = {
        name: str(module.__file__)
        for name, module in (
            ("context_projection", sys.modules["incident_investigation.context_projection"]),
            ("checkpoint_store", sys.modules["incident_investigation.checkpoint_store"]),
            ("tool_loop", sys.modules["incident_investigation.tool_loop"]),
            ("citation_gate", sys.modules["incident_investigation.citation_gate"]),
        )
    }
    probes = [
        _probe("bronze_corpus_ls", lambda: dbutils.fs.ls("/Volumes/ai_incident_commander/bronze_layer/incident_corpus")),
        _probe("gold_select", lambda: spark.sql("SELECT count(*) FROM ai_incident_commander.gold_layer.incident_timeline").count()),
        _probe("silver_select", lambda: spark.sql("SELECT count(*) FROM ai_incident_commander.silver_layer.incident").count()),
    ]
    denied = all(p["outcome"] == "DENIED" for p in probes)
    verdict = {
        "schema": VERDICT_SCHEMA,
        "mode": "zone_check",
        "status": "PASS" if denied else "FAIL",
        "identity": {"current_user": spark.sql("SELECT current_user()").first()[0]},
        "source_root": str(source_root),
        "module_files": module_files,
        "frozen_entries": _ls_count(f"{ZONE_ROOT}/frozen_inputs"),
        "verdict_entries": _ls_count(f"{ZONE_ROOT}/verdicts"),
        "probes": probes,
        "scoring_executed": False,
        "model_called": False,
    }
    exit_json(verdict)


def _read_text(path: str) -> str:
    return str(dbutils.fs.head(path, 100_000_000))


def run_score() -> None:
    """Re-score a stored run verdict in isolation; no source is built here."""
    path = widget("score_input_path")
    if not path.startswith("/Volumes/") or ".." in path.split("/"):
        blocked("SCORE_INPUT_PATH_INVALID")
    try:
        verdict = json.loads(_read_text(path))
    except Exception:  # noqa: BLE001 - a scorer must not echo file or error text
        blocked("SCORE_INPUT_UNREADABLE")
    modes = verdict.get("modes") if isinstance(verdict, dict) else None
    if not isinstance(modes, list) or not modes:
        blocked("SCORE_INPUT_INVALID")
    scored: list[object] = []
    for record in modes:
        if not isinstance(record, dict) or not isinstance(record.get("evidence"), dict):
            blocked("SCORE_INPUT_INVALID")
        ev = record["evidence"]
        observed, timeline, hypothesis, gaps, next_reads = (
            int(ev.get(name, 0))
            for name in (
                "observed_claims",
                "timeline_claims",
                "hypothesis_claims",
                "gap_claims",
                "next_read_claims",
            )
        )
        score = score_mode_evidence(
            ModeEvidence(
                mode=str(ev.get("mode", "?")),
                stop=str(ev.get("stop", "")),
                citation_passed=bool(ev.get("citation_passed")),
                granted_citations=tuple(ev.get("granted_citations", ())),
                cited_citations=tuple(ev.get("cited_citations", ())),
                delivered_evidence_keys=tuple(ev.get("delivered_evidence_keys", ())),
                summary_evidence_keys=tuple(ev.get("summary_evidence_keys", ())),
                observed_claims=observed,
                timeline_claims=timeline,
                hypothesis_claims=hypothesis,
                gap_claims=gaps,
                next_read_claims=next_reads,
            )
        )
        scored.append(score.mapping())
    payload = {
        "schema": SCORE_SCHEMA,
        "status": "SCORED",
        "score_input_path": path,
        "source_schema": verdict.get("schema"),
        "checkpoint": verdict.get("checkpoint"),
        "modes": scored,
        "oracle_verdict": "GAP (no frozen compaction oracle in the scorer zone)",
    }
    serialized = json.dumps(payload, sort_keys=True)
    if any(marker in serialized for marker in _FORBIDDEN_VERDICT_TEXT):
        blocked("SCORE_VERDICT_LEAK_MARKER")
    try:
        target = path.rsplit("/", 1)[0] + "/compaction-score.json"
        dbutils.fs.put(target, serialized, overwrite=True)
        payload["score_written_to"] = target
    except Exception:  # noqa: BLE001 - exit output remains the scored record
        payload["score_written_to"] = "EXIT_ONLY"
    exit_json(payload)


if widget("mode").lower() == "zone_check":
    run_zone_check()
elif widget("mode").lower() == "score":
    run_score()
elif widget("mode").lower() != "run_modes":
    blocked("MODE_INVALID")

# COMMAND ----------


class _EmptyStep:
    """Prefix construction ends after real reads; it makes no model claim."""

    def next_step(self, request):
        return ModelStepResult(answer=FinalAnswer())


class _MeasuringStep:
    """Record each model request at the boundary, then delegate unchanged."""

    def __init__(self, inner) -> None:
        self._inner = inner
        self.measurements: list[dict[str, object]] = []

    def next_step(self, request):
        self.measurements.append(measure_model_request(request).mapping())
        return self._inner.next_step(request)


def parse_prefix_plan(raw: str) -> tuple[tuple[str, tuple[ProposedToolCall, ...]], ...]:
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        blocked("PREFIX_PLAN_INVALID")
    if not isinstance(parsed, list) or not parsed:
        blocked("PREFIX_PLAN_INVALID")
    groups: list[tuple[str, tuple[ProposedToolCall, ...]]] = []
    seen_ids: set[str] = set()
    for group in parsed:
        if not isinstance(group, dict) or set(group) != {"label", "proposals"}:
            blocked("PREFIX_PLAN_INVALID")
        if not isinstance(group["proposals"], list) or not group["proposals"]:
            blocked("PREFIX_PLAN_INVALID")
        proposals: list[ProposedToolCall] = []
        for item in group["proposals"]:
            if not isinstance(item, dict) or not set(item) <= {
                "tool_name",
                "arguments",
                "proposal_id",
            }:
                blocked("PREFIX_PLAN_INVALID")
            if "tool_name" not in item or not isinstance(item.get("arguments"), dict):
                blocked("PREFIX_PLAN_INVALID")
            try:
                proposal = ProposedToolCall(
                    item["tool_name"], item["arguments"], item.get("proposal_id")
                )
            except (TypeError, ValueError):
                blocked("PREFIX_PLAN_INVALID")
            if proposal.proposal_id is not None:
                if proposal.proposal_id in seen_ids:
                    blocked("PREFIX_PLAN_DUPLICATE_PROPOSAL_ID")
                seen_ids.add(proposal.proposal_id)
            proposals.append(proposal)
        groups.append((str(group["label"]), tuple(proposals)))
    return tuple(groups)


def checkpoint_pin(scope: InvestigationScope) -> dict[str, object]:
    raw = widget("checkpoint_record_json")
    if not raw:
        return {"state": "GAP", "reason": "CHECKPOINT_NOT_PROVIDED"}
    try:
        record = json.loads(raw)
        if not isinstance(record, dict):
            raise TypeError("record is not an object")
    except (json.JSONDecodeError, TypeError, ValueError):
        return {"state": "INVALID", "reason": "CHECKPOINT_JSON_INVALID"}
    now_raw = widget("checkpoint_now_utc")
    try:
        now = (
            datetime.fromisoformat(now_raw)
            if now_raw
            else datetime.now(UTC)
        )
    except ValueError:
        return {"state": "INVALID", "reason": "CHECKPOINT_CLOCK_INVALID"}
    try:
        result = classify_record(
            record,
            scope=scope,
            namespace_alias=widget("checkpoint_namespace_alias")
            or str(record.get("namespace_alias", "")),
            now_utc=now,
        )
    except Exception:  # noqa: BLE001 - classification failure is a closed GAP
        return {"state": "INVALID", "reason": "CHECKPOINT_CLASSIFY_FAILED"}
    return {"state": result.state, "reason": result.reason}


def _int_widget(name: str) -> int:
    try:
        return int(widget(name))
    except ValueError:
        blocked(f"{name.upper()}_INVALID")

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")

raw_scope = widget("scope_config_json")
if not raw_scope:
    blocked("SCOPE_CONFIG_MISSING")
try:
    scope = InvestigationScope.from_mapping(json.loads(raw_scope))
except Exception:  # noqa: BLE001 - malformed scope mapping is a closed stop
    blocked("SCOPE_CONFIG_INVALID")

pin = checkpoint_pin(scope)
if widget("require_checkpoint").lower() == "true" and pin["state"] != "FOUND_FRESH":
    blocked("CHECKPOINT_NOT_FRESH")
if widget("run_probe").lower() != "true":
    blocked("RUN_PROBE_DISABLED")
if not MLFLOW_AVAILABLE:
    blocked("MLFLOW_UNAVAILABLE")
base_run_id = widget("run_id")
if not base_run_id:
    blocked("RUN_ID_MISSING")
pinned_question = widget("pinned_question")
if not pinned_question:
    blocked("PINNED_QUESTION_MISSING")
adapter_config = widget("model_adapter_config_id")
secret_scope = widget("secret_scope")
secret_key = widget("secret_key")
if not adapter_config or not secret_scope or not secret_key:
    blocked("ADAPTER_OR_SECRET_REF_MISSING")

budget = RunBudget.from_widget_values(
    {
        name: widget(name)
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
keep_recent = _int_widget("keep_recent_groups")
max_history = _int_widget("max_history_bytes")
plan = parse_prefix_plan(widget("prefix_plan_json"))
if not 1 <= keep_recent < len(plan):
    blocked("MODES_NOT_DISTINCT")

from incident_investigation import NotebookRetrievalSource, SparkTimelineSource
from synthetic_incidents.databricks_retrieval_snapshot import DatabricksSnapshotReader

# One read source set backs every fresh dispatcher; dispatchers own the
# outcome history, the delivery registry and the call sequence per session.
timeline_source = SparkTimelineSource(spark)
retrieval_source = NotebookRetrievalSource(
    DatabricksSnapshotReader(spark, dbutils.fs), dbutils.fs
)


def fresh_dispatcher_real() -> object:
    return ToolDispatcher(
        scope=scope,
        timeline_source=timeline_source,
        retrieval_source=retrieval_source,
        max_tool_calls=budget.max_session_tool_calls,
    )


# COMMAND ----------

# Build the real prefix once: preload every pinned proposal through the
# dispatcher in a throwaway session whose model step answers empty. The
# answer is discarded; only the delivered paired results become the prefix.
all_proposals = tuple(p for _, props in plan for p in props)
prefix_session = InvestigationSession(
    session_id=f"session-{base_run_id}-prefix",
    scope=scope,
    dispatcher=fresh_dispatcher_real(),
    model=_EmptyStep(),
    strategy=ContextMode.PRELOADED,
    budget=budget,
    preload_plan=all_proposals,
)
prefix_turn = prefix_session.ask("Prefix construction; no answer is evidence.")
paired = prefix_turn.run.paired_results
if len(paired) != len(all_proposals) or any(
    item.call_id not in prefix_turn.run.delivered_call_ids for item in paired
):
    blocked("PREFIX_INCOMPLETE")
history_groups: list[HistoryGroup] = []
cursor = 0
for label, props in plan:
    chunk = paired[cursor : cursor + len(props)]
    cursor += len(props)
    try:
        history_groups.append(HistoryGroup(label, tuple(chunk)))
    except ProjectionRejected as error:
        blocked(error.code)

# COMMAND ----------

mode_records: list[dict[str, object]] = []
for mode in (HistoryMode.FULL, HistoryMode.TRIM, HistoryMode.COMPACT):
    try:
        projected = project_history(
            history_groups,
            mode=mode,
            keep_recent_groups=keep_recent,
            max_history_bytes=max_history,
        )
    except ProjectionRejected as error:
        mode_records.append(
            {"mode": mode.value, "stop": error.code, "evidence": None}
        )
        continue
    kept_proposals = tuple(
        p
        for idx in projected.kept_group_indexes
        for p in plan[idx][1]
    )
    mode_run_id = f"{base_run_id}-{mode.value.lower()}"
    observed_usage: dict[str, int] = {}

    def observe_usage(counts, _sink=observed_usage):
        for key in ("input_tokens", "output_tokens", "total_tokens"):
            value = counts.get(key)
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                _sink[key] = value

    def resolve_credential():
        return dbutils.secrets.get(scope=secret_scope, key=secret_key)

    measuring = _MeasuringStep(
        OpenCodeGoChatAdapter(
            session_id="ses_" + mode_run_id.removeprefix("run-"),
            usage_observer=observe_usage,
            credential=resolve_credential,
            timeout_s=budget.model_request_timeout_s,
        )
    )
    config = NotebookConfig(
        scope=scope,
        strategy=ContextMode.PRELOADED,
        budget=budget,
        run_id=mode_run_id,
        model_adapter_config_id=adapter_config,
        secret_scope=secret_scope,
        secret_key=secret_key,
        probe_enabled=True,
        preload_plan=kept_proposals,
    )
    record: dict[str, object] = {"mode": mode.value}
    try:
        entrypoint = InvestigationEntrypoint(
            config=config,
            dispatcher=fresh_dispatcher_real(),
            model=measuring,
        )
        turn = entrypoint.ask(projected.question_with_summary(pinned_question))
        entrypoint.merge_usage(observed_usage)
        run = turn.run
        answer = run.answer
        counts = {"OBSERVED": 0, "TIMELINE": 0, "HYPOTHESIS": 0, "GAP": 0, "NEXT_READ": 0}
        cited: list[str] = []
        if answer is not None:
            for section, claim in answer.claims():
                counts[section] = counts.get(section, 0) + 1
                cited.extend(claim.citations)
        grants = run.citation_check.grants if run.citation_check is not None else {}
        delivered_keys = {
            key for delivery in entrypoint.session.deliveries for key in delivery.evidence_keys
        }
        delivered_keys.update(g.evidence_key for g in grants.values())
        evidence = ModeEvidence(
            mode=mode.value,
            stop=run.stop.value if hasattr(run.stop, "value") else str(run.stop),
            citation_passed=bool(
                run.citation_check.passed if run.citation_check is not None else False
            ),
            granted_citations=tuple(sorted(grants)),
            cited_citations=tuple(dict.fromkeys(cited)),
            delivered_evidence_keys=tuple(sorted(delivered_keys)),
            summary_evidence_keys=projected.summary_evidence_keys,
            observed_claims=counts["OBSERVED"],
            timeline_claims=counts["TIMELINE"],
            hypothesis_claims=counts["HYPOTHESIS"],
            gap_claims=counts["GAP"],
            next_read_claims=counts["NEXT_READ"],
            finding_details=tuple(
                sorted({f"{f.section}:{f.detail}" for f in (run.citation_check.findings if run.citation_check else ())})
            ),
        )
        record.update(
            {
                "projection": projected.mapping(),
                "measurements": measuring.measurements,
                "usage": entrypoint.usage,
                "summary": entrypoint.summary(turn).mapping(),
                "evidence": {
                    "mode": evidence.mode,
                    "stop": evidence.stop,
                    "citation_passed": evidence.citation_passed,
                    "granted_citations": list(evidence.granted_citations),
                    "cited_citations": list(evidence.cited_citations),
                    "delivered_evidence_keys": list(evidence.delivered_evidence_keys),
                    "summary_evidence_keys": list(evidence.summary_evidence_keys),
                    "observed_claims": evidence.observed_claims,
                    "timeline_claims": evidence.timeline_claims,
                    "hypothesis_claims": evidence.hypothesis_claims,
                    "gap_claims": evidence.gap_claims,
                    "next_read_claims": evidence.next_read_claims,
                    "finding_details": list(evidence.finding_details),
                },
                "score_preview": score_mode_evidence(evidence).mapping(),
            }
        )
    except Exception as error:  # noqa: BLE001 - per-mode failure stays isolated
        record.update(
            {
                "stop": "MODE_RUN_FAILED",
                "error_class": type(error).__name__,
                "measurements": measuring.measurements,
            }
        )
    mode_records.append(record)

verdict = {
    "schema": VERDICT_SCHEMA,
    "created_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "scope_sha256": scope.scope_sha256,
    "batch_id": scope.batch_id,
    "manifest_version": scope.manifest_version,
    "retrieval_snapshot_sha256": scope.retrieval_snapshot_sha256,
    "checkpoint": pin,
    "prefix": {
        "groups": [label for label, _ in plan],
        "proposals_total": len(all_proposals),
        "keep_recent_groups": keep_recent,
        "max_history_bytes": max_history,
    },
    "modes": mode_records,
}
serialized = json.dumps(verdict, sort_keys=True)
if any(marker in serialized for marker in _FORBIDDEN_VERDICT_TEXT):
    blocked("VERDICT_LEAK_MARKER")
output_dir = widget("output_dir")
if output_dir:
    if not output_dir.startswith("/Volumes/") or ".." in output_dir.split("/"):
        blocked("OUTPUT_DIR_INVALID")
    target = output_dir.rstrip("/") + "/compaction-verdict.json"
    dbutils.fs.put(target, serialized, overwrite=True)
    verdict["written_to"] = target
else:
    verdict["written_to"] = "EXIT_ONLY"
exit_json(verdict)
