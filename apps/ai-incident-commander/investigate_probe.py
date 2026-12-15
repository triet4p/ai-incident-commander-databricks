"""Bounded model-and-tool investigation probe for the pinned timeline slice.

One closed request body selects exactly one arm:

- ``direct`` -- programmatic tool call only, no model step (the same closed
  call the MCP probe route makes);
- ``preload`` -- the managed tool is discovered and its schema is sent to
  the model before the first model step;
- ``on-demand`` -- the first model step carries only the tool name, never
  its schema; discovery happens only after the model selects the tool
  through a provider ``tool_calls`` entry, and the second (final) model
  step then receives the discovered schema and re-proposes the
  arguments. Only that re-proposal is parsed, validated and executed;
  the schema-blind first-step proposal is recorded for diagnosis but
  never called, and on-demand has no model step after the tool leg.

Hard bounds: at most one tool call and two model steps per request, pinned
model route, timeouts and per-step output budgets (the step-2 budget is
configurable via APP_STEP2_MAX_TOKENS and never below the step-1 baseline),
closed tool arguments validated against the same
pins as the MCP route, and a citation is reported only when the tool leg
itself granted one. The response is body-free: identifiers, hashes,
counts, timings and finish-reason class only -- never a provider message.
A rejected leg stops the arm fail-closed; nothing is retried and no result
is seeded: every value comes from a live leg in this request.

A completed arm also publishes one claim-level bundle in the producer
schema (``answer-producer-output/v1``) minted from its own tool delivery:
one ``TIMELINE`` claim citing the citation the leg actually granted for
the evidence it actually delivered. The bundle goes only to the injected
app-owned store; the response stays body-free and carries only the closed
``claim_publish`` outcome (status, counts, join keys, bundle hash). An arm
that did not complete, a delivery without a grant, or a malformed delivery
publishes nothing -- the store is never called on those paths.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

MODEL_ROUTE_URL = "https://opencode.ai/inference/go/openai/v1/chat/completions"
USER_AGENT = "ai-incident-commander/1.0"
INVESTIGATE_MAX_TOKENS = 512
# Step 2 (the post-tool answer in preload, the schema re-proposal in
# on-demand) carries its own finite budget: the shared 512 baseline
# truncated the observed step-2 answer, so step 2 defaults higher and is
# deployment-configurable through the environment pin below.
INVESTIGATE_STEP2_MAX_TOKENS = 2048
STEP2_MAX_TOKENS_ENV = "APP_STEP2_MAX_TOKENS"
INVESTIGATE_MODEL_TIMEOUT_S = 60.0
MAX_TOOL_CALLS = 1

# Claim-level publish contract, mirroring the producer-output schema: one
# fact claim per validated delivered evidence item, section ``TIMELINE``,
# citing the citation granted in this same run.
PRODUCER_SCHEMA = "answer-producer-output/v1"
CLAIM_SECTION = "TIMELINE"
_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_KIND = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")

# Pinned question and closed tool arguments. Values mirror the MCP route
# module's closed arguments and the dispatcher case pins; a caller cannot
# move them.
QUESTION = (
    "Using only observations available for this incident by the cutoff, "
    "list observed facts with evidence IDs and times, separate hypotheses, "
    "name remaining unknowns, and propose one read-only diagnostic step. "
    "Do not assert causation without evidence."
)
TOOL_NAME = "read_incident_timeline_v1"
CLOSED_ARGUMENTS = {
    "p_evidence_type": "ALERT_EVENT",
    "p_service_id": "checkout-api",
}
MODES = frozenset({"direct", "preload", "on-demand"})


def _resolve_step2_max_tokens(env: Mapping[str, str]) -> int:
    """Resolve the step-2 output budget; never below the step-1 baseline."""
    try:
        resolved = int(env.get(STEP2_MAX_TOKENS_ENV, "").strip())
    except ValueError:
        return INVESTIGATE_STEP2_MAX_TOKENS
    if resolved <= 0:
        return INVESTIGATE_STEP2_MAX_TOKENS
    return max(resolved, INVESTIGATE_MAX_TOKENS)

ModelTransport = Callable[[str, bytes, Mapping[str, str], float], tuple[int, Mapping[str, object]]]
DiscoverTool = Callable[[], Mapping[str, object]]
McpRun = Callable[[Mapping[str, str]], Mapping[str, object]]
ValidateArguments = Callable[[object], dict[str, str]]
BundleStore = Callable[[Mapping[str, object]], Mapping[str, object]]


def _utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _digest(value: Mapping[str, object]) -> str:
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _tool_last_name(name: object) -> str:
    if not isinstance(name, str) or not name:
        return ""
    return name.replace("__", ".").rsplit(".", 1)[-1]


def _usage(body: Mapping[str, object]) -> dict[str, int]:
    raw = body.get("usage")
    usage = raw if isinstance(raw, Mapping) else {}
    out: dict[str, int] = {}
    for provider_key, key in (
        ("prompt_tokens", "input_tokens"),
        ("completion_tokens", "output_tokens"),
        ("total_tokens", "total_tokens"),
    ):
        value = usage.get(provider_key)
        out[key] = value if isinstance(value, int) and not isinstance(value, bool) else 0
    return out


def _full_schema(argument_names: object) -> dict[str, object]:
    """OpenAI function schema built only from discovered closed arguments."""
    discovered = (
        {name for name in argument_names if isinstance(name, str)}
        if isinstance(argument_names, (list, tuple, set))
        else set()
    )
    keys = sorted(discovered & set(CLOSED_ARGUMENTS)) or sorted(CLOSED_ARGUMENTS)
    properties = {
        key: {"type": "string", "enum": [CLOSED_ARGUMENTS[key]]} for key in keys
    }
    return {
        "type": "function",
        "function": {
            "name": TOOL_NAME,
            "parameters": {
                "type": "object",
                "properties": properties,
                "required": keys,
                "additionalProperties": False,
            },
        },
    }


def _name_only_schema() -> dict[str, object]:
    """First-step on-demand spec: the tool name, deliberately no schema."""
    return {"type": "function", "function": {"name": TOOL_NAME}}


def _parse_proposed(raw: object) -> dict[str, object] | None:
    """Parse provider tool arguments; keep only closed scalar shapes."""
    parsed: object = raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return None
    if not isinstance(parsed, Mapping):
        return None
    out: dict[str, object] = {}
    for key, value in parsed.items():
        if not isinstance(key, str):
            return None
        if isinstance(value, str):
            out[key] = value[:128]
        elif isinstance(value, int) and not isinstance(value, bool):
            out[key] = value
        elif isinstance(value, list) and all(isinstance(item, str) for item in value):
            out[key] = list(value)[:8]
        else:
            return None
    return out


def _first_tool_call(body: Mapping[str, object]) -> dict[str, object] | None:
    choices = body.get("choices")
    first = choices[0] if isinstance(choices, list) and choices else {}
    message = first.get("message") if isinstance(first, Mapping) else None
    if not isinstance(message, Mapping):
        return None
    calls = message.get("tool_calls")
    if not isinstance(calls, list) or not calls:
        return None
    call = calls[0] if isinstance(calls[0], Mapping) else {}
    function = call.get("function") if isinstance(call, Mapping) else None
    if not isinstance(function, Mapping):
        return None
    return {
        "id": call.get("id") if isinstance(call.get("id"), str) else "",
        "name": function.get("name"),
        "arguments": function.get("arguments"),
        "message": message,
    }


def _step_record(step: int, body: Mapping[str, object], latency_ms: int, call: Mapping[str, object] | None) -> dict[str, object]:
    choices = body.get("choices")
    first = choices[0] if isinstance(choices, list) and choices else {}
    finish = first.get("finish_reason") if isinstance(first, Mapping) else None
    record: dict[str, object] = {
        "step": step,
        "latency_ms": latency_ms,
        "finish_reason": finish if isinstance(finish, str) else "OTHER",
        "usage": _usage(body),
        "tool_call_present": call is not None,
    }
    if call is not None:
        record["protocol_call_id"] = call.get("id", "")
        record["proposed_tool_name"] = _tool_last_name(call.get("name"))
        record["proposed_arguments"] = _parse_proposed(call.get("arguments"))
    return record


class _Model:
    """One bounded chat-completions leg; never returns provider content."""

    def __init__(self, env: Mapping[str, str], transport: ModelTransport, clock: Callable[[], float]) -> None:
        self._env = env
        self._transport = transport
        self._clock = clock

    def available(self) -> bool:
        return bool(self._env.get("MODEL_API_KEY")) and bool(self._env.get("APP_MODEL_ID"))

    def call(
        self,
        messages: list[dict[str, object]],
        *,
        tools: list[dict[str, object]] | None = None,
        max_tokens: int = INVESTIGATE_MAX_TOKENS,
    ) -> tuple[int, Mapping[str, object], int]:
        payload: dict[str, object] = {
            "model": self._env.get("APP_MODEL_ID", ""),
            "messages": messages,
            "max_tokens": max_tokens,
        }
        if tools is not None:
            payload["tools"] = tools
            payload["tool_choice"] = "auto"
        headers = {
            "Authorization": f"Bearer {self._env.get('MODEL_API_KEY', '')}",
            "Content-Type": "application/json",
            "x-opencode-session": "ses_" + uuid.uuid4().hex,
            "User-Agent": USER_AGENT,
        }
        started = self._clock()
        try:
            status, body = self._transport(
                MODEL_ROUTE_URL,
                json.dumps(payload).encode("utf-8"),
                headers,
                INVESTIGATE_MODEL_TIMEOUT_S,
            )
        except Exception:
            return 0, {}, round((self._clock() - started) * 1000)
        return status, body, round((self._clock() - started) * 1000)


def _execute_tool_leg(mcp_run: McpRun, validated: Mapping[str, str]) -> dict[str, object]:
    result = mcp_run(validated)
    if result.get("status") != "OK":
        return {
            "status": result.get("status") if isinstance(result.get("status"), str) else "REJECTED",
            "reason": result.get("reason") if isinstance(result.get("reason"), str) else None,
            "mcp_call_id": result.get("mcp_call_id"),
            "arguments_applied": result.get("arguments_applied"),
            "result_ref_id": None,
            "citation_id": None,
            "row_count": 0,
            "citation_granted": False,
            "incident_id": None,
            "evidence_id": None,
            "evidence_type": None,
            "payload_sha256": None,
            "environment_id": None,
            "service_id": None,
            "source_batch_id": None,
            "diagnostic_cutoff_utc": None,
            "source_pointer": None,
        }
    reference = result.get("reference") if isinstance(result.get("reference"), Mapping) else {}
    citation = result.get("citation") if isinstance(result.get("citation"), Mapping) else {}
    published = result.get("result") if isinstance(result.get("result"), Mapping) else {}
    return {
        "status": "OK",
        "reason": "NONE",
        "run_id": result.get("run_id"),
        "mcp_call_id": result.get("mcp_call_id"),
        "arguments_applied": result.get("arguments_applied"),
        "result_ref_id": reference.get("ref_id"),
        "citation_id": citation.get("citation_id"),
        "row_count": result.get("row_count"),
        "citation_granted": isinstance(citation.get("citation_id"), str) and bool(citation.get("citation_id")),
        "published_ref_id": reference.get("ref_id"),
        # Closed delivery fields the claim publisher validates before it
        # mints anything; identifiers and hashes only, never row content.
        "incident_id": published.get("incident_id"),
        "evidence_id": published.get("evidence_id"),
        "evidence_type": published.get("evidence_type"),
        "payload_sha256": published.get("payload_sha256"),
        "environment_id": published.get("environment_id"),
        "service_id": published.get("service_id"),
        "source_batch_id": published.get("source_batch_id"),
        "diagnostic_cutoff_utc": published.get("diagnostic_cutoff_utc"),
        "source_pointer": reference.get("source_pointer"),
    }


def _publish_claim(
    *,
    leg: Mapping[str, object],
    mode: str,
    run_id: str,
    env: Mapping[str, str],
    step2_max_tokens: int,
    started_all: float,
    started_at_utc: str,
    clock: Callable[[], float],
    bundle_store: BundleStore | None,
) -> dict[str, object]:
    """Publish one claim-level bundle from this run's own tool delivery.

    Only a completed arm reaches here. The claim is minted from the leg's
    delivery -- never from summary counts -- and only when every field the
    claim and citation shapes need is present and closed: a missing grant
    or a malformed delivery publishes nothing and the store is not called.
    The returned outcome is body-free (counts, join keys, bundle hash).
    """

    def text(key: str) -> str:
        value = leg.get(key)
        return value if isinstance(value, str) else ""

    def not_published(reason: str) -> dict[str, object]:
        return {
            "status": "NOT_PUBLISHED",
            "reason": reason,
            "schema": PRODUCER_SCHEMA,
            "claims": 0,
            "citation_id": None,
            "bundle_version": None,
            "bundle_sha256": None,
        }

    if bundle_store is None:
        return not_published("NO_STORE")
    citation_id = text("citation_id")
    if not leg.get("citation_granted") or not citation_id:
        return not_published("CITATION_NOT_GRANTED")
    evidence_id = text("evidence_id")
    incident_id = text("incident_id")
    ref_id = text("result_ref_id")
    if not (
        _ID.fullmatch(evidence_id)
        and _ID.fullmatch(incident_id)
        and _KIND.fullmatch(text("evidence_type"))
        and _HEX64.fullmatch(text("payload_sha256"))
        and text("source_pointer")
        and ref_id
    ):
        return not_published("MALFORMED_DELIVERY")

    duration_ms = round((clock() - started_all) * 1000)
    trace_event = {
        "kind": "INVESTIGATE_RUN",
        "run_id": run_id,
        "mcp_run_id": leg.get("run_id") if isinstance(leg.get("run_id"), str) else None,
        "mcp_call_id": leg.get("mcp_call_id") if isinstance(leg.get("mcp_call_id"), str) else None,
        "mode": mode,
        "citation_id": citation_id,
        "ref_id": ref_id,
        "evidence_id": evidence_id,
        "started_at_utc": started_at_utc,
        "finished_at_utc": _utc_now(),
        "duration_ms": duration_ms,
        "tool_calls": 1,
        "app_config_version": env.get("APP_CONFIG_VERSION", ""),
        "join_fields": ("run_id", "mcp_call_id", "citation_id", "ref_id"),
    }
    case = {
        "case_id": incident_id,
        "split": "dev",
        "status": "PUBLISHED",
        "pins": {
            "incident_id": incident_id,
            "environment_id": text("environment_id") or None,
            "service_id": text("service_id") or None,
            "batch_id": text("source_batch_id") or None,
            "cutoff_utc": text("diagnostic_cutoff_utc") or None,
            "run_id": run_id,
            "mcp_run_id": trace_event["mcp_run_id"],
            "mcp_call_id": trace_event["mcp_call_id"],
            "mode": mode,
            "config_version": env.get("APP_CONFIG_VERSION", ""),
            "prompt_version": env.get("APP_PROMPT_VERSION", ""),
            "model_adapter_config_id": env.get("APP_MODEL_ADAPTER_CONFIG_ID", ""),
            "model_id": env.get("APP_MODEL_ID", ""),
            "step2_max_tokens": step2_max_tokens,
            "tool_name": TOOL_NAME,
        },
        "claims": [
            {
                "claim_id": f"claim_{evidence_id}",
                "section": CLAIM_SECTION,
                "citations": [
                    {"citation_id": citation_id, "evidence_key": evidence_id}
                ],
            }
        ],
        "grants": {citation_id: evidence_id},
        "delivered_evidence_keys": [evidence_id],
        # No memory leg runs on this path, so the delivery is not fresh-
        # verified here; the trace is complete only as a join record.
        "trace_complete": False,
        "gap_claim_present": False,
        "metrics": {"end_to_end_ms": duration_ms, "tool_calls": 1},
        "trace_event": trace_event,
    }
    bundle = {"schema": PRODUCER_SCHEMA, "split": "dev", "cases": [case]}
    try:
        stored = bundle_store(bundle)
    except Exception:
        return not_published("STORE_UNAVAILABLE")
    if not isinstance(stored, Mapping) or stored.get("stored") is not True:
        return not_published("STORE_UNAVAILABLE")
    version = stored.get("bundle_version")
    bundle_sha = stored.get("bundle_sha256")
    return {
        "status": "PUBLISHED",
        "reason": "NONE",
        "schema": PRODUCER_SCHEMA,
        "claims": 1,
        "citation_id": citation_id,
        "bundle_version": version if isinstance(version, int) else None,
        "bundle_sha256": bundle_sha if isinstance(bundle_sha, str) else None,
    }


def run_investigate(
    env: Mapping[str, str],
    body: object,
    *,
    model_transport: ModelTransport,
    discover_tool: DiscoverTool,
    mcp_run: McpRun,
    validate_arguments: ValidateArguments,
    clock: Callable[[], float] = time.monotonic,
    bundle_store: BundleStore | None = None,
) -> dict[str, object]:
    """Run one bounded investigation arm and return a body-free summary."""
    started_all = clock()
    run_id = "run_" + uuid.uuid4().hex
    step2_max_tokens = _resolve_step2_max_tokens(env)
    base: dict[str, object] = {
        "observed_at": _utc_now(),
        "run_id": run_id,
        "status": "REJECTED",
        "reason": "MODE_INVALID",
        "tool_calls": 0,
        "model_steps": [],
        "mcp": None,
        "citation_granted": False,
        # Default outcome for every path that never reaches the publish
        # step; completed arms replace it with the real publish verdict.
        "claim_publish": {
            "status": "NOT_PUBLISHED",
            "reason": "NOT_ATTEMPTED",
            "schema": PRODUCER_SCHEMA,
            "claims": 0,
            "citation_id": None,
            "bundle_version": None,
            "bundle_sha256": None,
        },
        "pins": {
            "config_version": env.get("APP_CONFIG_VERSION", ""),
            "prompt_version": env.get("APP_PROMPT_VERSION", ""),
            "model_adapter_config_id": env.get("APP_MODEL_ADAPTER_CONFIG_ID", ""),
            "model_id": env.get("APP_MODEL_ID", ""),
            "step1_max_tokens": INVESTIGATE_MAX_TOKENS,
            "step2_max_tokens": step2_max_tokens,
            "tool_name": TOOL_NAME,
            "closed_arguments": dict(CLOSED_ARGUMENTS),
        },
    }

    def finish(extra: Mapping[str, object]) -> dict[str, object]:
        out = dict(base)
        out.update(extra)
        out["end_to_end_ms"] = round((clock() - started_all) * 1000)
        return out

    if (
        not isinstance(body, Mapping)
        or set(body) != {"mode"}
        or body.get("mode") not in MODES
    ):
        return finish({})
    mode = str(body["mode"])
    base["mode"] = mode

    if mode == "direct":
        leg_started = clock()
        leg = _execute_tool_leg(mcp_run, validate_arguments({}))
        extra: dict[str, object] = {
            "status": "OK" if leg["status"] == "OK" else "FAILED_MCP",
            "reason": "NONE" if leg["status"] == "OK" else leg.get("reason"),
            "tool_calls": MAX_TOOL_CALLS,
            "phases": {"description_phase": "programmatic_no_model"},
            "tool_leg_ms": round((clock() - leg_started) * 1000),
            "mcp": leg,
            "citation_granted": leg["citation_granted"],
        }
        if leg["status"] == "OK":
            extra["claim_publish"] = _publish_claim(
                leg=leg,
                mode=mode,
                run_id=run_id,
                env=env,
                step2_max_tokens=step2_max_tokens,
                started_all=started_all,
                started_at_utc=str(base["observed_at"]),
                clock=clock,
                bundle_store=bundle_store,
            )
        return finish(extra)

    model = _Model(env, model_transport, clock)
    if not model.available():
        return finish({"status": "FAILED_MODEL", "reason": "MODEL_NOT_CONFIGURED"})

    phases: dict[str, object] = {}
    tools: list[dict[str, object]]
    if mode == "preload":
        discover_started = clock()
        try:
            discovered = discover_tool()
        except Exception:
            return finish({"status": "FAILED_DISCOVERY", "reason": "DISCOVERY_FAILED", "phases": phases})
        phases["description_phase"] = "before_first_model_step"
        phases["discovery_ms"] = round((clock() - discover_started) * 1000)
        phases["discovered_tool_name"] = _tool_last_name(discovered.get("tool_name"))
        if phases["discovered_tool_name"] != TOOL_NAME:
            return finish({"status": "REJECTED", "reason": "DISCOVERY_REJECTED", "phases": phases})
        tools = [_full_schema(discovered.get("argument_names"))]
    else:  # on-demand: name only; schema discovery waits for tool selection
        phases["description_phase"] = "after_tool_selection"
        phases["tools_sent_step1"] = "name_only_no_schema"
        tools = [_name_only_schema()]

    messages: list[dict[str, object]] = [{"role": "user", "content": QUESTION}]
    status, reply, latency_ms = model.call(messages, tools=tools)
    if not 200 <= status < 300:
        return finish(
            {
                "status": "FAILED_MODEL",
                "reason": "MODEL_HTTP_ERROR" if status else "MODEL_TRANSPORT_FAILED",
                "phases": phases,
                "model_steps": [{"step": 1, "latency_ms": latency_ms, "tool_call_present": False}],
            }
        )
    call = _first_tool_call(reply)
    steps = [_step_record(1, reply, latency_ms, call)]
    if call is None:
        return finish(
            {"status": "NO_TOOL_CALL", "reason": "NONE", "phases": phases, "model_steps": steps}
        )
    if _tool_last_name(call.get("name")) != TOOL_NAME:
        return finish(
            {"status": "REJECTED", "reason": "TOOL_NOT_PINNED", "phases": phases, "model_steps": steps}
        )
    if mode == "on-demand":
        # Selection is done; the first-step proposal was made without the
        # schema, so it stays only in the step record above. Discover the
        # tool now and spend the second (final) model step re-proposing
        # from the discovered schema; that proposal is the operative one.
        discover_started = clock()
        try:
            discovered = discover_tool()
        except Exception:
            return finish(
                {"status": "FAILED_DISCOVERY", "reason": "DISCOVERY_FAILED", "phases": phases, "model_steps": steps}
            )
        phases["discovery_ms"] = round((clock() - discover_started) * 1000)
        phases["discovered_tool_name"] = _tool_last_name(discovered.get("tool_name"))
        if phases["discovered_tool_name"] != TOOL_NAME:
            return finish(
                {"status": "REJECTED", "reason": "DISCOVERY_REJECTED", "phases": phases, "model_steps": steps}
            )
        phases["tools_sent_step2"] = "full_schema_after_discovery"
        repropose_messages: list[dict[str, object]] = [
            {
                "role": "user",
                "content": QUESTION
                + f" Propose the arguments for {TOOL_NAME} from its discovered"
                " schema, which is now provided.",
            }
        ]
        status2, reply2, latency2 = model.call(
            repropose_messages,
            tools=[_full_schema(discovered.get("argument_names"))],
            max_tokens=step2_max_tokens,
        )
        reproposed_call = _first_tool_call(reply2) if 200 <= status2 < 300 else None
        steps.append(_step_record(2, reply2, latency2, reproposed_call))
        if not 200 <= status2 < 300:
            return finish(
                {
                    "status": "FAILED_MODEL",
                    "reason": "MODEL_HTTP_ERROR" if status2 else "MODEL_TRANSPORT_FAILED",
                    "phases": phases,
                    "model_steps": steps,
                }
            )
        if steps[-1]["finish_reason"] == "length":
            return finish(
                {
                    "status": "FAILED_MODEL_STEP2",
                    "reason": "OUTPUT_TRUNCATED",
                    "phases": phases,
                    "model_steps": steps,
                }
            )
        if reproposed_call is None:
            return finish(
                {"status": "NO_TOOL_CALL", "reason": "NONE", "phases": phases, "model_steps": steps}
            )
        if _tool_last_name(reproposed_call.get("name")) != TOOL_NAME:
            return finish(
                {"status": "REJECTED", "reason": "TOOL_NOT_PINNED", "phases": phases, "model_steps": steps}
            )
        call = reproposed_call

    proposed = _parse_proposed(call.get("arguments"))
    if proposed is None:
        return finish(
            {"status": "REJECTED", "reason": "ARGS_UNPARSEABLE", "phases": phases, "model_steps": steps}
        )
    try:
        validated = validate_arguments(proposed)
    except Exception:
        return finish(
            {"status": "REJECTED", "reason": "ARGS_OUT_OF_CONTRACT", "phases": phases, "model_steps": steps}
        )

    tool_started = clock()
    leg = _execute_tool_leg(mcp_run, validated)
    tool_leg_ms = round((clock() - tool_started) * 1000)
    if leg["status"] != "OK":
        return finish(
            {
                "status": "FAILED_MCP",
                "reason": leg.get("reason"),
                "phases": phases,
                "model_steps": steps,
                "tool_calls": 1,
                "tool_leg_ms": tool_leg_ms,
                "mcp": leg,
            }
        )

    if mode == "on-demand":
        # Both model steps are spent (selection, then re-proposal from the
        # discovered schema); there is no post-tool model step in the bound.
        return finish(
            {
                "status": "COMPLETED",
                "reason": "NONE",
                "phases": phases,
                "model_steps": steps,
                "tool_calls": 1,
                "tool_leg_ms": tool_leg_ms,
                "mcp": leg,
                "citation_granted": leg["citation_granted"],
                "claim_publish": _publish_claim(
                    leg=leg,
                    mode=mode,
                    run_id=run_id,
                    env=env,
                    step2_max_tokens=step2_max_tokens,
                    started_all=started_all,
                    started_at_utc=str(base["observed_at"]),
                    clock=clock,
                    bundle_store=bundle_store,
                ),
                "result_ref_sha256": _digest({"ref": leg.get("result_ref_id")}),
            }
        )

    # Second step sees only the body's published projection (ids/hashes),
    # never provider content from the tool leg beyond that projection.
    messages.append(call["message"])
    messages.append(
        {
            "role": "tool",
            "tool_call_id": call.get("id", ""),
            "content": json.dumps({"citation_granted": leg["citation_granted"], "result_ref_id": leg.get("result_ref_id")}),
        }
    )
    status2, reply2, latency2 = model.call(messages, max_tokens=step2_max_tokens)
    steps.append(_step_record(2, reply2, latency2, None))
    http_ok = 200 <= status2 < 300
    truncated = http_ok and steps[-1]["finish_reason"] == "length"
    completed = http_ok and not truncated
    extra = {
        "status": "COMPLETED" if completed else "FAILED_MODEL_STEP2",
        "reason": (
            "NONE"
            if completed
            else "OUTPUT_TRUNCATED"
            if truncated
            else "MODEL_HTTP_ERROR"
        ),
        "phases": phases,
        "model_steps": steps,
        "tool_calls": 1,
        "tool_leg_ms": tool_leg_ms,
        "mcp": leg,
        "citation_granted": leg["citation_granted"],
        "result_ref_sha256": _digest({"ref": leg.get("result_ref_id")}),
    }
    if completed:
        # A truncated or failed step-2 answer is not a completed arm, so
        # nothing is published for it (the default NOT_ATTEMPTED stands).
        extra["claim_publish"] = _publish_claim(
            leg=leg,
            mode=mode,
            run_id=run_id,
            env=env,
            step2_max_tokens=step2_max_tokens,
            started_all=started_all,
            started_at_utc=str(base["observed_at"]),
            clock=clock,
            bundle_store=bundle_store,
        )
    return finish(extra)


def run_investigate_request(
    body: object,
    env: Mapping[str, str],
    *,
    model_transport: ModelTransport,
    discover_tool: DiscoverTool,
    mcp_run: McpRun,
    validate_arguments: ValidateArguments,
    bundle_store: BundleStore | None = None,
) -> dict[str, object]:
    """HTTP entry point: the closed body allowlist is enforced inside."""
    return run_investigate(
        env,
        body,
        model_transport=model_transport,
        discover_tool=discover_tool,
        mcp_run=mcp_run,
        validate_arguments=validate_arguments,
        bundle_store=bundle_store,
    )
