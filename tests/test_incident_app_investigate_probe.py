"""Local contracts for the app's bounded investigate arms.

Fake transport, discovery and tool legs only: these tests prove the closed
body allowlist, the on-demand description timing, fail-closed argument
handling, and that no provider content leaves the module. They never
touch a network or a credential.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

_MODULES = Path(__file__).resolve().parents[1] / "apps" / "ai-incident-commander"


def _load(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _MODULES / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


route = _load("incident_mcp_route_inv", "mcp_route.py")
inv = _load("incident_investigate_probe_inv", "investigate_probe.py")

ENV = {
    "MODEL_API_KEY": "inline-fake-key",
    "APP_MODEL_ID": "inline-model",
    "APP_CONFIG_VERSION": "incident-app-config/v1",
    "APP_PROMPT_VERSION": "incident-probe-prompt/v1",
    "APP_MODEL_ADAPTER_CONFIG_ID": "opencode-go-t14",
    "DATABRICKS_HOST": "https://workspace.invalid",
    "APP_MCP_FUNCTION_ID": route.FUNCTION_FQN,
    "APP_MCP_EXECUTION_MODE": "DEFINER",
    route.CASE_ALLOWLIST_ENV: json.dumps(
        [
            {
                "case_id": route.PINNED_SLICE["incident_id"],
                "split": "holdout",
                "incident_id": route.PINNED_SLICE["incident_id"],
                "environment_id": "synthetic-production",
                "service_id": "checkout-api",
                "evidence_type": "ALERT_EVENT",
                "batch_id": route.PINNED_SLICE["source_batch_id"],
                "diagnostic_cutoff_utc": route.PINNED_SLICE["diagnostic_cutoff_utc"],
                "window_start_utc": route.PINNED_SLICE["event_time_start_utc"],
                "window_end_utc": route.PINNED_SLICE["event_time_end_exclusive_utc"],
                "default": True,
            }
        ]
    ),
}
SECRET_TEXT = "PROVIDER_SECRET_MUST_NOT_LEAK"
CLOSED = {"p_evidence_type": "ALERT_EVENT", "p_service_id": "checkout-api"}
# Inline fake delivery mirroring the pinned-slice identifiers the producer
# tests use; no project data is read here.
INCIDENT_ID = "incident-b516f1abb361d29196c56f57"
EVIDENCE_ID = "alert-event-7833dcfaab20766eff32d196"
PAYLOAD_SHA = "1c8e6950a19eb39ccbb743ba36eaf068c1ed392b9dfb3fc63dff32872e80323f"
SOURCE_POINTER = "ai_incident_commander.gold_layer.incident_timeline@batch-aeed29fa8bfe485b047bf8c8"


def tool_call_body(arguments: object, *, name: str = inv.TOOL_NAME) -> dict:
    return {
        "choices": [
            {
                "finish_reason": "tool_calls",
                "message": {
                    "content": SECRET_TEXT,
                    "tool_calls": [
                        {
                            "id": "call_fake_1",
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": arguments
                                if isinstance(arguments, str)
                                else json.dumps(arguments),
                            },
                        }
                    ],
                },
            }
        ],
        "usage": {"prompt_tokens": 11, "completion_tokens": 7, "total_tokens": 18},
    }


def answer_body() -> dict:
    return {
        "choices": [
            {
                "finish_reason": "stop",
                "message": {"content": SECRET_TEXT},
            }
        ],
        "usage": {"prompt_tokens": 21, "completion_tokens": 9, "total_tokens": 30},
    }


class Harness:
    """Fake legs recording call order and payloads."""

    def __init__(
        self,
        replies: list[dict],
        *,
        mcp_status: str = "OK",
        published: dict | None = None,
        with_citation: bool = True,
    ) -> None:
        self.replies = list(replies)
        self.mcp_status = mcp_status
        self.published = published or {}
        self.with_citation = with_citation
        self.order: list[str] = []
        self.payloads: list[dict] = []
        self.mcp_args: list[dict] = []
        self.mcp_pins: list[dict] = []

    def transport(self, url, body, headers, timeout):
        self.order.append("model")
        self.payloads.append(json.loads(body))
        reply = self.replies.pop(0) if self.replies else answer_body()
        return 200, reply

    def discover(self):
        self.order.append("discover")
        return {"tool_name": inv.TOOL_NAME, "argument_names": sorted(CLOSED)}

    def mcp_run(self, args, case_pin=None):
        self.order.append("mcp")
        self.mcp_args.append(dict(args))
        self.mcp_pins.append(dict(case_pin or {}))
        if self.mcp_status != "OK":
            return {
                "status": "REJECTED",
                "reason": "TOOL_CALL_FAILED",
                "mcp_call_id": "call_fake_mcp",
                "arguments_applied": {},
            }
        row = {
            "incident_id": INCIDENT_ID,
            "evidence_type": "ALERT_EVENT",
            "evidence_id": EVIDENCE_ID,
            "environment_id": "synthetic-production",
            "service_id": "checkout-api",
            "source_batch_id": "batch-aeed29fa8bfe485b047bf8c8",
            "payload_sha256": PAYLOAD_SHA,
            "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
            "observation": SECRET_TEXT,
        }
        row.update(self.published)
        return {
            "status": "OK",
            "reason": "NONE",
            "run_id": "run_fake_mcp",
            "mcp_call_id": "call_fake_mcp",
            "arguments_applied": dict(args),
            "row_count": 1,
            "result": row,
            "reference": {"ref_id": "ref_fake123", "source_pointer": SOURCE_POINTER},
            "citation": (
                {"citation_id": "cite_fake123", "ref_id": "ref_fake123"}
                if self.with_citation
                else {}
            ),
        }

    def run(self, body, env=None, bundle_store=None, resolve_case=None):
        return inv.run_investigate(
            ENV if env is None else env,
            body,
            model_transport=self.transport,
            discover_tool=self.discover,
            mcp_run=self.mcp_run,
            validate_arguments=route.validate_arguments,
            resolve_case=resolve_case
            or (lambda case_id=None: route.resolve_case_pin(ENV, case_id)),
            require_deployment_pins=lambda env: route.require_deployment_pins(env),
            bundle_store=bundle_store,
        )


class FakeBundleStore:
    """Records published bundles; can simulate a closed store failure."""

    def __init__(self, *, stored: bool = True, raises: bool = False) -> None:
        self.bundles: list[dict] = []
        self._stored = stored
        self._raises = raises

    def __call__(self, bundle):
        self.bundles.append(bundle)
        if self._raises:
            raise RuntimeError("STORE_DOWN_DETAIL")
        return {
            "stored": self._stored,
            "bundle_version": 7 if self._stored else None,
            "bundle_sha256": "f" * 64 if self._stored else None,
        }


def test_body_allowlist_rejects_anything_but_closed_mode():
    harness = Harness([])
    for body in (
        None,
        {},
        {"mode": "preload", "extra": 1},
        {"mode": "PRELOAD"},
        {"mode": "unknown"},
        {"Mode": "preload"},
    ):
        result = harness.run(body)
        assert result["status"] == "REJECTED"
        assert result["reason"] == "MODE_INVALID"
    assert harness.order == []


def test_direct_arm_calls_tool_programmatically_without_model():
    harness = Harness([])
    result = harness.run({"mode": "direct"})
    assert result["status"] == "OK"
    assert result["tool_calls"] == 1
    assert result["model_steps"] == []
    assert result["phases"]["description_phase"] == "programmatic_no_model"
    assert result["citation_granted"] is True
    assert result["mcp"]["citation_id"] == "cite_fake123"
    assert harness.order == ["mcp"] and harness.mcp_args == [{}]


def test_preload_mode_is_not_a_candidate_arm():
    harness = Harness([tool_call_body(CLOSED), answer_body()])
    result = harness.run({"mode": "preload"})
    assert result["status"] == "REJECTED"
    assert result["reason"] == "MODE_INVALID"
    assert result["tool_calls"] == 0
    assert harness.order == []
    assert harness.payloads == []


def test_on_demand_discovers_after_selection_and_reproposes_from_schema():
    harness = Harness([tool_call_body({}), tool_call_body(CLOSED)])
    result = harness.run({"mode": "on-demand"})
    assert result["status"] == "COMPLETED"
    assert harness.order == ["model", "discover", "model", "mcp"]
    first_fn = harness.payloads[0]["tools"][0]["function"]
    assert first_fn == {"name": inv.TOOL_NAME}
    second_schema = harness.payloads[1]["tools"][0]["function"]["parameters"]
    assert second_schema["required"] == sorted(CLOSED)
    assert second_schema["properties"]["p_service_id"]["enum"] == ["checkout-api"]
    assert second_schema["properties"]["p_evidence_type"]["enum"] == ["ALERT_EVENT"]
    assert result["phases"]["description_phase"] == "after_tool_selection"
    assert result["phases"]["tools_sent_step1"] == "name_only_no_schema"
    assert result["phases"]["tools_sent_step2"] == "full_schema_after_discovery"
    assert result["model_steps"][0]["proposed_arguments"] == {}
    assert result["model_steps"][1]["proposed_arguments"] == CLOSED
    assert len(result["model_steps"]) == 2
    assert result["tool_calls"] == 1
    assert harness.mcp_args == [CLOSED]
    assert result["citation_granted"] is True


def test_on_demand_uninformed_first_proposal_is_recorded_not_executed():
    blind = {"p_service_id": "other-service", "surprise": "x"}
    harness = Harness([tool_call_body(blind), tool_call_body(CLOSED)])
    result = harness.run({"mode": "on-demand"})
    assert result["status"] == "COMPLETED"
    assert harness.order == ["model", "discover", "model", "mcp"]
    assert result["model_steps"][0]["proposed_arguments"] == blind
    assert result["model_steps"][1]["proposed_arguments"] == CLOSED
    assert harness.mcp_args == [CLOSED]


def test_on_demand_reproposal_out_of_contract_fails_closed_before_tool_leg():
    for bad in (
        {"p_evidence_type": "ALERT_EVENT", "p_service_id": "other-service"},
        {"p_service_id": "checkout-api", "surprise": "x"},
    ):
        harness = Harness([tool_call_body({}), tool_call_body(bad)])
        result = harness.run({"mode": "on-demand"})
        assert result["status"] == "REJECTED"
        assert result["reason"] == "ARGS_OUT_OF_CONTRACT"
        assert harness.order == ["model", "discover", "model"]
        assert harness.mcp_args == []
        assert len(result["model_steps"]) == 2
        assert result["citation_granted"] is False


def test_on_demand_reproposal_without_tool_call_grants_nothing():
    harness = Harness([tool_call_body({}), answer_body()])
    result = harness.run({"mode": "on-demand"})
    assert result["status"] == "NO_TOOL_CALL"
    assert harness.order == ["model", "discover", "model"]
    assert "mcp" not in harness.order
    assert len(result["model_steps"]) == 2
    assert result["citation_granted"] is False


def test_no_tool_call_never_discovers_in_on_demand_and_grants_nothing():
    harness = Harness([answer_body()])
    result = harness.run({"mode": "on-demand"})
    assert result["status"] == "NO_TOOL_CALL"
    assert harness.order == ["model"]
    assert result["citation_granted"] is False
    assert result["mcp"] is None


def test_unpinned_tool_name_is_rejected():
    harness = Harness([tool_call_body(CLOSED, name="some_other_tool")])
    result = harness.run({"mode": "on-demand"})
    assert result["status"] == "REJECTED"
    assert result["reason"] == "TOOL_NOT_PINNED"
    assert "mcp" not in harness.order


def test_mcp_rejection_grants_no_citation():
    harness = Harness(
        [tool_call_body(CLOSED), tool_call_body(CLOSED)], mcp_status="REJECTED"
    )
    result = harness.run({"mode": "on-demand"})
    assert result["status"] == "FAILED_MCP"
    assert result["citation_granted"] is False
    assert result["mcp"]["citation_id"] is None


def test_missing_model_pin_fails_closed_before_any_leg():
    harness = Harness([])
    env = {**ENV, "MODEL_API_KEY": ""}
    result = harness.run({"mode": "on-demand"}, env=env)
    assert result["status"] == "FAILED_MODEL"
    assert harness.order == []


def test_provider_content_never_leaves_the_summary():
    harness = Harness([tool_call_body(CLOSED), tool_call_body(CLOSED)])
    result = harness.run({"mode": "on-demand"})
    assert SECRET_TEXT not in json.dumps(result)
    assert result["model_steps"][0]["usage"] == {
        "input_tokens": 11,
        "output_tokens": 7,
        "total_tokens": 18,
    }


def test_step2_budget_resolves_from_env_with_baseline_floor():
    resolve = inv._resolve_step2_max_tokens
    assert resolve(ENV) == inv.INVESTIGATE_STEP2_MAX_TOKENS
    assert resolve({**ENV, inv.STEP2_MAX_TOKENS_ENV: "4096"}) == 4096
    assert resolve({**ENV, inv.STEP2_MAX_TOKENS_ENV: "256"}) == inv.INVESTIGATE_MAX_TOKENS
    for raw in ("", " junk ", "0", "-8"):
        assert resolve({**ENV, inv.STEP2_MAX_TOKENS_ENV: raw}) == inv.INVESTIGATE_STEP2_MAX_TOKENS


def test_step2_budget_applies_to_second_call_only_and_is_pinned_in_summary():
    assert inv.INVESTIGATE_STEP2_MAX_TOKENS > inv.INVESTIGATE_MAX_TOKENS
    on_demand = Harness([tool_call_body({}), tool_call_body(CLOSED)])
    result_od = on_demand.run(
        {"mode": "on-demand"}, env={**ENV, inv.STEP2_MAX_TOKENS_ENV: "4096"}
    )
    assert on_demand.payloads[0]["max_tokens"] == inv.INVESTIGATE_MAX_TOKENS
    assert on_demand.payloads[1]["max_tokens"] == 4096
    assert result_od["pins"]["step2_max_tokens"] == 4096


class _CapEnforcingOnDemandHarness(Harness):
    """Fake provider whose step-2 re-proposal needs `needed` tokens."""

    def __init__(self, needed: int) -> None:
        super().__init__([])
        self.needed = needed
        self.step = 0

    def transport(self, url, body, headers, timeout):
        self.order.append("model")
        payload = json.loads(body)
        self.payloads.append(payload)
        self.step += 1
        if self.step == 1:
            return 200, tool_call_body({})
        reply = tool_call_body(CLOSED)
        if payload["max_tokens"] < self.needed:
            reply["choices"][0]["finish_reason"] = "length"
        return 200, reply


def test_on_demand_step2_truncation_distinguishes_old_baseline_from_new_pin():
    truncated = _CapEnforcingOnDemandHarness(needed=900)
    env = {**ENV, inv.STEP2_MAX_TOKENS_ENV: str(inv.INVESTIGATE_MAX_TOKENS)}
    result = truncated.run({"mode": "on-demand"}, env=env)
    assert result["status"] == "FAILED_MODEL_STEP2"
    assert result["reason"] == "OUTPUT_TRUNCATED"
    assert result["model_steps"][1]["finish_reason"] == "length"
    assert "mcp" not in truncated.order
    assert result["citation_granted"] is False

    completed = _CapEnforcingOnDemandHarness(needed=900)
    result_ok = completed.run({"mode": "on-demand"})
    assert result_ok["status"] == "COMPLETED"
    assert result_ok["model_steps"][1]["finish_reason"] == "tool_calls"
    assert result_ok["model_steps"][1]["proposed_arguments"] == CLOSED
    assert completed.mcp_args == [CLOSED]


def _assert_published_claim(result, store: FakeBundleStore, mode: str) -> None:
    publish = result["claim_publish"]
    assert publish["status"] == "PUBLISHED"
    assert publish["reason"] == "NONE"
    assert publish["schema"] == "answer-producer-output/v1"
    assert publish["claims"] == 1
    assert publish["citation_id"] == "cite_fake123"
    assert publish["bundle_version"] == 7
    assert publish["bundle_sha256"] == "f" * 64
    assert len(store.bundles) == 1
    bundle = store.bundles[0]
    assert bundle["schema"] == "answer-producer-output/v1"
    assert bundle["split"] == "holdout"
    case = bundle["cases"][0]
    assert case["status"] == "PUBLISHED"
    assert case["case_id"] == INCIDENT_ID
    assert case["split"] == "holdout"
    assert case["claims"] == [
        {
            "claim_id": f"claim_{EVIDENCE_ID}",
            "section": "TIMELINE",
            "citations": [{"citation_id": "cite_fake123", "evidence_key": EVIDENCE_ID}],
        }
    ]
    assert case["grants"] == {"cite_fake123": EVIDENCE_ID}
    assert case["delivered_evidence_keys"] == [EVIDENCE_ID]
    pins = case["pins"]
    assert pins["run_id"] == result["run_id"]
    assert pins["mcp_run_id"] == "run_fake_mcp"
    assert pins["mcp_call_id"] == "call_fake_mcp"
    assert pins["mode"] == mode
    assert pins["incident_id"] == INCIDENT_ID
    assert pins["tool_name"] == route.FUNCTION_NAME == inv.TOOL_NAME
    trace = case["trace_event"]
    assert trace["tool_name"] == route.FUNCTION_NAME
    assert trace["run_id"] == result["run_id"]
    assert trace["mcp_call_id"] == "call_fake_mcp"
    assert trace["citation_id"] == "cite_fake123"
    assert trace["ref_id"] == "ref_fake123"
    assert trace["evidence_id"] == EVIDENCE_ID
    # Neither the stored bundle nor the operational summary may carry row
    # content or provider text: identifiers and hashes only.
    assert SECRET_TEXT not in json.dumps(bundle)
    assert SECRET_TEXT not in json.dumps(result)


def test_each_completed_arm_publishes_claim_from_its_own_delivery():
    direct_store = FakeBundleStore()
    direct = Harness([]).run({"mode": "direct"}, bundle_store=direct_store)
    assert direct["status"] == "OK"
    _assert_published_claim(direct, direct_store, "direct")

    on_demand_store = FakeBundleStore()
    on_demand_harness = Harness([tool_call_body({}), tool_call_body(CLOSED)])
    on_demand = on_demand_harness.run({"mode": "on-demand"}, bundle_store=on_demand_store)
    assert on_demand["status"] == "COMPLETED"
    _assert_published_claim(on_demand, on_demand_store, "on-demand")

    # Each arm's bundle is keyed to its own run, never a shared summary.
    runs = {
        direct_store.bundles[0]["cases"][0]["pins"]["run_id"],
        on_demand_store.bundles[0]["cases"][0]["pins"]["run_id"],
    }
    assert len(runs) == 2


def test_completed_arm_without_store_publishes_nothing():
    result = Harness([]).run({"mode": "direct"})
    assert result["status"] == "OK"
    assert result["claim_publish"]["status"] == "NOT_PUBLISHED"
    assert result["claim_publish"]["reason"] == "NO_STORE"
    assert result["claim_publish"]["claims"] == 0


def test_malformed_delivery_publishes_nothing_and_skips_store():
    store = FakeBundleStore()
    harness = Harness([], published={"payload_sha256": "not-a-sha256"})
    result = harness.run({"mode": "direct"}, bundle_store=store)
    assert result["status"] == "OK"
    assert result["claim_publish"]["status"] == "NOT_PUBLISHED"
    assert result["claim_publish"]["reason"] == "MALFORMED_DELIVERY"
    assert store.bundles == []


def test_mcp_rejection_publishes_nothing():
    store = FakeBundleStore()
    harness = Harness(
        [tool_call_body(CLOSED), tool_call_body(CLOSED)], mcp_status="REJECTED"
    )
    result = harness.run({"mode": "on-demand"}, bundle_store=store)
    assert result["status"] == "FAILED_MCP"
    assert result["claim_publish"]["reason"] == "NOT_ATTEMPTED"
    assert store.bundles == []


def test_truncated_step2_publishes_nothing():
    store = FakeBundleStore()
    harness = _CapEnforcingOnDemandHarness(needed=900)
    env = {**ENV, inv.STEP2_MAX_TOKENS_ENV: str(inv.INVESTIGATE_MAX_TOKENS)}
    result = harness.run({"mode": "on-demand"}, env=env, bundle_store=store)
    assert result["status"] == "FAILED_MODEL_STEP2"
    assert result["claim_publish"]["reason"] == "NOT_ATTEMPTED"
    assert store.bundles == []


def test_missing_citation_grant_publishes_nothing_and_skips_store():
    store = FakeBundleStore()
    harness = Harness([], with_citation=False)
    result = harness.run({"mode": "direct"}, bundle_store=store)
    assert result["status"] == "OK"
    assert result["citation_granted"] is False
    assert result["claim_publish"]["status"] == "NOT_PUBLISHED"
    assert result["claim_publish"]["reason"] == "CITATION_NOT_GRANTED"
    assert result["claim_publish"]["claims"] == 0
    assert store.bundles == []


def test_store_failure_is_closed_and_publishes_nothing():
    for store in (FakeBundleStore(raises=True), FakeBundleStore(stored=False)):
        result = Harness([]).run({"mode": "direct"}, bundle_store=store)
        assert result["status"] == "OK"
        assert result["claim_publish"]["status"] == "NOT_PUBLISHED"
        assert result["claim_publish"]["reason"] == "STORE_UNAVAILABLE"
        assert result["claim_publish"]["claims"] == 0
        assert "STORE_DOWN_DETAIL" not in json.dumps(result)


OTHER_INCIDENT_ID = "incident-0123456789abcdef01234567"


def _other_case_pin() -> dict[str, object]:
    return {
        **route.resolve_case_pin(ENV),
        "case_id": OTHER_INCIDENT_ID,
        "incident_id": OTHER_INCIDENT_ID,
        "service_id": "payments-api",
        "batch_id": "batch-other0123456789abcdef",
    }


def _other_case_resolver(case_id=None):
    if case_id == OTHER_INCIDENT_ID:
        return _other_case_pin()
    raise route.RouteRejected("CASE_NOT_ALLOWLISTED")


def test_case_outside_allowlist_is_rejected_before_any_leg():
    for mode in ("direct", "on-demand"):
        store = FakeBundleStore()
        harness = Harness([answer_body()])
        result = harness.run(
            {"mode": mode, "case_id": OTHER_INCIDENT_ID}, bundle_store=store
        )
        assert result["status"] == "REJECTED"
        assert result["reason"] == "CASE_NOT_ALLOWLISTED"
        assert result["tool_calls"] == 0
        assert harness.order == []
        assert harness.payloads == []
        assert result["claim_publish"]["status"] == "NOT_PUBLISHED"
        assert store.bundles == []


def test_malformed_case_id_and_caller_supplied_pins_are_rejected():
    harness = Harness([])
    result = harness.run({"mode": "direct", "case_id": 123})
    assert result["reason"] == "CASE_NOT_ALLOWLISTED"
    assert harness.order == []

    result = harness.run(
        {"mode": "direct", "case_id": INCIDENT_ID, "incident_id": INCIDENT_ID}
    )
    assert result["status"] == "REJECTED"
    assert result["reason"] == "MODE_INVALID"
    assert harness.order == []


def test_allowlisted_case_id_drives_pin_and_published_bundle():
    store = FakeBundleStore()
    harness = Harness([])
    harness.published = {"incident_id": OTHER_INCIDENT_ID}
    result = harness.run(
        {"mode": "direct", "case_id": OTHER_INCIDENT_ID},
        bundle_store=store,
        resolve_case=_other_case_resolver,
    )
    assert result["status"] == "OK"
    assert harness.mcp_pins[0]["case_id"] == OTHER_INCIDENT_ID
    assert harness.mcp_pins[0]["service_id"] == "payments-api"
    assert result["pins"]["case_id"] == OTHER_INCIDENT_ID
    assert result["pins"]["split"] == "holdout"
    assert result["pins"]["closed_arguments"] == {
        "p_evidence_type": "ALERT_EVENT",
        "p_service_id": "payments-api",
    }
    assert result["claim_publish"]["status"] == "PUBLISHED"
    bundle = store.bundles[0]
    assert bundle["split"] == "holdout"
    case = bundle["cases"][0]
    assert case["case_id"] == OTHER_INCIDENT_ID
    assert case["trace_event"]["case_id"] == OTHER_INCIDENT_ID
    assert case["trace_event"]["split"] == "holdout"


def test_delivery_for_another_incident_publishes_nothing():
    store = FakeBundleStore()
    harness = Harness([])
    result = harness.run(
        {"mode": "direct", "case_id": OTHER_INCIDENT_ID},
        bundle_store=store,
        resolve_case=_other_case_resolver,
    )
    assert result["status"] == "OK"
    assert result["claim_publish"]["status"] == "NOT_PUBLISHED"
    assert result["claim_publish"]["reason"] == "CASE_PIN_MISMATCH"
    assert store.bundles == []


def test_default_case_pin_is_reported_when_no_case_id_given():
    result = Harness([]).run({"mode": "direct"})
    assert result["pins"]["case_id"] == INCIDENT_ID
    assert result["pins"]["split"] == "holdout"
    assert result["pins"]["closed_arguments"] == CLOSED


def test_missing_case_resolver_is_rejected_before_any_leg():
    for body in ({"mode": "direct"}, {"mode": "on-demand"}):
        store = FakeBundleStore()
        harness = Harness([tool_call_body(CLOSED), tool_call_body(CLOSED)])
        result = inv.run_investigate(
            ENV,
            body,
            model_transport=harness.transport,
            discover_tool=harness.discover,
            mcp_run=harness.mcp_run,
            validate_arguments=route.validate_arguments,
            bundle_store=store,
        )
        assert result["status"] == "REJECTED"
        assert result["reason"] == "CASE_CONFIG_INVALID"
        assert result["tool_calls"] == 0
        assert harness.order == []
        assert store.bundles == []


def test_wrong_deployment_pins_reject_investigate_before_model():
    bad_envs = [
        {
            **ENV,
            "APP_MCP_FUNCTION_ID": "ai_incident_commander.gold_layer.read_incident_timeline_v1",
        },
        {**ENV, "APP_MCP_EXECUTION_MODE": "INVOKER"},
        {k: v for k, v in ENV.items() if k != "APP_MCP_FUNCTION_ID"},
    ]
    for env in bad_envs:
        for mode in ("direct", "on-demand"):
            store = FakeBundleStore()
            harness = Harness([tool_call_body(CLOSED), tool_call_body(CLOSED)])
            result = harness.run({"mode": mode}, env=env, bundle_store=store)
            assert result["status"] == "REJECTED"
            assert result["reason"] == "PIN_MISMATCH"
            assert result["tool_calls"] == 0
            assert result["model_steps"] == []
            assert harness.order == []
            assert harness.payloads == []
            assert store.bundles == []


def test_discovery_pin_reason_is_preserved_not_collapsed():
    def failing_discover():
        raise route.RouteRejected("PIN_MISMATCH")

    harness = Harness([tool_call_body(CLOSED)])
    result = inv.run_investigate(
        ENV,
        {"mode": "on-demand"},
        model_transport=harness.transport,
        discover_tool=failing_discover,
        mcp_run=harness.mcp_run,
        validate_arguments=route.validate_arguments,
        resolve_case=lambda case_id=None: route.resolve_case_pin(ENV, case_id),
        require_deployment_pins=lambda env: route.require_deployment_pins(env),
    )
    assert result["status"] == "FAILED_DISCOVERY"
    assert result["reason"] == "PIN_MISMATCH"
    assert "mcp" not in harness.order


def test_dev_split_pin_from_resolver_is_rejected_before_any_leg():
    def dev_resolver(case_id=None):
        return {**route.resolve_case_pin(ENV, case_id), "split": "dev"}

    store = FakeBundleStore()
    harness = Harness([])
    result = harness.run(
        {"mode": "direct"}, bundle_store=store, resolve_case=dev_resolver
    )
    assert result["status"] == "REJECTED"
    assert result["reason"] == "CASE_NOT_ALLOWLISTED"
    assert harness.order == []
    assert store.bundles == []
