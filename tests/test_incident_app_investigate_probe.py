"""Local contracts for the app's bounded investigate arms.

Fake transport, discovery and tool legs only: these tests prove the closed
body allowlist, the description-timing difference between preload and
on-demand, fail-closed argument handling, and that no provider content
leaves the module. They never touch a network or a credential.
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
}
SECRET_TEXT = "PROVIDER_SECRET_MUST_NOT_LEAK"
CLOSED = {"p_evidence_type": "ALERT_EVENT", "p_service_id": "checkout-api"}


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

    def __init__(self, replies: list[dict], *, mcp_status: str = "OK") -> None:
        self.replies = list(replies)
        self.mcp_status = mcp_status
        self.order: list[str] = []
        self.payloads: list[dict] = []
        self.mcp_args: list[dict] = []

    def transport(self, url, body, headers, timeout):
        self.order.append("model")
        self.payloads.append(json.loads(body))
        reply = self.replies.pop(0) if self.replies else answer_body()
        return 200, reply

    def discover(self):
        self.order.append("discover")
        return {"tool_name": inv.TOOL_NAME, "argument_names": sorted(CLOSED)}

    def mcp_run(self, args):
        self.order.append("mcp")
        self.mcp_args.append(dict(args))
        if self.mcp_status != "OK":
            return {
                "status": "REJECTED",
                "reason": "TOOL_CALL_FAILED",
                "mcp_call_id": "call_fake_mcp",
                "arguments_applied": {},
            }
        return {
            "status": "OK",
            "reason": "NONE",
            "run_id": "run_fake_mcp",
            "mcp_call_id": "call_fake_mcp",
            "arguments_applied": dict(args),
            "row_count": 1,
            "reference": {"ref_id": "ref_fake123"},
            "citation": {"citation_id": "cite_fake123", "ref_id": "ref_fake123"},
        }

    def run(self, body, env=None):
        return inv.run_investigate(
            ENV if env is None else env,
            body,
            model_transport=self.transport,
            discover_tool=self.discover,
            mcp_run=self.mcp_run,
            validate_arguments=route.validate_arguments,
        )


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


def test_preload_discovers_and_shares_schema_before_first_model_step():
    harness = Harness([tool_call_body(CLOSED), answer_body()])
    result = harness.run({"mode": "preload"})
    assert result["status"] == "COMPLETED"
    assert harness.order == ["discover", "model", "mcp", "model"]
    first = harness.payloads[0]
    schema = first["tools"][0]["function"]["parameters"]
    assert schema["required"] == sorted(CLOSED)
    assert schema["properties"]["p_service_id"]["enum"] == ["checkout-api"]
    assert result["phases"]["description_phase"] == "before_first_model_step"
    assert result["model_steps"][0]["proposed_arguments"] == CLOSED
    assert result["citation_granted"] is True
    assert harness.mcp_args == [CLOSED]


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


def test_out_of_contract_proposal_fails_closed_before_tool_leg():
    harness = Harness([tool_call_body({"p_service_id": "other-service"})])
    result = harness.run({"mode": "preload"})
    assert result["status"] == "REJECTED"
    assert result["reason"] == "ARGS_OUT_OF_CONTRACT"
    assert "mcp" not in harness.order
    assert result["citation_granted"] is False


def test_unpinned_tool_name_is_rejected():
    harness = Harness([tool_call_body(CLOSED, name="some_other_tool")])
    result = harness.run({"mode": "preload"})
    assert result["status"] == "REJECTED"
    assert result["reason"] == "TOOL_NOT_PINNED"
    assert "mcp" not in harness.order


def test_mcp_rejection_grants_no_citation():
    harness = Harness([tool_call_body(CLOSED)], mcp_status="REJECTED")
    result = harness.run({"mode": "preload"})
    assert result["status"] == "FAILED_MCP"
    assert result["citation_granted"] is False
    assert result["mcp"]["citation_id"] is None


def test_missing_model_pin_fails_closed_before_any_leg():
    harness = Harness([])
    env = {**ENV, "MODEL_API_KEY": ""}
    result = harness.run({"mode": "preload"}, env=env)
    assert result["status"] == "FAILED_MODEL"
    assert harness.order == []


def test_provider_content_never_leaves_the_summary():
    harness = Harness([tool_call_body(CLOSED), answer_body()])
    result = harness.run({"mode": "preload"})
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
    harness = Harness([tool_call_body(CLOSED), answer_body()])
    result = harness.run({"mode": "preload"})
    assert harness.payloads[0]["max_tokens"] == inv.INVESTIGATE_MAX_TOKENS
    assert harness.payloads[1]["max_tokens"] == inv.INVESTIGATE_STEP2_MAX_TOKENS
    assert inv.INVESTIGATE_STEP2_MAX_TOKENS > inv.INVESTIGATE_MAX_TOKENS
    assert result["pins"]["step1_max_tokens"] == inv.INVESTIGATE_MAX_TOKENS
    assert result["pins"]["step2_max_tokens"] == inv.INVESTIGATE_STEP2_MAX_TOKENS

    on_demand = Harness([tool_call_body({}), tool_call_body(CLOSED)])
    result_od = on_demand.run(
        {"mode": "on-demand"}, env={**ENV, inv.STEP2_MAX_TOKENS_ENV: "4096"}
    )
    assert on_demand.payloads[0]["max_tokens"] == inv.INVESTIGATE_MAX_TOKENS
    assert on_demand.payloads[1]["max_tokens"] == 4096
    assert result_od["pins"]["step2_max_tokens"] == 4096


class _CapEnforcingHarness(Harness):
    """Fake provider whose step-2 answer needs `needed` tokens to finish."""

    def __init__(self, needed: int) -> None:
        super().__init__([tool_call_body(CLOSED)])
        self.needed = needed
        self.step = 0

    def transport(self, url, body, headers, timeout):
        self.order.append("model")
        payload = json.loads(body)
        self.payloads.append(payload)
        self.step += 1
        if self.step == 1:
            return 200, self.replies.pop(0)
        finish = "length" if payload["max_tokens"] < self.needed else "stop"
        used = min(self.needed, payload["max_tokens"])
        return 200, {
            "choices": [{"finish_reason": finish, "message": {"content": SECRET_TEXT}}],
            "usage": {
                "prompt_tokens": 21,
                "completion_tokens": used,
                "total_tokens": 21 + used,
            },
        }


def test_step2_no_longer_truncates_at_the_observed_answer_length():
    # The observed step-2 answer hit the old 512 ceiling exactly
    # (finish_reason=length at 512 output tokens); simulate an answer
    # needing 900 tokens under a provider that honours the requested cap.
    harness = _CapEnforcingHarness(needed=900)
    result = harness.run({"mode": "preload"})
    assert result["status"] == "COMPLETED"
    assert result["model_steps"][1]["finish_reason"] == "stop"
    assert harness.payloads[1]["max_tokens"] >= 900


def test_step2_at_the_old_baseline_still_truncates_and_is_not_completed():
    harness = _CapEnforcingHarness(needed=900)
    env = {**ENV, inv.STEP2_MAX_TOKENS_ENV: str(inv.INVESTIGATE_MAX_TOKENS)}
    result = harness.run({"mode": "preload"}, env=env)
    assert result["status"] == "FAILED_MODEL_STEP2"
    assert result["reason"] == "OUTPUT_TRUNCATED"
    assert result["model_steps"][1]["finish_reason"] == "length"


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
