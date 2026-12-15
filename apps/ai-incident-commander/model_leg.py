"""Bounded chat-completions leg used by the investigation probe.

This module owns exactly the model-facing mechanics of one investigation
request: building the discovered-schema and name-only tool specs, parsing a
provider tool call, shaping the body-free step record, and making one
bounded chat-completions call per step. It never returns provider content to
callers beyond the parsed tool-call envelope and the step record: message
bodies, tool arguments beyond the closed shapes, and transport errors stay
inside this leg.

The class is transport-injected, so tests exercise every path with fake
transports and no network or credential. The pinned tool name and the
step-1 output baseline live here because every spec and default budget in
the leg depends on them; the investigation module re-exports them so its
public surface is unchanged.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Mapping

MODEL_ROUTE_URL = "https://opencode.ai/inference/go/openai/v1/chat/completions"
USER_AGENT = "ai-incident-commander/1.0"
MODEL_TIMEOUT_S = 60.0
TOOL_NAME = "read_incident_timeline_v2"
# Step-1 output baseline. The investigation module passes larger budgets
# explicitly for step 2; this default is only the step-1 floor.
DEFAULT_MAX_TOKENS = 512

ModelTransport = Callable[[str, bytes, Mapping[str, str], float], tuple[int, Mapping[str, object]]]


def tool_last_name(name: object) -> str:
    if not isinstance(name, str) or not name:
        return ""
    return name.replace("__", ".").rsplit(".", 1)[-1]


def usage_counts(body: Mapping[str, object]) -> dict[str, int]:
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


def full_schema(
    argument_names: object, closed_arguments: Mapping[str, object]
) -> dict[str, object]:
    """OpenAI function schema built only from discovered closed arguments."""
    discovered = (
        {name for name in argument_names if isinstance(name, str)}
        if isinstance(argument_names, (list, tuple, set))
        else set()
    )
    keys = sorted(discovered & set(closed_arguments)) or sorted(closed_arguments)
    properties = {
        key: {"type": "string", "enum": [closed_arguments[key]]} for key in keys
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


def name_only_schema() -> dict[str, object]:
    """First-step on-demand spec: the tool name, deliberately no schema."""
    return {"type": "function", "function": {"name": TOOL_NAME}}


def parse_proposed(raw: object) -> dict[str, object] | None:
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


def first_tool_call(body: Mapping[str, object]) -> dict[str, object] | None:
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


def step_record(
    step: int,
    body: Mapping[str, object],
    latency_ms: int,
    call: Mapping[str, object] | None,
) -> dict[str, object]:
    choices = body.get("choices")
    first = choices[0] if isinstance(choices, list) and choices else {}
    finish = first.get("finish_reason") if isinstance(first, Mapping) else None
    record: dict[str, object] = {
        "step": step,
        "latency_ms": latency_ms,
        "finish_reason": finish if isinstance(finish, str) else "OTHER",
        "usage": usage_counts(body),
        "tool_call_present": call is not None,
    }
    if call is not None:
        record["protocol_call_id"] = call.get("id", "")
        record["proposed_tool_name"] = tool_last_name(call.get("name"))
        record["proposed_arguments"] = parse_proposed(call.get("arguments"))
    return record


class ModelLeg:
    """One bounded chat-completions leg; never returns provider content."""

    def __init__(
        self,
        env: Mapping[str, str],
        transport: ModelTransport,
        clock: Callable[[], float],
    ) -> None:
        self._env = env
        self._transport = transport
        self._clock = clock

    def available(self) -> bool:
        return bool(self._env.get("MODEL_API_KEY")) and bool(
            self._env.get("APP_MODEL_ID")
        )

    def call(
        self,
        messages: list[dict[str, object]],
        *,
        tools: list[dict[str, object]] | None = None,
        max_tokens: int = DEFAULT_MAX_TOKENS,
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
                MODEL_TIMEOUT_S,
            )
        except Exception:
            return 0, {}, round((self._clock() - started) * 1000)
        return status, body, round((self._clock() - started) * 1000)
