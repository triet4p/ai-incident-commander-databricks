"""Checks the bounded token-counter observation added to the model adapter.

The transport is scripted and local. Cost/allowance are never observed, no
credential reaches an observer, and a failing observer never changes the model
step contract. No live request is made.
"""

from incident_investigation import (
    ModelRequest,
    ModelStepFailed,
    OpenCodeGoChatAdapter,
    RunBudget,
)
from incident_investigation.opencode_go_adapter import TransportResponse

SECRET = "SYNTHETIC_SECRET_VALUE-do-not-log"
ANSWER = '{"observed":[],"gaps":[{"text":"no observation"}]}'


class ScriptedTransport:
    """One response, no network; records that it was called once."""

    def __init__(self, response: TransportResponse) -> None:
        self.response = response
        self.calls = 0

    def post(self, **_kwargs: object) -> TransportResponse:
        self.calls += 1
        return self.response


def _response(
    *, status: int = 200, usage: dict[str, object] | None = None
) -> TransportResponse:
    body: dict[str, object] = {
        "choices": [{"message": {"content": ANSWER}, "finish_reason": "stop"}]
    }
    if usage is not None:
        body["usage"] = usage
    return TransportResponse(status_code=status, body=body)


def _request() -> ModelRequest:
    return ModelRequest(
        round_index=0,
        messages=(),
        tool_schemas={},
        budget=RunBudget(),
        paired_results=(),
    )


def _adapter(
    transport: ScriptedTransport, observer: object | None
) -> OpenCodeGoChatAdapter:
    return OpenCodeGoChatAdapter(
        credential=lambda: SECRET,
        transport=transport,  # type: ignore[arg-type]
        session_id="ses_usage_probe",
        usage_observer=observer,  # type: ignore[arg-type]
    )


def test_only_allowlisted_token_counters_are_observed() -> None:
    seen: list[dict[str, int]] = []
    transport = ScriptedTransport(
        _response(
            usage={
                "prompt_tokens": 11,
                "completion_tokens": 7,
                "total_tokens": 18,
                "cost": 42.5,
                "opencode.allowance": {"remaining": 99},
            }
        )
    )
    adapter = _adapter(transport, lambda counts: seen.append(dict(counts)))
    step = adapter.next_step(_request())
    assert step.answer is not None
    assert transport.calls == 1
    assert seen == [{"input_tokens": 11, "output_tokens": 7, "total_tokens": 18}]
    assert SECRET not in str(seen)


def test_no_counter_on_error_and_no_observer_by_default() -> None:
    seen: list[dict[str, int]] = []
    transport = ScriptedTransport(_response(status=401, usage={"prompt_tokens": 5}))
    adapter = _adapter(transport, lambda counts: seen.append(dict(counts)))
    try:
        adapter.next_step(_request())
    except ModelStepFailed as error:
        assert type(error).__name__ == "ModelStepFailed"
        assert SECRET not in str(error)
    else:
        raise AssertionError("auth failure must stop the adapter")
    assert seen == []

    plain = _adapter(ScriptedTransport(_response(usage={"prompt_tokens": 5})), None)
    assert plain.next_step(_request()).answer is not None


def test_failing_observer_does_not_break_or_leak_the_model_step() -> None:
    def broken(_counts: dict[str, int]) -> None:
        raise RuntimeError(SECRET)

    transport = ScriptedTransport(_response(usage={"prompt_tokens": 3}))
    adapter = _adapter(transport, broken)
    step = adapter.next_step(_request())
    assert step.answer is not None


def test_truncated_exchange_preserves_only_closed_reason_and_allowlisted_usage() -> (
    None
):
    seen: list[dict[str, int]] = []
    body = dict(
        _response(
            usage={
                "prompt_tokens": 13,
                "completion_tokens": 1024,
                "total_tokens": 1037,
                "cost": 1.25,
            }
        ).body
    )
    body["choices"] = [
        {
            "message": {"content": f"private response {SECRET}"},
            "finish_reason": "length",
        }
    ]
    adapter = _adapter(ScriptedTransport(TransportResponse(200, body)), seen.append)

    try:
        adapter.next_step(_request())
    except ModelStepFailed as error:
        assert error.label == "OUTPUT_TRUNCATED"
        assert error.exchange is not None
        assert error.exchange.finish_reason_class == "LENGTH"
        assert error.exchange.usage == (
            ("input_tokens", 13),
            ("output_tokens", 1024),
            ("total_tokens", 1037),
        )
        assert SECRET not in str(error)
        assert "private response" not in str(error)
    else:
        raise AssertionError("length finish reason must fail the model step")

    assert seen == []
    assert SECRET not in repr(adapter)
