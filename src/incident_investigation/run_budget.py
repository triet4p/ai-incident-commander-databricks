"""Run-level limits owned by the runtime, not negotiable by a model.

The dispatcher enforces the per-call caps and the call counter.  These values
add the outer loop's round, payload and wall-clock ceilings; a real model
adapter sees them as information, while :mod:`tool_loop` enforces them before
any further inference or source read.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class RunBudget:
    """Validated ceilings for one run and its in-memory session."""

    max_rounds: int = 12
    max_tool_calls: int = 24
    max_session_tool_calls: int = 48
    max_payload_bytes: int = 262_144
    wall_clock_timeout_s: float = 300.0
    model_request_timeout_s: float = 20.0

    def __post_init__(self) -> None:
        integer_limits = (
            ("max_rounds", self.max_rounds, 64),
            ("max_tool_calls", self.max_tool_calls, 256),
            ("max_session_tool_calls", self.max_session_tool_calls, 1024),
            ("max_payload_bytes", self.max_payload_bytes, 1_048_576),
        )
        for name, value, maximum in integer_limits:
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError(f"{name} must be an integer between 1 and {maximum}")
        if self.max_session_tool_calls < self.max_tool_calls:
            raise ValueError("max_session_tool_calls must cover max_tool_calls")
        for name, value in (
            ("wall_clock_timeout_s", self.wall_clock_timeout_s),
            ("model_request_timeout_s", self.model_request_timeout_s),
        ):
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                raise TypeError(f"{name} must be a number")
            if not math.isfinite(value) or not 0 < value <= 3600:
                raise ValueError(
                    f"{name} must be a positive finite number at most 3600"
                )
        if self.model_request_timeout_s > self.wall_clock_timeout_s:
            raise ValueError(
                "model_request_timeout_s cannot exceed wall_clock_timeout_s"
            )

    @classmethod
    def from_widget_values(
        cls, values: Mapping[str, str], *, profile: str
    ) -> RunBudget:
        """Build a bounded custom budget or the explicitly small probe preset."""
        if profile == "probe":
            return cls(
                max_rounds=2,
                max_tool_calls=2,
                max_session_tool_calls=4,
                max_payload_bytes=65_536,
                wall_clock_timeout_s=30.0,
                model_request_timeout_s=20.0,
            )
        if profile != "custom":
            raise ValueError("budget_profile must be probe or custom")

        integer_names = (
            "max_rounds",
            "max_tool_calls",
            "max_session_tool_calls",
            "max_payload_bytes",
        )
        parsed: dict[str, int | float] = {}
        for name in integer_names:
            raw = values.get(name, "")
            if not isinstance(raw, str) or not raw.isascii() or not raw.isdecimal():
                raise ValueError(f"{name} must be a positive integer")
            parsed[name] = int(raw)
        for name in ("wall_clock_timeout_s", "model_request_timeout_s"):
            raw = values.get(name, "")
            try:
                parsed[name] = float(raw)
            except (TypeError, ValueError):
                raise ValueError(f"{name} must be a positive finite number") from None
        return cls(**parsed)  # type: ignore[arg-type]
