"""Run-level limits owned by the runtime, not negotiable by a model.

The dispatcher enforces the per-call caps and the call counter.  These values
add the outer loop's round, payload and wall-clock ceilings; a real model
adapter sees them as information, while :mod:`tool_loop` enforces them before
any further inference or source read.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class RunBudget:
    """Ceilings for one investigation run (never a quality target)."""

    max_rounds: int = 6
    max_tool_calls: int = 12
    max_payload_bytes: int = 65_536
    wall_clock_timeout_s: float = 120.0

    def __post_init__(self) -> None:
        if self.max_rounds < 1:
            raise ValueError("max_rounds must be positive")
        if self.max_tool_calls < 1:
            raise ValueError("max_tool_calls must be positive")
        if self.max_payload_bytes < 1:
            raise ValueError("max_payload_bytes must be positive")
        if (
            not math.isfinite(self.wall_clock_timeout_s)
            or self.wall_clock_timeout_s <= 0
        ):
            raise ValueError("wall_clock_timeout_s must be a positive finite number")
