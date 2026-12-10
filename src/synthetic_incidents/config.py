"""Validated inputs for an offline synthetic incident fixture."""

from __future__ import annotations

from datetime import UTC, datetime
from hashlib import sha256
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .serialization import canonical_json, format_utc

ScenarioName = Literal["walkthrough-a", "walkthrough-b", "walkthrough-c", "fleet-v2"]
CONTRACT_VERSION = "1.0.0"
GENERATOR_VERSION = "1.0.0"
DEFAULT_SCENARIO_CLOCK_UTC = datetime(2030, 4, 15, 14, 20, tzinfo=UTC)


class GeneratorConfig(BaseModel):
    """Explicit scenario, seed, reference clock, and telemetry-scale settings."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    scenario: ScenarioName = "walkthrough-a"
    seed: int = Field(default=42, strict=True, ge=-(2**63), le=2**63 - 1)
    scenario_clock_utc: datetime = DEFAULT_SCENARIO_CLOCK_UTC
    traffic_scale: float = Field(default=1.0, gt=0, le=10, allow_inf_nan=False)

    @field_validator("scenario_clock_utc")
    @classmethod
    def require_and_normalize_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("scenario_clock_utc must include a UTC offset")
        return value.astimezone(UTC)

    @property
    def config_sha256(self) -> str:
        """Hash scenario configuration, keeping the separately recorded seed distinct."""
        serialized = canonical_json(
            {
                "scenario": self.scenario,
                "scenario_clock_utc": format_utc(self.scenario_clock_utc),
                "traffic_scale": self.traffic_scale,
            }
        )
        return sha256(serialized.encode("utf-8")).hexdigest()
