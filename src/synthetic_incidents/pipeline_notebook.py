"""Runtime-independent orchestration for the resumable notebook pipeline.

Transforms run as Databricks notebooks, not local processes. This module owns
only the ordering and resume rules so they can be tested without a workspace:

* one request fixes the batch, target and manifest; each stage receives only the
  parameters that stage owns;
* a stage is executed only when its durable output does not already verify;
* any stage failure stops the flow at that stage, and the result can never be
  reported as ``COMPLETE`` before the last stage has been read back;
* a rerun derives progress from the durable outputs again, so a crash between a
  stage exit and a later step resumes without rewriting a finished stage.

The durable outputs live in project-owned tables (Bronze/Silver batch status,
Gold incident timeline, Gold retrieval manifest) and are inspected by
``StageProbe``; this module never writes data and never reads evaluator material.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Literal, Protocol

from .serialization import format_utc
from .staged_fixture import StagedFixtureError, validate_batch_id

StageName = Literal["bronze", "silver", "gold", "corpus"]

PIPELINE_STAGES: tuple[StageName, ...] = ("bronze", "silver", "gold", "corpus")
STAGE_NOTEBOOKS: Mapping[StageName, str] = MappingProxyType(
    {
        "bronze": "bronze_ingest",
        "silver": "silver_normalize",
        "gold": "gold_publish",
        "corpus": "corpus_publish",
    }
)


class PipelineError(RuntimeError):
    """A run stopped before every stage's durable output verified."""

    status: Literal["FAILED"] = "FAILED"

    def __init__(self, message: str, *, request: PipelineRequest | None = None) -> None:
        super().__init__(message)
        self.request = request

    def as_dict(self) -> dict[str, object]:
        """Serialize a failure without ever presenting it as a completed run."""
        payload: dict[str, object] = {"status": self.status, "error": str(self)}
        if self.request is not None:
            payload.update(self.request.as_dict())
        return payload


class PipelineRequestError(PipelineError):
    """The widget values are not a valid or internally consistent request."""


class PipelineStateError(PipelineError):
    """Durable state is inconsistent; rerunning a stage blindly would be unsafe."""

    def __init__(
        self,
        message: str,
        *,
        request: PipelineRequest | None = None,
        stage: StageName | None = None,
        executed: tuple[StageName, ...] = (),
        skipped: tuple[StageName, ...] = (),
    ) -> None:
        super().__init__(message, request=request)
        self.stage = stage
        self.executed = executed
        self.skipped = skipped

    def as_dict(self) -> dict[str, object]:
        payload = super().as_dict()
        if self.stage is not None:
            payload.update(
                {
                    "failed_stage": self.stage,
                    "executed_stages": list(self.executed),
                    "already_complete_stages": list(self.skipped),
                }
            )
        return payload


class PipelineStageError(PipelineError):
    """A stage notebook failed or exited without its durable output advancing."""

    def __init__(
        self,
        stage: StageName,
        message: str,
        *,
        request: PipelineRequest,
        executed: tuple[StageName, ...] = (),
        skipped: tuple[StageName, ...] = (),
    ) -> None:
        super().__init__(message, request=request)
        self.stage = stage
        self.executed = executed
        self.skipped = skipped

    def as_dict(self) -> dict[str, object]:
        payload = super().as_dict()
        payload.update(
            {
                "failed_stage": self.stage,
                "executed_stages": list(self.executed),
                "already_complete_stages": list(self.skipped),
            }
        )
        return payload


@dataclass(frozen=True)
class PipelineRequest:
    """The one parameter set every stage must receive.

    The batch is the staged-fixture/Bronze identity; the retrieval manifest
    version is fixed for this run; the incident, cutoff and optional half-open
    window define the immutable Gold snapshot. Timestamps must carry an explicit
    offset so Spark and the contract validators agree on the instant.
    """

    batch_id: str
    incident_id: str
    diagnostic_cutoff_utc: datetime
    manifest_version: str
    window_start_utc: datetime | None = None
    window_end_utc: datetime | None = None

    def __post_init__(self) -> None:
        try:
            batch_id = validate_batch_id(self.batch_id)
        except StagedFixtureError as error:
            raise PipelineRequestError(str(error)) from error
        object.__setattr__(self, "batch_id", batch_id)

        for name in ("incident_id", "manifest_version"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise PipelineRequestError(f"{name} must be a non-empty string")
            object.__setattr__(self, name, value.strip())

        for name in ("diagnostic_cutoff_utc", "window_start_utc", "window_end_utc"):
            value = getattr(self, name)
            if value is None:
                continue
            if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
                raise PipelineRequestError(f"{name} must include an explicit UTC offset")
            object.__setattr__(self, name, value.astimezone(UTC))

        if (self.window_start_utc is None) != (self.window_end_utc is None):
            raise PipelineRequestError(
                "window_start_utc and window_end_utc must be supplied together"
            )
        if (
            self.window_start_utc is not None
            and self.window_end_utc is not None
            and self.window_start_utc >= self.window_end_utc
        ):
            raise PipelineRequestError("window_start_utc must precede window_end_utc")

    def arguments_for(self, stage: StageName) -> dict[str, str]:
        """Render the exact child-notebook widgets for one stage."""
        if stage in ("bronze", "silver"):
            return {"batch_id": self.batch_id}
        if stage == "gold":
            arguments = {
                "incident_id": self.incident_id,
                "diagnostic_cutoff_utc": format_utc(self.diagnostic_cutoff_utc),
                # Pass both window widgets explicitly, even when empty, so a
                # child run cannot inherit a stale interactive widget value.
                "window_start_utc": (
                    "" if self.window_start_utc is None else format_utc(self.window_start_utc)
                ),
                "window_end_utc": (
                    "" if self.window_end_utc is None else format_utc(self.window_end_utc)
                ),
            }
            return arguments
        return {"batch_id": self.batch_id, "manifest_version": self.manifest_version}

    def as_dict(self) -> dict[str, object]:
        return {
            "batch_id": self.batch_id,
            "incident_id": self.incident_id,
            "diagnostic_cutoff_utc": format_utc(self.diagnostic_cutoff_utc),
            "manifest_version": self.manifest_version,
            "window_start_utc": (
                None if self.window_start_utc is None else format_utc(self.window_start_utc)
            ),
            "window_end_utc": (
                None if self.window_end_utc is None else format_utc(self.window_end_utc)
            ),
        }


class StageProbe(Protocol):
    """Read the durable output that proves one stage finished for this request."""

    def completed(self, stage: StageName, request: PipelineRequest) -> bool: ...


class StageRunner(Protocol):
    """Execute one child notebook and return its parsed JSON exit payload."""

    def run(
        self,
        stage: StageName,
        notebook: str,
        arguments: Mapping[str, str],
    ) -> Mapping[str, object]: ...


@dataclass(frozen=True)
class PipelineRunResult:
    """A verified end-to-end run; only constructed after all four stages pass."""

    request: PipelineRequest
    executed: tuple[StageName, ...]
    skipped: tuple[StageName, ...]
    stages: Mapping[StageName, Mapping[str, object]]

    @property
    def status(self) -> Literal["COMPLETE"]:
        return "COMPLETE"

    def as_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {"status": self.status}
        payload.update(self.request.as_dict())
        payload.update(
            {
                "executed_stages": list(self.executed),
                "already_complete_stages": list(self.skipped),
                "stages": {stage: dict(values) for stage, values in self.stages.items()},
            }
        )
        return payload


def run_pipeline_notebook(
    request: PipelineRequest,
    probe: StageProbe,
    runner: StageRunner,
) -> PipelineRunResult:
    """Run remaining stages in contract order from durable, verified progress.

    A stage whose output already verifies is skipped, not rewritten. The probe
    is consulted again after every executed stage, so a notebook that exits
    successfully but leaves no durable result stops the flow instead of being
    reported as complete.
    """
    executed: list[StageName] = []
    skipped: list[StageName] = []
    stages: dict[StageName, Mapping[str, object]] = {}

    for stage in PIPELINE_STAGES:
        if _probe(probe, stage, request, executed, skipped):
            skipped.append(stage)
            stages[stage] = {"status": "ALREADY_COMPLETE"}
            continue

        try:
            payload = runner.run(stage, STAGE_NOTEBOOKS[stage], request.arguments_for(stage))
        except Exception as error:
            raise PipelineStageError(
                stage,
                f"{stage} stage failed: {error}",
                request=request,
                executed=tuple(executed),
                skipped=tuple(skipped),
            ) from error
        if not isinstance(payload, Mapping) or not payload:
            raise PipelineStageError(
                stage,
                f"{stage} stage returned no result object",
                request=request,
                executed=tuple(executed),
                skipped=tuple(skipped),
            )
        if not _probe(probe, stage, request, executed, skipped):
            raise PipelineStageError(
                stage,
                f"{stage} stage exited without a verified durable result",
                request=request,
                executed=tuple(executed),
                skipped=tuple(skipped),
            )
        executed.append(stage)
        stages[stage] = dict(payload)

    return PipelineRunResult(
        request=request,
        executed=tuple(executed),
        skipped=tuple(skipped),
        stages=stages,
    )


def _probe(
    probe: StageProbe,
    stage: StageName,
    request: PipelineRequest,
    executed: list[StageName],
    skipped: list[StageName],
) -> bool:
    try:
        return bool(probe.completed(stage, request))
    except PipelineStateError as error:
        if error.stage is not None:
            raise
        raise PipelineStateError(
            str(error),
            request=request,
            stage=stage,
            executed=tuple(executed),
            skipped=tuple(skipped),
        ) from error
    except PipelineError:
        raise
    except Exception as error:
        raise PipelineStateError(
            f"Cannot read durable state for {stage}: {error}",
            request=request,
            stage=stage,
            executed=tuple(executed),
            skipped=tuple(skipped),
        ) from error
