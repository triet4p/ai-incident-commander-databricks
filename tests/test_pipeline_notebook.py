from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta, timezone
from typing import cast

import pytest

from synthetic_incidents.pipeline_notebook import (
    PIPELINE_STAGES,
    STAGE_NOTEBOOKS,
    PipelineRequest,
    PipelineRequestError,
    PipelineStageError,
    PipelineStateError,
    StageName,
    run_pipeline_notebook,
)

BATCH_ID = "batch-000000000000000000000000"
INCIDENT_ID = "incident-test"
CUTOFF = datetime(2030, 4, 15, 14, 20, tzinfo=UTC)


def _request(**overrides: object) -> PipelineRequest:
    values: dict[str, object] = {
        "batch_id": BATCH_ID,
        "incident_id": INCIDENT_ID,
        "diagnostic_cutoff_utc": CUTOFF,
        "manifest_version": "retrieval-v1",
    }
    values.update(overrides)
    return PipelineRequest(**values)


class FakeProbe:
    """Durable state double: only explicitly finished stages read as complete."""

    def __init__(self, done: set[StageName] | None = None) -> None:
        self.done: set[StageName] = set(done or ())
        self.calls: list[StageName] = []
        self.fail_on: StageName | None = None

    def completed(self, stage: StageName, request: PipelineRequest) -> bool:
        self.calls.append(stage)
        if self.fail_on == stage:
            raise PipelineStateError(f"state is inconsistent at {stage}", request=request)
        return stage in self.done


class FakeRunner:
    """Stage notebook double that records the exact widgets it received."""

    def __init__(
        self,
        probe: FakeProbe,
        *,
        fail_on: StageName | None = None,
        advance: bool = True,
        payload: Mapping[str, object] | None = None,
    ) -> None:
        self.probe = probe
        self.fail_on = fail_on
        self.advance = advance
        self.payload = payload
        self.calls: list[tuple[StageName, str, dict[str, str]]] = []

    def run(
        self,
        stage: StageName,
        notebook: str,
        arguments: Mapping[str, str],
    ) -> Mapping[str, object]:
        self.calls.append((stage, notebook, dict(arguments)))
        if self.fail_on == stage:
            raise RuntimeError("injected stage failure")
        if self.advance:
            self.probe.done.add(stage)
        return {"stage": stage, "status": "OK"} if self.payload is None else self.payload


def test_pipeline_runs_all_stages_in_order_with_one_shared_parameter_set() -> None:
    probe = FakeProbe()
    runner = FakeRunner(probe)
    request = _request(
        window_start_utc=CUTOFF,
        window_end_utc=CUTOFF + timedelta(minutes=10),
    )

    result = run_pipeline_notebook(request, probe, runner)

    assert [stage for stage, _, _ in runner.calls] == list(PIPELINE_STAGES)
    assert [notebook for _, notebook, _ in runner.calls] == [
        STAGE_NOTEBOOKS[stage] for stage in PIPELINE_STAGES
    ]
    assert result.status == "COMPLETE"
    assert result.executed == PIPELINE_STAGES
    assert result.skipped == ()
    assert result.as_dict()["status"] == "COMPLETE"

    arguments = {stage: values for stage, _, values in runner.calls}
    assert arguments["bronze"] == {"batch_id": BATCH_ID}
    assert arguments["silver"] == {"batch_id": BATCH_ID}
    assert arguments["corpus"] == {
        "batch_id": BATCH_ID,
        "manifest_version": "retrieval-v1",
    }
    assert arguments["gold"] == {
        "incident_id": INCIDENT_ID,
        "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
        "window_start_utc": "2030-04-15T14:20:00Z",
        "window_end_utc": "2030-04-15T14:30:00Z",
    }
    assert arguments["bronze"]["batch_id"] == arguments["corpus"]["batch_id"]


def test_gold_stage_receives_explicit_empty_window_widgets_when_unset() -> None:
    probe = FakeProbe({"bronze", "silver"})
    runner = FakeRunner(probe)

    run_pipeline_notebook(_request(), probe, runner)

    assert runner.calls[0] == (
        "gold",
        "gold_publish",
        {
            "incident_id": INCIDENT_ID,
            "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
            "window_start_utc": "",
            "window_end_utc": "",
        },
    )


def test_pipeline_skips_stages_whose_durable_output_already_verifies() -> None:
    probe = FakeProbe({"bronze", "silver"})
    runner = FakeRunner(probe)

    result = run_pipeline_notebook(_request(), probe, runner)

    assert [stage for stage, _, _ in runner.calls] == ["gold", "corpus"]
    assert result.skipped == ("bronze", "silver")
    assert result.executed == ("gold", "corpus")
    assert result.stages["bronze"] == {"status": "ALREADY_COMPLETE"}


def test_pipeline_stops_at_failed_stage_and_never_reports_complete() -> None:
    probe = FakeProbe()
    runner = FakeRunner(probe, fail_on="silver")

    with pytest.raises(PipelineStageError) as error:
        run_pipeline_notebook(_request(), probe, runner)

    assert error.value.stage == "silver"
    assert error.value.executed == ("bronze",)
    assert error.value.skipped == ()
    payload = error.value.as_dict()
    assert payload["status"] == "FAILED"
    assert payload["failed_stage"] == "silver"
    assert payload["executed_stages"] == ["bronze"]
    assert "COMPLETE" not in str(payload["status"])
    assert [stage for stage, _, _ in runner.calls] == ["bronze", "silver"]


def test_pipeline_rerun_resumes_from_durable_progress_after_failure() -> None:
    first_probe = FakeProbe()
    first_runner = FakeRunner(first_probe, fail_on="gold")
    with pytest.raises(PipelineStageError, match="stopped|failed"):
        run_pipeline_notebook(_request(), first_probe, first_runner)
    assert [stage for stage, _, _ in first_runner.calls] == ["bronze", "silver", "gold"]

    # A rerun starts a fresh probe: only completed tables decide where to resume.
    retry_probe = FakeProbe({"bronze", "silver"})
    retry_runner = FakeRunner(retry_probe)
    result = run_pipeline_notebook(_request(), retry_probe, retry_runner)

    assert [stage for stage, _, _ in retry_runner.calls] == ["gold", "corpus"]
    assert result.skipped == ("bronze", "silver")
    assert result.executed == ("gold", "corpus")
    assert result.status == "COMPLETE"


def test_stage_exiting_without_verified_output_is_not_reported_as_complete() -> None:
    probe = FakeProbe()
    runner = FakeRunner(probe, advance=False)

    with pytest.raises(PipelineStageError, match="without a verified durable result") as error:
        run_pipeline_notebook(_request(), probe, runner)

    assert error.value.stage == "bronze"
    assert error.value.as_dict()["status"] == "FAILED"


def test_stage_returning_an_empty_result_object_stops_the_flow() -> None:
    probe = FakeProbe()
    runner = FakeRunner(probe, payload={})

    with pytest.raises(PipelineStageError, match="no result object"):
        run_pipeline_notebook(_request(), probe, runner)


def test_inconsistent_durable_state_stops_without_running_that_stage() -> None:
    probe = FakeProbe({"bronze", "silver"})
    probe.fail_on = "gold"
    runner = FakeRunner(probe)

    with pytest.raises(PipelineStateError, match="inconsistent") as error:
        run_pipeline_notebook(_request(), probe, runner)

    assert error.value.stage == "gold"
    assert error.value.as_dict()["failed_stage"] == "gold"
    assert error.value.as_dict()["already_complete_stages"] == ["bronze", "silver"]
    assert runner.calls == []


def test_request_rejects_unpaired_or_reversed_window_before_any_stage() -> None:
    with pytest.raises(PipelineRequestError, match="together"):
        _request(window_start_utc=CUTOFF)
    with pytest.raises(PipelineRequestError, match="precede"):
        _request(
            window_start_utc=CUTOFF + timedelta(minutes=10),
            window_end_utc=CUTOFF,
        )


def test_request_requires_offset_aware_timestamps_and_valid_identifiers() -> None:
    with pytest.raises(PipelineRequestError, match="UTC offset"):
        _request(diagnostic_cutoff_utc=datetime(2030, 4, 15, 14, 20))
    with pytest.raises(PipelineRequestError, match="UTC offset"):
        _request(
            window_start_utc=datetime(2030, 4, 15, 14, 20),
            window_end_utc=datetime(2030, 4, 15, 14, 30, tzinfo=UTC),
        )
    with pytest.raises(PipelineRequestError, match="batch-"):
        _request(batch_id="batch-not-hex")
    with pytest.raises(PipelineRequestError, match="incident_id"):
        _request(incident_id="  ")
    with pytest.raises(PipelineRequestError, match="manifest_version"):
        _request(manifest_version="")


def test_request_normalizes_offsets_to_utc() -> None:
    request = _request(
        diagnostic_cutoff_utc=datetime(
            2030, 4, 15, 16, 20, tzinfo=timezone(timedelta(hours=2))
        )
    )

    assert request.diagnostic_cutoff_utc == CUTOFF
    assert cast(str, request.arguments_for("gold")["diagnostic_cutoff_utc"]) == (
        "2030-04-15T14:20:00Z"
    )


def test_local_cli_no_longer_exposes_the_old_pipeline_orchestrator() -> None:
    from synthetic_incidents.cli import _parser

    with pytest.raises(SystemExit):
        _parser().parse_args(["run-pipeline"])
