"""Validate the evaluator-only case reconciliation against deterministic fixtures."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from synthetic_incidents.cli import main
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION, GeneratorConfig
from synthetic_incidents.evaluator_cases import EvaluatorCaseError, validate_evaluation_cases
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.models import SourceRecord, SyntheticDataset
from synthetic_incidents.serialization import format_utc

CUTOFF = datetime(2030, 4, 15, 14, 20, tzinfo=UTC)
SENTINEL = "TEST_EVAL_SENTINEL_fixture_only_123"


def _fixture_dataset() -> SyntheticDataset:
    return generate_dataset(
        GeneratorConfig(
            scenario="walkthrough-a",
            seed=7,
            scenario_clock_utc=CUTOFF,
            traffic_scale=1.0,
        )
    )


def _reference(record: SourceRecord) -> dict[str, object]:
    return {
        "source_record_id": record.source_record_id,
        "event_time_utc": record.payload["event_time_utc"],
        "source_available_at_utc": format_utc(record.source_available_at_utc),
        "meaning": "fixture observation",
    }


def _write_documents(tmp_path: Path) -> tuple[Path, Path, SyntheticDataset]:
    dataset = _fixture_dataset()
    incident = next(record for record in dataset.records if record.source_name == "incident")
    metrics = [
        record
        for record in dataset.records
        if record.source_name == "metric_sample"
        and record.source_available_at_utc <= CUTOFF
    ]
    incident_id = str(incident.payload["incident_id"])
    evaluator = {
        "schema_version": "incident-evaluator-rubric/v2",
        "storage_note": "private fixture-only document",
        "reference_key_note": "references are source_record_id values",
        "leakage_sentinel": SENTINEL,
        "cases": [
            {
                "case_id": "case-test",
                "fixture": {
                    "scenario": "walkthrough-a",
                    "seed": 7,
                    "scenario_clock_utc": "2030-04-15T14:20:00Z",
                    "traffic_scale": 1.0,
                    "contract_version": CONTRACT_VERSION,
                    "generator_version": GENERATOR_VERSION,
                    "batch_id": dataset.batch_id,
                    "config_sha256": dataset.config.config_sha256,
                    "logical_sha256": dataset.logical_sha256,
                },
                "snapshot_check": {
                    "incident_id": incident_id,
                    "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
                },
                "answerability": "synthetic test-only fixture",
                "expected_timeline": [_reference(metrics[0])],
                "supporting_source_record_ids": [metrics[1].source_record_id],
                "counterevidence_source_record_ids": [],
                "excluded_by_scope": [],
                "excluded_by_cutoff": [],
                "acceptable_hypotheses": ["one plausible lead"],
                "required_unknowns": ["causal confirmation"],
                "non_speculation": ["do not assert causation"],
            }
        ],
    }
    public = {
        "schema_version": "incident-agent-inputs/v1",
        "handoff_note": "pass only the agent_input object",
        "cases": [
            {
                "case_id": "case-test",
                "release_state": "fixture only",
                "agent_input": {
                    "incident_id": incident_id,
                    "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
                    "question": "Explain the observed symptoms using only evidence available at the cutoff.",
                },
            }
        ],
    }
    evaluator_path = tmp_path / "evaluator-only.json"
    public_path = tmp_path / "agent-inputs.json"
    evaluator_path.write_text(json.dumps(evaluator), encoding="utf-8")
    public_path.write_text(json.dumps(public), encoding="utf-8")
    return evaluator_path, public_path, dataset


def test_validator_accepts_regenerated_fixture_and_public_separation(tmp_path: Path) -> None:
    evaluator_path, public_path, _ = _write_documents(tmp_path)

    report = validate_evaluation_cases(evaluator_path, public_path)

    assert len(report.cases) == 1
    assert report.cases[0].record_count > 0
    assert report.cases[0].expected_count == 1
    assert "No labels or expected evidence IDs were printed." in report.render()


def test_validator_rejects_expected_reference_time_drift(tmp_path: Path) -> None:
    evaluator_path, public_path, _ = _write_documents(tmp_path)
    payload = json.loads(evaluator_path.read_text(encoding="utf-8"))
    payload["cases"][0]["expected_timeline"][0]["event_time_utc"] = "2030-04-15T14:06:00Z"
    evaluator_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(EvaluatorCaseError, match="event time"):
        validate_evaluation_cases(evaluator_path, public_path)


def test_validator_rejects_fixture_hash_drift_and_leaked_sentinel(tmp_path: Path) -> None:
    evaluator_path, public_path, _ = _write_documents(tmp_path)
    payload = json.loads(evaluator_path.read_text(encoding="utf-8"))
    payload["cases"][0]["fixture"]["logical_sha256"] = "0" * 64
    evaluator_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(EvaluatorCaseError, match="logical hash"):
        validate_evaluation_cases(evaluator_path, public_path)

    evaluator_path, public_path, _ = _write_documents(tmp_path)
    public = json.loads(public_path.read_text(encoding="utf-8"))
    public["cases"][0]["agent_input"]["question"] = f"Leaked {SENTINEL}"
    public_path.write_text(json.dumps(public), encoding="utf-8")

    with pytest.raises(EvaluatorCaseError, match="sentinel"):
        validate_evaluation_cases(evaluator_path, public_path)


def test_cli_uses_ignored_data_defaults_and_excludes_data_from_scan(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_dir = tmp_path / "data"
    private_dir = data_dir / "private"
    public_dir = data_dir / "public"
    private_dir.mkdir(parents=True)
    public_dir.mkdir()
    evaluator_path, public_path, _ = _write_documents(data_dir)
    evaluator_path.replace(private_dir / "s02-t09-evaluator-only.json")
    public_path.replace(public_dir / "historical-agent-inputs.json")

    monkeypatch.chdir(tmp_path)
    exit_code = main(["validate-eval-cases"])

    output = capsys.readouterr().out
    assert exit_code == 0
    assert "Validated 1 evaluator cases" in output
    assert "No labels or expected evidence IDs were printed." in output
    assert SENTINEL not in output
