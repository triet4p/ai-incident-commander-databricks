"""Validate evaluator-only case truth against deterministic fixtures and public inputs."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, field_validator

from .config import (
    CONTRACT_VERSION,
    GENERATOR_VERSION,
    GeneratorConfig,
    ScenarioName,
)
from .generator import generate_dataset
from .models import SourceRecord, SyntheticDataset
from .serialization import format_utc

PUBLIC_INPUT_SCHEMA = "incident-agent-inputs/v1"
EVALUATOR_SCHEMA = "incident-evaluator-rubric/v2"
_EVENT_TIME_KEYS = ("event_time_utc", "started_at_utc", "opened_at_utc")
_SKIPPED_SCAN_DIRECTORIES = frozenset(
    {
        ".git",
        ".tmp",
        ".venv",
        "__pycache__",
        ".pytest_cache",
        ".ruff_cache",
        "node_modules",
        "data",
    }
)


class EvaluatorCaseError(RuntimeError):
    """The evaluator-only set is incomplete, inconsistent, or leaks into a public artifact."""


class FixtureIdentity(BaseModel):
    """Recorded generator inputs and the deterministic identity they must reproduce."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    scenario: ScenarioName
    seed: int
    scenario_clock_utc: datetime
    traffic_scale: float
    contract_version: str
    generator_version: str
    batch_id: str
    config_sha256: str
    logical_sha256: str

    @field_validator("scenario_clock_utc")
    @classmethod
    def require_explicit_offset(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("scenario_clock_utc must include an explicit offset")
        return value.astimezone(UTC)


class SnapshotCheck(BaseModel):
    """Observed published-snapshot facts; extra keys keep evaluator notes forward-compatible."""

    model_config = ConfigDict(extra="allow", frozen=True)

    incident_id: str
    diagnostic_cutoff_utc: datetime

    @field_validator("diagnostic_cutoff_utc")
    @classmethod
    def require_explicit_offset(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("diagnostic_cutoff_utc must include an explicit offset")
        return value.astimezone(UTC)


class TimelineReference(BaseModel):
    """One expected evidence reference with its event and availability times."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    source_record_id: str
    event_time_utc: datetime
    source_available_at_utc: datetime
    meaning: str


class ExcludedReference(BaseModel):
    """Evidence that must stay out of a case, with the authored exclusion reason."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    source_record_id: str
    event_time_utc: datetime
    source_available_at_utc: datetime
    reason: str


class EvaluatorCase(BaseModel):
    """One evaluator-only case: deterministic fixture identity plus authored rubric."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    case_id: str
    fixture: FixtureIdentity
    snapshot_check: SnapshotCheck
    answerability: str
    expected_timeline: tuple[TimelineReference, ...]
    supporting_source_record_ids: tuple[str, ...] = ()
    counterevidence_source_record_ids: tuple[str, ...] = ()
    excluded_by_scope: tuple[ExcludedReference, ...] = ()
    excluded_by_cutoff: tuple[ExcludedReference, ...] = ()
    acceptable_hypotheses: tuple[str, ...]
    required_unknowns: tuple[str, ...]
    next_steps: tuple[str, ...] = ()
    non_speculation: tuple[str, ...]
    previous_invalid_snapshot: Mapping[str, object] | None = None
    reference_corrections: str | None = None


class EvaluatorSet(BaseModel):
    """The private evaluator-only document."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal["incident-evaluator-rubric/v2"]
    storage_note: str
    reference_key_note: str
    leakage_sentinel: str
    cases: tuple[EvaluatorCase, ...]

    @field_validator("leakage_sentinel")
    @classmethod
    def require_non_empty_sentinel(cls, value: str) -> str:
        if len(value.strip()) < 8:
            raise ValueError("leakage_sentinel must be a non-trivial marker")
        return value


class AgentInput(BaseModel):
    """The only fields that may be handed to a diagnostic agent."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    incident_id: str
    diagnostic_cutoff_utc: datetime
    question: str

    @field_validator("diagnostic_cutoff_utc")
    @classmethod
    def require_explicit_offset(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("diagnostic_cutoff_utc must include an explicit offset")
        return value.astimezone(UTC)


class PublicCase(BaseModel):
    """One public case entry; metadata is separate from the agent input."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    case_id: str
    release_state: str
    agent_input: AgentInput


class PublicInputSet(BaseModel):
    """The public input-only document."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal["incident-agent-inputs/v1"]
    handoff_note: str
    cases: tuple[PublicCase, ...]


@dataclass(frozen=True)
class CaseValidation:
    """Sanitized per-case validation counts."""

    case_id: str
    record_count: int
    expected_count: int
    supporting_count: int
    excluded_count: int
    gold_rows: int | None


@dataclass(frozen=True)
class EvaluationValidationReport:
    """Sanitized validation summary that never prints labels or expected IDs."""

    cases: tuple[CaseValidation, ...]

    def render(self) -> str:
        """Render counts only, so a validator run is safe to paste into a task log."""
        lines = [
            f"Validated {len(self.cases)} evaluator cases against deterministic fixtures "
            "and public inputs."
        ]
        for case in self.cases:
            gold = (
                f"published_gold_rows={case.gold_rows}"
                if case.gold_rows is not None
                else "published_gold=skipped"
            )
            lines.append(
                f"{case.case_id}: records={case.record_count}, expected={case.expected_count}, "
                f"supporting={case.supporting_count}, excluded={case.excluded_count}, {gold}"
            )
        lines.append("No labels or expected evidence IDs were printed.")
        return "\n".join(lines)


def load_evaluator_set(path: Path) -> EvaluatorSet:
    """Parse the private evaluator-only document without echoing its content."""
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as error:
        raise EvaluatorCaseError(f"Could not read the evaluator file: {error.strerror}") from error
    try:
        return EvaluatorSet.model_validate_json(raw)
    except ValueError as error:
        raise EvaluatorCaseError(f"The evaluator file is not a valid v2 rubric set: {error}") from error


def load_public_inputs(path: Path) -> PublicInputSet:
    """Parse the public agent-input document."""
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as error:
        raise EvaluatorCaseError(f"Could not read the public inputs: {error.strerror}") from error
    try:
        return PublicInputSet.model_validate_json(raw)
    except ValueError as error:
        raise EvaluatorCaseError(f"Public inputs do not match the agent-input schema: {error}") from error


def validate_evaluation_cases(
    evaluator_path: Path,
    public_path: Path,
    *,
    repo_root: Path | None = None,
    profile: str | None = None,
    warehouse_id: str | None = None,
) -> EvaluationValidationReport:
    """Regenerate fixtures, reconcile references, and check the public/private boundary."""
    evaluator = load_evaluator_set(evaluator_path)
    public = load_public_inputs(public_path)
    sentinel = evaluator.leakage_sentinel
    if sentinel in public_path.read_text(encoding="utf-8"):
        raise EvaluatorCaseError("The evaluator sentinel appears in the public agent-input file")
    if repo_root is not None:
        _scan_for_sentinel(repo_root, sentinel)

    public_cases = {case.case_id: case for case in public.cases}
    evaluator_cases = {case.case_id: case for case in evaluator.cases}
    if len(public_cases) != len(public.cases) or len(evaluator_cases) != len(evaluator.cases):
        raise EvaluatorCaseError("Case IDs must be unique in both the public and evaluator files")
    if set(public_cases) != set(evaluator_cases):
        raise EvaluatorCaseError("The public and evaluator files name different case IDs")

    validations: list[CaseValidation] = []
    for case in evaluator.cases:
        dataset = _regenerate_fixture(case)
        record_count, expected, supporting, excluded = _validate_case(case, dataset.records)
        public_case = public_cases[case.case_id]
        _validate_public_case(case, public_case, sentinel)
        validations.append(
            CaseValidation(
                case_id=case.case_id,
                record_count=record_count,
                expected_count=expected,
                supporting_count=supporting,
                excluded_count=excluded,
                gold_rows=None,
            )
        )

    if (profile is None) != (warehouse_id is None):
        raise EvaluatorCaseError("Live Gold reconciliation needs both --profile and --warehouse-id")
    if profile is not None and warehouse_id is not None:
        validations = _reconcile_published_gold(validations, evaluator.cases, profile, warehouse_id)

    return EvaluationValidationReport(tuple(validations))


def _regenerate_fixture(case: EvaluatorCase) -> SyntheticDataset:
    fixture = case.fixture
    if fixture.contract_version != CONTRACT_VERSION:
        raise EvaluatorCaseError(
            f"{case.case_id}: recorded contract version does not match this generator"
        )
    if fixture.generator_version != GENERATOR_VERSION:
        raise EvaluatorCaseError(
            f"{case.case_id}: recorded generator version does not match this generator"
        )
    config = GeneratorConfig(
        scenario=fixture.scenario,
        seed=fixture.seed,
        scenario_clock_utc=fixture.scenario_clock_utc,
        traffic_scale=fixture.traffic_scale,
    )
    dataset = generate_dataset(config)
    if config.config_sha256 != fixture.config_sha256:
        raise EvaluatorCaseError(f"{case.case_id}: regenerated config hash does not match")
    if dataset.batch_id != fixture.batch_id:
        raise EvaluatorCaseError(f"{case.case_id}: regenerated batch ID does not match")
    if dataset.logical_sha256 != fixture.logical_sha256:
        raise EvaluatorCaseError(f"{case.case_id}: regenerated logical hash does not match")
    return dataset


def _validate_case(
    case: EvaluatorCase,
    records: Sequence[SourceRecord],
) -> tuple[int, int, int, int]:
    by_id = {record.source_record_id: record for record in records}
    if len(by_id) != len(records):
        raise EvaluatorCaseError(f"{case.case_id}: generated fixture contains duplicate record IDs")
    cutoff = case.snapshot_check.diagnostic_cutoff_utc
    expected_ids = [reference.source_record_id for reference in case.expected_timeline]
    if len(set(expected_ids)) != len(expected_ids):
        raise EvaluatorCaseError(f"{case.case_id}: expected timeline repeats an evidence ID")
    if not expected_ids:
        raise EvaluatorCaseError(f"{case.case_id}: expected timeline is empty")
    for index, reference in enumerate(case.expected_timeline):
        record = _require_record(case, by_id, reference.source_record_id, "expected", index)
        _require_matching_times(case, index, "expected", record, reference)
        if reference.source_available_at_utc > cutoff:
            raise EvaluatorCaseError(
                f"{case.case_id}: expected reference {index} is not available at the cutoff"
            )
        if reference.event_time_utc > cutoff:
            raise EvaluatorCaseError(
                f"{case.case_id}: expected reference {index} occurs after the cutoff"
            )
    for index, source_id in enumerate(case.supporting_source_record_ids):
        _require_record(case, by_id, source_id, "supporting", index)
    for index, source_id in enumerate(case.counterevidence_source_record_ids):
        _require_record(case, by_id, source_id, "counterevidence", index)
    for index, reference in enumerate(case.excluded_by_scope):
        _require_record(case, by_id, reference.source_record_id, "out-of-scope", index)
        if not reference.reason.strip():
            raise EvaluatorCaseError(
                f"{case.case_id}: out-of-scope reference {index} has no authored reason"
            )
    for index, reference in enumerate(case.excluded_by_cutoff):
        record = _require_record(case, by_id, reference.source_record_id, "late", index)
        _require_matching_times(case, index, "late", record, reference)
        if reference.source_available_at_utc <= cutoff:
            raise EvaluatorCaseError(
                f"{case.case_id}: late reference {index} is already available at the cutoff"
            )
        if reference.event_time_utc > cutoff:
            raise EvaluatorCaseError(
                f"{case.case_id}: late reference {index} occurs after the cutoff"
            )
        if not reference.reason.strip():
            raise EvaluatorCaseError(f"{case.case_id}: late reference {index} has no authored reason")
    excluded_ids = {
        reference.source_record_id
        for reference in (*case.excluded_by_scope, *case.excluded_by_cutoff)
    }
    overlap = excluded_ids.intersection(expected_ids)
    if overlap:
        raise EvaluatorCaseError(
            f"{case.case_id}: an evidence ID is both expected and excluded"
        )
    for name in ("required_unknowns", "non_speculation"):
        if not getattr(case, name):
            raise EvaluatorCaseError(f"{case.case_id}: rubric field {name} is empty")
    return (
        len(records),
        len(case.expected_timeline),
        len(case.supporting_source_record_ids),
        len(excluded_ids),
    )


def _validate_public_case(case: EvaluatorCase, public_case: PublicCase, sentinel: str) -> None:
    agent_input = public_case.agent_input
    if not agent_input.incident_id.strip():
        raise EvaluatorCaseError(f"{case.case_id}: public incident ID is empty")
    if not agent_input.question.strip():
        raise EvaluatorCaseError(f"{case.case_id}: public question is empty")
    if sentinel in agent_input.question:
        raise EvaluatorCaseError(f"{case.case_id}: public question contains the sentinel")
    if agent_input.incident_id != case.snapshot_check.incident_id:
        raise EvaluatorCaseError(f"{case.case_id}: public incident ID does not match the evaluator set")
    if agent_input.diagnostic_cutoff_utc != case.snapshot_check.diagnostic_cutoff_utc:
        raise EvaluatorCaseError(f"{case.case_id}: public cutoff does not match the evaluator set")


def _require_record(
    case: EvaluatorCase,
    by_id: Mapping[str, SourceRecord],
    source_id: str,
    label: str,
    index: int,
) -> SourceRecord:
    record = by_id.get(source_id)
    if record is None:
        raise EvaluatorCaseError(
            f"{case.case_id}: {label} reference {index} is absent from the regenerated fixture"
        )
    return record


def _require_matching_times(
    case: EvaluatorCase,
    index: int,
    label: str,
    record: SourceRecord,
    reference: TimelineReference | ExcludedReference,
) -> None:
    payload = record.payload
    event_time = _payload_event_time(payload)
    if event_time is None:
        raise EvaluatorCaseError(
            f"{case.case_id}: {label} reference {index} has no comparable event time"
        )
    if format_utc(event_time) != format_utc(reference.event_time_utc):
        raise EvaluatorCaseError(
            f"{case.case_id}: {label} reference {index} event time differs from the fixture"
        )
    if format_utc(record.source_available_at_utc) != format_utc(reference.source_available_at_utc):
        raise EvaluatorCaseError(
            f"{case.case_id}: {label} reference {index} availability differs from the fixture"
        )


def _payload_event_time(payload: Mapping[str, object]) -> datetime | None:
    for key in _EVENT_TIME_KEYS:
        value = payload.get(key)
        if isinstance(value, str):
            return _parse_timestamp(value)
    return None


def _parse_timestamp(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise EvaluatorCaseError("A fixture timestamp is not ISO-8601") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise EvaluatorCaseError("A fixture timestamp has no explicit offset")
    return parsed.astimezone(UTC)


def _scan_for_sentinel(root: Path, sentinel: str) -> None:
    if not root.is_dir():
        raise EvaluatorCaseError("The repository root for the sentinel scan is not a directory")
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if any(part in _SKIPPED_SCAN_DIRECTORIES for part in path.parts):
            continue
        try:
            if path.stat().st_size > 1_048_576:
                continue
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError as error:
            raise EvaluatorCaseError(f"Could not scan a repository file: {error.strerror}") from error
        if sentinel in text:
            raise EvaluatorCaseError(
                "The evaluator sentinel appears in a repository file outside the private tree"
            )


def _reconcile_published_gold(
    validations: Sequence[CaseValidation],
    cases: Sequence[EvaluatorCase],
    profile: str,
    warehouse_id: str,
) -> list[CaseValidation]:
    from .databricks_gold import DatabricksGoldStore
    from .databricks_sql import DatabricksCliSqlExecutor, DatabricksStatementError
    from .gold import GoldDiagnosticReader, GoldError

    executor = DatabricksCliSqlExecutor(profile, warehouse_id)
    reader = GoldDiagnosticReader(DatabricksGoldStore(executor))
    reconciled: list[CaseValidation] = []
    for validation, case in zip(validations, cases, strict=True):
        try:
            result = reader.query(
                case.snapshot_check.incident_id,
                case.snapshot_check.diagnostic_cutoff_utc,
                max_rows=1000,
            )
        except (DatabricksStatementError, GoldError, OSError, ValueError, TimeoutError) as error:
            raise EvaluatorCaseError(
                f"{case.case_id}: read-only Gold reconciliation failed: {error}"
            ) from error
        rows = {str(row.values["source_record_id"]): row for row in result.timeline_rows}
        for index, reference in enumerate(case.expected_timeline):
            row = rows.get(reference.source_record_id)
            if row is None:
                raise EvaluatorCaseError(
                    f"{case.case_id}: expected reference {index} is absent from Gold"
                )
            if format_utc(_row_timestamp(row.values["event_time_utc"])) != format_utc(
                reference.event_time_utc
            ):
                raise EvaluatorCaseError(
                    f"{case.case_id}: expected reference {index} event time differs in Gold"
                )
            if format_utc(
                _row_timestamp(row.values["source_available_at_utc"])
            ) != format_utc(reference.source_available_at_utc):
                raise EvaluatorCaseError(
                    f"{case.case_id}: expected reference {index} availability differs in Gold"
                )
        extras = case.snapshot_check.model_extra or {}
        recorded_rows = extras.get("observed_gold_rows")
        if isinstance(recorded_rows, int) and recorded_rows != len(result.timeline_rows):
            raise EvaluatorCaseError(
                f"{case.case_id}: published Gold row count differs from the evaluator record"
            )
        reconciled.append(
            CaseValidation(
                case_id=validation.case_id,
                record_count=validation.record_count,
                expected_count=validation.expected_count,
                supporting_count=validation.supporting_count,
                excluded_count=validation.excluded_count,
                gold_rows=len(result.timeline_rows),
            )
        )
    return reconciled


def _row_timestamp(value: object) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(UTC)
    if isinstance(value, str):
        return _parse_timestamp(value)
    raise EvaluatorCaseError("A published Gold timestamp has an unexpected type")
