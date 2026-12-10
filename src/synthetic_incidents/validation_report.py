"""Report types and shared helpers for local fixture validation.

Reports are body-free by construction: checks carry counts, denominators,
reason codes, and record identifiers only. Document bodies, label text,
and ground-truth payloads are never copied into a report.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from hashlib import sha256
from typing import Literal

from .config import CONTRACT_VERSION, GENERATOR_VERSION
from .fleet_telemetry import payload_timestamp
from .models import SourceRecord, SyntheticDataset
from .serialization import canonical_json
from .silver import build_silver_plan
from .silver_contracts import BronzeSourceRow, SilverPlan

CheckStatus = Literal["PASS", "FAIL"]

EXPECTED_VALID_BY_TABLE: Mapping[str, int] = {
    "service": 8,
    "service_dependency": 12,
    "incident": 24,
    "incident_event": 144,
    "incident_evidence_link": 672,
    "deployment": 72,
    "metric_sample": 29_592,
    "log_event": 864,
    "alert_event": 264,
    "trace_span": 240,
    "document_version": 108,
}
EXPECTED_VALID_COUNT = 32_000
EXPECTED_DISTINCT_RAW_COUNT = 32_024
EXPECTED_DOCUMENT_COUNT = 64
EXPECTED_FILE_COUNT = 108
EXPECTED_SECTION_COUNT = 528
EXPECTED_CHUNK_COUNT = 888
EXPECTED_LONG_FILE_COUNT = 12
EXPECTED_BRONZE_SECONDS_ROWS = 288
EXPECTED_OFFSET_LOG_ROWS = 432
EXPECTED_LATE_SAMPLES = 232
EXPECTED_RETRY_LOGS = 96
EXPECTED_TRAP_ROWS = 22
EXPECTED_SILVER_UNITS = frozenset({"ms", "ratio", "requests_per_second"})
STANDARD_CHUNK_BYTES = 600

# Measured v1 inventory pinned from docs/synthetic-data-targets.md section 2.
# These are back-compatibility wire constants: batch identity, logical hash,
# and per-source raw counts recorded from the unmodified v1 generator.
V1_PINNED_IDENTITIES: Mapping[str, tuple[str, str, Mapping[str, int]]] = {
    "walkthrough-a": (
        "batch-d4abd05d39f9e7f9df9935da",
        "3df5c231219a6237e2f0b02008b46141f659e270e28259d64c210f052da2fc98",
        {
            "service": 6,
            "service_dependency": 4,
            "incident": 1,
            "incident_event": 5,
            "incident_evidence_link": 132,
            "deployment": 2,
            "metric_sample": 99,
            "log_event": 2,
            "alert_event": 2,
            "trace_span": 7,
            "document_version": 5,
        },
    ),
    "walkthrough-b": (
        "batch-358f83f69163d956b58523b0",
        "a74572d609ac103b4e65bd8daafc1141bda723ae069fcfb3d1b3a94552acde84",
        {
            "service": 6,
            "service_dependency": 4,
            "incident": 1,
            "incident_event": 3,
            "incident_evidence_link": 105,
            "deployment": 0,
            "metric_sample": 81,
            "log_event": 1,
            "alert_event": 1,
            "trace_span": 4,
            "document_version": 5,
        },
    ),
    "walkthrough-c": (
        "batch-1337fddd81c65839141dd685",
        "c211197addf51bb95144940e0a5fd85068ed1a9b794c6d5d14cd709e82702e5c",
        {
            "service": 6,
            "service_dependency": 4,
            "incident": 1,
            "incident_event": 4,
            "incident_evidence_link": 121,
            "deployment": 1,
            "metric_sample": 90,
            "log_event": 2,
            "alert_event": 2,
            "trace_span": 7,
            "document_version": 5,
        },
    ),
}

_FORBIDDEN_PAYLOAD_KEYS = frozenset(
    {
        "answerability",
        "distractor_evidence_keys",
        "expected_outcome",
        "excluded_evidence_keys",
        "gap_detail",
        "incident_group",
        "missing_condition",
        "valid_evidence_keys",
    }
)


@dataclass(frozen=True)
class CheckResult:
    """One named structural check with a count, denominator, and failures."""

    code: str
    status: CheckStatus
    expected: str
    observed: str
    denominator: int | None = None
    failure_count: int = 0
    failures: tuple[str, ...] = ()

    @property
    def passed(self) -> bool:
        return self.status == "PASS"

    def as_dict(self) -> dict[str, object]:
        return {
            "code": self.code,
            "status": self.status,
            "expected": self.expected,
            "observed": self.observed,
            "denominator": self.denominator,
            "failure_count": self.failure_count,
            "failures": list(self.failures),
        }


@dataclass(frozen=True)
class ValidationReport:
    """Body-free verdict over one or more fixture scopes."""

    scope: str
    checks: tuple[CheckResult, ...]
    counts: Mapping[str, int] = field(default_factory=dict)
    batch_id: str | None = None
    logical_sha256: str | None = None

    @property
    def passed(self) -> bool:
        return all(check.passed for check in self.checks) and bool(self.checks)

    @property
    def verdict(self) -> str:
        return "PASS" if self.passed else "FAIL"

    @property
    def failure_codes(self) -> tuple[str, ...]:
        return tuple(check.code for check in self.checks if not check.passed)

    def as_dict(self) -> dict[str, object]:
        return {
            "scope": self.scope,
            "verdict": self.verdict,
            "batch_id": self.batch_id,
            "logical_sha256": self.logical_sha256,
            "counts": dict(sorted(self.counts.items())),
            "checks": [check.as_dict() for check in self.checks],
            "failure_codes": list(self.failure_codes),
        }

    def to_markdown(self) -> str:
        lines = [
            f"# Fixture validation — {self.verdict}",
            "",
            f"- Scope: `{self.scope}`",
        ]
        if self.batch_id is not None:
            lines.append(f"- Batch: `{self.batch_id}`")
        if self.logical_sha256 is not None:
            lines.append(f"- Logical SHA-256: `{self.logical_sha256}`")
        lines += ["", "## Counts", ""]
        for name, value in sorted(self.counts.items()):
            lines.append(f"- `{name}`: {value}")
        lines += ["", "## Checks", "", "| Check | Status | Expected | Observed | Denominator | Failures |", "| --- | --- | --- | --- | ---: | ---: |"]
        for check in self.checks:
            denominator = "" if check.denominator is None else str(check.denominator)
            lines.append(
                f"| `{check.code}` | {check.status} | {check.expected} | "
                f"{check.observed} | {denominator} | {check.failure_count} |"
            )
        failed = [check for check in self.checks if not check.passed]
        if failed:
            lines += ["", "## Failure detail (identifiers only)", ""]
            for check in failed:
                detail = ", ".join(check.failures) if check.failures else "see counts"
                lines.append(f"- `{check.code}` ({check.failure_count}): {detail}")
        lines.append("")
        return "\n".join(lines)


def _check(
    code: str,
    failures: Sequence[str],
    expected: str,
    observed: str,
    denominator: int | None = None,
) -> CheckResult:
    unique = tuple(dict.fromkeys(failures))
    return CheckResult(
        code=code,
        status="FAIL" if unique else "PASS",
        expected=expected,
        observed=observed,
        denominator=denominator,
        failure_count=len(unique),
        failures=unique[:5],
    )


def dataset_bytes_sha256(dataset: SyntheticDataset) -> str:
    """Hash the canonical record bytes of a dataset in stored order."""
    payload = canonical_json(
        [
            {
                "source_name": record.source_name,
                "source_record_id": record.source_record_id,
                "source_version": record.source_version,
                "source_available_at_utc": record.source_available_at_utc.isoformat(),
                "payload_sha256": record.payload_sha256,
                "payload_json": record.payload_json,
            }
            for record in dataset.records
        ]
    )
    return sha256(payload.encode("utf-8")).hexdigest()


def bronze_rows_for(
    dataset: SyntheticDataset,
    records: Sequence[SourceRecord] | None = None,
    *,
    batch_id: str | None = None,
) -> tuple[BronzeSourceRow, ...]:
    """Build completed Bronze rows for one local Silver plan."""
    chosen = dataset.records if records is None else tuple(records)
    counts = Counter(record.source_name for record in chosen)
    return tuple(
        BronzeSourceRow(
            batch_id=batch_id or dataset.batch_id,
            source_name=record.source_name,
            source_record_id=record.source_record_id,
            source_version=record.source_version,
            payload_json=record.payload_json,
            payload_sha256=record.payload_sha256,
            ingested_at_utc=record.source_available_at_utc,
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=dataset.config.seed,
            received_count=counts[record.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for record in chosen
    )


def _silver_or_error(
    dataset: SyntheticDataset,
) -> tuple[SilverPlan | None, str | None]:
    try:
        return build_silver_plan(dataset.batch_id, bronze_rows_for(dataset)), None
    except Exception as error:  # a gate reports defects; it never hides them
        return None, type(error).__name__


def _by_source(dataset: SyntheticDataset) -> dict[str, list[SourceRecord]]:
    grouped: dict[str, list[SourceRecord]] = defaultdict(list)
    for record in dataset.records:
        grouped[record.source_name].append(record)
    return grouped


def _key(record: SourceRecord) -> tuple[str, str, int]:
    return (record.source_name, record.source_record_id, record.source_version)


def _ts(payload: Mapping[str, object], field_name: str) -> datetime:
    value = payload.get(field_name)
    if not isinstance(value, str):
        raise ValueError(f"field {field_name} must be an ISO timestamp string")
    return payload_timestamp(dict(payload), field_name)


def _silver_rows(plan: SilverPlan | None, table_name: str) -> list[dict[str, object]]:
    if plan is None:
        return []
    return [dict(row.values) for row in plan.normalized_rows if row.table_name == table_name]


def merge_reports(scope: str, reports: Sequence[ValidationReport]) -> ValidationReport:
    """Merge sub-reports, prefixing per-scenario v1 check codes on collision."""
    checks: list[CheckResult] = []
    counts: dict[str, int] = {}
    for report in reports:
        prefix = report.scope.split(":", 1)[1] + "_" if report.scope.startswith("v1:") else ""
        for check in report.checks:
            if prefix:
                check = CheckResult(
                    code=f"{prefix}{check.code}",
                    status=check.status,
                    expected=check.expected,
                    observed=check.observed,
                    denominator=check.denominator,
                    failure_count=check.failure_count,
                    failures=check.failures,
                )
            checks.append(check)
        for name, value in report.counts.items():
            key = f"{report.scope}:{name}" if report.scope.startswith("v1:") else name
            counts[key] = counts.get(key, 0) + value
    batch_id = reports[0].batch_id if len(reports) == 1 else None
    logical = reports[0].logical_sha256 if len(reports) == 1 else None
    return ValidationReport(scope=scope, checks=tuple(checks), counts=counts, batch_id=batch_id, logical_sha256=logical)
