"""Lock an answer-scoring freeze and independent labels before scoring.

The lock is built from two independent sources that never read each other:

- invariant pins common to every placed producer bundle of the cohort
  (the scorer rejects a bundle whose pins drift from the freeze), and
- one labels case derived from a single pinned Gold fact row: the fact
  exists in Gold, its source became available before the diagnostic
  cutoff, and it falls inside the pinned event window. The expected
  verdict, citation support and critical evidence all follow from that
  Gold row alone -- never from a candidate answer or its delivery.

Only keyed, already-placed producer bundles enter the lock. This module
performs no scoring; it only assembles freeze/labels payloads and
verifies their digests and bindings so a later scorer run can consume
them unchanged.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from .answer_scoring import (
    EVALUATOR_VERSION,
    FREEZE_SCHEMA,
    LABELS_SCHEMA,
    PRODUCER_SCHEMA,
    RUBRIC_VERSION,
    case_set_sha256,
    freeze_id_of,
)

# Producer pins that must be identical across every arm of one cohort.
# The scorer compares each freeze pin byte-for-byte against the bundle,
# so only keys the producer output actually reproduces may appear here.
INVARIANT_PIN_KEYS = (
    "batch_id",
    "config_version",
    "cutoff_utc",
    "environment_id",
    "incident_id",
    "model_adapter_config_id",
    "model_id",
    "service_id",
    "step2_max_tokens",
    "tool_name",
)

# Producer pins that legitimately differ per arm/run. They are declared
# as the freeze ``allowed_diff_keys`` instead of being pinned, and the
# placement key (arm/run/call/citation/ref/hash) binds them elsewhere.
VARYING_PIN_KEYS = (
    "mcp_call_id",
    "mcp_run_id",
    "mode",
    "run_id",
)


class AnswerFreezeError(RuntimeError):
    """A freeze/labels derivation violates the locking contract."""


def parse_utc(value: object, where: str) -> datetime:
    """Parse a timestamp as UTC.

    Strings must carry an explicit UTC offset. A naive ``datetime`` is
    accepted as UTC wall time: that is the shape Spark returns for
    ``TIMESTAMP`` columns read by the lock job.
    """
    if isinstance(value, datetime):
        parsed = value if value.tzinfo is not None and value.utcoffset() is not None else value.replace(tzinfo=UTC)
    elif isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as error:
            raise AnswerFreezeError(f"{where} is not a valid timestamp: {value!r}") from error
    else:
        raise AnswerFreezeError(f"{where} must be a timestamp string")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise AnswerFreezeError(f"{where} must carry a UTC offset: {value!r}")
    return parsed.astimezone(UTC)


def format_utc_z(value: object, where: str) -> str:
    """Render a timestamp in seconds-precision ``Z`` form (Gold fact time)."""
    parsed = parse_utc(value, where)
    if parsed.microsecond:
        return parsed.isoformat().replace("+00:00", "Z")
    return parsed.strftime("%Y-%m-%dT%H:%M:%SZ")


def _producer_case(producer: Mapping[str, object], arm: str) -> Mapping[str, object]:
    if producer.get("schema") != PRODUCER_SCHEMA:
        raise AnswerFreezeError(f"{arm}: producer schema is not {PRODUCER_SCHEMA}")
    cases = producer.get("cases")
    if not isinstance(cases, list) or len(cases) != 1 or not isinstance(cases[0], Mapping):
        raise AnswerFreezeError(f"{arm}: producer output must carry exactly one case")
    return cases[0]


def common_invariant_pins(
    producers: Mapping[str, Mapping[str, object]],
) -> dict[str, object]:
    """Return the invariant pins shared by every placed arm bundle.

    Raises unless every bundle is a single PUBLISHED dev/holdout-consistent
    case, every invariant key is present, and all bundles agree on each
    invariant value exactly. Varying keys are never returned here.
    """
    if not producers:
        raise AnswerFreezeError("at least one producer bundle is required")
    common: dict[str, object] = {}
    for arm, producer in producers.items():
        case = _producer_case(producer, arm)
        if case.get("status") != "PUBLISHED":
            raise AnswerFreezeError(f"{arm}: producer case is not PUBLISHED")
        pins = case.get("pins")
        if not isinstance(pins, Mapping):
            raise AnswerFreezeError(f"{arm}: producer pins must be an object")
        if str(pins.get("mode")) != arm:
            raise AnswerFreezeError(f"{arm}: producer mode pin does not name its arm")
        for key in INVARIANT_PIN_KEYS:
            if key not in pins:
                raise AnswerFreezeError(f"{arm}: invariant pin {key} is missing")
            if key in common and common[key] != pins[key]:
                raise AnswerFreezeError(f"{arm}: invariant pin {key} drifts across arms")
            common[key] = pins[key]
    return {key: common[key] for key in sorted(common)}


def build_labels_case(
    *,
    case_id: str,
    split: str,
    evidence_key: str,
    available_at_utc: object,
    cutoff_utc: object,
    event_time_utc: object,
    window_start_utc: object,
    window_end_exclusive_utc: object,
) -> dict[str, object]:
    """Derive one expected-answer case from a pinned Gold fact row.

    ``in_scope`` is decided here, from fact/as-of/window alone: the
    evidence is critical and expected when it became available at or
    before the cutoff and its event falls in the pinned window. The
    claim verdict follows the same fact: an in-scope Gold event is the
    correct timeline fact and supports its own citation; an unavailable
    or out-of-window event makes the expected expression a gap.
    """
    available = format_utc_z(available_at_utc, "available_at_utc")
    event_time = parse_utc(event_time_utc, "event_time_utc")
    window_start = parse_utc(window_start_utc, "window_start_utc")
    window_end = parse_utc(window_end_exclusive_utc, "window_end_exclusive_utc")
    cutoff = parse_utc(cutoff_utc, "cutoff_utc")
    in_scope = event_time >= window_start and event_time < window_end
    available_at_cutoff = parse_utc(available, "available_at_utc") <= cutoff
    claim_id = f"claim_{evidence_key}"
    return {
        "case_id": case_id,
        "split": split,
        "kind": "answer",
        "claims": {claim_id: "correct" if in_scope and available_at_cutoff else "insufficient_evidence"},
        "citation_support": {claim_id: [evidence_key]},
        "critical_evidence": [
            {
                "evidence_key": evidence_key,
                "available_at_utc": available,
                "in_scope": bool(in_scope and available_at_cutoff),
            }
        ],
        "expected_gap": not (in_scope and available_at_cutoff),
    }


def build_labels_bundle(
    *,
    freeze_id: str,
    labels_version: str,
    split: str,
    cases: Sequence[Mapping[str, object]],
) -> dict[str, object]:
    """Bind label cases to a freeze under one split (dev lock path only)."""
    bound: list[dict[str, object]] = []
    for case in cases:
        item = dict(case)
        item["split"] = split
        bound.append(item)
    return {
        "schema": LABELS_SCHEMA,
        "labels_version": labels_version,
        "freeze_id": freeze_id,
        "split": split,
        "cases": bound,
    }


def build_freeze(
    *,
    labels_cases: Sequence[Mapping[str, object]],
    split: str,
    labels_version: str,
    pins: Mapping[str, object],
) -> dict[str, object]:
    """Assemble the freeze manifest over the locked label cases and pins."""
    if set(pins) != set(INVARIANT_PIN_KEYS):
        raise AnswerFreezeError(
            f"freeze pins must be exactly the invariant keys, got {sorted(pins)}"
        )
    if "cutoff_utc" not in pins:
        raise AnswerFreezeError("freeze pins must carry cutoff_utc")
    case_ids = [str(case["case_id"]) for case in labels_cases]
    if len(case_ids) != len(set(case_ids)) or not case_ids:
        raise AnswerFreezeError("freeze case_ids must be non-empty and unique")
    unsigned = {
        "schema": FREEZE_SCHEMA,
        "rubric_version": RUBRIC_VERSION,
        "evaluator_version": EVALUATOR_VERSION,
        "labels_version": labels_version,
        "split": split,
        "case_ids": case_ids,
        "case_set_sha256": case_set_sha256(list(labels_cases)),
        "pins": {key: pins[key] for key in sorted(pins)},
        "allowed_diff_keys": sorted(VARYING_PIN_KEYS),
    }
    freeze = dict(unsigned)
    freeze["freeze_id"] = freeze_id_of(unsigned)
    return freeze


def verify_locked_bundle(
    *,
    freeze: Mapping[str, object],
    labels: Mapping[str, object],
    producers: Mapping[str, Mapping[str, object]],
    expected_split: str = "dev",
) -> dict[str, object]:
    """Recompute every lock binding without executing any scoring.

    Returns named boolean checks plus the recomputed digests. A producer
    bundle verifies only when its schema/split/status, every invariant
    pin, its arm mode pin, and its claim set all match the locked
    freeze/labels exactly (varying run/call pins are bound by the
    placement key, declared in ``allowed_diff_keys``).
    """
    checks: dict[str, bool] = {}
    try:
        labels_cases = list(labels.get("cases") or [])
    except TypeError:
        labels_cases = []
    checks["freeze_schema"] = freeze.get("schema") == FREEZE_SCHEMA
    checks["rubric_locked"] = freeze.get("rubric_version") == RUBRIC_VERSION
    checks["evaluator_locked"] = freeze.get("evaluator_version") == EVALUATOR_VERSION
    checks["freeze_id_recompute"] = freeze.get("freeze_id") == freeze_id_of(freeze)
    checks["case_set_recompute"] = freeze.get("case_set_sha256") == case_set_sha256(
        labels_cases
    )
    checks["split_locked"] = (
        freeze.get("split") == expected_split == labels.get("split")
    )
    checks["labels_schema"] = labels.get("schema") == LABELS_SCHEMA
    checks["labels_binding"] = (
        labels.get("freeze_id") == freeze.get("freeze_id")
        and labels.get("labels_version") == freeze.get("labels_version")
    )
    freeze_pins = freeze.get("pins") if isinstance(freeze.get("pins"), Mapping) else {}
    checks["freeze_pins_invariant_set"] = set(freeze_pins) == set(INVARIANT_PIN_KEYS)
    checks["allowed_diff_declared"] = sorted(
        str(k) for k in (freeze.get("allowed_diff_keys") or [])
    ) == sorted(VARYING_PIN_KEYS)
    checks["allowed_diff_disjoint_from_pins"] = not (
        set(freeze_pins) & set(freeze.get("allowed_diff_keys") or [])
    )
    label_ids = [str(c.get("case_id")) for c in labels_cases if isinstance(c, Mapping)]
    checks["case_ids_match"] = list(freeze.get("case_ids") or []) == label_ids
    checks["labels_splits_match"] = all(
        isinstance(c, Mapping) and c.get("split") == expected_split
        for c in labels_cases
    )
    try:
        parse_utc(freeze_pins.get("cutoff_utc"), "freeze pins cutoff_utc")
        checks["cutoff_parseable"] = True
    except AnswerFreezeError:
        checks["cutoff_parseable"] = False

    expected_claims = {
        str(c.get("case_id")): set((c.get("claims") or {}).keys())
        for c in labels_cases
        if isinstance(c, Mapping)
    }
    producer_ok = bool(producers)
    for arm, producer in producers.items():
        try:
            case = _producer_case(producer, arm)
        except AnswerFreezeError:
            producer_ok = False
            continue
        pins = case.get("pins") if isinstance(case.get("pins"), Mapping) else {}
        claim_ids = {
            str(claim.get("claim_id"))
            for claim in (case.get("claims") or [])
            if isinstance(claim, Mapping)
        }
        producer_ok = producer_ok and (
            producer.get("schema") == PRODUCER_SCHEMA
            and producer.get("split") == expected_split
            and case.get("split") == expected_split
            and case.get("status") == "PUBLISHED"
            and str(case.get("case_id")) in expected_claims
            and claim_ids == expected_claims.get(str(case.get("case_id")))
            and str(pins.get("mode")) == arm
            and all(
                pins.get(key) == freeze_pins.get(key) for key in INVARIANT_PIN_KEYS
            )
        )
    checks["producers_match_freeze"] = producer_ok
    digests = {
        "freeze_id": freeze_id_of(freeze),
        "case_set_sha256": case_set_sha256(labels_cases),
    }
    return {"checks": checks, "passed": all(checks.values()), "digests": digests}
