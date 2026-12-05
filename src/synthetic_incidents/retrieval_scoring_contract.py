"""Shared contract values and validators for local retrieval scoring."""

from __future__ import annotations

import re

SCORING_SCHEMA_VERSION = "retrieval-scoring-v1"
METRICS_VERSION = "retrieval-metrics-v1"
MATCHING_RULE_VERSION = "span-containment-v1"
VALIDITY_POLICIES = frozenset({"CURRENT_AT_AS_OF", "INCLUDE_HISTORICAL"})
STATUS_VALUES = frozenset({"HIT", "EMPTY", "PARTIAL", "ERROR"})
VALIDITY_STATES = frozenset({"CURRENT", "EXPIRED", "NOT_YET_VALID"})
REVISION_STATES = frozenset({"CLEAN", "HISTORICAL", "REVISION_CONFLICT"})
UNIT_KINDS = frozenset({"DOCUMENT", "CHUNK"})
ENGINE_KINDS = frozenset(
    {"LOCAL_BASELINE", "LOCAL_CHUNK", "NATIVE_AI_SEARCH", "OTHER"}
)
HEX_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
CASE_ID = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")


class ScoringError(RuntimeError):
    """A scoring input or scope guard failed; messages never carry labels."""

    def __init__(self, reason_code: str, stage: str, message: str) -> None:
        self.reason_code = reason_code
        self.stage = stage
        super().__init__(message)


def invalid(reason_code: str, stage: str, message: str) -> ScoringError:
    return ScoringError(reason_code, stage, message)


def text_field(
    value: object,
    name: str,
    *,
    reason_code: str,
    stage: str,
) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise invalid(reason_code, stage, f"{name} is empty or invalid")
    return value


def case_id_field(
    value: object,
    name: str,
    *,
    reason_code: str,
    stage: str,
) -> str:
    if not isinstance(value, str) or CASE_ID.fullmatch(value) is None:
        raise invalid(reason_code, stage, f"{name} is invalid")
    return value


def digest_field(
    value: object,
    name: str,
    *,
    reason_code: str,
    stage: str,
) -> str:
    if not isinstance(value, str) or HEX_SHA256.fullmatch(value) is None:
        raise invalid(reason_code, stage, f"{name} is not a lowercase SHA-256")
    return value


def positive_int_field(
    value: object,
    name: str,
    *,
    reason_code: str,
    stage: str,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise invalid(reason_code, stage, f"{name} must be a positive integer")
    return value
