"""Shared constants and the body-free error type for the derived Delta source.

The conditional native path is split into four modules: this contract, the
change-data-feed requirement, the source-plan builder, and the native index
guard. Keeping the fixed names in one place prevents a table, column or
property from drifting between those steps.
"""

from __future__ import annotations

import re

DELTA_SOURCE_CONTRACT_VERSION = "retrieval-delta-source-v1"
PROJECT_CATALOG = "ai_incident_commander"
PROJECT_SCHEMA = "gold_layer"
SOURCE_TABLE_PREFIX = "retrieval_chunks_"
PRIMARY_KEY = "unit_id"
TEXT_COLUMN = "chunk_text"
STAGING_VIEW = "retrieval_chunk_source_stage"

# Published AI Search limits: one Delta Sync row is at most 100 KB and the
# embedding source column is at most 32764 bytes. The project chunk budget is
# far smaller; the guard stops a configuration Databricks would reject after
# an approved write had already happened.
MAX_INDEX_ROW_BYTES = 100 * 1024
MAX_EMBEDDING_SOURCE_BYTES = 32764
MAX_INDEX_COLUMNS = 50

CDF_PROPERTY = "delta.enableChangeDataFeed"
ROW_TRACKING_PROPERTY = "delta.enableRowTracking"
ENDPOINT_TYPES = ("STANDARD", "STORAGE_OPTIMIZED")
SYNC_MODES = ("TRIGGERED", "CONTINUOUS")

SQL_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}\Z")
ENDPOINT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}\Z")
SHA256_HEX = re.compile(r"[0-9a-f]{64}\Z")


class DeltaSourceError(RuntimeError):
    """A source, target, CDF or readiness guard failed; messages never hold a body."""

    def __init__(self, reason_code: str, stage: str, message: str) -> None:
        self.reason_code = reason_code
        self.stage = stage
        super().__init__(message)


def delta_error(reason_code: str, stage: str, message: str) -> DeltaSourceError:
    return DeltaSourceError(reason_code, stage, message)
