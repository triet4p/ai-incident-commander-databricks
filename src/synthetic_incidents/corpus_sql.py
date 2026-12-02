"""Fixed-target SQL for the retrieval allowlist manifest."""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from datetime import datetime

from .bronze import sql_select_relation
from .corpus_contracts import (
    CORPUS_VOLUME_URI,
    RETRIEVAL_DOCUMENT_KINDS,
    GOLD_MANIFEST_SPEC,
    CorpusManifestRow,
    CorpusPlan,
)
from .gold_contracts import MAX_STATEMENT_BYTES
from .serialization import format_utc

GOLD_MANIFEST_FQN = "ai_incident_commander.gold_layer.retrieval_document_manifest"


def _sql_string(value: str) -> str:
    encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
    return f"decode(unbase64('{encoded}'), 'UTF-8')"


def _sql_value(value: object, data_type: str) -> str:
    if value is None:
        return f"CAST(NULL AS {data_type})"
    if isinstance(value, str):
        return _sql_string(value)
    if isinstance(value, datetime):
        return "TIMESTAMP '" + format_utc(value) + "'"
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    raise ValueError("Corpus manifest contains a value outside its fixed schema")


def _relation(rows: Sequence[Mapping[str, object]], columns: Sequence[str]) -> str:
    specs = {column.name: column for column in GOLD_MANIFEST_SPEC.columns}
    expressions = [
        tuple(_sql_value(row[name], specs[name].data_type) for name in columns)
        for row in rows
    ]
    return sql_select_relation(expressions, columns)


def _check_statement_size(statement: str) -> str:
    if len(statement.encode("utf-8")) > MAX_STATEMENT_BYTES:
        raise ValueError("Corpus manifest SQL exceeds the Statement API limit; no write was attempted")
    return statement


def build_create_manifest_sql() -> str:
    definitions = ",\n  ".join(
        f"{column.name} {column.data_type}{'' if column.nullable else ' NOT NULL'}"
        for column in GOLD_MANIFEST_SPEC.columns
    )
    return (
        f"CREATE TABLE {GOLD_MANIFEST_FQN} (\n  {definitions}\n) USING DELTA "
        f"COMMENT '{GOLD_MANIFEST_SPEC.owner_comment}'"
    )


def _key_relation(rows: Sequence[CorpusManifestRow]) -> str:
    keys = [
        {name: row.values[name] for name in GOLD_MANIFEST_SPEC.business_key}
        for row in rows
    ]
    return _relation(keys, GOLD_MANIFEST_SPEC.business_key)


def build_manifest_query_sql(rows: Sequence[CorpusManifestRow]) -> str:
    if not rows:
        raise ValueError("A corpus manifest query requires at least one planned document")
    columns = ", ".join(f"target.{column.name}" for column in GOLD_MANIFEST_SPEC.columns)
    keys = " AND ".join(
        f"target.{name} = requested.{name}" for name in GOLD_MANIFEST_SPEC.business_key
    )
    return _check_statement_size(
        f"SELECT {columns} FROM {GOLD_MANIFEST_FQN} AS target "
        f"INNER JOIN {_key_relation(rows)} AS requested ON {keys} "
        "ORDER BY target.document_id, target.document_version, target.source_version"
    )


def build_invalid_manifest_query_sql() -> str:
    allowed_kinds = ", ".join(
        _sql_string(kind) for kind in sorted(RETRIEVAL_DOCUMENT_KINDS)
    )
    volume_prefix = _sql_string(f"{CORPUS_VOLUME_URI}/")
    return (
        f"SELECT document_id, document_kind, source_name, uri FROM {GOLD_MANIFEST_FQN} "
        f"WHERE document_kind NOT IN ({allowed_kinds}) "
        f"OR source_name <> {_sql_string('document_version')} "
        f"OR NOT startswith(uri, {volume_prefix}) LIMIT 1"
    )


def build_merge_manifest_sql(plan: CorpusPlan) -> str:
    rows = plan.manifest_rows
    if not rows:
        raise ValueError("Cannot render an empty corpus manifest merge")
    columns = tuple(column.name for column in GOLD_MANIFEST_SPEC.columns)
    relation = _relation([row.values for row in rows], columns)
    condition = " AND ".join(
        f"target.{name} = incoming.{name}" for name in GOLD_MANIFEST_SPEC.business_key
    )
    names = ", ".join(columns)
    values = ", ".join(f"incoming.{name}" for name in columns)
    statement = (
        f"MERGE INTO {GOLD_MANIFEST_FQN} AS target\n"
        f"USING {relation} AS incoming\n"
        f"ON {condition}\n"
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )
    return _check_statement_size(statement)
