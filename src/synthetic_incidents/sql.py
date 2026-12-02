"""Local SQL previews and manifest rendering for synthetic ingestion."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

from .bronze import render_bronze_sql
from .config import CONTRACT_VERSION, GENERATOR_VERSION
from .models import SyntheticDataset
from .serialization import canonical_json, format_utc


def render_fixture_manifest(dataset: SyntheticDataset) -> str:
    """Render deterministic fixture metadata without execution-time fields."""
    source_counts = Counter(record.source_name for record in dataset.records)
    manifest = {
        "batch_id": dataset.batch_id,
        "config_sha256": dataset.config.config_sha256,
        "contract_version": CONTRACT_VERSION,
        "document_count": len(dataset.documents),
        "generator_version": GENERATOR_VERSION,
        "logical_sha256": dataset.logical_sha256,
        "record_count": len(dataset.records),
        "scenario": dataset.config.scenario,
        "scenario_clock_utc": format_utc(dataset.config.scenario_clock_utc),
        "seed": dataset.config.seed,
        "source_counts": dict(sorted(source_counts.items())),
        "traffic_scale": dataset.config.traffic_scale,
    }
    return canonical_json(manifest) + "\n"


def write_fixture(dataset: SyntheticDataset, output_dir: Path) -> tuple[Path, Path]:
    """Write local reproducible SQL and a fixture manifest to an explicit directory."""
    output_dir.mkdir(parents=True, exist_ok=True)
    sql_path = output_dir / "bronze.sql"
    manifest_path = output_dir / "fixture_manifest.json"
    sql_path.write_text(render_bronze_sql(dataset), encoding="utf-8", newline="\n")
    manifest_path.write_text(render_fixture_manifest(dataset), encoding="utf-8", newline="\n")
    return sql_path, manifest_path
