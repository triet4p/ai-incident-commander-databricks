# Databricks notebook source
# MAGIC %md
# MAGIC # Generate one raw synthetic batch on compute
# MAGIC
# MAGIC This notebook generates a deterministic synthetic dataset in memory from
# MAGIC the pinned widgets (scenario, seed, scenario clock, traffic scale),
# MAGIC writes the staged-fixture layout to a compute-local temporary directory,
# MAGIC and uploads each file to the approved Unity Catalog Volume batch
# MAGIC directory derived from the dataset batch ID. Uploads use
# MAGIC `dbutils.fs.put(..., overwrite=False)`; an existing batch directory is
# MAGIC never overwritten — the notebook then only reads it back and compares.
# MAGIC
# MAGIC Readback reconstructs the dataset from the Volume through the staged
# MAGIC fixture manifest and hashes, and the run fails unless batch ID, logical
# MAGIC hash, and every record match the dataset generated in this run. Only
# MAGIC metadata and SHA-256 fingerprints are printed; record content never
# MAGIC appears in notebook output.

# COMMAND ----------

# dbutils is injected by the Databricks notebook runtime, not imported.
dbutils.widgets.text("scenario", "walkthrough-a", "Scenario (walkthrough-a or fleet-v2)")
dbutils.widgets.text("seed", "20261212", "Generator seed")
dbutils.widgets.text(
    "scenario_clock_utc",
    "2030-04-15T14:20:00Z",
    "Scenario reference clock (ISO-8601 UTC)",
)
dbutils.widgets.text("traffic_scale", "1.0", "Traffic scale")
dbutils.widgets.text(
    "project_src_path",
    "",
    "Optional repository src directory synced with this notebook",
)

# COMMAND ----------

import sys
from pathlib import Path


def project_source_root() -> Path:
    """Locate the synced repository source without assuming a fixed user path.

    Databricks Git folders and Workspace Files expose the repository at a
    user-specific path. The caller may pass that path explicitly; otherwise
    this walks up from the notebook working directory looking for the package
    layout. Evaluator data and secrets are never read here.
    """
    candidates: list[Path] = []
    override = dbutils.widgets.get("project_src_path").strip()
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for candidate in candidates:
        if (candidate / "synthetic_incidents" / "__init__.py").is_file():
            return candidate
        if (candidate / "src" / "synthetic_incidents" / "__init__.py").is_file():
            return candidate / "src"
    raise RuntimeError(
        "Cannot find synthetic_incidents; sync the repository and set project_src_path"
    )


source_root = project_source_root()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

# COMMAND ----------

import json
import tempfile
from collections import Counter
from datetime import UTC, datetime
from hashlib import sha256

from synthetic_incidents.config import (
    CONTRACT_VERSION,
    GENERATOR_VERSION,
    GeneratorConfig,
)
from synthetic_incidents.databricks_bronze import VolumeStagedFiles
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.serialization import format_utc
from synthetic_incidents.staged_fixture import (
    read_staged_fixture,
    staged_fixture_root,
    write_staged_fixture,
)


def widget(name: str) -> str:
    return dbutils.widgets.get(name).strip()


def parse_clock(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("scenario_clock_utc must include a UTC offset")
    return parsed.astimezone(UTC)


def run_identity() -> str:
    """Best-effort notebook runtime identity; never fail the run on it."""
    try:
        context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        for method in ("userName", "currentUserName"):
            try:
                return str(getattr(context, method)().get())
            except Exception:
                continue
    except Exception:
        pass
    return "unavailable"


config = GeneratorConfig(
    scenario=widget("scenario"),  # type: ignore[arg-type]
    seed=int(widget("seed")),
    scenario_clock_utc=parse_clock(widget("scenario_clock_utc")),
    traffic_scale=float(widget("traffic_scale")),
)
dataset = generate_dataset(config)
volume_root = staged_fixture_root(dataset.batch_id)

# COMMAND ----------

# Write the deterministic fixture layout to compute-local scratch first, so
# the exact bytes and hashes that will be uploaded are known before any
# Volume write happens.
scratch = Path(tempfile.mkdtemp(prefix="raw-generate-")) / "fixture"
manifest_path = write_staged_fixture(dataset, scratch)

staged_files: list[tuple[str, bytes]] = []
for path in sorted(scratch.rglob("*")):
    if path.is_file():
        staged_files.append(
            (path.relative_to(scratch).as_posix(), path.read_bytes())
        )
if not staged_files or Path(manifest_path).name not in {
    name.rsplit("/", 1)[-1] for name, _ in staged_files
}:
    raise AssertionError("staged fixture scratch is missing its manifest")

# COMMAND ----------

volume_files = VolumeStagedFiles(dbutils)
try:
    existing_entries = dbutils.fs.ls(volume_root)
    batch_present = len(list(existing_entries)) > 0
except Exception:
    batch_present = False

if batch_present:
    # A present batch directory is readback-only: same-pin reruns must prove
    # zero delta without overwriting anything already on the Volume.
    action = "already_present_verified"
else:
    for relative_name, content in staged_files:
        dbutils.fs.put(
            f"{volume_root}/{relative_name}",
            content.decode("utf-8"),
            overwrite=False,
        )
    action = "uploaded"

# COMMAND ----------

readback = read_staged_fixture(volume_files, volume_root, dataset.batch_id)
if readback.batch_id != dataset.batch_id:
    raise AssertionError("readback batch_id does not match the generated dataset")
if readback.logical_sha256 != dataset.logical_sha256:
    raise AssertionError("readback logical_sha256 does not match the generated dataset")
if readback.records != dataset.records:
    raise AssertionError("readback records do not match the generated dataset")

payload = {
    "action": action,
    "batch_id": dataset.batch_id,
    "captured_at_utc": format_utc(datetime.now(UTC)),
    "contract_version": CONTRACT_VERSION,
    "document_count": len(dataset.documents),
    "files": [
        {
            "name": relative_name,
            "sha256": sha256(content).hexdigest(),
            "size_bytes": len(content),
        }
        for relative_name, content in staged_files
    ],
    "generator_version": GENERATOR_VERSION,
    "logical_sha256": dataset.logical_sha256,
    "readback_verified": True,
    "record_count": len(dataset.records),
    "records_equal": True,
    "run_identity": run_identity(),
    "scenario": config.scenario,
    "scenario_clock_utc": format_utc(config.scenario_clock_utc),
    "seed": config.seed,
    "source_counts": dict(
        sorted(Counter(record.source_name for record in dataset.records).items())
    ),
    "traffic_scale": config.traffic_scale,
    "volume_root": volume_root,
}
print(json.dumps(payload, indent=2, sort_keys=True))

# COMMAND ----------

dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
