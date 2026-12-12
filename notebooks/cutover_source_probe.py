# Databricks notebook source
# MAGIC %md
# MAGIC # Probe chỉ đọc cho cổng cutover source
# MAGIC
# MAGIC Notebook này chỉ in bằng chứng định danh source rồi dừng: thư mục làm việc,
# MAGIC đường dẫn package đã import, đường dẫn workspace của chính notebook, version
# MAGIC các gói then chốt, và sha256 của `requirements.txt` cùng một module trong
# MAGIC `src/` đã pin. Nó không đọc dữ liệu dự án, không ghi gì, và không thay thế
# MAGIC bất kỳ lượt notebook nghiệp vụ nào.

# COMMAND ----------

# dbutils is injected by the Databricks notebook runtime, not imported.
# ruff: noqa: F821

dbutils.widgets.text(
    "project_src_path",
    "",
    "Optional repository src directory synced with this notebook",
)

# COMMAND ----------

import hashlib
import importlib
import sys
from pathlib import Path


def project_roots() -> tuple[Path, Path]:
    """Locate (repo_root, src_root) following the other notebooks' pattern.

    Candidates are the optional override, then the working directory and its
    parents. A candidate holding `synthetic_incidents/` is the src directory;
    a candidate holding `src/synthetic_incidents/` is the repository root.
    """
    candidates: list[Path] = []
    override = dbutils.widgets.get("project_src_path").strip()
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for candidate in candidates:
        if (candidate / "synthetic_incidents" / "__init__.py").is_file():
            return candidate.parent, candidate
        if (candidate / "src" / "synthetic_incidents" / "__init__.py").is_file():
            return candidate, candidate / "src"
    raise RuntimeError(
        "Cannot find synthetic_incidents; sync the repository and set project_src_path"
    )


repo_root, source_root = project_roots()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

# COMMAND ----------

import incident_investigation
import synthetic_incidents


def notebook_workspace_path() -> str:
    """Best-effort workspace path of this notebook; never fail the probe on it."""
    try:
        context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        return str(context.notebookPath().get())
    except Exception:
        return "unavailable"


def package_version(module_name: str) -> str:
    try:
        module = importlib.import_module(module_name)
    except ImportError:
        return f"{module_name.upper()}_UNAVAILABLE"
    return str(getattr(module, "__version__", getattr(module, "VERSION", "unknown")))


def sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


print(f"cwd: {Path.cwd()}")
print(f"notebook_workspace_path: {notebook_workspace_path()}")
print(f"repo_root: {repo_root}")
print(f"synthetic_incidents_file: {synthetic_incidents.__file__}")
print(f"incident_investigation_file: {incident_investigation.__file__}")
print(f"pydantic_version: {package_version('pydantic')}")
print(f"mlflow_version: {package_version('mlflow')}")

requirements_path = repo_root / "requirements.txt"
pinned_module_path = source_root / "incident_investigation" / "__init__.py"
print(f"requirements_sha256: {sha256_of(requirements_path)} ({requirements_path})")
print(f"pinned_module_sha256: {sha256_of(pinned_module_path)} ({pinned_module_path})")

for package in (synthetic_incidents, incident_investigation):
    package_file = Path(package.__file__).resolve()
    if not package_file.is_relative_to(repo_root.resolve()):
        raise AssertionError(
            f"package file outside the synced Git folder: {package_file}"
        )
    if "ai-incident-commander-databricks" not in str(package_file):
        raise AssertionError(
            f"package file not under the ai-incident-commander-databricks folder: {package_file}"
        )

print("CUTOVER_SOURCE_PROBE_OK")
