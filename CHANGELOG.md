# Changelog

## [Unreleased]

### Added

- Added guarded Bronze ingestion for generated fixtures, with ownership preflight, immutable raw payloads, and idempotent batch replay.
- Added guarded Silver normalization with canonical business hashes, complete source lineage, FK/integrity quarantine, and idempotent batch replay.
- Added an offline seeded generator for coherent synthetic incident sources, runbooks, historical documents, and reproducible Bronze SQL fixtures.
- Added a guarded Gold incident timeline with cutoff-bounded evidence reads, immutable replay, Bronze provenance, and missing-telemetry context.
- Added guarded corpus publication for versioned synthetic runbook/postmortem files in a managed Bronze Volume, with content/source hashes and an insert-only Gold retrieval allowlist.
- Added three neutral incident case prompts and learner guidance for keeping input context separate from retrieved evidence.
- Added the retrieval evidence contract for explicit corpus snapshots, stable document/chunk/span keys, provenance verification, as-of revision handling, distinct empty/partial/error outcomes, trust boundaries, and a comparison/scoring protocol frozen before tuning.

- Added a Databricks notebook pipeline entry point that runs Bronze → Silver → Gold → corpus in order from durable stage state, skips already-verified stages, stops at the first failing stage, and reports `COMPLETE` only after every stage reads back.
- Added a Vietnamese learner runbook covering the guarded Sprint 2 data workflow, reruns, lineage checks, and documented platform limits.
- Added a Databricks notebook Bronze route that reads a deterministic staged fixture from an approved Volume, verifies manifest/batch/file/payload hashes, rejects target or conflicting content before writing, and replays without duplicating rows. Added the offline `stage-fixture` command for local staged-input generation.
- Added a Databricks Silver notebook that reads completed Bronze batches, applies the existing guarded normalization and quarantine rules through Spark, and verifies insert-only results and lineage.
- Added a Databricks Gold notebook that publishes and reads back incident/cutoff diagnostic snapshots through Spark, preserving scoped evidence, availability cutoffs, lineage, and immutable replay/conflict behavior.
- Added a Databricks corpus notebook that reads a completed Silver batch, publishes only runbook/postmortem versions to exact managed Volume URIs, verifies file hashes, and insert-only merges the Gold retrieval manifest without overwriting prior files.
- Added a notebook-compute requirements file and clean-session dependency install/import/version guidance for reproducing the notebook environment.
- Added a read-only retrieval snapshot notebook that selects one exact manifest batch and version, verifies allowlist, provenance, kind, fixed URI, fingerprint and file bytes before use, and reports body-free metadata with distinct partial and error reasons.
- Added a document-level lexical baseline notebook that ranks only verified snapshot documents by distinct query terms in the body, with a published configuration hash, deterministic tie-break, configurable k, as-of/filter guards, empty and partial outcomes, and a body-free result envelope.
- Added byte-exact chunking over the same verified snapshot, with section or byte-size granularity, declared UTF-8 overlap, stable span/hash/unit ids, span verification, deterministic reruns, and a document-versus-chunk comparison that changes only the evidence unit and computes no quality metric.
- Added a chunk metadata projection notebook that copies only allowlisted manifest fields for search, scope and provenance, preserves null-service meaning, keeps separate lineage for two revisions, and verifies that metadata does not change rank.
- Added a scope-and-as-of filter notebook that resolves availability, half-open validity and declared service/kind/topic filters before ranking, distinguishes empty, no-match and over-filter outcomes, never broadens scope, and records the fewer-than-k recall impact of a post-ranking filter simulation without claiming native support.
- Added a ranking-isolation notebook that re-orders the exact filtered chunk candidates with an explained second pass and published tie-break, records observed rank changes and unchanged orders, guards candidate-generation changes as a pipeline comparison, and counts overlapping chunks once per evidence revision without claiming native reranking or quality improvement.
- Added a local-only retrieval scorer that consumes body-free exports and private, author-declared document/span expectations, deduplicates overlapping evidence, separates misses, wrong revisions, expected-empty cases and partial/error runs, and writes only leak-safe aggregate summaries; known evaluator references are checked as mapping provenance rather than inferred chunk labels.
- Added an offline, guarded Delta chunk source for a conditional AI Search Delta Sync index, with a minimal allowlisted column set, unique chunk key, CDF requirements, snapshot/config conflict guards, idempotent merge SQL, and a version-locked index readiness check that stays blocked without explicit native authorization. No endpoint, index, sync, embedding, query or workspace write was executed.

### Changed

- Changed the default data-transform path from CLI/SQL Warehouse commands to Databricks notebooks; the local CLI now generates fixtures, runs tests, and supports legacy read/verification only.
- Retained the evaluator validator and synthetic tests while moving generated outputs and actual public/private case documents to the ignored project-root `data/` directory.

### Removed

- Removed the local `run-pipeline` command and its status-file resume path; the notebook entry point derives progress from durable project tables instead.

### Fixed

- Fixed publishing a new incident snapshot to an existing Gold timeline table while preserving conflicts for changed same-cutoff evidence.
- Fixed Gold timelines to require an incident evidence link for non-incident observations, preventing unrelated same-window data from entering a case while retaining linked cross-batch and late evidence.
- Fixed the evaluator validator's default rubric path so the documented command uses the local evaluator rubric and current public agent input.

- Fixed corpus publication on Serverless by reading the flat metadata row returned by `DESCRIBE VOLUME` while retaining the fixed managed-Volume ownership checks.

- Fixed staged-fixture reads to accept Databricks directory entries while retaining the exact manifest and source-file allowlist.

- Fixed Serverless Bronze replay after partial writes by matching Spark's UTC timestamp readback to the original batch clock.

- Fixed the six retrieval notebooks so their first cell exports as Databricks markdown instead of Python; the shared `dbutils`/`ruff` header comments now sit at the top of the first code cell.
- Fixed the retrieval filters and ranking notebooks to honor the declared `project_src_path` widget, search the working directory and its parents, and fail with a clear message when the `synthetic_incidents` package is missing.
