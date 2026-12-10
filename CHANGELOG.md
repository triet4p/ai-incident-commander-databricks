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
- Added a measured Sprint 5 synthetic-data target ledger (`docs/synthetic-data-targets.md`) pinning the v1 fixture inventory and the exact v2 grain, case quotas, trap coverage, and lexical calibration protocol.
- Added the fleet structured notebook pipeline (`notebooks/fleet_pipeline_run.py`) that runs the guarded Bronze, replay-no-op, Silver, separate correction-batch, and per-cutoff Gold stages for all 36 fleet cutoffs with durable read-back and a per-cutoff ledger; Silver `PARTIAL` is accepted only with exactly the 24 designed orphan-span quarantines, and Gold now accepts a `PARTIAL` source only when a plan declares that exact quarantine breakdown and preflight verifies it against the stored manifest and quarantine rows (the v1 default still requires `SILVER_COMPLETE`).
- Added the v2 incident data contract (`docs/incident-data-contract-v2.md`) with explicit v1 read compatibility: Bronze metric samples in seconds now normalize to canonical milliseconds in Silver with exact decimal precision (unsupported units such as `count/s` still quarantine), and reused service aliases and partial trace coverage resolve at a cutoff from intervals and parent visibility without new tables or schema changes.
- Added a structural `fleet-v2` generator scenario: eight services, twelve dependency edges, twenty-four incidents with six ordered events each, and paired rollout/rollback deployments (two versions of one deployment identity plus one unrelated deployment per incident), generated through the existing `generate`/`stage-fixture` commands with unchanged contract/generator versions and byte-identical v1 walkthrough output. Group labels, second-cutoff assignment, and missing conditions stay in a private ignored label document under `data/private/`, never in Bronze payloads.
- Added the fleet-v2 telemetry slice to the generator: the fourteen-metric grid over eight services (29,592 samples after the twenty-four 15-minute latency gaps, 232 late arrivals, and 288 raw-second rows converted to canonical milliseconds in Silver), per-incident logs with real `+07:00` Bronze offsets, alerts, complete/partial/uncorrelated traces plus one quarantined orphan per incident, and 28 evidence links per incident whose targets all resolve in Silver without fabricating any insufficient incident's missing leg. Replay (300 metric + 48 log deliveries) and source corrections (24 version-2 records available at `C1+30m`) are separate, explicitly counted deliveries outside the primary batch, and the private label document now records exact expected/distractor evidence keys and verified missing-condition assertions per incident. Staged fixtures shard oversized source files instead of exceeding the 1 MB per-file bound, and the local Bronze SQL preview splits into multiple statements under the Statement API limit while the guarded execution plan keeps its single-statement bound.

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
- Added the agent investigation contract for an immutable investigation scope, read-only tool and result schemas, observation/document evidence keys and citations traceable to their result envelope, distinct missing-telemetry, unpublished-snapshot and read-error outcomes, instruction-role boundaries, call/result pairing, and a minimal trace allowlist, with a worked investigation and a missing-evidence case.
- Added a read-only Gold observation adapter with a frozen investigation scope, fixed-parameter timeline reads, observation keys and source lineage, bounded pages, distinct telemetry-gap and read-error outcomes, and local fixture checks.
- Added a read-only as-of retrieval tool that reuses the verified snapshot and pre-ranking eligibility, isolates revision conflicts, returns body-free hits with provenance, and rereads delivered byte spans without minting new citations.
- Added opt-in native candidate guards that stop before any query when readiness markers or identity fail, recheck every candidate against the verified as-of snapshot before it can reach a tool result, and keep rejected raw hits out of both context payloads; native remains off by default.
- Added a runtime-owned trust policy and read-only tool dispatcher that keep system instructions and tool schemas separate from user, tool and evidence text, validate each proposal against a frozen scope and closed argument allowlist, mint citations only for delivered evidence, and deny unknown, out-of-scope or malformed calls without source I/O.
- Added a model-independent tool-calling loop that pairs each proposed call with one runtime call id, delivers results on the originating tool channel, enforces round/call/payload/timeout budgets, stops explicitly on guard, repeated-call or citation failures, and validates final facts against citations actually granted in the frozen scope.
- Added session-scoped context delivery modes that preload verified evidence before inference or fetch it on demand, record strategy and provenance for each delivery under shared caps, and reuse only verified evidence in same-scope follow-ups without cross-session memory.
- Added an allowlisted investigation trace projection that links runs, turns, calls, results, evidence and citations to the pinned snapshot and run config, records only identifiers and observed numbers, and disables export without an explicit permit naming a matching sink with SDK autolog and raw debug dumps off.
- Added neutral smoke scenario plans that validate only the allowed agent-input fields, bind one frozen scope and run config to both context strategies plus a same-session follow-up, and expose only body-free projections for later filtered tracing; no model, judge, private expectation or runtime snapshot binding is claimed.
- Added an OpenCode Go Chat Completions model adapter that maps the runtime loop's messages, tool calls, tool results and final answer to the documented gateway protocol, keeps protocol call IDs, resolves credentials through an injected runtime reference without logging them, converts transport/auth/quota failures to fixed labels, and leaves streaming disabled; local protocol tests only, with no live model call.
- Added a thin notebook entry point and an MLflow `ResponsesAgent` front end that validates caller roles and fields at the boundary, delegates to the single reviewed tool loop, exposes citation/gap metadata without raw payloads, and keeps trace capture local with export disabled.
- Added opt-in MLflow trace filtering that removes span payloads, events, arbitrary metadata, and attachments before export, and writes the allowlisted linked projection only to a caller-owned run in the approved experiment.
- Added a small explicit probe budget preset and editable, validated per-turn/session limits and timeouts for notebook investigations; the default custom profile supports multi-round and same-session follow-up runs without removing payload or provider safety fences.
- Added bounded token-counter observation to the model adapter for a later honest probe; cost and allowance are not inferred or enforced as a spend ceiling.
- Added a closed HTTP/status error-class diagnostic in the probe result so a rejected provider turn can be classified without exposing raw error text, bodies, headers or credentials.
- Added sanitized `OUTPUT_TRUNCATED` probe diagnostics with a closed finish-reason class and available token counters kept separate from completed exchanges.
- Added a privacy-safe answer-validation subtype and closed response metadata to notebook probe summaries; raw answer content and provider messages remain excluded.
- Added an opt-in public synthetic probe that compares actual timeline arguments and same-call exact-value citation without retaining payload operands; exit results record import presence and installed dependency versions.
- Added an operator preload-plan widget to the investigation notebook so a `PRELOADED` run can dispatch runtime-owned tool proposals before the first model step; the empty default keeps on-demand behaviour unchanged and a plan under `ON_DEMAND` is rejected.
- Added a strictly opt-in demo-only synthetic timeline source for the investigation notebook, used only when `demo_synthetic_observation=true` is set explicitly; it carries one harmless synthetic sentinel through the real dispatcher and citation gate as untrusted tool data, performs no SQL, DBFS or network access, and is not an evidence source.
- Added a Vietnamese end-to-end learner guide for reproducing the single-agent baseline on notebook compute, sequencing sync, clean-environment setup, bounded probes, sufficient/insufficient/follow-up runs with the verified call budgets, citation and gap reading, filtered trace reopening, and safe stop, with observed, code-only, and unverifiable capabilities kept separate.

### Changed

- Changed the default data-transform path from CLI/SQL Warehouse commands to Databricks notebooks; the local CLI now generates fixtures, runs tests, and supports legacy read/verification only.
- Retained the evaluator validator and synthetic tests while moving generated outputs and actual public/private case documents to the ignored project-root `data/` directory.
- Changed the adapter's default provider model to the approved `hy4-flash` ID without changing the OpenCode Go route or silently substituting a similar catalog entry.
- Changed the investigation adapter to omit the application-imposed output-token ceiling while retaining provider limits, response-size bounds, timeout and loop safety; truncated responses remain sanitized.
- Changed final investigation responses to request one JSON-only object with all five answer sections; runtime JSON parsing and citation validation remain in force.

- Enabled the public-read proof for any validated scope whose exact synthetic Gold snapshot is currently published; preflight pins its structural fingerprint to the real tool read, while tool/evidence/page-size and scope-membership guards remain fixed.

### Removed

- Removed the local `run-pipeline` command and its status-file resume path; the notebook entry point derives progress from durable project tables instead.

### Fixed

- Fixed publishing a new incident snapshot to an existing Gold timeline table while preserving conflicts for changed same-cutoff evidence.
- Prevented MLflow's automatic `ResponsesAgent` tracing from exporting raw prompts when no trace destination is approved; the body-free projection remains the only capture surface on the non-export path.
- Fixed notebook probe results being invisible to the Jobs API: the notebook now exits with an allowlisted summary of the actual provider step, paired tool calls and results, answer metadata and stop status, without exposing prompts, bodies, secrets or headers; a successful job run is no longer presented as tool-call proof.
- Fixed Gold timelines to require an incident evidence link for non-incident observations, preventing unrelated same-window data from entering a case while retaining linked cross-batch and late evidence.
- Fixed the evaluator validator's default rubric path so the documented command uses the local evaluator rubric and current public agent input.
- Fixed the second model turn after a tool result by echoing the provider's assistant tool-call message before its matching tool messages, preserving call IDs and arguments across multiple calls and keeping preloaded or prior evidence as untrusted data.

- Fixed corpus publication on Serverless by reading the flat metadata row returned by `DESCRIBE VOLUME` while retaining the fixed managed-Volume ownership checks.

- Fixed staged-fixture reads to accept Databricks directory entries while retaining the exact manifest and source-file allowlist.

- Fixed Serverless Bronze replay after partial writes by matching Spark's UTC timestamp readback to the original batch clock.

- Fixed the six retrieval notebooks so their first cell exports as Databricks markdown instead of Python; the shared `dbutils`/`ruff` header comments now sit at the top of the first code cell.
- Fixed the retrieval filters and ranking notebooks to honor the declared `project_src_path` widget, search the working directory and its parents, and fail with a clear message when the `synthetic_incidents` package is missing.

- Fixed read-only Gold observations failing with `READ_FAILED` on Spark's naive timestamps: the adapter now verifies the session and driver timezones before labelling a value UTC, preserves the same instant for aware offsets, and fails closed when the timezone cannot be established.
- Fixed timeline reads that could exhaust the tool-result payload fence: a runtime-owned page cap now rejects oversized proposals before any read, and an oversized result is denied without evidence or citations instead of being silently truncated.

- Fixed MLflow trace readback by retaining the context-derived request ID and fixed redaction markers while continuing to remove arbitrary span content.
- Fixed a repeated evidence search crashing the investigation session: re-delivering the same unit under a new call now returns a paired result with its own citation while the first delivery remains the unit-read binding, and conflicting content under the same evidence key is still rejected.
