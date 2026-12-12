# Lessons learned

> Historical records, not execution instructions. Do not reuse local `data/` paths or old upload/scorer workarounds. Follow the [current execution and evidence rules](../rules/execution-evidence.md).

## [2026-12-02] Unity Catalog reports BIGINT columns as LONG

**Symptom:** The post-create Bronze schema guard rejected `ingest_batch` even though the declared table schema matched the contract.
**Root cause:** `information_schema.columns.data_type` returned `LONG` for columns declared as SQL `BIGINT`.
**Fix / workaround:** Normalize `LONG` to the contract's `BIGINT` type before comparing column metadata; keep the DDL and contract declaration as `BIGINT`.
**Watch out for:** When validating Unity Catalog schema metadata, account for this type-name alias while retaining strict column order, nullability, and all other type checks.

## [2026-12-02] Databricks VALUES relations reject decoded expressions

**Symptom:** The source-key preflight failed with `INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE` for `decode(unbase64(...))`.
**Root cause:** This SQL Warehouse does not evaluate function expressions inside a `VALUES` inline-table relation.
**Fix / workaround:** Render expression-bearing rows as `SELECT ... UNION ALL SELECT ...` relations; retain `VALUES` only for literal-only clauses.
**Watch out for:** Generated SQL that decodes base64 strings must use a SELECT relation in MERGE sources and preflight joins, even when a VALUES table works for simple literals.

## [2026-12-02] Unity Catalog stores decimal precision separately

**Symptom:** The Silver schema guard rejected a table declared with `measurement_value DECIMAL(20,6)`.
**Root cause:** `information_schema.columns.data_type` returned only `DECIMAL`; `numeric_precision` and `numeric_scale` held `20` and `6`.
**Fix / workaround:** Read those metadata fields and reconstruct `DECIMAL(p,s)` before the strict schema comparison; stop if precision or scale is unavailable.
**Watch out for:** Do not compare the base `DECIMAL` name alone; that would accept an incorrect precision or scale.

## [2026-12-02] Gold validation helpers received row mappings

**Symptom:** Gold publication reported `source_name is missing or invalid` even though the incident row contained its lineage.
**Root cause:** The Gold adapter's scalar `_required_string(value, label)` and `_integer(value, label)` helpers were called with the whole `SilverRow.values` mapping instead of the field value.
**Fix / workaround:** Read mapping fields with `.get(name)` before calling scalar validators; keep the mapping-based timestamp helper's call shape distinct.
**Watch out for:** Adapter code mixes mapping-based timestamp validation with scalar field validators; inspect helper signatures when converting typed Silver rows or assembling source-manifest keys.

## [2026-12-02] Gold adapter rejects a first publish on an existing table

**Symptom:** Publishing a new incident/cutoff on a workspace where the Gold timeline table already held other incidents failed with an immutable-snapshot conflict.
**Root cause:** Adapter preflight compared an empty query result for the requested incident/cutoff with the non-empty planned rows, without distinguishing an absent snapshot from a changed snapshot.
**Fix / workaround:** Allow an empty matching rowset as a new snapshot; continue rejecting any non-empty rowset whose full Gold-row signature differs from the plan.
**Watch out for:** The Gold table can exist for unrelated incidents. Table existence alone does not mean a snapshot exists for the current incident/cutoff; preserve immutable behavior whenever rows for that key are present.

## [2026-12-02] Gold mixes same-window evidence across independent incidents

**Symptom:** A published case snapshot included same-window observations from separate synthetic scenario batches in the shared environment.
**Root cause:** Gold selected non-incident evidence by environment, event window, and service path without requiring a link from that evidence version to the current incident.
**Fix / workaround:** Require an `incident_evidence_link` for each non-incident evidence row; keep the existing service-path/strong-link rules and allow links to resolve evidence from any batch.
**Watch out for:** Independent fixtures may share service IDs and timestamps. Do not scope only by batch, because incident-linked evidence may span batches and late links must become visible only at their availability cutoff.
## [2026-12-02] Gold trace evidence ID differs from source record ID

**Symptom:** Three evaluator trace references appeared missing when compared to Gold `evidence_id`.
**Root cause:** Gold encodes `TRACE_SPAN.evidence_id` as compact JSON `[trace_id, span_id]`; evaluator references were stable `source_record_id` values.
**Fix / workaround:** Reconcile evaluator source references using Gold `source_record_id` (or its source-name/record/version tuple), and keep the composite timeline key distinct.
**Watch out for:** Do not compare trace `source_record_id` directly with the composite Gold `evidence_id`; verify both IDs and cutoff timestamps.

## [2026-12-02] Ignored labels still need explicit channel checks

**Symptom:** An evaluator-only file was untracked, git-ignored, and absent from every sentinel scan, yet the sync/mount/export check for labels outside the runtime was still missing.
**Root cause:** Git ignore plus retrieval sentinel scans prove absence from tracked source and readable stores, not absence from the Git-folder checkout, workspace exports, Volumes/mounts, or package exports.
**Fix / workaround:** List each channel read-only (tracked/history state, workspace Git folder export, Volume file inventory, DBFS mounts, wheel contents) and record exact commands, counts, and sanitized outputs.
**Watch out for:** A clean sentinel scan is evidence for retrieval surfaces only. Do not describe it as runtime sync/mount/export isolation.

## [2026-12-03] Evaluator CLI default pointed at input-only data

**Symptom:** The documented no-argument evaluator validation failed schema validation against a local document that was an agent-input set rather than a rubric.
**Root cause:** The CLI default reused an obsolete private path whose schema is `incident-agent-inputs/v1`; the actual private rubric is a separately named local file with schema `incident-evaluator-rubric/v2`.
**Fix / workaround:** Point the evaluator default and contract examples at `data/private/s02-t09-evaluator-only.json`, while retaining `data/public/historical-agent-inputs.json` for public input separation.
**Watch out for:** Private and public directories may hold multiple valid-schema documents; choose defaults by schema/metadata and role, not filename proximity or directory alone.

## [2026-12-03] Serverless DESCRIBE VOLUME returns a flat row

**Symptom:** Corpus publication rejected the verified fixed Volume because the metadata guard saw empty catalog, schema, and type values.
**Root cause:** The Serverless Spark SQL runtime returns `DESCRIBE VOLUME` metadata as one flat row (`catalog`, `database`, `name`, `volume_type`, `owner`, and `comment`), but the adapter assumed `info_name`/`info_value` rows.
**Fix / workaround:** Parse the flat fields (`database` as schema and `name` as the Volume name) while retaining the legacy key/value shape; leave absent fields empty so the shared fixed-target, managed-type, owner, and project-comment guards still reject incomplete metadata.
**Watch out for:** SQL metadata result schemas vary by runtime/API. Confirm the actual row shape and map every guarded field explicitly; never fill missing metadata from the requested target.

## [2026-12-03] Databricks fixture directory entries reject the root

**Symptom:** The staged-fixture reader rejected a root listing containing the expected `sources/` directory, then treated every entry as a directory when its `isDir` method was truthy.
**Root cause:** The Volume adapter compared `FileInfo.name` literally and converted the callable `isDir` method object to `bool` instead of invoking it.
**Fix / workaround:** Call `isDir()` when it is callable (while retaining boolean properties), remove exactly one trailing slash only from directory names, and require each listed path to be an immediate child of the requested directory. Require `sources` to be a directory and keep manifest/source file allowlists exact.
**Watch out for:** Directory suffix normalization must not alter regular filenames or turn nested entries into accepted children; verify the returned file/directory flags and exact `head` paths before reading fixture contents.

## [2026-12-03] Serverless Spark returns UTC TIMESTAMP values as naive Python datetimes

**Symptom:** Bronze replay rejected persisted `STARTED` manifest rows after source records had been written, reporting that the existing batch metadata differed.
**Root cause:** Spark returned `scenario_clock_utc` as a naive Python `datetime` despite the notebook session timezone being UTC; the shared timestamp validator correctly rejects naive values.
**Fix / workaround:** Attach UTC only to naive `datetime` values read from `scenario_clock_utc` in `DatabricksBronzeNotebookStore.read_batch_rows`; leave the shared validator and staged-source validation strict.
**Watch out for:** Do not normalize naive timestamps globally. Only this Spark TIMESTAMP read boundary has a UTC guarantee; preserve offset-aware instants and continue rejecting naive or malformed source input.

## [2026-12-05] Databricks header comments demote the first cell to Python

**Symptom:** Six synced retrieval notebooks failed before any retrieval code ran with `SyntaxError: unterminated string literal` on the markdown body; a workspace JUPYTER export showed cell 0 as `code` containing a literal `%md` line instead of a `markdown` cell.
**Root cause:** In the `# Databricks notebook source` format, a plain `#` comment between the source header and `# MAGIC %md` makes the first cell a code cell. The `# MAGIC` prefix is stripped, `%md` remains in the Python source, and the markdown body is then parsed as Python.
**Fix / workaround:** Make `# MAGIC %md` the first line after `# Databricks notebook source`, and move ordinary header comments such as `# ruff: noqa: F821` below the first `# COMMAND ----------` separator at the top of the first code cell. `py_compile` and a first-cell check (all lines `# MAGIC`, first line `# MAGIC %md`) pass locally; a runtime rerun to confirm the exported cell type is still pending.
**Watch out for:** Any non-`# MAGIC` line between `# Databricks notebook source` and the first `# COMMAND ----------` changes the exported first-cell type. Check the JUPYTER export or the first-cell line prefix, not only `workspace get-status` language `PYTHON`.

## [2026-12-05] Databricks notebook cwd is not the Git folder root

**Symptom:** `notebooks/retrieval_filters.py`, run from the synced Git folder, failed at import with `ModuleNotFoundError: No module named 'synthetic_incidents'` even though the repository and `src/` were synced and the notebook declared a `project_src_path` widget.
**Root cause:** The filters/ranking bootstrap only tested `cwd/src/synthetic_incidents` and otherwise returned `cwd` without checking the widget. Databricks did not set the notebook working directory to the Git-folder repository root, so the silent fallback pointed outside the package; chunking/metadata used the widget and succeeded.
**Fix / workaround:** Read `dbutils.widgets.get("project_src_path")` first, accept either a repository root or its `src` directory, then search the working directory and its parents for `synthetic_incidents/__init__.py` or `src/synthetic_incidents/__init__.py`; raise a clear `RuntimeError` when none exists. The notebook runtime rerun after this fix is still pending.
**Watch out for:** Do not assume a notebook or job working directory is the repo root. Honor declared path widgets before falling back, and return an explicit error instead of `cwd` when the package is absent.

## [2026-12-06] Jobs API does not return notebook cell print output

**Symptom:** A Databricks one-time notebook run finished `TERMINATED/SUCCESS`, but `databricks jobs get-run-output` returned an empty `notebook_output` in API 2.0/2.1/2.2, including output-inclusion options, so the probe's model/tool outcome could not be observed.
**Root cause:** For notebook tasks the official Jobs API exposes `notebook_output.result`, the value passed to `dbutils.notebook.exit(...)`; cell `print()` stdout is not part of `get-run-output`. The run status reports notebook completion, not the investigation outcome.
**Fix / workaround:** Make the notebook's final cell exit with `json.dumps` of an allowlisted projection built from the turns that actually ran (stop/detail/reason codes, configured route and completed model steps, paired call/tool/result identifiers and hashes, answer counts/citations, trace state), filtered against fixed vocabularies and identifier/hash shapes. Never treat job `SUCCESS` as proof of a provider request or tool call.
**Watch out for:** Any Databricks notebook job whose result must be read through the Jobs API needs an explicit `dbutils.notebook.exit` payload; verify the endpoint field (`notebook_output.result`) and keep secrets, prompts, evidence bodies, headers and ground truth out of that payload.

## [2026-12-06] Spark TIMESTAMP naive values follow driver local time, not the session zone

**Symptom:** A live scoped Gold read returned `ERROR`/`READ_FAILED` with zero evidence even though the identity SQL found 86 rows; a naive Python datetime reached the aware-only UTC formatter.
**Root cause:** PySpark `TimestampType.fromInternal` returns `datetime.fromtimestamp(ts // 1000000)` with no `tzinfo`, i.e. the driver's local wall clock. Pinning `spark.sql.session.timeZone=UTC` changes SQL TIMESTAMP interpretation but does not make that Python value aware or prove the driver is UTC; the earlier `value.replace(tzinfo=UTC)` convention is sound only when the driver is demonstrably UTC-equivalent.
**Fix / workaround:** Verify the session zone is UTC-equivalent and probe the driver's local wall clock at several instants across the year before attaching UTC to naive values; convert aware values with `astimezone(UTC)`; otherwise fail closed with a sanitized `TIMEZONE_UNVERIFIED` error. Leave the shared aware-only formatter unchanged.
**Watch out for:** Any Spark `collect()` result feeding an aware-only validator: check the driver timezone, not only the SQL session setting; a DST zone can pass a single-instant probe, so sample multiple seasons.

## [2026-12-06] A tool result without its provider assistant tool_calls fails the next turn

**Symptom:** A real first model step delivered a same-ID Gold `HIT`, but the second Chat Completions inference ended in `ERROR`/`REQUEST_REJECTED` before any answer. The same class occurred with different tool-result statuses and payload sizes; the raw provider error was not captured.
**Root cause:** The loop appended only `role: tool` messages. OpenAI-compatible and Kimi tool calling require the assistant message carrying the exact provider `tool_calls` (ID, type, function name and original arguments string) immediately before the matching tool messages; a count or `tool_call_id` mismatch fails the next request. Preloaded evidence had no provider call to echo at all.
**Fix / workaround:** Carry adapter-owned tool-call metadata through `ModelStepResult`/`ModelRequest`, emit one `assistant` message with the original fields before each contiguous group of matching tool results, and render preloaded/prior evidence as untrusted user-channel data. Mismatched metadata stops with `ASSISTANT_CALL_MISMATCH`; a closed `HTTP_400|...` class is projected without raw errors.
**Watch out for:** Any new adapter or loop that sends tool results must preserve the provider's assistant tool-call object, never synthesize it from evidence text or borrow an ID from another turn. Do not substitute a similarly named catalog model ID for the user-approved one just because public docs list it.

## [2026-12-06] A valid follow-up page can still exceed the tool-result fence

**Symptom:** A real one-row Gold `HIT` was delivered at 2,159 bytes, then a valid continuation read returned 85 keys at 89,479 bytes and stopped the loop at `BUDGET_EXHAUSTED`/`PAYLOAD_LIMIT` with no answer step.
**Root cause:** The schema allowed up to 100 rows per call while the run-level payload fence was fixed at 65,536 bytes; delivery volume was only measured after the read, so a legitimate large page could exhaust the fence.
**Fix / workaround:** Keep the fence unchanged, cap `page_size` at the runtime-owned default of 50 in the schema, dispatcher and adapter before every read (including cursor continuations), return `PAGE_SIZE_OUT_OF_RANGE` with closed limits feedback, and reject an unusually large delivered body whole as `PAGE_RESULT_TOO_LARGE` without rows, cursor or citations.
**Watch out for:** Any tool that serializes variable-length evidence into a bounded context must enforce its per-call row ceiling before I/O and still check the final body; clamping rows silently breaks counts, cursor semantics and per-envelope citations.

## [2026-12-06] Continuation reported 1,024 completion tokens

**Symptom:** A failed live continuation reported `finish_reason_class=LENGTH` with 1,024 completion tokens, so no answer was observed.
**Root cause:** The adapter's request explicitly contained `max_tokens: 1024`, imposing an application-side generation ceiling. The live observation does not prove this was the only cause of truncation; reasoning-token use could have contributed but was not observed or proven.
**Fix / workaround:** Remove the adapter's `max_tokens` field rather than substituting another app-selected output cap. Preserve provider/model limits and rate limits, the 1 MiB response-byte ceiling, HTTP timeout, and runtime-configured loop safety budgets; keep `OUTPUT_TRUNCATED` and its sanitized failed-usage record.
**Watch out for:** A reported 1,024 completion-token count matches the former client cap but does not prove hidden reasoning usage or guarantee a later live request will finish. Omission removes only the application cap; it does not remove inherent provider constraints.

## [2026-12-07] Experiments without usable logs and traces hide the failure

**Symptom:** A live agent probe returned `SNAPSHOT_NOT_PUBLISHED` and an argument mismatch, but its exported result did not preserve enough context to reconstruct the actual tool arguments or table version. Earlier notebook environment errors were also difficult to diagnose until the detailed install log was inspected.
**Root cause:** The experiment ran before end-to-end diagnostic logging and tracing were prepared and verified; the projection removed information needed to distinguish configuration, data, model, and tool failures.
**Fix / workaround:** Before every experiment, prepare and verify accessible, useful logs and tracing appropriate to that experiment, including run/session and tool-call correlation, effective configuration, relevant inputs and outputs, data version where available, errors, and timing. For agent experiments, use MLflow traces when available, and verify the intended trace destination and readback before relying on them. This is a required practice, not a claim that the current project has already enabled MLflow export.
**Watch out for:** Redact secrets and private data before export, but do not discard technical detail needed to diagnose failures. Confirm what is actually recorded and accessible; a successful job status or a closed error code alone is not sufficient evidence.
