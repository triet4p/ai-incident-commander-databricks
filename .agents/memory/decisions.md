# Quyết định kiến trúc

## [2026-12-01] Ưu tiên LLM được host bên ngoài

**Decision:** Ưu tiên LLM do nhà cung cấp bên ngoài host, với cấu hình model/provider tách khỏi logic agent; chưa chọn provider, model hay đường gọi cụ thể.
**Alternatives considered:** Dùng model do Databricks phục vụ làm đường chạy chính; gọi provider bên ngoài trực tiếp; hoặc gọi qua Databricks Model Serving như mô hình adapter trong repo ecommerce cũ.
**Reason:** Giảm phụ thuộc vào danh sách model và quota inference của Databricks, đồng thời giữ tính linh hoạt để học và so sánh.
**Consequences:** Phải kiểm tra outbound của Free Edition, quyền, secrets, quota và khả năng tool calling/streaming của phương án được chọn; vẫn phụ thuộc vào provider. Databricks Model Serving vẫn là một chủ đề cần học riêng cho chứng chỉ.

## [2026-12-01] Xây baseline single-agent trước multi-agent

**Decision:** Bắt đầu bằng baseline single-agent và bổ sung multi-agent ở milestone sau để có thể so sánh.
**Alternatives considered:** Xây hệ multi-agent ngay từ đầu hoặc chỉ dùng single-agent.
**Reason:** Multi-agent là một domain của Context Engineer, nhưng cần baseline để đánh giá lợi ích, chi phí và ảnh hưởng của việc truyền context thay vì mặc định kiến trúc phức tạp hơn là tốt hơn.
**Consequences:** Phải giữ được kịch bản đánh giá có thể so sánh giữa các cấu hình; số lượng, vai trò và cơ chế orchestration của agents được quyết định sau.

## [2026-12-01] Dùng catalog dự án với ba schema medallion

**Decision:** Dùng catalog `ai_incident_commander` và các schema `bronze_layer`, `silver_layer`, `gold_layer` cho dữ liệu medallion của dự án.
**Alternatives considered:** Dùng schema `default` hoặc tạo namespace khác thay cho ba lớp đã thống nhất.
**Reason:** Người dùng đã xác định cấu trúc catalog trong workspace để học và tổ chức dữ liệu nhất quán xuyên suốt dự án.
**Consequences:** Kế hoạch và triển khai phải tuân thủ đúng namespace; kiểm tra quyền và sự tồn tại trước khi ghi, không tự đổi catalog/schema khi gặp lỗi. Ảnh người dùng cung cấp thể hiện các schema; quyền thực tế vẫn cần xác minh khi triển khai.

## [2026-12-01] Chạy pipeline dữ liệu bằng SQL tuần tự trên warehouse đã kiểm

**Decision:** Dùng luồng chạy do người học khởi chạy gồm các module SQL có phiên bản, thực thi tuần tự qua SQL Warehouse được chọn rõ ràng; chưa chọn Job/Workflow, Volumes hay nơi lưu corpus thay thế.
**Alternatives considered:** Notebook hoặc Job/Workflow/DAB; UC Volume làm kho file corpus; bảng UC làm corpus nếu Volume không dùng được.
**Reason:** T01 đã chứng minh một identity tạo, ghi và đọc bảng Delta thử nghiệm trong cả ba schema bằng SQL Statement Execution; danh sách grants không cho biết grant provenance/least privilege, Volumes chưa được liệt kê hay probe file, và identity/compute cho notebook hoặc Job chưa được thử. SQL là đường ghi bảng duy nhất có bằng chứng hành vi hiện tại; không suy rộng quyền chưa kiểm.
**Consequences:** Các lớp dữ liệu được triển khai thành các bước SQL tách theo trách nhiệm và người học chạy theo thứ tự, không dựa vào schema mặc định. T10 có thể bọc cùng trình tự sau khi kiểm compute/quota và quyền thực tế; phải thử SQL Editor riêng. Chỉ dùng Volume sau probe native; chỉ dùng phương án corpus dạng bảng sau phê duyệt riêng. Không tuyên bố đã triển khai hoặc chạy pipeline.

## [2026-12-02] Run guarded Bronze SQL through the Databricks CLI

**Decision:** Keep fixture generation offline and execute Bronze statements through the authenticated Databricks CLI's stable SQL Statements API v1 on an explicitly selected warehouse.
**Alternatives considered:** Direct SQL Editor execution without a reusable guard; adding the Databricks SDK as a project dependency; using the preview v2 API, which does not support the selected warehouse type.
**Reason:** The CLI is already a documented project prerequisite and owns profile authentication; the v1 endpoint already has behavioral evidence on the selected warehouse, so the code can validate exact namespace/object ownership without handling credentials.
**Consequences:** Guarded Bronze writes require the named CLI profile and warehouse ID; both tables must carry the pipeline comment marker and match the contract schema before writes. Generated SQL remains an offline preview and does not bypass the guard.

## [2026-12-02] Keep Silver rules separate from SQL persistence

**Decision:** Keep contract parsing, dedupe, reference checks, and quarantine planning in a deterministic normalizer behind a store protocol; isolate Databricks object guards and persistence in the SQL adapter.
**Alternatives considered:** Combine business rules and SQL execution in one Databricks-only module.
**Reason:** Silver rules need local, repeatable coverage for malformed, conflicting, late, and reference-invalid data, while workspace writes must remain explicitly scoped, schema-guarded, and retry-safe.
**Consequences:** Add Silver business behavior to the pure contracts/normalizer/reference modules and route workspace effects through the guarded adapter; retain the same tests against the in-memory store.

## [2026-12-02] Chuyển transform sang Databricks notebook

**Decision:** Viết các bước biến đổi dữ liệu dưới dạng Databricks notebook, đồng bộ và ưu tiên chạy notebook trên workspace; duy trì `requirements.txt` cho compute.
**Alternatives considered:** Tiếp tục chạy pipeline SQL-first từ máy local qua SQL Statements API trên warehouse như quyết định trước.
**Reason:** Người dùng muốn thực hành triển khai và chạy pipeline theo trải nghiệm Databricks notebook phục vụ học chứng chỉ; dữ liệu giả lập vẫn có thể sinh local trước khi đưa lên Volume.
**Consequences:** Thay thế quyết định SQL-first làm đường chạy transform chính; cần xác minh notebook compute, quyền, phụ thuộc và thực thi thực tế riêng. SQL Warehouse và kết quả pipeline trước không chứng minh notebook chạy được; tiếp tục giữ namespace, lineage và an toàn dữ liệu.

## [2026-12-02] Derive notebook pipeline progress from durable stage outputs

**Decision:** The notebook entry point (`notebooks/pipeline_run.py`) decides which stages have finished by reading durable project outputs — Bronze/Silver status in `bronze_layer.ingest_batch`, the Gold incident snapshot, and the corpus manifest plus content-addressed files — instead of a local status file; the superseded `run-pipeline` CLI orchestration was removed.
**Alternatives considered:** Wrap the old local JSON status-file resume path for the notebook; store progress in a new pipeline-run table; always rerun all four notebooks and rely on idempotence.
**Reason:** Each stage already writes verified immutable outputs, so a rerun can tell a truly finished stage from an exit message or a lost caller without adding another table or ownership surface. A local status file cannot be the source of truth inside workspace notebooks, and blindly rerunning completed stages violates the not-rewriting-successful-stage requirement while hiding Gold snapshot conflicts.
**Consequences:** Resume and `COMPLETE` decisions depend on read-back queries and file hashes, so the orchestrator performs extra reads; changing the batch, cutoff, window or manifest version defines a different progress scope. Do not add a second status store or reintroduce CLI pipeline orchestration without revisiting this decision; stage guards and immutable snapshots still own all writes.

## [2026-12-02] Rebuild publishable snapshot from remote base

**Decision:** Build the publishable project snapshot from a verified remote base in an isolated candidate, keeping the local-only branch history and all evaluator case data outside the outgoing history.
**Alternatives considered:** Push the current local branch, delete evaluator datasets only from the final tree, or cherry-pick the local history wholesale.
**Reason:** Local-only history contains evaluator case data, and deleting files only from the final tree would still transfer data-bearing ancestors. Keeping data and code distinct avoids leaking actual cases without discarding useful validation capability.
**Consequences:** Preserve the original history and local edits in the private backup, reconstruct the project snapshot from a base without data-bearing ancestry, and exclude all actual case datasets from every candidate commit. Evaluator validation code, documentation, and synthetic inline tests may remain when they contain no actual case data.

## [2026-12-02] Keep actual datasets outside Git history

**Decision:** Store every generated dataset and all public/private case documents under the ignored project-root `data/` directory; retain evaluator validation code, CLI support, documentation, and synthetic inline tests as source.
**Alternatives considered:** Track sanitized public case JSON, keep generated output in `.tmp/`, remove evaluator code with its data, or delete data only from the final candidate tree.
**Reason:** Public and private case documents and generated incident/corpus outputs are actual datasets, not source examples. Ignoring only the live data directory is insufficient if its content remains in tracked files or outgoing history.
**Consequences:** Move existing data into `data/` without changing contents, guard the path with Git ignore rules, direct generation and evaluation instructions there, and build the outgoing candidate from a verified base that predates data-bearing commits. Keep source code and deterministic synthetic test fixtures publishable; preserve the original backup locally under ignored `.tmp/`.

## [2026-12-05] Pin the retrieval snapshot and evidence keys before tuning

**Decision:** Retrieval runs pin an explicit `(batch_id, manifest_version)` snapshot plus a `snapshot_sha256` over canonical manifest rows, and identify evidence with content-addressed document/chunk/span keys defined before any baseline, chunking, filter, or ranking experiment; the comparison manifest and metric definitions are frozen first.
**Alternatives considered:** Treat "the current Volume/table contents" as the corpus; derive evidence identity from hit order or chunk row insertion; tune chunking and metrics together and reconstruct the reference later.
**Reason:** The lab must show whether a change in granularity, filter, or ranking caused a difference, and whether a hit really maps to the permitted bytes at a cutoff. Without a pinned snapshot and content-addressed keys, reruns and engine comparisons silently mix revisions, duplicate overlap, or mistake a corpus change for a retrieval improvement.
**Consequences:** Snapshot drift is an error, each run records its fingerprint and config hashes, and overlapping/conflicting revisions are surfaced as partial or unscorable instead of being resolved by recency. Any new tuning needs a new comparison record; old snapshots and old comparison records are never edited.

## [2026-12-05] Keep the neutral retrieval comparison independent of native AI Search

**Decision:** Baseline, chunking, filtering, local ranking, and retrieval-only scoring proceed on the S02 allowlisted corpus without requiring an AI Search endpoint or index; a native adapter is conditional and may only be claimed after an authorized version-locked sync and query.
**Alternatives considered:** Block the sprint on native availability; treat an observed online endpoint/index from another project as reusable; choose a fallback backend or create an index without an explicit resource authorization.
**Reason:** Preflight showed no project-owned AI Search index and left quota, runtime identity, and native create/sync/query unverified. The neutral comparison still teaches provenance, as-of selection, and evaluation without crossing an unapproved write or claiming platform capability.
**Consequences:** Local results never verify AI Search, and a blocked native branch is reported as a gap with the required permissions/resources. Index creation or sync needs separate authorization and must follow the same snapshot/provenance contract; foreign indexes stay untouched.

## [2026-12-07] T16 iteration fast loop: reviewed fix, self-commit, self-sync

**Decision:** For S04-T16 only, when the live acceptance run exposes a defect, the assigned worker may fix it, obtain the assigned independent review PASS, then commit its reviewed scope, push, and update the Databricks Git folder itself, without a separate Bronze exact-snapshot checkpoint agent or a separate sync task.
**Alternatives considered:** Repeat the full T12 fix → review → checkpoint → T13 sync → rerun chain for every T16 defect; stop and escalate each finding to the owner.
**Reason:** The remaining T16 work is a small, bounded acceptance loop whose evidence is the live rerun; serializing the checkpoint/sync agents per iteration adds latency without adding a distinct reviewer.
**Consequences:** The fast loop applies only to T16 iterations and does not change the Full-route rule for other tasks; the worker still freezes the candidate before review, commits only reviewed files, never force-pushes, keeps `data/` and private files out of Git, and must record the commit SHA plus three-place ref equality in its evidence.

## [2026-12-07] S04 A7 media requirement is vacuous when no UI step is performed

**Decision:** Sprint 4 acceptance does not require screenshots or recordings, because every step (Git sync, notebook runs, trace reopening) was executed through CLI/API. The guide must state explicitly that no UI step was performed, and include instructions for a learner who chooses the UI path (which screens to capture and what must never be captured).
**Alternatives considered:** Run artificial UI walks only to produce media; waive A7 entirely without documenting the gap; leave the gate FAIL until the owner decides.
**Reason:** The project rule requires recording media for UI steps actually taken, not for steps avoided; fabricating or staging screenshots would misrepresent what was verified.
**Consequences:** T18 closes with the media element explicitly vacuous; any future sprint step done through the UI must still capture ordered, redacted media, and UI still never substitutes for trace/runtime/API evidence.

## [2026-12-10] Insert a data-expansion sprint before Genie and renumber later sprints

**Decision:** Add **S05 — Mở rộng dữ liệu có cấu trúc và phi cấu trúc** (plan: `docs/sprint-plans/sprint-5.md`) immediately after S04, and shift the previous S05–S11 to S06–S12 (Genie → S06, Lakebase → S07, compaction → S08, MCP → S09, multi-agent → S10, evaluation → S11, deployment → S12). Later work keeps referring to milestones by name, not number.
**Alternatives considered:** Keep the fixture as-is and rely on documentation to admit retrieval comparisons are meaningless; expand data lazily inside each later sprint; keep old numbering and add a "S4.5".
**Reason:** The S02/S03 fixture (3 source documents, 5 versioned files, ~2–3 sentences per body) cannot support any measurable retrieval or context-budget comparison. Lazy expansion would let each sprint quietly assume data quality it never proved, and a "4.5" label breaks dependency references.
**Consequences:** S05 owns the data contract v2, the trap catalogue, the validators, the labelled question set, and the difficulty calibration; it does not change the agent, does not create an index, and does not grade answers. S06+ depend on it where they depend on data. Batch v1 stays readable; new data lands as a new `batch_id` and `manifest_version`.

## [2026-12-10] AI Search endpoint for this project is recreated empty

**Decision:** The old project endpoint was deleted by the owner. The project now targets endpoint `b004a9fc-51ff-4cfd-a6fa-e3b3b3f56812`, named `ai-incident-endpoints`, which currently has **no index**. S05 only surveys quota and embedding budget; it must not create an index, and no sprint may assume a native index exists until a retrieval sprint creates and verifies one.
**Alternatives considered:** Reuse an existing index; create the index during S05 to have it ready; keep `native_retrieval=false` undocumented.
**Reason:** Guard evidence (identity, sync markers, as-of safety) is the blocker, not endpoint existence; creating an index before the expanded snapshot exists would force a rebuild and mix two data generations.
**Consequences:** `native_retrieval` stays `false` with `NATIVE_DISABLED` until a gate proves readiness plus as-of filtering on the new snapshot. Evidence, docs, and plans must cite the new endpoint id; any stale reference to the deleted endpoint is wrong.

## [2026-12-10] Approved lexical calibration band for S05

**Decision:** S05 uses baseline lexical `k=3` on the dev split with **hit@3 ∈ [0.50, 0.85]** as its difficulty gate. Outside the band, the fix is to change the data (usually add distractor/ambiguity when too easy, add resolvable evidence when too hard), never to edit labels. Holdout opens only after freeze.
**Alternatives considered:** Leave the band open until measurement; use a wider band such as [0.30, 0.95]; gate on recall@3 instead of hit@3.
**Reason:** The owner approved this range so later retrieval work (hybrid/vector/rerank) has a measurable headroom: not saturating at 1.0 and not degenerate.
**Consequences:** T13c reports dev metrics against this band; a new batch or freeze ID requires re-measuring before holdout. The band is a calibration gate, not a quality claim about the agent, and it does not apply to structured-track or holdout results.

## [2026-12-11] Close S06 on the quota-blocked branch with owner approval

**Decision:** Close **S06 — Genie cho dữ liệu có cấu trúc** with live SQL (T04) and live Genie asking (T06) documented as quota-blocked, and record the reopen commands in `docs/sprint-6-reproduction.md` §7 instead of waiting for quota.
**Alternatives considered:** Hold S06 `[~]` blocked until a new UTC date resets the Free Edition daily quota, then run T04-A3/T06-full live; narrow the sprint scope to drop live evidence entirely.
**Reason:** The owner stated quota will not be available soon, and the blocked branches already passed evidence review (T04 c1r1, T06 c1r1 — quota proven same-day A1+A2, no live claimed, local parts complete), so waiting blocks S07+ for no evidence gain; dropping live would lose the committed reopen path.
**Consequences:** S06 counts as done with `SQL live` and `Genie UI asking` marked blocked in the guide; a future session runs the guide §7 reopen commands (T04-A3 live, T06-full asking) when quota returns, without replanning the sprint.

## [2026-12-12] Execution-runtime law: local tests mandatory, platform proof required for features

**Decision:** Evidence carries one of three mandatory labels — `local` (logic/contract only), `CLI-observed` (cloud state exists), `platform` (feature proven, Databricks compute only). A final feature is done only with `platform` evidence. Local results must never enter platform flows (prompts, trusted assets, Genie questions, agent handoffs) as "platform-observed". Recorded in `.agents/rules/execution-evidence.md` and repo `AGENTS.md`.
**Alternatives considered:** Ban all local execution (rejected: loses the deterministic filter net that caught real defects like the missing `document_key` and the `tiktoken` trap, and burns Free Edition quota on trivial iterations); accept CLI-observed as equivalent to platform (rejected: same cloud state, different compute/identity/credential chain).
**Reason:** S07 proved the distinction matters: all live gates passed via local drivers against real cloud state, yet notebook-runtime identity and the live dispatcher remain unverified. Owner ruled: final features must run on Databricks compute; local tests were never banned.
**Consequences:** Every task acceptance records `local` PASS and `platform` PASS separately (`chưa xác minh` + reopen condition when empty); review gates check the label, not just the numbers; S08+ plans carry the provenance boundary from the start.

## [2026-12-12] Close S08 on the blocked branch with owner approval

**Decision:** Close **S08 — Context compaction** with T07/platform (G0-platform/G2) unverified: local + CLI-observed PASS all gates (T02 c1r1, T04 c1r1, T05 c1r1+c1r3 ref-only, T06 c1r1, T08 c1r2+c2r1, T07 blocked-record c1r2), deep-review findings closed except declared platform gaps. Reopen path: guide `docs/sprint-8-reproduction.md` §8.3 (fresh checkpoint + notebook authorization).
**Alternatives considered:** Hold S08 `[~]` until notebook compute authorization; narrow scope to drop platform evidence entirely.
**Reason:** Owner approved blocked-branch close; local evidence fully reviewed (including a caught false-positive fixed in round 3), platform gaps have concrete reopen conditions, and holding blocks S09+.
**Consequences:** S08 counts as done without platform claims; S09+ inherit the compaction contract (T02 spec) local-only until T07 reopens; a future session runs guide §8.3 platform cohort without replanning.

## [2026-12-12] No local data, all execution on Databricks

**Decision:** No local data, ever. All data (fixtures, corpus, checkpoints, traces, evidence sources) lives on Databricks (UC Volumes / Lakebase / Workspace); all working code runs on Databricks compute. Local runs only quick script smoke tests (syntax/imports/pure logic with minimal inline values) — no reading fixtures from local disk, no generating evidence locally. Recorded in `.agents/rules/execution-evidence.md` (item 2) and repo `AGENTS.md`.
**Alternatives considered:** Keep local harnesses as the determinism net (rejected by owner: learning Databricks requires the real thing; local runs proved logic but never proved platform behavior).
**Reason:** Owner ruling: features must run on platform to mean anything; S01–S08 proved artifacts and logic, but everything was orchestrated from the dev machine with no living system on Databricks.
**Consequences:** Existing local fixtures/corpus must migrate to UC Volumes/Lakebase; harnesses become Databricks jobs/notebooks; local runs are smoke-only. Evidence generated on compute, synced back as records. Migration scope to be planned (S09 or dedicated migration).

## [2026-12-12] Close S08 with platform evidence, deferred items to advisor

**Decision:** Close **S08 — Context compaction** on owner order with platform evidence: T07 cohort (2 serverless jobs SUCCESS, oracle 43/43), T05 ref-verify (2 jobs, scorer 28/28), model trace (1 inference on pinned COMPACT input, usage 573/64/637) — all review-PASS. Explicitly NOT verified: T08 guide c2 content (written, review stopped), data-move-01 migration review (stopped, no verdict, local `data/` intact), model answer quality, S04 citation issuance, post-TTL behavior. Deferred to advisor discussion, not silently dropped.
**Alternatives considered:** Hold S08 open until guide-c2 review + migration review PASS (rejected by owner: close now, discuss with advisor, continue after).
**Reason:** Core platform proof is review-complete; remaining items are recorded with reopen paths instead of blocking the sprint.
**Consequences:** S08 counts as done at platform level for cohort/ref-verify/single-trace; guide c2 and migration resume on advisor outcome without replanning the sprint body.

## [2026-12-12] Data must follow the real flow

**Decision:** Only the initial raw data is synthetic. Everything downstream is derived by running the real pipeline in causal order: chat data exists only after chatting, session data only from gold tables with traceability back. No standing mid-pipeline fixtures — no checked-in result files, no hand-written intermediate data feeding later steps. Fixtures exist only as raw-seeds + generator code executed on platform. Recorded in `.agents/rules/execution-evidence.md` (item 3).
**Alternatives considered:** Keep curated fixtures per sprint (rejected by owner: fixtures bypass the pipeline and can't prove the flow works).
**Reason:** Learning Databricks means proving the real data flow end to end; a fixture at layer N asserts what the pipeline should produce instead of running it.
**Consequences:** No legacy: checked-in fixture-result files (S03/S05/S07/S08 cohort files) are trash — delete, don't keep. Any rerun regenerates from raw seeds on Databricks. Reviewed logic stays in specs/guides, not in data files.

## [2026-12-12] Replay S01–S08 from raw before adding features

**Decision:** Make S09 the Databricks-first replay gate for S01–S08: execute versioned source from the Databricks Git folder and recreate the project’s synthetic data from raw on Databricks.
**Alternatives considered:** Finish file migration alone or start MCP using the existing mix of local, CLI-observed and platform evidence.
**Reason:** Owner requires a living, reproducible system on Databricks; relocating files or rerunning selected demos cannot prove causal lineage or that each target runtime can perform the work.
**Consequences:** Historical evidence and closures keep their original scope. S09 needs new platform evidence and retires the incompatible run paths. MCP, multi-agent, evaluation and deployment move to S10, S11, S12 and S13 respectively; they consume only capabilities verified for their target runtimes.

## [2026-12-12] Enforce Databricks-first beyond the replay sprint

**Decision:** Apply the [execution and evidence rules](../rules/execution-evidence.md) to all future work: keep project data on Databricks, run versioned code from its Git folder, and accept only target-runtime evidence for features.
**Alternatives considered:** Leave the requirements in the S09 plan; treat ignored `data/` or old upload scripts as supported fallbacks.
**Reason:** Earlier project rules, README and operational guides still told agents to generate or score data locally. A sprint plan alone does not override those instructions at their entry points.
**Consequences:** This supersedes earlier entries that allow local project data, offline fixture generation, detached source uploads or local scoring. Those entries remain for history. A guide describing a retired route is not authority to execute it.
