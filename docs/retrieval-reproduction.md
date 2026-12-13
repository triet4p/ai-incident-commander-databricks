# Tái tạo retrieval và AI Search native trên workspace đã ủy quyền

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Tái dùng assertion và quy tắc as-of, không tái dùng export local, file query/scorer local hoặc số đo cũ. Replay truy hồi và chấm trên Databricks theo [luật hiện hành](../.agents/rules/execution-evidence.md) và [chốt baseline S09](../artifacts/sprint-9/t13-close/closeout.md) (ma trận gate + lệnh mở lại từng nhánh).

> **Trạng thái tài liệu:** hướng dẫn permanent cho Sprint 3. Evidence UI T14 đã PASS; media chỉ tồn tại local dưới `artifacts/` bị Git ignore, không được nhúng vào Git hay đồng bộ lên workspace. Tài liệu **không** có ảnh/video public hay kết quả UI suy diễn. Các ref/SHA/quota bên dưới là hồ sơ đã quan sát tại thời điểm T11–T13, không phải cam kết cho lần chạy của người học.
>
> **Quy ước đọc:** **Đã quan sát** = có hồ sơ runtime/API/sync tương ứng, được phép mô tả như bằng chứng. **Hướng dẫn** = trình tự người học tự làm lại, chưa được chạy lại trong T15. **Chưa có** = phần chưa kiểm chứng; giữ chỗ, không chèn nội dung suy diễn.

Hướng dẫn này nối tiếp [hợp đồng chứng cứ](retrieval-evidence-contract.md), [hướng dẫn notebook](notebook-pipeline.md), [runbook đồng bộ Git](git-sync-runbook.md), [hướng dẫn nguồn Delta](retrieval-delta-source.md) và [hướng dẫn chấm retrieval](retrieval-scoring.md). Nó là chỉ dẫn tự tái tạo, không thay thế hồ sơ chạy, không nâng retrieved text thành chỉ dẫn hay quyền truy cập.

## 1. Nguồn bằng chứng và ranh giới

| Nguồn | Nội dung được dùng |
| --- | --- |
| [T11 sync](../artifacts/sprint-3/s03-t11/summary.md) | Đối chiếu local → GitHub → Databricks Git folder; allowlist 65 file runtime; ranh giới `data/`; tách scorer khỏi notebook. |
| [T12 runtime](../artifacts/sprint-3/s03-t12/summary.md) và [review PASS](../artifacts/sprint-3/s03-t12/review.md) | Chạy/rerun notebook từ Git folder, cài `requirements.txt`, snapshot/query identity, native table → index → query, filter đối chứng, giới hạn observability. |
| [T12 path-fix sync](../artifacts/sprint-3/s03-t12/path-fix-sync.md), [notebook-fix sync](../artifacts/sprint-3/s03-t12/notebook-fix-sync.md) | Hai SHA trung gian và lỗi đã sửa: cell header, `project_src_path`. |
| [T12 gap-closure](../artifacts/sprint-3/s03-t12/gap-closure.md) và [review PASS](../artifacts/sprint-3/s03-t12/gap-review.md) | Live lineage Gold → Silver → Bronze → Volume bytes; raw REST TRIGGERED version marker, snapshot/config từ hàng index; bốn dry-run guard READY/fail-closed. Chỉ xác nhận các run đã ghi nhận. |
| [T13 scoring](../artifacts/sprint-3/s03-t13/summary.md) và [review PASS](../artifacts/sprint-3/s03-t13/review.md) | Chấm local từ export body-free; đối chiếu baseline/chunk/filter/ranking/native; phần native không chấm do thiếu cutoff; chỉ tổng hợp ở artifact riêng. |
| [T14 UI evidence](../artifacts/sprint-3/s03-t14/summary.md), [handoff attempt 2](../artifacts/sprint-3/s03-t14/handoff-attempt-2.md), [media manifest](../artifacts/sprint-3/s03-t14/media/manifest.json) | UI flow đã review PASS; 23 ảnh đã rà và manifest chỉ tồn tại local/ignored. Xem §5 để biết thứ tự xem và các giới hạn. |
| [Git sync runbook](git-sync-runbook.md), [notebook runbook](notebook-pipeline.md) | Lệnh/guard đồng bộ và cách cài dependency trong Environment pane. |
| [Evidence contract](retrieval-evidence-contract.md), [scoring guide](retrieval-scoring.md), [delta-source guide](retrieval-delta-source.md) | Hợp đồng dữ liệu, ranh giới S04/S11, invariant chunk/span/filter và scorer local-only. |

Hồ sơ `artifacts/` và dữ liệu `data/` đều bị Git ignore. Tài liệu này chỉ chứa cấu hình, định danh và giới hạn đã rà; không chứa body corpus, nhãn đánh giá, raw result hay điểm gắn với case riêng.

## 2. Trình tự tự tái tạo

### 2.1 Quyền, chi phí và quota — đọc trước khi chạy

**Đã quan sát (T01/T12):**

- Catalog `ai_incident_commander` và các schema `bronze_layer`, `silver_layer`, `gold_layer` tồn tại; Volume `ai_incident_commander.bronze_layer.incident_corpus` và bảng manifest `ai_incident_commander.gold_layer.retrieval_document_manifest` thuộc identity dự án. T01 chỉ đọc metadata; T12 mới thực hiện ghi có ủy quyền vào bảng `gold_layer` của dự án.
- Notebook chạy trên Serverless environment version `3`. Phiên sạch với `-r <git-folder>/requirements.txt` trả Python `3.12.3`, pydantic `2.14.4`, `import_ok=true`, `GeneratorConfig` import được. Đây là bằng chứng cài/import trong phiên đó, không phải bảo chứng mọi phiên sau này.
- T01 thấy hai endpoint `ONLINE`/`STANDARD` (`vs_endpoint_1` và một endpoint khác), mỗi endpoint có một index thuộc catalog **không phải** dự án; endpoint có ACL `CAN_MANAGE` cho identity hiện tại. ACL/ONLINE **không** chứng minh còn slot tạo index hay quyền query.
- Free Edition có giới hạn công bố là một endpoint/một search unit và không Direct Vector Access; workspace lại đã có hai endpoint. API read-only không trả search-unit còn lại, nên **quota còn lại là không xác định**, không được suy từ trạng thái `ONLINE`.
- T12 đã dùng endpoint dùng chung `vs_endpoint_1` cho index **do dự án sở hữu**; không tạo endpoint mới, không xóa/sửa index ngoài dự án (`workspace.gold_layer.docs_chunked_index` vẫn `ONLINE`, 48 row).

**Hướng dẫn / điều dừng:**

1. Trước khi ghi hoặc query native, xác định bằng được ủy quyền: identity chạy notebook, tên catalog/schema/table/index đích, tên endpoint, embedding endpoint, trần chi phí/quota, owner và lifecycle dọn dẹp. Không dùng endpoint/index ngoài dự án làm đích.
2. Chạy `dry_run=true`, `authorize_write=false` của `notebooks/retrieval_delta_source.py` trước; chỉ đổi hai switch khi bảng đích thuộc `ai_incident_commander.gold_layer.retrieval_chunks_*` và có quyền ghi rõ.
3. Nếu không xác nhận được quota hoặc quyền, **dừng ở phần local/notebook** và ghi blocker; không thử tạo endpoint, không query "best effort", không chuyển sang SQL Warehouse để giả làm bằng chứng native.

### 2.2 Chọn snapshot S02

**Đã quan sát trong mọi retrieval run của T12** — đây là ví dụ có hồ sơ, không phải snapshot mặc định của dự án:

| Tham số | Giá trị đã dùng |
| --- | --- |
| `batch_id` | `batch-e80dd273a4ae9299ff6c74f1` |
| `manifest_version` | `strict-resume-proof-v1` |
| `as_of_utc` | `2030-04-15T14:20:00Z` |
| `validity_policy` | `CURRENT_AT_AS_OF` |
| `k` | `3` |
| `strategy`, `max_bytes`, `overlap_bytes` | `section`, `600`, `0` |
| `project_src_path` | `<git-folder>/src` trong workspace đã đồng bộ |
| `snapshot_sha256` | `ebfe4d70f2a72e11fe1cac0161f1156f5076b66061f908ce0501674d6e0f71f2` |
| `unit_config_sha256` | `0e00c02d59975ecab63e4de04e061cb15c9dc4a41b0de0e45e56f29f6677ac1b` |
| `metadata_sha256` | `70ca4c863b1f0f9c6fd7335998ecb06f9d8875996acc5db1e7c9f772cb9e8740` |

Tín hiệu thành công đã thấy: 5 tài liệu `VERIFIED`, 0 unverified, 0 merged replay, cùng năm `document_key` ở mọi rerun; 5 unit và 5 record metadata khớp hash/index. Không chọn "bản mới nhất"; khai báo tường minh `batch_id`/`manifest_version` và pin fingerprint để gặp `SNAPSHOT_DRIFT` thì dừng thay vì âm thầm đổi nguồn.

**Hướng dẫn:** chạy `notebooks/retrieval_snapshot.py` trước, đọc output body-free, rồi mới dùng cùng bộ giá trị cho baseline, chunking, metadata, filters, ranking và delta source. Snapshot `PARTIAL` hoặc URI/kind ngoài allowlist phải dừng; không lấy body từ Silver thay cho file Volume.

### 2.3 Đồng bộ code

**Đã quan sát:** sau hai bản sửa được sync, local `HEAD`, GitHub `refs/heads/main` và Databricks Git folder `head_commit_id` cùng là `ff34431fe2d9bcd78fc296390dc69892fc88556cb8fce30b6221d338c15d7944`; push fast-forward, repo update không dùng force/discard, pre/post probe đều sạch. T11 ở SHA trước đó `e1dbceb…` đối chiếu 115/115 tracked path và 65/65 file allowlist byte-identical; `git ls-files data/` rỗng. Đây là kết quả tại thời điểm đó, không phải cam kết ref hiện tại.

**Hướng dẫn** (theo [git-sync-runbook](git-sync-runbook.md), chạy từ gốc repo trong PowerShell; thay placeholder bằng giá trị đã duyệt):

```powershell
$expectedSha = "<approved-full-commit-sha>"
$expectedBranch = "main"

if ((git rev-parse --show-toplevel).Trim() -ne (Get-Location).Path) { throw "Not at repository root" }
if ((git branch --show-current).Trim() -ne $expectedBranch) { throw "Unexpected branch" }
if ((git rev-parse HEAD).Trim() -ne $expectedSha) { throw "HEAD is not the approved snapshot" }
git status --porcelain=v2 --branch --untracked-files=all
git remote get-url origin
git fetch origin
git ls-remote origin refs/heads/main
git rev-list --left-right --count origin/main...HEAD
```

Chỉ push fast-forward khi `behind = 0`, merge-base đúng SHA remote và outgoing commits đã duyệt. Cập nhật Git folder bằng:

```powershell
databricks repos update <repo-id> --branch main --profile <approved-profile>
databricks repos get <repo-id> --profile <approved-profile> --output json
```

Dừng nếu branch/HEAD lệch, folder dirty, divergence, hoặc lịch sử/commit sắp truyền chứa `data/`, `.env`, nhãn/rubric riêng, secrets. Không dùng `reset`, `clean`, `stash`, force hay xây lại Git folder để vượt qua trạng thái không rõ. Tín hiệu thành công: ba ref cùng SHA, status sạch, notebook được nhận dạng là notebook, hash allowlist khớp (gồm `requirements.txt`).

### 2.4 Cài dependency trong notebook

**Đã quan sát:** T12 dùng env Serverless version `3` với dependency `-r /Workspace/Users/<user>/<repo-folder>/requirements.txt`; probe tạm thời trả kết quả nêu ở §2.1 rồi bị xóa. `requirements.txt` hiện chỉ khai báo `pydantic>=2.11,<3`; Spark/PySpark và `dbutils` do runtime cung cấp.

**Hướng dẫn** (theo [notebook runbook §0](notebook-pipeline.md#0-cài-dependency-trên-notebook-compute)):

1. Mở notebook từ Git folder đã đồng bộ, dùng Serverless compute tiêu chuẩn.
2. Trong Environment pane → Dependencies, thêm `-r /Workspace/Users/<user>/<repo-folder>/requirements.txt`, chọn Apply rồi chạy lại cell từ đầu trong Python process mới.
3. Sau cell bootstrap thêm `<git-folder>/src` vào `sys.path`, kiểm tra:

```python
import pydantic
from synthetic_incidents.config import GeneratorConfig

print(f"pydantic={pydantic.__version__}")
print(f"project import={GeneratorConfig.__name__}")
```

Không coi cài local, `%pip` trong cell hay môi trường chia sẻ khác là bằng chứng cho bước này; không thêm `pyspark` vào `requirements.txt`.

**Xử lý lỗi đã thấy:**

- `ModuleNotFoundError: No module named 'synthetic_incidents'` ở lần filters trên `a9893fe…`; bản `ff34431…` sửa notebook filters/ranking để tôn trọng widget `project_src_path` và rerun `SUCCESS`. Nếu gặp lại, kiểm tra path widget và SHA, không bỏ qua lỗi.
- Sáu notebook retrieval từng có comment ở trên marker `# Databricks notebook source`, làm cell đầu export sai dạng; bản `a9893fe…` đưa comment xuống dưới marker. T12 kiểm lại cell type trước khi chạy; nếu notebook mở ra không có markdown cell đầu, dừng đối chiếu SHA thay vì chạy tiếp.

### 2.5 Chạy baseline và các biến thể từ notebook

**Đã quan sát:** T12 chạy các serverless job thật từ Git folder ở SHA `ff34431…`: baseline 3 lần (hai SHA), chunking 2, metadata 2, filters 2 (một lần lỗi tại `a9893fe…`, một lần thành công sau fix), ranking 1, delta-source dry run 1 và write 1, cộng một probe dependency. Cả bảy notebook retrieval được kiểm cell type; riêng `retrieval_snapshot.py` không có run riêng trong bảng bằng chứng T12.

| Notebook Git folder | Concern sở hữu | Tín hiệu đã quan sát |
| --- | --- | --- |
| `notebooks/retrieval_snapshot.py` | Đọc allowlist S02, kind/URI/hash/fingerprint | Cell type được kiểm; output fingerprint dùng chung ở các run khác. Không có run riêng được liệt kê. |
| `notebooks/retrieval_baseline.py` | Baseline DOCUMENT, tie-break, `k`, trạng thái rỗng | 3 run `SUCCESS`, fingerprint bằng nhau, normalized output bằng nhau sau bỏ `run_id`/`created_at_utc`. |
| `notebooks/retrieval_chunking.py` | Đoạn byte span, `unit_id`, `unit_config_sha256` | 2 run `SUCCESS`, 5 unit, ID/hash ổn định; chỉ timestamp khác nhau. |
| `notebooks/retrieval_metadata.py` | Chiếu service/kind/topic/version/provenance | 2 run `SUCCESS`, `metadata_sha256` như §2.2, `rank_effect=NONE`. |
| `notebooks/retrieval_filters.py` | Lọc scope/as-of trước ranking | Run cuối `SUCCESS`: scope-service `HIT→EMPTY` (over-filter), scope-kind vẫn `HIT`, scope-unassigned `EMPTY`; `native_capability_claim=NOT_VERIFIED`. |
| `notebooks/retrieval_ranking.py` | Tách rerank khỏi candidate generation | 3 ca control/rerank `HIT`, `candidate_generation=UNCHANGED`, `order_changed=false`; không phải bằng chứng rerank luôn đổi thứ tự. |
| `notebooks/retrieval_delta_source.py` | Bảng Delta nguồn, CDF, guard version | Dry run `CREATE` với `rows_sha256=31da2792…43b7`; write `WRITTEN`, 5 row, version 1, CDF bật. |

**Hướng dẫn:** dùng chung tham số §2.2 cho mỗi notebook, đọc output dạng body-free, so sánh fingerprint/config/hash và normalized output giữa các rerun. Ghi UTC, SHA, run ID, trạng thái job và lý do khác biệt (nếu có) vào hồ sơ riêng; không chép body corpus hay nhãn vào artifact chia sẻ.

### 2.6 Sync/query native — chỉ phần đã kiểm và được phép

**Đã quan sát tại T12, trên tài nguyên do dự án sở hữu:**

- Nguồn `ai_incident_commander.gold_layer.retrieval_chunks_native_v1`: Delta MANAGED, 5 row, version 1, `delta.enableChangeDataFeed=true`, row tracking bật, `rows_sha256` khớp dry-run; 30 cột allowlist.
- Index `ai_incident_commander.gold_layer.retrieval_chunks_native_v1_index`: `DELTA_SYNC`, subtype `HYBRID`, endpoint `vs_endpoint_1`, primary key `unit_id`, embedding source `chunk_text` qua `databricks-gte-large-en`, pipeline `TRIGGERED` id `9df6511b-a6d7-4fc1-8f9c-dca9e7d91470`; trạng thái `ONLINE_NO_PENDING_UPDATE`, `ready=true`, `indexed_row_count=5`, latest update `COMPLETED` lúc `2026-12-05T09:26:15.729Z`. Raw REST GET trả `status.triggered_update_status.last_processed_commit_version=1` và timestamp commit tương ứng; typed CLI cùng thời điểm không trả block này. Đây là quan sát TRIGGERED của run này, không khái quát sang CONTINUOUS.
- Query thật qua `POST /api/2.0/vector-search/indexes/ai_incident_commander.gold_layer.retrieval_chunks_native_v1_index/query` với `query_text="checkout latency"`, `num_results=3`; repeat cho cùng unit ID theo cùng thứ tự. Filter equality đã thử: `service_id=checkout-api` (3), `document_kind=POSTMORTEM` (1), `document_version=1` (3), `document_version=2` (2), unit cụ thể (1), `service_id=no-such-service` (0), snapshot (5).
- Full-set identity: filter snapshot + `num_results=10` trả đúng 5 unit ID, chunk hash, snapshot/config hash như bước chunking/metadata. `snapshot_sha256` và `unit_config_sha256` là cột trên các **hàng index** được đối chiếu (5/5; filter đúng trả 5, sai trả 0), không phải trường metadata của index. Một dry-run với quan sát đầy đủ cho `READY`/`can_query=true`; chỉ xác nhận run này, không phải cam kết mọi lần chạy hay đồng bộ nguyên tử.

> **Cảnh báo as-of — bắt buộc đọc trước khi dùng native:** index là snapshot chứa cả hai revision đã hết hạn tại cutoff. T12 query `checkout latency` **không có predicate cutoff** và trả checkout v1 (đã expired) ở hạng 3; filter `document_version=1` trả tập bản cũ. Native API equality filter không có cột trạng thái `CURRENT`/`EXPIRED` và không tự áp `CURRENT_AT_AS_OF`. Người gọi phải tự lọc theo cutoff/version/service hoặc chỉ dùng kết quả native làm đối chiếu scope/version, **không** gọi đó là "chứng cứ hiện hành". Các cấu hình local của T13 lọc trước ranking; native thì không. `READY` ở trên là tín hiệu version/readiness, **không** giải quyết as-of; gap này chưa được đóng trong tài liệu này.

**Hướng dẫn / dừng:**

1. Chỉ lặp lại bước native khi có ủy quyền đúng endpoint/index/table, quota đã được chủ sở hữu xác nhận và code đã sync/checkpoint. Không tạo endpoint mới, không sửa/xóa index `workspace.gold_layer.docs_chunked_index`.
2. Chạy mục đích read-only trước: đọc source table/index spec/pipeline state; với index TRIGGERED lấy version từ raw REST `status.triggered_update_status.last_processed_commit_version`, lấy snapshot/config từ kết quả query các hàng index; đối chiếu 5 unit ID/hash và row count; sau đó mới query có filter as-of/version do người gọi áp.
3. Guard phải fail-closed: quan sát đầy đủ → `READY`; thiếu version → `SYNC_MARKER_MISSING`; version sai (`0` so với `1` của run này) → `INDEX_STALE`; truyền nguyên `detailed_state=ONLINE_NO_PENDING_UPDATE` thay vì map `ready=true` → `INDEX_NOT_READY`. Ghi rõ nguồn từng marker, không nói metadata index chứa hash, không hứa đồng bộ nguyên tử, không dùng SQL Warehouse thay API query và không dùng ảnh UI `ONLINE` thay bằng chứng query.

### 2.7 Truy nguồn hit

**Đã quan sát:** hit duy nhất được chấm là một revision hiện hành của runbook `checkout-api`, span byte `[0,283)`, URI content-addressed trong Volume, manifest `strict-resume-proof-v1` / batch `batch-e80dd…`. [T12 gap-closure](../artifacts/sprint-3/s03-t12/gap-closure.md) đã có một join live bốn lớp unit → Gold → Silver → Bronze trả đúng một hàng với mọi equality true, và hash file Volume 283 byte khớp `content_sha256` cùng `body_sha256` của Silver; chỉ xác nhận unit hiện hành này, không chứng minh revision thứ hai, chất lượng hay as-of.

**Hướng dẫn:** lần theo hit → `document_id`/`document_version` → URI manifest → record Silver → payload Bronze → file Volume, so hash từng khâu trước khi nói "đã truy ngược". Nếu bản của bạn thiếu một khâu, ghi mức đã chứng minh thay vì tuyên bố lineage live. Không sao chép body hay mapping riêng vào hồ sơ chia sẻ.

### 2.8 Rerun và chấm local

**Đã quan sát tại T13:**

- Export body-free và chấm chạy bằng lệnh dạng `PYTHONPATH=src uv run python data/private/retrieval/build_exports.py`, `PYTHONPATH=src uv run python -m synthetic_incidents score-retrieval …` (riêng baseline, riêng chunk), `PYTHONPATH=src uv run python data/private/retrieval/build_observations.py`. Các script ở `data/private/retrieval/` là tài sản riêng, không nằm trong Git; người học tự viết bản tương đương.
- Baseline và chunk mỗi bên có một ca có chứng cứ + hai ca no-answer cùng snapshot/cutoff/k. **Không sao chép số liệu tổng hợp vào Git**: mẫu một ca tiết lộ kết quả riêng; tổng hợp đã rà chỉ nằm trong [artifact T13](../artifacts/sprint-3/s03-t13/summary.md) bị ignore. Tài liệu này ghi phương pháp và giới hạn, không đưa ra so sánh chất lượng.
- Filter/ranking/native có record dạng compact nên được phân tích theo trạng thái/lý do, không đưa qua scorer; native không được chấm vì thiếu cutoff và khác engine.

**Hướng dẫn cho người học:**

1. Viết kỳ vọng riêng của bạn **trước khi xem kết quả**, lưu dưới `data/` ignored; không suy nhãn từ rank/score và không sao chép mapping riêng của T13.
2. Export body-free đúng cấu hình, chấm từng engine/unit/ranking riêng bằng CLI trong [scoring guide](retrieval-scoring.md); dùng `--evaluator` chỉ để kiểm provenance reference nếu có. Không chạy scorer trong notebook hay upload vào workspace.
3. Chỉ chia sẻ summary aggregate đã rà; giữ expected file, raw result và per-case score tại local. Phân biệt `EMPTY` đúng, filter-induced miss, wrong-version/stale và runtime error; không gộp chúng thành một nhãn "thất bại retrieval".
4. Nếu sample nhỏ, tài liệu một-section như corpus hiện tại, ranking một ứng viên hoặc native thiếu cutoff: ghi rõ giới hạn, không ngoại suy số liệu. Kỳ vọng T13 được viết sau khi có kết quả T12, nên đây không phải pre-registration; đọc artifact T13 để hiểu điều đã và chưa chứng minh.

## 3. Ai sở hữu concern nào

| Thành phần | Trách nhiệm | Không làm |
| --- | --- | --- |
| `src/synthetic_incidents/retrieval_snapshot*.py`, `notebooks/retrieval_snapshot.py` | Chọn manifest, verify bytes/allowlist/fingerprint. | Không lấy body thay từ Silver, không glob, không tự đổi snapshot. |
| `retrieval_baseline.py`, `retrieval_chunking.py`, `retrieval_metadata.py` | Baseline tài liệu, span/hash ổn định, chiếu metadata không đổi điểm. | Không gán nhãn, không trộn cấu hình giữa các run. |
| `retrieval_filters.py`, `retrieval_ranking.py` | Lọc scope/as-of trước ranking; tách pass rerank khỏi candidate generation. | Không nới scope tự động, không nhận native rerank khi chưa kiểm. |
| `retrieval_delta_*.py`, `retrieval_native_index.py`, `notebooks/retrieval_delta_source.py` | Bảng nguồn 30 cột, CDF, khóa `unit_id`, guard version/trạng thái trước query. | Không ghi schema ngoài dự án, không best-effort query, không đọc Volume thay index. |
| `retrieval_scoring.py`, `retrieval_expected.py`, `retrieval_export.py`, CLI | Chấm local, export body-free, summary aggregate. | Không import/chạy trong notebook, không đọc corpus/Volume, không tự tạo ground truth. |
| [Evidence contract](retrieval-evidence-contract.md) | Hợp đồng bàn giao cho S04 (đọc chứng cứ) và S11 (chấm độc lập). Retrieval chỉ nói có/không có unit trong scope. | Không viết agent prompt/tool/context cho S04; không benchmark/judge cho S11; retrieved text không được nâng thành instruction. |

Invariant/trade-off nên hiểu khi đọc notebook: một bảng nguồn chỉ chứa một snapshot + một `unit_config_sha256`; span là byte nửa mở trên bytes đã verify; metadata chiếu để lọc/truy nguồn chứ không cộng điểm; chunk vượt 100 KB/32764 byte embedding source bị dừng; rerun cùng cấu hình phải cho cùng ID/hash; as-of là trách nhiệm caller ở native. Các ý này đã có comment/docstring trong code; hướng dẫn này không sửa code.

## 4. Bàn giao và nhất quán tài liệu

- **S04:** dùng [retrieval evidence contract](retrieval-evidence-contract.md) làm giao diện đọc chứng cứ; status `HIT`/`EMPTY` ở grain retrieval **không** phải câu trả lời agent hay "đủ chứng cứ để kết luận".
- **S11:** dùng [scoring guide](retrieval-scoring.md) và hồ sơ [T13](../artifacts/sprint-3/s03-t13/summary.md) làm phương pháp chấm độc lập ở mức truy hồi; chưa có benchmark/judge đa sprint trong S03.
- **Đã đối chiếu:** [README](../README.md), [PLAN](PLAN.md), [sprint plan](sprint-plans/sprint-3.md), [git sync runbook](git-sync-runbook.md), [notebook runbook](notebook-pipeline.md), [delta-source guide](retrieval-delta-source.md), [scoring guide](retrieval-scoring.md), [evidence contract](retrieval-evidence-contract.md), [CHANGELOG](../CHANGELOG.md). Main sở hữu cập nhật trạng thái/outcome link trong plan; tài liệu này không sửa plan.

## 5. Phần UI — evidence T14

**Trạng thái:** Evidence UI T14 đã PASS; chi tiết review nằm trong record ignored, không copy vào hướng dẫn này. Tài liệu chỉ mô tả điều ảnh hỗ trợ và các giới hạn có ích khi tự tái tạo. UI evidence chứng minh thao tác giao diện, không thay runtime notebook/query của T12. Bằng chứng: [T14 summary](../artifacts/sprint-3/s03-t14/summary.md), [handoff attempt 2](../artifacts/sprint-3/s03-t14/handoff-attempt-2.md), [media manifest](../artifacts/sprint-3/s03-t14/media/manifest.json).

**Cách xem evidence theo thứ tự (chỉ trong workspace local):**

1. Mở [media manifest](../artifacts/sprint-3/s03-t14/media/manifest.json) trước: 23 hàng `01`–`23` gồm UTC, thao tác UI và số vùng đã redact. Đây là thứ tự duy nhất hợp lệ; không sắp xếp theo tên capture gốc trong cột `source_capture`.
2. Mở lần lượt 23 PNG trong cùng thư mục theo số `01`–`23`, đối chiếu từng ảnh với mô tả dưới đây. Không mở file `source_capture`: raw capture và script redact tạm thời đã bị xóa sau khi ảnh sạch được kiểm.
3. Chỉ dùng ảnh để thấy thao tác/provenance trên màn hình; mọi kết quả runtime/query vẫn đọc từ hồ sơ T12. Nếu reviewer yêu cầu sửa media, T14 sở hữu bản gốc và bản đã rà; không tự dựng lại ảnh.

| # | Ảnh đã rà | Điều evidence hỗ trợ |
| --- | --- | --- |
| 01 | `01-workspace-landing.png` | Workspace landing sau auto-login; không có ảnh login/MFA. |
| 02 | `02-workspace-browse.png` | Workspace browser, Git folder visible; vùng định danh đã che. |
| 03 | `03-git-folder.png` | Git folder `ai-incident-commander-databricks` mở với branch `main`. |
| 04 | `04-notebooks-folder.png` | Thư mục `notebooks/` trong Git folder liệt kê notebook truy hồi. |
| 05 | `05-notebook-opened-with-release-notes.png` | `retrieval_baseline` được mở; release-notes dialog xuất hiện. |
| 06 | `06-notebook-clean.png` | Đóng dialog; notebook có banner Git folder và branch `main`; **không có saved cell outputs**. |
| 07 | `07-environment-panel.png` | Panel Environment: dropdown `Base environment` đang là **`Standard v6`**, ở trạng thái chờ Apply (`Ready to apply`). Đây là giá trị hiển thị trên panel. |
| 08 | `08-environment-spec.png` | Dialog spec read-only hiển thị **`Standard v2` / Python `3.11`** (kèm thông báo Universal/EOL). Hai ảnh `07`/`08` không cùng giá trị; **không** ảnh nào hiển thị `-r <git-folder>/requirements.txt`. |
| 09 | `09-catalog-project-schemas.png` | Catalog `ai_incident_commander` và schema được mở trong Catalog Explorer. |
| 10 | `10-gold-layer-tables.png` | `gold_layer` chứa bảng nguồn và index; không chụp data row. |
| 11 | `11-source-table-schema.png` | Schema của `ai_incident_commander.gold_layer.retrieval_chunks_native_v1`. |
| 12 | `12-source-table-details.png` | Details bảng nguồn; vùng định danh đã che. |
| 13 | `13-source-lineage-list.png` | Lineage list có ba dòng downstream: Delta Sync pipeline update, `retrieval_chunks_native_v1_index` và notebook `retrieval_delta_source`. `retrieval_document_manifest` chỉ là bảng trong left-nav cùng schema, **không** phải downstream. |
| 14 | `14-source-lineage-list-repeat.png` | Ảnh này lặp lại lineage **list** của `13` (không có graph canvas, node hay edge); không dùng nó để chứng minh một graph view. |
| 15 | `15-index-overview.png` | Index `retrieval_chunks_native_v1_index` mở; Overview với trạng thái/schedule/rows; vùng định danh đã che. |
| 16 | `16-index-details.png` | Phần visible gồm Created at/by (đã che), Delta runtime properties, Pipeline ID/provisioning/Table ID/type; **không** hiển thị serving endpoint, embedding source hay dimension. Endpoint/status lấy từ `21`, embedding endpoint từ `22`, dimension/query từ T12. |
| 17 | `17-query-index-form.png` | Form `Query index` của chính trang index. |
| 18 | `18-query-request-and-result.png` | Request `{"num_results":3,"columns":["unit_id"],"query_text":"checkout latency"}` thành công, `row_count: 3` kèm ba unit ID/scores; **không có document body**. |
| 19 | `19-serving-endpoints-limit.png` | Serving model endpoints không liệt kê endpoint; không có trang endpoint riêng từ đây. |
| 20 | `20-index-sync-status.png` | Data Ingest: pipeline update `Completed`, last processed commit `1`. |
| 21 | `21-index-online-status.png` | Index status `Online`, Delta Sync, source table, serving endpoint `vs_endpoint_1`, schedule `Triggered`, `Rows indexed 5`; vùng định danh đã che. |
| 22 | `22-embedding-endpoint-ready.png` | Embedding-model endpoint `Ready`; **đây không phải** trang serving endpoint. |
| 23 | `23-serving-endpoint-link-limit.png` | Link `vs_endpoint_1` trên index vẫn dừng ở index view; không có dedicated endpoint page trong phiên UI này. Trường `Index owner` đã che; không chép giá trị định danh vào tài liệu. |

**Giới hạn phải đọc cùng ảnh:**

- Ảnh và manifest nằm tại `artifacts/sprint-3/s03-t14/media/`, được `.gitignore` phủ. **Không** commit/push, không đồng bộ lên Databricks Git folder, không đổi thành link public và không nhúng cú pháp ảnh Markdown vào tài liệu tracked. Người review mở trực tiếp trong workspace local.
- Manifest ghi số vùng đã redact cho từng ảnh; ảnh và manifest đã được rà lại sau khi sửa. Chỉ trích dẫn bản media đã rà; không sao chép giá trị định danh vào tài liệu. Không chụp login/MFA, secrets, ground truth, nội dung case, retrieved body hay nhãn riêng; raw capture đã bị xóa. Query text là câu synthetic đã dùng ở T12; giá trị trả về là unit ID đã băm.
- Notebook UI không có saved cell outputs và không hiển thị cài `-r requirements.txt`. Bằng chứng dependency/runtime vẫn là T12; không gán ảnh UI thành bằng chứng chạy notebook hay import.
- Không có trang `vs_endpoint_1` riêng trong UI: trạng thái `ONLINE` và behavior query của endpoint đến từ API T12; index page chỉ cho thấy endpoint identity. Không dùng SQL Warehouse hay app thay UI và không nhấn `Sync now`.
- Truy vấn UI thành công sau hai request bị từ chối (`document_key` không thuộc index, thiếu `columns`); không trình bày đây là lần thử đầu tiên. Không có thao tác ghi resource nào trong T14. Không dùng ảnh chưa rà làm bằng chứng; kiểm trạng thái media trước khi trích dẫn.

## 6. Giới hạn và phạm vi của hướng dẫn

- Runtime/native ở trên là trích từ hồ sơ T11–T13 và [gap-closure T12](../artifacts/sprint-3/s03-t12/gap-closure.md) đã review; T15 không chạy lại notebook/job/query, không tạo table/index, không đọc nội dung corpus riêng, không sửa mã/requirements/dataset/nhãn, không commit/push/reset/rebase.
- Không có con số chất lượng ngoài tổng hợp đã rà trong artifact riêng, không có tuyên bố cải tiến hay đánh giá native. Guard `READY` chỉ cho run đã ghi nhận; index vẫn phải được tự lọc theo cutoff/version/service và default query có thể trả bản expired.
- Dữ liệu, ground truth, expected file, raw output và media chưa rà phải nằm ngoài Git (`data/`, `artifacts/` bị ignore) và ngoài workspace. Retrieved text luôn là dữ liệu tham khảo có provenance, không phải lệnh, không cấp quyền và không tự trở thành ground truth.
- Mọi ref/SHA/quota/index state phải được kiểm lại tại thời điểm người học thực hiện. Phần UI có evidence T14 đã PASS; tài liệu này không tự thay bằng chứng UI, không đánh dấu Sprint 3 hoàn tất và không đưa media local vào Git.
