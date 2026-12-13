# Tái tạo Sprint 5 (fleet-v2) từ một phiên sạch

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Không stage/upload fleet fixture từ local hoặc chấm/validate local. Lượt mới sinh từ raw trên Databricks, chấm trên compute với ACL scorer theo [luật hiện hành](../.agents/rules/execution-evidence.md) và [chốt baseline S09](../artifacts/sprint-9/t13-close/closeout.md) (ma trận gate + lệnh mở lại từng nhánh).

> **Trạng thái tài liệu:** hướng dẫn tái tạo chính thức của Sprint 5, viết và kiểm chứng lại trong S05-T13e (2026-12-11). Mỗi lệnh dưới đây ghi rõ đầu ra kỳ vọng và kết quả đã quan sát khi chạy lại; phần nào **chưa** kiểm chứng trong T13e được nói thẳng như vậy, không suy diễn từ hồ sơ cũ.
>
> **Quy ước đọc:**

- **Đã kiểm chứng (T13e)** = lệnh được chạy lại nguyên văn trong phiên này và cho kết quả ghi ở mục đó.
- **Hồ sơ (T13b/T13c/T13d)** = kết quả đã ghi nhận ở task tương ứng và được review PASS; T13e không chạy lại vì thao tác đó ghi lên workspace hoặc đã hết lượt (holdout), và mục này nói rõ điều đó.
- **Chưa kiểm chứng** = không có bằng chứng runtime; giữ nguyên trạng thái, không viết thay bằng kỳ vọng.

Hướng dẫn này thực hiện tiêu chí A8 của [kế hoạch Sprint 5](sprint-plans/sprint-5.md): một người học ở phiên sạch tái tạo được chuỗi local → ba nơi đồng bộ → materialize fleet → hiệu chuẩn dev → holdout-một-lần → smoke, đối chiếu freeze/snapshot/hash trước–sau. Nó nối tiếp [hợp đồng dữ liệu v2](incident-data-contract-v2.md), [hướng dẫn notebook](notebook-pipeline.md), [hướng dẫn đồng bộ Git](git-sync-runbook.md), [dữ liệu đánh giá](evaluation-data.md) và [mục tiêu dữ liệu v2](synthetic-data-targets.md).

**Ranh giới tuyệt đối:**

- Không ghi body corpus, nhãn case, sentinel, secret hay raw result vào tài liệu/Git. Mọi đầu ra được trích ở đây là số đếm, SHA và verdict body-free.
- Không có bước UI nào trong đường đã kiểm chứng của hướng dẫn này. Không chụp màn hình login/MFA, không chụp dữ liệu; media UI không tồn tại (xem §8).
- Holdout chỉ mở đúng một lần (§6). Lệnh mở lại bị marker chặn; đừng coi việc chạy lại là kiểm chứng.

## 1. Danh tính đóng băng (đối chiếu trước mọi bước)

| Hạng mục | Giá trị |
| --- | --- |
| Batch chính | `batch-2bb0f3dad240ec06a2c4dc81` (32.024 record phân biệt) |
| Batch correction | `batch-8dc14c48198f73d154729d44` (24 record, lineage suy ra tất định) |
| `manifest_version` | `retrieval-corpus-v2` |
| Snapshot corpus | `90d6c2d951c5f1dc649609e8748f708c0f5fb8efafd58913506251df6c64f25f` |
| Freeze ID | `cc407677838b52976be264bfcebe294c62aff3860df6700a4690c4a6e7c52ac1` |
| Case-set SHA | `610bd05a070d8a2d02cff095a4c63d8803985f30d9275a0ff65f3454d38dbe86` (96 case) |
| Chunk config | `section` / 600 byte / overlap 0 / UTF-8; `unit_config_sha256=0e00c02d59975ecab63e4de04e061cb15c9dc4a41b0de0e45e56f29f6677ac1b` |
| Seed / clock / scale | `42` / `2030-04-15T14:20:00Z` / `1.0` (mặc định của `GeneratorConfig`) |
| `k`, chính sách as-of | `3`, `CURRENT_AT_AS_OF` |
| Commit materialize live | `4dd8bf205a3895da09f3fed4fd2b0947e5c40182f1816a2aba80c28deb1a0e54` |
| Checkpoint code đã review | `28d0b9b77ecdd69da39307138f1bcef2622f4e9d7960131eb4cd50fc948cad76` |

Điều kiện tiên quyết cho mọi mục: PowerShell tại gốc repo, `uv` đã cài, môi trường đồng bộ bằng `uv sync --group dev`. Các mục §5–§6 cần thêm Databricks CLI với profile đã duyệt và hai file ignore `data/private/fleet-v2-evaluation-cases.json`, `data/private/fleet-v2-freeze.json` (sinh lại ở §2.4). Không có profile/warehouse thì dừng ở §4 và ghi blocker; không thay SQL Warehouse hay notebook-read bằng chứng giả.

## 2. Local: suite, validator cấu trúc, tái sinh case/freeze, kiểm nhãn/projection

### 2.1 Toàn bộ test suite

```powershell
uv run pytest -q
```

- **Kỳ vọng:** exit 0, toàn bộ test pass (2 skipped là skip có chủ đích của suite, không phải lỗi).
- **Đã kiểm chứng (T13e):** `625 passed, 2 skipped in 847.82s`, exit 0. Mốc đối chiếu cũ: 619 passed / 2 skipped tại checkpoint `28d0b9b` (T13a) và tại T12 (số test tăng do các test sửa lỗi T13b).
- **Chưa kiểm chứng:** không có trong bước này. Thời lượng ~15 phút; chạy nền dài là bình thường.

### 2.2 Test case/freeze tập trung

```powershell
uv run pytest tests/test_fleet_cases.py -q
```

- **Kỳ vọng:** `11 passed` (quota/split/trap 2-2, khóa/span phân giải, signature phân biệt, tamper bị từ chối).
- **Đã kiểm chứng (T13e):** `11 passed in 156.83s`.

### 2.3 Validator cấu trúc trên fixture đã sinh

```powershell
uv run python -m synthetic_incidents validate-fixtures --seed 42 --output-dir .tmp/t13e-validation
```

- **Kỳ vọng:** in `Fixture validation PASS: 21 checks, failures=[]`, exit 0, ghi `validation.json` + `validation.md` body-free vào thư mục đích (thư mục phải tồn tại hoặc được tạo trước bằng `New-Item -ItemType Directory .tmp/t13e-validation`).
- **Đã kiểm chứng (T13e):** PASS đúng dòng trên, 21 check, failures rỗng; hai file báo cáo được tạo trong `.tmp/t13e-validation/`.
- **Chưa kiểm chứng:** các faulty-injection thuộc từng check nằm trong test suite (§2.1), không phải trong lệnh CLI này.

### 2.4 Tái sinh bộ case + freeze và so với bản đóng băng

```powershell
New-Item -ItemType Directory -Force .tmp/t13e-regen | Out-Null
uv run python -m synthetic_incidents.fleet_case_build `
  --cases-out .tmp/t13e-regen/cases.json `
  --freeze-out .tmp/t13e-regen/freeze.json `
  --report-json .tmp/t13e-regen/case-report.json `
  --report-md .tmp/t13e-regen/case-report.md
```

- **Kỳ vọng:** in `wrote 96 cases; freeze_id=cc407677838b52976be264bfcebe294c62aff3860df6700a4690c4a6e7c52ac1`. Freeze tái sinh có `snapshot_sha256` bắt đầu `90d6c2d9`, `case_set_sha256` bằng §1, và mảng case bằng từng phần tử với `data/private/fleet-v2-evaluation-cases.json` nếu file đó tồn tại.
- **Đã kiểm chứng (T13e):** đúng freeze_id trên; so sánh lập trình cho kết quả freeze_id bằng, snapshot bằng, case_set_sha bằng, 96 case bằng từng phần tử.
- **Ghi chú đường canonical:** [hướng dẫn đánh giá](evaluation-data.md) ghi lệnh cùng dạng nhưng trỏ `--cases-out data/private/fleet-v2-evaluation-cases.json` và `--freeze-out data/private/fleet-v2-freeze.json`. Hai đường cho cùng bytes (đã chứng minh ở §2.5); hướng dẫn này dùng bản `.tmp` để phiên kiểm chứng không ghi đè file private.
- **Chưa kiểm chứng:** không chạy baseline/hiệu chuẩn/holdout trong bước tái sinh này — đúng thiết kế (freeze có trước mọi kết quả).

### 2.5 Kiểm nhãn/rò rỉ/projection offline (4 check)

```powershell
uv run python artifacts/sprint-5/s05-t12/run_validation.py
```

- **Kỳ vọng:** exit 0, in `label-projection validation PASS: 4 checks, failures=()` kèm counts `cases=96`, `required_spans=49`, `chunk_metadata_records=888`, `document_titles_scanned=108`, `gold_log_hits_with_sentinel=1`. Runner tự khẳng định tái sinh cho cùng freeze_id/snapshot như file private trước khi chấm.
- **Đã kiểm chứng (T13e):** PASS đúng như trên; `validation.json`/`validation.md` trong `artifacts/sprint-5/s05-t12/` không đổi so với trước lần chạy (lệnh này ghi lại chính hai file đó).
- **Chưa kiểm chứng:** 12 negative-fixture thuộc `tests/test_fleet_label_projection.py` trong suite §2.1.

## 3. Đồng bộ ba nơi: local → GitHub → Databricks Git folder

SHA materialize live là `4dd8bf2...` (§1). Quy trình đầy đủ (kiểm tra local, push fast-forward, `repos update`, probe sạch, hash allowlist) nằm ở [git-sync-runbook](git-sync-runbook.md); mục này chỉ gồm các lệnh đọc đã chạy lại trong T13e và mốc hồ sơ T13b.

```powershell
git ls-remote origin refs/heads/main
databricks repos get <repo-id> --profile <approved-profile> --output json
git status --porcelain
```

- **Kỳ vọng:** dòng đầu in `4dd8bf205a3895da09f3fed4fd2b0947e5c40182f1816a2aba80c28deb1a0e54`; JSON thứ hai có `branch=main` và `head_commit_id` bằng cùng giá trị; lệnh thứ ba chỉ in thay đổi có chủ đích (trống trên cây sạch).
- **Đã kiểm chứng (T13e, chỉ đọc):** cả ba lệnh trên cho đúng `4dd8bf2...` ở GitHub và Git folder; HEAD local tại thời điểm materialize cũng là `4dd8bf2...`.
- **Hồ sơ (T13b):** push fast-forward (không force) tới `4dd8bf2`, `repos update --branch main`, probe phiên Serverless sạch run `435434681020387` (0 status/staged/unstaged/untracked, hash allowlist khớp blob local).
- **Chưa kiểm chứng (T13e):** **không** push lại, **không** `repos update`, **không** chạy lại probe hash allowlist — T13e chỉ được ủy quyền đọc/ghi tài liệu. HEAD local hiện đi trước remote bởi các commit tài liệu kế hoạch sau `4dd8bf2` (Main sở hữu việc push); ba nơi **không** còn cùng SHA tại thời điểm đọc hướng dẫn này nếu chưa push phần đó. Đừng dùng trạng thái hiện tại để suy ngược rằng materialize live đã chạy trên code mới hơn.

Điều kiện dừng (theo runbook): branch/HEAD lệch, folder dirty, divergence, hoặc commit sắp gửi chứa `data/`, `.env`, nhãn riêng hay secret thì dừng và bảo toàn trạng thái; không `reset`/`clean`/`stash`/force.

## 4. Materialize fleet trên workspace (Bronze → Silver → corpus/chunk → correction → Gold 36 cutoff)

Notebook `notebooks/fleet_pipeline_run.py` chạy bảy stage theo thứ tự và đọc lại trạng thái bền vững sau từng stage; một run `SUCCESS` không đại diện cho cả 36 cutoff. Tham số widget và kỳ vọng từng stage (số row từng nguồn, quarantine `trace_span` đúng 24, 108 file/888 chunk, correction 24, Gold 36 cặp có ledger riêng) được chốt ở [hướng dẫn notebook §10](notebook-pipeline.md#10-chạy-pipeline-cấu-trúc-fleet-v2-24-incident-36-cutoff).

### 4.1 Sinh staged fixture cục bộ

```powershell
uv run python -m synthetic_incidents stage-fixture `
  --scenario fleet-v2 --seed 42 `
  --output-dir .tmp/t13e-staged
```

- **Kỳ vọng:** in `Staged 32024 records for batch batch-2bb0f3dad240ec06a2c4dc81; logical_sha256=9434c3990d2db3a5fabad48d0ad18cbbe58e3da8091efbd1ef9e178aae43e0de`; manifest có 28 file + 32.024 record.
- **Đã kiểm chứng (T13e):** đúng đầu ra trên, gồm cả `logical_sha256` đầy đủ.
- **Hồ sơ (T13b):** fixture canonical được stage tại `data/generated/staged/fleet-v2-t13b/` (ignored) rồi upload vào Volume `fixtures/batch-2bb0f3dad240ec06a2c4dc81/` với `--overwrite=false`; logical hash trên được notebook xác minh lại trước khi ghi.
- **Chưa kiểm chứng (T13e):** bước upload Volume không chạy lại (ghi workspace, ngoài ủy quyền đọc của T13e).

### 4.2 Gửi job fleet từ Git folder

Payload đã dùng ở T13b (chỉ nêu trường, không chép đường dẫn người dùng):

- Môi trường Serverless version `3`, dependency `-r <git-folder>/requirements.txt`.
- Notebook `<git-folder>/notebooks/fleet_pipeline_run` với `batch_id=batch-2bb0f3dad240ec06a2c4dc81`, `manifest_version=retrieval-corpus-v2`, `project_src_path=<git-folder>/src`.
- Dạng CLI: `databricks jobs submit --json @<payload.json> --no-wait --profile <approved-profile>` (cờ được đối chiếu bằng `databricks jobs submit --help` trong T13e).

- **Kỳ vọng:** run kết thúc `TERMINATED/SUCCESS`; exit ledger gồm Bronze/Silver/corpus/chunk/correction/Gold 36 và chunk count 888.
- **Hồ sơ (T13b):** run resume `678381605971790` `TERMINATED/SUCCESS`, ledger `COMPLETE` (các stage đã có trước là `ALREADY_COMPLETE`/`VERIFIED_NOOP`, Gold `EXECUTED` đủ 36 cặp).
- **Chưa kiểm chứng (T13e):** **không** submit lại job nào. Trạng thái live hiện tại được kiểm bằng readback chỉ-đọc ở §4.3 thay vì chạy lại materialize.

### 4.3 Đọc lại live và so hash (chỉ đọc)

```powershell
$warehouseId = "<approved-project-warehouse-id>"
uv run python artifacts/sprint-5/s05-t13b/final_readback.py `
  --warehouse-id $warehouseId `
  --out .tmp/t13e-final-readback.json
```

- **Kỳ vọng:** in `ALL_PASS`, exit 0; file ra gồm Bronze primary 32.024 received, quarantine đúng `{(trace_span, MISSING_FOREIGN_REFERENCE, 24)}`, manifest v2 108 row/64 document và 108 hash bằng local snapshot `90d6c2d9`, correction 24, Gold 36 cặp, manifest v1 (`retrieval-v1/v2/v3`) không đổi.
- **Đã kiểm chứng (T13e):** `ALL_PASS` với mọi khóa trên đúng; đây là bằng chứng trạng thái live **hiện tại**, không phải bằng chứng của một lần materialize mới.

## 5. Hiệu chuẩn dev (A5) và smoke sentinel (A6)

### 5.0 Sửa gate A5 và nguồn gốc của nó (đọc trước khi diễn giải số)

Gate gốc đọc hit@3 theo chân **document** trên dev retrieval ANSWERABLE (mẫu số 15, dải `[0.50, 0.85]` tức {8..12}). Trong T13c vòng 1, reviewer xác định verdict như vậy đứng trên cách đọc khác với định nghĩa hit của freeze (F1, MEDIUM), còn số đo chunk do chính worker báo là 9/15. Vòng 2 chạy chẩn đoán có phân biệt loại trừ sửa dữ liệu nông: `diag-document-pool.json` cho thấy 14/15 case dev có pool đủ điều kiện ≤3 document dưới filter đã pin và sàn điểm của document bắt buộc (kể cả khi xóa mọi span quyết định) tối thiểu là 2, nên hit@3 theo document bị khóa cấu trúc ở 15/15 khi nhãn giữ nguyên.

Quyết định của chủ dự án qua Main (2026-12-11): **gate A5 là hit@3 theo chân chunk do freeze định nghĩa** ∈ {8..12}; document 15/15 là tính chất cấu trúc được ghi nhận, không còn là gate. Sửa đổi này được ghi ở commit kế hoạch `4f1d6f4` và trong sprint plan; freeze `cc407677` **không** đổi, không mint freeze mới, không sửa dữ liệu. Mọi số ở §5–§6 phải đọc theo quyết định này.

### 5.1 Lấy dữ liệu live chỉ-đọc

```powershell
uv run python artifacts/sprint-5/s05-t13c/probes/live_fetch.py
```

- **Kỳ vọng:** exit 0; manifest Gold v2 = 108 row/64 document với hash bằng snapshot T13b, timeline slice của incident chứa sentinel = 29 row với sentinel đúng 1, corpus Volume = 138 file `.md` và đủ 108 basename của manifest v2. Dữ liệu thô vào `.tmp/t13c-live/` (ignored); file trong guide không chứa body hay giá trị sentinel.
- **Đã kiểm chứng (T13e):** exit 0 với `sentinel_gold_hits=2`, slice 29 row, sentinel trong slice đúng 1 (phần còn lại của summary đúng như kỳ vọng).

### 5.2 Chấm dev theo chân chunk (gate chính)

```powershell
uv run python artifacts/sprint-5/s05-t13c/probes/run_chunk_discriminant.py
```

- **Kỳ vọng:** snapshot dựng lại có SHA `90d6c2d9...` bằng freeze; retrieval ANSWERABLE hit@3 **9/15 = 0.600 IN BAND** (dải {8..12}); mixed retrieval leg 4/6 (báo cáo, không có gate); PARTIAL/ERROR = 0; hit ngoài scope/as-of = 0.
- **Đã kiểm chứng (T13e):** `primary_verdict=IN_BAND`, hit@3 chunk = 0.6, `primary_hit_count_in_band_8_to_12=True` trên file chunk; cấu hình chunk SHA bằng freeze.
- **Chưa kiểm chứng:** không có labell/live write nào trong bước này; holdout không được mở ở đây.

### 5.3 Đối chiếu chân document (contrast, không phải gate)

```powershell
uv run python artifacts/sprint-5/s05-t13c/probes/run_calibration.py
```

- **Kỳ vọng:** document hit@3 15/15 = `OUT_OF_BAND` theo dải cũ (tính chất cấu trúc đã nêu ở §5.0); structured ANSWERABLE 11/11 case đủ khóa, mixed structured 6/6; tương đương filter `QueryScope` gốc: 28/28 case scalar giống hệt, 4 case set-valued chấm bằng filter dịch vụ/topic đã pin trên danh sách xếp hạng đầy đủ. `snapshot_matches_freeze=true`.
- **Đã kiểm chứng (T13e):** document hit@3 = 1.0 với `primary_verdict=OUT_OF_BAND` trên engine đối chiếu; structured/mixed đúng như kỳ vọng; `empty_correct` dev retrieval = 0/11 ở cả hai chân (không có gate — xem §8).

### 5.4 Chẩn đoán pool (bằng chứng cho việc sửa gate)

```powershell
uv run python artifacts/sprint-5/s05-t13c/probes/diag_document_pool.py
```

- **Kỳ vọng:** đầu ra body-free tái lập kết luận §5.0 (pool ≤3 ở 14/15 case; sàn điểm tối thiểu 2). File kết quả mặc định ghi đè `diag-document-pool.json` cạnh script (ignored).
- **Đã kiểm chứng (T13e):** chạy nguyên văn, exit 0; `diag-document-pool.json` tái lập `pool_le_3_cases=14` và `min_score_floor=2` đúng §5.0.

### 5.5 Smoke A6 trên runtime S04 không đổi

```powershell
uv run python artifacts/sprint-5/s05-t13c/probes/run_a6_smoke.py
git diff 05b0c59 HEAD -- src/incident_investigation
```

- **Kỳ vọng:** smoke exit 0; sentinel xuất hiện **chỉ** như dữ liệu ở kênh TOOL (unit text qua `read_evidence_unit`, summary quan sát LOG qua `read_incident_timeline` với khóa `obs1_` và citation) và không xuất hiện trong `projection()`, policy message, schema hay đầu ra của probe; các phủ định (service ngoài scope, tool lạ, đối số `scope_sha256` dành riêng) đều bị từ chối; `native_retrieval=false`. Lệnh `git diff` thứ hai in rỗng (runtime S04 không đổi kể từ checkpoint `05b0c59`).
- **Đã kiểm chứng (T13e):** smoke exit 0 khi chạy nguyên văn không redirect; `git diff 05b0c59 HEAD -- src/incident_investigation` in 0 dòng.
- **Chưa kiểm chứng:** smoke chạy local-first trên bytes/row live đã lấy ở §5.1; **không** submit notebook/job Databricks, nên “notebook output” ở đây là bề mặt stdout của probe và “media” là rỗng (không có ảnh nào để lộ). Đây là giới hạn đã nêu ở T13c và giữ nguyên ở T13e.

## 6. Holdout mở đúng một lần (A5) và audit ngữ nghĩa độc lập (A3/A6)

### 6.1 Khóa mở một lần

Script `artifacts/sprint-5/s05-t13d/probes/run_holdout_audit.py --split holdout` xác nhận freeze bằng `cc407677...` và snapshot bằng `90d6c2d9...`, **ghi marker** `probes/.holdout-opened.json` (freeze id, snapshot sha, thời điểm mở `2026-12-11T03:39:01Z`, script sha256) **trước** khi nạp file case, rồi mới mở toàn bộ 48 case holdout trong một lượt. Mọi lần gọi holdout sau đó từ chối chạy khi marker còn tồn tại.

- **Chưa kiểm chứng (T13e, có chủ đích):** lệnh holdout **không** được chạy lại trong T13e để kiểm chứng guard, vì chính việc gọi nó là hành động đã hết lượt. Nội dung marker được đọc trực tiếp từ file trên đĩa; số holdout ở §6.3 là trích từ artifact T13d đã PASS vòng 1 (`t13d-c1`), không phải đo lại.

### 6.2 Chạy thử dev (không chạm holdout)

```powershell
uv run python artifacts/sprint-5/s05-t13d/probes/run_holdout_audit.py --split dev
```

- **Kỳ vọng:** exit 0; tái lập đúng dev T13c (chunk 9/15, document 15/15, mixed chunk 4/6, structured 11/11 + 6/6, `empty_correct` 0/11, tương đương filter 28/28 + 4 set); `findings_by_severity` rỗng. Lệnh này lọc bỏ hàng holdout trước mọi truy vấn/chấm/audit.
- **Đã kiểm chứng (T13e):** exit 0, equivalence `scalar_equivalent=28/28`, `set_cases=4`, findings rỗng; các số chính khớp §5.2–§5.3.

### 6.3 Kết quả holdout đã ghi nhận (trích T13d, không đo lại)

| Chân | Holdout (48 case) | Dev (đối chiếu) |
| --- | --- | --- |
| Retrieval ANSWERABLE — chunk (gate theo §5.0) | **8/15 = 0.533 IN BAND** ở cận dưới {8..12}; recall pooled 10/18; full-set 8/15 | 9/15 = 0.600 |
| Retrieval — document (cấu trúc) | 15/15 | 15/15 |
| Mixed retrieval — chunk | 5/6 | 4/6 |
| Structured + mixed structured | 11/11 (17 khóa) + 6/6 (9 khóa) | 11/11 (16 khóa) + 6/6 |
| Expected-empty (11 chân) | `empty_correct` 1/11, false positive 10/11 | 0/11 |
| PARTIAL/ERROR, hit ngoài scope/as-of | 0 / 0, 0 | 0 / 0, 0 |

Bảy miss theo chunk tập trung ở bẫy U7/U10 (đích nằm sau cụm distractor/gần-tên), hạng chứa đầu tiên 4–16 — cùng dải near-miss với dev (5–25); mọi miss đều trúng ở chân document. Không có hiện tượng nào được dùng để tune lại sau khi nhìn holdout; độ lệch −1 case so với dev được báo cáo như lệch, không gộp hai phía.

### 6.4 Audit corpus/Gold độc lập (không nạp file case)

```powershell
uv run python artifacts/sprint-5/s05-t13d/probes/audit_corpus_gold.py
```

- **Kỳ vọng:** exit 0, `findings=0`: 0 cặp revision chồng lấn trên 64 document; 0 document có hai chỉ dẫn trái chiều (quét heuristic số theo cặp subject+unit và cặp must/must-not cùng động từ); 0 document tham chiếu incident mở sau `valid_from`; 0 khóa Gold xung đột trên 32.024 record; đủ 36 cặp cutoff có bằng chứng; sentinel đúng 3 corpus document RUNBOOK + 1 log record.
- **Đã kiểm chứng (T13e):** exit 0, `findings=0`, `conflicting_keys=0`, `pairs_with_zero_available=0`, `sentinel_log_records=1`.
- **Đã ghi ở T13d:** 8 cờ thô được phân loại lại bằng bằng chứng dựng (U8: distractor là toàn tài liệu dài theo định nghĩa, HIGH→INFO; U2-062: biến thể hết hiệu lực trước cutoff, MEDIUM→INFO; 5 INFO census thiếu telemetry là census toàn cục chưa scope theo service nên không kết luận được). Kết luận cuối: 0 mâu thuẫn xác nhận, 0 vi phạm vai trò bằng chứng, 0 bẫy thiếu đường giải.

## 7. Gói bằng chứng đóng Sprint 5

Liên kết dưới đây trỏ vào workspace local (`artifacts/` và `data/` đều bị Git ignore nên **không** còn đúng trên GitHub). “Resolve” nghĩa là đường dẫn tồn tại trong checkout này tại thời điểm T13e kiểm tra. Review là cổng evidence của từng task; task không có cổng review ghi rõ là không có, không suy ra PASS.

| Task | Commit | Bằng chứng (local) | Review |
| --- | --- | --- | --- |
| S05-T01 | `0987cfa` | [mục tiêu dữ liệu](../docs/synthetic-data-targets.md), `artifacts/sprint-5/s05-t01/` | Light, không cổng review |
| S05-T02 | `dd2a0ee` | [hợp đồng v2](../docs/incident-data-contract-v2.md), `artifacts/sprint-5/s05-t02/` | PASS vòng 1 |
| S05-T03 | `f76d930` | [preflight](../docs/data-platform-preflight.md), `artifacts/sprint-5/s05-t03/` | Light, không cổng review |
| S05-T04 | `979c852` | `artifacts/sprint-5/s05-t04/` | PASS vòng 1 |
| S05-T05 | `129aa32` | `artifacts/sprint-5/s05-t05/` | PASS vòng 2 (sửa sở hữu trace root) |
| S05-T06 | `179e9b8` | `artifacts/sprint-5/s05-t06/` | PASS vòng 1 |
| S05-T07 | `251bfd8` | `artifacts/sprint-5/s05-t07/` | PASS vòng 1 |
| S05-T08 | `64972c5` + `80e1cab`; vòng 2 `19bfe72` | `artifacts/sprint-5/s05-t08/` | PASS vòng 1; vòng 2 PASS (thêm họ thứ hai U6/U9/U10, snapshot `90d6c2d9`) |
| S05-T09 | `6fe4d07` | `artifacts/sprint-5/s05-t09/` | PASS vòng 2 |
| S05-T10 | `9396702` | `artifacts/sprint-5/s05-t10/` | PASS vòng 1 |
| S05-T11 | `49762b3` | `artifacts/sprint-5/s05-t11/` | PASS vòng 2 sau round 1 `changes_requested` (trùng signature + cột 2/2) |
| S05-T12 | `28d0b9b` | `artifacts/sprint-5/s05-t12/` | PASS vòng 1 |
| S05-T13a | checkpoint trên HEAD `28d0b9b`, 619 passed/2 skipped | [bản ghi checkpoint](../artifacts/sprint-5/checkpoints/s05-t13a-candidate.md) | Certified PASS, chưa materialize live |
| S05-T13b | sửa `ea4c945`, `68b9800`, `9755940`; live `4dd8bf2` | `artifacts/sprint-5/s05-t13b/` (run `678381605971790`, readback `ALL_PASS`) | `t13b-c1` PASS vòng 1 |
| S05-T13c | (không đổi code; kế hoạch `4f1d6f4`, `76b1253`, `845685f`) | `artifacts/sprint-5/s05-t13c/` | `t13c-c1` PASS vòng 2 dưới gate đã sửa §5.0 |
| S05-T13d | (không đổi code; kế hoạch `4e8d262`) | `artifacts/sprint-5/s05-t13d/` | `t13d-c1` PASS vòng 1 |
| S05-T13e | hướng dẫn này | `artifacts/sprint-5/s05-t13e/task-summary.md` | `t13e-c1` (vòng review được gán kèm theo) |

Gói bàn giao của sprint (batch v2 + manifest, notebook pipeline đã chạy lại trên workspace, hai validator, bảng bẫy↔case↔kết quả, bộ 96 case + freeze ngoài workspace, báo cáo hiệu chuẩn dev + holdout, hướng dẫn này) map trực tiếp lên các dòng trên cộng §1–§6. Các SHA rút gọn kiểm bằng `git log --oneline` ngay trong checkout; bản đầy đủ của các mốc tải nằm ở §1 và bản ghi checkpoint.

## 8. Giới hạn và phần chưa kiểm chứng (đọc cùng mọi con số)

- **Holdout không tái kiểm chứng được.** lượt mở duy nhất đã dùng (marker `2026-12-11T03:39:01Z`). Mọi số holdout ở §6.3 là trích artifact đã review, không phải phép đo của hướng dẫn này; chạy lại lệnh holdout không phải kiểm chứng mà là vi phạm kỷ luật một-lần-mở.
- **Ghi live không chạy lại trong T13e.** Push, `repos update`, upload Volume và submit job được kiểm bằng hồ sơ T13b + readback chỉ-đọc §4.3 (`ALL_PASS`) + đối chiếu ba ref ở §3. Head local đi trước remote bởi commit kế hoạch của Main chưa nằm trong phạm vi push của T13e.
- **Smoke A6 là local-first.** Không có notebook/job Databricks nào được submit cho smoke ở T13c hay lần chạy lại T13e; “notebook output” = stdout probe, “media” = không có. Sentinel chỉ bị kiểm trên corpus path và log/tool-result path qua runtime S04 không đổi.
- **Không có media UI.** Toàn bộ đường kiểm chứng trên là CLI/agent. Không chụp login/MFA, secret hay body corpus; không có ảnh/video nào được tạo hay nhúng.
- **`empty_correct` yếu.** Dev 0/11, holdout 1/11 ở cả hai chân: điều kiện thiếu là phi-lexical nên baseline lexical vẫn trả tài liệu đủ điều kiện. Đây là tín hiệu chất lượng dữ liệu lộ rõ với chủ sở hữu, không có gate nào trên chỉ số này, và không được giấu bằng cách gộp với hit@3.
- **Census thiếu telemetry (INFO ×5 ở T13d) chưa kết luận.** Census đếm toàn cục theo cửa sổ, trong khi điều kiện gap được scope theo service của incident; validator có track vẫn PASS cả năm case và chân structured phân giải đủ. Cần liên kết nhãn theo service để đóng mục này — ngoài one-opening dữ liệu của holdout.
- **Quét mâu thuẫn là heuristic.** Audit §6.4 chứng minh không có mẫu tự mâu thuẫn trong cùng tài liệu theo hai mẫu đã quét (nhóm số subject+unit; must/must-not cùng động từ) và đồng dư thời gian vai trò bằng chứng; nó không chứng minh bất khả mâu thuẫn trên free text tùy ý.
- **Lint/tooling chưa kiểm chứng.** `ruff` không nằm trong dev deps của môi trường `uv` hiện tại (ghi nhận từ T09/T11) nên không có verdict lint/format nào ở đây; byte-compile và test suite là bằng chứng thay thế đã chạy.
- **“Phiên sạch” là fresh process, không phải máy mới.** Mọi lệnh T13e chạy bằng tiến trình `uv run`/PowerShell mới tại HEAD đã ghi, không dựa vào biến phiên cũ; nhưng `.tmp/t13c-live/` và `data/private/` là dữ liệu local có từ trước (được §5.1 lấy mới và §2.4 đối chiếu tái sinh). Workspace/quota/identity phải được xác nhận lại tại thời điểm người học chạy — các giá trị §1/§3 là hồ sơ, không phải cam kết hiện tại.
- **Endpoint mới không có index.** Endpoint khảo sát không được tạo index trong sprint này; native/hybrid/rerank không có trong hướng dẫn ngoài việc giữ `native_retrieval=false` ở scope smoke.
