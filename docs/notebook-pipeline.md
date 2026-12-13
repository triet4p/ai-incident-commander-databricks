# Chạy pipeline dữ liệu bằng notebook Databricks

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Dùng để đọc giao diện notebook, bất biến và evidence đã lấy. Không sinh/stage/validate/upload fixture local, không chạy từ source rời. Sinh raw và chạy từ Git folder trên Databricks theo [luật hiện hành](../.agents/rules/execution-evidence.md), [kế hoạch S09](sprint-plans/sprint-9.md) và [chốt baseline S09](../artifacts/sprint-9/t13-close/closeout.md) (ma trận gate + lệnh mở lại từng nhánh).

T23 giữ nguyên fixture thất bại trước đó cùng các row `PARTIAL`/quarantine; không sửa hay replay fixture này. Một fixture riêng dùng cùng topology clock, natural keys và `source_version` hiện có đã chạy đủ Bronze → Silver → Gold → corpus trên Serverless. Một thử nghiệm riêng tạo lỗi có thể đảo ngược tại URI corpus mới chưa tồn tại: Bronze, Silver và Gold đã bền vững trước khi Corpus dừng; sau khi chỉ bỏ marker do thử nghiệm tạo, replay chính xác cùng code SHA, input, manifest và widgets đạt `COMPLETE`. Rerun sau hoàn tất không chạy stage nào.

## Trạng thái các stage

| Stage | Trạng thái | Ghi chú |
| --- | --- | --- |
| Bronze | Fixture an toàn mới: 10 manifest `BRONZE_COMPLETE`, 211 source record; cả 211 payload/hash khớp fixture. Fixture lỗi cũ vẫn giữ trạng thái một phần riêng. |
| Silver | Fixture mới `SILVER_COMPLETE`, 0 quarantine; gồm 1 alert, 5 document, 1 incident, 3 incident event, 105 evidence link, 1 log, 81 metric và 4 trace. Sáu service và bốn dependency dùng lại đúng topology hiện có, không tạo row topology trùng. |
| Gold | Snapshot ban đầu 62 row; cutoff muộn có 66 row. Snapshot 62 row vẫn nguyên vẹn sau incremental. |
| Corpus | Manifest mới có 5 tài liệu; cả 5 file được đọc lại và hash khớp. 25 file corpus có trước đó cũng giữ hash khớp. |
| Luồng nối stage | Lần đầu chạy cả bốn stage và trả `COMPLETE`; rerun cùng widgets trả `COMPLETE`, mọi stage `ALREADY_COMPLETE`, `executed_stages=[]`. |

Incremental ở đây giữ nguyên batch và corpus manifest, chỉ nâng cutoff Gold từ 14:20 UTC lên 14:32:01 UTC: bốn trace span có thời gian khả dụng 14:32 UTC xuất hiện trong snapshot muộn, còn snapshot 14:20 vẫn 62 row. Đây là kiểm chứng late-availability của cùng batch, không phải một batch Bronze đến sau. Kiểm chứng resume dùng fixture và URI corpus riêng, được xác nhận vắng trước khi tạo marker; chỉ marker do phép thử tạo mới bị gỡ, không sửa hay xóa dữ liệu đã có. Recovery fixture lỗi cũ qua SHA khác không thay thế bằng chứng same-code này.

Runtime dùng notebook `pipeline_run` trực tiếp từ Git folder trên `main`, Serverless environment v3 và dependency `-r <workspace-repo>/requirements.txt`. Trước khi chạy, local `HEAD`, local `refs/heads/main`, GitHub `refs/heads/main` và Git folder đã duyệt được xác nhận cùng ref; read-only notebook probe xác nhận workspace code không có thay đổi, identity đúng với chủ Volume được duyệt và adapter Bronze/fixture-reader khớp snapshot đã review.

Để tái tạo trong workspace được ủy quyền, sinh fixture vào thư mục trống bị Git ignore bằng lệnh ở §2; lấy `batch_id` từ manifest. Sau khi ba ref khớp, kiểm tra Volume cố định và liệt kê parent `fixtures/`; nếu batch prefix đã tồn tại hoặc không thể xác nhận vắng mặt thì dừng. Chỉ tạo prefix batch mới, upload đúng manifest cùng các file allowlist với overwrite tắt, rồi dùng notebook Serverless dưới identity đã duyệt để đọc lại hash. Template staging và Jobs dưới đây dùng placeholder; thay toàn bộ giá trị `YOUR_*`, và không dùng fixture này làm bằng chứng runtime nếu chưa có readback khớp:

```powershell
$profile = "YOUR_APPROVED_PROFILE"
$localRoot = "data/generated/staged/YOUR_LOCAL_FIXTURE_DIR"
$manifestPath = Join-Path $localRoot "manifest.json"
$manifest = Get-Content -Raw $manifestPath | ConvertFrom-Json
$batchId = $manifest.batch_id
$volumeParent = "dbfs:/Volumes/ai_incident_commander/bronze_layer/incident_corpus/fixtures"
$volumePrefix = "$volumeParent/$batchId"

databricks fs ls $volumeParent --profile $profile
# Inspect the listing and stop if it already contains this batch prefix.
databricks fs mkdir "$volumePrefix/sources" --profile $profile
if ($LASTEXITCODE -ne 0) { throw "Could not create the new fixture prefix" }
databricks fs cp $manifestPath "$volumePrefix/manifest.json" --overwrite false --profile $profile
if ($LASTEXITCODE -ne 0) { throw "Manifest copy failed; do not overwrite" }
foreach ($entry in $manifest.files) {
  if ($entry.name -notmatch '^sources/[A-Za-z0-9_.-]+\.jsonl$') {
    throw "Manifest contains a non-allowlisted source path"
  }
  databricks fs cp (Join-Path $localRoot $entry.name) "$volumePrefix/$($entry.name)" --overwrite false --profile $profile
  if ($LASTEXITCODE -ne 0) { throw "Source copy failed; do not overwrite" }
}
```

The `fs ls` result is a manual absence guard: an existing prefix or listing/permission error is a stop, not permission to reuse or overwrite. Compare the Serverless readback with the local manifest before running the pipeline.

Fixture thất bại trước đó từng để 10 Bronze manifest `STARTED` và 211 source record do một lỗi readback timezone; T16 đã sửa lỗi này. Fixture đó sau đó nhận Silver partial/quarantine và Gold dừng; các row cùng quarantine vẫn được bảo toàn, không được replay để ép hoàn tất. Kết quả fixture an toàn mới ở các phần dưới là một batch độc lập, không xóa, sửa hoặc “chữa” batch lỗi cũ.
```powershell
$workspaceUser = "YOUR_WORKSPACE_USER"
$repoFolder = "YOUR_GIT_FOLDER"
$payload = @{
  environments = @(@{
    environment_key = "serverless"
    spec = @{
      environment_version = "3"
      dependencies = @("-r /Workspace/Users/$workspaceUser/$repoFolder/requirements.txt")
    }
  })
  tasks = @(@{
    task_key = "pipeline"
    environment_key = "serverless"
    notebook_task = @{
      notebook_path = "/Users/$workspaceUser/$repoFolder/notebooks/pipeline_run"
      source = "WORKSPACE"
      base_parameters = @{
        batch_id = "YOUR_BATCH_ID"
        incident_id = "YOUR_INCIDENT_ID"
        diagnostic_cutoff_utc = "2030-04-15T14:20:00Z"
        window_start_utc = ""
        window_end_utc = ""
        manifest_version = "YOUR_NEW_MANIFEST_VERSION"
        project_src_path = "/Workspace/Users/$workspaceUser/$repoFolder/src"
      }
    }
  })
} | ConvertTo-Json -Depth 10 -Compress

databricks jobs submit `
  --profile YOUR_APPROVED_PROFILE `
  --run-name YOUR_UNIQUE_RUN_NAME `
  --json $payload
```

Thay cutoff mẫu bằng UTC cố định trong incident. Với full-run, để hai widget window trống như trên; giữ nguyên batch, incident, cutoff, manifest version, source path, notebook đã đồng bộ và dependency reference cùng một lượt chạy. Xác nhận hoàn tất từ kết quả notebook **và** các lần đọc bền vững dưới đây; trạng thái Jobs thành công khi chưa đọc lại chưa đủ chứng minh pipeline hoàn tất.

S02-T23 records a successful first full run and same-input no-op rerun; the runtime Jobs outputs were independently corroborated in the assigned review. The runtime binding was a matching synced Git-folder snapshot, the `notebooks/pipeline_run` workspace notebook, Serverless environment v3, and `-r <workspace-repo>/requirements.txt`. See [successful full-run evidence](../artifacts/sprint-2/s02-t23/safe-increment.md), [strict-resume evidence](../artifacts/sprint-2/s02-t23/strict-resume.md), and [final synced-workspace verification](../artifacts/sprint-2/s02-t23/final-sync-verify.md). These are historical records, not values to copy to another workspace; the broader task review retained an unresolved resume-criterion limitation.

Để kiểm tra rerun, gửi lại cùng parameters sau lần chạy đầu; xác nhận `status=COMPLETE`, `executed_stages=[]`, và bốn stage `ALREADY_COMPLETE`. So sánh readback với baseline trước chạy: rowset/hash, manifest corpus và hash file không đổi. Cutoff muộn hơn là snapshot Gold incremental riêng, không phải exact rerun; xem §5.

Chi tiết setup và guard end-to-end nằm trong hướng dẫn này; [runbook người học](sprint-2-data-runbook.md) liên kết tới đây thay vì lặp lại cấu hình notebook.

Thay cutoff mẫu bằng UTC cố định trong incident. Với late-arrival, chạy cutoff ban đầu rồi dùng cùng batch/manifest với cutoff muộn hơn availability; chỉ Gold được thêm snapshot, còn Bronze/Silver/corpus phải `ALREADY_COMPLETE`. Đọc lại cả hai cutoff và so rowset theo khóa/count/hash trước rerun. Nếu stage lỗi, dừng để audit trạng thái bền vững; chỉ replay sau khi xác minh và gỡ nguyên nhân riêng trong fixture do chính phép thử tạo, không retry mù hoặc thay widget, manifest hay code ref.


Fixture lỗi ở lần thử trước vẫn có 3 nguồn Silver `PARTIAL` và 20 quarantine (10 `MISSING_FOREIGN_REFERENCE`, 4 `OVERLAPPING_DEPENDENCY_INTERVAL`, 6 `OVERLAPPING_SERVICE_INTERVAL`), không có Gold/corpus; parent báo `PipelineStageError: gold stage failed`, không lấy được child traceback. Audit read-only xác nhận Gold guard yêu cầu nguồn liên quan `SILVER_COMPLETE`. Fixture đó không được retry. Fixture an toàn mới dùng đúng sáu service và bốn dependency hiện có, cùng `valid_from_utc`/`source_version`; Silver chấp nhận topology đã chia sẻ và toàn bộ foreign refs, còn các row nghiệp vụ mới hoàn tất không quarantine.

## 0. Cài dependency trên notebook compute

`requirements.txt` ở gốc repo chỉ khai báo `pydantic>=2.11,<3`, là thư viện Python ngoài runtime cần cho package (kể cả khi import package trong notebook). Spark/PySpark và `dbutils` thuộc môi trường Databricks; không thêm `pyspark` vào file này vì cài PySpark trên serverless có thể làm hỏng phiên. Phụ thuộc được phân phối từ PyPI mặc định; file hiện không cấu hình nguồn package riêng.

Sau khi mở notebook đã đồng bộ trong Git folder, dùng **Serverless** compute tiêu chuẩn và cài dependency qua giao diện notebook:

1. Mở bảng **Environment** bên phải notebook.
2. Trong **Dependencies**, thêm tham chiếu requirements theo đường dẫn workspace tuyệt đối, thay `<user>` và `<repo-folder>` bằng đường dẫn Git folder thực tế:

   ```text
   -r /Workspace/Users/<user>/<repo-folder>/requirements.txt
   ```

3. Chọn **Apply**. Databricks cài dependency rồi khởi động lại Python process; chạy lại các cell từ đầu trong phiên mới. Nếu môi trường chỉ cho phép chọn dependency riêng lẻ, thêm `pydantic>=2.11,<3` trực tiếp.

Không dựa vào cài package trên máy local, `%pip` trong cell hay môi trường chia sẻ khác cho bước này. Với Shared Serverless, dependency được quản lý riêng qua `pyproject.toml`; hướng dẫn này áp dụng cho notebook-scoped Serverless environment.

Trong phiên sạch sau khi Apply, chạy kiểm tra import/version sau cell bootstrap đã thêm thư mục `src` vào `sys.path` (các notebook pipeline thực hiện việc này):

```python
import pydantic
from synthetic_incidents.config import GeneratorConfig

print(f"pydantic={pydantic.__version__}")
print(f"project import={GeneratorConfig.__name__}")
```

Kết quả xác nhận import/version trong phiên workspace hiện tại; T23 vẫn sở hữu xác nhận cài/import trên workspace sạch cùng lần chạy notebook thực tế. Tham khảo [Databricks serverless environment documentation](https://docs.databricks.com/aws/en/compute/serverless/dependencies) cho cài dependency qua Environment pane và định dạng tham chiếu `-r`.

## 1. Điều kiện và đường dẫn cố định

- Runtime đích là notebook serverless trên workspace đã xác minh ở T14; identity notebook phải sở hữu các bảng Bronze do chính pipeline tạo.
- Staged fixture nằm trong managed Volume đã được duyệt ở `bronze_layer` (`incident_corpus`, dùng chung với corpus theo prefix riêng):

  ```text
  /Volumes/ai_incident_commander/bronze_layer/incident_corpus/fixtures/<batch_id>/
  ```

  Prefix `fixtures/` là vùng staging dành riêng cho batch, **không phải** corpus. T22 upload đúng các file trong manifest vào prefix này khi quyền ghi đã được phép. Notebook Bronze **không tạo Volume**; nếu Volume hoặc thư mục batch không tồn tại, notebook dừng và báo lỗi thay vì đổi sang Volume, catalog hay schema khác. Corpus (T19) phải đọc theo URI trong manifest, không quét `fixtures/` hay toàn bộ Volume.
- Không đặt evaluator, nhãn, rubric, secret, file `.env` hay tài liệu corpus trong staged fixture. Manifest là allowlist: file lạ trong thư mục batch bị từ chối.
- Đường code trong repo được notebook tìm tương đối từ thư mục làm việc hoặc từ tham số `project_src_path`; không hard-code email hay đường dẫn máy cá nhân.

## 2. Tạo staged fixture ở local

### Sinh raw trên compute (đường hiện hành)

Entrypoint: `notebooks/raw_generate.py`, chạy trên compute serverless từ Databricks Git folder đã đồng bộ SHA (theo [runbook đồng bộ Git](git-sync-runbook.md)). Notebook không nhận dữ liệu từ máy dev: nó sinh dataset trong bộ nhớ trên compute từ các widget `scenario` (`walkthrough-a` cho v1, `fleet-v2` cho v2), `seed`, `scenario_clock_utc`, `traffic_scale` (mặc định trong notebook: seed `20261212`, clock `2030-04-15T14:20:00Z`, traffic scale `1.0`), ghi staged fixture vào thư mục tạm cục bộ rồi upload từng file bằng `dbutils.fs.put(..., overwrite=False)` vào `/Volumes/ai_incident_commander/bronze_layer/incident_corpus/fixtures/<batch_id>/`. Nếu thư mục batch đã tồn tại, notebook chỉ đọc lại và đối chiếu, không ghi đè — chạy lại cùng pin dùng để kiểm tra không có delta ngoài hợp đồng. Cuối lượt, notebook đọc lại bằng manifest/hash và từng record rồi mới báo thành công; output chỉ gồm metadata, đếm theo source và SHA-256 của file, không gồm nội dung bản ghi. Định dạng thư mục/manifest xuất ra giống hệt cấu trúc ở phần dưới.

Đường lệnh local dưới đây là đường cũ trước S09, giữ làm tham chiếu định dạng fixture; không dùng để tạo batch chạy mới:

Lệnh này chỉ sinh input local; không kết nối Databricks và không upload:

```powershell
uv run python -m synthetic_incidents stage-fixture `
  --scenario walkthrough-b `
  --seed 720716 `
  --scenario-clock-utc 2030-04-15T14:20:00Z `
  --traffic-scale 1.05 `
  --output-dir data/generated/staged/YOUR_LOCAL_FIXTURE_DIR
```

- Thư mục đích phải trống; lệnh không trộn fixture mới vào fixture cũ.
- Thư mục local có thể đặt tên tùy ý; khi upload, prefix Volume phải dùng đúng `batch_id` trong manifest. Tạo lại cùng scenario/seed/clock/scale cho cùng batch và cùng byte.
- Lệnh in batch ID, `logical_sha256` và đường dẫn manifest.

Lệnh minh họa dùng cùng scenario clock với topology Silver hiện có, seed mới và `traffic_scale` khác mặc định. Generator giữ nguyên environment/service/edge keys và `valid_from_utc`; config mới làm batch/source IDs khác, còn service/dependency content vẫn khớp hash hiện có. Chỉ dùng cách này khi preflight runtime xác nhận natural key, `source_version`, interval và endpoint cùng khớp. Vì interval cũ mở đến vô hạn, đổi clock lên trước sẽ gây overlap; nếu kiểm tra không khớp thì dừng, không chỉnh dữ liệu hay lách contract.


Cấu trúc đầu ra:

```text
<output-dir>/
  manifest.json
  sources/
    alert_event.jsonl
    document_version.jsonl
    ...
```

`manifest.json` ghi batch, scenario/seed/clock/traffic scale, `config_sha256`, contract/generator version, `logical_sha256`, số record/document, số record theo source và danh sách file với `source_name`, `record_count`, `size_bytes`, `sha256`.

Mỗi dòng `<source>.jsonl` là một JSON object với `source_name`, `source_record_id`, `source_version`, `source_available_at_utc`, `payload_json` (payload gốc) và `payload_sha256`. Reader kiểm cả hash file, hash payload, thứ tự canonical của timestamp, khóa trùng, số lượng và `logical_sha256` trước khi chạm Bronze.

Mỗi file staged phải nhỏ hơn 1 MiB vì notebook đọc bằng `dbutils.fs.head`; fixture nhỏ của dự án hiện thấp hơn giới hạn này rất nhiều. Nếu cần fixture lớn hơn, phải mở rộng reader có kiểm soát thay vì nới guard âm thầm.

## 3. Chạy notebook Bronze

Notebook: `notebooks/bronze_ingest.py` (Databricks source notebook). Tham số:

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Batch cần nạp, dạng `batch-<24 hex>`. |
| `staged_fixture_root` | Không | Để trống để dùng đúng đường dẫn cố định của batch; nếu truyền phải khớp chính xác đường dẫn đó. |
| `project_src_path` | Không | Thư mục `src` của repo đã đồng bộ cùng notebook; nếu trống, notebook tìm `synthetic_incidents` từ thư mục làm việc. |

Trình tự notebook:

1. Kiểm `batch_id`, dựng đường dẫn Volume và đọc manifest + toàn bộ source file vào bộ nhớ sau khi đối chiếu hash.
2. Dựng lại `GeneratorConfig`/dataset, kiểm `config_sha256`, `batch_id`, logical hash, contract/generator version và `validate_dataset`.
3. Kiểm inventory `ai_incident_commander.bronze_layer`: schema phải tồn tại; bảng hiện có phải là managed Delta, đúng owner, đúng comment marker và đúng schema cột. Đích sai hoặc object lạ bị từ chối trước khi tạo/ghi.
4. Đọc row batch hiện có và đối chiếu khóa/hash. Metadata batch khác, payload khác hash, cùng source key/version nhưng payload khác ở bất kỳ batch nào, hoặc status `FAILED`/không hợp lệ đều dừng trước khi ghi.
5. Chỉ tạo bảng còn thiếu trong hai bảng được duyệt; không tạo bảng khác, không sửa grants.
6. MERGE insert-only cho batch manifest và source record. Replay cùng fixture không thêm bản sao; bỏ qua merge khi mọi row đã khớp.
7. Đọc lại toàn bộ batch, yêu cầu không thiếu/không thừa/không đổi payload hoặc hash.
8. Chỉ cập nhật `status='BRONZE_COMPLETE'` cho các row còn `STARTED`. Replay sau Silver/Gold không hạ hoặc ghi đè trạng thái đã tiến.
9. Trả JSON qua `dbutils.notebook.exit` sau khi đọc lại trạng thái cuối.

Kết quả thành công có dạng:

```json
{
  "batch_id": "batch-...",
  "inserted_manifest_rows": 10,
  "inserted_record_rows": 211,
  "logical_sha256": "...",
  "record_count": 211,
  "reused_record_rows": 0,
  "source_count": 10,
  "status": "BRONZE_COMPLETE"
}
```

- `inserted_*` là số row theo kế hoạch ghi sau khi đối chiếu trạng thái hiện có; replay khớp hoàn toàn trả `0`.
- `status` được đọc lại từ bảng, không suy ra từ việc notebook đã chạy. `PARTIAL`/`SILVER_COMPLETE`/`GOLD_COMPLETE` là trạng thái đã tiến, không bị Bronze ghi đè.
- Nếu các row của cùng batch báo status khác nhau, notebook dừng thay vì báo thành công mơ hồ.

## 4. Chạy notebook Silver

Notebook: `notebooks/silver_normalize.py` (Databricks source notebook). Chạy sau khi notebook Bronze đã ghi xong đúng `batch_id`. Đồng bộ notebook cùng thư mục `src/synthetic_incidents` lên workspace; không chạy lệnh local hoặc SQL Statements API để thay cho bước biến đổi này.

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Batch đã có manifest Bronze với trạng thái `BRONZE_COMPLETE` hoặc trạng thái Silver đã tiến triển hợp lệ. |
| `project_src_path` | Không | Thư mục `src` của repo đã đồng bộ cùng notebook; nếu trống, notebook tìm package từ thư mục làm việc. |

Trước khi chạy, bảo đảm `ai_incident_commander.bronze_layer` và `ai_incident_commander.silver_layer` tồn tại, notebook identity có quyền cần thiết, và các bảng có comment/schema không phù hợp sẽ bị từ chối. Notebook không tạo schema, đổi namespace, grants hoặc thay object hiện có.

Trình tự thực thi:

1. Đặt session Spark timezone thành UTC để giá trị TIMESTAMP đọc từ Bronze được diễn giải thống nhất.
2. Đọc manifest và `source_record` đúng `batch_id`; yêu cầu manifest hoàn chỉnh, count khớp và mọi source key được đối chiếu với các bản cùng khóa/version từ batch hoàn tất khác. Không đọc fixture từ Volume thay cho Bronze.
3. Kiểm inventory Bronze/Silver, owner hiện tại, managed Delta, ownership marker và thứ tự/schema/nullability cột trước khi ghi. Schema hoặc object đích không hợp lệ là lỗi dừng, không có fallback.
4. Dùng normalizer/contract Silver hiện có để kiểm payload/hash, khóa, version, timestamp có offset, nội dung nghiệp vụ, hash chuẩn hóa, foreign reference, cardinality và khóa trùng. Bản sao cùng source key/version/hash được khử trùng lặp; xung đột payload/version hoặc nghiệp vụ bị cách ly theo rule của contract.
5. Giữ riêng `event_time_utc` và `source_available_at_utc`; dữ liệu đến muộn vẫn giữ event time gốc và thời gian khả dụng riêng, không loại bỏ chỉ vì event đến sau.
6. Tiền kiểm tra business key/version và key/rule quarantine trước ghi. Chỉ thêm hàng bằng `MERGE` insert-only vào các bảng Silver/`quarantine_record` đã duyệt; cùng khóa với hash hay lineage khác dừng thay vì sửa hàng cũ.
7. Cập nhật trạng thái/quarantine count cho đúng batch sau khi ghi, rồi đọc lại business hash, quarantine lineage và trạng thái để xác minh. Replay không tạo bản sao hoặc sửa các hàng đã có.

Thành công trả JSON, ví dụ:

```json
{
  "batch_id": "batch-...",
  "normalized_count": 210,
  "quarantined_count": 1,
  "source_count": 211,
  "status": "PARTIAL"
}
```

`PARTIAL` có nghĩa một hay nhiều source key bị cách ly; kết quả `SILVER_COMPLETE` có thể không chứa lỗi. Quarantine giữ source key, batch, payload hash, availability/ingest time, rule code và chi tiết; không chép payload gốc sang bảng cách ly. Các status/count được ghi theo từng source trong manifest Bronze của chính batch và được kiểm đọc lại.

## 5. Chạy notebook Gold

Notebook `notebooks/gold_publish.py` công bố một snapshot timeline cho incident và cutoff được chỉ định, dùng `GoldPublisher`/`GoldDiagnosticReader` cùng guard Silver/Gold hiện có. Đồng bộ notebook và package `src` lên workspace; không dùng CLI local hoặc SQL Statements API để thay cho biến đổi notebook.

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `incident_id` | Có | Incident trong Silver đã chuẩn hóa. |
| `diagnostic_cutoff_utc` | Có | ISO-8601 có `Z` hoặc offset số; timestamp không có timezone bị từ chối. |
| `window_start_utc` | Không | Biên đầu cửa sổ event; nếu truyền phải truyền cả hai biên. |
| `window_end_utc` | Không | Biên cuối cửa sổ event; dùng khoảng `[start,end)`, cả hai biên phải nằm trong incident window. |
| `project_src_path` | Không | Thư mục `src` đồng bộ cùng notebook; nếu trống, notebook tìm package từ thư mục làm việc. |

Đặt Spark session timezone về UTC trước các thao tác dữ liệu. Notebook chỉ đọc Silver của incident/environment và service/dependency đang hiệu lực; mọi evidence ngoài incident yêu cầu link với đúng source name/ID/version. Chọn version source mới nhất có `source_available_at_utc <= diagnostic_cutoff_utc` trước khi lọc event window. Availability đúng bằng cutoff được tính; event ở `window_start_utc` được tính, event ở `window_end_utc` bị loại. Ingest time chỉ để truy nguyên, không điều khiển visibility.

Gold giữ một row cho từng observation, không join chéo loại evidence. Các cột source name/record/version/batch, payload/business hash và thời gian cùng nối row Gold về Silver rồi Bronze. Missing telemetry được trả như coverage gap, không tạo row/giá trị zero. Snapshot cùng incident/cutoff chỉ được chèn; replay giống hệt là no-op, còn thay đổi tập evidence hoặc lineage làm phát sinh conflict thay vì sửa lịch sử. Dùng cutoff mới để xem evidence đến muộn. Kết quả notebook chỉ chứa scope/count/gap và observations theo contract; không có nhãn evaluator, rubric hay expected-answer.

Notebook dừng nếu thiếu incident/evidence hợp lệ, Silver source batch chưa `SILVER_COMPLETE`, context mơ hồ/không nhất quán, schema/owner/target không đạt guard hoặc snapshot cũ bị thay đổi. Không tạo schema, đổi namespace, sửa bảng cũ hay thay thế bằng nguồn khác.

Kết quả JSON sau publish và read-back xác nhận `timeline_count`, số lượng theo evidence type, scope service, cửa sổ và loại telemetry không quan sát được. Đọc đường chạy có điều kiện, provenance và truy vấn đối chiếu Gold → Silver → Bronze trong [hợp đồng dữ liệu](synthetic-incident-data-contract.md). Test local không xác minh Delta/Spark/Unity Catalog runtime; T23 sở hữu lần chạy/rerun thật.

## 6. Chạy notebook công bố corpus

Notebook `notebooks/corpus_publish.py` đọc đúng một batch `SILVER_COMPLETE` từ Bronze/Silver, không đọc file staging. Đồng bộ notebook cùng package `src` lên workspace; chạy sau khi Silver đã hoàn tất.

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Batch Bronze có manifest `document_version` duy nhất ở trạng thái `SILVER_COMPLETE`. |
| `manifest_version` | Có | Version của allowlist Gold; dùng lại cùng giá trị để replay. |
| `project_src_path` | Không | Thư mục `src` đã đồng bộ; nếu trống, notebook tìm package từ thư mục làm việc. |

Notebook đặt Spark session timezone thành UTC, kiểm tra schema/owner Silver và Gold, rồi nối `document_version` Silver về đúng khóa/hash của batch Bronze đã chọn. Chỉ `RUNBOOK` và `POSTMORTEM` được lập kế hoạch; URI luôn nằm trong `/Volumes/ai_incident_commander/bronze_layer/incident_corpus` và chứa document version, source version cùng content SHA-256.

Trong pipeline fleet v2 (§10), notebook này được gọi như stage `publish-corpus` ngay sau Silver của batch chính với selector pinned `(batch_id, retrieval-corpus-v2)`, rồi stage `materialize-chunk` cắt 888 chunk theo cấu hình S03 từ snapshot đã đọc-lại; đường v1 chạy notebook này trực tiếp như mô tả ở đây vẫn giữ nguyên.

Trình tự publication giữ tính bất biến:

1. Tiền kiểm tra manifest hiện tại, schema/owner và mọi row có cùng business key; dữ liệu cùng key nhưng metadata khác gây conflict trước khi ghi file.
2. Ghi từng URI bằng `dbutils.fs.put(..., overwrite=False)`. Nếu URI đã tồn tại, chỉ chấp nhận khi đọc đúng URI và bytes khớp; không thay file cũ.
3. Đọc lại từng file từ URI chính xác và so hash UTF-8 với nội dung Silver.
4. Chỉ sau khi file kiểm tra xong mới tạo nếu thiếu và insert-only merge Gold manifest; sau đó đọc lại rowset và lineage để xác nhận batch/version.

Kết quả JSON chỉ trả batch, manifest version, số tài liệu, Volume URI và tên manifest; corpus không chứa evaluator, không tạo retrieval index và không quét staging/Volume. Notebook không tạo hoặc đổi Volume; nếu managed Volume đích không tồn tại, owner/type/comment không đúng, hoặc quyền đọc/ghi thiếu, stage dừng. Chạy lại cùng batch/version giữ file và manifest cũ, không nhân bản row. Local tests không chứng minh thao tác UC/Volume thật; workspace chạy/rerun thuộc gate riêng.

Kiểm tra adapter exact-path, non-overwrite và conflict bằng:

```powershell
uv run pytest tests/test_spark_corpus.py tests/test_corpus.py -q
```

T23 xác minh notebook trực tiếp trong workspace; không thay runtime check bằng CLI local hoặc SQL Statements API.

## 7. Chạy toàn luồng bằng một notebook

Notebook `notebooks/pipeline_run.py` là điểm vào mặc định cho cả bốn stage. Notebook gọi các notebook cùng thư mục bằng `dbutils.notebook.run`; không tạo hoặc giả định Jobs/Workflows, cluster hay lịch chạy.

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Batch staged fixture/Bronze; dùng cho Bronze, Silver và corpus. |
| `incident_id` | Có | Incident cho snapshot Gold. |
| `diagnostic_cutoff_utc` | Có | ISO-8601 có offset; dùng cho Gold. |
| `window_start_utc`, `window_end_utc` | Không | Đi cùng nhau; cửa sổ `[start,end)` cho Gold. |
| `manifest_version` | Có | Version allowlist retrieval của corpus. |
| `project_src_path` | Không | Thư mục `src` đồng bộ; truyền cho mọi stage con. |

Bronze không nhận override `staged_fixture_root` trong luồng này: nó dùng đúng đường dẫn cố định suy từ `batch_id` mà T22 đã stage. Chạy riêng notebook Bronze nếu cần chỉ định đường dẫn khác.

Tiến độ được suy ra từ output bền vững, không dùng file trạng thái riêng:

| Stage | Bằng chứng hoàn tất |
| --- | --- |
| Bronze | Manifest batch có status đã tiến (`BRONZE_COMPLETE`/`SILVER_COMPLETE`/`GOLD_COMPLETE`/`PARTIAL`), không còn `STARTED`. |
| Silver | Mọi source của batch ở `SILVER_COMPLETE`, `GOLD_COMPLETE` hoặc `PARTIAL`. |
| Gold | Timeline có snapshot cho đúng incident/cutoff và `GoldDiagnosticReader` đọc lại khớp context Silver hiện tại. |
| Corpus | Manifest retrieval khớp plan Silver cho đúng batch/version và từng file content-addressed đọc lại đúng hash. |

Trình tự:

1. Kiểm widget, batch ID, offset UTC và cặp window trước khi chạy stage.
2. Với từng stage theo thứ tự Bronze → Silver → Gold → corpus, đọc bằng chứng bền vững. Stage đã hoàn tất được bỏ qua, không ghi lại.
3. Chạy stage chưa hoàn tất qua `dbutils.notebook.run` với đúng tham số của stage đó; mọi stage dùng cùng batch, target và manifest version.
4. Đọc lại bằng chứng sau khi notebook con thoát. Nếu output chưa tiến, dừng ngay thay vì tin exit JSON.
5. Chỉ in và trả `status: COMPLETE` sau khi cả bốn stage đã kiểm chứng.

Khi lỗi, notebook in JSON có `status: FAILED`, `failed_stage`, `executed_stages`, `already_complete_stages` và lỗi gốc, rồi raise để lượt chạy hiển thị thất bại. Sửa nguyên nhân và chạy lại **cùng widget** để tiếp tục từ stage chưa hoàn tất; không xóa bảng, không sửa snapshot Gold, không đổi batch/manifest để che lỗi. Batch `FAILED` hoặc status lạ là lỗi trạng thái: đọc bảng để điều tra thay vì chạy lại mù.

Không dùng notebook này để đọc evaluator/rubric; nó chỉ đọc các bảng dự án và tham số widget. SQL Editor chỉ đọc để kiểm chứng; CLI local chỉ sinh fixture và chạy test/legacy verification.

## 8. Giao diện giữa các stage

- **Batch và manifest:** `pipeline_run` truyền cùng `batch_id` cho Bronze, Silver và corpus, cùng `manifest_version` cho corpus; không stage nào tự chọn batch khác. Staged fixture manifest vẫn là nguồn khóa/hash của Bronze.
- **Target:** mỗi stage dùng FQN cố định `ai_incident_commander.<schema>.<object>` và tự kiểm owner/marker/schema; không có tham số đổi catalog, schema hay Volume. Đích sai là lỗi dừng, không fallback.
- **Corpus:** chỉ đọc document Silver được allowlist và ghi manifest retrieval. Không quét `incident_corpus/fixtures`, không glob toàn bộ Volume, không dùng staged fixture làm corpus. Consumer retrieval đọc đúng snapshot `(batch_id, manifest_version)` và tuân theo [hợp đồng chứng cứ](retrieval-evidence-contract.md); notebook pipeline không chạy retrieval/index.
- **Đọc snapshot:** retrieval dùng [notebook riêng](retrieval-snapshot.md) với cặp `batch_id`/`manifest_version` tường minh; notebook đó chỉ đọc manifest và URI được allowlist, không nằm trong luồng ghi của `pipeline_run`.
- **Baseline retrieval:** [notebook baseline](retrieval-baseline.md) chạy sau bước đọc snapshot, dùng chung snapshot đã xác minh và không nằm trong luồng ghi; pipeline không tạo index hay bảng truy hồi.
- **Chunking retrieval:** [notebook chia đoạn](retrieval-chunking.md) đọc lại đúng snapshot, sinh span/hash/ID ổn định và so document với chunk trên cùng query, cutoff, `k`, filter và ranking; không ghi bảng, không tạo index và không tính điểm chất lượng.
- **Chiếu metadata:** [notebook chiếu metadata](retrieval-metadata.md) dùng chung snapshot và chỉ số đoạn, sao chép có chọn lọc trường manifest phục vụ tìm/lọc/truy nguồn, không lọc, không cộng điểm và không đổi thứ tự; không nằm trong luồng ghi của `pipeline_run`.
- **Lọc ứng viên:** [notebook lọc](retrieval-filters.md) áp availability/hiệu lực và filter scope trước xếp hạng trên cùng snapshot, so filter-only với scope rộng và mô phỏng lọc sau xếp hạng; không trả đoạn ngoài scope, không tạo index hay bảng.
- **Xếp hạng:** [notebook ranking](retrieval-ranking.md) chạy pass thứ hai trên đúng tập ứng viên đã lọc, đổi mỗi lần một chiến lược giải thích được với tie-break cố định; không sinh ứng viên, không cộng chứng cứ overlap, không gọi native reranker hay tính metric chất lượng.
- **Nguồn Delta có điều kiện:** [notebook chuẩn bị nguồn](retrieval-delta-source.md) dựng bảng đoạn Delta do dự án sở hữu từ cùng snapshot/chunk/metadata, kiểm CDF, khóa `unit_id` duy nhất, cột đồng bộ tối thiểu và chặn trộn snapshot hoặc query khi index chưa sync đúng version; mặc định dry run, không tạo endpoint/index hay gọi sync/query.
- **Trạng thái:** exit JSON của notebook con là tín hiệu để báo cho người đọc, nhưng quyết định tiếp tục/hoàn tất dựa trên đọc lại bảng, manifest và file.
- **Evaluator:** không đưa evaluator, rubric hay nhãn vào notebook, staged fixture, Volume, log hay export.

## 9. Kiểm thử local và giới hạn

```powershell
uv run pytest tests/test_pipeline_notebook.py tests/test_databricks_pipeline.py tests/test_spark_corpus.py tests/test_corpus.py tests/test_databricks_spark_sql.py -q
```

Các test orchestration kiểm thứ tự stage, dùng chung batch/manifest, bỏ qua stage đã hoàn tất, dừng ở stage lỗi, không báo `COMPLETE` khi output chưa kiểm chứng, và resume sau lỗi. Test adapter kiểm đọc status batch, snapshot Gold, manifest/file corpus và parse exit JSON của notebook con. Test adapter corpus kiểm URI ghi/đọc chính xác, replay không ghi đè, phát hiện conflict và metadata Volume cố định. Test local không xác minh Spark SQL, Delta DDL/MERGE, metadata UC, quyền, identity hay hành vi runtime ở quy mô lớn; T23 sở hữu chạy và rerun thật, vì vậy local test không thay thế được gate đó.


## 10. Chạy pipeline cấu trúc fleet v2 (24 incident, 36 cutoff)

Notebook `notebooks/fleet_pipeline_run.py` chạy batch fleet 24 incident qua các stage đã được guard sẵn có, theo đúng thứ tự dưới đây. Đây là đường chạy cho batch `fleet-v2` seed 42 (`batch-2bb0f3dad240ec06a2c4dc81`, 32.024 record phân biệt gồm 108 hàng corpus `document_version`); notebook `pipeline_run` ở §7 giữ nguyên cho luồng v1 một incident/cutoff. Lần materialize thật trên workspace thuộc bước live riêng sau checkpoint; tài liệu này chỉ mô tả cách chạy và kỳ vọng đọc-lại, không khẳng định đã chạy live.

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Batch fleet đã stage vào Volume theo đúng §2 (prefix `fixtures/<batch_id>/`). |
| `manifest_version` | Không | Selector corpus pinned `retrieval-corpus-v2`; giá trị này bật hai stage publish-corpus + materialize-chunk sau Silver. Để trống thì chỉ chạy các stage cấu trúc (ledger ghi `null`). Giá trị khác không được chấp nhận khi bật stage corpus. |
| `project_src_path` | Không | Thư mục `src` đã đồng bộ cùng notebook; truyền cho mọi notebook con. |

Trước khi ghi, notebook đọc và xác minh toàn bộ staged fixture (manifest, hash từng file, logical hash, số record theo nguồn phải khớp ledger 32.024). Sau đó mọi bước đều đọc lại trạng thái bền vững từ bảng dự án; exit JSON của notebook con không bao giờ tự chứng minh tiến độ. Chạy lại cùng widget là resume: bước đã kiểm chứng được bỏ qua, không ghi lại.

Thứ tự bước và kỳ vọng đọc-lại:

1. **Bronze primary.** Notebook con `bronze_ingest` nạp 32.024 record phân biệt. Đọc lại `ingest_batch`: đủ 11 nguồn, `received_count` từng nguồn đúng ledger (alert 264, deployment 72, document 108, incident 24, incident_event 144, evidence_link 672, log 864, metric 29.592, service 8, dependency 12, trace_span 264).
2. **Replay.** 348 lượt giao thứ hai (300 metric đầu theo khóa canonical + 2 log đầu của mỗi incident) được nạp lại qua cùng guard Bronze: cùng khóa/version/hash thì không chèn thêm (kỳ vọng inserted 0, reused 348); cùng khóa khác hash là conflict và dừng luồng trước Silver.
3. **Silver primary.** Chỉ chấp nhận trạng thái thiết kế: `trace_span` là `PARTIAL` với đúng 24 quarantine `MISSING_FOREIGN_REFERENCE`, mọi nguồn khác `SILVER_COMPLETE` với 0 quarantine, tổng valid 32.000. Mọi lệch khác về số lượng, rule hay nguồn đều là lỗi dừng, không phải thành công. Kiểm này đọc cả `quarantine_record` chứ không chỉ status.
4. **Publish corpus (`publish-corpus`).** Stage chạy notebook con `corpus_publish` hiện có với `(batch_id, manifest_version=retrieval-corpus-v2)`: chỉ 108 hàng Silver `document_version` của batch chính được lập kế hoạch (kind chỉ `RUNBOOK`/`POSTMORTEM`, content ≤ 1 MiB, `published_at ≤ source_available`, hash/URI/ownership guard giữ nguyên), ghi từng file vào Volume quản lý theo URI content-addressed không overwrite, đọc lại từng file theo hash và insert-only manifest Gold. Đọc-lại kỳ vọng: đúng 108 file và 108 manifest row dưới selector `(batch_id, retrieval-corpus-v2)`; snapshot phải `VERIFIED` toàn bộ (không hàng unverified/replay gộp). File/manifest v1 không bị đụng tới. Ledger ghi một dòng đọc-lại cho từng tài liệu (document/version/source version, kind, content hash, URI).
5. **Materialize chunk.** Từ snapshot đã kiểm chứng, chunk được cắt theo cấu hình S03 đã pin: `section` / `max_bytes=600` / `overlap=0` / `boundary=utf8`, giữ heading path và span byte nửa mở, `document_key`/hash ổn định. Kỳ vọng đúng 888 chunk trên 108 file (64 `document_id`, 528 section theo heading cấp 1–3); phủ span từ byte 0 đến hết file không hở byte, mọi chunk UTF-8 hợp lệ, và dựng lại lần hai ra inventory giống hệt (rerun tất định). Stage này không over-fetch/ghép trong agent, không tạo index/embedding. Ledger ghi số chunk theo từng tài liệu và `unit_config_sha256`. Chi phí lấy đủ bộ span quyết định (byte và token `bytes_div_4_ceil_v1` của các unit cần thiết, gồm 12 file dài vượt ngân sách 8.192 byte) chỉ được đo offline ở bằng chứng task, không đổi hành vi agent.
6. **Correction Bronze + Silver (batch riêng).** 24 bản sửa `latency_ms` ở `source_version` 2, một bản cho mỗi incident, `source_available_at_utc = C1 + 30 phút` thật, được nạp như batch riêng có ID suy ra tất định từ batch chính (`batch-<sha256("fleet-correction:<primary>")[:24]>`) rồi Silver hóa riêng (`SILVER_COMPLETE`, 24 row, 0 quarantine). Batch chính và tổng 32.000 + 24 của nó không bị sửa; dòng Gold truy lineage về cả hai batch. Vì snapshot Gold là bất biến, correction phải vào Silver trước vòng Gold ở bước 7.
7. **Gold theo vòng lặp 36 cutoff.** Với từng cặp `(incident_id, cutoff)` — 24 cutoff chính C1 và 12 cutoff phụ C2 — notebook publish snapshot, đọc lại bằng `GoldDiagnosticReader` và ghi một dòng ledger riêng cho từng cặp (số row, evidence counts, hash snapshot, telemetry thiếu tường minh). Một lần chạy `SUCCESS` không đại diện cho 36 cặp. Gold chỉ dùng nguồn `PARTIAL` khi plan khai báo đúng breakdown quarantine kỳ vọng ở bước 3 và preflight đối chiếu cả `quarantined_count` trong manifest lẫn số đếm trong `quarantine_record`; không khai báo (đường v1 mặc định) thì guard vẫn đòi `SILVER_COMPLETE` như cũ.

Kiểm chứng correction đi cùng vòng lặp: tại C1, version nhìn thấy của mẫu đã sửa là 1; tại C2 (`= C1 + 30 phút`, đúng mốc available nên tính là nhìn thấy) là 2. Đây là phép chọn version theo as-of trên context Silver mà Gold áp dụng trước khi lọc evidence liên kết incident; mẫu đã sửa không tự nó là evidence được link trong timeline. Sai lệch ở bất kỳ incident nào dừng luồng trước khi publish Gold.

Giới hạn: telemetry thiếu ở một cutoff được báo như gap tường minh trong ledger, không điền 0. Notebook không đọc nhãn/evaluator, không tạo bảng/schema/Volume mới và không đổi namespace khi thiếu quyền. Test local (`tests/test_fleet_pipeline.py`, `tests/test_fleet_corpus_publish.py`) chứng minh thứ tự/resume của cả bảy stage, 108 file/108 manifest row/888 chunk với fake Volume/SQL store và builder thật, selector v2 và regression selector v1; hành vi Spark/Delta thật trên workspace vẫn là gate của lần chạy live (T13b), task này không ghi lên Databricks.

## 11. Validate cấu trúc local cho fixture v1 và fleet v2

Trước khi stage hoặc publish, chạy validator local để cổng cấu trúc quyết định trên plan đã sinh (không cần workspace, không ghi dữ liệu nào):

```powershell
uv run python -m synthetic_incidents validate-fixtures --seed 42 --output-dir artifacts/fixture-validation
```

Lệnh sinh batch fleet v2 và ba fixture v1 (walkthrough-a/b/c) đúng seed/config đã truyền, rồi kiểm tra: định danh tất định theo seed/config; số lượng từng bảng (32.024 hàng thô phân biệt, 32.000 valid, 24 quarantine `trace_span`/`MISSING_FOREIGN_REFERENCE`, 36 cutoff Gold, 64 tài liệu/108 file/528 section/888 chunk); toàn vẹn tham chiếu của evidence link và các tham chiếu service/dependency/document/deployment tại thời điểm sự kiện; không chồng lấn khoảng revision và thứ tự resolve alias; hai chiều hiệu lực/khả dụng tại C1/C2 và các chân tài liệu của incident 4/13; coverage trace complete/partial tại C1 và cuộn rollup; đơn vị Silver chỉ gồm `ms`/`ratio`/`requests_per_second` cùng chuyển đổi chính xác `s` → `ms` ở Bronze, file dài vượt 8.192 byte với span quyết định nằm trong một chunk 600 byte và token `bytes_div_4_ceil_v1`; khóa nguồn không trùng trong batch chính, replay không làm thay đổi dữ liệu và correction lật version đúng mốc available; đủ 22 hàng trap với khóa và kết quả mong đợi, không mâu thuẫn cùng phạm vi, và nhãn không xuất hiện trong payload Bronze, title hay cột manifest; ba fixture v1 vẫn khớp định danh đã đo và đọc qua Silver không đổi cùng schema/version/fingerprint. Kết quả ghi `validation.json` và `validation.md` trong thư mục đầu ra với một verdict PASS/FAIL duy nhất, kèm số đếm, mẫu số và mã lý do — báo cáo không chứa thân tài liệu hay nhãn/ground truth. Mã thoát là 0 khi PASS và 1 khi FAIL. Fault-injection trong `tests/test_fixture_validation.py` chứng minh từng kiểm tra tự nó thất bại khi tiêm lỗi tương ứng (revision chồng lấn, link treo, sai quarantine, gap điền 0, đơn vị xấu, span quyết định bị cắt qua biên chunk, trùng khóa nguồn, rò nhãn, drift v1).
