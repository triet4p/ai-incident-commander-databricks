# Chạy pipeline dữ liệu bằng notebook Databricks

Tài liệu này mô tả đường notebook mặc định cho toàn bộ luồng Bronze → Silver → Gold → corpus. Bốn notebook stage và notebook điều phối đã có trong repo; SQL Editor chỉ dùng để đọc/kiểm chứng, còn CLI local chỉ sinh input và kiểm thử. Chưa có lần chạy notebook nào trên workspace được ghi nhận ở tài liệu này; T23 là gate chạy/rerun thật.

## Trạng thái các stage

| Stage | Trạng thái | Ghi chú |
| --- | --- | --- |
| Bronze | Có notebook trong repo | Đọc staged fixture, verify manifest/hash, ghi có guard, replay idempotent. Chưa chạy runtime. |
| Silver | Có notebook trong repo | Đọc batch Bronze đã hoàn tất, dùng guard Silver, chuẩn hóa/khử trùng lặp/cách ly lỗi và đọc lại kết quả. Chưa chạy runtime. |
| Gold | Có notebook trong repo | Công bố và đọc lại timeline incident/cutoff theo contract; insert-only, kiểm conflict, giữ lineage. Chưa chạy runtime. |
| Corpus | Có notebook trong repo | Đọc document Silver theo batch hoàn tất, chỉ publish `RUNBOOK`/`POSTMORTEM`, ghi/read-back Volume và Gold manifest theo version/hash; chưa chạy runtime. |
| Luồng nối stage | Có notebook trong repo | `pipeline_run` chạy bốn stage theo thứ tự, dùng chung batch/target/manifest và suy ra tiến độ từ output bền vững; chưa chạy runtime. |

Không dùng kết quả test local thay cho bằng chứng notebook chạy trên Databricks. Các task T15 (requirements), T21 (đồng bộ), T22 (stage input) và T23 (chạy/rerun thật) vẫn là các gate riêng.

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

Lệnh này chỉ sinh input local; không kết nối Databricks và không upload:

```powershell
uv run python -m synthetic_incidents stage-fixture `
  --scenario walkthrough-b `
  --seed 720713 `
  --scenario-clock-utc 2030-04-15T14:20:00Z `
  --traffic-scale 1.0 `
  --output-dir data/generated/staged/YOUR_BATCH_ID
```

- Thư mục đích phải trống; lệnh không trộn fixture mới vào fixture cũ.
- Thư mục local có thể đặt tên tùy ý; khi upload, prefix Volume phải dùng đúng `batch_id` trong manifest. Tạo lại cùng scenario/seed/clock/scale cho cùng batch và cùng byte.
- Lệnh in batch ID, `logical_sha256` và đường dẫn manifest.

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
- **Corpus:** chỉ đọc document Silver được allowlist và ghi manifest retrieval. Không quét `incident_corpus/fixtures`, không glob toàn bộ Volume, không dùng staged fixture làm corpus.
- **Trạng thái:** exit JSON của notebook con là tín hiệu để báo cho người đọc, nhưng quyết định tiếp tục/hoàn tất dựa trên đọc lại bảng, manifest và file.
- **Evaluator:** không đưa evaluator, rubric hay nhãn vào notebook, staged fixture, Volume, log hay export.

## 9. Kiểm thử local và giới hạn

```powershell
uv run pytest tests/test_pipeline_notebook.py tests/test_databricks_pipeline.py tests/test_spark_corpus.py tests/test_corpus.py tests/test_databricks_spark_sql.py -q
```

Các test orchestration kiểm thứ tự stage, dùng chung batch/manifest, bỏ qua stage đã hoàn tất, dừng ở stage lỗi, không báo `COMPLETE` khi output chưa kiểm chứng, và resume sau lỗi. Test adapter kiểm đọc status batch, snapshot Gold, manifest/file corpus và parse exit JSON của notebook con. Test adapter corpus kiểm URI ghi/đọc chính xác, replay không ghi đè, phát hiện conflict và metadata Volume cố định. Test local không xác minh Spark SQL, Delta DDL/MERGE, metadata UC, quyền, identity hay hành vi runtime ở quy mô lớn; T23 sở hữu chạy và rerun thật, vì vậy local test không thay thế được gate đó.

