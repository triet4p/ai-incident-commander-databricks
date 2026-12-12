# Tự dựng và chạy dữ liệu Sprint 2

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Không sinh, đọc, stage hoặc chuyển fixture/case từ local. Replay S02 bằng raw được tạo trên Databricks và notebook Git folder theo [luật hiện hành](../.agents/rules/execution-evidence.md).

Hướng dẫn này dành cho người học muốn tự tạo fixture giả lập, đưa dữ liệu qua Bronze → Silver → Gold và bàn giao corpus trên Databricks Free Edition. Đây là luồng **notebook Databricks** mặc định: transform chạy trong notebook compute, tiến độ được suy ra từ output bền vững, và CLI local chỉ dùng để sinh fixture/kiểm thử. Các bước thao tác UI Catalog Explorer/SQL Editor để smoke trên workspace là phần thủ công riêng của T13; SQL Editor chỉ đọc, không thay thế việc chạy notebook.

Hướng dẫn end-to-end cho notebook (staging, Environment/dependency setup, Jobs parameters/widgets, completion, rerun và readback) nằm tại [runbook notebook, §0 và §7](notebook-pipeline.md#0-cài-dependency-trên-notebook-compute) và [submission/rerun evidence](notebook-pipeline.md#7-chạy-toàn-luồng-bằng-một-notebook). Theo hướng dẫn đó thay vì lặp cấu hình ở đây; [T23 evidence](../artifacts/sprint-2/s02-t23/strict-resume.md) ghi nhận lần chạy hoàn chỉnh và exact rerun.

Tài liệu nền: [hợp đồng dữ liệu](synthetic-incident-data-contract.md), [kịch bản](synthetic-incident-scenarios.md), [hướng dẫn generator và evaluator](synthetic-data-generator.md). Catalog/schema cố định là `ai_incident_commander.bronze_layer`, `ai_incident_commander.silver_layer`, `ai_incident_commander.gold_layer`.

## 1. Xác nhận profile, identity, quyền và compute

Từ PowerShell tại thư mục gốc repo, cài môi trường dự án nếu chưa có:

```powershell
uv sync --group dev
```

Đăng nhập bằng Databricks CLI profile riêng. OAuth/MFA được hoàn tất trong trình duyệt; không chép token hay credentials vào lệnh, file cấu hình theo dõi, Git, log hoặc chat.

```powershell
databricks auth login --host https://dbc-5d26f2a2-84ca.cloud.databricks.com --profile AI-Incident-Commander
databricks auth profiles
databricks current-user me --output json
databricks auth describe --profile AI-Incident-Commander
```

Đọc kết quả identity/workspace để chắc chắn đang dùng đúng workspace đã được cho phép. Đường transform mặc định chạy trên notebook serverless đã xác minh ở T14; SQL Warehouse chỉ cần cho lệnh đọc/kiểm chứng `query-gold` hoặc truy vấn SQL Editor. Pipeline không giả định Jobs/Workflows, cluster, DAB hoặc lịch chạy. Nếu dùng SQL Warehouse để đọc, chọn một warehouse đang hoạt động và truyền ID tường minh:

```powershell
databricks warehouses get YOUR_SQL_WAREHOUSE_ID
```

Trước khi ghi, xác nhận người dùng/profile có thể đọc namespace và thực hiện đúng thao tác cần thiết trên target; các guard kiểm tra owner, marker và schema của object hiện có. Không suy luận least-privilege từ khả năng chạy một lệnh. Quyền cho các thao tác/bề mặt khác và một identity retrieval riêng chưa được chứng minh. Nếu cần cấp quyền, đổi compute, tạo schema hoặc dùng giải pháp corpus khác, dừng và xin người có quyền phê duyệt; đừng tự sửa grants.

## 2. Cấu hình không chứa secrets

Profile CLI lưu thông tin xác thực ngoài repo theo cơ chế Databricks CLI; tham số `--profile` chỉ tham chiếu tên profile. Ví dụ cấu hình chạy dưới đây chỉ chứa tên profile, ID warehouse và giá trị fixture công khai/giả lập:

```text
profile: AI-Incident-Commander
warehouse_id: YOUR_SQL_WAREHOUSE_ID
scenario: walkthrough-b
seed: 720713
scenario_clock_utc: 2030-04-15T14:20:00Z
traffic_scale: 1.0
incident_id: YOUR_INCIDENT_ID
```

Không thêm API key, mật khẩu, token, dữ liệu thật, đường dẫn tới evaluator-only rubric hoặc secrets vào cấu hình/widget. S02 không cần key LLM. Thay `YOUR_SQL_WAREHOUSE_ID` bằng ID đã kiểm tra; nếu đổi scenario/seed/clock/traffic thì phải dùng incident/batch phù hợp với fixture mới.

## 3. Hiểu module và contract trước khi chạy

Luồng trách nhiệm trong `src/synthetic_incidents/`:

- `config.py`, `scenarios.py`, `catalog.py`, `generator.py`: cấu hình fixture, walkthrough và sinh dữ liệu tổng hợp xác định; `generate` chạy offline.
- `bronze.py` và `databricks_sql.py`: guard/orchestration Bronze và giao tiếp SQL Statements API cho legacy verification.
- `silver_contracts.py`, `silver_references.py`, `silver.py`, `silver_sql.py`, `databricks_silver.py`: schema, integrity/quarantine, chuẩn hóa/hash và ghi/đọc có guard.
- `databricks_spark_sql.py`: cầu nối SQL trên Spark session notebook; timestamp đọc từ Spark được tuần tự hóa thành UTC có offset trước khi vào validator.
- `gold_contracts.py`, `gold.py`, `gold_sql.py`, `databricks_gold.py`: timeline theo cutoff, context/gap, lineage và snapshot insert-only.
- `corpus_contracts.py`, `corpus.py`, `corpus_sql.py`, `databricks_corpus.py`: allowlist tài liệu, file Volume bất biến, manifest và read-back.
- `pipeline_notebook.py`, `databricks_pipeline.py`: notebook điều phối, suy ra tiến độ stage từ bảng/manifest/file và chạy các notebook con; `cli.py` chỉ còn sinh fixture, legacy verification và lệnh đọc.

Contract là giao diện giữa các module: Bronze giữ payload raw/hash và batch; Silver chuẩn hóa, giữ source lineage và cách ly row lỗi trong `quarantine_record`; Gold chỉ công bố telemetry/evidence trong incident, cửa sổ và cutoff; corpus chỉ nhận `RUNBOOK`/`POSTMORTEM` được allowlist, có hash/version và manifest. Timestamp đầu vào phải có offset; `event_time_utc` khác `source_available_at_utc`, vì vậy event đến muộn chưa chắc đã nhìn thấy tại cutoff. Đọc contract để biết khóa, schema, target và quy tắc bất biến trước khi sửa module hoặc viết SQL riêng.

## 4. Tạo và kiểm tra fixture

Tạo fixture nhỏ xác định, trong thư mục tạm bị Git ignore. `generate` không kết nối Databricks và không ghi workspace:

```powershell
uv run python -m synthetic_incidents generate `
  --scenario walkthrough-b `
  --seed 720713 `
  --scenario-clock-utc 2030-04-15T14:20:00Z `
  --traffic-scale 1.0 `
  --output-dir data/generated/incident-fixture-b
```

Xem `fixture_manifest.json` và `bronze.sql` như dữ liệu để kiểm tra/review; **không chạy trực tiếp** SQL preview vì nó bỏ qua guard ownership. Cùng toàn bộ đầu vào tạo cùng fixture/batch/hash logic. Đầu ra thành công của generator xác nhận fixture local, không phải ghi workspace.

ID các lệnh cần lấy từ manifest hoặc kết quả của chính batch hiện tại; không dùng ID từ dữ liệu sinh của một batch khác.

## 5. Chạy pipeline và hiểu từng lớp

### Notebook điều phối cho Bronze → Silver → Gold → corpus

`notebooks/pipeline_run.py` là điểm vào mặc định. Notebook chạy bốn stage cùng thư mục theo thứ tự bằng `dbutils.notebook.run`; không tạo hoặc giả định Jobs/Workflows. Widget dùng chung:

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Batch staged fixture/Bronze; dùng cho Bronze, Silver và corpus. |
| `incident_id` | Có | Incident cho snapshot Gold. |
| `diagnostic_cutoff_utc` | Có | ISO-8601 có offset; dùng cho Gold. |
| `window_start_utc`, `window_end_utc` | Không | Đi cùng nhau; cửa sổ `[start,end)` cho Gold. |
| `manifest_version` | Có | Version allowlist retrieval của corpus. |
| `project_src_path` | Không | Thư mục `src` đã đồng bộ cùng notebook. |

Không truyền window nếu không cần thu hẹp; nếu truyền phải truyền cả hai, có offset, và nằm trong incident window. Tiến độ được suy ra từ output bền vững thay vì file trạng thái local:

| Stage | Bằng chứng hoàn tất |
| --- | --- |
| Bronze | Manifest batch có status đã tiến (`BRONZE_COMPLETE`/`SILVER_COMPLETE`/`GOLD_COMPLETE`/`PARTIAL`), không còn `STARTED`. |
| Silver | Mọi source của batch ở `SILVER_COMPLETE`, `GOLD_COMPLETE` hoặc `PARTIAL`. |
| Gold | Có snapshot cho đúng incident/cutoff và `GoldDiagnosticReader` đọc lại khớp context Silver. |
| Corpus | Manifest retrieval khớp plan Silver và từng file content-addressed đọc lại đúng hash. |

Stage đã hoàn tất được bỏ qua, không ghi lại. Stage lỗi dừng luồng và không có `COMPLETE` cho tới khi cả bốn stage đã kiểm chứng. Khi lỗi, notebook in JSON có `status: FAILED`, `failed_stage`, `executed_stages`, `already_complete_stages` rồi raise; sửa nguyên nhân và chạy lại **cùng widget** để tiếp tục. Đọc lại dữ liệu bằng SQL trước khi coi đó là bàn giao thành công.

#### Legacy local verification (không phải đường chính)

Có thể chạy từng stage CLI khi cần kiểm thử adapter/contract, luôn theo đúng thứ tự và cùng profile/warehouse. Các lệnh này không thay bằng chứng notebook runtime và không còn lệnh orchestration `run-pipeline`:

```powershell
uv run python -m synthetic_incidents ingest-bronze `
  --profile AI-Incident-Commander --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --scenario walkthrough-b --seed 720713 `
  --scenario-clock-utc 2030-04-15T14:20:00Z --traffic-scale 1.0

uv run python -m synthetic_incidents normalize-silver `
  --profile AI-Incident-Commander --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --batch-id YOUR_BATCH_ID

uv run python -m synthetic_incidents publish-gold `
  --profile AI-Incident-Commander --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --incident-id YOUR_INCIDENT_ID `
  --diagnostic-cutoff-utc 2030-04-15T14:20:00Z

uv run python -m synthetic_incidents publish-corpus `
  --profile AI-Incident-Commander --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --batch-id YOUR_BATCH_ID --manifest-version learner-v1
```

- **Bronze** (`ingest_batch`, `source_record`): raw synthetic payload và hash có lineage; thành công được đọc lại/đối chiếu trước khi manifest batch đánh dấu `BRONZE_COMPLETE`.
- **Silver**: batch có trạng thái `SILVER_COMPLETE` hoặc `PARTIAL`; row nghiệp vụ hợp lệ được chuẩn hóa, lỗi nghiệp vụ được giữ trong `quarantine_record` với rule code. Đọc số row normalized/quarantined, không bỏ qua `PARTIAL`.
- **Gold** (`incident_timeline`): snapshot chỉ thêm (insert-only), giới hạn theo incident/cutoff và tùy chọn cửa sổ; truy vấn giữ evidence riêng, không join tạo fan-out. `NO_OBSERVATION` là coverage gap, không phải giá trị 0.
- **Corpus**: file `RUNBOOK`/`POSTMORTEM` có version/hash trong managed Volume `ai_incident_commander.bronze_layer.incident_corpus`; `gold_layer.retrieval_document_manifest` allowlist các URI/hash/lineage. Consumer phải theo URI trong manifest, không glob Volume; không có index ở bước này.

## 6. Rerun và phục hồi

Các stage guarded dùng khóa/merge và kiểm tra ownership/schema; replay cùng input hợp lệ phải không nhân bản row logic hoặc sửa snapshot immutable. Với notebook pipeline, tiến độ không dùng file status: notebook đọc lại bảng/manifest/file và bỏ qua stage đã hoàn tất. Nếu stage thất bại, sửa nguyên nhân rồi chạy lại **đúng widget** để tiếp tục; batch/manifest khác là lượt chạy khác, phải kiểm tra target/ảnh hưởng trước.

Nếu notebook dừng vì timeout/quota, trước hết kiểm tra trạng thái stage và dữ liệu đã ghi bằng truy vấn read-only; timeout không chứng minh stage thất bại hoàn toàn. Chạy lại chỉ sau khi xác nhận cùng batch/key/hash và không có xung đột. Không xóa bảng/manifest/file để “sửa” dữ liệu, không truncate/drop/replace, và không tự sửa snapshot Gold đã publish; dữ liệu/cutoff mới cần đường chạy phù hợp theo contract.

T11 evidence: integration test trên shared in-memory adapter kiểm replay, late batch/cutoff và phục hồi lỗi sau khi lưu file corpus. Main ghi nhận workspace run của fixture seed `720713` hoàn tất và replay cùng cấu hình với cùng aggregate counts. Giới hạn quan trọng: kiểm tra late batch cùng incident và lỗi ghi một phần là local adapter, **không** phải SQL/Delta/Volume workspace partial-write; exact whole-rowset before/after hash, ACL và identity retrieval riêng không được khẳng định. Xem [summary T11](../artifacts/sprint-2/s02-t11/workspace-summary.md) trước khi suy rộng.

## 7. Corpus và an toàn dữ liệu

Corpus là nguồn retrieval được allowlist từ Silver documents; chỉ manifest Gold xác định URI/version/hash được đọc. Chỉ công bố nội dung giả lập đã được duyệt; không đưa secrets hoặc dữ liệu riêng tư vào prompt, bảng, Volume, corpus, log hay export.

Input case công khai thực tế chỉ lưu trong `data/public/historical-agent-inputs.json` đã được Git ignore. Chỉ gửi object `agent_input` khi tái tạo yêu cầu; file này là dữ liệu cục bộ, không thuộc repository hoặc workspace sync.

## 8. Kiểm thử và truy vấn bàn giao/lineage

Chạy các test liên quan (không cần chạy toàn suite để làm theo ví dụ):

```powershell
uv run pytest tests/test_pipeline_notebook.py tests/test_databricks_pipeline.py tests/test_pipeline_integration.py tests/test_bronze.py tests/test_silver.py tests/test_gold.py tests/test_corpus.py -q
```

Các test cục bộ không thay thế workspace smoke. Trong SQL Editor của workspace (thực hiện thủ công theo T13), chọn đúng warehouse/identity, rồi dùng các truy vấn đọc có giới hạn dưới đây. Tên đầy đủ luôn tránh phụ thuộc catalog/schema mặc định.

### Query smoke trên workspace cho T13

Các truy vấn chỉ đọc dưới đây cần incident ID/cutoff từ file input công khai cục bộ `data/public/historical-agent-inputs.json`. Dùng identity/quyền chỉ đọc đã được duyệt; không sao chép rubric hoặc nhãn riêng vào SQL hay retrieval:

```sql

SET TIME ZONE 'UTC';

SELECT current_user() AS runtime_user,
       current_catalog() AS current_catalog,
       current_schema() AS current_schema;

SHOW SCHEMAS IN ai_incident_commander;
SHOW TABLES IN ai_incident_commander.bronze_layer;
SHOW TABLES IN ai_incident_commander.silver_layer;
SHOW TABLES IN ai_incident_commander.gold_layer;
SHOW VOLUMES IN ai_incident_commander.bronze_layer;
```

Chỉ chạy `DESCRIBE VOLUME ai_incident_commander.bronze_layer.incident_corpus` nếu `SHOW VOLUMES` liệt kê đúng Volume này. Trong giao diện, xác nhận Catalog Explorer đang ở `ai_incident_commander`, xem ba schema và các đối tượng có thật; không tạo schema/bảng hoặc đổi grants để làm cho danh sách khớp.

Đọc từng lớp bằng tên đầy đủ. Các walkthrough mô tả ba mức độ chứng cứ: đủ, chưa đủ và còn mơ hồ theo [đặc tả kịch bản](synthetic-incident-scenarios.md); đây là ví dụ nghiệp vụ, không phải kết quả evaluator hay đáp án:

```sql
SELECT batch_id, source_name, status, received_count, quarantined_count
FROM ai_incident_commander.bronze_layer.ingest_batch
WHERE batch_id = 'YOUR_BATCH_ID'
ORDER BY source_name;

SELECT incident_id, affected_service_id, opened_at_utc, window_start_utc,
       window_end_utc, diagnostic_cutoff_utc, status
FROM ai_incident_commander.silver_layer.incident
WHERE incident_id IN (
  'YOUR_INCIDENT_ID_1',
  'YOUR_INCIDENT_ID_2',
  'YOUR_INCIDENT_ID_3'
)
ORDER BY incident_id;

SELECT incident_id, evidence_source_name, evidence_source_record_id,
       evidence_source_version, link_basis
FROM ai_incident_commander.silver_layer.incident_evidence_link
WHERE incident_id IN (
  'YOUR_INCIDENT_ID_1',
  'YOUR_INCIDENT_ID_2',
  'YOUR_INCIDENT_ID_3'
)
ORDER BY incident_id, evidence_source_name, evidence_source_record_id
LIMIT 100;
```

So sánh timeline theo cutoff UTC của cả ba input; `row_count` là số dòng tổng cho từng incident/cutoff, còn tối đa 100 dòng mẫu mỗi nhóm được trả về:

```sql
WITH timeline AS (
  SELECT incident_id, diagnostic_cutoff_utc, evidence_type, evidence_id,
         event_time_utc, source_available_at_utc, source_name, source_record_id,
         source_version, source_batch_id, payload_sha256, business_sha256,
         COUNT(*) OVER (
           PARTITION BY incident_id, diagnostic_cutoff_utc
         ) AS row_count,
         ROW_NUMBER() OVER (
           PARTITION BY incident_id, diagnostic_cutoff_utc
           ORDER BY event_time_utc, evidence_type, evidence_id
         ) AS sample_number
  FROM ai_incident_commander.gold_layer.incident_timeline
  WHERE (incident_id = 'YOUR_INCIDENT_ID_1'
         OR incident_id = 'YOUR_INCIDENT_ID_2'
         OR incident_id = 'YOUR_INCIDENT_ID_3')
    AND diagnostic_cutoff_utc = TIMESTAMP '2030-04-15 14:20:00'
)
SELECT incident_id, diagnostic_cutoff_utc, evidence_type, evidence_id,
       event_time_utc, source_available_at_utc, source_name, source_record_id,
       source_version, source_batch_id, payload_sha256, business_sha256,
       row_count
FROM timeline
WHERE sample_number <= 100
ORDER BY incident_id, event_time_utc, evidence_type, evidence_id;
```

Truy ngược mỗi hàng Gold qua Silver `incident_evidence_link` tới đúng khóa/hash Bronze. `LEFT JOIN` giữ lại hàng chưa resolve để việc thiếu lineage không bị ẩn:

```sql
SELECT g.incident_id, g.evidence_type, g.evidence_id,
       g.source_batch_id, g.source_name, g.source_record_id, g.source_version,
       g.payload_sha256 AS gold_payload_sha256, l.link_basis,
       b.payload_sha256 AS bronze_payload_sha256
FROM ai_incident_commander.gold_layer.incident_timeline AS g
LEFT JOIN ai_incident_commander.silver_layer.incident_evidence_link AS l
  ON l.incident_id = g.incident_id
 AND l.evidence_source_name = g.source_name
 AND l.evidence_source_record_id = g.source_record_id
 AND l.evidence_source_version = g.source_version
LEFT JOIN ai_incident_commander.bronze_layer.source_record AS b
  ON b.batch_id = g.source_batch_id
 AND b.source_name = g.source_name
 AND b.source_record_id = g.source_record_id
 AND b.source_version = g.source_version
 AND b.payload_sha256 = g.payload_sha256
WHERE g.incident_id IN (
  'YOUR_INCIDENT_ID_1',
  'YOUR_INCIDENT_ID_2',
  'YOUR_INCIDENT_ID_3'
)
  AND g.diagnostic_cutoff_utc = TIMESTAMP '2030-04-15 14:20:00'
ORDER BY g.incident_id, g.event_time_utc, g.evidence_type, g.evidence_id
LIMIT 100;
```

Mỗi `gold_payload_sha256` phải bằng `bronze_payload_sha256`; null ở cột `link_basis` hoặc `bronze_payload_sha256` là lineage chưa resolve, không phải kết quả đạt. Đối chiếu `business_sha256` với bảng Silver nguồn phù hợp theo contract và kiểm `source_available_at_utc <= diagnostic_cutoff_utc`; không kết luận nguyên nhân chỉ từ timeline hoặc tên case.

Để kiểm replay, trước lần chạy lại hãy lưu trạng thái đọc được của đúng fixture/key/object ngoài phạm vi; chỉ dùng lại chính xác cùng profile, warehouse, seed, clock, cutoff và `manifest-version` theo runbook. Chạy lệnh guarded trong §5, sau đó lặp các truy vấn Bronze/Silver/Gold và so sánh key/hash/count với baseline. Mong đợi không phát sinh khóa logic trùng, không đổi snapshot/file đã có và không đổi đối tượng ngoài phạm vi; nếu preflight, identity hoặc ownership không khớp thì dừng, không sửa/xóa dữ liệu. Đây là kiểm tra read-back, không chứng minh ACL hay identity retrieval riêng. Tuyệt đối không mở, upload, hoặc truyền evaluator-only file vào workspace.


```sql
SET TIME ZONE 'UTC';
SELECT batch_id, source_name, status, received_count, quarantined_count
FROM ai_incident_commander.bronze_layer.ingest_batch
WHERE batch_id = 'YOUR_BATCH_ID'
ORDER BY source_name;

SELECT source_name, source_record_id, source_version, payload_sha256
FROM ai_incident_commander.bronze_layer.source_record
WHERE batch_id = 'YOUR_BATCH_ID'
ORDER BY source_name, source_record_id
LIMIT 50;

SELECT incident_id, diagnostic_cutoff_utc, evidence_type, evidence_id,
       event_time_utc, source_available_at_utc, source_name, source_record_id,
       source_version, source_batch_id, payload_sha256, business_sha256
FROM ai_incident_commander.gold_layer.incident_timeline
WHERE incident_id = 'YOUR_INCIDENT_ID'
  AND diagnostic_cutoff_utc = TIMESTAMP '2030-04-15 14:20:00'
ORDER BY event_time_utc, evidence_type, evidence_id
LIMIT 100;
```
```sql
SELECT g.evidence_type, g.evidence_id, g.source_batch_id,
       g.source_name, g.source_record_id, g.source_version,
       g.payload_sha256, b.payload_sha256 AS bronze_payload_sha256
FROM ai_incident_commander.gold_layer.incident_timeline AS g
JOIN ai_incident_commander.bronze_layer.source_record AS b
  ON b.batch_id = g.source_batch_id
 AND b.source_name = g.source_name
 AND b.source_record_id = g.source_record_id
 AND b.source_version = g.source_version
 AND b.payload_sha256 = g.payload_sha256
WHERE g.incident_id = 'YOUR_INCIDENT_ID'
  AND g.diagnostic_cutoff_utc = TIMESTAMP '2030-04-15 14:20:00'
ORDER BY g.evidence_type, g.evidence_id
LIMIT 100;
```

Query join Gold → Bronze phải trả về payload hash khớp; đối chiếu thêm `source_batch_id`, source key, `payload_sha256` và `business_sha256` của từng Gold row với Silver row theo [contract](synthetic-incident-data-contract.md), rồi xác nhận lineage Silver về cùng Bronze key/hash. Các cột lineage phải resolve về đúng một nguồn; đảm bảo `source_available_at_utc <= diagnostic_cutoff_utc`, thời gian sự kiện nằm trong cửa sổ, và không có evidence đến sau cutoff. Contract mô tả chi tiết truy sâu Gold → Silver → Bronze và manifest → document Silver → file URI. T13 còn yêu cầu Catalog Explorer xác nhận catalog, ba schema, object/Volume; query CLI hoặc test local không làm thay bước UI đó.

## 9. Phân loại lỗi và hành động bị cấm

- **Quota/compute**: notebook serverless không khởi động/không chạy được, warehouse dừng, giới hạn tài nguyên hoặc timeout. Xác nhận đúng runtime/ID/trạng thái/giới hạn với workspace; chờ/nhờ quản trị viên hoặc dùng compute đã được duyệt. Không lặp vô hạn, không chuyển sang warehouse/cluster khác chưa được phép, không kết luận dữ liệu hỏng chỉ từ timeout.
- **Quyền/identity**: profile sai workspace/user, thiếu quyền đọc/ghi, không đọc được schema/object/Volume, hoặc owner/marker không khớp. Dừng trước ghi, xác minh identity và target; xin cấp quyền tối thiểu từ người có thẩm quyền hoặc báo blocker. Không dùng tài khoản admin thay runtime, sửa grants, tạo schema/catalog thay thế, hay vượt guard.
- **Dữ liệu/contract**: timestamp không có offset, reference/FK/enum/unit/range lỗi, hash/ID không khớp, `PARTIAL`/quarantine hoặc evidence không khả dụng tại cutoff. Đọc batch/status/quarantine, sửa fixture/config nguồn có chủ ý và dùng batch/status mới khi đầu vào đổi; không ép cast, xóa quarantine, đổi cutoff để che lỗi, hay sửa payload raw.
- **Xung đột target hoặc snapshot**: object cùng tên không chứng minh được owner/marker/schema; cùng Gold cutoff có nội dung khác; Volume không thể ghi/đọc lại. Dừng và báo blocker. Không `DROP`, `TRUNCATE`, `CREATE OR REPLACE`, ghi đè/xóa tài nguyên có trước, chạy trực tiếp `bronze.sql`, đổi `default`/catalog, dùng cloud storage hoặc table corpus dự phòng chưa được duyệt.
- **Bảo mật và evaluator**: không commit credentials/private rubric, không đưa ground truth vào agent-visible corpus/context, không dump rubric/nhãn vào output; không tạo dữ liệu thật hoặc đưa dữ liệu ra ngoài workspace.

## 10. CLI và bước UI thủ công là hai việc khác nhau

Lệnh `generate`, `stage-fixture`, các stage legacy `ingest-bronze`/`normalize-silver`/`publish-gold`/`publish-corpus`, `query-gold` và validator là CLI (cục bộ hoặc gọi SQL API cho mục đích kiểm thử/đọc). Transform mặc định chạy bằng notebook, không phải các lệnh này. CLI không mở Catalog Explorer/SQL Editor và không chứng minh lựa chọn UI, identity UI, SQL Editor query hay kết quả nhìn thấy trong workspace. T13 yêu cầu người dùng có phiên workspace tự thực hiện smoke UI đã duyệt: Catalog Explorer kiểm tra target/schema/Volume; SQL Editor chọn warehouse, xác nhận identity, chạy truy vấn từng lớp, timeline và lineage, rồi kiểm replay nhỏ. Kết quả local/T11 test không thay cho smoke thủ công T13.
