# Hợp đồng dữ liệu sự cố giả lập

> **Đặc tả tham chiếu, không phải runbook hiện hành.** Giữ schema, khóa và lineage. Mọi ví dụ sinh, lưu hoặc nạp fixture/case local và lệnh pipeline local bên dưới là lịch sử, không chạy lại. Theo [luật hiện hành](../.agents/rules/execution-evidence.md).

> Hợp đồng này mô tả mô hình dữ liệu sự cố giả lập. S02-T05 đã triển khai nạp Bronze có guard; S02-T06 triển khai Silver normalization, integrity checks và quarantine; S02-T07 bổ sung Gold diagnostic timeline và truy vấn context bounded theo cutoff/window, có lineage về Bronze và phát hiện telemetry thiếu. S02-T08 bổ sung corpus file có version/hash trong managed Bronze Volume và allowlist manifest Gold. [Summary T07](../artifacts/sprint-2/s02-t07/summary.md) ghi smoke Gold và preservation; [Summary T08](../artifacts/sprint-2/s02-t08/summary.md) ghi Volume/manifest workspace smoke. Corpus, runner đầu-cuối, least-privilege, identity retrieval riêng và giới hạn UI/quyền còn lại chưa được xác nhận.

## Phạm vi và bằng chứng workspace

Tài liệu kịch bản [synthetic-incident-scenarios.md](synthetic-incident-scenarios.md) chốt ý nghĩa các nguồn và walkthrough. Tài liệu này chốt grain, kiểu, khóa, thời gian, lineage, lỗi, rerun, cách chạy và ranh giới corpus/eval cho các bảng dữ liệu.

Ngữ nghĩa dữ liệu v2 (đơn vị `s` ở Bronze chuyển thành `ms` tại Silver, alias dùng lại theo thời gian, hiệu lực so với khả dụng, độ bao phủ trace một phần, replay và rollback như version thứ hai của deployment) được chốt trong [hợp đồng dữ liệu v2](incident-data-contract-v2.md), trong giới hạn ABI đọc hiện tại và có tương thích đọc v1 tường minh.

S02-T01 đã thực hiện SQL Statement Execution trên SQL Warehouse với một runtime identity: tạo bảng Delta, ghi một giá trị tổng hợp và đọc lại thành công trong từng schema `ai_incident_commander.bronze_layer`, `ai_incident_commander.silver_layer` và `ai_incident_commander.gold_layer`. Lần kiểm đó dùng `Serverless Starter Warehouse` (2X-Small); trạng thái compute/quota cần được xác nhận lại lúc chạy. Đây là bằng chứng hành vi cho các thao tác bảng đã thử, không phải bằng chứng least-privilege hay quyền cho identity khác.

Các giới hạn đã biết:

- `SHOW GRANTS ON SCHEMA` không liệt kê dòng nào; grant provenance và quyền tối thiểu chưa được chứng minh.
- `SHOW VOLUMES` của T01 không liệt kê Volume ở ba schema và lần đó chưa thử tạo/đọc/ghi file. S02-T08 sau đó đã tạo managed Volume Bronze và xác minh ghi/đọc file theo [summary T08](../artifacts/sprint-2/s02-t08/summary.md); không suy rộng thành bằng chứng least-privilege.
- Chưa thử identity riêng cho pipeline, retrieval hoặc UI; chưa thử quyền notebook, Job/Workflow, SQL Editor, tạo view hoặc compute ngoài warehouse đã dùng. T05–T07 đã kiểm các thao tác MERGE thuộc stage được giao nhưng không chứng minh quyền cho mọi operation/layer.
- Các probe `workspace_permission_probe_20261201` do dự án tạo còn tồn tại; không dùng lại, sửa hay xóa chúng.

Chi tiết SQL table probe T01 nằm trong [bằng chứng T01](../artifacts/sprint-2/s02-t01/summary.md) và [review T01](../artifacts/sprint-2/s02-t01/review.md). [Summary T08](../artifacts/sprint-2/s02-t08/summary.md) ghi bằng chứng riêng cho managed Volume, file read-back và manifest; quyền tối thiểu, identity retrieval riêng và pipeline end-to-end chưa được chứng minh.

## Kiến trúc và quyết định cách chạy

Mọi bảng thuộc đúng catalog và ba schema đã thống nhất; dùng định danh ba phần như `ai_incident_commander.silver_layer.incident`. Không dùng `default`, catalog/schema hiện hành, đường cloud storage ngoài phạm vi, hoặc namespace mới làm fallback. Không tạo schema. Trước khi tạo đối tượng mới, kiểm kê đúng tên đích; nếu tên đã tồn tại mà không xác nhận được quyền sở hữu của pipeline, dừng trước khi ghi. Không `DROP`, `TRUNCATE`, `CREATE OR REPLACE`, ghi đè toàn bộ bảng hay sửa grants/tài nguyên có trước. Các cập nhật chỉ theo khóa và phạm vi đối tượng do pipeline sở hữu.

**Cách chạy được chọn (lịch sử S02):** luồng SQL-first do người học khởi chạy trên SQL Warehouse được chọn tường minh. `ingest-bronze` gọi SQL Statement Execution API v1 bằng Databricks CLI profile; lệnh này chỉ gửi SQL và thực hiện guard/đối chiếu, không dùng notebook, Job/Workflow, DAB, lịch chạy hay cluster. SQL Editor vẫn là đường học tương tác cần được smoke riêng; mọi câu lệnh dữ liệu luôn dùng FQN cố định, không dựa schema mặc định.

T01 chứng minh một identity tạo, ghi và đọc bảng Delta trong ba schema bằng SQL Statement Execution nhưng chưa thử `MERGE`. S02-T05 kiểm chứng `MERGE` theo khóa tại Bronze trên warehouse đã chọn; không suy rộng bằng chứng đó sang layer hoặc operation khác. Thiết kế SQL-first giữ các lớp tách biệt để người học quan sát đầu vào, chuẩn hóa, quarantine và đầu ra, đồng thời không phụ thuộc quyền chưa kiểm. Quyết định kiến trúc nằm trong [decision log](../.agents/memory/decisions.md).

**Từ quy tắc dự án 2026-12-01:** đường biến đổi chính là **notebook chạy trên Databricks** (cài `requirements.txt` trong phiên, ưu tiên notebook đã đồng bộ lên workspace/Git folder); SQL-first ở trên là lịch sử của S02. Statement Execution/CLI còn dùng cho kiểm tra read-only, guard và đối chiếu, không thay thế notebook cho transform mới.

Corpus có ranh giới riêng: UC managed Volume trong `bronze_layer` là target file-source; S02-T08 đã tạo `ai_incident_commander.bronze_layer.incident_corpus` và xác minh cùng profile có thể ghi/đọc lại năm version runbook/postmortem tổng hợp theo content hash. Gold manifest chỉ được công bố sau khi Volume file read-back thành công. Bằng chứng này chỉ áp dụng cho identity hiện tại, không chứng minh least privilege hoặc identity retrieval riêng. Nếu Volumes không được hỗ trợ/truy cập, `publish-corpus` dừng; không tự dùng table-backed corpus, `default` hay cloud storage ngoài phạm vi. Bảng Bronze/Silver có thể giữ nội dung theo contract nhưng không tự cấp quyền retrieval.

## Hợp đồng chung

### Định danh, batch và lineage

- Tên object là domain name, không gắn task/sprint. Mọi SQL tham chiếu bảng bằng tên ba phần.
- `batch_id STRING NOT NULL` định danh lần nạp logic; cùng đầu vào và cấu hình phải sinh cùng `batch_id`. Một batch mới cho thay đổi đầu vào mới, không phát lại bằng ID ngẫu nhiên.
- Mỗi source row có `source_name STRING NOT NULL`, `source_record_id STRING NOT NULL`, `source_version INT NOT NULL` (số nguyên dương) và `payload_sha256 STRING NOT NULL`. Khóa source logic là `(source_name, source_record_id, source_version)`.
- `contract_version STRING NOT NULL`, `generator_version STRING NOT NULL`, `seed BIGINT NOT NULL`, `scenario_clock_utc TIMESTAMP NOT NULL` và `config_sha256 STRING NOT NULL` được lưu ở manifest batch. ID nghiệp vụ ổn định được suy ra từ seed, phiên bản generator, scenario config và khóa logic; không dùng clock hệ thống, batch retry hay metadata vận hành để sinh ID.
- Bronze giữ `payload_json STRING NOT NULL` đúng dạng đầu vào tổng hợp cùng hash, không chuẩn hóa đè lên payload. Silver business rows và Gold `incident_timeline` mang `source_name`, `source_record_id`, `source_version`, `source_batch_id`, `payload_sha256`, `business_sha256`, `contract_version`, `generator_version`, `seed`, `source_available_at_utc` và `ingested_at_utc` để nối ngược tới Bronze. Quarantine giữ source reference và thời gian xử lý nhưng không có `business_sha256` vì không phải row đã chuẩn hóa; manifest corpus giữ lineage/version/hash tài liệu riêng.
- `source_available_at_utc` là thời điểm dữ liệu có thể được người điều tra quan sát theo đồng hồ giả lập. `ingested_at_utc` là thời điểm pipeline nhận dữ liệu trên workspace. Hai mốc không thay thế nhau; hash nghiệp vụ không bao gồm `ingested_at_utc`, batch trạng thái hay thời điểm retry.
- `payload_sha256` là SHA-256 của payload JSON UTF-8 chính xác; `business_sha256 STRING NOT NULL` là SHA-256 của các cột nghiệp vụ đã chuẩn hóa theo thứ tự canonical cố định của từng bảng. Business hash gồm khóa/nội dung/thời gian/đơn vị có ý nghĩa, loại metadata lineage/vận hành như source version, batch, seed, generator, contract status, `ingested_at_utc` và retry. Cùng seed, clock, config, contract và generator cho cùng ID, nội dung nghiệp vụ và hash.

### Thời gian, đơn vị và cardinality

- Trường timestamp đã chuẩn hóa có kiểu `TIMESTAMP` và hậu tố `_utc`. SQL session được đặt UTC trước thao tác. Timestamp đầu vào phải là ISO-8601 có offset (`Z` hoặc offset số); Bronze giữ nguyên chuỗi gốc trong payload. Timestamp thiếu timezone hoặc không parse được bị quarantine, không tự giả định timezone máy chạy.
- Điểm sự kiện có `event_time_utc TIMESTAMP NOT NULL`. Khoảng hiệu lực dùng `[valid_from_utc, valid_to_utc)`, `valid_to_utc TIMESTAMP NULL` nghĩa là chưa có ngày kết thúc, không phải giá trị không biết. Cửa sổ sự cố là `[window_start_utc, window_end_utc)`.
- Dữ liệu chỉ được xem là có trong context tại cutoff nếu `source_available_at_utc <= diagnostic_cutoff_utc`, đồng thời `event_time_utc` nằm trong cửa sổ yêu cầu. Mốc bằng cutoff được tính là đã khả dụng; mốc sau cutoff không được nhìn trước.
- Metric dùng `measurement_value DECIMAL(20,6)` và `measurement_unit STRING NOT NULL`; đơn vị canonical được giới hạn ở `ms`, `ratio`, `requests_per_second` và `count`. `ratio` nằm trong `[0,1]`; các metric không âm dùng `ms`, `requests_per_second` hoặc `count`. Chỉ đổi đơn vị bằng quy tắc tường minh; không cộng/trung bình metric khác tên hoặc khác unit.
- Quan hệ nhiều-nhiều được thể hiện bằng bridge có khóa, không ngầm nhân bản bằng join theo thời gian. Bản ghi thiếu telemetry là khoảng trống quan sát, không được biến thành số 0, dòng giả hay lỗi schema.
- Delta không được coi là tự cưỡng chế mọi khóa nghiệp vụ trong contract này. Pipeline phải kiểm tra uniqueness, FK logic, khoảng hiệu lực và cardinality trước khi merge/công bố.

### Các lớp và bảng

**Bronze — dữ liệu nguồn bất biến**

| Bảng | Grain, khóa và cột bắt buộc |
| --- | --- |
| `ai_incident_commander.bronze_layer.ingest_batch` | Một hàng cho `(batch_id STRING, source_name STRING)`; cả hai NOT NULL và là khóa. Có `contract_version STRING NOT NULL`, `generator_version STRING NOT NULL`, `seed BIGINT NOT NULL`, `scenario_clock_utc TIMESTAMP NOT NULL`, `config_sha256 STRING NOT NULL`, `started_at_utc TIMESTAMP NOT NULL`, `completed_at_utc TIMESTAMP NULL`, `received_count BIGINT NOT NULL`, `quarantined_count BIGINT NOT NULL` (khởi tạo 0), `status STRING NOT NULL`. `status` thuộc `STARTED`, `BRONZE_COMPLETE`, `SILVER_COMPLETE`, `GOLD_COMPLETE`, `PARTIAL`, `FAILED`.
| `ai_incident_commander.bronze_layer.source_record` | Một hàng cho mỗi source row được nhận trong một batch; khóa `(batch_id, source_name, source_record_id, source_version)`. `payload_json STRING`, `payload_sha256 STRING`, `ingested_at_utc TIMESTAMP` và các cột khóa đều NOT NULL; `source_version INT > 0`. Đây là bản gốc tổng hợp có thể truy nguyên; một khóa trùng với payload khác trong cùng batch là xung đột, không chọn ngẫu nhiên một bản. |

Phát lại đúng cùng batch/key/hash là no-op logic; Bronze không tạo bản sao logic. Cùng source key/version/hash đến trong batch khác vẫn lưu được quan sát nhận trong Bronze, nhưng Silver chỉ có một phiên bản nghiệp vụ và giữ một `source_batch_id` truy nguyên ổn định. Payload khác hash với cùng source key/version là `SOURCE_VERSION_CONFLICT`.

**Silver — bản chuẩn hóa có phiên bản và lỗi được giữ lại**

Mỗi bảng Silver đã chuẩn hóa bên dưới (không gồm `quarantine_record`) có cùng lineage columns, đều NOT NULL: `source_name STRING`, `source_record_id STRING`, `source_version INT`, `source_batch_id STRING`, `payload_sha256 STRING`, `business_sha256 STRING`, `contract_version STRING`, `generator_version STRING`, `seed BIGINT`, `source_available_at_utc TIMESTAMP`, `ingested_at_utc TIMESTAMP`. Khóa nghiệp vụ từng bảng có thêm `source_version` để giữ lịch sử nguồn; các trường khóa, thời gian và phân loại ghi NOT NULL trừ khi ghi `NULL` rõ ràng. Bản sửa là source version cao hơn, được thêm vào lịch sử; không sửa/xóa version cũ. Khi đọc tại cutoff, chọn version cao nhất có `source_available_at_utc <= cutoff`. Trùng cùng key/version/hash được khử lặp; cùng key/version khác hash bị quarantine; version mới hơn thay thế lựa chọn hiện hành, không xóa lịch sử.

| Bảng | Grain, khóa nghiệp vụ và cột chuẩn hóa |
| --- | --- |
| `ai_incident_commander.silver_layer.incident` | Một version của incident; khóa `(incident_id STRING, source_version INT)`. Có `environment_id STRING`, `affected_service_id STRING`, `opened_at_utc TIMESTAMP`, `window_start_utc TIMESTAMP`, `window_end_utc TIMESTAMP`, `diagnostic_cutoff_utc TIMESTAMP`, `status STRING`. `incident_id` ổn định/opaque; `window_start_utc < window_end_utc`; status chỉ là `OPEN`, `INVESTIGATING`, `MITIGATED`, `RESOLVED`, không chứa root cause hay nhãn eval. |
| `ai_incident_commander.silver_layer.service` | Một service version trong khoảng hiệu lực; khóa nghiệp vụ `(environment_id STRING, service_id STRING, valid_from_utc TIMESTAMP, source_version INT)`. Có `service_name STRING`, `valid_to_utc TIMESTAMP NULL`. Tại một thời điểm chỉ có một service row hiệu lực cho một `(environment_id, service_id)`; tên hiển thị không phải khóa. |
| `ai_incident_commander.silver_layer.service_dependency` | Một cạnh có hướng giữa caller và dependency trong khoảng hiệu lực; khóa `(environment_id STRING, caller_service_id STRING, dependency_service_id STRING, valid_from_utc TIMESTAMP, source_version INT)`. Có `valid_to_utc TIMESTAMP NULL`. Cả hai đầu phải tham chiếu service cùng environment; khoảng cạnh của cùng cặp không được chồng lấn. |
| `ai_incident_commander.silver_layer.deployment` | Một deployment/version rollout; khóa `(deployment_id STRING, source_version INT)`. Có `environment_id STRING`, `service_id STRING`, `release_version STRING`, `state STRING`, `started_at_utc TIMESTAMP`, `completed_at_utc TIMESTAMP NULL`. State chỉ `STARTED`, `SUCCEEDED`, `FAILED`, `ROLLED_BACK`; deployment tham chiếu một service và không tự là kết luận nguyên nhân. |
| `ai_incident_commander.silver_layer.metric_sample` | Một sample của một metric trên service/dependency; khóa `(metric_sample_id STRING, source_version INT)`. Có `environment_id STRING`, `service_id STRING`, `dependency_service_id STRING NULL`, `metric_name STRING`, `measurement_value DECIMAL(20,6)`, `measurement_unit STRING`, `event_time_utc TIMESTAMP`. Một ID chỉ biểu diễn một sample; nhiều sample trên cùng service/time window là hợp lệ. |
| `ai_incident_commander.silver_layer.log_event` | Một log event; khóa `(log_event_id STRING, source_version INT)`. Có `environment_id STRING`, `service_id STRING`, `severity STRING`, `message STRING`, `event_time_utc TIMESTAMP`; `correlation_id STRING NULL`, `trace_id STRING NULL`. Severity chỉ `TRACE`, `DEBUG`, `INFO`, `WARN`, `ERROR`, `FATAL`; correlation không bắt buộc nếu nguồn không có. Nội dung chỉ tổng hợp và chỉ ghi quan sát. |
| `ai_incident_commander.silver_layer.trace_span` | Một span trong trace; khóa `(trace_id STRING, span_id STRING, source_version INT)`. Có `environment_id STRING`, `service_id STRING`, `started_at_utc TIMESTAMP`, `ended_at_utc TIMESTAMP`, `event_time_utc TIMESTAMP` (bằng start); `parent_span_id STRING NULL`, `correlation_id STRING NULL`. End không trước start; parent nếu có phải thuộc cùng trace. |
| `ai_incident_commander.silver_layer.alert_event` | Một chuyển trạng thái alert; khóa `(alert_event_id STRING, source_version INT)`. Có `alert_id STRING`, `environment_id STRING`, `service_id STRING`, `state STRING`, `event_time_utc TIMESTAMP`; `metric_name STRING NULL`. State chỉ `FIRING` hoặc `RESOLVED`; alert có thể có nhiều event, một service có nhiều alert. |
| `ai_incident_commander.silver_layer.incident_event` | Một mốc quan sát trong timeline; khóa `(incident_event_id STRING, source_version INT)`. Có `incident_id STRING`, `event_type STRING`, `event_time_utc TIMESTAMP`, `summary STRING`. `event_type` chỉ `DETECTED`, `OPENED`, `INVESTIGATION_STARTED`, `MITIGATION_APPLIED`, `RECOVERY_OBSERVED`, `RESOLVED`, `NOTE`; incident có nhiều event. Summary không được ghi nhãn nguyên nhân hoặc rubric. |
| `ai_incident_commander.silver_layer.incident_evidence_link` | Một liên kết duyệt được từ incident tới một source evidence version; khóa `(incident_id STRING, evidence_source_name STRING, evidence_source_record_id STRING, evidence_source_version INT, source_version INT)`. Có `link_basis STRING` thuộc `SOURCE_REFERENCE`, `CORRELATION_ID`, `SERVICE_WINDOW`, `SYNTHETIC_FIXTURE`. Quan hệ incident↔evidence là nhiều-nhiều; bản ghi phải trỏ tới một khóa nguồn hợp lệ. `source_record_id` là ID ổn định của chính link row; `link_basis` mô tả cơ sở liên kết, không phải kết luận. |
| `ai_incident_commander.silver_layer.document_version` | Một phiên bản nội dung tài liệu tổng hợp; khóa `(document_id STRING, document_version INT, source_version INT)`. Có `document_kind STRING`, `title STRING`, `body_text STRING`, `body_sha256 STRING`, `topic STRING`, `published_at_utc TIMESTAMP`, `valid_from_utc TIMESTAMP`, `valid_to_utc TIMESTAMP NULL`; `service_id STRING NULL` nếu tài liệu không gắn một service. `document_version` là revision nội dung; sửa payload nguồn tạo `source_version` mới và giữ version cũ. Kind chỉ `RUNBOOK` hoặc `POSTMORTEM`. Việc có nội dung trong bảng không cấp quyền retrieval. |
| `ai_incident_commander.silver_layer.quarantine_record` | Một vi phạm cho một khóa nguồn và rule; khóa `(source_name STRING, source_record_id STRING, source_version INT, rule_code STRING)`. Có `source_batch_id STRING NOT NULL`, `payload_sha256 STRING NOT NULL`, `source_available_at_utc TIMESTAMP NOT NULL`, `ingested_at_utc TIMESTAMP NOT NULL`, `detail STRING NOT NULL`, `quarantined_at_utc TIMESTAMP NOT NULL`. Lưu mã/lý do ngắn và tham chiếu Bronze, không cần chép payload hay secrets; đây không phải row chuẩn hóa nên không có `business_sha256`. |

Cardinality cốt lõi: một environment có nhiều service; mỗi incident tham chiếu đúng một affected service và có nhiều incident events; service có nhiều deployment, metric, log, span và alert; service-to-service dependency là cạnh có hướng nhiều-nhiều theo thời gian hiệu lực; một trace có nhiều span, một alert có nhiều alert events; incident nối nhiều evidence và một evidence có thể liên hệ nhiều incident qua bridge; một document có nhiều version. Mỗi quan hệ đều kiểm tra bằng khóa, environment và thời gian hiệu lực.


`incident_evidence_link` là quan hệ polymorphic có kiểm tra: mỗi `evidence_source_name` thuộc allowlist nguồn Silver và source ID/version phải resolve đúng một record. Deployment, metric, log, span, alert và incident event tham chiếu environment/service hợp lệ; `incident_event` và link phải tham chiếu incident hợp lệ. Gold dùng đúng link source name/ID/version của incident làm ranh giới thành viên cho non-incident evidence; link basis mô tả quan hệ quan sát, không phải kết luận đúng/sai hay nhân quả. Không gán FK chỉ vì hai mốc thời gian gần nhau.

**Gold — mặt đọc chẩn đoán và manifest corpus có điều kiện**

| Bảng | Grain, khóa và cột công bố |
| --- | --- |
| `ai_incident_commander.gold_layer.incident_timeline` | Một evidence version hợp lệ cho một incident tại một cutoff; khóa `(incident_id STRING, diagnostic_cutoff_utc TIMESTAMP, evidence_type STRING, evidence_id STRING, source_version INT)`. Có `environment_id STRING`, `service_id STRING NULL`, `event_time_utc TIMESTAMP`, `source_available_at_utc TIMESTAMP`, `observation_summary STRING`, `metric_name STRING NULL`, `measurement_value DECIMAL(20,6) NULL`, `measurement_unit STRING NULL`, `source_name STRING`, `source_record_id STRING`, `source_batch_id STRING`, `payload_sha256 STRING`, `business_sha256 STRING`, `contract_version STRING`, `generator_version STRING`, `seed BIGINT`, `ingested_at_utc TIMESTAMP` (tất cả NOT NULL trừ cột ghi NULL). `evidence_type` chỉ các loại quan sát đã công bố (`INCIDENT_EVENT`, `DEPLOYMENT`, `METRIC`, `LOG`, `TRACE_SPAN`, `ALERT_EVENT`). Chỉ công bố row hợp lệ với `source_available_at_utc <= diagnostic_cutoff_utc`; không thêm nhãn, score, root cause hay câu trả lời. |
| `ai_incident_commander.gold_layer.retrieval_document_manifest` | Một version tài liệu được allowlist; khóa `(document_id STRING, document_version INT, manifest_version STRING, source_version INT)`. Có `document_kind STRING`, `service_id STRING NULL`, `topic STRING`, `valid_from_utc TIMESTAMP`, `valid_to_utc TIMESTAMP NULL`, `content_sha256 STRING`, `source_name STRING`, `source_record_id STRING`, `source_batch_id STRING`, `payload_sha256 STRING`, `source_available_at_utc TIMESTAMP`, `contract_version STRING`, `generator_version STRING`, `seed BIGINT`, `ingested_at_utc TIMESTAMP`, `uri STRING` (NOT NULL trừ cột ghi NULL). S02-T08 đã tạo/công bố manifest sau khi kiểm owner/schema và xác minh đọc file Volume dưới profile hiện tại; quyền của identity retrieval riêng chưa được thử. |

Gold giữ một dòng trên mỗi source evidence, không join chéo mọi metrics × logs × deployments thành bảng phình hoặc mất lineage. Tại mỗi cutoff chỉ công bố version source cao nhất đã khả dụng; snapshot cutoff cũ không bị thay khi record đến muộn hoặc version mới xuất hiện. Truy vấn người dùng join theo incident, khóa service/dependency, cutoff và cửa sổ. `incident_timeline` là quan sát chứ không phải khẳng định root cause. Bảng manifest chỉ là allowlist dương; không xuất toàn bộ `document_version` hoặc source directory.

S02-T08 `publish-corpus` chỉ nối source `document_version` của batch đã `SILVER_COMPLETE` từ Bronze sang Silver; chỉ `RUNBOOK`/`POSTMORTEM` được allowlist. `content_sha256` phải khớp `body_text` UTF-8, `payload_sha256` trỏ về payload Bronze, URI nằm trong Volume Bronze cố định. File path chứa document/source version và hash; Volume copy không overwrite, Gold merge insert-only theo khóa manifest. Retrieval consumer chỉ đọc URI trong manifest; không glob source directory và không tạo index. Hợp đồng chứng cứ, khóa đoạn/span, bất biến as-of và cách đối chiếu nằm ở [retrieval-evidence-contract.md](retrieval-evidence-contract.md); hợp đồng đó không mở rộng allowlist, không thay đổi manifest và không chứng minh native AI Search.

Notebook `notebooks/corpus_publish.py` dùng cùng contract qua Spark session và `dbutils.fs` trong runtime notebook: đọc batch Silver đã hoàn tất, preflight conflict trước file write, ghi/read-back URI content-addressed trong managed Volume, rồi mới insert-only merge/read-back Gold manifest. Notebook chỉ nhận `RUNBOOK`/`POSTMORTEM`, không tạo hoặc đổi Volume, không quét staging hay tạo index. Tài liệu notebook mô tả widget, thứ tự guard và giới hạn; test local chưa chứng minh runtime Databricks, thuộc gate chạy/rerun riêng.

### Công bố và đọc timeline chẩn đoán

Sau khi chuẩn hóa batch liên quan ở Silver, publish một incident/cutoff tường minh:

```powershell
uv run python -m synthetic_incidents publish-gold `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --incident-id YOUR_INCIDENT_ID `
  --diagnostic-cutoff-utc 2030-04-15T14:20:00Z
```

Có thể truyền thêm `--window-start-utc` và `--window-end-utc` cùng nhau; cả hai phải có offset, nằm trong incident window và dùng khoảng `[start,end)`. Với mỗi `(source_name, source_record_id)`, runner chọn version cao nhất đã khả dụng ở cutoff trước khi lọc event window. Mốc availability bằng cutoff được tính; event đúng `window_start` được tính còn event đúng `window_end` bị loại. Ingest time chỉ lưu lineage, không thay availability cutoff.

Runner chỉ đọc Silver context của incident/environment/window được chọn, theo service hiệu lực và dependency caller → dependency có hiệu lực tại event time. Với mọi non-incident evidence, Gold yêu cầu `incident_evidence_link` khớp incident và đúng source name/ID/version; trùng environment, service và thời gian không đủ để gán evidence cho case. `SOURCE_REFERENCE` và `CORRELATION_ID` là liên kết mạnh có thể đưa evidence ngoài directed scope vào; `SERVICE_WINDOW` không bỏ qua topology. Link có thể trỏ tới evidence từ nhiều batch `SILVER_COMPLETE`; không khóa context vào một batch, nên late arrival vẫn xuất hiện khi source và link đã khả dụng tại cutoff. Timeline có một hàng trên mỗi evidence version (`INCIDENT_EVENT`, `DEPLOYMENT`, `METRIC`, `LOG`, `TRACE_SPAN`, `ALERT_EVENT`) cùng đầy đủ source lineage. Tài liệu, nhãn evaluator, score và kết luận nguyên nhân không thuộc mặt đọc này.

`incident_timeline` được merge insert-only. Phát lại snapshot giống hệt là no-op; nếu rows cùng incident/cutoff đã tồn tại nhưng dữ liệu hiện tại làm thay đổi tập evidence/lineage, runner báo conflict và không sửa snapshot cũ. Incident/cutoff mới có thể được thêm vào bảng đã chứa snapshot cho incident khác; việc bảng tồn tại không có nghĩa snapshot của incident mới đã tồn tại. Dùng cutoff mới để xem evidence đến muộn. `publish-gold` báo scope service và những loại metric/log/trace không có quan sát trong cửa sổ; đây là `NO_OBSERVATION`, không phải số đo zero hoặc lỗi schema.

Đọc các observation trong một cửa sổ giới hạn mà không tạo context mới:

```sql
SELECT incident_id,
       diagnostic_cutoff_utc,
       evidence_type,
       evidence_id,
       service_id,
       event_time_utc,
       source_available_at_utc,
       observation_summary,
       metric_name,
       measurement_value,
       measurement_unit,
       source_name,
       source_record_id,
       source_version,
       source_batch_id,
       payload_sha256
FROM ai_incident_commander.gold_layer.incident_timeline
WHERE incident_id = :incident_id
  AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
  AND source_available_at_utc <= CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
  AND event_time_utc >= CAST(:window_start_utc AS TIMESTAMP)
  AND event_time_utc < CAST(:window_end_utc AS TIMESTAMP)
ORDER BY event_time_utc, evidence_type, evidence_id
LIMIT 1000;
```

Để lần theo một alert, nối `service_id` với service version hiệu lực tại `alert.event_time_utc`, sau đó follow edge caller → dependency đang hiệu lực. Dùng `LEFT JOIN` với `METRIC` theo service/dependency ID, cùng incident, cutoff và cửa sổ; không ghép các loại evidence một-nhiều khác vào cùng join. `DEPLOYMENT` và `INCIDENT_EVENT` vẫn là các hàng độc lập trong timeline. `query-gold` thực hiện truy vấn giới hạn hàng, kiểm context Silver as-of khớp với snapshot và in các khoảng telemetry không quan sát được. Truy vấn lineage chi tiết về payload Bronze ở phần dưới.

Khi cần một alert cụ thể, thêm `--alert-event-id YOUR_ALERT_EVENT_ID` vào `query-gold`. Context join theo incident/cutoff, service và dependency đang hiệu lực, rồi `LEFT JOIN` metric samples theo ID; hàng alert vẫn có nếu dependency chưa có telemetry. Deployment/event không bị nhân bản qua join này.


## Dedupe, dữ liệu lỗi, thay đổi contract và rerun

1. Trước khi merge, kiểm tra khóa thiếu/trùng, parse, timestamp có offset, enum, unit/range, khoảng hiệu lực, version conflict, FK logic và số nguồn tham chiếu. Không để Delta tự “đoán” kiểu, timezone hay khóa.
2. Row lỗi nghiệp vụ được giữ nguyên trong Bronze và có `quarantine_record` với `rule_code`/tham chiếu. Silver và Gold không nhận row lỗi; không thay timestamp thiếu bằng UTC, không điền khóa ngoại, không biến tín hiệu thiếu thành zero. Lỗi schema/version không hiểu được, đích sai, object conflict hoặc xung đột cùng key/version/hash là lỗi stage và chặn publish Gold.
3. Batch có row lỗi có trạng thái `PARTIAL`; row hợp lệ có thể được xử lý nhưng đầu ra không được đánh dấu đầy đủ. Nếu lỗi chạm một quan hệ cần cho incident, Gold cho incident đó không được công bố như kết quả hoàn tất. Dữ liệu Gold hợp lệ trước đó không bị xóa.
4. Cùng batch/key/hash chạy lại là no-op về nghiệp vụ. Source version mới được thêm; xử lý Silver/Gold là merge/upsert chỉ trong các khóa/version của pipeline. Thất bại giữa Bronze, Silver và Gold thì giữ stage đã hợp lệ, không drop/replace bảng; cập nhật trạng thái và chạy lại stage chưa hoàn tất.
5. Thêm trường optional/nullability không đổi nghĩa có thể là minor contract version sau review. Đổi grain, khóa, kiểu, đơn vị, enum, timestamp semantics hoặc dedupe là breaking change: bump major contract version, migration rõ ràng và giữ được bản cũ trong ba schema. Không tự bật schema evolution, rename/drop cột hay sửa dữ liệu ngoài phạm vi.
6. Hash nghiệp vụ không gồm batch/ingest timestamp/status/retry. Cùng seed, scenario clock, config hash, contract và generator tạo cùng ID/nội dung/hash; metadata vận hành có thể khác giữa lần chạy.

## Quy trình chạy có thể lặp lại

Các module pipeline tách theo trách nhiệm: `contracts` định nghĩa schema/key/time; `bronze` nhận payload và batch; `silver` chuẩn hóa, kiểm tra, quarantine; `gold` tạo timeline và allowlist; `corpus` công bố tài liệu; `pipeline_notebook`/`databricks_pipeline` định nghĩa thứ tự notebook, bằng chứng tiến độ bền vững và cách chạy stage con. `notebooks/pipeline_run.py` là điểm chạy mặc định; nó chỉ kết hợp bốn notebook stage, không gọi hoặc đọc evaluator. Generator trong `src/synthetic_incidents` vẫn tạo fixture xác định từ cấu hình, không kết nối workspace. Không gom các lớp vào một notebook/script đơn khối.

1. **Xác nhận workspace và compute:** người dùng đăng nhập profile dự án, xác nhận workspace/profile, identity thực thi, notebook compute serverless và quota tại thời điểm chạy. SQL Warehouse chỉ dùng để đọc/kiểm chứng. Chạy truy vấn nhận dạng `SELECT current_user(), current_catalog(), current_schema();`; kiểm đích đã tồn tại và đối tượng mục tiêu đúng tên. `current_catalog()`/`current_schema()` có thể là `workspace.default` như lần T01; mọi câu lệnh dữ liệu vẫn phải dùng FQN cố định. Nếu identity/namespace sai, quota hết hoặc quyền chưa được cấp, dừng và ghi đúng loại blocker; không đổi account, nâng gói, tự cấp grants hay đổi namespace.
2. **Kiểm kê có giới hạn:** notebook Bronze chỉ đọc đúng hai bảng đích `ingest_batch` và `source_record`. Nếu object tồn tại, nó phải là managed Delta table có owner trùng identity thực thi, comment marker đúng của pipeline, và toàn bộ cột/nullability khớp contract. Bất kỳ sai khác nào đều dừng trước khi tạo bảng hoặc ghi dữ liệu; không xóa probe T01, không tạo object probe mới.
3. **Chốt đầu vào tái lập:** khai báo tường minh `contract_version`, `generator_version`, `seed`, `scenario_clock_utc`, `config_sha256` và `batch_id`; không lấy đồng hồ hệ thống làm clock sự cố. T04 sinh mọi source rows từ cùng scenario; `bronze.sql` là bản xem trước `MERGE` có khóa batch, còn notebook Bronze đọc staged fixture theo manifest/allowlist và kiểm hash trước khi ghi. `source_available_at_utc` giữ nguyên trong payload; `CURRENT_TIMESTAMP()` chỉ điền metadata ingest.
4. **Chạy Bronze:** sau khi cả hai đích vượt qua guard, tạo riêng các bảng còn thiếu với marker sở hữu; `MERGE` batch manifest rồi `source_record` theo `(batch_id, source_name, source_record_id, source_version)`. Phát lại cùng batch/key/hash không nhân dòng; hash khác cho cùng source key/version dừng trước mọi DDL/DML. Chỉ đánh dấu `BRONZE_COMPLETE` sau khi đọc lại payload và SHA-256 khớp.
5. **Chạy Silver:** chạy notebook Silver cho batch ID đã chọn. Parse timestamp ISO-8601 có offset về UTC; giữ riêng event time và source availability; chuẩn hóa đơn vị; kiểm FK/cardinality/dedupe/version history. Ghi lỗi nghiệp vụ theo rule vào `silver_layer.quarantine_record`, giữ raw Bronze. `SILVER_COMPLETE` hoặc `PARTIAL` cùng `quarantined_count` chỉ cập nhật các manifest rows của batch được chọn; cùng hash/key/version rerun là no-op. Lỗi contract/hash hoặc target object dừng trước merge.
6. **Chạy Gold:** chạy notebook Gold cho incident/cutoff rõ ràng. Lọc event theo cửa sổ `[start,end)` và availability `<= cutoff`, dùng service/dependency có hiệu lực trong cùng environment. Manifest `(source_batch_id, source_name)` của từng Silver row được dùng phải `SILVER_COMPLETE`; source không liên quan không tự chặn publish. Không publish nếu manifest cần thiết thiếu hoặc partial. Corpus chỉ publish tài liệu sau khi đường Volume đã probe; nếu không dùng được thì chờ phê duyệt fallback dạng bảng.
7. **Kiểm đầu ra:** dùng các truy vấn ví dụ bên dưới để đối chiếu incident→service/dependency→evidence, kiểm tra record nguồn Bronze và xem quarantine. Nếu có bản ghi muộn, kiểm cutoff trước/sau. Kiểm không có nhãn evaluator trong Gold, manifest hay export retrieval. Ghi trạng thái run và IDs/counts đã lọc, không lưu credentials.
8. **Rerun/tiếp tục:** cùng batch/config chạy lại từ preflight; notebook suy ra stage đã hoàn tất từ output bền vững và bỏ qua chúng. Kiểm số khóa nghiệp vụ/hash không tăng và nguồn ngoài phạm vi không đổi. Sau lỗi giữa các stage, chạy lại stage chưa hoàn tất; không truncate/recreate. Đọc lại output của một truy vấn SQL chỉ giới hạn sample/cửa sổ.

Chạy toàn luồng bằng `notebooks/pipeline_run.py` với cùng `batch_id`, incident/cutoff/window và `manifest_version`. Tiến độ được đọc từ `bronze_layer.ingest_batch`, snapshot `gold_layer.incident_timeline` và `gold_layer.retrieval_document_manifest` cùng file Volume tương ứng; stage đã hoàn tất được bỏ qua, stage lỗi dừng luồng, và `COMPLETE` chỉ được báo sau khi cả bốn stage kiểm chứng. Rerun cùng widget để tiếp tục; không có status file local. Nếu không truyền cả hai biên window hoặc biên bắt đầu không trước biên kết thúc, notebook từ chối trước khi chạy. Các lệnh CLI stage còn lại chỉ là legacy local verification, không phải đường transform chính.

T03 chốt contract và SQL-first; S02-T05 bổ sung module Bronze có guard ownership/schema, stable SQL Statement API transport và `MERGE` idempotent. S02-T06 bổ sung module Silver có preflight schema/ownership, UTC normalization, lineage, dedupe, reference checks và quarantine; [workspace smoke và kiểm tra retry T06](../artifacts/sprint-2/s02-t06/summary.md) ghi bằng chứng. S02-T07 bổ sung Gold timeline có cutoff bất biến, truy vấn timeline/context bounded, telemetry gaps và Bronze lineage; [smoke scoped, replay và preservation T07](../artifacts/sprint-2/s02-t07/summary.md) ghi kết quả thực tế. S02-T20 chuyển đường vận hành mặc định sang notebook và bỏ `run-pipeline`; CLI còn cho kiểm thử/đọc. Corpus, incremental orchestration và các giới hạn UI/permission còn lại chưa được kiểm chứng ở đây. T01 probe vẫn còn nguyên.

## Ví dụ walkthrough để kiểm chứng contract

Các câu SQL bên dưới là ví dụ contract, không phải walkthrough đã chạy trên workspace. Bronze và Silver target tables hiện đã được triển khai, nhưng ví dụ chưa được dùng để xác minh end-to-end; giá trị/cột/đích vẫn phải khớp contract. Ví dụ truyền incident bằng SQL parameter marker `:incident_id` và cutoff tường minh bằng `:diagnostic_cutoff_utc`.

### Join cùng incident, service, dependency và telemetry

Ví dụ cho một alert cụ thể trả về một hàng cho mỗi metric sample của dependency hiệu lực lúc alert. CTE chọn source version cao nhất có mặt tại cutoff trước khi join. Không gộp deployment, logs và metrics vào một join rộng; từng loại evidence được giữ một hàng riêng trong Gold để tránh fan-out.

```sql
WITH incident_candidates AS (
  SELECT i.*,
         ROW_NUMBER() OVER (
           PARTITION BY i.source_name, i.source_record_id
           ORDER BY i.source_version DESC
         ) AS version_rank
  FROM ai_incident_commander.silver_layer.incident AS i
  WHERE i.incident_id = :incident_id
    AND i.source_available_at_utc <= :diagnostic_cutoff_utc
),
selected_incident AS (
  SELECT incident_id, environment_id, window_start_utc,
         window_end_utc,
         CAST(:diagnostic_cutoff_utc AS TIMESTAMP) AS diagnostic_cutoff_utc
  FROM incident_candidates
  WHERE version_rank = 1
),
service_candidates AS (
  SELECT s.*,
         ROW_NUMBER() OVER (
           PARTITION BY s.source_name, s.source_record_id
           ORDER BY s.source_version DESC
         ) AS version_rank
  FROM ai_incident_commander.silver_layer.service AS s
  JOIN selected_incident AS i
    ON i.environment_id = s.environment_id
  WHERE s.source_available_at_utc <= i.diagnostic_cutoff_utc
),
visible_service AS (
  SELECT * FROM service_candidates WHERE version_rank = 1
),
dependency_candidates AS (
  SELECT d.*,
         ROW_NUMBER() OVER (
           PARTITION BY d.source_name, d.source_record_id
           ORDER BY d.source_version DESC
         ) AS version_rank
  FROM ai_incident_commander.silver_layer.service_dependency AS d
  JOIN selected_incident AS i
    ON i.environment_id = d.environment_id
  WHERE d.source_available_at_utc <= i.diagnostic_cutoff_utc
),
visible_dependency AS (
  SELECT * FROM dependency_candidates WHERE version_rank = 1
),
metric_candidates AS (
  SELECT m.*,
         ROW_NUMBER() OVER (
           PARTITION BY m.source_name, m.source_record_id
           ORDER BY m.source_version DESC
         ) AS version_rank
  FROM ai_incident_commander.silver_layer.metric_sample AS m
  JOIN selected_incident AS i
    ON i.environment_id = m.environment_id
  WHERE m.source_available_at_utc <= i.diagnostic_cutoff_utc
),
visible_metric AS (
  SELECT * FROM metric_candidates WHERE version_rank = 1
),
timeline_candidates AS (
  SELECT t.*,
         ROW_NUMBER() OVER (
           PARTITION BY t.incident_id, t.diagnostic_cutoff_utc,
                        t.evidence_type, t.evidence_id
           ORDER BY t.source_version DESC
         ) AS version_rank
  FROM ai_incident_commander.gold_layer.incident_timeline AS t
  JOIN selected_incident AS i
    ON i.incident_id = t.incident_id
   AND i.diagnostic_cutoff_utc = t.diagnostic_cutoff_utc
  WHERE t.evidence_type = 'ALERT_EVENT'
    AND t.event_time_utc >= i.window_start_utc
    AND t.event_time_utc < i.window_end_utc
    AND t.source_available_at_utc <= i.diagnostic_cutoff_utc
),
visible_alert AS (
  SELECT * FROM timeline_candidates WHERE version_rank = 1
)
SELECT i.incident_id,
       a.evidence_id AS alert_event_id,
       s.service_id,
       d.dependency_service_id,
       m.metric_sample_id,
       m.metric_name,
       m.measurement_value,
       m.measurement_unit,
       m.event_time_utc AS metric_time_utc,
       m.source_record_id AS metric_source_record_id
FROM selected_incident AS i
JOIN visible_alert AS a
  ON a.incident_id = i.incident_id
JOIN visible_service AS s
  ON s.environment_id = i.environment_id
 AND s.service_id = a.service_id
 AND a.event_time_utc >= s.valid_from_utc
 AND (s.valid_to_utc IS NULL OR a.event_time_utc < s.valid_to_utc)
LEFT JOIN visible_dependency AS d
  ON d.environment_id = s.environment_id
 AND d.caller_service_id = s.service_id
 AND a.event_time_utc >= d.valid_from_utc
 AND (d.valid_to_utc IS NULL OR a.event_time_utc < d.valid_to_utc)
LEFT JOIN visible_metric AS m
  ON m.environment_id = i.environment_id
 AND m.service_id = COALESCE(d.dependency_service_id, s.service_id)
 AND m.event_time_utc >= i.window_start_utc
 AND m.event_time_utc < i.window_end_utc
ORDER BY a.event_time_utc, m.event_time_utc, m.metric_sample_id;
```

Các CTE chọn version mới nhất trong mỗi source key sau khi lọc availability, rồi join theo khóa environment/service và khoảng hiệu lực; không ghép chỉ vì cùng timestamp. Truy vấn lọc incident, cửa sổ nửa mở và cutoff. Nhiều metric sample là nhiều hàng hợp lệ; metric khác unit không được cộng. `LEFT JOIN` giữ alert nếu dependency chưa có sample, biểu diễn khoảng trống thay vì bịa giá trị. Deployment/log/span có hàng evidence độc lập, không nhân bản qua join này.

### Input lỗi và quarantine

Payload tổng hợp có `event_time_raw = "2030-04-15T14:09:00"` (không có `Z` hoặc offset) vẫn được lưu nguyên trong Bronze. Silver không được diễn giải theo timezone của warehouse: ghi quarantine với `rule_code = 'TIMESTAMP_OFFSET_REQUIRED'`, tham chiếu batch/source/hash, không tạo metric Silver hay Gold từ row đó. Các row hợp lệ khác có thể đi tiếp nhưng batch ở trạng thái `PARTIAL`; nếu row lỗi là evidence bắt buộc của incident, không công bố Gold incident như hoàn tất. Tình huống này chứng minh dữ liệu lỗi không bị xóa hoặc âm thầm sửa.

### Record đến muộn và cutoff

Theo walkthrough B, một trace có `event_time_utc = 2030-04-15 14:15:00Z` nhưng `source_available_at_utc = 2030-04-15 14:32:00Z`. Truy vấn cutoff `14:20Z` loại row vì availability sau cutoff, dù event time nằm trong cửa sổ. Truy vấn cutoff `14:32Z` bao gồm row vì biên là `<=`. Nếu một cửa sổ không có sample mà không có record muộn, đó vẫn là khoảng trống; không tạo sample zero.

### Trace nguồn từ Gold về Bronze

```sql
SELECT g.incident_id,
       g.evidence_type,
       g.evidence_id,
       g.source_name,
       g.source_record_id,
       g.source_version,
       g.source_batch_id,
       g.payload_sha256,
       b.payload_json
FROM ai_incident_commander.gold_layer.incident_timeline AS g
JOIN ai_incident_commander.bronze_layer.source_record AS b
  ON b.batch_id = g.source_batch_id
 AND b.source_name = g.source_name
 AND b.source_record_id = g.source_record_id
 AND b.source_version = g.source_version
 AND b.payload_sha256 = g.payload_sha256
WHERE g.incident_id = :incident_id
ORDER BY g.diagnostic_cutoff_utc, g.event_time_utc, g.evidence_type, g.evidence_id;
```

Khóa nguồn/batch/hash trên Gold/Silver phải khớp đúng một Bronze row. Mỗi document version giữ `source_record_id`, `source_batch_id` và content hash tương ứng. Nếu không resolve duy nhất, lineage check fail và Gold không được công bố; không tra theo đường dẫn/namespace mặc định.

### Tách retrieval khỏi dữ liệu riêng

Pipeline công khai chỉ chứa quan sát giả lập cần cho walkthrough; retrieval dùng nguồn được allowlist và không chứa nhãn hay kết luận nhân quả. Câu hỏi/context nêu phạm vi sự cố và cutoff. Không đưa dữ liệu riêng, secrets hoặc ground truth vào prompt, bảng, Volume, corpus, log hay export.

Tài liệu input-only cục bộ trong `data/public/historical-agent-inputs.json` cung cấp `case_id` và `agent_input` trung tính. File này là dữ liệu local đã được ignore, không thuộc snapshot mã nguồn; không dùng thông tin ngoài `agent_input` làm bằng chứng truy vấn workspace.

## Giới hạn và bước xác nhận sau

Không có số dòng, số tài liệu, throughput, tốc độ, quota hay dung lượng được xác nhận. Mọi run phải dùng fixture nhỏ đủ cho hành vi; kiểm compute/quota và quyền tại thời điểm thực thi. Phân biệt lỗi quota, lỗi quyền/identity, lỗi contract và lỗi dữ liệu; ghi đích, bước, thông báo đã lọc và điều kiện cần, không chuyển môi trường/catalog để thay bằng chứng.

T04 sinh fixture nhỏ, seed ổn định, tài liệu có version/hash và liên kết nguồn; T05–T08 đã hiện thực Bronze/Silver/Gold/corpus theo ranh giới đã chốt. [Bằng chứng T08](../artifacts/sprint-2/s02-t08/summary.md) ghi smoke Volume, file hash/read-back, lineage manifest, retry và preservation; không thay thế T13: T13 vẫn phải chạy smoke đầu-cuối trên workspace đích bằng identity/compute đã xác nhận, xem đúng ba schema/object, kiểm SQL timeline và truy ngược thực tế.

## Tài liệu liên quan

- [Kế hoạch Sprint 2](sprint-plans/sprint-2.md) — tiêu chí A1–A4 và thứ tự phụ thuộc T03–T13.
- [Kịch bản và quan hệ nguồn](synthetic-incident-scenarios.md) — walkthrough và ngữ nghĩa nghiệp vụ.
- [Bằng chứng và review quyền T01](../artifacts/sprint-2/s02-t01/summary.md) · [review](../artifacts/sprint-2/s02-t01/review.md).
- [Quyết định kiến trúc](../.agents/memory/decisions.md).
