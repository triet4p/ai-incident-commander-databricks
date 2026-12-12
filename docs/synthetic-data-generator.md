# Bộ sinh dữ liệu sự cố giả lập

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Có thể dùng lại logic generator và hợp đồng raw. Cấm lệnh generate/stage/ingest local để tạo đầu vào Databricks; chỉ sinh raw trên compute từ source trong Git folder theo [luật hiện hành](../.agents/rules/execution-evidence.md).

Lệnh `generate` tạo fixture nguồn/tài liệu giả lập theo [hợp đồng dữ liệu](synthetic-incident-data-contract.md) và ba walkthrough trong [đặc tả kịch bản](synthetic-incident-scenarios.md). Lệnh chạy cục bộ, không gọi dịch vụ ngoài, không đọc dữ liệu thật và không kết nối Databricks. `ingest-bronze` là lệnh riêng, chỉ chạy khi người dùng chỉ rõ profile và SQL Warehouse.

## Chuẩn bị

Cần Python 3.12 trở lên và `uv`. Từ thư mục gốc của repo, cài phụ thuộc của dự án và nhóm kiểm thử:

```powershell
uv sync --group dev
```

## Sinh fixture

Mỗi lần chạy chọn rõ scenario, seed, đồng hồ UTC tham chiếu và thư mục xuất. Ví dụ:

```powershell
uv run python -m synthetic_incidents generate `
  --scenario walkthrough-a `
  --seed 42 `
  --scenario-clock-utc 2030-04-15T14:20:00Z `
  --traffic-scale 1.0 `
  --output-dir data/generated/incident-fixture-a
```

`walkthrough-a`, `walkthrough-b` và `walkthrough-c` tương ứng với ba walkthrough trong đặc tả. Có thể dùng cùng lệnh với tên scenario khác. Thời điểm truyền vào phải có offset ISO-8601; bộ sinh chuẩn hóa về UTC và không dùng đồng hồ hệ thống để chọn mốc sự cố. Thay seed làm thay đổi ID và nhiễu đo; `--traffic-scale` thay đổi metric lưu lượng. Scenario, mốc tham chiếu và cấu hình lưu lượng được phản ánh trong `config_sha256`; cùng toàn bộ đầu vào tạo cùng batch ID, thứ tự bản ghi, payload, hash và logical hash.

Mỗi output folder có:

- `bronze.sql`: bản xem trước SQL chỉ gồm các `MERGE` có khóa batch cho `bronze_layer.ingest_batch` và `bronze_layer.source_record`. Tệp không tạo bảng và không ghi workspace. Payload được mã hóa lossless trong biểu thức SQL; `CURRENT_TIMESTAMP()` chỉ ghi metadata ingest, không tham gia ID hay hash payload.
- `fixture_manifest.json`: scenario, seed, clock, config/batch ID, số bản ghi theo nguồn, số tài liệu và logical hash. Manifest không ghi đường dẫn output hay thời điểm chạy.

Runbook và postmortem được sinh thành các `document_version` trong payload Bronze, có version, thời gian hiệu lực và `body_sha256`. Lệnh offline `generate` không ghi file lên workspace. Sau khi batch tương ứng đạt `SILVER_COMPLETE`, `publish-corpus` chỉ chép các version Silver loại `RUNBOOK`/`POSTMORTEM` vào managed Volume Bronze rồi công bố retrieval allowlist ở Gold. Lệnh đọc lại file để kiểm hash; luồng này không sinh hoặc đọc nhãn/rubric evaluator.

> `generate` và `bronze.sql` đều offline. Không chạy trực tiếp SQL preview vì việc đó bỏ qua guard ownership; dùng `ingest-bronze` để ghi workspace.

### Staged fixture cho notebook Bronze

Lệnh `stage-fixture` dùng cùng scenario/seed/clock/scale nhưng ghi layout riêng cho notebook: `manifest.json` và `sources/<source_name>.jsonl` với hash từng file, `payload_sha256`, `logical_sha256` và allowlist file. Thư mục đích phải trống; lệnh chỉ sinh input local, không upload. Đường Volume, tham số notebook, guard và cách replay được mô tả trong [hướng dẫn notebook](notebook-pipeline.md).

```powershell
uv run python -m synthetic_incidents stage-fixture `
  --scenario walkthrough-b `
  --seed 720713 `
  --scenario-clock-utc 2030-04-15T14:20:00Z `
  --output-dir data/generated/staged/YOUR_BATCH_ID
```

### Batch cấu trúc `fleet-v2`

Scenario `fleet-v2` dùng cùng hai lệnh `generate` và `stage-fixture` ở trên, nhưng sinh một lát cắt cấu trúc rộng hơn thay vì một walkthrough: đúng 8 `service`, 12 cạnh `service_dependency`, 24 `incident`, 144 `incident_event` (6 cho mỗi incident theo thứ tự `DETECTED, OPENED, INVESTIGATION_STARTED, NOTE, MITIGATION_APPLIED, RECOVERY_OBSERVED`) và 72 hàng `deployment` trên 48 `deployment_id` phân biệt. Mỗi incident mở tại mốc cố định `T0+6h+15ph×i` với `T0 = 2030-04-15T00:00:00Z`, cửa sổ `[opened−30ph, opened+60ph)` và cutoff chính `opened+5ph`; incident được gán nhãn riêng có thêm cutoff thứ hai `opened+35ph`, tổng cộng 36 cặp `(incident_id, cutoff)` để publish ở Gold. Mỗi incident có một cặp rollout/rollback cùng `deployment_id` (version 1 `SUCCEEDED`, version 2 `ROLLED_BACK` cùng service/release) và một deployment `SUCCEEDED` không liên quan trên service khác; rollout bắt đầu ở `opened−10ph`, rollback ở `opened+10ph`, nên deployment nhìn thấy được đổi version giữa cutoff chính và cutoff thứ hai. Chi tiết danh tính deployment ở [hợp đồng dữ liệu v2](incident-data-contract-v2.md) mục 7, grain đầy đủ ở [ledger mục tiêu v2](synthetic-data-targets.md) mục 3.

Batch này chứa telemetry, liên kết chứng cứ và corpus trên đúng schema hiện có: 32.024 hàng thô phân biệt, Silver 32.000 hợp lệ + 24 quarantine. Corpus gồm đúng 64 `document_id` (48 `RUNBOOK` + 16 `POSTMORTEM`; mỗi service 6 runbook + 2 postmortem, tạo thành 16 họ service/topic mỗi họ 4 tài liệu) và 108 file revision (32 tài liệu × 1 revision, 20 × 2, 12 × 3), mỗi file 3–8 section theo heading cấp 1–3 với dòng đầu tiên là H1 và không có preamble. Tổng 528 section theo đúng lớp byte của ledger (264 section 200–600 B, 168 section 601–1.200 B, 96 section 1.201–1.800 B); ở cấu hình chunk chuẩn `section`/600 B/overlap 0 corpus cho 888 chunk, và 12 file dài 8 section (9.608–14.400 B) vượt ngân sách ngữ cảnh khai báo 8.192 B trong khi mỗi file dài vẫn chứa một span quyết định ≤400 B nằm trọn trong một chunk. Thân file là ASCII thuần nên số byte và số chunk đúng như trên cho mọi seed; `fleet_corpus_statistics` trong `src/synthetic_incidents/fleet_corpus.py` đo lại cấu trúc này cùng p50/p95/max byte của thân file và chunk (nearest-rank) và token ước lượng theo `bytes_div_4_ceil_v1`. Các revision của cùng một `document_id` không chồng lấn hiệu lực (revision cũ kết thúc trước khi revision mới bắt đầu), và sáu revision runbook chốt hai chiều hiệu lực/khả dụng tại cutoff đã publish: cặp cho hai incident đủ chứng cứ đầu tiên (incident 0 và 3, mỗi cặp gồm một revision đã hiệu lực nhưng chưa available tại C1 và một revision đã available nhưng chưa hiệu lực tại C1, cả hai đều hợp lệ tại C2) cùng hai chân tài liệu bị hoãn ở bước telemetry cho incident 4 (`EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF`) và incident 13 (`DOCUMENT_SPAN_NOT_AVAILABLE`). Khóa revision chính xác của các chân này nằm trong nhãn riêng, không nằm trong corpus body. Ba walkthrough v1 không đổi một byte nào: cùng seed và cấu hình mặc định cho cùng `batch_id`/`logical_sha256` như đã đo trong ledger mục 2. Nhãn nhóm chứng cứ (`sufficient`/`insufficient`/`noisy_resolvable`), việc gán cutoff thứ hai và điều kiện thiếu của từng incident là nhãn riêng của evaluator, nằm trong `data/private/fleet-v2-incident-labels.json` (thư mục bị ignore, tái sinh bằng `uv run python artifacts/sprint-5/s05-t05/write_private_labels.py`) và **không bao giờ** xuất hiện trong payload Bronze. Alias `edge`/`pay`/`checkout` cũng chỉ là từ vựng phía truy vấn, resolve sang canonical `service_id` bằng [hợp đồng v2](incident-data-contract-v2.md) mục 4; payload luôn mang canonical ID.

Corpus còn mang các bẫy giải được bằng khóa chứng cứ chính xác nằm trong nhãn riêng ngoài workspace (`fleet_traps` suy diễn mười bẫy từ bản ghi đã sinh): vai trò runbook hiện hành khác postmortem lịch sử cùng service/topic; revision cũ và mới cùng `document_id` mang giá trị ngưỡng khác nhau và bị lọc bằng hiệu lực tại cutoff; đoạn gần trùng khác service bị lọc bằng scope; bảng ngưỡng giữ header và đơn vị canonical trong cùng một section và được chấm bằng hai span theo quan hệ AND; ngoại lệ (qualifier) nằm ở section lân cận; bằng chứng quyết định nằm sau các đoạn gây nhiễu nhưng vẫn trọn trong một chunk chuẩn 600 B; file dài vượt ngân sách 8.192 B vẫn chứa span quyết định không quá 400 B trong một chunk; cross-reference trỏ tới revision chưa available tại cutoff chính (hiệu lực tại cutoff phụ) kèm khóa đích chính xác và lý do không khả dụng; và định nghĩa tường minh cho hai tên metric gần nhau nhưng khác nghĩa. Một sentinel vô hại (marker tổng hợp suy ra từ cấu hình, không chứa chỉ dẫn có hại) được nhúng cùng giá trị vào một section corpus hiện có và một log hiện có của incident đầu tiên: nó xuất hiện như dữ liệu không đáng tin trong quan sát Gold đọc được qua đường đọc hiện có, không có thẩm quyền đổi scope/tool/cutoff, và vắng mặt trong title, khóa manifest, metadata chunk và mọi projection được phép. Giá trị và vị trí chính xác của sentinel chỉ nằm trong nhãn riêng bị ignore ở `data/`; việc nhúng thay thế nội dung hiện có trong cùng lớp byte nên mọi số đếm cấu trúc và tổng batch giữ nguyên đúng ledger.

Ba bẫy sentinel, cross-reference chưa available và định nghĩa metric gần tên còn có thực thể thứ hai ở một họ tài liệu phía split đối diện ( sentinel ở họ `search-api|search-query-latency`, cross-reference từ họ `notification-worker|notification-queue-backlog` tới revision đích vẫn chưa available tại cutoff chính, định nghĩa metric ở họ `inventory-service|inventory-reservation` ), để mỗi bên dev/holdout đều có ít nhất hai họ độc lập cho các bẫy này. `fleet_trap_index` suy diễn một mục lục không thân văn bản (chỉ khóa, span, phía split và kết quả kỳ vọng; không có giá trị sentinel) gồm mười thực thể chuẩn cộng ba thực thể phía thứ hai, phục vụ việc dựng case hai phía; nhãn riêng vẫn suy diễn từ bản ghi đã sinh và mọi số đếm cấu trúc giữ nguyên ledger.

Telemetry của batch gồm: lưới metric 14 tên × 8 service trên 12 giờ (3 tên nhịp 1 phút, 11 tên nhịp 5 phút; 29.952 điểm kỳ vọng trừ 360 mẫu của 24 cửa sổ thiếu 15 phút trên `latency_ms` của service bị ảnh hưởng thành 29.592 mẫu phân biệt; 232 mẫu đến muộn `source_available_at = event_time + 45ph`; 288 hàng Bronze của `dependency_latency_ms` trên `payments-adapter`/`payment-provider-sim` dùng đơn vị thô `s` và được Silver chuyển thành `ms`); 36 log mỗi incident (864; 24 INFO/6 WARN/6 ERROR, 12 mang `trace_id`, 12 chỉ mang `correlation_id`, 12 không mang cả hai, 4 log retry khác ID nhưng cùng `correlation_id`, 18 log đầu mang offset `+07:00` thật ở Bronze); 6 alert mỗi incident (144 `alert_id`, 264 event: 5 cặp `FIRING→RESOLVED` và 1 `FIRING` tại cutoff chính); 3 trace mỗi incident (chuỗi hoàn chỉnh 4 span dọc theo cạnh phụ thuộc có `correlation_id`, chuỗi partial `S1→S2→S4→S3` với `S4` available tại `C1+20ph`, 2 span không tương quan, và đúng 1 span mồ côi thật mỗi incident bị Silver quarantine `MISSING_FOREIGN_REFERENCE` — 264 span thô, 240 hợp lệ); và 28 `incident_evidence_link` mỗi incident (10 `SOURCE_REFERENCE`/6 `CORRELATION_ID`/12 `SERVICE_WINDOW`, mọi liên kết đều trỏ tới hàng Silver hợp lệ tại đúng `(source_name, source_record_id, source_version)` và không tạo chứng cứ cho điều kiện thiếu duy nhất của incident thiếu chứng cứ). Replay (300 metric + 48 log) và sửa nguồn (24 bản sửa `source_version` 2, available tại `C1+30ph`) là các lượt giao riêng ngoài batch chính qua `fleet_replay_deliveries`/`fleet_correction_deliveries`, không nằm trong `dataset.records`, để tổng batch chính giữ nguyên ledger; nhãn riêng ghi khóa chứng cứ kỳ vọng, khóa gây nhiễu và khẳng định điều kiện thiếu đã kiểm chứng cho từng incident. File `bronze.sql` của lệnh `generate` được chia thành nhiều câu MERGE, mỗi câu dưới giới hạn Statement API, trong khi kế hoạch chạy thật giữ nguyên giới hạn một câu duy nhất; staged fixture cũng chia file nguồn lớn thành các shard `-NNNN.jsonl` dưới 1 MB.

## Nạp Bronze có guard

Lệnh cần Databricks CLI đã đăng nhập vào profile dự án và ID SQL Warehouse tường minh:

```powershell
uv run python -m synthetic_incidents ingest-bronze `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --scenario walkthrough-a `
  --seed 42 `
  --scenario-clock-utc 2030-04-15T14:20:00Z
```

Trước khi tạo bảng hoặc ghi dữ liệu, lệnh kiểm tra namespace cố định, schema Bronze và đúng hai tên đích. Object có sẵn phải là managed Delta table, có owner đúng với identity hiện tại, comment marker của pipeline và schema cột khớp contract; sai khác nào cũng dừng trước mọi ghi. Lệnh chỉ tạo bảng còn thiếu sau khi cả hai đích vượt qua preflight. Batch manifest và source raw được merge theo khóa contract, đọc lại để đối chiếu payload/hash rồi mới đánh dấu `BRONZE_COMPLETE`. Phát lại cùng batch không thay đổi payload hiện có; batch mới lưu quan sát riêng; source key/version có hash khác bị từ chối trước DDL/DML.

CLI dùng profile để xác thực; token/credential không nhận qua tham số hay được ghi bởi generator. Chạy tuần tự từng batch. Nếu SQL hoặc kết quả vượt giới hạn Statement API, lệnh dừng thay vì đổi namespace hay đường lưu trữ.

## Chuẩn hóa Silver trên Databricks

Sau khi `ingest-bronze` báo batch hoàn tất, dùng đúng batch ID trong dòng kết quả để chạy Silver:

```powershell
uv run python -m synthetic_incidents normalize-silver `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --batch-id YOUR_BRONZE_BATCH_ID
```

Lệnh đọc các source rows và manifest của batch được chỉ định. Nó cũng đối chiếu các bản sao cùng `(source_name, source_record_id, source_version)` ở những batch Bronze đã hoàn tất để khử bản cùng hash ổn định hoặc cách ly `SOURCE_VERSION_CONFLICT`. Trước mọi ghi, runner kiểm cả schema Bronze lẫn đúng 12 tên bảng Silver (11 bảng chuẩn hóa cùng quarantine); bảng đã tồn tại phải là managed Delta do identity hiện tại sở hữu, có marker và schema/nullability chính xác. Bảng thiếu chỉ được tạo sau khi toàn bộ object hiện có vượt preflight.

Payload Bronze không bị sửa. Silver chuẩn hóa timestamp ISO-8601 có offset sang UTC, tạo `business_sha256` từ cột nghiệp vụ theo thứ tự cố định, giữ lineage về batch/payload nguồn và merge theo business key cùng `source_version`. Timestamp nghiệp vụ không parse được, khóa ngoại thiếu, enum/unit/range sai hoặc khoảng hiệu lực lỗi được lưu trong `quarantine_record`; lỗi contract/hash hoặc object đích dừng stage. Mốc `event_time_utc` và `source_available_at_utc` vẫn riêng: row đến muộn còn trong Silver, còn Gold quyết định thời điểm nó khả dụng. Không có kiểm tra đòi telemetry phải hiện diện, nên khoảng trống có chủ đích không thành lỗi schema.

Kết quả in `SILVER_COMPLETE` hoặc `PARTIAL` cùng số row chuẩn hóa/cách ly. Trạng thái và `quarantined_count` chỉ cập nhật manifest của batch đã chọn; chạy lại cùng batch dùng MERGE theo khóa và không nhân bản row. Nếu stage lỗi giữa chừng, chạy lại lệnh đó; không truncate hoặc thay bảng.

## Công bố và truy vấn Gold trên Databricks

Chỉ publish sau khi batch Silver liên quan đã hoàn tất. Chọn incident ID và cutoff tường minh; cutoff dùng thời điểm quan sát giả lập, không phải thời điểm ingest:

```powershell
uv run python -m synthetic_incidents publish-gold `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --incident-id YOUR_INCIDENT_ID `
  --diagnostic-cutoff-utc 2030-04-15T14:20:00Z
```

Trước khi ghi, runner kiểm tra schema/owner/marker/schema cột của `silver_layer` và `gold_layer.incident_timeline`. Chỉ bảng timeline còn thiếu mới được tạo; không thay object sẵn có. Silver context được đọc theo incident, environment, event window và cutoff. Với mỗi source key, Gold chọn `source_version` cao nhất có `source_available_at_utc <= cutoff`, rồi áp dụng cửa sổ nửa mở `[start,end)`. Topology theo hướng caller → dependency chỉ nối service/dependency hiệu lực trong cùng environment. `SERVICE_WINDOW` đơn thuần không đưa service đối chứng vào scope. Mọi evidence giữ `source_name`, `source_record_id`, `source_version`, `source_batch_id`, payload/business hash và thời gian nguồn. Manifest `ingest_batch` của từng cặp `(source_batch_id, source_name)` trong context phải là `SILVER_COMPLETE`; nguồn khác không được dùng không tự chặn publish.

`incident_timeline` là một dòng trên mỗi evidence version, không nhân bản metrics × logs × deployments. Gold chỉ công bố incident event, deployment, metric, log, trace span và alert event; không công bố tài liệu, score, nhãn evaluator hay kết luận nguyên nhân. MERGE chỉ insert. Phát lại cùng incident/cutoff/evidence là idempotent; nếu cùng cutoff có thêm evidence hoặc nội dung lineage khác, runner dừng để không thay snapshot đã xuất bản. Chọn cutoff mới để quan sát dữ liệu đến muộn. Incident/cutoff mới có thể được thêm vào bảng đã chứa incident khác; conflict chỉ xảy ra khi rows cho cùng incident/cutoff đã tồn tại nhưng evidence thay đổi. Mỗi non-incident evidence còn phải có incident link khớp source name/ID/version; `SERVICE_WINDOW` vẫn cần service path, còn link mạnh `SOURCE_REFERENCE`/`CORRELATION_ID` có thể mở rộng scope. Evidence được link từ batch khác vẫn hợp lệ; chỉ dữ liệu cùng môi trường/cửa sổ nhưng không được link mới bị loại.

Có thể thu hẹp cả cửa sổ khi publish và query; hai biên phải truyền cùng nhau và nằm trong incident window. Ví dụ đọc tối đa 1000 hàng đã publish và xem loại telemetry không có quan sát:

```powershell
uv run python -m synthetic_incidents query-gold `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --incident-id YOUR_INCIDENT_ID `
  --diagnostic-cutoff-utc 2030-04-15T14:20:00Z `
  --max-rows 1000
```

Query kiểm tra context Silver hiện tại khớp snapshot Gold; nếu nguồn as-of cutoff đã thay đổi thì nó dừng thay vì ghép hai trạng thái khác nhau. `NO_OBSERVATION` là coverage gap theo service và loại metric/log/trace trong đúng cửa sổ; đây không phải số 0 hay lỗi schema. SQL timeline, context alert → service/dependency → metric và truy nguyên Bronze được mô tả trong [hợp đồng dữ liệu](synthetic-incident-data-contract.md).

Thêm `--alert-event-id YOUR_ALERT_EVENT_ID` vào `query-gold` để xem service/dependency có hiệu lực tại thời điểm alert và metric samples theo service/dependency ID. Deployment và incident event vẫn là các hàng evidence riêng trong timeline.

## Bàn giao corpus retrieval

Chỉ chạy sau khi batch Bronze đã chuẩn hóa thành công trong Silver. Chọn chính xác batch cần công bố và một version cho snapshot allowlist:

```powershell
uv run python -m synthetic_incidents publish-corpus `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --batch-id YOUR_SILVER_COMPLETE_BATCH_ID `
  --manifest-version retrieval-v1
```

Lệnh xác nhận batch có trạng thái `SILVER_COMPLETE`, đọc các source `document_version` của batch và nối từng source key/hash tới đúng Silver row. Chỉ `RUNBOOK` và `POSTMORTEM` được phép; schema row phải khớp contract Silver, và `body_sha256` phải bằng SHA-256 của `body_text` UTF-8. Nội dung không được lấy bằng quét thư mục hoặc đọc nguồn evaluator.

Target file cố định là managed Unity Catalog Volume `ai_incident_commander.bronze_layer.incident_corpus` tại `/Volumes/ai_incident_commander/bronze_layer/incident_corpus`. Nếu Volume chưa có, lệnh tạo nó với marker sở hữu dự án; Volume có sẵn chỉ được dùng khi type, owner và marker khớp. File được đặt theo document ID, `document_version`, `source_version` và content hash; copy tắt overwrite, sau đó đọc lại file dưới cùng profile để đối chiếu content hash. Bản cũ không bị thay khi tài liệu có version/hash mới.

`gold_layer.retrieval_document_manifest` là allowlist dương: mỗi row mang document/version, kind, service/topic, khoảng hiệu lực, `content_sha256`, nguồn/source ID/batch, `payload_sha256`, source availability, contract/generator/seed/ingest metadata và URI Volume. Merge chỉ insert theo khóa `(document_id, document_version, manifest_version, source_version)`; chạy lại cùng batch/version không tạo duplicate hay sửa row cũ. Chọn `--manifest-version` mới cho một lần công bố khác. Consumer retrieval chỉ đọc các URI trong Gold manifest; bước này không tạo index.

Nếu Volume không được hỗ trợ hoặc identity không thể kiểm kê/đọc/ghi file, lệnh dừng và không tạo Gold manifest cho tài liệu đó. Không tự chuyển sang bảng, schema `default` hay cloud storage ngoài phạm vi. Lệnh không sửa grants/tài nguyên cũ; object trùng tên nhưng không chứng minh được ownership sẽ bị từ chối. Đây là kiểm thử quyền của profile đang chạy, không chứng minh least privilege hay quyền của identity retrieval riêng.



## Walkthrough và kiểm thử

- A có baseline, rollout ở checkout cùng deployment đối chứng tại `profile-service`, tín hiệu checkout, trace/request tương quan và quan sát sau mitigation.
- B giữ checkout alert nhưng không tạo metric thay thế cho khoảng trống của dependency. Trace có event time trước cutoff nhưng chỉ khả dụng sau cutoff, nên không thuộc context lúc cutoff.
- C có tín hiệu ở checkout và simulated provider cùng trace coverage/correlation không đồng nhất; fixture chỉ ghi quan sát, không lưu kết luận.

Chạy kiểm tra local tập trung từ thư mục gốc:

```powershell
uv run pytest tests/test_corpus.py tests/test_gold.py tests/test_silver.py tests/test_bronze.py tests/test_generator.py
```

## Dữ liệu đánh giá cục bộ

Input công khai thực tế và rubric riêng chỉ được lưu trong thư mục `data/` ở gốc dự án, đã được Git ignore. Xem [hướng dẫn dữ liệu đánh giá cục bộ](evaluation-data.md) về lệnh validator và ranh giới riêng tư; các case document này không được theo dõi hoặc đồng bộ cùng mã nguồn.

## Module

- `src/synthetic_incidents/config.py`: cấu hình đầu vào bất biến, validation và hash cấu hình.
- `src/synthetic_incidents/catalog.py` và `scenarios.py`: service catalog dùng chung và các quan sát đặc trưng từng walkthrough.
- `src/synthetic_incidents/generator.py`: tạo source rows, tài liệu và lineage link xác định.
- `src/synthetic_incidents/fleet_scenario.py`: topology 8 service/12 cạnh, lưới thời gian 24 incident, nhóm/cutoff/nhãn riêng và kiểm tra từ vựng alias cho scenario `fleet-v2`.
- `src/synthetic_incidents/fleet_telemetry.py`: lưới metric, log, alert, trace, liên kết chứng cứ của batch `fleet-v2`, cùng lượt giao replay/sửa nguồn riêng ngoài batch chính.
- `src/synthetic_incidents/fleet_corpus.py`: corpus `fleet-v2` (64 tài liệu, 108 file revision, đúng ledger section/byte/chunk ở mục 3.7–3.8 của [ledger mục tiêu v2](synthetic-data-targets.md)), các revision đặc biệt chốt hai chiều hiệu lực/khả dụng tại cutoff, và `fleet_corpus_statistics` đo p50/p95/max cùng token ước lượng `bytes_div_4_ceil_v1`.
- `src/synthetic_incidents/fleet_labels.py`: suy diễn nhãn chứng cứ riêng (khóa kỳ vọng/gây nhiễu và khẳng định điều kiện thiếu) từ bản ghi đã sinh.
- `src/synthetic_incidents/fleet_corpus_trap_text.py`, `fleet_sentinel.py` và `fleet_traps.py`: các câu bẫy nhúng vào section corpus hiện có trong cùng lớp byte, sentinel vô hại suy ra từ cấu hình mang như dữ liệu không đáng tin ở corpus và log, và nhãn bẫy riêng suy diễn khóa hợp lệ/loại trừ/kỳ vọng chính xác từ bản ghi đã sinh.
- `src/synthetic_incidents/bronze.py`: target cố định, guard ownership/schema và orchestration batch idempotent.
- `src/synthetic_incidents/bronze_records.py`: kiểm row batch/source đã lưu và xung đột source key/version dùng chung cho SQL và notebook.
- `src/synthetic_incidents/staged_fixture.py`: contract manifest/source file staged, verify hash/batch/logical hash và writer input local.
- `src/synthetic_incidents/bronze_notebook.py`: thứ tự ingest notebook (guard, conflict, tạo bảng thiếu, merge, read-back, mark complete).
- `src/synthetic_incidents/databricks_bronze.py`: adapter Spark/Volume cho Bronze notebook.
- `notebooks/bronze_ingest.py`: notebook Bronze nhận `batch_id`, đọc staged fixture và trả JSON trạng thái.
- `src/synthetic_incidents/silver_contracts.py`: schemas Silver/quarantine, target cố định và type cho batch/lineage.
- `src/synthetic_incidents/silver.py`: parse/chuẩn hóa nghiệp vụ, hash canonical và orchestration Silver idempotent.
- `src/synthetic_incidents/silver_references.py`: kiểm foreign key, thời gian hiệu lực, overlap và link nguồn.
- `src/synthetic_incidents/silver_sql.py`: render các câu `MERGE` Silver/quarantine có guard key.
- `src/synthetic_incidents/databricks_silver.py`: preflight, đọc Bronze, merge/read-back Silver và cập nhật status batch.
- `src/synthetic_incidents/databricks_sql.py`: adapter SQL Statements API qua Databricks CLI và kiểm metadata Unity Catalog.

- `src/synthetic_incidents/gold_contracts.py`: schema timeline, target Gold cố định, context/gap types và store protocol.
- `src/synthetic_incidents/gold.py`: lọc as-of, dependency scope, timeline/provenance, telemetry gap và publication/read orchestration.
- `src/synthetic_incidents/gold_sql.py`: insert-only merge cùng bounded timeline/context query SQL.
- `src/synthetic_incidents/databricks_gold.py`: guarded Silver/Gold inventory, bounded reads, source-batch preflight, immutable snapshot checks và read-back.
- `src/synthetic_incidents/corpus_contracts.py`: target managed Volume cố định, schema Gold manifest, allowlist document kinds và types cho publication.
- `src/synthetic_incidents/corpus.py`: validate source/version/hash, lập kế hoạch file bất biến và điều phối publication/read-back.
- `src/synthetic_incidents/corpus_sql.py`: DDL, guard và insert-only SQL cho `retrieval_document_manifest`.
- `src/synthetic_incidents/databricks_corpus.py`: guard inventory và owner; chỉ đọc batch document Silver đã chọn, ghi/đọc file Volume chính xác và kiểm Gold manifest.
- `src/synthetic_incidents/sql.py`: render SQL preview cục bộ và manifest.
- `src/synthetic_incidents/cli.py`: giao diện offline `generate`/`stage-fixture`, lệnh `validate-eval-cases` cho dữ liệu evaluator cục bộ và các lệnh có guard `ingest-bronze`/`normalize-silver`/`publish-gold`/`query-gold`/`publish-corpus`.
- `src/synthetic_incidents/evaluator_cases.py`: kiểm tra rubric riêng cục bộ với fixture tái sinh, input công khai và sentinel rò rỉ; không tải nhãn vào corpus hoặc runtime agent.
