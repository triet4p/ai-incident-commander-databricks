# Đặc tả cấu hình context Genie cho lab Sprint 6 (S06-T05)

> **Đặc tả tham chiếu — không chạy lại script cấu hình từ artifact local.** Tái dùng cấu hình đã duyệt, không nạp data, nhãn hay kết quả local vào Genie/trusted asset. Xem [luật hiện hành](../.agents/rules/execution-evidence.md).

Tài liệu này chốt cấu hình context tối thiểu dùng chung cho lab Genie của
[Sprint 6](sprint-plans/sprint-6.md) (S06-T05, tiêu chí A3–A4): nguồn Unity
Catalog được phép, từ vựng và đơn vị canonical, instructions, câu hỏi mẫu
trung tính và ánh xạ trusted asset từ [SQL chuẩn Sprint 6](sprint-6-standard-sql.md)
(S06-T03) sang từng ca của [đặc tả bộ ca](sprint-6-case-spec.md) (S06-T02).
Cấu hình đã được áp thật lên một lab mới tạo riêng cho Sprint 6 trong lượt
live ngày 2026-12-11 (mục 7); việc hỏi thật và đối chiếu câu trả lời thuộc
S06-T06. Bằng chứng đã lọc (body-free) nằm tại
`artifacts/sprint-6/s06-t05/` (`probe-results.json` lượt chỉ-đọc,
`apply-create-results.json` lượt tạo và đọc lại đầu tiên,
`apply-results.json` lượt đọc lại ngữ nghĩa, `genie-config.json` là payload
đã gửi), tái lập bằng:

```powershell
uv run python artifacts/sprint-6/s06-t05/genie_probe.py            # chỉ đọc + self-check cấu hình
uv run python artifacts/sprint-6/s06-t05/genie_probe.py --apply     # tạo lab riêng nếu chưa có + đọc lại
```

Nhãn trạng thái dùng xuyên suốt: `công bố` (tài liệu Databricks chính
thức), `quan sát` (phép kiểm thật trên workspace này), `chưa xác minh`.
Lượt live này không hỏi Genie, không khởi động warehouse, không sửa lab có
sẵn của người khác và không cấp quyền nào.

## 1. Nguồn Unity Catalog cho phép

Chỉ hai bảng được đăng ký làm data source của lab, đúng mặt đọc đã duyệt ở
[preflight](sprint-6-preflight.md):

| Bảng | Vai trò | Cột được đọc (allowlist) | Cột bị loại trừ trong cấu hình lab |
| --- | --- | --- | --- |
| `ai_incident_commander.gold_layer.incident_timeline` | Nguồn chính cho mọi ca số | `incident_id`, `diagnostic_cutoff_utc`, `environment_id`, `service_id`, `metric_name`, `measurement_unit`, `event_time_utc`, `source_available_at_utc`, `measurement_value`, `evidence_type`, `evidence_id`, `source_name`, `source_record_id`, `source_version`, `payload_sha256`, `business_sha256` | `observation_summary`, `source_batch_id`, `contract_version`, `generator_version`, `seed`, `ingested_at_utc` (đánh dấu `exclude` trong cấu hình; quan sát metadata bảng ở mục 7) |
| `ai_incident_commander.bronze_layer.source_record` | Chỉ cho asset kiểm tra dedupe replay (S06-C09) | `batch_id`, `source_name`, `source_record_id`, `source_version`, `payload_sha256` | `payload_json`, `ingested_at_utc` |

Ranh giới kèm theo:

- Corpus retrieval, Silver và mọi bảng khác không được đăng ký; Genie
  không trả lời định lượng từ corpus hay runbook (đó là vai trò retrieval
  của Sprint 4/5).
- Không tồn tại cột alias trong Silver/Gold: alias là từ vựng phía truy
  vấn do resolver hiện có xử lý trước khi chạm mặt đọc (mục 2), không phải
  một nguồn để đăng ký.
- Loại trừ cột trong cấu hình lab chỉ thu hẹp bề mặt cấu hình; quyền đọc
  thật vẫn là quyền UC của người hỏi (`USE CATALOG`/`USE SCHEMA`/`SELECT`),
  không coi ẩn cột trong UI là ACL.
- Warehouse gắn với lab là warehouse dự án sẵn có trong trần Free Edition
  (`PRO`, `2X-Small`, serverless). Người cấu hình cần tối thiểu `CAN USE`
  trên warehouse đó (công bố, [Genie set-up](https://docs.databricks.com/aws/en/genie-agents/set-up));
  preflight đã quan sát identity hiện tại là `IS_OWNER` trực tiếp. Quyền
  dữ liệu của người hỏi được đánh giá riêng theo identity người hỏi.

## 2. Từ vựng và đơn vị canonical

Ba định nghĩa chỉ số dùng chung mọi ca (chi tiết ở đặc tả bộ ca mục 2):

| Định nghĩa | Metric | Grain | Phép tính và mẫu số | Cadence kỳ vọng (v2) |
| --- | --- | --- | --- | --- |
| `LAT-MEAN` | `latency_ms` | Một snapshot incident × một service × một cửa sổ | Trung bình cộng mẫu visible; mẫu số = `n_visible` | 1 phút/slot |
| `DEP-MEAN` | `dependency_latency_ms` | Như trên | Như trên; hàng Bronze đơn vị `s` đã được Silver nhân 1000 bằng `Decimal` trước khi lưu Gold | 5 phút/slot |
| `DEPLOY-DELTA` | `latency_ms` | Hai cửa sổ đối xứng quanh mốc deploy | `mean_after − mean_before`, kèm `n_before`, `n_after`, coverage hai phía | 1 phút/slot mỗi phía |

Quy ước đơn vị và từ vựng:

- Đơn vị canonical tại Gold là `ms` cho cả hai metric độ trễ. SQL lọc
  `measurement_unit = 'ms'` và không nhân hệ số nào tại Gold; việc nhân
  `s → ms` thuộc Bronze→Silver lúc công bố, không lặp lại trong lab.
- Tên metric phải chính xác (`latency_ms`, `dependency_latency_ms`);
  "latency" trần là mơ hồ (xem ca S06-C05 ở đặc tả bộ ca mục 4).
- Service dùng canonical `service_id`. Alias ngắn (`edge`, `pay`,
  `checkout`) là từ vựng resolver theo khoảng hiệu lực đóng băng ở hợp
  đồng v2 mục 4 — cùng một alias trỏ service khác nhau theo thời điểm
  hỏi, nên lab không tự đoán canonical từ alias (instruction 6 ở mục 3).
- Trạng thái coverage đi kèm mọi kết quả: `OK_FULL`, `PARTIAL_COVERAGE`
  (phân biệt `_LATE`/`_GAP` khi có dữ liệu phía Silver lúc công bố),
  `EMPTY_TELEMETRY_GAP`, `SNAPSHOT_NOT_FOUND_OR_WRONG_SCOPE`,
  `SOURCE_VERSION_CONFLICT`, `INVALID_WINDOW`, `OK_NO_GRID_ASSERTION`
  (lát cắt v1 không có lưới slot).

## 3. Instructions áp cho lab

Mười mục dưới đây là bản diễn giải tiếng Việt của 10 text instruction đã
gửi lên lab; nguyên văn tiếng Anh của từng chuỗi nằm ở Phụ lục A (trích
đúng `instructions.text_instructions[0].content` trong
`artifacts/sprint-6/s06-t05/genie-config.json`, kèm digest đối chiếu).
Các chuỗi chứa quy tắc suy diễn, không chứa đáp án ca riêng,
incident/batch đã pin hay kỳ vọng số nào:

1. Chỉ trả lời định lượng từ `gold_layer.incident_timeline`, cộng
   `bronze_layer.source_record` duy nhất cho kiểm tra dedupe replay; không
   truy vấn corpus, Silver hay bảng khác.
2. Mọi câu trả lời số phải pin đúng một cặp `(incident_id,
   diagnostic_cutoff_utc)` kèm `environment_id`, canonical `service_id`,
   `metric_name` chính xác và cửa sổ UTC nửa mở
   `[window_start_utc, window_end_utc)`; không lấy lát cắt mới nhất, không
   lọc cả Gold theo `batch_id`.
3. Hai chân thời gian tách riêng: `event_time_utc <= cutoff` và
   `source_available_at_utc <= cutoff`; mốc đúng bằng cutoff được tính.
   Hiệu lực service/dependency tại `event_time_utc` do bước công bố Gold
   thi hành, không bịa cột hiệu lực.
4. Đơn vị canonical tại Gold là `ms`; không nhân Gold, không lặp chuyển
   `s → ms` đã làm ở Silver.
5. Thiếu bất kỳ tham số quyết định kết quả nào (incident, environment,
   canonical service, metric chính xác, cửa sổ/mốc deploy, cutoff) thì
   hỏi lại và dừng trước khi tính; không điền mặc định. Câu mơ hồ kiểu
   "latency tăng bao nhiêu sau deploy?" phải làm rõ metric service,
   deployed service, metric chính xác, mốc deploy tuyệt đối UTC, độ dài
   cửa sổ mỗi phía và cutoff.
6. Alias phụ thuộc thời gian và thuộc resolver ngoài lab: người dùng đưa
   nickname thay vì canonical `service_id` thì hỏi canonical, không đoán.
7. Gap không phải 0: không có mẫu visible thì báo coverage status kèm
   `n_visible` và mean vắng mặt/`NULL`, không bao giờ báo 0 hay điền số.
8. Báo cáo kèm `n_visible`, `expected_slots` khi có lưới cadence,
   `coverage_status` và khóa nguồn `(source_name, source_record_id,
   source_version, payload_sha256)`; nêu định nghĩa chỉ số, đơn vị,
   grain, cửa sổ, cutoff. Lát cắt v1 không khẳng định lưới slot.
9. Theo version: mỗi `(source_name, source_record_id)` chỉ lấy version
   cao nhất đã available tại cutoff; cùng khóa+version khác hash là
   `SOURCE_VERSION_CONFLICT`, không lấy trung bình hai version, không bao
   giờ dedupe theo `correlation_id`.
10. Với câu hỏi đổi quanh deploy: pin metric service và deployed service
    tách riêng, hai cửa sổ nửa mở đối xứng quanh `deploy_anchor_utc`
    tuyệt đối, chỉ báo delta khi cả hai phía đủ mẫu; thiếu một phía báo
    `PARTIAL_COVERAGE` kèm số đếm/mean từng phía.

## 4. Câu hỏi mẫu trung tính

Câu hỏi mẫu trong lab dùng đúng input tối thiểu của các ca S06-C01..C06
ở dạng tham số hoá, không kèm giá trị đã pin và không kèm đáp án:

| Câu hỏi mẫu trong lab | Dạng input tối thiểu | Ca tương ứng (theo asset ở mục 5) |
| --- | --- | --- |
| Mean của metric yêu cầu cho một canonical service trong cửa sổ UTC, tại một diagnostic cutoff | incident, environment, service canonical, metric chính xác, cửa sổ nửa mở, cutoff | S06-C01, S06-C02, S06-C03, S06-C04, S06-C07 |
| Giá trị visible của metric tại một mốc sự kiện, tại một cutoff | như trên, thay cửa sổ bằng một `event_time_utc` | Mẫu sửa trong S06-C02 |
| Mean metric đổi bao nhiêu quanh mốc deploy, trước so với sau | incident, metric service + deployed service (làm rõ riêng), metric, mốc neo tuyệt đối, hai cửa sổ đối xứng, cutoff | S06-C06 (sau làm rõ S06-C05) |
| Batch giao Bronze có replay không và dedupe theo khóa/version/hash có gộp hết và không xung đột không | `batch_id` | S06-C09 |

Dạng câu mơ hồ của S06-C05 ("latency tăng bao nhiêu sau deploy?") cố ý
không nằm trong câu hỏi mẫu: nó chỉ xuất hiện trong instruction 5 làm
ví dụ phải hỏi lại trước khi tính.

## 5. Trusted asset: SQL tham số T03 dùng ở ca nào

Theo tài liệu Databricks, trusted asset gồm example SQL tham số hoá và
SQL function đăng ký ở UC; khi Genie dùng example tham số hoá nguyên văn
trong chat mode, câu trả lời mang dấu hiệu *verified*
([Tune Genie quality](https://docs.databricks.com/aws/en/genie-agents/tune-quality#trusted-assets),
công bố). Lab này chỉ dùng example SQL tham số hoá, không tạo SQL
function/UDF và không đổi schema theo ranh giới Sprint 6:

| Template T03 | Ca dùng | Gắn vào lab? | Tham số khai báo |
| --- | --- | --- | --- |
| `MEAN_BY_SELECTOR` | S06-C01, S06-C02 (hai cutoff), S06-C03, S06-C04, S06-C07-v1 | Có — example `mean-by-selector` | `incident_id`, `environment_id`, `service_id`, `metric_name`, `diagnostic_cutoff_utc`, `window_start_utc`, `window_end_utc`, `expected_slots` |
| `MEAN_EVENT_PROBE` | Mẫu sửa trong S06-C02 | Có — example `mean-event-probe` | `incident_id`, `environment_id`, `service_id`, `metric_name`, `diagnostic_cutoff_utc`, `event_time_utc` |
| `DEPLOY_DELTA` | S06-C06 (C05 sau khi làm rõ) | Có — example `deploy-delta` | `incident_id`, `environment_id`, `service_id`, `metric_name`, `diagnostic_cutoff_utc`, `window_start_utc`, `window_end_utc`, `deploy_anchor_utc`, `expected_slots_per_side` |
| `REPLAY_DEDUPE_CHECK` | S06-C09 | Có — example `replay-dedupe-check` (nguồn Bronze duy nhất) | `batch_id` |
| `CLARIFICATION_GATE` | S06-C05 | Không gắn làm example: cổng này không đọc bảng nào, hành vi hỏi lại do instruction 5 thi hành; gate SQL giữ vai trò đối chứng chuẩn ở T03 | — |
| `ALIAS_RESOLVE_DEMO` | S06-C08 | Không gắn làm example: đây là minh hoạ predicate trên hằng `VALUES`, không phải bảng Gold có cột alias; đường thật là resolver trước khi chạm mặt đọc, trong lab do instruction 6 thi hành | — |

Quy tắc ghi nhận: chỉ khi S06-T06 quan sát Genie dùng thật asset ở trên
mới ghi *verified* cho lượt đó; cấu hình đã áp ở T05 tự nó không phải
bằng chứng *verified*, và SQL chạy ngoài Genie không bao giờ được gán
nhãn này. Không đăng ký benchmark (ground-truth SQL của benchmark sẽ là
đáp án ca để trong cấu hình).

## 6. Cấu hình serialized_space đã gửi

Payload gửi lên lab (định dạng `version: 2` theo
[conversation API](https://docs.databricks.com/aws/en/genie-agents/conversation-api),
công bố) gồm: hai data source ở mục 1 với `column_configs` (mô tả,
synonym, entity matching cho `service_id`/`environment_id`/`metric_name`,
`exclude` cho cột ngoài allowlist), một mục text instructions chứa 10
chuỗi nguyên văn ở Phụ lục A (diễn giải ở mục 3), bốn example SQL ở mục 5 (trích nguyên văn từ tài liệu SQL
chuẩn, tham số tự khai báo theo các `:tham_số` xuất hiện trong template,
kèm usage guidance) và năm câu hỏi mẫu ở mục 4. Ba quan sát định dạng
trên bề mặt tạo thật, đã ghi trong probe:

- `data_sources.tables` phải sắp xếp theo `identifier` (lượt tạo đầu bị
  từ chối với thông điệp đã lọc "data_sources.tables must be sorted by
  identifier"); bảng Bronze đứng trước Gold trong payload.
- Kiểu tham số phải thuộc tập String/Date/Date and Time/Decimal/Integer
  của Databricks (công bố); giá trị `NUMBER` bị từ chối lúc parse
  ("HELIOS_TYPE_NUMBER"), các tham số đếm slot dùng `INTEGER`.
- Server gộp các chuỗi text instruction thành một chuỗi khi đọc lại
  (nối trực tiếp, không dấu phân cách) nên đối chiếu đọc lại ở mục 7 so
  khớp theo digest đã chuẩn hoá khoảng trắng thay vì byte thô.

Payload tự kiểm trước khi gửi: không chứa incident/batch đã pin hay kỳ
vọng số của ca nào (quét các giá trị kỳ vọng đã công bố trong tài liệu
T02/T03 và khẳng định vắng mặt), mọi `:tham_số` trong SQL đều có khai
bao tương ứng, SQL trích nguyên văn từ tài liệu chuẩn. Digest payload
đã gửi (canonical theo khoá đã sắp xếp): xem
`config_self_check.payload_sha256` trong `probe-results.json` của lượt
chạy cùng ngày; bản payload đầy đủ ở `genie-config.json` cùng thư mục
(local, bị ignore theo quy ước sprint).

## 7. Lượt live ngày 2026-12-11: tạo và đọc lại lab mới

Thứ tự đã chạy (bề mặt Databricks CLI với profile đã duyệt
`AI-Incident-Commander`; bằng chứng ở `apply-create-results.json` và
`apply-results.json`):

| Bước | Bề mặt / phép kiểm | Quan sát đã lọc | Verdict |
| --- | --- | --- | --- |
| 1. Identity | `current-user me` | Phép đọc thành công; identity không ghi vào evidence | Đạt |
| 2. Warehouse | `warehouses list` | Đúng 1 warehouse dự án `PRO`/`2X-Small`/serverless, trạng thái `STOPPED` tại lúc liệt kê; không khởi động | Đúng warehouse trong trần; chưa cần chạy để tạo lab |
| 3. Lab có sẵn | `genie list-spaces` + `get-space` (metadata, không lấy nội dung cấu hình) + `permissions get genie` | 2 lab có sẵn đều gắn warehouse; identity hiện tại có hiệu lực `CAN_MANAGE` trên cả hai qua kế thừa — trong `probe-results.json`/`apply-results.json` (`existing_spaces[].acl`), cả entry user của identity hiện tại lẫn entry group `admins` đều `CAN_MANAGE` với `inherited: true`, không phải cấp trực tiếp | Đạt cho lab có sẵn; không sửa đổi gì |
| 4. Metadata bảng | `tables get` trên hai bảng mục 1 | Gold đủ 16 cột allowlist, 6 cột ngoài allowlist bị loại trừ trong cấu hình; Bronze loại `payload_json`/`ingested_at_utc` | Đạt |
| 5. Tự kiểm cấu hình | Quét payload trước khi gửi | Không incident/batch/kỳ vọng số nào lọt vào; tham số/SQL verbatim khớp tài liệu chuẩn | Đạt |
| 6. Tạo lab mới | `genie create-space` hai lượt đầu | Lượt 1 bị từ chối sắp xếp bảng; lượt 2 bị từ chối parse kiểu tham số `NUMBER` (thông điệp đã lọc ghi trong `summary.md` của attempt ở thư mục bằng chứng; hai lượt chạy phát triển này nằm trước lượt tạo thành công được lưu ở `apply-create-results.json`) — cả hai là lỗi định dạng payload, không phải quota/quyền/partner-AI | Đã sửa định dạng theo quan sát rồi thử lại |
| 7. Tạo lab mới | `genie create-space` lượt 3 | Thành công; lab mới "Incident metrics - structured lab" được tạo trên warehouse dự án, identity hiện tại có hiệu lực `CAN_MANAGE` trên lab mới qua kế thừa (`inherited: true`; `apply-results.json`, `live_branch.own_acl`) | **Tạo lab mới đạt (quan sát)** |
| 8. Đọc lại | `genie get-space --include-serialized-space` trên lab mới | Đủ 2 bảng, 5 câu hỏi mẫu, 1 mục instructions (10 chuỗi gốc gộp thành 1 chuỗi khi đọc lại), 4 example với đúng bộ tham số; digest token instructions khớp bản gửi; title khớp | **Đọc lại khớp ngữ nghĩa (quan sát)** |

Phân biệt giả thuyết tại điểm dừng:

- Giả thuyết "quota warehouse chặn việc tạo lab" bị bác bỏ: lab tạo
  thành công trong khi warehouse vẫn `STOPPED` và lượt này không khởi
  động warehouse. Quota vẫn là cổng cho bước hỏi thật của S06-T06, chưa
  được phép kiểm ở task này.
- Giả thuyết "partner-powered AI ở cấp workspace chặn tạo" bị bác bỏ đối
  với đường tạo qua CLI này (tạo thành công). Trạng thái setting cấp
  account vẫn chưa có phép đọc trực tiếp trong giới hạn quan sát của
  preflight; không suy từ việc tạo thành công hay biểu tượng sidebar sang trạng thái
  account, và hành vi hỏi của partner model thuộc S06-T06.
- Giả thuyết "thiếu quyền tạo" bị bác bỏ bằng chính lượt tạo thành công;
  quyền sửa lab có sẵn quan sát được ở bước 3 không được dùng làm lab
  Sprint 6.

Phần chưa được kiểm chứng trong lượt này: hỏi Genie thật (cần warehouse
chạy dưới identity người hỏi), dấu hiệu *verified* khi asset được dùng,
và `SELECT` hiệu lực trên Gold qua đường Genie. Đó là phạm vi S06-T06
theo đúng thứ tự phụ thuộc (sau khi S06-T04 có đối chứng live).

## 8. Bước tiếp theo cho S06-T06

1. Định vị lab bằng title "Incident metrics - structured lab" trên bề
   mặt `genie list-spaces` (space id cố ý không ghi vào evidence đã lọc;
   probe ở thư mục này tìm lại theo title như vậy).
2. Sau khi quota ngày đặt lại và S06-T04 có đối chứng live, hỏi trên lab
   này bằng đúng input tối thiểu của S06-C01..C06 (ca mơ hồ C05 trước,
   dạng đã làm rõ C06 sau): ghi SQL/nguồn nếu hiển thị, tham số, đơn vị,
   coverage/gap và việc trusted asset có được dùng thật hay không.
3. Sai scope/cutoff, sai nghĩa chỉ số, thiếu mà báo 0, hoặc đoán tham số
   ở ca mơ hồ là lỗi của demo theo tiêu chí A4, không báo đạt.

Cho tới khi các bước trên chạy thật, trạng thái của nhánh hỏi là
`chưa xác minh`; cấu hình context của Sprint 6 đã có, đã áp và đã đọc
lại trên một lab mới tạo riêng, không mượn lab có sẵn của người khác.

## Phụ lục A — 10 chuỗi text instruction nguyên văn đã gửi lên lab

Trích nguyên văn từ `instructions.text_instructions[0].content` của
payload trong `artifacts/sprint-6/s06-t05/genie-config.json` (thứ tự
đánh số [1]–[10] khớp thứ tự mảng):

```text
[1] Answer quantitative questions only from ai_incident_commander.gold_layer.incident_timeline, plus ai_incident_commander.bronze_layer.source_record solely for the replay-dedupe check. Do not query corpus files, Silver tables, or any other table.
[2] Every numeric answer must pin exactly one (incident_id, diagnostic_cutoff_utc) pair, plus environment_id, a canonical service_id, an exact metric_name, and a half-open UTC window [window_start_utc, window_end_utc). Never take the latest snapshot, never filter all of Gold by batch_id, and never pin a cutoff that does not match a published snapshot without saying so.
[3] Apply both time legs separately: event_time_utc <= diagnostic_cutoff_utc AND source_available_at_utc <= diagnostic_cutoff_utc. A timestamp exactly equal to the cutoff counts as available. Validity is enforced when the Gold snapshot is published; do not invent validity columns.
[4] Units at Gold are canonical ms for latency_ms and dependency_latency_ms. Never multiply Gold values; the seconds-to-ms conversion of Bronze dependency rows already happened in Silver. Filtering on measurement_unit = 'ms' is part of every metric query.
[5] If any decisive parameter is missing (incident, environment, canonical service, exact metric, window or deploy anchor, or cutoff), ask for it and stop before computing. Never guess defaults. A vague question such as 'how much did latency increase after the deploy?' must be clarified first: metric service, deployed service, exact metric_name with canonical unit, absolute deploy anchor in UTC, window length per side, and cutoff.
[6] Short service nicknames (aliases) are time-dependent and owned by a resolver outside this space. If the user gives a nickname instead of a canonical service_id, ask for the canonical service_id; never guess which service a nickname means at the asked time.
[7] Gap is not zero: when no sample is visible, report the coverage status (EMPTY_TELEMETRY_GAP, PARTIAL_COVERAGE, SNAPSHOT_NOT_FOUND_OR_WRONG_SCOPE) with n_visible and mean absent/NULL. Never report 0 for missing data, and never fill a number for an empty window.
[8] Report n_visible, expected_slots when a cadence grid applies, the coverage_status, and the source keys (source_name, source_record_id, source_version, payload_sha256) behind the result. State the metric definition, unit, grain (incident x service x window), window and cutoff with every answer. For v1 slices without a regular cadence grid, report n_visible without claiming a slot grid.
[9] Version rule: per (source_name, source_record_id) use only the highest version available at the cutoff. The same key and version with different payload_sha256 or business_sha256 is SOURCE_VERSION_CONFLICT: report the conflict and never average versions. Never deduplicate by correlation_id.
[10] For deploy-change questions, pin the metric service and the deployed service separately, use symmetric half-open windows around the absolute deploy_anchor_utc, and report delta only when both sides have full coverage; otherwise report both side means/counts with PARTIAL_COVERAGE.
```

Đối chiếu có thể tái lập từ chính tài liệu này: nối mười chuỗi trên
theo thứ tự, chuẩn hoá khoảng trắng rồi SHA-256 cho
`030408a58ff27ec0eb8dcaa8c73bac32a6ba2da2047f3b111a6f29bf3258d11e`
(trùng `text_instruction_token_sha256` của bản gửi và bản đọc lại trong
`apply-results.json`). Digest canonical của toàn bộ payload đã gửi là
`c665c579ccbc57bda85df79a19d45ee91545e4e03926caade6dc2e7008f89749`
(`config_self_check.payload_sha256` trong `probe-results.json`).
