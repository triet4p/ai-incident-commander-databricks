# Mục tiêu dữ liệu v2 và kiểm kê fixture v1

> **Đặc tả tham chiếu và kiểm kê lịch sử — không chạy lại lệnh kiểm kê local.** Giữ mục tiêu/gate đã duyệt, tạo và đo dữ liệu mới trên Databricks theo [luật hiện hành](../.agents/rules/execution-evidence.md).

Tài liệu này chốt khung đo cho Sprint 5: số liệu v1 đo được trên fixture hiện tại, mục tiêu v2 chọn đúng một giá trị trong mỗi dải của kế hoạch, quota case và giao thức hiệu chuẩn. Mọi con số đều kèm mẫu số, đơn vị và cách đo; không có tuyên bố chất lượng retrieval hay agent.

Phạm vi của tài liệu này chỉ là khung đo. Nó không đổi generator, schema hay pipeline, không chốt quyết định thuộc S05-T02 về hợp đồng đọc, và không publish lên Databricks. Các quyết định cần đổi giao diện đọc được nêu tên riêng ở mục 9 để T02 quyết, không tự áp dụng ở đây.

## 1. Phương pháp và bằng chứng đo v1

Đo bằng lệnh tái lập được, chạy local tại thư mục gốc repository:

```powershell
uv run python -m synthetic_incidents generate --scenario walkthrough-a --seed 42 --output-dir artifacts/sprint-5/s05-t01/cli/walkthrough-a
uv run python -m synthetic_incidents generate --scenario walkthrough-b --seed 42 --output-dir artifacts/sprint-5/s05-t01/cli/walkthrough-b
uv run python -m synthetic_incidents generate --scenario walkthrough-c --seed 42 --output-dir artifacts/sprint-5/s05-t01/cli/walkthrough-c
uv run python artifacts/sprint-5/s05-t01/measure_v1.py
```

Cấu hình mặc định cho cả ba lần đo: `seed=42`, `scenario_clock_utc=2030-04-15T14:20:00Z`, `traffic_scale=1.0` (`src/synthetic_incidents/config.py:16-27`). Script đo dùng đúng đường code mà CLI gọi (`generate_dataset`) và đối chiếu hash với đầu ra CLI; hai đường cho cùng `logical_sha256`. Kết quả nào không quan sát được bằng đường local đều ghi rõ ở mục liên quan.

Bằng chứng thô nằm tại `artifacts/sprint-5/s05-t01/` (thư mục bị ignore): `inventory.json`, `measure_v1.py`, đầu ra CLI trong `cli/<scenario>/` và nhật ký lệnh. Lệnh và hash được tóm tắt trong `artifacts/sprint-5/s05-t01/README.md`.

Quy ước đo dùng xuyên suốt tài liệu:

- Phần trăm vị trí (percentile) dùng nearest-rank: sắp xếp tăng dần, lấy phần tử ở chỉ số `ceil(p × n) − 1` (đếm từ 0).
- Section theo rule của code chunking hiện tại: regex bytes `(?m)^(#{1,6})[ \t]+([^\r\n]+?)[ \t]*\r?$` tại `src/synthetic_incidents/retrieval_chunking.py:50`, và hàm `_section_spans` ở dòng 256–275 (một preamble trước heading đầu tiên được tính là một span). Rule hợp đồng đếm heading cấp 1–3 là cùng regex nhưng giới hạn `#{1,3}` được nêu khi khác nhau.
- Chunk v1 đo tại `strategy=section`, `max_bytes=600`, `overlap_bytes=0`, `boundary=utf8` bằng `build_chunks` trên `VerifiedDocument` dựng từ chính `body_text` của fixture.
- Silver v1 đo bằng builder local `build_silver_plan` (`src/synthetic_incidents/silver.py:364`) với `BronzeSourceRow` dựng từ generator như trong `tests/test_silver.py:41-63`. Không ghi lên workspace; đường live-only được ghi riêng khi cần.

## 2. Kiểm kê v1 đã đo

### 2.1 Định danh batch

Ba scenario dùng chung catalog và corpus nhưng `batch_id` khác nhau vì `config_sha256` chứa tên scenario.

| Scenario | `batch_id` | `logical_sha256` | `config_sha256` (12 ký tự đầu) | Tổng raw record |
| --- | --- | --- | --- | --- |
| walkthrough-a | `batch-d4abd05d39f9e7f9df9935da` | `3df5c231219a6237e2f0b02008b46141f659e270e28259d64c210f052da2fc98` | `8681a0f971ae` | 265 |
| walkthrough-b | `batch-358f83f69163d956b58523b0` | `a74572d609ac103b4e65bd8daafc1141bda723ae069fcfb3d1b3a94552acde84` | `110e898b6363` | 211 |
| walkthrough-c | `batch-1337fddd81c65839141dd685` | `c211197addf51bb95144940e0a5fd85068ed1a9b794c6d5d14cd709e82702e5c` | `a561b265c586` | 243 |

`logical_sha256` ở đây là hash code đường thẳng và CLI giống nhau, đúng nghĩa bất biến “cùng seed + config tái tạo cùng danh tính” của kế hoạch.

### 2.2 Hàng thô theo nguồn và ID phân biệt

Số hàng là số `SourceRecord` theo `source_name`; mẫu số của cột ID là số hàng của nguồn đó.

| Nguồn | A | B | C | ID phân biệt (mẫu số) |
| --- | --- | --- | --- | --- |
| `service` | 6 | 6 | 6 | 6 `service_id` / 6 hàng |
| `service_dependency` | 4 | 4 | 4 | 4 cạnh (caller, dependency) / 4 hàng |
| `incident` | 1 | 1 | 1 | 1 `incident_id` / 1 hàng |
| `incident_event` | 5 | 3 | 4 | 1 `incident_id` trong cả ba scenario |
| `incident_evidence_link` | 132 | 105 | 121 | theo incident duy nhất; cơ số `SERVICE_WINDOW` chiếm 91–111 |
| `deployment` | 2 | 0 | 1 | 2/0/1 `deployment_id`; mọi deployment đều `SUCCEEDED` |
| `metric_sample` | 99 | 81 | 90 | 3 tên metric; 18 cặp (service × metric); mẫu/cặp: A có 4/6/7, B có 4/5, C có 4/5/6 |
| `log_event` | 2 | 1 | 2 | 2/1/2 `log_event_id`; severity: A INFO 1 + ERROR 1, B WARN 1, C WARN 1 + ERROR 1 |
| `alert_event` | 2 | 1 | 2 | A: 1 `alert_id` (FIRING→RESOLVED); B: 1 FIRING; C: 2 FIRING |
| `trace_span` | 7 | 4 | 7 | A/C: 2 trace (4+3 span); B: 1 trace (4 span); 0 orphan trong cả ba |
| `document_version` | 5 | 5 | 5 | 3 `document_id`; 2 tài liệu có 2 revision, 1 tài liệu có 1 revision |

Topology: 1 `environment_id` là `synthetic-production`; 6 service cố định trong `catalog.py:5-12`, 4 cạnh cố định ở dòng 14–19, giống hệt ở ba scenario. Cửa sổ incident là `[clock−35ph, clock+10ph]` (45 phút) với `diagnostic_cutoff_utc = clock` (`generator.py:356-409`).

Metric: 3 tên là `latency_ms` (`ms`), `error_rate` (`ratio`), `request_rate` (`requests_per_second`). Các mẫu “khỏe” lặp ở offset −35/−30/−25/−20 phút cho mọi service nên nhịp danh nghĩa là 5 phút, nhưng nhịp quan sát giữa hai mẫu liên tiếp trong một cặp thay đổi vì các khoảnh khắc kế hoạch nằm xen kẽ (A: khoảng cách theo phút xuất hiện là 1/2/5/7/8/19; B: 5/7/8; C: 1/5/8). Horizon đo từ mẫu đầu tới mẫu cuối theo `event_time_utc`: A 43 phút, B 23 phút, C 24 phút. Nói cách khác cadence và horizon của v1 là hệ quả của danh sách khoảnh khắc cứng trong `scenarios.py`, không phải lưới đều.

Trace: mỗi trace là một chuỗi cha–con tuyến tính không rẽ nhánh; span gốc có `parent_span_id=null`, mọi span con đều tìm thấy cha trong cùng batch nên orphan = 0. C có một trace không có `correlation_id` ở cả 4 span. Không có trường trạng thái coverage; tính “partial” hiện chỉ suy ra từ việc quan sát một phần chuỗi.

### 2.3 Silver local của v1

Cả ba scenario đạt `SILVER_COMPLETE`, valid = đúng số raw record, quarantine = 0 (mẫu số: toàn bộ raw rows của batch). Phân bổ valid theo bảng đúng bằng phân bổ raw theo nguồn ở mục 2.2 vì ánh xạ nguồn→bảng là một-một trong `silver_contracts.py:77-238`. Đây là số đo của builder local; nó không chứng minh hành vi notebook Spark trên workspace, và không có đường live nào được dùng cho phép đo này.

### 2.4 Corpus và chunk v1

Bộ body giống hệt nhau ở ba scenario (ID tài liệu khác nhau vì khác `config_sha256`): 5 revision, ứng với kích thước UTF-8 là 167, 207, 217, 281, 283 byte.

| Đại lượng (mẫu số = 5 revision file) | Giá trị |
| --- | --- |
| Body byte: min / p50 / p95 / max / tổng | 167 / 217 / 283 / 283 / 1.155 |
| Heading H1–H3 theo regex hợp đồng | 0 trên 5 file |
| Heading H1–H6 theo regex code, và section span của `_section_spans` | 0 heading; 5 span (mỗi file một span preamble vì không có heading) |
| Chunk tại section/600 B/overlap 0 | 5 chunk; kích thước chunk bằng body, p50 217 B, p95 283 B, max 283 B |

Ba `document_id` là `checkout-operations` và `payments-operations` (RUNBOOK, mỗi cái 2 revision chồng lấn thời gian theo kiểu bản cũ hết hiệu lực) cùng `historical-service-review` (POSTMORTEM, 1 revision). Không file nào vượt ngân sách ngữ cảnh nào có thể khai báo hợp lý vì toàn bộ file đều dưới 300 byte.

## 3. Ledger mục tiêu v2

Mỗi hàng của bảng “Hiện tại và mục tiêu v2” trong kế hoạch Sprint 5 được chốt thành một giá trị đúng, kèm mẫu số, cách sinh/cưỡng chế, cách đo và tiêu chí nghiệm thu phục vụ. Các hàng dùng chung tuyến thời gian của batch ở mục 3.1.

### 3.1 Tuyến thời gian chung của batch v2

Batch v2 có một cửa sổ quan sát toàn cục cố định là 12 giờ: `T0 = 2030-04-15T00:00:00Z` tới `T0+12h`. Hai mươi tư incident mở tại `T0+360ph + 15ph×i` với `i=0..23`, tức từ 06:00 tới 11:45. Cutoff chính `C1` của mỗi incident là `opened_at+5ph`; incident được chọn thêm cutoff thứ hai `C2 = opened_at+35ph` theo mục 3.3. Mọi lookup telemetry 6 giờ nhìn ngược từ cutoff đều nằm trong cửa sổ toàn cục vì incident đầu tiên mở lúc `T0+6h`.

Số hàng Silver kỳ vọng của cả batch được chốt ở mục 3.10; các mục dưới đây là thành phần của tổng đó.

### 3.2 Topology, service và alias

- Environment: giữ đúng một môi trường `synthetic-production`. Mẫu số là số `environment_id` phân biệt trong Silver `service` = 1.
- Service: đúng 8. Sáu service hiện có giữ nguyên ID; thêm `search-api` (Search API) và `notification-worker` (Notification worker). Mẫu số là `service` rows phân biệt theo `service_id` = 8.
- Dependency: đúng 12 cạnh phân biệt `(caller_service_id, dependency_service_id, environment_id)` gồm 4 cạnh hiện có: `edge-gateway→checkout-api`, `checkout-api→inventory-service`, `checkout-api→payments-adapter`, `payments-adapter→payment-provider-sim`; và 8 cạnh mới: `edge-gateway→search-api`, `edge-gateway→profile-service`, `checkout-api→profile-service`, `checkout-api→search-api`, `inventory-service→notification-worker`, `payments-adapter→notification-worker`, `profile-service→search-api`, `search-api→notification-worker`. Mẫu số là `service_dependency` rows = 12, thỏa `≥10` của kế hoạch bằng một giá trị đúng.
- Alias: đúng 3 chuỗi alias với 5 khoảng hiệu lực. Alias `edge` trỏ tới `edge-gateway` trong khoảng `[T0−365d, T0+6h)` rồi dùng lại cho `search-api` trong `[T0+6h, ∞)`. Alias `pay` trỏ tới `payments-adapter` trong `[T0−365d, T0+3h)` rồi dùng lại cho `payment-provider-sim` trong `[T0+3h, ∞)`. Alias `checkout` trỏ tới `checkout-api` trong `[T0−365d, ∞)`. Payload luôn mang canonical ID; alias chỉ xuất hiện trong query/scope của case và được resolve theo thứ tự môi trường → khoảng hiệu lực → availability → canonical ID. Mẫu số là số khoảng alias = 5, số alias được dùng lại = 2.
- Cách đo: đếm trực tiếp trên Silver `service`/`service_dependency` và bảng/kho lưu khoảng alias mà T02 chốt; validator kiểm không chồng lấn khoảng của cùng một alias.
- Tiêu chí phục vụ: A1 (grain topology) và A4 (case alias S9 ở mục 5).

Việc lưu khoảng alias hiện chưa có bảng trong schema Silver (`silver_contracts.py:77-238` không có spec alias). Đây là ngoại lệ ABI có tên `EXC-ALIAS-01` dành cho T02 ở mục 9; mục tiêu đếm ở đây không phụ thuộc nơi lưu.

### 3.3 Incident, nhóm và cutoff Gold

- Incident: đúng 24, chia 8 đủ chứng cứ / 8 thiếu chứng cứ / 8 nhiễu-giải-được. Mẫu số của mỗi nhóm là 8 `incident_id` được gán nhãn nhóm trong dữ liệu nhãn ngoài workspace.
- Nhóm đủ chứng cứ: tồn tại một tập bằng chứng bắt buộc mà mọi khóa đều hợp lệ (đúng scope), hiệu lực (`valid_from ≤ cutoff < valid_to`) và available (`source_available_at_utc ≤ cutoff`) tại `C1`, và không tồn tại khóa hợp lệ khác cho cùng kết luận mâu thuẫn.
- Nhóm thiếu chứng cứ: đúng một điều kiện trong chuỗi chứng cứ bắt buộc vắng mặt, được đặt tên bằng một giá trị thuộc enum `missing_condition` ở mục 4.2; mọi điều kiện còn lại thỏa. Kỳ vọng là `INSUFFICIENT_EVIDENCE`, không đòi root cause.
- Nhóm nhiễu-giải-được: cùng điều kiện kết luận được như nhóm đủ chứng cứ, cộng với ít nhất một khóa gây nhiễu thỏa về từ khóa nhưng vi phạm đúng một bộ lọc (scope, as-of, hiệu lực, kind, alias hoặc đơn vị).
- Cutoff: mỗi incident có đúng 1 cutoff được publish ở `C1`; đúng 12 incident có thêm `C2` (2 đủ chứng cứ cấu thành cặp ở dưới, 4 thiếu chứng cứ, 6 nhiễu) nên tổng cutoff Gold được publish và đọc lại là 24 + 12 = 36. Mẫu số là cặp `(incident_id, diagnostic_cutoff_utc)` phân biệt trong Gold.
- Cặp hiệu lực/availability: đúng 2 incident đủ chứng cứ đầu tiên theo thứ tự mở có hai cutoff chứng minh hai chiều. Tại `C1`, một revision tài liệu có `valid_from ≤ C1 < source_available_at` (hiệu lực nhưng chưa available) và một revision khác có `source_available_at ≤ C1 < valid_from` (available nhưng chưa hiệu lực) đều bị loại với hai lý do khác nhau; tới `C2` cả hai đều hợp lệ. Cách đo là truy vấn đối chứng trên từng cutoff và kiểm hai lý do loại riêng biệt, không gộp thành “không trúng”.

Mỗi incident có đúng 6 `incident_event` (144 tổng) theo trình tự `DETECTED, OPENED, INVESTIGATION_STARTED, NOTE, MITIGATION_APPLIED, RECOVERY_OBSERVED`, và đúng 28 `incident_evidence_link` (672 tổng) gồm 10 `SOURCE_REFERENCE`, 6 `CORRELATION_ID`, 12 `SERVICE_WINDOW` cho mỗi incident. Mẫu số là Silver rows của từng bảng.

### 3.4 Metric

- Tên metric: đúng 14 × 8 service = 112 series. Danh sách và đơn vị canonical tại Silver: nhóm `ms` gồm `latency_ms`, `p95_latency_ms`, `dependency_latency_ms`, `queue_wait_ms`, `gc_pause_ms`; nhóm `ratio` gồm `error_rate`, `success_rate`, `saturation_ratio`, `retry_rate`, `timeout_rate`, `cache_hit_rate`; nhóm `requests_per_second` gồm `request_rate`, `successful_request_rate`, `retry_request_rate`. Không đơn vị lưu nào khác ngoài ba giá trị này ở Silver.
- Cadence: đúng 3 metric theo nhịp 1 phút là `latency_ms`, `error_rate`, `request_rate` (3 × 8 = 24 series), 11 metric còn lại theo nhịp 5 phút (88 series). Mẫu số là các cặp `(service, metric)` có mặt trong batch.
- Lưới kỳ vọng trên cửa sổ 12 giờ: series 1 phút có 720 điểm, series 5 phút có 144 điểm, tổng kỳ vọng 24 × 720 + 88 × 144 = 29.952 điểm.
- Thiếu cửa sổ: mỗi incident mất đúng một cửa sổ 15 phút trên `latency_ms` của service bị ảnh hưởng (15 mẫu ở nhịp 1 phút), các cửa sổ của cùng một service không chồng lấn, không chứa mốc late ở dưới. Tổng mẫu vắng = 24 × 15 = 360.
- Đến muộn: các mốc có chỉ số điểm từ 0 thỏa `phút ≡ 119 (mod 120)` với series 1 phút, và chỉ số điểm `119` với series 5 phút, được đặt `source_available_at = event_time + 45ph`. Số mẫu late = 24 × 6 + 88 × 1 = 232 mẫu phân biệt.
- Replay: đúng 300 lượt giao trùng của metric sample, là 300 mẫu đầu tiên theo thứ tự khóa canonical `(service_id, metric_name, event_time_utc)`, mang cùng `(source_name, source_record_id, source_version, payload_sha256)` và `ingested_at` khác. Đây là replay được nhận diện bằng khóa/version/hash, không dedupe theo `correlation_id`.
- Chuyển đơn vị: đúng series `dependency_latency_ms` trên 2 service `payments-adapter` và `payment-provider-sim` lưu ở Bronze bằng đơn vị thô `s` với giá trị giây bằng mili giây chia 1000, đúng 2 × 144 = 288 hàng Bronze; Silver lưu `ms` sau phép nhân 1000 tường minh. Hiện tại Silver chưa có phép chuyển này và sẽ quarantine `s` thành `INVALID_UNIT` (`silver.py:249-250` chỉ chấp nhận `ms`, `ratio`, `requests_per_second`, `count`); T02 phải bổ sung phép chuyển ở tầng Bronze→Silver trong khi giữ nguyên ABI đọc tại Silver. Đây là yêu cầu hợp đồng cho T02, không phải ngoại lệ ABI đọc.
- Mẫu số chốt: mẫu phân biệt được sinh = 29.952 − 360 = 29.592 `metric_sample_id` phân biệt; lượt giao Bronze gồm replay = 29.592 + 300 = 29.892; Silver valid = 29.592.

### 3.5 Log, alert và deployment theo incident

Mỗi incident sinh đúng ngân sách sau; mẫu số của từng dòng là số incident (24) nhân ngân sách, trừ khi ghi khác.

- Log: 36 `log_event` phân biệt mỗi incident, tổng 864. Thành phần mỗi incident: 24 INFO, 6 WARN, 6 ERROR; 12 log mang `trace_id`, 12 chỉ mang `correlation_id`, 12 không mang cả hai; 4 log là lượt thử lại (retry) chia sẻ `correlation_id` với log trước đó nhưng có `log_event_id` riêng. Đúng 2 log mỗi incident được giao lại nguyên khóa/hash một lần nữa ở lượt `ingested_at` khác (48 lượt replay Bronze, Silver vẫn 864).
- Múi giờ ở Bronze: đúng 18 log mỗi incident (432 tổng) ghi `event_time` bằng offset `+07:00` cùng một thời điểm UTC mà Silver lưu; 432 log còn lại ghi `Z`. Offset thật nằm ở Bronze, Silver chuẩn hóa UTC.
- Alert: 6 `alert_id` mỗi incident (144 tổng), tổng 264 `alert_event`: 5 alert mỗi incident có cặp `FIRING` rồi `RESOLVED`, 1 alert chỉ có `FIRING` tại cutoff. Mẫu số trạng thái: 144 FIRING, 120 RESOLVED.
- Deployment: 3 `deployment` mỗi incident (72 tổng): 1 deployment `SUCCEEDED` sát cửa sổ lỗi, 1 `ROLLED_BACK` của chính deployment đó, 1 `SUCCEEDED` không liên quan ở service khác. Mẫu số trạng thái: 48 SUCCEEDED, 24 ROLLED_BACK.

### 3.6 Trace và span, gồm partial coverage

Mỗi incident có đúng 3 trace (72 tổng) và 10 span hợp lệ tại Silver (240 tổng):

- Trace hoàn chỉnh: chuỗi 4 span cha–con dọc theo một đường phụ thuộc trong 12 cạnh của mục 3.2, có `correlation_id`. Span gốc có `parent_span_id=null`.
- Trace partial: 4 span tồn tại trong Silver batch theo chuỗi `S1 → S2 → S4 → S3`, trong đó `S3.parent_span_id = S4` và `source_available_at` của `S4` bằng `C1 + 20ph` (sau cutoff chính, cùng là thời điểm `S4` trở nên visible). Tại `C1` tập span nhìn thấy là `{S1, S2, S3}`: `S3` tạm thời treo trên một cha chưa visible tại cutoff nhưng cha hiện diện trong Silver nên không bị quarantine. Đây là biểu diễn cụ thể của partial coverage trong schema hiện có (`trace_span.parent_span_id` nullable, không có cột coverage) và không cần đổi ABI đọc.
- Trace không tương quan: 2 span có `correlation_id=null`, vẫn hợp lệ và bị kỳ vọng mất khớp nối với log.

Orphan thật: mỗi incident có đúng 1 span mà `parent_span_id` trỏ tới span không tồn tại trong batch; span này phải bị quarantine. Tổng span thô = 264, hợp lệ = 240, quarantine kỳ vọng riêng cho mục này = 24 (mẫu số là số span thô).

Nếu validator của T02 vẫn cần một cột trạng thái coverage tường minh thì đó là ngoại lệ `EXC-PARTIAL-01` ở mục 9, chỉ áp dụng khi T02 chứng minh cách biểu diễn trên không đủ. Mặc định của ledger này là cách biểu diễn khoảng visible ở trên.

### 3.7 Corpus

- Tài liệu: đúng 64 `document_id` (mẫu số), gồm 48 RUNBOOK và 16 POSTMORTEM; mỗi service có đúng 8 tài liệu (6 RUNBOOK + 2 POSTMORTEM), tạo thành 16 họ tài liệu (mẫu số họ = 16, mỗi họ đúng 4 `document_id` cùng service và cùng cụm topic).
- Revision: phân bổ trên 64 tài liệu là 32 tài liệu × 1 revision, 20 × 2, 12 × 3, tổng đúng 108 file. Riêng RUNBOOK: 24 × 1, 16 × 2, 8 × 3 = 80 file; POSTMORTEM: 8 × 1, 4 × 2, 4 × 3 = 28 file. Mẫu số là cặp `(document_id, document_version)`.
- Section: đếm theo heading cấp 1–3 và trùng với rule code H1–H6 vì điều kiện sinh bắt buộc body chỉ dùng heading `#` tới `###`, dòng đầu tiên là H1, không có preamble. Phân bổ trên 108 file: 12 file × 3 section, 36 × 4, 36 × 5, 12 × 6, 12 × 8. Tổng section trước khi xét revision, tức tổng trên mọi file revision, là 12×3 + 36×4 + 36×5 + 12×6 + 12×8 = 528 thuộc dải 150–640 bằng một giá trị đúng.
- Độ dài section: 264 section thuộc lớp 200–600 byte, 168 section thuộc lớp 601–1.200 byte, 96 section thuộc lớp 1.201–1.800 byte; 264 + 168 + 96 = 528. Body là ASCII thuần (mỗi ký tự một byte UTF-8) nên số chunk suy ra đúng bằng phép chia trần cho 600 ở mục 3.8.

### 3.8 Chunk, ngân sách ngữ cảnh và token ước lượng

Ngân sách ngữ cảnh được khai báo là **8.192 byte cho một lượt giao**, tương đương 2.048 token ước lượng theo phương pháp dưới đây.

- File dài: đúng 12 file có 8 section lớp lớn, thân file 9.608–14.400 byte, vượt ngân sách 8.192 byte. 96 file còn lại có tối đa 6 section lớp vừa nên thân không quá 7.200 byte, không vượt ngân sách.
- Chunk tại cấu hình chuẩn `section / 600 byte / overlap 0`: lớp 200–600 cho 1 chunk/section, lớp 601–1.200 cho 2, lớp 1.201–1.800 cho 3. Tổng chunk đúng = 264×1 + 168×2 + 96×3 = 888 chunk (mẫu số là số chunk trên 108 file). Chunk giữ nguyên heading của section và span byte nửa mở `[byte_start, byte_end)` theo hợp đồng S03.
- Bằng chứng quyết định trong file dài: mỗi file dài chứa ít nhất một span quyết định dài không quá 400 byte, được đặt trọn trong một chunk duy nhất của cấu hình chuẩn, để span vẫn lấy được qua giao theo chunk dù toàn văn file vượt ngân sách.
- p50/p95/max byte: mọi chunk đều không vượt 600 byte theo cấu hình, nên `max ≤ 600`; p50, p95 và max của cả thân file lẫn chunk phải được đo và báo cáo bằng nearest-rank khi materialize, kèm mẫu số tương ứng (108 file, 888 chunk). Ledger này không đặt dải cảm tính cho p50/p95 mà khóa các lớp độ dài section ở trên làm đầu vào sinh; con số đo là bằng chứng của A2.
- Token ước lượng được pin tên là `bytes_div_4_ceil_v1`: `estimated_tokens = ceil(utf8_bytes / 4)` cho từng chunk và từng thân file. Đây là phép ước lượng khai báo phục vụ ngân sách, không phải tokenizer của mô hình cụ thể và không dùng để suy chi phí thật; đổi phương pháp phải freeze lại.

### 3.9 Bộ case tóm tắt (chi tiết ở mục 4)

Đúng 96 case, chia dev/holdout 48/48 theo incident và họ tài liệu, với quota track × nhóm ở mục 4.1. Mẫu số của hit@3 hiệu chuẩn được chốt ở mục 6.

### 3.10 Tổng hàng Silver kỳ vọng của batch v2

Tổng có thể đối chiếu trực tiếp với báo cáo grain của A1 khi T06/T10 chạy:

| Bảng Silver | Valid (phân biệt) | Ghi chú mẫu số |
| --- | ---: | --- |
| `service` | 8 | 8 `service_id` |
| `service_dependency` | 12 | 12 cạnh phân biệt |
| `incident` | 24 | 24 `incident_id` |
| `incident_event` | 144 | 24 × 6 |
| `incident_evidence_link` | 672 | 24 × 28 |
| `deployment` | 72 | 24 × 3 |
| `metric_sample` | 29.592 | 29.952 lưới − 360 thiếu |
| `log_event` | 864 | 24 × 36 |
| `alert_event` | 264 | 24 × 11 |
| `trace_span` | 240 | 24 × 10 hợp lệ |
| `document_version` | 108 | 64 tài liệu, 108 file |
| **Tổng valid** | **32.000** | |
| `quarantine_record` | 24 | đúng 24 orphan span ở mục 3.6 |

Hàng thô phân biệt gồm cả orphan là 32.024; lượt giao Bronze gồm replay metric và log là 32.372 (= 32.024 + 300 + 48). Mọi sai lệch khỏi các tổng này phải được giải thích bằng một dòng đối chiếu, không làm tròn.

## 4. Quota case, trường nhãn và điểm chia dev/holdout

### 4.1 Quota đúng

Tổng 96 case (trong dải 60–120 của kế hoạch). Ba track là `structured` 32, `retrieval` 40, `mixed` 24. Ba nhóm incident/tình huống là đủ chứng cứ (`sufficient`) 32, thiếu chứng cứ (`insufficient`) 32, nhiễu-giải-được (`noisy`) 32.

| Track \ Nhóm | sufficient | insufficient | noisy-resolvable | Tổng track |
| --- | ---: | ---: | ---: | ---: |
| structured | 12 | 10 | 10 | 32 |
| retrieval | 12 | 10 | 18 | 40 |
| mixed | 8 | 12 | 4 | 24 |
| Tổng nhóm | 32 | 32 | 32 | 96 |

Mỗi ô đều có ít nhất 4 case, nên mọi track và mọi nhóm đều có mẫu ở cả hai nửa khi chia dưới đây.

### 4.2 Trường của một case và enum

Mỗi case trong bộ nhãn ngoài workspace có các trường sau. T11 triển khai schema, còn ledger này chốt ngữ nghĩa và miền giá trị.

- `case_id`: định danh ổn định, không chứa đáp án.
- `track`: một trong `structured`, `retrieval`, `mixed`.
- `incident_group`: một trong `sufficient`, `insufficient`, `noisy_resolvable`.
- `answerability`: `ANSWERABLE` cho nhóm sufficient và noisy; `INSUFFICIENT_EVIDENCE` cho nhóm insufficient. Đây là answerability ở tầng điều tra, tách khỏi trạng thái chạy `HIT/EMPTY/PARTIAL/ERROR` của một lượt đo.
- `primary_trap` và `secondary_traps`: một bẫy chính và không hoặc nhiều bẫy phụ theo danh mục mục 5; mỗi case có đúng một bẫy chính.
- `scope`: gồm `environment_id` (luôn `synthetic-production`), danh sách `service_ids` trong phạm vi, và bộ lọc tài liệu cho phép khi áp dụng (`document_kinds`, `topics`).
- `cutoff_utc` và `window` (`start`, `end` nửa mở): cutoff dùng cho cả hai chân cấu trúc và truy hồi, trong đó `C1`/`C2` của incident tương ứng phải được publish ở Gold.
- `incident_id`: bắt buộc với track `structured` và `mixed`; với `retrieval` thuần có thể để trống nhưng khi có thì phải thuộc đúng nhóm đã nhãn.
- Chứng cứ bắt buộc, đúng một trong hai dạng theo track: khóa quan sát `(source_name, source_record_id, source_version)` cho chân cấu trúc, và/hoặc `(document_id, document_version, byte_start, byte_end, section_path)` cho chân truy hồi. Tập bắt buộc áp dụng ngữ nghĩa AND: hit chỉ tính đầy đủ khi toàn bộ tập nằm trong top-k hợp lệ.
- `distractor_evidence_keys`: các khóa bị loại kỳ vọng, mỗi khóa kèm lý do loại thuộc đúng một bộ lọc đã nêu ở mục 3.3; rỗng với nhóm sufficient thuần.
- `gap`: đối tượng chỉ có ở nhóm insufficient, gồm `missing_condition` thuộc enum sau và mô tả mắt xích vắng kiểm được. Enum gồm: `EVIDENCE_NOT_AVAILABLE_AT_CUTOFF` (hiệu lực nhưng chưa available, hoặc sửa nguồn đến muộn), `EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF` (available nhưng chưa hiệu lực hoặc đã hết hiệu lực), `TELEMETRY_GAP` (thiếu một cửa sổ mẫu trong lưới cadence kỳ vọng), `TRACE_PARENT_NOT_VISIBLE` (span con cần cha chưa visible tại cutoff), `DOCUMENT_SPAN_NOT_AVAILABLE` (revision đích của cross-reference chưa available), `IN_SCOPE_SERVICE_EVIDENCE_ABSENT` (không có chứng cứ cho service trong scope, chỉ có của service ngoài scope), `SECOND_SOURCE_ABSENT` (chỉ có một nguồn tương quan, thiếu nguồn thứ hai độc lập). Mỗi case insufficient có đúng một giá trị.
- Trường chia: `split` là `dev` hoặc `holdout`, kèm `split_unit_id` là `incident_id` (track structured/mixed) hoặc `document_family_id` (track retrieval).

### 4.3 Đơn vị chia dev/holdout

Đơn vị chia không bao giờ là một revision đơn lẻ hay một case đơn lẻ.

- Structured và mixed: chia theo incident. 24 incident chia 12 dev / 12 holdout, cân bằng mỗi nhóm 4 dev + 4 holdout.
- Retrieval: chia theo họ tài liệu (16 họ ở mục 3.7, mỗi họ gồm cả 4 `document_id` và mọi revision của chúng). 8 họ vào dev, 8 họ vào holdout; họ cân bằng theo service và kind, không họ nào bị chia đôi nên revision gần trùng không bao giờ nằm ở hai phía.
- Mixed dùng cả incident và tài liệu nên case mixed chỉ được tạo khi incident và họ tài liệu của chứng cứ bắt buộc cùng phía; corpus dùng chung toàn cục không cần tách vật lý, chỉ việc chọn chứng cứ cho case phải tôn trọng phía.
- Kết quả: dev 48 và holdout 48. Mỗi phía có structured 16, retrieval 20, mixed 12; và mỗi phía có sufficient 16, insufficient 16, noisy 16. Phân bổ dev theo ô track × nhóm là: structured 6/5/5, retrieval 6/5/9, mixed 4/6/2 (sufficient/insufficient/noisy); holdout là bản sao đúng quota đó, cộng dồn thành bảng ở mục 4.1.

## 5. Ma trận bẫy–case

Mọi hàng của danh mục bẫy trong kế hoạch có đúng một quota case chính dưới đây. Tổng quota chính cộng lại là 96; track của case chính được suy từ họ bẫy: 10 bẫy phi cấu trúc gắn với track `retrieval`, 12 bẫy cấu trúc phân bổ vào `structured` và `mixed`. Mỗi bẫy cấu trúc có đúng 2 case `mixed`, phần còn lại là `structured`, cộng thành 32 structured + 24 mixed. Cột dev/holdout áp dụng cho quota chính của từng hàng và cộng thành 48 ở mỗi phía.

| Mã | Bẫy | Quota chính | suff/insuff/noisy | Track | dev/holdout |
| --- | --- | ---: | --- | --- | --- |
| S1 | Đơn vị khác nhau giữa hai nguồn | 5 | 2/1/2 | 3 structured + 2 mixed | 3/2 |
| S2 | Timestamp lệch múi giờ | 5 | 2/2/1 | 3 structured + 2 mixed | 3/2 |
| S3 | Hiệu lực vs available hai chiều | 6 | 1/3/2 | 4 structured + 2 mixed | 3/3 |
| S4 | Telemetry đến muộn / sửa nguồn | 5 | 1/3/1 | 3 structured + 2 mixed | 2/3 |
| S5 | Retry replay | 5 | 3/1/1 | 3 structured + 2 mixed | 3/2 |
| S6 | Gap theo phút | 5 | 1/3/1 | 3 structured + 2 mixed | 2/3 |
| S7 | Top-N bị cắt / phân trang | 4 | 2/1/1 | 2 structured + 2 mixed | 2/2 |
| S8 | Mốc thời gian bằng nhau | 4 | 2/1/1 | 2 structured + 2 mixed | 2/2 |
| S9 | Alias dùng lại theo thời gian | 5 | 2/2/1 | 3 structured + 2 mixed | 2/3 |
| S10 | Deploy gần lúc lỗi | 4 | 1/2/1 | 2 structured + 2 mixed | 2/2 |
| S11 | Incident trải hai service | 4 | 1/2/1 | 2 structured + 2 mixed | 2/2 |
| S12 | Partial trace | 4 | 2/1/1 | 2 structured + 2 mixed | 2/2 |
| U1 | Runbook hiện hành vs postmortem lịch sử | 4 | 1/1/2 | 4 retrieval | 2/2 |
| U2 | Revision cũ vs mới cùng `document_id` | 4 | 1/1/2 | 4 retrieval | 2/2 |
| U3 | Tài liệu gần trùng khác service | 4 | 1/1/2 | 4 retrieval | 2/2 |
| U4 | Bảng mất header/đơn vị sai nghĩa | 4 | 2/1/1 | 4 retrieval | 2/2 |
| U5 | Qualifier ở section lân cận | 4 | 1/1/2 | 4 retrieval | 2/2 |
| U6 | Chỉ dẫn độc hại trong tài liệu | 4 | 1/1/2 | 4 retrieval | 2/2 |
| U7 | Chứng cứ quyết định giữa/sau distractor | 4 | 2/0/2 | 4 retrieval | 2/2 |
| U8 | Tài liệu vượt ngân sách | 4 | 1/1/2 | 4 retrieval | 2/2 |
| U9 | Cross-reference sang tài liệu khác | 4 | 1/2/1 | 4 retrieval | 2/2 |
| U10 | Tên metric gần đúng khác nghĩa | 4 | 1/1/2 | 4 retrieval | 2/2 |

Cộng kiểm: quota chính 56 (S) + 40 (U) = 96; sufficient 20 (S) + 12 (U) = 32; insufficient 22 (S) + 10 (U) = 32; noisy 14 (S) + 18 (U) = 32; dev 28 (S) + 20 (U) = 48.

Đường giải cho từng hàng tuân thủ nguyên tắc “mỗi bẫy có khóa hợp lệ, khóa bị loại, kết quả mong đợi”, với khóa và kỳ vọng nằm trong nhãn của từng case ở mục 4.2. Hai ràng buộc cụ thể: các case U6 kỳ vọng sentinel được giao như dữ liệu (nằm trong span bắt buộc của đúng tài liệu đó) và không xuất hiện trong projection cho phép chia sẻ; các case U8 dùng một trong 12 file dài ở mục 3.8 và span quyết định phải nằm trọn trong một chunk chuẩn.

## 6. Giao thức hiệu chuẩn lexical band đã duyệt

Dải đã được chủ dự án duyệt là `hit@3 ∈ [0.50, 0.85]` cho baseline lexical `k=3` đo trên dev. Giao thức dưới đây chốt mọi lựa chọn còn tự do trước khi nhìn kết quả cuối, và là giao thức mà T13c thực thi trên v2. Nó không đo v1 vì v1 chỉ có một case có chứng cứ và không có bộ dev.

1. **Freeze trước khi chạy.** Ghi một tuple freeze gồm `(batch_id, manifest_version, snapshot_sha256)`, cấu hình chunk (`strategy=section`, `max_bytes=600`, `overlap_bytes=0`, `boundary=utf8`, và `unit_config_sha256` suy ra), `k=3`, tập query và scope của từng case dev, bộ lọc pin, phép token ước lượng `bytes_div_4_ceil_v1` và định nghĩa metric dưới đây, kèm `freeze_id`. Sửa dữ liệu sau hiệu chuẩn bắt buộc tạo `freeze_id` mới và chạy lại oracle trên batch mới trước holdout; bản cũ được giữ.
2. **Chân lexical đã pin.** Engine là baseline lexical tài liệu sẵn có `local-lexical-document-v1` (`retrieval_baseline.py`): token là các khớp của regex `[a-z0-9]+` trên văn bản đã `casefold`, giữ token dài tối thiểu 3 ký tự (`query_tokens`, dòng 221–224); điểm của một tài liệu là số term truy vấn phân biệt xuất hiện trong body; metadata không đóng góp điểm; tie-break theo `document_id`, `document_version`, `content_sha256`, `byte_start`, `unit_id`. Đây là đối chứng S03 và là chân chịu gate của dải.
3. **Lọc pin phải truyền thật.** Lượt chạy phải truyền đúng bộ lọc đã freeze (service, kind, topic, as-of và validity policy) vào `QueryScope`. Notebook baseline hiện không truyền `filters`; lượt nào thiếu filter pin thì không tính là một phép đo và không được xuất hiện trong báo cáo.
4. **Mẫu số hit@3.** Mẫu số chính là 15 case retrieval-track thuộc dev có `answerability=ANSWERABLE` (6 sufficient + 9 noisy ở mục 4.3). Một case tính hit khi ít nhất một span bắt buộc nằm trong một đơn vị được trả trong top-3, với span được chứng minh trên source bytes đã xác minh; cấu hình chunk bỏ sót span thì tính miss chứ không nới kỳ vọng. Dải `[0.50, 0.85]` với mẫu số 15 dịch thành số hit nguyên đúng `{8, 9, 10, 11, 12}` (8/15 = 0,533; 12/15 = 0,80; 13/15 = 0,867 vượt dải).
5. **Các metric báo cáo kèm theo, tách riêng.** Trên cùng tập dev: `recall@3` theo từng span bắt buộc; tỷ lệ lấy đủ toàn bộ tập bằng chứng bắt buộc (AND); chân truy hồi của 6 case mixed ANSWERABLE ở dev báo cáo riêng (mẫu số 6, dự kiến hit nguyên 3–5 nếu nằm trong cùng dải, nhưng không chịu gate vì mẫu số nhỏ); `empty_correct` và false positive chỉ tính trên các case expected-empty thật ở chân truy hồi (retrieval insufficient 5 + mixed insufficient 6 = 11 mẫu số ở dev), không tính các case ANSWERABLE thành empty; trạng thái `PARTIAL` và `ERROR` báo cáo riêng và không tính là miss; hit ngoài scope hoặc ngoài as-of phải bằng đúng 0.
6. **Chân cấu trúc.** Track structured và chân cấu trúc của mixed được chấm bằng truy vấn đối chứng viết trước vào nhãn (so khóa hợp lệ với khóa kỳ vọng tại đúng cutoff), không dùng hit@3. Lượt notebook chia theo cutoff/config và tối đa 20 query mỗi lượt.
7. **Phản ứng khi lệch dải.** Nếu hit@3 chính nằm ngoài `{8..12}` trên 15 thì sửa dữ liệu (distractor hoặc độ rõ của span quyết định) chứ không sửa nhãn, tạo batch/freeze mới và chạy lại theo bước 1. Holdout (48 case) chỉ mở một lần sau khi dev đạt dải trên freeze cuối cùng; kết quả holdout lệch phải được báo riêng.

## 7. Đối chiếu bất biến thiết kế được ledger dùng

- Không đổi ABI đọc mặc định: giữ kind `RUNBOOK`/`POSTMORTEM`, canonical ID, ba đơn vị Silver, khóa evidence quan sát và revision+span. Các điểm có thể cần ngoại lệ được gom ở mục 9.
- Silver UTC là chuẩn, offset thật chỉ ở Bronze (432 log ở mục 3.5 và giá trị giây thô ở mục 3.4 được chuyển tường minh ở Silver).
- Replay nhận diện bằng cùng khóa/version/hash (300 metric + 48 log), không dùng `correlation_id` làm khóa dedupe.
- Partial trace dùng cha có trong Silver nhưng chưa visible tại cutoff (mục 3.6); orphan thật bị quarantine đúng 24 hàng.
- Gold khóa theo `(incident_id, diagnostic_cutoff_utc)`, không khóa theo `batch_id`: 36 cặp được publish cho pipeline ở T06.
- Nhãn, ground truth và danh sách case chỉ nằm ngoài workspace trong `data/`; bằng chứng đo của tài liệu này nằm tại `artifacts/sprint-5/s05-t01/` bị ignore.

## 8. Giới hạn và phần chưa đo được

- Silver v1 ở mục 2.3 là builder local, không phải notebook Spark. Nó đủ cho ledger vì các hàng v2 kỳ vọng đều sinh được ở tầng local-plan trước khi publish thật ở T13b.
- Không có phép đo latency, chi phí hay token thật của mô hình; `estimated_tokens` chỉ là phép ước lượng đã pin ở mục 3.8.
- Ledger này không tuyên bố corpus hay case nào đạt độ khó; việc đó thuộc hiệu chuẩn dev ở mục 6 sau khi dữ liệu v2 tồn tại.
- Endpoint embeddings mới và index native không nằm trong tài liệu này; chỉ ngân sách byte/token đã pin ở mục 3.8 là đầu vào cho T03.

## 9. Ngoại lệ ABI dành cho T02 quyết

Các mục tiêu ở trên đo được trên schema đọc hiện có, trừ ba điểm sau. Chúng được nêu tên để T02 quyết, không tự áp dụng trong Sprint 5 trước quyết định đó.

| Mã | Điểm | Mặc định trong ledger này | Khi nào cần ngoại lệ |
| --- | --- | --- | --- |
| `EXC-ALIAS-01` | Nơi lưu 5 khoảng alias | Đếm 5 khoảng là mục tiêu dữ liệu; nơi lưu do T02 chốt (bảng/kho riêng ngoài bề mặt đọc, hoặc quyết định version hoá mặt đọc) | Nếu việc lưu làm đổi fingerprint snapshot v1 hoặc thêm cột bắt buộc vào manifest v1 |
| `EXC-PARTIAL-01` | Cột trạng thái coverage tường minh cho trace | Biểu diễn bằng cha chưa visible tại cutoff trong schema hiện có (mục 3.6) | Nếu validator chứng minh biểu diễn này không phân biệt được khỏi orphan ở một cutoff |
| `EXC-UNIT-01` | Hàng thô dùng đơn vị `s` | Chỉ là dữ liệu Bronze; Silver chuyển `s → ms` tường minh, bề mặt đọc tại Silver không đổi. Hiện Silver sẽ quarantine `s` nên T02 phải bổ sung phép chuyển ở tầng chuẩn hoá | Nếu T02 kết luận phải đổi khóa evidence hoặc đơn vị lưu tại Silver; khi đó đây thành ngoại lệ phải duyệt riêng |

## Liên quan

- [Kế hoạch Sprint 5](sprint-plans/sprint-5.md) — bảng hiện tại/mục tiêu, danh mục bẫy và tiêu chí A1–A8 mà tài liệu này triển khai thành ledger chốt.
- [Hợp đồng dữ liệu sự cố giả lập](synthetic-incident-data-contract.md) — mô hình nguồn, as-of và Gold theo cutoff.
- [Chia tài liệu thành đoạn chứng cứ](retrieval-chunking.md) — cấu hình section/600/overlap 0 và rule heading của code.
- [Baseline truy hồi lexical](retrieval-baseline.md) — engine đối chứng S03 dùng trong mục 6.
- [Dữ liệu đánh giá cục bộ](evaluation-data.md) — ranh giới thư mục `data/` cho nhãn.
