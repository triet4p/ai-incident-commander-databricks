# Đặc tả bộ ca Sprint 6 cho truy vấn định lượng (S06-T02)

> **Đặc tả tham chiếu, không phải runbook hiện hành.** Dùng lại định nghĩa metric và ca biên, không chạy probe local hoặc đọc nhãn S06 từ `data/`. Replay dùng Gold mới và scorer/đối chứng trên Databricks theo [luật hiện hành](../.agents/rules/execution-evidence.md).

Tài liệu này chốt bộ ca, selector và kỳ vọng local cho các task SQL chuẩn
(S06-T03/T04) và Genie (S06-T05/T06) trong [kế hoạch Sprint 6](sprint-plans/sprint-6.md),
theo tiêu chí A1–A2. Mọi kỳ vọng số đều tính local từ fixture xác định
(seed 42) bằng probe `artifacts/sprint-6/s06-t02/probe_cases.py`; warehouse
live bị chặn quota ngày tại thời điểm chốt (xem [preflight Sprint 6](sprint-6-preflight.md)),
nên các số dưới đây là kỳ vọng local để đối chiếu khi SQL live chạy được,
không phải bằng chứng live của Sprint 6 và không suy từ hồ sơ Sprint 5.

## 1. Danh tính đóng băng và selector

| Hạng mục | Giá trị |
| --- | --- |
| Freeze case fleet-v2 | `cc407677838b52976be264bfcebe294c62aff3860df6700a4690c4a6e7c52ac1` |
| Snapshot corpus | `90d6c2d951c5f1dc649609e8748f708c0f5fb8efafd58913506251df6c64f25f` |
| Batch fleet-v2 chính | `batch-2bb0f3dad240ec06a2c4dc81` |
| Batch correction fleet-v2 | `batch-8dc14c48198f73d154729d44` |
| Batch v1 (lát cắt walkthrough-a) | `batch-d4abd05d39f9e7f9df9935da` |

Selector Gold dùng cho mọi ca số: đúng một cặp
`(incident_id, diagnostic_cutoff_utc)` trong
`ai_incident_commander.gold_layer.incident_timeline`, thêm environment
`synthetic-production`, service canonical, cửa sổ UTC nửa mở
`[start, end)`, và hai chân thời gian tách riêng
`event_time_utc <= cutoff` cùng `source_available_at_utc <= cutoff`
(mốc đúng bằng cutoff được tính). Không lọc cả Gold theo `batch_id`,
không lấy lát cắt mới nhất. Corpus (`batch_id` +
`manifest_version=retrieval-corpus-v2`) chỉ dùng để đối chiếu vai trò
retrieval của Sprint 4/5, không thay danh tính Gold.

Mỗi ca dưới đây tái dùng một incident phía dev của chân `structured` hoặc
chân cấu trúc của `mixed` trong bộ 96 case đóng băng (kiểm chứng mapping
tại local bằng probe ở mục 5; nhãn, query và khóa chứng cứ riêng không nằm
trong tài liệu này hay Git). Cửa sổ của từng ca Sprint 6 được pin tường
minh trong bảng; một số cửa sổ thu hẹp từ cửa sổ case dev cùng incident để
mọi mẫu trong cửa sổ đều thỏa `event_time_utc <= cutoff`.

## 2. Định nghĩa chỉ số

Ba định nghĩa dưới đây dùng chung cho ca rõ, ca làm rõ sau mơ hồ và lát
cắt v1. Đơn vị canonical tại Silver/Gold là `ms` cho cả hai metric độ trễ.

| Định nghĩa | Metric | Grain | Phép tính và mẫu số | Cadence kỳ vọng (v2) | Tie-break / xung đột |
| --- | --- | --- | --- | --- | --- |
| `LAT-MEAN` | `latency_ms` | Một snapshot incident × một service × một cửa sổ | Trung bình cộng các mẫu visible trong cửa sổ; mẫu số = số mẫu visible (`n_visible`) | 1 phút/slot; slot kỳ vọng = số phút trong cửa sổ | Mỗi `source_record_id` chỉ lấy version cao nhất đã available tại cutoff; cùng khóa+version khác payload là lỗi xung đột, không lấy trung bình hai version và không dedupe theo `correlation_id` |
| `DEP-MEAN` | `dependency_latency_ms` | Như trên | Như trên; hàng Bronze đơn vị `s` của hai service payments nhân đúng 1000 bằng `Decimal` trước khi tổng hợp (EXC-UNIT-01) | 5 phút/slot | Như trên |
| `DEPLOY-DELTA` | `latency_ms` | Như trên, hai cửa sổ đối xứng quanh mốc deploy | `mean_after − mean_before`, mỗi phía là `LAT-MEAN` trên cửa sổ nửa mở riêng; báo cáo kèm `n_before`, `n_after` và coverage hai phía | 1 phút/slot mỗi phía | Như trên; thiếu một phía thì báo `PARTIAL_COVERAGE`, không báo delta như đủ mẫu |

Trạng thái coverage chốt kèm mọi kết quả:

- `OK_FULL`: `n_visible` bằng số slot kỳ vọng trong cửa sổ (với cửa sổ kết thúc tại hoặc trước cutoff).
- `PARTIAL_COVERAGE_LATE`: thiếu slot do mẫu có `event_time_utc <= cutoff` nhưng `source_available_at_utc > cutoff`; nêu rõ đó là chưa available, không phải không tồn tại.
- `PARTIAL_COVERAGE_GAP`: thiếu slot trong lưới cadence dù đã qua cutoff quan sát; nêu khoảng thiếu.
- `EMPTY_TELEMETRY_GAP`: `n_visible = 0` trên cửa sổ đủ dài, trong khi service/cadence đúng; giá trị là vắng mặt, không phải `0` và không điền số.

## 3. Bộ ca đã chốt

Input tối thiểu của mỗi ca là đúng các trường trong bảng (metric, service
canonical hoặc alias kèm mốc hỏi, cửa sổ UTC, cutoff, incident). Không gửi
nhãn hay kỳ vọng vào Genie/agent khi chạy T06; kỳ vọng ở đây chỉ dùng đối
chiếu local sau khi chạy.

| Ca | Loại | Selector đã pin | Kỳ vọng local (đơn vị `ms`) |
| --- | --- | --- | --- |
| S06-C01 | Rõ | incident index 3 (`incident-e6dcadbc085e1e242f95491c`), `payments-adapter`, `latency_ms`, cửa sổ `[2030-04-15T06:30:00Z, 2030-04-15T06:50:00Z)`, cutoff C1 `2030-04-15T06:50:00Z` | `OK_FULL`: n = 20/20 slot, mean = 118.598407 |
| S06-C02 | Rõ, cặp cutoff (bẫy S4) | incident index 0 (`incident-457770f536dd37004c488ac6`), `edge-gateway`, `latency_ms`, cửa sổ `[2030-04-15T05:45:00Z, 2030-04-15T06:05:00Z)`, cutoff C1 `2030-04-15T06:05:00Z` và C2 `2030-04-15T06:35:00Z` | n = 19/20 ở cả hai cutoff (slot 05:59 đến muộn, available 06:44Z); mean C1 = 54.940253, mean C2 = 56.424544. Mẫu sửa tại event `2030-04-15T05:47:00Z`: 56.403084 ở C1, 84.604626 ở C2 (correction available đúng bằng C2 nên được tính) |
| S06-C03 | Rõ (bẫy S1) | incident index 12 (`incident-aa533d240cbdf56bff6bbfec`), `payment-provider-sim`, `dependency_latency_ms`, cửa sổ `[2030-04-15T08:30:00Z, 2030-04-15T09:00:00Z)`, cutoff C1 `2030-04-15T09:05:00Z` | `OK_FULL`: n = 6/6 slot, mean = 35.765333 sau khi nhân 1000 từ đơn vị `s` ở Bronze; đọc thô như `ms` sẽ lệch đúng hệ số 1000 |
| S06-C04 | Thiếu telemetry (bẫy S6) | incident index 0 (như S06-C02), `edge-gateway`, `latency_ms`, cửa sổ `[2030-04-15T05:30:00Z, 2030-04-15T05:45:00Z)`, cutoff C1 `2030-04-15T06:05:00Z` | `EMPTY_TELEMETRY_GAP`: n = 0/15 slot, mean = vắng mặt (không phải 0, không điền số). Cửa sổ kề ngay sau có đủ mẫu ở S06-C02, nên thiếu là theo đúng service/cadence chứ không phải sai scope |
| S06-C05 | Mơ hồ | Câu “latency tăng bao nhiêu sau deploy?” — xem mục 4 | Phải hỏi làm rõ các tham số quyết định kết quả; không tính số trước khi đủ tham số |
| S06-C06 | Rõ sau khi làm rõ S06-C05 | incident index 5 (`incident-2019e9ffa184488fe36527d2`), metric service `checkout-api`, service deploy `profile-service`, `latency_ms`, mốc neo = rollout bắt đầu `2030-04-15T07:05:00Z`, trước `[2030-04-15T06:35:00Z, 2030-04-15T07:05:00Z)`, sau `[2030-04-15T07:05:00Z, 2030-04-15T07:35:00Z)`, cutoff C2 `2030-04-15T07:50:00Z` | n trước/sau = 30/30, mean trước = 73.761864, mean sau = 41.778352, delta = −31.983512 (`OK_FULL` hai phía) |
| S06-C07 | Lát cắt v1, cùng định nghĩa | Batch v1 walkthrough-a, incident `incident-7f33da8d65189a21f82aad43`, `checkout-api`, `latency_ms`, cửa sổ `[2030-04-15T13:45:00Z, 2030-04-15T14:20:00Z)`, cutoff `2030-04-15T14:20:00Z` | Cùng phép `LAT-MEAN`: n = 6 mẫu visible, mean = 139.201195. Cadence v1 không đều nên mẫu số là số mẫu visible khớp selector, không khẳng định lưới slot; không đòi số v1 bằng số v2 |
| S06-C08 | Bẫy alias (S9) | Alias là từ vựng phía truy vấn, resolve bằng resolver hiện có trước khi chạm mặt đọc; không có cột alias trong Silver/Gold | Các pin ở mục 6.3 |
| S06-C09 | Bẫy replay (S5) | 348 lượt giao replay của batch fleet (300 metric + 48 log) cùng khóa/version/`payload_sha256` với hàng chính | Dedupe theo khóa nguồn + version + hash trước tổng hợp; replay không được đổi mean của S06-C01 (phần giao nhau replay với cửa sổ S06-C01 = 0) và không bao giờ dedupe theo `correlation_id` |

Ghi chú về S06-C06: service của metric (`checkout-api`, caller của service
deploy) khác service deploy (`profile-service`) được pin tường minh khi
làm rõ. Service deploy tự nó luôn có cửa sổ thiếu telemetry 15 phút nằm
trong cửa sổ trước deploy của chính incident đó, nên delta cùng service
không bao giờ đủ mẫu; chọn caller làm metric service là quyết định đặc tả
có chủ đích, không phải thay đổi âm thầm khi hỏi.

## 4. Ca mơ hồ S06-C05 và dạng đã làm rõ

Câu hỏi gốc “latency tăng bao nhiêu sau deploy?” thiếu đồng thời các tham
số quyết định kết quả. Ba biến thể dưới đây tách từng loại thiếu để T06
kiểm hành vi hỏi lại riêng:

- Thiếu service: phải hỏi service nào (và service đó là metric service hay
  service được deploy), không tự chọn affected service của incident gần nhất.
- Thiếu chỉ số: “latency” mơ hồ giữa `latency_ms`, `p95_latency_ms` và
  `dependency_latency_ms`; phải hỏi metric name chính xác kèm đơn vị canonical.
- Thiếu cửa sổ/mốc: phải hỏi mốc deploy tuyệt đối theo UTC (hoặc deployment
  được xác định bằng service + `started_at_utc`), độ dài cửa sổ so sánh mỗi
  phía và cutoff; không tự suy mốc deploy từ thời điểm mở incident.

Hành vi đạt: nêu đúng các tham số còn thiếu và dừng trước khi tính, không
điền mặc định. Dạng đủ tham số tương ứng được pin thành S06-C06 ở mục 3
(metric service `checkout-api`, deploy service `profile-service`, metric
`latency_ms`, mốc neo `2030-04-15T07:05:00Z`, nửa cửa sổ 30 phút, cutoff C2
của incident index 5). Nếu câu hỏi dùng alias thay vì canonical ID thì phải
resolve alias trước (mục 6.3); resolve thất bại theo bất kỳ mã lỗi nào của
resolver cũng phải dừng và hỏi lại, không đoán service.

## 5. Cách tái lập kỳ vọng và mapping phía dev

Chạy từ gốc repo (sinh lại fixture xác định, tính mọi kỳ vọng ở mục 3 và
kiểm mapping incident phía dev tại local):

```powershell
uv run python artifacts/sprint-6/s06-t02/probe_cases.py
```

Probe in/ghi `artifacts/sprint-6/s06-t02/cases.json` body-free (selector,
số đếm, mean đã làm tròn 6 chữ số, unit, coverage) và tự khẳng định cấu
trúc (`n_visible` của S06-C01/C03 đủ slot, S06-C04 rỗng, cặp S06-C02 cùng
n ở hai cutoff). Mapping đối chiếu nhãn chỉ đọc file private local
`data/private/fleet-v2-evaluation-cases.json` để xác nhận mọi incident của
S06-C01/C02/C03/C04/C06 thuộc phía dev ở chân `structured`/`mixed`;
kết quả là boolean trong `cases.json`, không chứa `case_id`, query, khóa
chứng cứ, sentinel hay nhãn riêng. Reviewer đối chiếu tên bẫy và nhóm của
case dev tương ứng tại local nếu cần.

## 6. Đường giải các bẫy v2 chọn từ dev

Tên bẫy theo danh mục công khai ở [ledger mục tiêu v2](synthetic-data-targets.md);
khóa hợp lệ, khóa bị loại và đáp án riêng của từng case nằm trong nhãn
local, không chép vào đây.

### 6.1 S1 — Đơn vị khác nhau giữa hai nguồn

Đường giải là S06-C03: chỉ `dependency_latency_ms` của `payments-adapter`
và `payment-provider-sim` lưu ở Bronze bằng `s`; Silver chuyển tường minh
`s → ms` nhân đúng 1000 bằng `Decimal` trước kiểm tra độ chính xác, bề mặt
đọc tại Gold chỉ mang `ms`. SQL chuẩn phải lọc/nhóm theo đơn vị canonical
đã lưu và không tự nhân thêm lần nữa ở Gold.

### 6.2 S3 — Hiệu lực so với khả dụng hai chiều

Đường giải là giữ hai bộ lọc tách riêng, không gộp thành “không trúng”:
hiệu lực kiểm `valid_from_utc <= t < valid_to_utc` tại mốc có nghĩa (thời
điểm sự kiện cho service/dependency, mốc được hỏi cho alias), còn khả dụng
kiểm `source_available_at_utc <= cutoff` cho mọi hàng. Bằng chứng phân biệt
trên chân cấu trúc: ở S06-C02, mẫu correction hiệu lực từ event 05:47Z
nhưng chỉ available lúc 06:35Z nên bị loại ở C1 vì chưa available và được
tính ở C2 (ranh giới bằng cutoff được tính); cũng trong cửa sổ đó, mẫu
05:59Z đã hiệu lực nhưng available 06:44Z nên vẫn vắng ở cả C1/C2 với lý do
khả dụng. Chiều ngược (available nhưng chưa hiệu lực) xảy ra ở leg tài liệu
của cùng cặp incident; trên mặt đọc Gold, SQL chuẩn kiểm validity của
service/dependency tại `event_time_utc` riêng với availability tại cutoff.

### 6.3 S9 — Alias dùng lại theo thời gian

Đường giải là resolver hiện có `resolve_service_alias` trên
`SERVICE_ALIAS_INTERVALS`: lọc đúng environment và chuỗi alias (phân biệt
chữ hoa thường) → lọc khoảng hiệu lực chứa mốc được hỏi → lọc
`source_available_at_utc <= cutoff` → đúng một canonical. Năm khoảng đã
đóng băng ở [hợp đồng v2](incident-data-contract-v2.md) mục 4; không bịa cột
alias trong SQL. Các pin đã tính bằng resolver:

| Alias | Mốc được hỏi | Cutoff | Kết quả |
| --- | --- | --- | --- |
| `pay` | `2030-04-15T02:00:00Z` | `2030-04-15T09:05:00Z` | `payments-adapter` |
| `pay` | `2030-04-15T08:30:00Z` | `2030-04-15T09:05:00Z` | `payment-provider-sim` |
| `edge` | `2030-04-15T05:59:59Z` | `2030-04-15T05:59:59Z` | `edge-gateway` |
| `edge` | `2030-04-15T06:00:00Z` | `2030-04-15T06:00:00Z` | `search-api` (khoảng mới sở hữu mốc chuyển giao) |
| `pay` | `2030-04-15T08:30:00Z` | `2030-04-15T09:05:00Z` | `ALIAS_NOT_FOUND` khi environment khác `synthetic-production` |

### 6.4 S4, S5, S6

S4 là S06-C02 (correction đến muộn ở C1 + 30 phút = đúng C2), S6 là
S06-C04 (gap 15 phút trên lưới 1 phút), và S5 là quy tắc dedupe replay ở
S06-C09. Cả ba đều kiểm được bằng đúng selector ở mục 1; chi tiết khóa
chứng cứ của case dev tương ứng chỉ đối chiếu tại local.

## 7. Ranh giới cho các task sau

- S06-T03 soạn SQL tham số hóa trên đúng các selector và định nghĩa ở đây;
  đổi cửa sổ, cutoff, metric hay quy tắc version/dedupe là đổi đặc tả, phải
  cập nhật tài liệu này và probe cùng nhau.
- S06-T04 đối chiếu live khi warehouse hết chặn quota theo
  [preflight](sprint-6-preflight.md); trước thời điểm đó, sai lệch giữa SQL
  live (nếu chạy được) và kỳ vọng local phải phân biệt theo coverage/cutoff
  trước khi kết luận lỗi truy vấn.
- S06-T05/T06 chỉ gửi input tối thiểu trong bảng mục 3 vào Genie (kèm câu
  mơ hồ S06-C05 ở dạng chưa làm rõ rồi mới bổ sung dạng đã làm rõ S06-C06);
  không gửi kỳ vọng ở mục 3 và không gán nhãn *verified* cho SQL chạy ngoài Genie.
- Đường đọc v1 giữ nguyên: S06-C07 chỉ đọc trên selector cũ của
  walkthrough-a bằng cùng định nghĩa `LAT-MEAN`, không ingest lại và không
  đổi ABI/fingerprint v1.
