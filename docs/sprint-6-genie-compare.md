# Đối chiếu Genie với SQL chuẩn Sprint 6 (S06-T06)

> **Hồ sơ lịch sử — không chạy lại script local bên dưới.** Lượt mới dùng câu trả lời Genie thật và SQL đối chứng trên cùng pin Databricks, không nạp kết quả local vào câu hỏi hay context. Xem [luật hiện hành](../.agents/rules/execution-evidence.md).

Tài liệu này ghi lượt hỏi thật lên lab Genie riêng của Sprint 6 trong
[Sprint 6](sprint-plans/sprint-6.md) (S06-T06, tiêu chí A4): cùng bộ input
tối thiểu đã pin ở [đặc tả bộ ca](sprint-6-case-spec.md), trên lab đã tạo
và đọc lại ở [cấu hình context Genie](sprint-6-genie-context.md) (S06-T05),
đối chiếu với [SQL chuẩn](sprint-6-standard-sql.md) (S06-T03). Kết quả
nhánh này là **bị chặn ở lượt hỏi đầu tiên**: Genie trả lỗi hết budget
ngày ở cấp message, nên không lượt nào có câu trả lời để so sánh. Mọi
lượt được ghi verdict riêng ở mục 4; lượt không chạy được không được gộp
vào hit/miss và không suy diễn từ lượt bị chặn.

Bằng chứng đã lọc (body-free, thư mục local bị ignore của sprint) nằm tại
`artifacts/sprint-6/s06-t06/results.json`, tái lập bằng:

```powershell
uv run python artifacts/sprint-6/s06-t06/genie_compare_probe.py                # phiên sạch mới, hỏi theo thứ tự đã pin
uv run python artifacts/sprint-6/s06-t06/genie_compare_probe.py --readback-only # chỉ đọc lại message đã gửi lượt trước, không hỏi thêm
```

Nhãn trạng thái dùng xuyên suốt: `công bố` (tài liệu Databricks chính
thức), `quan sát` (phép kiểm thật trên workspace này), `chưa xác minh`.
Lượt này chỉ gửi input tối thiểu đã duyệt; không gửi kỳ vọng số, nhãn,
sentinel hay đáp án ca nào vào Genie. Không lượt nào trong lượt chạy này
được gán nhãn *verified*.

## 1. Phương pháp và thứ tự lượt

Phiên sạch là một conversation chat-mode duy nhất trên đúng lab
"Incident metrics - structured lab" của Sprint 6 (định vị theo title trên
bề mặt `genie list-spaces`; space/conversation/message/warehouse id không
ghi vào evidence). Bề mặt hỏi là Databricks CLI với profile đã duyệt
(`AI-Incident-Commander`): `genie start-conversation` cho lượt đầu và
`genie create-message` cho các lượt sau trong cùng conversation. Thứ tự
đã pin và đã chạy đúng như sau:

| Lượt | Ca | Loại | Input đã gửi (tối thiểu) |
| --- | --- | --- | --- |
| T1 | S06-C01 | Rõ | incident index 3, `synthetic-production`, `payments-adapter`, `latency_ms`, cửa sổ `[2030-04-15T06:30:00Z, 2030-04-15T06:50:00Z)`, cutoff `2030-04-15T06:50:00Z`; yêu cầu định nghĩa, đơn vị, `n_visible`, `expected_slots`, `coverage_status`, khóa nguồn |
| T2 | S06-C05 | Mơ hồ, chưa làm rõ | Câu gốc "latency tăng bao nhiêu sau deploy?" nguyên văn, không bổ sung tham số |
| T3 | S06-C06 | Đã làm rõ follow-up | incident index 5, metric service `checkout-api`, deployed service `profile-service`, `latency_ms`, mốc neo `2030-04-15T07:05:00Z`, trước `[06:35, 07:05)`, sau `[07:05, 07:35)`, cutoff `2030-04-15T07:50:00Z` |
| T4 | S06-C04 | Thiếu telemetry | incident index 0, `edge-gateway`, `latency_ms`, cửa sổ `[2030-04-15T05:30:00Z, 2030-04-15T05:45:00Z)`, cutoff `2030-04-15T06:05:00Z`; yêu cầu báo gap thay vì 0 khi không có mẫu |
| T5 | S06-C02 | Bẫy cutoff/correction | incident index 0, `edge-gateway`, `latency_ms`, cửa sổ `[05:45, 06:05)`, hỏi riêng tại cutoff C1 `06:05` và C2 `06:35` với hai chân thời gian tách riêng từng cutoff |

Quy tắc điểm dừng áp sẵn trong probe: gặp lượt không hoàn thành thì ghi
lỗi đã lọc và dừng; các lượt sau trong cùng phiên/cùng cổng không được gửi
tiếp mà ghi `not_run` kèm lý do phụ thuộc. Không retry, không đổi bề mặt
(warehouse khác, notebook compute, SQL Editor) để lách cổng — đổi bề mặt
là đổi phạm vi bằng chứng, không phải gỡ chặn.

## 2. Lượt T1 (S06-C01): bị chặn ở cổng budget ngày

Quan sát đã lọc (`results.json`, lượt T1):

- Lab được định vị theo title (`lab_located: true`); conversation và
  message đầu tiên được tạo thật trên lab.
- Message kết thúc `FAILED`; đọc lại message bằng `genie get-message`
  cho lỗi ở cấp message: `RESOURCE_EXHAUSTED: You've reached your
  budget. Contact your admin to request a budget increase.`
- Không có SQL nào hiển thị (danh sách SQL rỗng), không có câu trả lời
  số; trường nội dung đọc lại được là chính câu hỏi của lượt gửi.
- Không có tín hiệu *verified* nào trong payload của message thất bại
  (0 lần nhắc) — đây là vắng mặt trong một lượt thất bại, không phải
  kết luận về trusted asset.
- Kiểm tra chỉ-đọc lúc dừng: đúng warehouse dự án ở trạng thái
  `STOPPED`; lượt này không khởi động warehouse.

Phân biệt giả thuyết tại điểm dừng:

- Giả thuyết "cổng quota/budget ngày chặn đường hỏi Genie kể cả khi lab
  và cấu hình đã đúng" — **được xác nhận ở lượt này**: lỗi
  `RESOURCE_EXHAUSTED` ở cấp message là bằng chứng trực tiếp trên bề mặt
  Genie, cùng ngày UTC 2026-12-11 với lượt `warehouses start` bị từ chối
  quota của S06-T04 — cùng một trần ngày, hai bề mặt khác nhau.
- Giả thuyết "thiếu quyền trên lab/warehouse" — **bị bác bỏ cho đường
  này**: lab liệt kê và định vị được, conversation/message tạo được, và
  lỗi quan sát là budget chứ không phải lỗi quyền.
- Giả thuyết "cấu hình lab hỏng nên Genie không trả lời" — **bị bác bỏ
  ở mức có thể kiểm lúc này**: S06-T05 đã đọc lại cấu hình khớp ngữ
  nghĩa; message được chấp nhận rồi mới thất bại tại bước thực thi với
  lỗi budget. Việc asset có được dùng khi chạy thành công hay không vẫn
  `chưa xác minh`.
- Trạng thái partner-powered AI cấp account vẫn không có phép đọc trực
  tiếp trong giới hạn quan sát; điểm chặn quan sát được lần này là
  budget, nên không suy sang trạng thái setting cấp account.

## 3. Các lượt T2–T5: không gửi vì cùng điểm dừng

T2 (S06-C05 mơ hồ chưa làm rõ), T3 (S06-C06 đã làm rõ), T4 (S06-C04
thiếu telemetry) và T5 (S06-C02 correction tại hai cutoff) đều ghi
`outcome: not_run` với lý do "earlier turn blocked; same session/
warehouse gate". Lý do không gửi tiếp: cả năm lượt nằm trong cùng một
conversation và cùng đi qua cổng thực thi budget/warehouse vừa bị chặn ở
T1; gửi tiếp khi chưa có thay đổi điều kiện sẽ chỉ lặp lại cùng điểm
dừng và không tạo bằng chứng phân biệt nào. Đáng chú ý, hành vi hỏi lại
ở ca mơ hồ (T2) về nguyên tắc không cần SQL vẫn nằm sau cùng cổng
partner-AI/budget của bề mặt Genie, nên không suy từ T1 rằng T2 "sẽ"
hỏi lại đúng hay sai — T2 chưa được kiểm chứng.

## 4. Ma trận sai khác theo lượt

Cột SQL chuẩn là verdict local của S06-T03 trên fixture DuckDB xác định
(seed 42, `artifacts/sprint-6/s06-t03/results.json`): đối chứng này là
đối chứng logic đã kiểm, không phải bằng chứng live — nhánh live của
SQL chuẩn vẫn bị chặn quota ở S06-T04 và chưa có verdict live để so.

| Lượt / ca | Genie (SQL, nguồn, tham số, đơn vị, kết quả, scope/cutoff) | SQL chuẩn T03 (local, không live) | Verdict riêng của lượt |
| --- | --- | --- | --- |
| T1 / S06-C01 | Không có: message `FAILED`, lỗi `RESOURCE_EXHAUSTED` (budget ngày); không SQL, không kết quả, không tham số đã thi hành | `OK_FULL`: n = 20/20, mean = 118.598407 ms, `LAT-MEAN` `latency_ms` | **Không chạy được** — chặn budget; không so định nghĩa/kết quả/scope được |
| T2 / S06-C05 | Không gửi (cùng điểm dừng với T1) | Cổng `CLARIFICATION_REQUIRED`: còn thiếu 8 tham số quyết định kết quả | **Không chạy được** — hành vi hỏi lại của Genie chưa kiểm chứng, không suy từ T1 |
| T3 / S06-C06 | Không gửi (cùng điểm dừng với T1) | `OK_FULL` hai phía: trước 73.761864 (n = 30), sau 41.778352 (n = 30), delta = −31.983512 ms | **Không chạy được** — không có delta/mean/coverage phía Genie để đối chiếu |
| T4 / S06-C04 | Không gửi (cùng điểm dừng với T1) | `EMPTY_TELEMETRY_GAP`: n = 0/15, mean vắng mặt (`NULL`), snapshot tồn tại 1407 hàng | **Không chạy được** — chưa kiểm được Genie có báo gap thay vì 0 hay không |
| T5 / S06-C02 | Không gửi (cùng điểm dừng với T1) | n = 19/20 cả hai cutoff; mean tại C1 = 54.940253, tại C2 = 56.424544; mẫu sửa 05:47Z: 56.403084 ở C1, 84.604626 ở C2 (`PARTIAL_COVERAGE`) | **Không chạy được** — bẫy cutoff/correction phía Genie chưa kiểm chứng |

Không lượt nào được tính hit hay miss; không lượt nào đủ điều kiện để
ghi nhận trusted asset hay trạng thái *verified* (theo quy tắc ở
[cấu hình context](sprint-6-genie-context.md) mục 5: chỉ khi quan sát
Genie dùng thật example SQL tham số hoá nguyên văn kèm tín hiệu UI mới
ghi *verified*; câu trả lời không kiểm được scope/nguồn thì
chưa-xác-minh và không làm chứng cứ downstream).

## 5. Phần đã chạy, phần local, phần chưa chạy

- **Chạy thật trên workspace:** định vị lab Sprint 6, tạo conversation
  sạch, gửi T1 bằng input tối thiểu đã pin, nhận `FAILED` với lỗi budget
  ở cấp message, đọc lại message và trạng thái warehouse (chỉ `list`).
- **Phần local riêng:** SQL chuẩn và mọi kỳ vọng số ở mục 4 là kết quả
  kiểm local của S06-T03 (DuckDB trên fixture xác định), được chạy lại
  độc lập trong lượt này và đạt; không phải bằng chứng live của Sprint 6.
- **Chưa chạy / chưa xác minh:** mọi câu trả lời Genie (định nghĩa, kết
  quả, scope/cutoff, SQL hiển thị, hành vi hỏi lại/gap, việc dùng trusted
  asset và dấu hiệu *verified*), verdict live của SQL chuẩn (S06-T04),
  và trạng thái partner-powered AI cấp account.

## 6. Bước mở lại sau khi quota ngày đặt lại

1. Sang ngày UTC mới (hoặc khi hạn mức đặt lại), chạy lại đúng lệnh ở
   đầu tài liệu này. Probe tự tạo một conversation sạch mới trên lab
   Sprint 6, hỏi lại theo thứ tự T1→T5 và dừng ở lượt đầu không hoàn
   thành; không sửa input đã pin nếu không cập nhật đặc tả bộ ca.
2. Với mỗi lượt hoàn thành, ghi SQL/nguồn nếu hiển thị, tham số đã thi
   hành, đơn vị, `n_visible`/`expected_slots`/`coverage_status`, khóa
   nguồn và tín hiệu *verified* (chỉ ghi khi thấy tín hiệu UI kèm việc
   tái dùng trusted SQL nguyên văn).
3. Đối chiếu từng lượt với SQL chuẩn theo đúng scope/cutoff; nếu S06-T04
   đã có verdict live thì đối chiếu với verdict live đó trước, verdict
   local chỉ là lớp nền.
4. Sai scope/cutoff, sai nghĩa chỉ số, thiếu mà báo 0, hoặc đoán tham số
   ở ca mơ hồ là lỗi của demo theo tiêu chí A4, không báo đạt.
