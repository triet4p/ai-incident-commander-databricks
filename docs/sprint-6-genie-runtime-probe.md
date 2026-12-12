# Probe đường gọi Genie từ runtime đích Sprint 6 (S06-T07)

> **Hồ sơ lịch sử — không chạy lại probe local bên dưới.** Nếu route được duyệt, thực thi probe từ Git folder đúng identity Databricks, không dùng readback local để chứng minh runtime. Xem [luật hiện hành](../.agents/rules/execution-evidence.md).

Tài liệu này ghi lượt probe có điều kiện cho tiêu chí A5 của
[Sprint 6](sprint-plans/sprint-6.md): xét đường gọi Genie từ runtime đích
(notebook) thay vì chỉ xác minh lab qua CLI/UI. Kết quả của lượt này là
**không-chọn-tích-hợp trong S06**: bước 1 read-only qua CLI đã duyệt đạt,
nhưng cả ba cổng của bước 2 đều đóng, nên không câu hỏi synthetic nào được
gửi và không adapter nào được tạo. Agent S04 giữ nguyên trạng.

Bằng chứng đã lọc (body-free, thư mục local bị ignore của sprint) nằm tại
`artifacts/sprint-6/s06-t07/results.json`, tái lập bằng:

```powershell
uv run python artifacts/sprint-6/s06-t07/genie_runtime_probe.py
```

Nhãn trạng thái dùng xuyên suốt: `công bố` (tài liệu Databricks chính
thức), `quan sát` (phép kiểm thật trên workspace này), `chưa xác minh`.
Lượt này không gửi câu hỏi nào vào Genie, không khởi động warehouse,
không cấp quyền mới và không sửa lab nào.

## 1. Câu hỏi và ranh giới bề mặt

Tiêu chí A5 chỉ cho phép xét tích hợp S04 sau khi xác minh **riêng**
đường gọi từ chính runtime dự kiến, kèm kiểm scope/provenance trước khi
kết quả chạm model. Kế hoạch Sprint 6 tách tường minh các bề mặt
Databricks CLI/local, browser UI, SQL Editor và runtime đích, và cấm dùng
API/UI ngoài runtime làm bằng chứng tích hợp.

Các đầu vào của lượt này đã chốt sẵn hai facts về quota:

- S06-T04 (handoff attempt A2): `warehouses start` bị từ chối bằng thông
  điệp chạm giới hạn ngày Free Edition trong ngày UTC 2026-12-11;
  warehouse giữ `STOPPED`, chưa có verdict SQL live nào.
- S06-T06: message Genie đầu tiên kết thúc `FAILED` với lỗi cấp message
  `RESOURCE_EXHAUSTED` (budget ngày) cùng ngày UTC; không lượt nào hoàn
  thành.

Bước 1 của lượt này chỉ đọc qua Databricks CLI với profile đã duyệt
(`AI-Incident-Commander`) — cùng bề mặt đã dùng ở preflight S06-T01, cấu
hình lab S06-T05 và đối chiếu S06-T06. Bề mặt đó là route local đã duyệt
cho các probe read-only, **không** phải runtime đích: trong các đầu vào
của task không có identity notebook run-as, service principal hay secret
scope nào được phê duyệt cho một route notebook, và kế hoạch cấm suy từ
route CLI sang bằng chứng tích hợp. Phân biệt này quyết định cách đọc
mọi quan sát ở mục 2.

## 2. Bước 1 — phép kiểm read-only qua CLI đã duyệt

Quan sát đã lọc (`results.json`, ngày probe UTC 2026-12-11):

| Phép kiểm | Bề mặt | Quan sát đã lọc | Verdict |
| --- | --- | --- | --- |
| Bề mặt lệnh Genie cục bộ | `databricks genie --help` (không auth) | Có mặt các lệnh chat-mode `start-conversation`/`create-message`/`get-message` và lệnh space `list-spaces`/`get-space` | Đạt (quan sát) |
| Định danh | `current-user me` qua profile đã duyệt | Phép đọc thành công, identity `active`; principal không ghi vào evidence | Đạt (quan sát) |
| Định vị lab S06-only | `genie list-spaces`, chọn theo title | Tìm thấy đúng lab "Incident metrics - structured lab" trong 3 space liệt kê; lab gắn warehouse | Đạt (quan sát) |
| Metadata lab | `genie get-space` (không lấy serialized space) | Title khớp; các trường metadata gồm `space_id`, `warehouse_id`, `parent_path`, `create_time`, `update_time`, `title`, `description`; id không ghi vào evidence | Đạt (quan sát) |
| Quyền trên lab | `permissions get genie` | Identity hiện tại có hiệu lực `CAN_MANAGE` qua kế thừa; group `admins` cũng `CAN_MANAGE` qua kế thừa | Đạt cho route CLI (quan sát) |
| Warehouse | `warehouses list` | Đúng 1 warehouse dự án `2X-Small`, trạng thái `STOPPED` tại lúc probe; không khởi động | Đúng warehouse; trạng thái nghỉ, chưa nói gì về quota còn lại |

Route API công bố đối chiếu (công bố, [Genie Agents API](https://docs.databricks.com/aws/en/genie-agents/conversation-api)):
base path `/api/2.0/genie/spaces`, `GET` space theo id, và ở bề mặt
conversation: `POST /api/2.0/genie/spaces/{space_id}/start-conversation`
để mở phiên kèm câu hỏi đầu, sau đó đọc lại message theo
conversation/message id tới khi hoàn tất. Auth là Bearer token trên
workspace API; CLI profile bọc cùng bề mặt REST này. Lượt này chỉ ghi
hình dạng route công bố, không gọi route conversation nào.

Phân biệt giả thuyết tại bước 1:

- Giả thuyết "auth/quyền qua CLI đã hỏng nên không đọc được lab" — **bị
  bác bỏ**: mọi phép đọc thành công, quyền hiệu lực trên lab là
  `CAN_MANAGE` qua kế thừa.
- Giả thuyết "kết quả bước 1 này đủ làm bằng chứng tích hợp runtime" —
  **bị bác bỏ theo ranh giới của kế hoạch**: đây là route CLI/local của
  identity người dùng, không phải identity của notebook/runtime đích;
  quyền và quota của hai identity không suy ra cho nhau.
- Giả thuyết "warehouse `STOPPED` tự nó chứng minh quota đã hết" —
  **không khẳng định một mình**: `STOPPED` là trạng thái nghỉ bình
  thường (tự dừng sau 10 phút). Phần chứng minh quota nằm ở cổng bước 2
  dưới đây, dựa trên bằng chứng cùng ngày UTC của S06-T04/S06-T06.

## 3. Bước 2 — ba cổng quyết định, không gửi câu hỏi

Một câu hỏi synthetic trung tính đã được chuẩn bị sẵn trong probe (ca rõ
S06-C01 theo đặc tả bộ ca, input tối thiểu đã pin, không chứa kỳ vọng
số): khi cả ba cổng dưới cùng mở, câu hỏi đó mới được gửi **một lần**,
đợi hoàn tất có giới hạn và đọc lại đúng conversation/message. Trong
lượt này cả ba cổng đều đóng:

| Cổng | Trạng thái | Lý do quan sát/đã duyệt |
| --- | --- | --- |
| Phê duyệt route/runtime đích | **Đóng** | Không có notebook identity, service principal hay secret route nào được phê duyệt trong đầu vào của task; bề mặt đã duyệt hiện có là CLI profile local, không phải runtime đích |
| Truy vấn có thể chạy được | **Đóng** | Probe cùng ngày UTC 2026-12-11 với hai bằng chứng quota: warehouse `start` bị từ chối giới hạn ngày (S06-T04) và message Genie `FAILED` với `RESOURCE_EXHAUSTED` (S06-T06); warehouse quan sát được vẫn `STOPPED`. Gửi thêm một câu hỏi hôm nay chỉ lặp lại cùng điểm dừng, và đổi bề mặt để lách cổng bị cấm |
| Đối chứng live để kiểm scope/cutoff | **Đóng** | S06-T04 chưa có verdict live nào vì cùng chặn quota; verdict local trên fixture là lớp đối chứng logic, không phải bằng chứng live để cross-check theo A5 |

Hệ quả ghi trong evidence: `questions_sent: 0`, `step2_executed: false`.
Không có call/result nào của Genie trong lượt này; lỗi quota được trích
làm bằng chứng cổng đóng từ hai attempt trước cùng ngày UTC, không phải
từ một request mới. Cách xử lý này giữ đúng quy tắc điểm dừng đã dùng ở
S06-T04/S06-T06: không retry, không workaround bằng warehouse khác,
notebook compute hay bề mặt thay thế.

## 4. Quyết định: không-chọn-tích-hợp trong S06

Quyết định của lượt này là **không-chọn-tích-hợp trong S06**, vì ba lý
do độc lập ở mục 3: thiếu phê duyệt route/runtime đích, quota ngày chặn
thực thi, và thiếu đối chứng SQL live để kiểm scope/cutoff trước khi kết
quả chạm model. Bất kỳ một lý do nào cũng đủ chặn; cả ba cùng đóng nên
không có bằng chứng runtime nào để xét tích hợp trong sprint này. Đây
không phải kết luận "Genie không gọi được từ runtime" — đường đó chưa
được kiểm chứng (`chưa xác minh`), chỉ là chưa đủ điều kiện để kiểm và
không có cơ sở để chọn tích hợp.

Hệ quả với S04: không thay đổi. Task này không sửa mã nguồn, không tạo
adapter Genie giả, không thêm tool vào vòng lặp của agent và không đổi
hợp đồng chứng cứ. Kết quả định lượng của S04 vẫn đi qua adapter Gold
đã có với scope đóng băng và citation gate, như baseline đã nghiệm thu.

Điều kiện mở lại (đủ cả bốn, theo đúng thứ tự):

1. Quota ngày đặt lại và S06-T04 có verdict live trên đúng
   identity/scope/cutoff, làm đối chứng cho mọi so sánh sau đó.
2. Phê duyệt tường minh một route notebook/runtime đích: identity
   run-as hoặc service principal tối thiểu, cách cấp token bằng secret
   reference của runtime (không ghi secret vào mã/log), và quyền
   `CAN_RUN` trở lên trên lab S06-only kèm quyền UC của chính identity
   đó trên mặt đọc Gold đã duyệt.
3. Nêu rõ consumer trong S04 (tool nào, envelope nào) và kiểm scope/
   provenance của result Genie **trước** khi đưa vào model; sai scope
   hoặc thiếu result dùng được phải dừng trước model.
4. Khi đó mới gửi một câu hỏi synthetic đã kiểm từ chính runtime đó,
   đợi hoàn tất có giới hạn, đọc result/SQL/attachment của đúng
   conversation/message và đối chiếu từng trường với verdict live ở
   (1).

## 5. Phần đã chạy, phần chưa chạy

- **Chạy thật trên workspace (read-only):** bề mặt lệnh cục bộ, định
  danh qua profile đã duyệt, định vị lab S06-only theo title, metadata
  lab (không gồm nội dung cấu hình), ACL hiệu lực trên lab và trạng thái
  warehouse lúc probe.
- **Phần công bố đối chiếu:** hình dạng route conversation API hiện
  hành và auth Bearer trên workspace API (Databricks docs), dùng để
  phân biệt bề mặt REST với cách CLI bọc nó.
- **Chưa chạy / chưa xác minh:** mọi call Genie từ notebook/runtime
  đích, identity và quyền của runtime đó, một câu hỏi synthetic hoàn
  tất qua API, result/SQL/attachment của conversation thật, việc kiểm
  scope/provenance trước model, và verdict live của SQL chuẩn (S06-T04).
  Phần chưa chạy này là trạng thái của nhánh tích hợp, không phải lỗi
  của nhánh lab đã nghiệm thu ở S06-T05/S06-T06.
