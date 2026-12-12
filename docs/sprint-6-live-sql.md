# Chạy live SQL chuẩn Sprint 6 trên warehouse dự án (S06-T04)

> **Hồ sơ lịch sử — không chạy lại probe local bên dưới.** Lượt mới chạy SQL phiên bản hóa trên warehouse Databricks với pin data của replay và giữ statement output theo [luật hiện hành](../.agents/rules/execution-evidence.md).

Tài liệu này ghi kết quả bước kiểm quota ngày và chạy demo SQL chuẩn của
[S06-T04](sprint-plans/sprint-6.md#m2--dựng-và-chạy-đường-sql-chuẩn) theo
tiêu chí A1–A2: đầu tiên xác định giới hạn ngày Free Edition còn chặn hay
đã đặt lại trên đúng warehouse dự án, rồi chỉ khi warehouse chạy được mới
chạy [SQL chuẩn Sprint 6](sprint-6-standard-sql.md) trên v1/v2 với cặp
cutoff đã chọn. Bằng chứng đã lọc dạng máy đọc nằm tại
`artifacts/sprint-6/s06-t04/probe-results.json` của lượt đầu và
`artifacts/sprint-6/s06-t04/probe-results-a2.json` của lượt thử lại A2
(body-free: không warehouse/statement id, host, identity hay token),
tái lập bằng:

```powershell
uv run python artifacts/sprint-6/s06-t04/live_probe.py
# lượt A2 (giữ nguyên file của lượt đầu):
uv run python artifacts/sprint-6/s06-t04/live_probe.py probe-results-a2.json
```

Probe chỉ đọc: liệt kê warehouse, một lần khởi động warehouse sẵn có
(tự dừng sau 10 phút nếu chạy), và — chỉ khi khởi động thành công —
`SELECT 1` nhỏ rồi các `SELECT` chuẩn đã pin. Không có bước nào ghi hay
materialize dữ liệu; không tạo warehouse/catalog/schema/table/grant nào.

## 1. Kết quả kiểm quota ngày 2026-12-11

| Hạng mục | Quan sát (bề mặt đã kiểm) | Verdict |
| --- | --- | --- |
| Profile / bề mặt | Databricks CLI với profile đã duyệt `AI-Incident-Commander`, biến môi trường host/token bị loại khỏi môi trường của tiến trình con | Đúng bề mặt đã duyệt |
| Warehouse | `warehouses list`: đúng 1 warehouse `Serverless Starter Warehouse`, `PRO`, `2X-Small`, serverless + Photon, tự dừng 10 phút, trạng thái `STOPPED` tại lúc liệt kê | Đúng warehouse dự án trong trần Free Edition; không tạo warehouse thứ hai |
| Khởi động | `warehouses start` trên warehouse hiện có bị từ chối với thông điệp đã lọc: "Sorry, cannot run the resource because you have hit your free daily limit. Please come back again tomorrow." Warehouse giữ `STOPPED` | **Bị chặn quota ngày** — cùng thông điệp với preflight S06-T01 trong cùng ngày UTC |
| `SELECT 1` | Không chạy: phép kiểm nhỏ chỉ chạy sau khởi động thành công, đúng thứ tự cổng ở preflight | Chưa xác minh trong lượt này, vì cổng quota chưa mở |
| Ca C01, C02 (sớm/muộn), C03, C04, C07 | Không chạy live: mọi ca số đều cần cùng warehouse này | **SQL live: bị chặn** |

Phân biệt nguyên nhân tại điểm dừng này:

- Giữa ba khả năng chặn đã nêu ở [preflight](sprint-6-preflight.md)
  (quyền, quota, warehouse ngủ), quan sát này loại hai khả năng đầu theo
  hướng ngược lại: quyền không chặn (preflight đã quan sát `IS_OWNER`
  trực tiếp và `CAN_USE` kế thừa trên đúng warehouse; thông điệp lần này
  là thông điệp quota chứ không phải lỗi quyền), còn `STOPPED` là trạng
  thái nghỉ bình thường của warehouse tự dừng 10 phút chứ không phải lỗi
  kết nối. Khả năng còn lại duy nhất khớp cả thông điệp lẫn
  [giới hạn công bố](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
  là hạn mức ngày Free Edition đã chạm và chưa đặt lại trong ngày UTC
  2026-12-11.
- Giả thuyết "quota đã đặt lại vì ngày mới" bị bác bỏ bằng đúng
  quan sát trên: ngày probe lần này vẫn là 2026-12-11 (UTC) như preflight,
  và warehouse từ chối khởi động với cùng thông điệp. Không có phép đọc
  nào công bố số quota còn lại, nên không suy thêm con số từ lỗi này.

Tái kiểm A2 (cùng ngày UTC 2026-12-11): chạy lại đúng cổng trên cho
kết quả không đổi — `warehouses list` đúng 1 warehouse dự án ở trạng
thái `STOPPED`, một lần `warehouses start` bị từ chối với cùng thông
điệp quota đã lọc ở trên, `SELECT 1` không được thử và không ca live
nào chạy (`live_cases: null` trong `probe-results-a2.json`). Vậy giả
thuyết "quota đã đặt lại" vẫn bị bác bỏ trong ngày UTC này; bước mở
lại ở mục 3 không đổi.

## 2. Phần local riêng (không phải bằng chứng live)

Phần đối chiếu logic SQL chuẩn với kỳ vọng local thuộc bằng chứng của
S06-T03 và được chạy lại độc lập trong lượt này bằng checker của T03
(`uv run --with duckdb python artifacts/sprint-6/s06-t03/check_sql.py`),
trích nguyên văn SQL từ [tài liệu SQL chuẩn](sprint-6-standard-sql.md)
và chạy trên fixture Gold-hình dạng seed 42. Kết quả khớp kỳ vọng local
đã pin ở [đặc tả bộ ca](sprint-6-case-spec.md):

| Ca | Kỳ vọng local (đơn vị `ms`) | Kết quả local trong lượt đối chiếu này |
| --- | --- | --- |
| S06-C01 | `OK_FULL`, n = 20, mean = 118.598407 | Khớp |
| S06-C02 tại cutoff sớm C1 | `PARTIAL_COVERAGE`, n = 19, mean = 54.940253; mẫu sửa 56.403084 (version 1) | Khớp |
| S06-C02 tại cutoff muộn C2 | `PARTIAL_COVERAGE`, n = 19, mean = 56.424544; mẫu sửa 84.604626 (version 2, available đúng bằng C2) | Khớp |
| S06-C03 | `OK_FULL`, n = 6, mean = 35.765333 (đã chuyển `s → ms` ở Silver) | Khớp |
| S06-C04 | `EMPTY_TELEMETRY_GAP`, n = 0, mean vắng mặt (`NULL`, không phải 0) | Khớp |
| S06-C07 (v1) | `OK_NO_GRID_ASSERTION`, n = 6, mean = 139.201195 | Khớp |

Đây chỉ là đối chiếu local của SQL chuẩn với kỳ vọng đã pin. Nó không
chứng minh snapshot Gold đã công bố trên warehouse chứa đúng các hàng
dưới selector đã pin, và không được tính là bằng chứng live của S06-T04.

## 3. Bước mở lại khi quota đặt lại

1. Chạy lại đúng probe ở đầu tài liệu này. Cổng kiểm là `warehouses start`
   trên warehouse hiện có rồi `SELECT 1`; chỉ khi cả hai thành công mới
   chạy tiếp các ca bên dưới. Không dùng notebook compute hay warehouse
   khác để thay thế — đó là thay đổi bề mặt, không phải gỡ chặn.
2. Chạy sáu lượt `MEAN_BY_SELECTOR` đã pin trong probe: S06-C01, S06-C02
   ở cả hai cutoff, S06-C03, S06-C04 và lát cắt v1 S06-C07, mỗi lượt kèm
   selector đã lọc và verdict giá trị/đơn vị/grain/nguồn/gap so với mục 2.
3. Nếu số live lệch kỳ vọng local, phân biệt trước giữa khác biệt
   fixture/coverage (ví dụ lát cắt v1 không có lưới slot, mẫu chưa
   available tại cutoff) với lỗi truy vấn; chỉ khi đã loại nhóm đầu mới
   kết luận SQL sai và sửa SQL chuẩn cùng binding.

Cho tới khi các bước trên chạy thật, trạng thái của S06-T04 là
`blocked: quota` theo đúng ranh giới ở
[preflight](sprint-6-preflight.md#2-kết-luận-nhánh-cho-các-task-sau):
SQL chuẩn đã có và đã kiểm logic local, nhưng chưa có bằng chứng live
trên warehouse dự án và không báo đạt tiêu chí A2 ở nhánh live.
