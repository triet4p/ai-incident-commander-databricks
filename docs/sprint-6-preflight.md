# Preflight Free Edition cho Sprint 6 — Genie

> **Hồ sơ lịch sử — không chạy lại probe local bên dưới.** Phân biệt cấu hình quan sát được với SQL/Genie thực thi; dùng [luật hiện hành](../.agents/rules/execution-evidence.md) cho preflight mới.

Tài liệu này chốt điều kiện môi trường cho [kế hoạch Sprint 6](sprint-plans/sprint-6.md)
(S06-T01, tiêu chí A3) tại thời điểm probe 2026-12-11. Mọi kiểm tra đều là đọc
qua Databricks CLI với profile đã duyệt `AI-Incident-Commander`, ngoại trừ một
lần thử khởi động warehouse (vòng đời compute, tự dừng sau 10 phút) ở mục SQL;
không tạo warehouse/catalog/schema/table/grant/Genie space nào, không hỏi
Genie. Bằng chứng đã lọc (JSON body-free, không token/host/ID/email) nằm tại
`artifacts/sprint-6/s06-t01/` — thư mục bị ignore, chỉ tồn tại trong checkout
này — tái lập bằng:

```powershell
uv run python artifacts/sprint-6/s06-t01/probe.py
```

Nhãn dùng xuyên suốt:

- `công bố`: giới hạn/yêu cầu do Databricks công bố trong tài liệu chính thức, kèm URL.
- `quan sát`: kết quả phép đọc trên workspace này tại ngày probe, kèm bề mặt đã kiểm.
- `chưa xác minh`: chưa có phép đọc nào xác nhận được trong preflight này.
- `bị chặn`: phép kiểm không thực hiện được vì quota hoặc giới hạn quan sát.

## 1. Ma trận theo phạm vi

Bảng dưới đây là bản rút của ma trận bằng chứng
`artifacts/sprint-6/s06-t01/matrix.md`; verdict từng ô ở đây trùng với bằng
chứng đã lọc tại đó.

| Phạm vi | Hạng mục | Công bố | Quan sát (bề mặt + phép kiểm) | Chưa xác minh / bị chặn | Verdict |
| --- | --- | --- | --- | --- | --- |
| Identity / profile | Profile và identity | — | `auth profiles`: profile đã duyệt `valid=true`, `default=true`; `current-user me` khi loại biến môi trường host/token: `active=true`, thuộc `admins` và `users` | Chuỗi entitlement `databricks-sql` không xuất hiện trong `entitlements` (chỉ `allow-cluster-create`, `allow-instance-pool-create`) | Identity đủ cho mọi phép đọc; cơ chế entitlement SQL chưa xác minh từ listing (chưa xác minh) |
| Identity / profile | SQL entitlement cho Genie | Tạo/sửa Genie cần entitlement Databricks SQL ([Genie set-up](https://docs.databricks.com/aws/en/genie-agents/set-up)) | Warehouse ACL cho `IS_OWNER` trực tiếp; lỗi SQL gặp trong probe là lỗi loại-API và quota, không phải entitlement | Không có phép đọc nào xác nhận chuỗi entitlement SQL | Chưa xác minh (chưa xác minh) |
| SQL Warehouse | Warehouse hiện có | Free Edition: một warehouse tối đa `2X-Small`, chỉ serverless ([Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)) | `warehouses list`: đúng 1 warehouse `Serverless Starter Warehouse`, `PRO`, `2X-Small`, Photon, `STOPPED`, tự dừng 10 phút | — | Đúng trần công bố; dùng warehouse sẵn có |
| SQL Warehouse | `CAN USE` của người cấu hình | Người tạo/cấu hình Genie cần tối thiểu `CAN USE` trên warehouse Pro/serverless; quyền dữ liệu vẫn tính theo người hỏi — công bố | `warehouses get-permissions`: identity hiện tại `IS_OWNER` trực tiếp, `users` `CAN_USE`, `admins` `CAN_MANAGE` kế thừa; cấu hình workspace bật `PRO` và `CLASSIC` | — | Đạt (quan sát) |
| SQL Warehouse | Thực thi truy vấn nhỏ và quota | Vượt quota có thể tắt compute đến khi hạn mức đặt lại — công bố | Statement Execution v2 bị từ chối vì loại warehouse không thuộc Lakehouse//RT; Statement v1 và `warehouses start` trả thông điệp đã chạm giới hạn ngày của Free Edition, warehouse giữ `STOPPED` | Số quota còn lại không có phép đọc nào trả về; `SELECT 1` và đếm dòng trên Gold chưa chạy được | **SQL live bị chặn** tại ngày probe vì quota ngày (bị chặn), không phải quyền/kết nối/warehouse ngủ |
| Unity Catalog | `USE CATALOG` / `USE SCHEMA` | Truy vấn Genie đánh giá theo quyền UC của người hỏi — công bố | `catalogs get ai_incident_commander` tồn tại; `schemas list` đủ ba schema medallion; `tables list` ở `gold_layer` có `incident_timeline` | Grants API (`list-effective`/`get-effective` đã lọc theo principal hiện tại) chỉ trả `BROWSE` cho `account users` ở catalog và 0 assignment ở schema/table | Metadata đọc được (quan sát); privilege hiệu lực qua grants API chưa xác minh |
| Unity Catalog | `SELECT` trên mặt đọc đã duyệt | Tương tự trên | Chưa có SELECT nào chạy được vì warehouse không khởi động | Phải chạy lại phép đếm nhỏ khi warehouse chạy được (S06-T04) | Chưa xác minh (chưa xác minh) |
| Genie ACL | Sửa lab có sẵn (`CAN EDIT`) | Người tạo mặc định `CAN MANAGE`; sửa cần tối thiểu `CAN EDIT` — công bố | `genie list-spaces`: 2 space đều có warehouse; `permissions get genie`: identity hiện tại `CAN_MANAGE` trực tiếp trên cả hai; thang mức quan sát gồm `CAN_READ`/`CAN_RUN`/`CAN_EDIT`/`CAN_MANAGE` | Tạo lab mới chưa thử (thuộc S06-T05) | Đạt cho lab có sẵn (quan sát) |
| Genie ACL | Hỏi (`CAN RUN`) | Hỏi cần `CAN_RUN`/`CAN_READ` trở lên — công bố | Cùng ACL trên: `CAN_MANAGE` bao hàm quyền hỏi theo thang đo | Hỏi thật chưa chạy (thuộc S06-T06); đường chạy cũng cần warehouse chạy được | Quyền hỏi đạt (quan sát); hành vi hỏi chưa xác minh |
| Genie ACL | Tạo lab mới | Cần entitlement SQL, `CAN USE`, đọc được dữ liệu và partner-powered AI — công bố | Các điều kiện nền đã quan sát từng phần ở các mục trên | Chưa thử tạo | Chưa xác minh (chưa xác minh) |
| Partner-powered AI | Cấp workspace | Phải bật ở cả account và workspace ([Partner-powered AI](https://docs.databricks.com/aws/en/databricks-ai/partner-powered)) | `workspace-settings-v2 get-public-workspace-setting llm_proxy_partner_powered`: giá trị hiệu lực `True`; mẫu 10 khóa Genie liên quan đều `True` | — | Đạt (quan sát) |
| Partner-powered AI | Cấp account | Như trên; Free Edition không có account console — công bố | Đọc account settings qua profile workspace trả lỗi đã lọc `Not Found`; không có account profile hợp lệ trong danh sách profile | Không có bề mặt đọc được trong giới hạn quan sát (bị chặn về quan sát) | Chưa xác minh (chưa xác minh) |

## 2. Kết luận nhánh cho các task sau

- **SQL chuẩn (S06-T02–T04):** tiếp tục được tới bước soạn SQL và đối chiếu
  local/fixture. Chạy live bị chặn tại ngày probe vì quota ngày Free Edition;
  S06-T04 phải đợi quota đặt lại, chạy lại phép kiểm nhỏ (gồm cả `SELECT` trên
  `incident_timeline` để đóng mục UC `SELECT` chưa xác minh) rồi mới đối
  chiếu. Không coi kết quả local hay hồ sơ S05 là bằng chứng live của S06.
- **Genie (S06-T05–T06):** tiếp tục được tới bước chuẩn bị cấu hình và sửa lab
  có sẵn đã có `CAN_MANAGE`. Tạo lab mới và hỏi thật chưa xác minh, dành cho
  S06-T05/S06-T06 tương ứng sau khi quota warehouse hồi phục; account-level
  partner-powered AI cũng chỉ đóng được bằng phép tạo/hỏi thật đó. Không suy
  diễn khả năng tạo/hỏi từ preflight này.
- **Giới hạn quan sát còn mở:** số quota còn lại không đọc được; grants API
  không liệt kê privilege hiệu lực dạng owner/admin trong probe này; nội dung
  cấu hình của hai lab có sẵn không thuộc phạm vi preflight và không được mở
  để suy ra điều kiện lab S06.
