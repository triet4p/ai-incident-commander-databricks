# Luật runtime thực thi và provenance chứng cứ

Luật bắt buộc cho mọi sprint, có hiệu lực từ 2026-12-12 theo chỉ đạo của owner. Áp dụng khi viết
task, chọn đường chạy, làm demo và review. Guide, quyết định hoặc kết quả lịch sử trái luật này
chỉ để tham khảo, không cấp quyền chạy lại lệnh cũ hay tạo ngoại lệ.

## Ba nhãn evidence bắt buộc

- `local` — script/chạy trên máy dev, không chạm cloud. Chỉ chứng minh logic, hợp đồng,
  determinism (pin clock/seed, sha ổn định). Không chứng minh bất cứ hành vi platform nào.
- `CLI-observed` — metadata, cấu hình, trạng thái submit/run/readback lấy qua CLI/API (hoặc UI
  chỉ hiển thị state). Không chứng minh hành vi thực thi.
- `platform` — output/assertion do notebook, job, serving runtime, SQL Warehouse hoặc Genie
  thực sự thực thi bằng identity của chính bề mặt đó. CLI/browser được phép khởi chạy và dẫn tới
  output này; trạng thái `SUCCESS`, ảnh cấu hình hay readback không tự là bằng chứng thực thi.
  Kết quả SQL/Genie không chứng minh notebook dispatcher và ngược lại.

## Luật

1. Tính năng cuối chỉ xong khi có bằng chứng `platform`. Thiếu là chưa xong; không có ngoại lệ
   "tương đương", "chắc cũng vậy", "ghi chú cho qua".
2. **Dữ liệu và evidence nguồn ở Databricks; mã vận hành chạy từ Databricks Git folder.**
   Dataset, case input, corpus, nhãn, checkpoint, trace, raw output và evidence nguồn không nằm
   ở `data/`, `artifacts/` hoặc Git. Generator, notebook, job source, probe nghiệp vụ, harness,
   verify, scorer và SQL nghiệp vụ được version hóa; lấy source/dependencies từ Git folder
   đúng ref/SHA trên Databricks, không dùng notebook/script import rời hoặc file ignored.
   Máy dev chỉ soạn, smoke cú pháp/import/logic thuần với input inline tối thiểu, audit không
   chạm data và dùng Databricks CLI/browser để xác thực, điều khiển và quan sát. Cấm dùng
   process local để sinh, đọc từ đĩa, tải xuống, stage hoặc xử lý dữ liệu dự án.
3. **Chỉ raw là synthetic.** Raw được sinh trên Databricks từ seed/code; mọi dữ liệu tiếp theo
   do pipeline hoặc tương tác thật tạo: raw → Bronze → Silver → Gold/corpus → session có lineage
   về Gold → lượt chat thật → trace/checkpoint. Không dùng fixture viết tay giữa pipeline,
   không nhập lại dữ liệu dẫn xuất để bỏ bước. Trường hợp âm được dựng nhất thời trên compute,
   không trở thành dữ liệu nạp cho luồng chính. Rubric/holdout/kết quả chấm từng case chỉ ở bề
   mặt Databricks đã duyệt dành riêng cho scorer; agent không có quyền đọc. Chưa chứng minh
   cách ly thì dừng nhánh chấm, không chuyển việc chấm về local.
4. Ranh giới provenance: chứng cứ chỉ có giá trị trong đúng runtime đã lấy nó. Cấm đưa kết quả
   lấy local (retrieval, số đo, citation, ref) vào prompt, trusted asset, context inference, câu hỏi
   Genie, hay handoff agent chạy trên platform dưới danh nghĩa "platform quan sát".
5. Acceptance ghi riêng `local` và `platform`; có `CLI-observed` thì ghi dòng riêng. Nếu thiếu
   ghi `chưa xác minh` và điều kiện mở lại. Gắn evidence `platform` với source SHA, runtime/identity,
   pin data và run/statement/message/trace ID tương ứng. Với thao tác UI, chụp ảnh hoặc quay theo
   thứ tự thực tế, lọc thông tin nhạy cảm rồi lưu ở bề mặt Databricks được phép và liên kết với
   lượt thực thi tương ứng. Nếu không ghi được, báo gap. Chỉ sync chỉ mục/tóm tắt đã lọc về máy
   dev làm hồ sơ; không tái dùng làm input hay đưa chứng cứ nguồn ra khỏi Databricks.
6. Vi phạm ranh giới là defect phải sửa. Nếu guide lẫn đường chạy cũ, sửa chỉ dẫn hiện hành
   hoặc đánh dấu ngay đầu guide là hồ sơ lịch sử không chạy lại, kèm liên kết tới luật hiện hành.
   Không dùng kết quả của đường cũ thay phép kiểm đúng runtime.

## Áp dụng

- Viết task/brief phải nêu rõ bằng chứng đòi hỏi ở runtime nào; review gate đối chiếu đúng nhãn.
- Guide tái tạo giữ verdict riêng từng nhánh (`local` / `CLI-observed` / `platform`) và lệnh mở lại
  từ đúng cổng còn thiếu; số local không bao giờ trình bày như số platform.
