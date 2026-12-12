# Luật runtime thực thi và provenance chứng cứ

Mọi tuyên bố "đã hoạt động" trong dự án này phải gắn đúng nơi nó được chứng minh. Nhầm nhãn
nơi chạy với nơi chứng minh là gian lận provenance.

## Ba nhãn evidence bắt buộc

- `local` — script/chạy trên máy dev, không chạm cloud. Chỉ chứng minh logic, hợp đồng,
  determinism (pin clock/seed, sha ổn định). Không chứng minh bất cứ hành vi platform nào.
- `CLI-observed` — script chạy local nhưng đọc/ghi state thật trên Databricks qua CLI/API/driver.
  Chỉ chứng minh tài nguyên/state tồn tại và đúng hình dạng (readback khớp). Không chứng minh
  platform tự thực hiện được.
- `platform` — code thực thi trên compute Databricks (notebook/job/serverless) bằng identity của
  runtime đó. Chỉ nhãn này mới chứng minh tính năng cuối.

## Luật

1. Tính năng cuối chỉ xong khi có bằng chứng `platform`. Thiếu là chưa xong; không có ngoại lệ
   "tương đương", "chắc cũng vậy", "ghi chú cho qua".
2. Test local là bắt buộc, không bao giờ bị cấm: lưới lọc logic/hợp đồng/determinism trước khi đốt
   quota Free Edition. Nhưng kết quả local không bao giờ đi vào flow platform.
3. Ranh giới provenance: chứng cứ chỉ có giá trị trong đúng runtime đã lấy nó. Cấm đưa kết quả
   lấy local (retrieval, số đo, citation, ref) vào prompt, trusted asset, context inference, câu hỏi
   Genie, hay handoff agent chạy trên platform dưới danh nghĩa "platform quan sát".
4. Acceptance mỗi task ghi hai dòng riêng: `local` PASS cái gì / `platform` PASS cái gì. Dòng nào
   trống thì ghi `chưa xác minh` + điều kiện mở lại, không bỏ trống.
5. Vi phạm ranh giới là defect phải sửa (sửa code/guide hoặc chạy lại đúng runtime), không phải
   finding để ghi nhận.

## Áp dụng

- Viết task/brief phải nêu rõ bằng chứng đòi hỏi ở runtime nào; review gate đối chiếu đúng nhãn.
- Guide tái tạo giữ verdict riêng từng nhánh (`local` / `CLI-observed` / `platform`) và lệnh mở lại
  từ đúng cổng còn thiếu; số local không bao giờ trình bày như số platform.
