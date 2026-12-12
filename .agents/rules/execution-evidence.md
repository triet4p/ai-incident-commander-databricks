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
2. **Nơi ở của data và nơi chạy code (hiệu lực 2026-12-12, owner trực tiếp): KHÔNG dùng data local.
   Mọi data — fixture, corpus, checkpoint, trace, evidence nguồn — nằm trên Databricks
   (UC Volumes / Lakebase / Workspace). Mọi source code thực thi chính (probe, harness, verify,
   notebook, scorer) chạy trên compute Databricks; bản trên máy dev chỉ để soạn.**
   Ở local chỉ được duy nhất một việc: test nhanh script (cú pháp, import, logic thuần với giá trị
   nội tuyến tối thiểu) — cấm đọc fixture/corpus/checkpoint từ đĩa local, cấm sinh evidence bằng
   chạy local. Evidence (results JSON, verdict) sinh ra trên compute rồi sync về làm record.
   Ngoại lệ duy nhất: lệnh vệ sinh/audit/ghi chép không chạm data (git, grep, đọc file).
3. **Dòng chảy data (hiệu lực 2026-12-12, owner trực tiếp): chỉ synthetic dữ liệu raw ban đầu.
   Mọi dữ liệu phía sau phái sinh qua pipeline thật, đúng thứ tự nhân quả: data chat chỉ xuất
   hiện sau khi chat xong, data session chỉ xuất hiện khi bảng gold đã có và phải truy được về đó.
   Cấm fixture thường trực giữa pipeline — không check-in, không bịa dữ liệu trung gian để feeding
   cho bước sau. Muốn có dữ liệu ở tầng N thì chạy pipeline từ raw tới tầng N trên Databricks.
   Fixture chỉ tồn tại dưới dạng raw-seed + code sinh (chạy ra data thật trên platform), không bao
   giờ tồn tại dưới dạng bản ghi/bảng/file kết quả viết tay.**
4. Ranh giới provenance: chứng cứ chỉ có giá trị trong đúng runtime đã lấy nó. Cấm đưa kết quả
   lấy local (retrieval, số đo, citation, ref) vào prompt, trusted asset, context inference, câu hỏi
   Genie, hay handoff agent chạy trên platform dưới danh nghĩa "platform quan sát".
5. Acceptance mỗi task ghi hai dòng riêng: `local` PASS cái gì / `platform` PASS cái gì. Dòng nào
   trống thì ghi `chưa xác minh` + điều kiện mở lại, không bỏ trống. Từ nay `local` chỉ còn smoke
   test; bằng chứng thật gắn runtime Databricks tương ứng (notebook/job/endpoint nào, run nào).
6. Vi phạm ranh giới là defect phải sửa (sửa code/guide hoặc chạy lại đúng runtime), không phải
   finding để ghi nhận.

## Áp dụng

- Viết task/brief phải nêu rõ bằng chứng đòi hỏi ở runtime nào; review gate đối chiếu đúng nhãn.
- Guide tái tạo giữ verdict riêng từng nhánh (`local` / `CLI-observed` / `platform`) và lệnh mở lại
  từ đúng cổng còn thiếu; số local không bao giờ trình bày như số platform.
