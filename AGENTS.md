# AGENTS.md — AI Incident Commander on Databricks

Lab SRE dữ liệu giả lập trên Databricks Free Edition (ôn chứng chỉ Genie/Context Engineer Associate).
Kế hoạch: `docs/PLAN.md` · Bối cảnh: `docs/PROJECT_CONTEXT.md` · Quy tắc: `.agents/rules/`.

## Luật sắt: runtime thực thi và provenance chứng cứ

- Ba nhãn evidence bắt buộc: `local` (chỉ chứng minh logic/hợp đồng) · `CLI-observed`
  (chỉ chứng minh state cloud tồn tại) · `platform` (mới chứng minh tính năng).
- **Tính năng cuối chỉ xong khi có bằng chứng `platform`.** KHÔNG data local, KHÔNG chạy local
  sinh evidence: mọi data nằm trên Databricks, mọi code thực thi chính chạy trên compute;
  local chỉ smoke test script. Chi tiết: `.agents/rules/execution-evidence.md`.
- **Chứng cứ chỉ có giá trị trong đúng runtime đã lấy nó.** Cấm đưa kết quả local vào prompt,
  trusted asset, Genie, hay handoff agent trên platform dưới danh nghĩa "platform quan sát".
- Acceptance ghi hai dòng riêng: `local` PASS gì / `platform` PASS gì; trống thì `chưa xác minh`.
- Chi tiết đầy đủ: `.agents/rules/execution-evidence.md` (đọc trước khi nhận định "đã hoạt động").

## Quy ước làm việc

- Đọc `.agents/rules/project.md` (convention sản phẩm, medallion, notebook-first) trước mọi thay đổi.
- Quyết định kiến trúc đã chốt: `.agents/memory/decisions.md` — không đảo ngược khi chưa có chỉ đạo mới.
- Không secret/token/credential trong mã, tài liệu, log, Git. Dữ liệu thật chỉ ở `data/` (ignored).
