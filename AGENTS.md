# AGENTS.md — AI Incident Commander on Databricks

Lab SRE dữ liệu giả lập trên Databricks Free Edition (ôn chứng chỉ Genie/Context Engineer Associate).
Kế hoạch: `docs/PLAN.md` · Bối cảnh: `docs/PROJECT_CONTEXT.md` · Quy tắc: `.agents/rules/`.

## Luật sắt: Databricks là nơi lưu dữ liệu, chạy hệ thống và nghiệm thu

1. **Dữ liệu dự án ở Databricks, không ở máy dev hay Git.** Chỉ sinh raw synthetic trên compute Databricks; tạo Bronze/Silver/Gold, corpus, chat, checkpoint và trace theo luồng thật. Cấm sinh/stage/upload fixture từ máy dev hoặc chèn dữ liệu dẫn xuất để bỏ bước.
2. **Chạy source và notebook từ Databricks Git folder đã đối chiếu SHA.** Áp dụng cả generator, probe nghiệp vụ, harness, verify và scorer. Local chỉ soạn code, smoke với input inline tối thiểu, audit không chạm data và điều khiển/quan sát bằng Databricks CLI hoặc browser. Không dùng notebook/script upload rời, kể cả trong `artifacts/`, làm đường chạy.
3. **Tính năng chỉ đạt với evidence `platform` từ đúng runtime.** `local` chỉ chứng minh logic; `CLI-observed` chỉ chứng minh state/readback. Acceptance ghi riêng từng nhãn đã dùng, tối thiểu `local` và `platform`; nếu thiếu ghi `chưa xác minh` và điều kiện mở lại. Bằng chứng UI ghi theo thứ tự thao tác, gắn với kết quả chạy thật. Không đưa output local vào prompt, trusted asset, Genie hay handoff.

Các luật này áp dụng cho mọi sprint. Đọc [luật thực thi và evidence](.agents/rules/execution-evidence.md) trước khi chạy hoặc nhận định “đã hoạt động”. Chỉ dẫn trái luật trong guide/kế hoạch/hồ sơ cũ **không còn hiệu lực**; không chạy lại lệnh cũ hoặc dùng chúng thay bằng chứng mới.

## Quy ước làm việc

- Đọc `.agents/rules/project.md` (convention sản phẩm, medallion, notebook-first) trước mọi thay đổi.
- Quyết định kiến trúc đã chốt: `.agents/memory/decisions.md` — không đảo ngược khi chưa có chỉ đạo mới.
- Không secret/token/credential trong mã, tài liệu, log, Git. `data/` bị ignore chỉ để tránh track di sản local; không phải nơi lưu hay nạp dữ liệu vận hành.
