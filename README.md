# AI Incident Commander on Databricks

Bài lab SRE dùng dữ liệu hoàn toàn giả lập trên **Databricks Free Edition** để thực hành và ôn tập **Databricks Certified Generative AI Engineer Associate** và **Databricks Certified Context Engineer Associate**.

- Kế hoạch tổng thể: [docs/PLAN.md](docs/PLAN.md)
- Bối cảnh và ranh giới dự án: [docs/PROJECT_CONTEXT.md](docs/PROJECT_CONTEXT.md)
- Kế hoạch Sprint 1: [docs/sprint-plans/sprint-1.md](docs/sprint-plans/sprint-1.md)
- Quyết định kiến trúc: [.agents/memory/decisions.md](.agents/memory/decisions.md)

## Điều kiện tiên quyết (Local)

- **Git** đã kết nối remote GitHub (`origin`) và **Databricks Git folder** (nếu làm việc trên workspace).
- **Databricks CLI** (đã xác minh với `v1.28.0`) đã đăng nhập vào workspace Free Edition đích.
- Không lưu API key, token, mật khẩu hay file `.env` thật vào Git.

## Chuẩn bị và kiểm tra kết nối local

1. Xác thực Databricks CLI qua trình duyệt/OAuth bằng profile riêng của dự án (ví dụ `AI-Incident-Commander`, không in hoặc chia sẻ token/credentials):

   ```powershell
   databricks auth login --host https://dbc-5d26f2a2-84ca.cloud.databricks.com --profile AI-Incident-Commander
   ```

2. Kiểm tra profile hợp lệ và xác nhận định danh/workspace không nhạy cảm:

   ```powershell
   databricks auth profiles
   databricks current-user me --output json
   ```

3. Kiểm tra quy tắc ignore trước khi commit để bảo đảm `.env`, credentials và file tạm không bị Git theo dõi:

   ```powershell
   git status
   ```

## Ghi chú phạm vi

- Kết quả xác thực từ máy local không thay thế cho bằng chứng chạy từ runtime đích trên Databricks (ví dụ Databricks Apps hoặc Serverless Notebook/Job).
- Chi tiết trạng thái khả thi và các giới hạn quan sát được trên workspace Free Edition được cập nhật tại [docs/sprint-plans/sprint-1.md](docs/sprint-plans/sprint-1.md).
