# Quyết định kiến trúc

## [2026-12-01] Ưu tiên LLM được host bên ngoài

**Decision:** Ưu tiên LLM do nhà cung cấp bên ngoài host, với cấu hình model/provider tách khỏi logic agent; chưa chọn provider, model hay đường gọi cụ thể.
**Alternatives considered:** Dùng model do Databricks phục vụ làm đường chạy chính; gọi provider bên ngoài trực tiếp; hoặc gọi qua Databricks Model Serving như mô hình adapter trong repo ecommerce cũ.
**Reason:** Giảm phụ thuộc vào danh sách model và quota inference của Databricks, đồng thời giữ tính linh hoạt để học và so sánh.
**Consequences:** Phải kiểm tra outbound của Free Edition, quyền, secrets, quota và khả năng tool calling/streaming của phương án được chọn; vẫn phụ thuộc vào provider. Databricks Model Serving vẫn là một chủ đề cần học riêng cho chứng chỉ.

## [2026-12-01] Xây baseline single-agent trước multi-agent

**Decision:** Bắt đầu bằng baseline single-agent và bổ sung multi-agent ở milestone sau để có thể so sánh.
**Alternatives considered:** Xây hệ multi-agent ngay từ đầu hoặc chỉ dùng single-agent.
**Reason:** Multi-agent là một domain của Context Engineer, nhưng cần baseline để đánh giá lợi ích, chi phí và ảnh hưởng của việc truyền context thay vì mặc định kiến trúc phức tạp hơn là tốt hơn.
**Consequences:** Phải giữ được kịch bản đánh giá có thể so sánh giữa các cấu hình; số lượng, vai trò và cơ chế orchestration của agents được quyết định sau.
