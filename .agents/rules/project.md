# Quy tắc dự án AI Incident Commander

Áp dụng cho mã nguồn, dữ liệu, triển khai và tài liệu trong dự án này. [Luật thực thi và provenance](execution-evidence.md) là điều kiện bắt buộc; hướng dẫn S01–S08 không tạo ngoại lệ.

## Dễ học, dễ tự thực hành

- Dự án phục vụ ôn chứng chỉ Databricks: ưu tiên mã rõ ràng, tên có nghĩa, luồng xử lý và phụ thuộc dễ theo dõi hơn kỹ thuật cô đọng khó hiểu.
- Với chức năng hoặc thay đổi có ý nghĩa, duy trì tài liệu tương ứng để người học hiểu mục đích, điều kiện tiên quyết, cách tự viết/chạy/triển khai, cách kiểm tra kết quả và các giới hạn liên quan. Không công bố khả năng chưa được kiểm chứng là đã hoạt động.
- Viết comment hoặc docstring khi cần giải thích ý đồ, quyết định, bất biến, trade-off hoặc hành vi Databricks không hiển nhiên. Không lặp lại điều mã đã thể hiện rõ; cập nhật hoặc xóa comment và tài liệu khi hành vi thay đổi.
- Không mặc định dừng task để yêu cầu người dùng thao tác: trợ lý chủ động thực hiện các bước được phép và có thể thực hiện. Chỉ chuyển bước thủ công khi thực sự cần phiên đăng nhập, MFA, quyền hoặc quyết định của người dùng.
- Với mỗi luồng người học cần tái tạo, tài liệu phải ghi đúng điều kiện, thao tác, lệnh và cách xác minh; code và notebook phải có comment/docstring thực chất giải thích ý đồ, thứ tự, invariant, trade-off và bước Databricks không hiển nhiên, giúp người học tự làm lại. Không viết comment hình thức hoặc nhắc lại cú pháp.
- Không ghi secrets, token hay credentials vào mã, tài liệu, ví dụ, log hoặc Git. Hướng dẫn người dùng tự cấp qua cơ chế phù hợp.
- Khi dùng UI để thực hiện hoặc kiểm chứng task, ghi thao tác theo đúng thứ tự và liên kết ảnh/video đã lọc với kết quả đúng runtime theo [luật evidence](execution-evidence.md). Không ghi màn hình login/MFA, secrets, dữ liệu riêng tư hay ground truth.

## Cấu trúc theo hướng sản phẩm

- Phân chia module theo trách nhiệm rõ ràng, ranh giới và giao diện nhất quán; tách logic nghiệp vụ, tích hợp nền tảng, cấu hình và kiểm thử khi phù hợp. Tái sử dụng convention hiện có thay vì tạo nhiều cách làm tương đương.
- Dù dùng Free Edition, xây dựng theo convention của sản phẩm có thể duy trì và triển khai lại; không gom toàn bộ vào một file hoặc viết MVP dùng một lần để cho xong. Tránh trừu tượng hóa thừa và các phụ thuộc không cần thiết.
- Chú ý cấu hình theo môi trường, phân quyền, khả năng quan sát, xử lý lỗi có ý nghĩa và kiểm thử phù hợp với phạm vi thực tế; không giả lập tính năng rồi báo là đã hoạt động.
- Trước mỗi thiết kế hoặc quyết định kiến trúc có ý nghĩa, tra cứu tài liệu Databricks chính thức hiện hành để hiểu cách nền tảng giải quyết bài toán, API được khuyến nghị và giới hạn áp dụng; dẫn nguồn, phân biệt tài liệu công bố với điều đã kiểm chứng trên workspace. Đối chiếu tính sẵn có, Free Edition, chi phí, bảo mật và mục tiêu ôn chứng chỉ trước khi chọn.
- Ưu tiên giữ interface, integration và best practice chính thức của Databricks/MLflow khi phù hợp và dùng được; có thể tùy biến core cho nghiệp vụ, học tập hoặc invariant riêng. Khi không áp dụng một khuyến nghị, ghi lý do và trade-off, không tuyên bố tương thích khi chưa kiểm chứng. Không mặc định một API hoặc công cụ cụ thể luôn là lựa chọn mới nhất.

## Unity Catalog và medallion

- Catalog dự án là `ai_incident_commander`. Ba schema medallion là `bronze_layer`, `silver_layer` và `gold_layer`; dùng đúng tên và định danh đầy đủ `ai_incident_commander.<schema>.<object>` cho các đối tượng dữ liệu dự án khi cần.
- Bronze lưu dữ liệu đầu vào/raw có thể truy nguyên; Silver chuẩn hóa và kiểm tra chất lượng; Gold phục vụ dữ liệu đã được chuẩn bị theo nhu cầu sử dụng. Bảo toàn lineage và xác định rõ trách nhiệm từng lớp.
- Không mặc định ghi dữ liệu dự án vào `default` hay tự tạo catalog/schema thay thế. Kiểm tra quyền và sự tồn tại của tài nguyên trước khi ghi; nếu thiếu quyền hoặc tài nguyên, báo blocker thay vì âm thầm đổi namespace.
- Các nguồn tham chiếu ngoài catalog dự án chỉ được đọc hoặc sử dụng theo phạm vi được phép; không sửa, xóa hay ghi đè tài nguyên của dự án khác. Không đưa ground truth của bộ đánh giá vào corpus hoặc context mà agent được phép truy cập.
- Lưu dữ liệu dự án trong Unity Catalog (bảng/Volume), Lakebase hoặc Workspace được duyệt; không lưu hoặc nạp dữ liệu từ `data/` local. Git chỉ theo dõi mã/seed generator, config/tài liệu an toàn và input smoke synthetic inline tối thiểu; không track dataset, case document, rubric, kết quả hay secrets. `.gitignore` không xóa dữ liệu đã có trong lịch sử Git.

## Thực thi pipeline trên Databricks

- Sinh raw synthetic trên compute Databricks và ghi vào Unity Catalog Volume; biến đổi bằng notebook/job, bảo toàn Bronze → Silver → Gold/corpus và lineage. Không upload fixture từ local hay dựng dữ liệu giữa pipeline.
- Chạy source/notebook và các bộ kiểm nghiệp vụ từ Databricks Git folder; `requirements.txt` và `project_src_path` phải trỏ cùng checkout đã pin. Bằng chứng SQL Warehouse chỉ xác nhận phép chạy SQL đó, không chứng minh notebook đã chạy.
- Trước khi chạy, làm theo [runbook Git folder](../../docs/git-sync-runbook.md) để đối chiếu branch, SHA và trạng thái ở local → GitHub → Databricks Git folder. Không force hay ghi đè thay đổi chưa bảo toàn. Thiếu entrypoint đúng SHA hoặc thiếu runtime/quyền thì ghi blocker; không dùng upload rời hay chạy local để đi vòng.
