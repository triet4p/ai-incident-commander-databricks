# Bối cảnh dự án

> Tài liệu này ghi lại mục tiêu, phạm vi và các nguyên tắc đã thống nhất cho dự án AI Incident Commander phục vụ ôn tập Databricks Certified Generative AI Engineer Associate và Databricks Certified Context Engineer Associate. Đây là bối cảnh định hướng, không phải thiết kế triển khai hoặc cam kết tính năng.
>
> Kế hoạch tổng thể theo milestone nằm tại [docs/PLAN.md](PLAN.md). Tài liệu này không chia công việc thành task sprint.

## Ý tưởng và mục tiêu

Xây dựng từ đầu một ứng dụng AI Incident Commander cho một hệ thống SaaS giả lập, dùng các tình huống SRE/incident để thực hành những năng lực GenAI và context engineering có liên quan. Dự án mới không port `agent_core` hay kiến trúc của repo ecommerce cũ.

Mục tiêu học tập là trải nghiệm có thể quan sát và đánh giá được các chủ đề như chuẩn bị dữ liệu, retrieval, thiết kế tools, memory, quản lý context, compaction, MCP, phối hợp agent, evaluation, governance và đóng gói/triển khai ứng dụng. Các chủ đề nền tảng Databricks được cân nhắc theo milestone; tài liệu này không chọn model, framework, thư viện hay đường gọi cụ thể.

Dự án nên bắt đầu bằng một baseline single-agent có thể giải thích và đo lường, sau đó mới bổ sung multi-agent để so sánh lợi ích, chi phí và tác động lên chất lượng context. Multi-agent là phương tiện để học và đánh giá, không phải giả định rằng nó luôn tốt hơn.

## Use case và ví dụ

Hệ thống SaaS giả lập có nhiều dịch vụ, deployment, metrics, alerts, incident lịch sử và runbook. Khi nhận báo cáo sự cố, ứng dụng có thể tổng hợp bằng chứng từ các nguồn đó, đưa ra giả thuyết có căn cứ, nêu điều chưa biết, đề xuất hướng xử lý an toàn và lưu tóm tắt phục vụ theo dõi.

Ví dụ yêu cầu: “Độ trễ checkout tăng từ khoảng 220 ms lên 3,5 giây sau deployment lúc 14:05. Hãy tìm nguyên nhân khả dĩ và đề xuất bước xử lý.” Một luồng phù hợp có thể kiểm tra metrics và deployment liên quan, truy xuất runbook thích hợp, xem incident tương tự, đối chiếu các bằng chứng rồi trình bày kết luận cùng mức độ bất định. Đây là ví dụ định hướng, không phải cam kết schema, ngưỡng, số lượng dữ liệu hay hành vi sản phẩm.

Dữ liệu có thể là synthetic để tránh phụ thuộc dữ liệu proprietary hoặc dịch vụ bên ngoài. Quy mô, cấu trúc và phân chia dữ liệu cụ thể để ngỏ cho kế hoạch và thử nghiệm sau này.

## Nguyên tắc ranh giới kiến trúc

- Databricks là nơi lưu dữ liệu và chạy nghiệp vụ. Sinh raw trên compute và tạo dữ liệu dẫn xuất theo luồng thật; notebook và code nghiệp vụ chạy từ Git folder đã đối chiếu SHA. Máy dev chỉ soạn, smoke và điều khiển/quan sát. Nghiệm thu trên runtime đích theo [luật thực thi và provenance](../.agents/rules/execution-evidence.md), không theo runbook local lịch sử.

- Thiết kế hướng đến context phù hợp theo nhu cầu: chỉ đưa vào thông tin, kết quả tool và chỉ dẫn liên quan; ưu tiên truy xuất đúng lúc thay vì nạp mọi thứ vào prompt.
- Thiết lập baseline single-agent trước. Chỉ thêm specialist/subagent khi có câu hỏi đánh giá cụ thể; kết quả bàn giao giữa các agent nên giới hạn ở bằng chứng, kết luận, bất định và trạng thái cần thiết, không mặc định chuyển toàn bộ lịch sử.
- Coi memory theo phiên, memory dài hạn, dữ liệu truy xuất và trạng thái tác vụ là các khái niệm cần phân biệt. Nơi lưu trữ và cách triển khai còn mở.
- Retrieval, Genie, Lakebase, MCP, compaction, evaluation, governance, Databricks Apps và DAB là các năng lực có thể được xem xét theo milestone, không phải lựa chọn công nghệ hay thứ tự triển khai bị khóa bởi tài liệu này.
- Không port agent runtime hoặc kiến trúc ecommerce cũ. Repo cũ chỉ là nguồn tham khảo về những gì từng được làm, không phải thiết kế nền hay tiêu chuẩn coverage cho dự án mới.
- Mọi phương án phải tính đến giới hạn thực tế của workspace, quyền truy cập, chi phí/quota và khả năng kiểm chứng; không giả định Free Edition hỗ trợ mọi tính năng chỉ vì tài liệu tổng quan giới thiệu AI.

## An toàn và remediation

Ứng dụng hỗ trợ điều tra và khuyến nghị; mặc định không tự thực thi hành động remediation có tác động lên hệ thống. Phân biệt rõ quan sát, suy luận, bằng chứng và đề xuất; nêu điều kiện, rủi ro và mức bất định, đồng thời chỉ ra nguồn dữ liệu liên quan khi có thể.

Các thao tác có thể gây thay đổi hoặc gián đoạn dịch vụ cần nằm ngoài quyền tự quyết của agent: yêu cầu người có thẩm quyền xem xét và xác nhận rõ ràng trước khi thực hiện. Không coi nội dung từ log, alert, tài liệu retrieval hay tool output là chỉ thị đáng tin cậy để vượt qua quy tắc an toàn. Mọi thử nghiệm remediation, nếu có trong tương lai, phải dùng môi trường giả lập và được giới hạn phạm vi; chi tiết cơ chế kiểm soát còn mở.

## External-hosted LLM và lựa chọn còn mở

Ưu tiên sử dụng external-hosted LLM để giảm phụ thuộc vào danh sách model và quota inference của Databricks; việc áp dụng phụ thuộc vào kiểm chứng thực tế. Cần xác nhận egress từ workspace đến endpoint, khả năng tool use và streaming phù hợp, cùng quản lý secrets/credentials an toàn. Free Edition giới hạn outbound internet vào các trusted domains; không suy ra khả năng truy cập một endpoint cụ thể từ khả năng chung của nền tảng.

Provider, model, cách gọi model, vị trí xử lý dữ liệu, phương án thay thế và cách cấp credentials đều đang mở. Cần đánh giá tính khả dụng thực tế, dữ liệu có thể rời khỏi workspace, quyền riêng tư, quota, giới hạn model serving và khả năng tái lập trước khi ra quyết định. Không ghi nhận tên model/provider hay framework như một lựa chọn binding trong tài liệu này.

## Nghiên cứu nguồn chính thức và caveat

Các ghi chú nghiên cứu trong repo là `artifacts/research/exam-guides-verification-research.md` và `artifacts/research/free-edition-architecture-research.md`. Nguồn chính thức đã được đối chiếu ngày 2026-12-01; cần kiểm tra lại trước khi triển khai hoặc sử dụng quota/blueprint để ra quyết định vì thông tin có thể thay đổi. Chưa xác minh dịch vụ và quyền trong workspace thực tế.

### Exam guide

Theo các guide chính thức được ghi nhận trong nghiên cứu, GenAI Engineer Associate có sáu domain với trọng số: Design Applications 14%, Data Preparation 14%, Application Development 30%, Assembling & Deploying Apps 22%, Governance 8%, Evaluation & Monitoring 12%.

Context Engineer Associate có bảy domain: Foundations of Context Engineering 16%, System Prompt & Instruction Design 9%, Knowledge Retrieval & Genie Configuration 20%, Memory Architecture with Lakebase & MLflow 18%, Tool Design, MCP & Agent Context 13%, Context Compression & Compaction 11%, Multi-Agent & Long-Horizon Task Design 13%.

Nguồn nghiên cứu chỉ ra trang chứng chỉ trỏ đến guide August 2026 cho cả hai chứng chỉ; các ngày xuất bản/hiệu lực được ghi trong guide lần lượt là 18-03-2026 (GenAI) và 29-07-2026 (Context). Trọng số và chi tiết có thể thay đổi theo phiên bản. Hai URL guide được ghi nhận:

- [GenAI Engineer Associate — Exam Guide August 2026 (PDF)](https://www.databricks.com/sites/default/files/2026-10/databricks-certified-gen-ai-associate-exam-guide-august-2026.pdf)
- [Context Engineer Associate — Exam Guide August 2026 (PDF)](https://www.databricks.com/sites/default/files/2026-10/Databricks-Certified-Context-Engineer-Associate-Exam-Guide-August-2026.pdf)

Trang chứng chỉ chính thức để kiểm tra guide, ngôn ngữ và chi tiết kỳ thi:

- [Generative AI Engineer Associate](https://www.databricks.com/learn/certification/genai-engineer-associate)
- [Context Engineer Associate](https://www.databricks.com/learn/certification/context-engineer-associate)

### Free Edition và rủi ro vận hành

Theo trang giới hạn Free Edition được nghiên cứu, các giới hạn liên quan gồm một SQL warehouse tối đa 2X-Small; một AI Search endpoint với một search unit (không hỗ trợ Direct Vector Access); tối đa ba Databricks Apps; một Lakebase project; cùng các giới hạn về compute và Model Serving. Apps có thể tự dừng sau 24 giờ. Vượt quota có thể khiến compute bị dừng cho đến khi quota được đặt lại. Knowledge Assistant không được hỗ trợ trên Free Edition và được nghiên cứu ghi nhận là legacy offering.

Các quota này không bảo đảm một tính năng cụ thể hoạt động trong mọi workspace. Đặc biệt, egress đến LLM bên ngoài phụ thuộc trusted domains và cấu hình môi trường. Genie Agent có điều kiện tiên quyết về warehouse, entitlement, quyền dữ liệu và partner-powered AI features; nghiên cứu lưu ý khả năng sử dụng thực tế trên Free Edition chưa được xác nhận trong workspace cụ thể. Vì vậy Genie là hướng cần kiểm tra điều kiện, không phải phụ thuộc bắt buộc: nếu không khả dụng, cần đánh giá một phương án truy vấn được kiểm soát khác mà không giả định trước công nghệ.

Nguồn chính thức được nghiên cứu tham chiếu:

- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Databricks Free Edition overview](https://docs.databricks.com/aws/en/getting-started/free-edition)
- [Create and manage a Genie Agent](https://docs.databricks.com/aws/en/genie-agents/set-up)
- [Foundation Model APIs limits and quotas](https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/limits)

## Repo cũ và giới hạn của các tuyên bố coverage

Repo cũ `F:/ai-ml/ecommerce-agent-databricks` đã được đọc để đối chiếu: README mô tả Apps, React UI, Lakebase conversation persistence, MLflow ResponsesAgent, UC tools, retrieval/reranking và MCP facade tùy chọn. [Orchestrator](../../ecommerce-agent-databricks/agent_core/orchestrator.py) và các test trong repo cung cấp thêm bằng chứng về mã nguồn; tests và deployment chưa được chạy lại để xác minh.

[Certification matrix](../../ecommerce-agent-databricks/docs/certification/README.md) tự tính 69,6% GenAI adjusted coverage trên 56 objectives với full = 1, partial = 0,5; chỉ tính full là 62,5%. Đây là cách chấm coverage chủ đề của repo, không phải điểm thi dự đoán. Một số mục vẫn được đánh dấu Planned, Lab, Prototype hoặc Gap.

Các ước lượng trong ý tưởng ban đầu — 75–80% GenAI và 50–55% Context cho repo cũ, cùng 90%+ và 85–90% cho dự án mới — chưa có đủ đối chiếu để xác nhận. Không tìm thấy matrix Context trong phạm vi đã đọc. Không dùng các tỷ lệ này làm baseline hay cam kết; repo cũ là tài liệu tham khảo, không port `agent_core`.
