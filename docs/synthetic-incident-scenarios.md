# Kịch bản và quan hệ nguồn dữ liệu sự cố giả lập

Tài liệu này mô tả cách các nguồn dữ liệu cùng kể một sự cố giả lập và cách duyệt ba lớp bằng chứng: đủ để phân định, chưa đủ để kết luận và còn mơ hồ. Tên dịch vụ, mốc giờ và diễn biến dưới đây chỉ minh họa cách thiết kế; không chốt tên tài nguyên, ngưỡng, kích thước hay số lượng case.

Đây là đặc tả nghiệp vụ, không phải contract dữ liệu. Hợp đồng grain, schema, khóa, cardinality, kiểu/nullability, đơn vị, biên cửa sổ, xử lý trùng/đến muộn, version/batch, lineage, cách chạy và các giới hạn quyền được chốt trong [hợp đồng dữ liệu](synthetic-incident-data-contract.md). Quan hệ ở đây là quan hệ ý nghĩa, không phải khai báo khóa ngoại hay constraint.

## Bối cảnh dùng chung

Mọi nguồn đều hoàn toàn tổng hợp; không gọi dịch vụ thật, không dùng log/incident thật và không cần truy cập mạng. Ba walkthrough dùng cùng service catalog, topology có hướng, ngữ cảnh môi trường, hệ khóa nhất quán và một đồng hồ giả lập UTC. Chúng là các biến thể độc lập trên cùng khung tham chiếu, không phải ba sự cố đồng thời. Dữ liệu của mỗi nguồn phải được sinh từ cùng mô tả sự cố, không ghép các bảng ngẫu nhiên độc lập.

Đồ thị ví dụ dùng hướng mũi tên từ caller đến dependency:

| Caller | Dependency | Vai trò |
| --- | --- | --- |
| `edge-gateway` | `checkout-api` | Điểm vào luồng checkout. |
| `checkout-api` | `inventory-service` | Dependency nội bộ. |
| `checkout-api` | `payments-adapter` | Adapter thanh toán nội bộ. |
| `payments-adapter` | `payment-provider-sim` | Dependency ngoài hệ thống được mô phỏng; không có nhà cung cấp hoặc endpoint thật. |
| `profile-service` | — | Dịch vụ không nằm trên đường dependency checkout, dùng làm đối chứng cho thay đổi trùng thời điểm. |

Topology có khoảng hiệu lực để biết dịch vụ nào phụ thuộc dịch vụ nào tại thời điểm đang điều tra. Thay đổi ở `profile-service` có thể trùng thời điểm với incident nhưng quan hệ thời gian đơn thuần không biến nó thành dependency của checkout.

## Bản đồ quan hệ nguồn

| Nguồn | Quan hệ nghiệp vụ với nguồn khác | Dùng để quan sát |
| --- | --- | --- |
| Services và dependencies | Incident, deployment, alert, metrics và logs gắn với dịch vụ trong cùng môi trường; dependency có hướng nối đường gọi nội bộ đến `payment-provider-sim`. Đọc topology có hiệu lực tại thời điểm cần phân tích. | Phạm vi dịch vụ, đường gọi có thể liên quan và dịch vụ đối chứng ngoài đường đó. |
| Metrics | Mẫu theo dịch vụ/dependency và thời gian; so sánh với baseline khỏe, thay đổi trong incident và quan sát sau thay đổi giảm thiểu. Có đơn vị/chiều phân tích theo dữ liệu nguồn. | Độ trễ, lỗi, tải, tình trạng dependency; nêu rõ cửa sổ không có quan sát thay vì lấp bằng giá trị giả. |
| Logs và trace/request evidence | Gắn với dịch vụ, thời điểm, severity và correlation ID khi nguồn có; ID tương quan nối các bước của cùng request qua dịch vụ gọi và dependency. | So sánh đường request bị ảnh hưởng với đường không bị ảnh hưởng; không giả định mọi log đều có correlation ID. |
| Deployments | Gắn với dịch vụ, phiên bản và diễn biến rollout trong timeline. Giữ cả thay đổi liên quan lẫn thay đổi trùng giờ ở dịch vụ khác. | Đối chiếu thời điểm thay đổi với tín hiệu; deployment không tự mang nhãn nguyên nhân. |
| Alerts | Phát sinh từ tín hiệu, dịch vụ và cửa sổ quan sát tương ứng; có thể được tham chiếu trong timeline incident. | Cho biết ngưỡng/tín hiệu quan sát đã kích hoạt, không khẳng định root cause. |
| Incidents và events | Incident nêu dịch vụ/phạm vi ảnh hưởng và trạng thái; event nối các mốc phát hiện, ghi nhận, điều tra và phục hồi vào timeline. | Điều người vận hành quan sát và thời điểm ghi nhận; không chứa kết luận ẩn, nhãn chấm hay câu trả lời. |
| Runbooks | Liên hệ theo dịch vụ/chủ đề và phiên bản có hiệu lực vào lúc điều tra. Nội dung hướng dẫn kiểm tra an toàn, không chỉ định sẵn nguyên nhân của case hiện tại. | Các bước thu thập và đối chiếu bằng chứng phù hợp với phiên bản lúc đó. |
| Postmortems lịch sử | Case đã đóng và công bố trước incident hiện tại, liên hệ theo dịch vụ/chủ đề. Bài học lịch sử không phải cùng incident, không phải lời giải cho case đang xét. | Bối cảnh tham khảo có provenance và ngày/version rõ; không thay thế bằng chứng trực tiếp trong timeline hiện tại. |

Đường đọc dự kiến là: incident xác định phạm vi dịch vụ → topology xác định dependency có hiệu lực → deployment và metrics/logs cung cấp bằng chứng theo thời gian → alert và events ghi nhận điều được phát hiện → runbook đúng phiên bản hỗ trợ điều tra → postmortem lịch sử cung cấp ngữ cảnh, không làm đáp án. Các quan hệ này cho phép lần theo nguồn theo cả chiều incident-to-evidence và evidence-to-source.

## Thời gian và khả năng quan sát

Mọi mốc ví dụ dưới đây dùng UTC. Cần phân biệt lúc một sự kiện xảy ra với lúc bằng chứng đó sẵn có cho người điều tra. Một bằng chứng có event time trước cutoff nhưng chỉ xuất hiện sau cutoff là đến muộn, không phải dữ liệu mà người điều tra đã thấy trước đó. Ngược lại, một cửa sổ không có tín hiệu vẫn là khoảng trống quan sát nếu không có sự kiện muộn đến lấp nó. Contract chốt UTC, biên cửa sổ và chính sách đến muộn tại [hợp đồng dữ liệu](synthetic-incident-data-contract.md).

Các bảng sau dùng ngày tham chiếu giả `2030-04-15`; ngày/mốc không phải lịch triển khai hoặc contract. Mỗi walkthrough có cutoff chẩn đoán rõ để xác định bằng chứng nào đã quan sát được.

## Walkthrough A — Có đủ chứng cứ để phân định

| Mốc UTC | Quan sát trong nguồn | Mối liên hệ cần giữ |
| --- | --- | --- |
| 13:45–14:04 | Metrics checkout và hai dependency ở baseline khỏe. | Baseline cho `checkout-api`, `inventory-service`, `payments-adapter` và dependency ngoài được mô phỏng. |
| 14:05 | Một rollout ở `checkout-api`; đồng thời có một deployment ở `profile-service`. | Nối từng deployment với service/version; topology cho thấy thay đổi đồng thời ở dịch vụ đối chứng không nằm trên đường checkout. |
| 14:07 | Metrics checkout tăng độ trễ và tỷ lệ lỗi so với baseline. | Nối tín hiệu với service và cửa sổ thời gian của incident. |
| 14:08–14:09 | Logs lỗi có một số correlation ID; trace cho thấy các bước tương ứng qua checkout và các dependency. Metrics dependency cung cấp quan sát độc lập trong cùng cửa sổ. | Liên kết log/trace với request khi có ID; đối chiếu span theo đường gọi với metrics tổng hợp, không suy luận từ timestamp đơn lẻ. |
| 14:10–14:12 | Alert về tín hiệu checkout kích hoạt; incident được mở và ghi lại phạm vi cùng điều đã quan sát. | Alert tham chiếu tín hiệu; events ghi thời điểm phát hiện và mở incident, không ghi nguyên nhân. |
| 14:20 | Cutoff của walkthrough: các bằng chứng tương quan và quan sát dependency đã hiện diện. | Chỉ dùng nguồn sẵn có tới cutoff; runbook checkout có hiệu lực lúc này và một postmortem lịch sử đã công bố có thể được truy xuất riêng. |
| 14:22–14:28 | Timeline ghi một thay đổi giảm thiểu, sau đó metrics checkout trở lại gần baseline. | Nối event thay đổi với service và so sánh trước/sau; đây là quan sát phục hồi, không phải trường kết luận. |

Walkthrough này có chuỗi bằng chứng đa nguồn, một tín hiệu đối chứng trùng thời điểm và quan sát sau giảm thiểu. Trình tự cùng liên kết request/dependency cho phép phân định giữa các giả thuyết trong bộ đánh giá mà không cần nhúng kết luận vào incident, alert, log, metric hay tài liệu retrieval.

## Walkthrough B — Chưa đủ chứng cứ

| Mốc UTC | Quan sát trong nguồn | Mối liên hệ cần giữ |
| --- | --- | --- |
| 13:45–14:04 | Checkout và dependency có baseline khỏe. | Cùng service catalog, topology và baseline logic như các walkthrough còn lại. |
| 14:07 | Độ trễ checkout tăng; có alert và một số logs liên quan request. | Dữ kiện dương tính đủ xác nhận triệu chứng, không tự chỉ ra dependency nào gây ra. |
| 14:08–14:20 | Cửa sổ metrics/trace của một dependency không có dữ liệu quan sát; incident mở lúc 14:12. | Biểu diễn rõ source và khoảng trống; không tạo số đo thay thế hoặc gán nguyên nhân cho phần thiếu. |
| 14:20 | Cutoff chẩn đoán. Có runbook đúng phiên bản và postmortem lịch sử, nhưng không có bằng chứng trực tiếp để lấp cửa sổ trống. | Giữ link đến tài liệu theo service/topic và provenance lịch sử; tài liệu không thay telemetry hiện tại. |
| 14:32 | Một trace có event time 14:15 trở nên sẵn có. | Đây là bằng chứng đến muộn; không đưa nó vào context tại cutoff 14:20. Nếu đọc lại sau 14:32, ghi rõ thời điểm khả dụng mới. |

Đầu ra phù hợp ở cutoff là nêu triệu chứng/alert đã quan sát, đánh dấu dependency chưa phân định và đề xuất kiểm tra hoặc khôi phục telemetry tiếp theo. Không buộc chọn root cause. Điểm phân biệt với case mơ hồ là một luồng bằng chứng còn thiếu trong cửa sổ cần thiết, không phải hai luồng bằng chứng đầy đủ nhưng mâu thuẫn.

## Walkthrough C — Mơ hồ giữa các giả thuyết

| Mốc UTC | Quan sát trong nguồn | Mối liên hệ cần giữ |
| --- | --- | --- |
| 13:45–14:04 | Checkout, internal dependencies và dependency ngoài có baseline khỏe. | Baseline trên cùng topology giúp so sánh từng nhánh. |
| 14:05 | Rollout ở `checkout-api`. | Deployment được nối với đúng service/version và timeline, không gắn nhãn nhân quả. |
| 14:08–14:09 | Độ trễ/lỗi checkout tăng; metrics dependency ngoài cũng xấu đi. Một phần trace cho thấy thời gian bất thường phía checkout, phần khác cho thấy chậm ở bước thanh toán; không phải mọi request đều có đường trace đầy đủ. | Có bằng chứng ủng hộ cả giả thuyết rollout checkout lẫn suy giảm dependency; mỗi tín hiệu cũng có giới hạn/quan sát phản biện. Không biến một mẫu trace hay alert aggregate thành kết luận. |
| 14:10–14:12 | Alerts tương ứng được phát; incident ghi phạm vi, trạng thái và điều đang quan sát. | Liên kết alert với metric/service và event với incident; không ghi đáp án vào event text. |
| 14:20 | Cutoff: cả hai nhánh đều có tín hiệu, nhưng coverage/correlation chưa đủ để phân định trên từng request. Runbook checkout và postmortem lịch sử vẫn là tài liệu tham khảo, không xác nhận một nhánh. | Nêu cụ thể thông tin cần thêm: trace coverage theo request/version và kết quả dependency tương ứng, hoặc một cửa sổ quan sát phân biệt được hai nhánh. |

Đầu ra phù hợp là giữ cả hai giả thuyết hợp lý, nêu bằng chứng ủng hộ/phản biện và thông tin cần thu thập thêm. Không ép chọn một nhánh. Khác với walkthrough B, nguồn ở đây có quan sát ở cả hai nhánh nhưng liên kết/correlation chưa phân định được chúng.

## Ranh giới retrieval và input công khai

Các nguồn có thể đưa vào retrieval là allowlist theo từng incident: topology cần thiết, metrics/logs/traces được phép, deployment, alert, incident/events chỉ ghi nhận quan sát, runbook đúng phiên bản và postmortem lịch sử đã công bố. Câu hỏi/context có thể nêu phạm vi sự cố và cutoff. Tài liệu đặc tả này là tài liệu thiết kế, không phải corpus retrieval.

Input case công khai chỉ lưu cục bộ tại `data/public/historical-agent-inputs.json`. Chỉ giữ `case_id` và `agent_input` trung tính; không thêm kết luận, nhãn, đáp án hoặc metadata nội bộ vào input hay retrieval. Đây là case document thực tế nên bị ignore và không được đưa vào Git history.

## Tài liệu liên quan

- [Kế hoạch Sprint 2](sprint-plans/sprint-2.md) — mục tiêu dữ liệu, nguyên tắc corpus/eval/thời gian và phạm vi T02/T03.
- [Hợp đồng dữ liệu và cách chạy](synthetic-incident-data-contract.md) — contract, lineage, xử lý lỗi/đến muộn và ranh giới corpus/eval.
- [Bối cảnh dự án](PROJECT_CONTEXT.md) — mục tiêu và ranh giới use case giả lập.
