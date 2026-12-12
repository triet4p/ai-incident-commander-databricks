# Kế hoạch tổng thể — AI Incident Commander

## Mục tiêu và phạm vi

AI Incident Commander là bài lab SRE dùng dữ liệu hoàn toàn giả lập để ôn **Databricks Certified Generative AI Engineer Associate** và **Databricks Certified Context Engineer Associate**. Demo xuyên suốt: nhận một cảnh báo, đối chiếu metrics/logs, lịch sử triển khai và runbook, rồi trả về timeline, giả thuyết, chứng cứ, điểm chưa chắc chắn và đề xuất xử lý. Agent chỉ đọc nguồn chẩn đoán và đề xuất; không thực thi thay đổi hạ tầng thật.

Trọng tâm không phải thêm nhiều tính năng mà là kiểm chứng **context nào cần có, lấy từ đâu, đưa vào lúc nào và giữ lại bao lâu**. Xây mới, không port `agent_core` từ dự án ecommerce. Giữ single-agent làm đường chuẩn, tích lũy bằng chứng qua Genie, memory, compaction và MCP, rồi so sánh với multi-agent trên cùng bài toán. Xem [Bối cảnh dự án](PROJECT_CONTEXT.md) để biết các giả định và ranh giới đã thống nhất; file này là nguồn chính cho thứ tự, trạng thái và tiêu chí hoàn thành của các milestone.

**Databricks Free Edition là môi trường lab mục tiêu, không phải bảo đảm mọi tính năng đều chạy.** Ưu tiên LLM host bên ngoài có điều kiện: đường gọi phải hoạt động từ môi trường dự kiến, hỗ trợ tool use cần thiết và dùng được secrets đúng quyền. Chưa chốt model, nhà cung cấp, đường gọi, công cụ triển khai cụ thể ngoài các khả năng Databricks/MCP cần khảo sát, hay framework. Không cam kết lịch, quy mô dữ liệu hoặc benchmark, ngưỡng chất lượng hay tỷ lệ bao phủ đề thi.

## Trạng thái và thứ tự

**Đã đóng S01 (theo phạm vi điều chỉnh được người dùng duyệt 2026-12-01), S02, S03, S04 (snapshot `3afc2878`; bằng chứng `artifacts/sprint-4/`; [kế hoạch](sprint-plans/sprint-4.md)) và S05 (đóng 2026-12-11: live Gold 36/36, holdout 8/15, freeze `cc407677`; [kế hoạch](sprint-plans/sprint-5.md), guide `sprint-5-reproduction.md`); các sprint cũ dời số +1.** Mỗi sprint là một milestone có demo và tiêu chí hoàn thành, không phải khung ngày giờ. `[ ]` = chưa bắt đầu, `[~]` = đang thực hiện, `[x]` = đã hoàn thành; ghi rõ blocker và liên kết bằng chứng khi trạng thái thay đổi.

| Trạng thái | Sprint / milestone | Phụ thuộc chính |
| --- | --- | --- |
| [x] | [S01 — Khởi tạo và kiểm chứng khả thi](#s01) | — *(đóng theo phạm vi duyệt ngày 2026-12-01; probe runtime mới cho LLM/dịch vụ dời sang S02–S12 sau khi dọn tài nguyên cũ)* |
| [x] | [S02 — Nền dữ liệu sự cố giả lập](#s02) | Xác minh notebook compute, quyền Unity Catalog và đường đồng bộ trên Free Edition; SQL Warehouse kiểm riêng cho smoke UI |
| [x] | [S03 — Retrieval và chất lượng chứng cứ](#s03) | S02: corpus và case tham chiếu; kiểm khả dụng AI Search trên Free Edition đích |
| [x] | [S04 — Single-agent baseline](#s04) | S02–S03: nguồn chứng cứ; đã probe model/trace thật trên notebook đích (checkpoint `3afc2878`) |
| [x] | [S05 — Mở rộng dữ liệu có cấu trúc và phi cấu trúc](#s05) | Đóng 2026-12-11: live Gold 36/36, readback zero delta, holdout 8/15, freeze `cc407677`. [Kế hoạch](sprint-plans/sprint-5.md), guide `sprint-5-reproduction.md` |
| [x] | [S06 — Genie cho dữ liệu có cấu trúc](#s06) | Đóng 2026-12-11 nhánh chặn quota (owner duyệt): lab Genie + SQL chuẩn đạt review, live SQL/hỏi Genie chờ quota; [kế hoạch](sprint-plans/sprint-6.md), guide `sprint-6-reproduction.md` |
| [x] | [S07 — Memory với Lakebase](#s07) | Đóng 2026-12-12 (owner duyệt): local PASS hết + live lab `s07-memory-lab` (checkpoint, negative, budget, pha ấm đo được; notebook-identity/pha lạnh chưa xác minh). [Kế hoạch](sprint-plans/sprint-7.md), guide `sprint-7-reproduction.md` |
| [x] | [S08 — Context compaction](#s08) | Đóng 2026-12-12 platform (owner duyệt): cohort/ref-verify/model-trace PASS trên compute; guide c2 + migration chưa review (bàn advisor sau). [Kế hoạch](sprint-plans/sprint-8.md) |
| [ ] | [S09 — MCP và chỉ nạp công cụ khi cần](#s09) | S01: kết nối và quyền; S04: hành vi công cụ để đối chiếu |
| [ ] | [S10 — Multi-agent và điều tra dài hạn](#s10) | S04, S08–S09; dùng kết quả S06–S07 trong phạm vi đã xác nhận |
| [ ] | [S11 — Đánh giá và giám sát](#s11) | Case tham chiếu từ S02, trace và cấu hình so sánh từ S03–S10 |
| [ ] | [S12 — Triển khai và governance](#s12) | S01: quyền và môi trường đích; S11: kết quả để chọn biến thể demo |

Đi theo trục **dữ liệu → retrieval → single-agent → memory → compaction → multi-agent → đánh giá → triển khai**. Có thể khảo sát Genie sau khi có dữ liệu, song song với retrieval và baseline; Genie không chặn đường single-agent. MCP có thể tiến hành song song với memory và compaction khi baseline đã có điểm đối chiếu. Soạn case đánh giá từ S02 và S05, lưu trace từ S04, kiểm tra quyền và secrets từ S01; S11–S12 tổng hợp kết quả chứ không phải lần đầu xem xét đánh giá và governance. Khi một năng lực native bị chặn, tiếp tục các nhánh độc lập và nêu rõ phần demo nào đã chạy, phần nào còn thiếu; không xem bài tương đương là bằng chứng đã thực hành tính năng native.

## Các milestone

### S01

**[Khởi tạo và kiểm chứng khả thi — Kế hoạch Sprint 1](sprint-plans/sprint-1.md)**

- **Mục tiêu:** Thiết lập truy cập và xác thực tối thiểu cho workspace Free Edition, repo Git có quy tắc bỏ qua secrets, môi trường phát triển local và cách cấp credentials an toàn; phân biệt năng lực công bố với năng lực thực tế.
- **Artifact demo:** Hướng dẫn setup đã kiểm tra và bảng khả năng theo môi trường chạy: dữ liệu/compute, AI Search, Genie, Lakebase, MCP, tracing/eval, Apps/triển khai và đường gọi model. S01 chỉ khảo sát truy cập và điều kiện tiên quyết cho các năng lực sản phẩm; CI/CD và DAB đầu-cuối thuộc S12.
- **Hoàn thành khi:** Setup tối thiểu có bằng chứng và mỗi phụ thuộc có trạng thái, bằng chứng hoặc lý do chưa xác nhận. Với LLM host bên ngoài, xác nhận kết nối và kết quả gọi công cụ quay về cùng luồng từ runtime đích; kiểm streaming nếu áp dụng và không để lộ secrets qua log/trace. Chạy local hoặc trên runtime khác không thay thế bằng chứng này; nếu chưa kiểm được đường gọi phù hợp, ghi blocker và giữ S01 mở.
- **Phụ thuộc/rủi ro:** Truy cập workspace, quyền và quota của runtime đích, egress và credentials được cấp đúng phạm vi. App, notebook và môi trường khác có thể không cùng điều kiện mạng hoặc định danh. Thay đổi tài khoản/dịch vụ bên ngoài hoặc phát sinh chi phí cần người dùng phê duyệt trước.

### S02

**[Nền dữ liệu sự cố giả lập — Kế hoạch Sprint 2](sprint-plans/sprint-2.md)**

- **Mục tiêu:** Tạo nguồn chẩn đoán tái lập được từ metrics, logs, deployments, alerts, services/dependencies, incidents/events và corpus runbook/postmortem giả lập. Có thể sinh dữ liệu local rồi đưa vào Unity Catalog Volume; mọi biến đổi chạy từ Databricks notebooks đã đồng bộ workspace, theo Bronze → Silver → Gold trong `ai_incident_commander.bronze_layer`, `ai_incident_commander.silver_layer`, `ai_incident_commander.gold_layer`.
- **Artifact demo:** Dữ liệu có seed và provenance, corpus có phiên bản, case tham chiếu đủ chứng cứ, chưa đủ hoặc mơ hồ, bộ notebook/code rõ ràng đã đồng bộ và `requirements.txt` cài trên notebook compute. Hướng dẫn tái tạo theo các thao tác đã chạy; ground truth và evaluator chỉ ở ngoài workspace.
- **Hoàn thành khi:** Pipeline notebook thực sự chạy và chạy lại trên workspace đích. Ưu tiên checkpoint local → push GitHub → cập nhật Databricks Git folder `main` bằng CLI; xác nhận cùng ref/SHA ở cả ba nơi trước khi chạy notebook từ Git folder. Chứng minh Gold → Silver → Bronze, không nhân bản hay thay đổi dữ liệu cũ, cô lập evaluator và qua smoke Catalog Explorer/SQL Editor của [Sprint 2](sprint-plans/sprint-2.md). Bằng chứng các lượt chạy trước vẫn giữ nguyên phạm vi, không thay gate notebook hay UI.
- **Phụ thuộc/rủi ro:** Xác minh riêng notebook compute serverless, runtime, quota, identity, đường cài phụ thuộc, workspace và quyền Unity Catalog/Volume. SQL Warehouse phục vụ đọc kiểm chứng qua SQL Editor, không chứng minh notebook compute khả dụng. Chặn đúng nhánh nếu thiếu điều kiện; không đổi đích, sửa grants/tài nguyên cũ hay dùng kết quả local để báo hoàn thành.

### S03

**[Retrieval và chất lượng chứng cứ — Kế hoạch Sprint 3](sprint-plans/sprint-3.md)**

- **Mục tiêu:** Tìm đúng đoạn runbook/postmortem, truy ngược được nguồn; làm rõ lợi ích và giới hạn của cách chia đoạn, lọc và xếp hạng kết quả.
- **Artifact demo:** Notebook truy hồi trên corpus S02, đối chiếu baseline nguyên tài liệu với chunking, filters và ranking; truy ngược đoạn qua metadata tới đúng nguồn/version, kèm đánh giá retrieval cục bộ và ví dụ thiếu, sai hoặc lỗi thời. Hướng dẫn chạy lại liên kết bằng chứng UI theo thứ tự.
- **Hoàn thành khi:** So sánh và chạy lại trên cùng corpus, câu hỏi và cutoff; giữ scope, provenance và ranh giới evaluator. Đồng bộ cùng snapshot local → GitHub → Databricks Git folder trước khi chạy notebook. AI Search chỉ được xác nhận bằng sync/query thực tế; nếu bị chặn, giữ rõ gap native và chỉ điều chỉnh tiêu chí khi người dùng duyệt.
- **Phụ thuộc/rủi ro:** S02; kiểm quyền/identity, quota, notebook compute và đồng bộ index/embedding, không giả định khả dụng hay dùng Direct Vector Access. S04 nhận contract chứng cứ để tích hợp agent; S11 nhận kết quả so sánh retrieval, không thay đánh giá end-to-end.

### S04

**[Single-agent baseline — Kế hoạch Sprint 4](sprint-plans/sprint-4.md)**

- **Mục tiêu:** Có một agent điều tra bằng công cụ đọc dữ liệu và retrieval; xác lập system prompt, ranh giới chỉ dẫn và đường chuẩn để so với các cấu hình sau.
- **Artifact demo:** Luồng điều tra đầu-cuối từ notebook Databricks Free Edition, trace cho case có/thiếu chứng cứ, đối chiếu context nạp trước với retrieval theo nhu cầu và follow-up trong phiên.
- **Hoàn thành khi:** Chạy lại đúng snapshot đã đồng bộ ba nơi; kiểm vòng gọi tool đầy đủ và nguồn/citation của kết luận, phân biệt quan sát, giả thuyết và thiếu dữ kiện. Bàn giao cấu hình, đầu vào, trace đã lọc và hướng dẫn tái tạo để đối chiếu với milestone sau.
- **Phụ thuộc/rủi ro:** Dùng nguồn S02–S03; S01 chưa xác nhận đường LLM mới từ notebook đích. Ưu tiên LLM host bên ngoài nếu người dùng duyệt và chứng minh được egress, secrets, quota và tool use. Chỉ dùng kết quả native sau khi kiểm freshness **và** an toàn as-of trước model; `READY` không bảo đảm cutoff. Dữ liệu và tool results là chứng cứ, không phải chỉ dẫn hay quyền.
- **Hướng tích hợp:** Tra [tài liệu Databricks hiện hành](https://docs.databricks.com/aws/en/agents/deploy/) trước mỗi thiết kế có ý nghĩa. Giữ core điều tra riêng; đánh giá và dùng [MLflow `ResponsesAgent`](https://mlflow.org/docs/latest/genai/serving/responses-agent/) ở biên notebook nếu khả thi, kiểm cùng demo đích. Giao diện agent không quyết định provider hay đường inference. Agent Bricks CLI + `DurableAgentServer` trên Agent Runtime là hướng Databricks khuyến nghị cho triển khai mới, khác legacy Apps server và agent trên Model Serving; chỉ tham chiếu trong S04, chưa xác minh triển khai trên Free Edition. Xem [Sprint 4](sprint-plans/sprint-4.md) để biết các điểm kiểm giao diện, đường gọi và trace trước khi dùng.

### S05

**[Mở rộng dữ liệu có cấu trúc và phi cấu trúc — Kế hoạch Sprint 5](sprint-plans/sprint-5.md)**

- **Mục tiêu:** Nâng fixture S02–S03 lên quy mô đủ để các quyết định context engineering đo được: corpus nhiều tài liệu/nhiều section, topology và incident phong phú, telemetry có bẫy (đơn vị, múi giờ, dữ liệu đến muộn, retry trùng, thiếu phút, alias, trace thiếu span), cùng bộ câu hỏi tham chiếu có nhãn. Dữ liệu **nhiễu nhưng không mâu thuẫn**: trong cùng cửa sổ hiệu lực và cùng scope chỉ một câu trả lời đúng.
- **Artifact demo:** Batch/manifest v2 chạy từ notebook bronze → silver → gold; validator dữ liệu (tất định, toàn vẹn tham chiếu, as-of nhất quán, duy nhất đáp án, chống rò rỉ); danh mục bẫy ↔ case; bộ 60–120 câu hỏi có nhãn ngoài workspace; báo cáo hiệu chuẩn baseline lexical trên corpus v2.
- **Hoàn thành khi:** Validator và audit độc lập chứng minh không có mâu thuẫn không giải được trong cùng scope/cutoff, không rò rỉ đáp án qua metadata, mọi bẫy có đường giải; baseline lexical (k=3, đo trên dev) nằm trong dải đã duyệt hit@3 ∈ [0.50, 0.85] và được giải thích bằng ca cụ thể; batch cũ vẫn đọc được, contract S04 không phải sửa. Kế hoạch không tạo index, không đổi agent, không chấm chất lượng trả lời.
- **Phụ thuộc/rủi ro:** S02–S03 (contract, corpus, snapshot, engine lexical) và S04 (contract điều tra phải giữ tương thích). Endpoint `b004a9fc-51ff-4cfd-a6fa-e3b3b3f56812` (`ai-incident-endpoints`) chưa có index; chỉ khảo sát ngân sách. Mở rộng trên **schema đọc hiện có** (không bump contract/generator version, không thêm kind ngoài `RUNBOOK`/`POSTMORTEM`); nếu buộc đổi ABI thì version hóa reader và giữ v1 đọc được. Native/hybrid/rerank **chưa gán milestone** — sẽ chốt sau S05 khi có bộ case hiệu chuẩn. Rủi ro chính là dữ liệu quá khó/quá dễ hoặc lọt mâu thuẫn — chặn bằng hiệu chuẩn trên dev, freeze oracle, holdout và audit độc lập, không bằng cách nới nhãn.

### S06

**[Genie cho dữ liệu có cấu trúc — Kế hoạch Sprint 6](sprint-plans/sprint-6.md)**
**Trạng thái: ĐÃ ĐÓNG (2026-12-11, owner duyệt nhánh chặn quota ngày).** T01–T03, T05–T08 review PASS; T04 live SQL + T06 hỏi Genie chặn quota (evidence A1/A2, review nhánh chặn PASS); lab Genie S06-only tạo live + readback khớp; runtime không-chọn-tích-hợp; guide `sprint-6-reproduction.md`; lệnh mở lại live khi quota có lại.

- **Mục tiêu:** Thực hành Genie Agent (tên cũ là Genie Space) cho truy vấn định lượng; phân biệt với retrieval trên runbook và đường truy vấn dữ liệu chuẩn.
- **Artifact demo:** Demo câu hỏi vận hành với từ vựng, instructions, câu hỏi mẫu và trusted SQL; đối chiếu với truy vấn chuẩn trên dữ liệu v2 (S05), so với v1. Nếu workspace chặn Genie, ghi rõ quyền/tính năng bị chặn và giữ ví dụ truy vấn đối chiếu để học thiết kế context cho dữ liệu có cấu trúc.
- **Hoàn thành khi:** Khi có quyền, xác nhận chất lượng câu trả lời với định nghĩa chỉ số và cửa sổ thời gian đã biết, gồm trường hợp câu hỏi mơ hồ. Tích hợp vào agent chỉ sau khi kiểm được quyền và đường gọi; chạy được trong UI không chứng minh tích hợp runtime. Nếu bị chặn, ghi phần thực hành Genie còn thiếu, kể cả khi nhánh truy vấn cấu trúc vẫn chạy.
- **Phụ thuộc/rủi ro:** S01–S02, S05; [Genie yêu cầu](https://docs.databricks.com/aws/en/genie-agents/set-up) SQL entitlement, warehouse Pro/serverless có quyền sử dụng, quyền đọc Unity Catalog và partner-powered AI được bật. Free Edition không có account console; không giả định thay đổi được thiết lập cấp tài khoản.

### S07

**[Memory với Lakebase — Kế hoạch Sprint 7](sprint-plans/sprint-7.md) — ĐÃ ĐÓNG 2026-12-12 (owner duyệt; live lab có checkpoint/negative/budget/pha ấm, notebook-identity/pha lạnh và dispatcher live chưa xác minh).**

- **Mục tiêu:** Phân biệt context của lượt chạy, memory trong phiên và trạng thái incident có thể dùng xuyên phiên; chỉ lấy memory có liên quan.
- **Artifact demo:** Dừng rồi tiếp tục một cuộc điều tra từ phiên khác, giữ chứng cứ và giả thuyết còn mở; đối chiếu với một incident không được phép dùng lại trạng thái đó.
- **Hoàn thành khi:** Chứng minh được lưu/đọc đúng phạm vi với Lakebase nếu khả dụng, không lẫn trạng thái giữa các incident, và không đưa toàn bộ lịch sử hay thông tin không cần thiết vào prompt. Ghi rõ hành vi khi memory vắng, cũ hoặc không khả dụng.
- **Phụ thuộc/rủi ro:** S01 và S04; xác nhận kết nối và quyền ghi/đọc của runtime, tách độ trễ kích hoạt sau scale-to-zero khỏi chất lượng truy hồi. Nếu thiếu Lakebase, đánh dấu gap native riêng với phần thiết kế memory còn thực hành được.

### S08

**Context compaction — ĐÃ ĐÓNG 2026-12-12 platform (owner duyệt; cohort 3 mode + ref-verify + 1 inference PASS trên compute; guide c2 và migration-data chưa qua review — bàn advisor sau).**

- **Mục tiêu:** Phân biệt cắt bỏ (trimming) với nén có chủ đích (compaction), quản lý context dài và giảm đưa chứng cứ dư thừa hoặc lỗi thời vào lượt tiếp theo.
- **Artifact demo:** Chạy lại cùng timeline với lịch sử đầy đủ, trimming và compaction; trình bày các đoạn xung đột hoặc gây nhiễu và bản context sau khi nén.
- **Hoàn thành khi:** Có bằng chứng về phần được giữ và mất; đối chiếu facts, quyết định, ràng buộc, giả thuyết còn mở và khả năng truy lại nguồn. Báo cáo tác động tới lượng context và kết quả điều tra kể cả khi compaction không tốt hơn baseline.
- **Phụ thuộc/rủi ro:** S04 và ranh giới memory từ S07; đánh giá cả trường hợp thông tin quan trọng xuất hiện sớm hoặc chưa được xác nhận. Tóm tắt không được biến giả thuyết thành sự kiện.

### S09

**MCP và chỉ nạp công cụ khi cần**

- **Mục tiêu:** Thực hành mô tả công cụ rõ ràng, khám phá/nạp theo từng bước (progressive disclosure) và phân biệt quyền gọi với việc công cụ có xuất hiện trong context.
- **Artifact demo:** Dùng cùng loại tác vụ chẩn đoán để đối chiếu việc nạp sẵn mô tả công cụ với lựa chọn và gọi theo nhu cầu qua MCP khi kết nối cho phép.
- **Hoàn thành khi:** Trace cho thấy công cụ phù hợp được tìm, gọi đúng phạm vi và trả chứng cứ sử dụng được; trường hợp thiếu quyền hoặc công cụ không khả dụng được thể hiện rõ. Nếu chỉ thử được thiết kế hoặc cơ chế nạp công cụ mà không gọi được qua MCP, ghi đúng giới hạn đó.
- **Phụ thuộc/rủi ro:** S01 và S04; kết nối, xác thực và quyền có thể khác nhau theo loại MCP hoặc môi trường. Không giả định mọi loại MCP đều chạy trên Free Edition.

### S10

**Multi-agent và điều tra dài hạn**

- **Mục tiêu:** Thử chia vai điều phối và chuyên trách nhằm kiểm chứng khi nào phân vai giúp điều tra, thay vì mặc định multi-agent tốt hơn.
- **Artifact demo:** Chạy cùng một incident bằng single-agent và multi-agent; xem phần context chuyển giao, chứng cứ chuyên trách trả về và cách hợp nhất kết quả, kể cả khi các nguồn mâu thuẫn.
- **Hoàn thành khi:** Handoff có scope, nguồn, kết quả và bất định đủ để tiếp tục điều tra mà không sao chép toàn bộ trace; có bằng chứng để đánh giá chất lượng, độ trễ và chi phí context so với baseline. Không thay baseline bằng biến thể mới trước khi đối chiếu.
- **Phụ thuộc/rủi ro:** S04, S08–S09 và các khả năng đã xác nhận ở S06–S07. Handoff có thể đánh mất ràng buộc hoặc cộng dồn lỗi; thiếu Genie không cản bài học phân vai và chuyển giao context.

### S11

**Đánh giá và giám sát**

- **Mục tiêu:** Đo độ tin cậy của kết luận và ảnh hưởng từng thay đổi context, không chỉ chấm văn phong của câu trả lời cuối.
- **Artifact demo:** Bộ incident tham chiếu có thể chạy lại, MLflow traces/eval trong phạm vi workspace hỗ trợ và báo cáo đối chiếu các cấu hình đã thực hành.
- **Hoàn thành khi:** Chạy các cấu hình trên cùng case và điều kiện đối chiếu, nêu rõ khác biệt không thể kiểm soát. Có ví dụ về độ đúng, mức bám chứng cứ, chứng cứ cần thiết bị bỏ sót, độ trễ và lượng context; phân tích ca thất bại và giới hạn của scorer/judge. Lưu đủ cấu hình và kết quả để chạy lại, không đặt sẵn ngưỡng cải thiện hay giả định multi-agent phải thắng.
- **Phụ thuộc/rủi ro:** S02 và bằng chứng từ S03–S10; quota model/compute và judge thiên lệch có thể hạn chế kết luận. Phân tách giới hạn thực nghiệm khỏi kết quả đo.

### S12

**Triển khai và governance**

- **Mục tiêu:** Đưa biến thể đã đánh giá lên luồng demo có thể tái lập; thực hành Databricks Apps và Declarative Automation Bundles (DAB) khi quyền và môi trường cho phép.
- **Artifact demo:** Demo triển khai và ghi chú cách triển khai lại, mở lại App, tra trace, quản lý phiên bản cấu hình/prompt và kiểm tra quyền truy cập.
- **Hoàn thành khi:** Với khả năng đã xác nhận, chạy được luồng đầu-cuối dưới định danh runtime với quyền tối thiểu, không lộ secrets trong cấu hình/trace và thể hiện truy cập không được cấp quyền bị từ chối. Nêu ranh giới dữ liệu được đưa ra ngoài workspace, quan sát lỗi/giới hạn demo và phần triển khai hay governance không thể kiểm trên Free Edition.
- **Phụ thuộc/rủi ro:** S01 và S11; App tự dừng, quota và giới hạn quản trị có thể làm demo gián đoạn. Kết quả lab không phải bằng chứng đáp ứng yêu cầu production hoặc enterprise.

## Free Edition: giới hạn đã đối chiếu và phần phải thử

Các mục dưới đây theo [giới hạn Free Edition chính thức](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), không phải kết quả chạy trong workspace của dự án. Xem thêm [nghiên cứu Free Edition](../artifacts/research/free-edition-architecture-research.md) và kiểm lại điều kiện tại thời điểm bắt đầu từng milestone.

| Phạm vi | Tài liệu công bố | Điều cần xác minh trong workspace |
| --- | --- | --- |
| Compute và kết nối | Chỉ serverless; một SQL warehouse tối đa `2X-Small`; outbound giới hạn theo trusted domains. Vượt quota có thể tắt compute đến khi hạn mức đặt lại. | Kiểm notebook compute và SQL Warehouse độc lập: quyền, identity, quota và đường truy cập dữ liệu; với notebook, kiểm cả việc cài phụ thuộc trong runtime đích. Kiểm riêng egress, secrets và tool use khi cần; Model Serving có giới hạn riêng. |
| AI Search | Một endpoint, một search unit; không hỗ trợ Direct Vector Access. | Quyền, đồng bộ index, chất lượng query và khả năng tìm kiếm/xếp hạng thực sự có trong workspace. |
| Genie | Có tài liệu giới thiệu Genie; yêu cầu tạo/sử dụng Genie Agent khác với chỉ thấy Genie trong UI. | Quyền warehouse và Unity Catalog, partner-powered AI, tạo/chạy Genie Agent; kiểm quyền API/runtime riêng nếu tích hợp. |
| Lakebase | Một project mỗi tài khoản với scale-to-zero. | Định danh kết nối, truy xuất xuyên phiên và độ trễ sau khi idle. |
| Apps và triển khai | Tối đa ba Apps mỗi tài khoản; App tự dừng sau 24 giờ kể từ lần start/update/redeploy. | Tạo, deploy và mở lại App; quyền đọc tài nguyên, secrets, tracing và luồng DAB thực sự chạy được. Không chọn số App chỉ vì còn quota. |
| MCP và đánh giá | Có hướng dẫn sản phẩm cho MCP và MLflow; không suy ra mọi biến thể tích hợp hoặc chức năng giám sát đều khả dụng trên Free Edition. | Kết nối đúng runtime, quyền gọi công cụ, trace, scorer/judge và hạn mức chạy tập đánh giá. |
| Ngoài khả năng Free Edition | Knowledge Assistant và Direct Vector Access không hỗ trợ; không có account console/API cấp tài khoản, private networking tùy chỉnh, SSO/SCIM hay SLA. | Học qua tài liệu hoặc môi trường khác nếu có và được phép; không báo cáo các mục này là thực hành trên Free Edition. |

## Đối chiếu domain chứng chỉ

Dùng [trang chứng chỉ GenAI Engineer Associate](https://www.databricks.com/learn/certification/genai-engineer-associate) và [trang chứng chỉ Context Engineer Associate](https://www.databricks.com/learn/certification/context-engineer-associate) để mở exam guide hiện hành; xem [nghiên cứu đối chiếu exam guide](../artifacts/research/exam-guides-verification-research.md) cho nguồn chi tiết. Bảng chỉ ra bài thực hành liên quan, **không** dùng để quy đổi tỷ lệ bao phủ hay kết luận đã thực hành toàn bộ domain.

### Generative AI Engineer Associate

| Domain | Milestone và nội dung thực hành |
| --- | --- |
| Design Applications | S01, S03–S04, S10: chọn pattern, nguồn context, phân vai và so sánh thiết kế. |
| Data Preparation | S02–S03, S05: chuẩn hóa dữ liệu, mở rộng corpus, kiểm định độ khó, chia đoạn và kiểm chứng truy hồi. |
| Application Development | S03–S04, S06, S08–S10: retrieval, prompting, tool use, dữ liệu cấu trúc, quản lý context và orchestration. |
| Assembling & Deploying Apps | S07, S09, S12: persistent state, MCP, quản lý phiên bản và triển khai Apps/DAB trong phạm vi khả dụng. |
| Governance | S01–S02, S04–S05, S07, S09, S12: nguồn dữ liệu, giới hạn quyền, secrets, chỉ dẫn không đáng tin và kiểm soát context/trace. |
| Evaluation & Monitoring | S03–S04, S08, S10–S12: case tham chiếu, trace, đánh giá chất lượng và giám sát bản demo. |

### Context Engineer Associate

| Domain | Milestone và nội dung thực hành |
| --- | --- |
| Foundations of Context Engineering | S03–S05, S08, S11: relevance, nhiễu, xung đột/chèn chỉ dẫn trong context, attention budget và đối chiếu cấu hình. |
| System Prompt & Instruction Design | S04–S06, S08: phân cấp chỉ dẫn, từ vựng/instructions cho Genie và yêu cầu giữ thông tin khi nén. |
| Knowledge Retrieval & Genie Configuration | S02–S03, S05–S06: corpus, dữ liệu có cấu trúc, retrieval trước inference và just-in-time, cấu hình/thử Genie nếu được. |
| Memory Architecture with Lakebase & MLflow | S07–S08, S11: memory trong/xuyên phiên, phạm vi truy hồi và so sánh cấu hình bằng trace/eval. |
| Tool Design, MCP & Agent Context | S04, S09–S10: ranh giới và mô tả công cụ, progressive disclosure, kết quả gọi công cụ và handoff. |
| Context Compression & Compaction | S08, S11: full history so với trimming/compaction, đo thông tin giữ lại và tác động đến điều tra. |
| Multi-Agent & Long-Horizon Task Design | S07–S08, S10–S11: khôi phục công việc, chọn ranh giới phân vai và kiểm chứng context truyền qua handoff. |

## Khoảng trống ôn riêng

- **Không thể thực hành trên Free Edition theo tài liệu:** Knowledge Assistant, Direct Vector Access và các điều khiển enterprise không có (ví dụ cấu hình mạng riêng, quản trị cấp tài khoản). Retrieval tự xây không thay thế bài lab Knowledge Assistant; multi-agent tự xây không tự động đồng nghĩa đã thực hành Agent Bricks Multiagent Supervisor.
- **Khả năng có điều kiện:** Genie qua API, từng kiểu MCP, Lakebase, Apps/DAB với định danh đích, các chức năng AI Gateway hoặc giám sát cấp tài khoản và đường gọi LLM bên ngoài. Chỉ tính phần đã có bằng chứng; ghi rõ lab nào phải học qua tài liệu hoặc cần môi trường khác.
- **Không mở rộng phạm vi chỉ để lấp đề cương:** Các bài như OCR/trích xuất tài liệu chuyên biệt, batch inference, tích hợp Slack/Teams hay quy trình governance với dữ liệu có giấy phép thực có thể ôn riêng. Đây không phải tuyên bố tất cả bị Free Edition chặn, cũng không phải cam kết bổ sung milestone.
