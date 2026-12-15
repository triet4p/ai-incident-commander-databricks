# Kế hoạch tổng thể — AI Incident Commander

## Mục tiêu và phạm vi

AI Incident Commander là bài lab SRE dùng dữ liệu hoàn toàn giả lập để ôn **Databricks Certified Generative AI Engineer Associate** và **Databricks Certified Context Engineer Associate**. Demo xuyên suốt: nhận một cảnh báo, đối chiếu metrics/logs, lịch sử triển khai và runbook, rồi trả về timeline, giả thuyết, chứng cứ, điểm chưa chắc chắn và đề xuất xử lý. Agent chỉ đọc nguồn chẩn đoán và đề xuất; không thực thi thay đổi hạ tầng thật.

Trọng tâm không phải thêm nhiều tính năng mà là kiểm chứng **context nào cần có, lấy từ đâu, đưa vào lúc nào và giữ lại bao lâu**. Xây mới, không port `agent_core` từ dự án ecommerce. Giữ single-agent làm đường chuẩn, tích lũy bằng chứng qua Genie, memory, compaction và MCP, rồi so sánh với multi-agent trên cùng bài toán. Xem [Bối cảnh dự án](PROJECT_CONTEXT.md) để biết các giả định và ranh giới đã thống nhất; file này là nguồn chính cho thứ tự, trạng thái và tiêu chí hoàn thành của các milestone.

**Databricks Free Edition là môi trường lab mục tiêu, không phải bảo đảm mọi tính năng đều chạy.** Ưu tiên LLM host bên ngoài có điều kiện: đường gọi phải hoạt động từ môi trường dự kiến, hỗ trợ tool use cần thiết và dùng được secrets đúng quyền. Chưa chốt model, nhà cung cấp, đường gọi, công cụ triển khai cụ thể ngoài các khả năng Databricks/MCP cần khảo sát, hay framework. Không cam kết lịch, quy mô dữ liệu hoặc benchmark, ngưỡng chất lượng hay tỷ lệ bao phủ đề thi.

## Trạng thái và thứ tự

**S01–S08 đã đóng theo phạm vi lịch sử, chưa nghiệm thu lại theo chuẩn Databricks-first. [S09](sprint-plans/sprint-9.md) là mốc bắt buộc để dựng lại và xác minh live**, không chỉ chuyển file từ máy dev lên cloud. Kết quả cũ giữ nguyên nhãn và phạm vi; không thay PASS của lần dựng mới. Các hướng dẫn lịch sử cho phép sinh/đọc data local không còn áp dụng: data và toàn bộ luồng thực thi chính ở Databricks, source chạy từ Databricks Git folder, máy dev chỉ soạn code, smoke test và điều khiển qua CLI/browser.

Mỗi sprint là một milestone có demo và tiêu chí hoàn thành, không phải khung ngày giờ. `[ ]` = chưa bắt đầu, `[~]` = đang thực hiện, `[x]` = đã hoàn thành theo phạm vi ghi trong hàng. **Đổi số roadmap:** S09 cũ (MCP) → S10; S10 cũ (multi-agent) → S11; S11 cũ (đánh giá) → S12; S12 cũ (triển khai) → S13. Đọc các tham chiếu số trong hồ sơ lịch sử theo tên milestone.

| Trạng thái | Sprint / milestone | Phụ thuộc chính |
| --- | --- | --- |
| [x] | [S01 — Khởi tạo và kiểm chứng khả thi](#s01) | — *(đóng theo phạm vi duyệt ngày 2026-12-01; S09 làm lại preflight và probe theo đúng runtime)* |
| [x] | [S02 — Nền dữ liệu sự cố giả lập](#s02) | Xác minh notebook compute, quyền Unity Catalog và đường đồng bộ trên Free Edition; SQL Warehouse kiểm riêng cho smoke UI |
| [x] | [S03 — Retrieval và chất lượng chứng cứ](#s03) | S02: corpus và case tham chiếu; kiểm khả dụng AI Search trên Free Edition đích |
| [x] | [S04 — Single-agent baseline](#s04) | S02–S03: nguồn chứng cứ; đã probe model/trace thật trên notebook đích (checkpoint `3afc2878`) |
| [x] | [S05 — Mở rộng dữ liệu có cấu trúc và phi cấu trúc](#s05) | Đóng 2026-12-11: live Gold 36/36, readback zero delta, holdout 8/15, freeze `cc407677`. [Kế hoạch](sprint-plans/sprint-5.md), guide `sprint-5-reproduction.md` |
| [x] | [S06 — Genie cho dữ liệu có cấu trúc](#s06) | Đóng 2026-12-11 nhánh chặn quota (owner duyệt): lab Genie + SQL chuẩn đạt review, live SQL/hỏi Genie chờ quota; [kế hoạch](sprint-plans/sprint-6.md), guide `sprint-6-reproduction.md` |
| [x] | [S07 — Memory với Lakebase](#s07) | Đóng 2026-12-12 (owner duyệt): local PASS hết + live lab `s07-memory-lab` (checkpoint, negative, budget, pha ấm đo được; notebook-identity/pha lạnh chưa xác minh). [Kế hoạch](sprint-plans/sprint-7.md), guide `sprint-7-reproduction.md` |
| [x] | [S08 — Context compaction](#s08) | Đóng 2026-12-12 (owner duyệt): cohort/ref-verify/một model trace PASS trên compute; guide c2 và migration chưa review, đưa vào S09. [Kế hoạch](sprint-plans/sprint-8.md) |
| [x] | [S09 — Dựng lại và nghiệm thu live S01–S08](#s09) | Đóng 2026-12-13 (owner duyệt): 12/13 task PASS evidence + deep review PASS (F1–F4); T11 GAP-BLOCKED giữ (notebook-SP không phải đường support, reopen duy nhất App binding S13). [Kế hoạch](sprint-plans/sprint-9.md), runbook `sprint-9-runbook.md` |
| [x] | [S10 — Hợp đồng công cụ cho MCP](#s10) | Đóng 2026-12-14 (owner duyệt App-first): T01–T04 PASS review; UC function v1 + dispatcher đối chứng + handoff S13; live/deny/quota dời S13. [Kế hoạch chi tiết](sprint-plans/sprint-10.md) |
| [x] | [S11 — Multi-agent và điều tra dài hạn](#s11) | Đóng 2026-12-14: T01–T04 PASS review (T02 Full + checkpoint `add9fdc`); handoff opt-in 1 inference subset, ca âm giữ GAP mâu thuẫn, cặp T04 single publish / handoff transport-failed → so chất lượng `chưa xác minh`; bàn giao S12. [Kế hoạch](sprint-plans/sprint-11.md) |
| [x] | [S12 — Đánh giá và giám sát](#s12) | Đóng 2026-12-14: T01–T05 PASS review (T02/T03 Full + checkpoint); vùng cách ly allow+deny thật; scorer rubric v1 chấm UC 4/4, đáp án NOT_SCORED đúng freeze; báo cáo G1–G8 + intake S13 (App chưa xác minh). [Kế hoạch](sprint-plans/sprint-12.md) |
| [ ] | [S13 — Triển khai và governance](#s13) | Một App/DAB, preflight từng tích hợp; đưa chính ứng viên App qua tiêu chí S12 trước khi chọn demo. [Kế hoạch chi tiết](sprint-plans/sprint-13.md) |

> **[S14 — Draft chờ owner duyệt](#s14):** follow-up cho các GAP S13 xử lý được bằng code/quy trình với quyền và môi trường hiện tại. Không phải sprint đang chạy.

Ưu tiên **S09 trước công việc tính năng mới**. Dựng raw → pipeline → retrieval/điều tra → memory/compaction trên Databricks; SQL/Genie đối chiếu cùng Gold nhưng không chặn nhánh điều tra độc lập. Sau S09, chỉ xếp chi tiết S10–S13 theo runtime, scope và bằng chứng thực có. Nhánh bị chặn giữ điều kiện mở lại riêng; không dùng fallback để tính là native PASS và không đưa nhánh chưa đạt vào baseline, biến thể đánh giá hay triển khai.

## Các milestone

### S01

**[Khởi tạo và kiểm chứng khả thi — Kế hoạch Sprint 1](sprint-plans/sprint-1.md)**

- **Mục tiêu:** Thiết lập truy cập và xác thực tối thiểu cho workspace Free Edition, repo Git có quy tắc bỏ qua secrets, môi trường phát triển local và cách cấp credentials an toàn; phân biệt năng lực công bố với năng lực thực tế.
- **Artifact demo:** Hướng dẫn setup đã kiểm tra và bảng khả năng theo môi trường chạy: dữ liệu/compute, AI Search, Genie, Lakebase, MCP, tracing/eval, Apps/triển khai và đường gọi model. S01 chỉ khảo sát truy cập và điều kiện tiên quyết cho các năng lực sản phẩm; CI/CD và DAB đầu-cuối thuộc S13.
- **Hoàn thành khi:** Setup tối thiểu có bằng chứng và mỗi phụ thuộc có trạng thái, bằng chứng hoặc lý do chưa xác nhận. Với LLM host bên ngoài, xác nhận kết nối và kết quả gọi công cụ quay về cùng luồng từ runtime đích; kiểm streaming nếu áp dụng và không để lộ secrets qua log/trace. Chạy local hoặc trên runtime khác không thay thế bằng chứng này; nếu chưa kiểm được đường gọi phù hợp, ghi blocker và giữ S01 mở.
- **Phụ thuộc/rủi ro:** Truy cập workspace, quyền và quota của runtime đích, egress và credentials được cấp đúng phạm vi. App, notebook và môi trường khác có thể không cùng điều kiện mạng hoặc định danh. Thay đổi tài khoản/dịch vụ bên ngoài hoặc phát sinh chi phí cần người dùng phê duyệt trước.

### S02

**[Nền dữ liệu sự cố giả lập — Kế hoạch Sprint 2](sprint-plans/sprint-2.md)**

- **Mục tiêu:** Tạo nguồn chẩn đoán tái lập từ metrics, logs, deployments, alerts, services/dependencies, incidents/events và corpus runbook/postmortem giả lập. Khi replay S09, sinh raw trên Databricks vào Unity Catalog Volume; chạy biến đổi từ notebook Git folder theo Bronze → Silver → Gold trong `ai_incident_commander.bronze_layer`, `ai_incident_commander.silver_layer`, `ai_incident_commander.gold_layer`.
- **Artifact demo:** Dữ liệu có seed và provenance, corpus có phiên bản, case đủ/thiếu/mơ hồ, code đã đồng bộ và `requirements.txt` cho notebook compute. Ground truth/evaluator không vào luồng agent; S09 kiểm và duyệt bề mặt scorer cách ly trên Databricks trước khi chấm có nhãn.
- **Hoàn thành khi:** Pipeline notebook thực sự chạy và chạy lại trên workspace đích. Ưu tiên checkpoint local → push GitHub → cập nhật Databricks Git folder `main` bằng CLI; xác nhận cùng ref/SHA ở cả ba nơi trước khi chạy notebook từ Git folder. Chứng minh Gold → Silver → Bronze, không nhân bản hay thay đổi dữ liệu cũ, cô lập evaluator và qua smoke Catalog Explorer/SQL Editor của [Sprint 2](sprint-plans/sprint-2.md). Bằng chứng các lượt chạy trước vẫn giữ nguyên phạm vi, không thay gate notebook hay UI.
- **Phụ thuộc/rủi ro:** Xác minh riêng notebook compute serverless, runtime, quota, identity, đường cài phụ thuộc, workspace và quyền Unity Catalog/Volume. SQL Warehouse phục vụ đọc kiểm chứng qua SQL Editor, không chứng minh notebook compute khả dụng. Chặn đúng nhánh nếu thiếu điều kiện; không đổi đích, sửa grants/tài nguyên cũ hay dùng kết quả local để báo hoàn thành.

### S03

**[Retrieval và chất lượng chứng cứ — Kế hoạch Sprint 3](sprint-plans/sprint-3.md)**

- **Mục tiêu:** Tìm đúng đoạn runbook/postmortem, truy ngược được nguồn; làm rõ lợi ích và giới hạn của cách chia đoạn, lọc và xếp hạng kết quả.
- **Artifact demo:** Notebook truy hồi trên corpus S02, đối chiếu baseline nguyên tài liệu với chunking, filters và ranking; truy ngược đoạn qua metadata tới đúng nguồn/version, kèm đánh giá retrieval và ví dụ thiếu, sai hoặc lỗi thời. Khi replay S09, phép chấm chạy trên compute; hướng dẫn liên kết bằng chứng UI theo thứ tự.
- **Hoàn thành khi:** So sánh và chạy lại trên cùng corpus, câu hỏi và cutoff; giữ scope, provenance và ranh giới evaluator. Đồng bộ cùng snapshot local → GitHub → Databricks Git folder trước khi chạy notebook. AI Search chỉ được xác nhận bằng sync/query thực tế; nếu bị chặn, giữ rõ gap native và chỉ điều chỉnh tiêu chí khi người dùng duyệt.
- **Phụ thuộc/rủi ro:** S02; kiểm quyền/identity, quota, notebook compute và đồng bộ index/embedding, không giả định khả dụng hay dùng Direct Vector Access. S04 nhận contract chứng cứ để tích hợp agent; S12 nhận kết quả so sánh retrieval đã replay ở S09, không thay đánh giá end-to-end.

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
- **Artifact demo:** Batch/manifest v2 chạy từ notebook Bronze → Silver → Gold; validator dữ liệu (tất định, toàn vẹn tham chiếu, as-of nhất quán, duy nhất đáp án, chống rò rỉ); danh mục bẫy ↔ case; bộ 60–120 câu hỏi có nhãn cách ly khỏi runtime agent; báo cáo hiệu chuẩn baseline lexical trên corpus v2.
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

**[Context compaction — Kế hoạch Sprint 8](sprint-plans/sprint-8.md) — ĐÃ ĐÓNG 2026-12-12 (owner duyệt; cohort ba mode, ref-verify và một inference PASS trên compute; S09 nhận phần guide c2, migration và đối chiếu live ba mode).**

- **Mục tiêu:** Phân biệt cắt bỏ (trimming) với nén có chủ đích (compaction), quản lý context dài và giảm đưa chứng cứ dư thừa hoặc lỗi thời vào lượt tiếp theo.
- **Artifact demo:** Chạy lại cùng timeline với lịch sử đầy đủ, trimming và compaction; trình bày các đoạn xung đột hoặc gây nhiễu và bản context sau khi nén.
- **Hoàn thành khi:** Có bằng chứng về phần được giữ và mất; đối chiếu facts, quyết định, ràng buộc, giả thuyết còn mở và khả năng truy lại nguồn. Báo cáo tác động tới lượng context và kết quả điều tra kể cả khi compaction không tốt hơn baseline.
- **Phụ thuộc/rủi ro:** S04 và ranh giới memory từ S07; đánh giá cả trường hợp thông tin quan trọng xuất hiện sớm hoặc chưa được xác nhận. Tóm tắt không được biến giả thuyết thành sự kiện.

### S09

**[Dựng lại và nghiệm thu live S01–S08 — Kế hoạch Sprint 9](sprint-plans/sprint-9.md)**

- **Mục tiêu:** Dựng hệ đang chạy trên Databricks từ phiên sạch, không dùng data dẫn xuất cũ; tái hiện thao tác và bằng chứng của S01–S08. Tái sử dụng code/hợp đồng phù hợp, sửa generator/raw seed nếu dữ liệu không thể tái tạo đúng quan hệ nhân quả.
- **Artifact demo:** Git folder chạy đúng SHA; notebook/job sinh raw và dẫn xuất Gold/corpus, trace điều tra, checkpoint xuyên phiên và compaction. Nhánh SQL/Genie dùng cùng nguồn. Runbook có thứ tự bước UI, ảnh/video đã lọc, link tới run thực và ma trận gate theo sprint cũ.
- **Hoàn thành khi:** Replay mới và rerun phiên sạch chứng minh lineage tới raw, kết quả từng nhánh và đối chứng âm trên đúng runtime. `local` và `CLI-observed` không thay `platform`. Chứng cứ lịch sử, kể cả một model trace S08, không thay đối chiếu live. Không đóng gate bắt buộc còn thiếu quyền/quota.
- **Phụ thuộc/rủi ro:** Databricks Git folder, serverless, UC/Volume, quota và quyền từng dịch vụ, ACL scorer và route model. Tận dụng lab đúng scope, không reset workspace hay ghi đè dữ liệu cũ.

### S10

**[Hợp đồng công cụ cho MCP — Kế hoạch Sprint 10](sprint-plans/sprint-10.md)**

- **Mục tiêu:** Hoàn thiện một UC function phiên bản hóa chỉ đọc, chữ ký cố định; chuẩn bị nạp mô tả theo nhu cầu mà không đồng nhất mô tả với quyền gọi.
- **Artifact demo:** Một lượt đối chứng dispatcher S09 trên notebook/job, hợp đồng tool và harness chú thích thời điểm nạp mô tả, call/result ID, scope và ref.
- **Hoàn thành khi:** Baseline và hợp đồng function có evidence trên đúng bề mặt Databricks; bàn giao source/version, pins, trace và assertions so sánh. Hai nhánh MCP live và ca deny live chuyển sang App ở S13, không đổi mặc định single-agent.
- **Phụ thuộc/rủi ro:** Chỉ lấy phần single-agent/lexical đã đạt theo [runbook S09](sprint-9-runbook.md). UC function là tool, managed MCP là đường gọi, App là client; SQL MCP Gateway/legacy và đường gọi UC trực tiếp không phải evidence MCP. Không gộp retrieval tuning, Lakebase, native hay Genie vào S10.

### S11

**[Multi-agent và điều tra dài hạn — Kế hoạch Sprint 11](sprint-plans/sprint-11.md)**

- **Mục tiêu:** Thử chia vai điều phối và chuyên trách nhằm kiểm chứng khi nào phân vai giúp điều tra, thay vì mặc định multi-agent tốt hơn.
- **Artifact demo:** Chạy cùng một incident bằng single-agent và multi-agent; xem phần context chuyển giao, chứng cứ chuyên trách trả về và cách hợp nhất kết quả, kể cả khi các nguồn mâu thuẫn.
- **Hoàn thành khi:** Handoff trên compute giữ scope, nguồn chứng cứ truy lại được, kết quả và bất định mà không sao chép toàn bộ trace; ca mâu thuẫn/thiếu nguồn không thành kết luận chắc chắn. So chất lượng, độ trễ và context với single-agent S09 trên cùng pin. Không thay baseline trước đối chiếu.
- **Phụ thuộc/rủi ro:** Phân vai/handoff cơ bản chạy trên compute không memory/resume hay MCP. Evidence tích hợp MCP và đóng GAP nghiệp vụ T11/S07 chuyển sang App thật ở S13; compaction dựa checkpoint vẫn cần evidence T12 riêng. Native cần index sync/query thật; Genie cần agent dispatch thật, không chỉ UI. Xem [ma trận biến thể](sprint-plans/sprint-10.md#phụ-thuộc-s11s13-theo-biến-thể).

### S12

**[Đánh giá và giám sát — Kế hoạch Sprint 12](sprint-plans/sprint-12.md)**

- **Mục tiêu:** Đo độ tin cậy của kết luận và ảnh hưởng từng thay đổi context, không chỉ chấm văn phong của câu trả lời cuối.
- **Artifact demo:** Bộ case và evaluator cách ly trên Databricks, trace/eval qua MLflow trong phạm vi workspace hỗ trợ, báo cáo so baseline với các biến thể đã chạy được.
- **Hoàn thành khi:** Chấm trên Databricks compute, cùng case/snapshot/cutoff và điều kiện so sánh; nêu biến số không kiểm soát được. Đo độ đúng, bám chứng cứ, chứng cứ bỏ sót, độ trễ và context; phân tích ca thất bại và giới hạn scorer/judge. Lưu run config và kết quả để tái chạy, không đặt sẵn ngưỡng cải thiện hay giả định multi-agent phải thắng.
- **Phụ thuộc/rủi ro:** Dùng pins/evidence S09 và trace thật theo biến thể; kiểm entrypoint/identity và quyền evaluator cách ly trước khi chấm có nhãn. Biến thể MCP/memory chỉ có live ở S13 thì đưa chính ứng viên App đó qua tiêu chí/evaluator S12 trước chọn demo; không chấm thay bằng smoke. Tách gap quota và bias của judge khỏi kết quả đo. Retrieval-fix là follow-up riêng sau S09, không chặn dựng evaluator; trước khi chọn baseline phụ thuộc fleet, chạy lại producer → scorer dev trên cùng freeze `93b85edf…`. Holdout cũ đã dùng; khóa freeze mới trước gate holdout mới. Báo cáo S12 không thay verdict S05.

### S13

**Triển khai và governance** · [Kế hoạch chi tiết S13](sprint-plans/sprint-13.md)

- **Mục tiêu:** Đưa biến thể đã đánh giá lên luồng demo có thể tái lập; thực hành Databricks Apps và Declarative Automation Bundles (DAB) khi quyền và môi trường cho phép.
- **Artifact demo:** Một App/DAB phiên bản hóa. App là managed MCP client của UC function; Lakebase dùng `postgres` resource binding của chính App. Ghi cách redeploy/mở lại, quản lý cấu hình/prompt, tra trace và kiểm quyền.
- **Hoàn thành khi:** Preflight từng tích hợp bằng đúng App identity. MCP: giữ [tám cổng T01 đã chuyển sang App](sprint-plans/sprint-10.md#s13--tích-hợp-live-trên-một-appdab); so dispatcher, MCP preload và MCP on-demand trên cùng App/pins, có trace/ref và deny thật. Lakebase: `PG*` do binding cấp và App SP mint credential, quyền tối thiểu (`CAN_CONNECT_AND_CREATE` khi cần tạo); A/B thật verify/resume, ref và ca âm. Chỉ đóng GAP nghiệp vụ App memory, không mở lại notebook-SP hay đổi verdict T11 cũ. Kiểm mở lại/redeploy và không dùng notebook PASS để báo deploy PASS.
- **Phụ thuộc/rủi ro:** Nhận hợp đồng/harness S10 và evaluator S12; triển khai ứng viên để sinh evidence live, cho chính ứng viên App qua tiêu chí S12 rồi mới chọn demo. Nhánh quota/quyền chặn giữ GAP, chỉ demo biến thể đã đánh giá không phụ thuộc nhánh đó. Nêu quyền tối thiểu, ranh giới dữ liệu ra ngoài workspace và giới hạn Free Edition; chỉ kiểm Agent Runtime nếu khả dụng và được chọn.

### S14

**Sửa GAP runtime của App và đánh giá lại** · [Draft kế hoạch chi tiết S14](sprint-plans/sprint-14.md) · **Chưa duyệt, chưa dispatch.**

- **Mục tiêu:** Sửa đầu vào MCP, phân loại GAP discovery/proposal, xác nhận cấu hình step 2 và xuất claim-level từ chính investigate run.
- **Mốc:** Ba arm mới cùng phạm vi App → khóa freeze dev mới → scorer S12 → khóa holdout chưa từng dùng và xin duyệt mở riêng. Đọc MLflow leg placement cũ chỉ khi có đường được duyệt.
- **Ranh giới owner đã duyệt:** Chỉ chấm dương từng arm riêng, không công nhận đủ tám cổng, không so sánh hay mở rộng demo. Placement chọn đúng run/arm; không submit scorer trên holdout chưa được duyệt mở. Giữ nguyên verdict/freeze/holdout lịch sử; deny MCP cổng 8 và Lakebase cold-start/job-UC deny ngoài đợt này.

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
| Design Applications | S01, S03–S04, S11: chọn pattern, nguồn context, phân vai và so sánh thiết kế. |
| Data Preparation | S02–S03, S05, S09: chuẩn hóa dữ liệu, corpus, kiểm định độ khó, chia đoạn và dựng lại từ raw. |
| Application Development | S03–S04, S06, S08–S11: retrieval, prompting, tool use, dữ liệu cấu trúc, context và orchestration. |
| Assembling & Deploying Apps | S07, S09–S10, S13: persistent state, source/runtime pin, MCP và triển khai Apps/DAB trong phạm vi khả dụng. |
| Governance | S01–S02, S04–S05, S07, S09–S10, S13: lineage, quyền, secrets, chỉ dẫn không đáng tin và kiểm soát context/trace. |
| Evaluation & Monitoring | S03–S04, S08–S09, S11–S13: case tham chiếu, trace, đánh giá chất lượng và giám sát bản demo. |

### Context Engineer Associate

| Domain | Milestone và nội dung thực hành |
| --- | --- |
| Foundations of Context Engineering | S03–S05, S08–S09, S12: relevance, nhiễu, chỉ dẫn trong context, attention budget và đối chiếu cấu hình. |
| System Prompt & Instruction Design | S04–S06, S08–S09: phân cấp chỉ dẫn, từ vựng/instructions cho Genie và yêu cầu giữ thông tin khi nén. |
| Knowledge Retrieval & Genie Configuration | S02–S03, S05–S06, S09: corpus, dữ liệu cấu trúc, retrieval trước inference/just-in-time, cấu hình và chạy đối chứng Genie. |
| Memory Architecture with Lakebase & MLflow | S07–S09, S12: memory trong/xuyên phiên, phạm vi truy hồi và so sánh cấu hình bằng trace/eval. |
| Tool Design, MCP & Agent Context | S04, S10–S11: ranh giới và mô tả công cụ, progressive disclosure, kết quả gọi công cụ và handoff. |
| Context Compression & Compaction | S08–S09, S12: full history so với trimming/compaction, đo thông tin giữ lại và tác động đến điều tra. |
| Multi-Agent & Long-Horizon Task Design | S07–S09, S11–S12: khôi phục công việc, chọn ranh giới phân vai và kiểm chứng context truyền qua handoff. |

## Khoảng trống ôn riêng

- **Không thể thực hành trên Free Edition theo tài liệu:** Knowledge Assistant, Direct Vector Access và các điều khiển enterprise không có (ví dụ cấu hình mạng riêng, quản trị cấp tài khoản). Retrieval tự xây không thay thế bài lab Knowledge Assistant; multi-agent tự xây không tự động đồng nghĩa đã thực hành Agent Bricks Multiagent Supervisor.
- **Khả năng có điều kiện:** Genie qua API, từng kiểu MCP, Lakebase, Apps/DAB với định danh đích, các chức năng AI Gateway hoặc giám sát cấp tài khoản và đường gọi LLM bên ngoài. Chỉ tính phần đã có bằng chứng; ghi rõ lab nào phải học qua tài liệu hoặc cần môi trường khác.
- **Không mở rộng phạm vi chỉ để lấp đề cương:** Các bài như OCR/trích xuất tài liệu chuyên biệt, batch inference, tích hợp Slack/Teams hay quy trình governance với dữ liệu có giấy phép thực có thể ôn riêng. Đây không phải tuyên bố tất cả bị Free Edition chặn, cũng không phải cam kết bổ sung milestone.
