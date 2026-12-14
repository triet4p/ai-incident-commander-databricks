# AI Incident Commander on Databricks

Bài lab SRE dùng dữ liệu hoàn toàn giả lập trên **Databricks Free Edition** để thực hành và ôn tập **Databricks Certified Generative AI Engineer Associate** và **Databricks Certified Context Engineer Associate**.

> **Cách làm việc hiện hành:** dữ liệu dự án chỉ ở Databricks; notebook và mã nghiệp vụ chạy từ Databricks Git folder đã đối chiếu SHA; nghiệm thu bằng kết quả thực thi trên đúng runtime. Không dùng data local, notebook upload rời hay kết quả local làm evidence. Xem [quy tắc bắt buộc](.agents/rules/execution-evidence.md).
>
> [Sprint 9 — dựng lại S01–S08 live](docs/sprint-plans/sprint-9.md) đang là kế hoạch triển khai, chưa phải runbook đã xác minh. Các hồ sơ dưới đây giữ lại thiết kế và bằng chứng cũ; không chạy lại lệnh đã bị thay thế.

- Kế hoạch tổng thể: [docs/PLAN.md](docs/PLAN.md)
- Bối cảnh và ranh giới dự án: [docs/PROJECT_CONTEXT.md](docs/PROJECT_CONTEXT.md)
- Kế hoạch Sprint 1: [docs/sprint-plans/sprint-1.md](docs/sprint-plans/sprint-1.md)
- Đặc tả kịch bản và quan hệ nguồn dữ liệu sự cố giả lập: [docs/synthetic-incident-scenarios.md](docs/synthetic-incident-scenarios.md)
- Hợp đồng, kiến trúc và cách chạy dữ liệu sự cố giả lập: [docs/synthetic-incident-data-contract.md](docs/synthetic-incident-data-contract.md)
- Hợp đồng chứng cứ truy hồi, khóa đoạn/span, bất biến as-of và cách chấm điểm: [hợp đồng chứng cứ](docs/retrieval-evidence-contract.md) (**thiết kế; có hồ sơ chạy/native có điều kiện tại Sprint 3 — xem [hướng dẫn tái tạo](docs/retrieval-reproduction.md)**).
- Lọc ứng viên theo scope/cutoff và bảng đối chiếu filter-only: [hướng dẫn lọc](docs/retrieval-filters.md) (mô phỏng lọc trước ranking; **native chỉ đối chiếu scope/version, không tự áp as-of**).
- Hợp đồng điều tra của agent chẩn đoán (scope bất biến, schema tool/result, citation, ngữ nghĩa thiếu/lỗi, ghép call và trace tối thiểu): [hợp đồng điều tra](docs/agent-investigation-contract.md) (**thiết kế; chưa chọn stack/model, chưa có vòng gọi runtime**).
- Adapter quan sát Gold chỉ đọc cho agent điều tra (scope/cửa sổ/cutoff bất biến, SQL tham số cố định, khóa nguồn và gap, không cho model sinh SQL): [hướng dẫn adapter](docs/gold-observation-adapter.md) (**đã kiểm local; chưa chạy Gold live**). Timestamp Spark chỉ được gán UTC sau khi kiểm session và driver; không chứng minh được thì trả lỗi thay vì gán nhãn UTC.
- Tool truy hồi chứng cứ as-of cho agent điều tra (dùng lại lọc trước ranking S03, snapshot pin, provenance/span, `EMPTY/PARTIAL/ERROR` và đọc lại đúng bytes): [hướng dẫn retrieval tool](docs/retrieval-evidence-tool.md) (**đã kiểm local; native vẫn tắt**).
- Hai guard cho candidate AI Search có điều kiện (readiness/freshness trước query, application as-of đối chiếu snapshot đã verify, mặc định tắt và so payload an toàn cho hai chế độ context): [hướng dẫn native guard](docs/native-candidate-guard.md) (**đã kiểm local bằng fixture; chưa query index, chưa bật baseline**).
- Chính sách tin cậy và dispatcher tool chỉ đọc của runtime (policy/system tách khỏi user/evidence, registry đóng, scope bất biến, từ chối không I/O): [hướng dẫn runtime](docs/runtime-trust-policy.md) (**đã kiểm local; chưa có vòng gọi model hay runtime Databricks**).
- Trần trang timeline do runtime sở hữu (tối đa 50 hàng, bằng mặc định) được áp trước mọi lần đọc, kể cả continuation; proposal quá lớn nhận lỗi kèm hạn mức thay vì bị cắt ngầm, và envelope vượt trần byte bị từ chối không evidence/citation.
- Vòng điều phối tool calling độc lập với model (đề nghị → validate/execute → ghép đúng call ID → bước tiếp hoặc dừng; budget, payload, timeout và citation gate): [hướng dẫn điều phối](docs/tool-calling-orchestration.md) (**đã kiểm local bằng transcript synthetic; đã có adapter giao thức nhưng chưa có vòng gọi thật**).
- Adapter đường model OpenCode Go (Chat Completions, ID được duyệt `hy4-flash`, session/user agent, secret qua resolver runtime, echo message assistant/tool call đúng thứ tự nhiều ID, lỗi cố định không lộ request/header): [hướng dẫn adapter model](docs/model-route-adapter.md) (**đã kiểm local bằng transport giả; chưa probe model/egress/secrets/quota**).
- Bundle ứng viên Databricks App cho probe deployment (một App/DAB phiên bản hóa: health check, assertion runtime/App SP rút gọn, dependency đã khai báo, một lượt probe model tối thiểu theo model pin runtime; secret chỉ qua secret resource, không hardcode): [hướng dẫn probe app](apps/ai-incident-commander/README.md). Cách deploy/restart/redeploy, pin source/deps/config/prompt, quyền/identity tối thiểu, ranh giới export và cách tái hiện các lượt đã khóa nằm ở [runbook governance và tái triển khai](artifacts/sprint-13/t11-runbook/runbook.md) (snapshot App/deployment cụ thể được pin trong runbook đó, không ghi SHA sống ở README).
- Hai chế độ cấp context và follow-up trong cùng một phiên điều tra (preloaded trước inference, on-demand sau call, provenance trên từng lần giao, tái dùng chứng cứ đã verify và tách biệt scope/phiên): [hướng dẫn context và phiên](docs/context-delivery-session.md) (**đã kiểm local bằng transcript synthetic; chưa có vòng gọi thật**).
- Trace tối thiểu của một lần điều tra allowlist ranh giới runtime, nối run/turn/call/result/evidence/citation với snapshot/cấu hình; SDK trace export mặc định tắt, còn bridge opt-in lọc span client-side và ghi projection vào artifact trong run thuộc experiment đã duyệt: [hướng dẫn trace an toàn](docs/safe-trace-recording.md) (**kiểm local bằng sentinel synthetic; chưa ghi/mở lại trace hoặc artifact runtime**).
- Bộ kịch bản smoke trung tính cho ca có/thiếu chứng cứ, so sánh preloaded/on-demand trên cùng scope, snapshot, cutoff và cấu hình kèm follow-up cùng phiên; input chỉ có trường được phép và projection không có body: [hướng dẫn chuẩn bị kịch bản](docs/smoke-scenario-preparation.md) (**đã kiểm local; chưa chạy model/judge hay gắn snapshot live**).
- Hướng dẫn tái tạo điều tra read-only trên notebook `ResponsesAgent`, gồm điều kiện an toàn, sync/setup, probe/follow-up, trace và giới hạn: [hướng dẫn tái tạo điều tra](docs/incident-investigation-reproduction.md) (**T14 live proof vẫn chưa được chứng minh: lần trước scope neutral không có Gold snapshot và arguments không khớp; T15 giữ native tắt, demo/follow-up/trace/UI chưa được xác minh hoàn tất**).
- Điểm vào notebook mỏng và giao diện MLflow `ResponsesAgent` chính thức cho agent điều tra, dùng đúng một vòng điều phối đã review, chỉ đọc secret qua tham chiếu, dừng an toàn khi thiếu route/guard, giữ trace body-free theo mặc định và chỉ export projection đã lọc sau các gate: [hướng dẫn entrypoint](docs/notebook-investigation-entrypoint.md) (**đã kiểm local với schema MLflow thật trong venv tạm; chưa chạy notebook/compute, chưa gọi model hay export trace**).
  Notebook nhận thêm `preload_plan_json` cho lượt `PRELOADED` và nguồn timeline giả lập demo chỉ khi bật rõ `demo_synthetic_observation=true` (demo, không phải chứng cứ thật).
- Đường handoff opt-in trong một lượt giữa điều phối viên và chuyên trách chứng cứ (mặc định tắt): khi bật `handoff_enabled=true` cùng `handoff_id`/`handoff_task`/`handoff_specialist_tools`, chuyên trách chạy một inference chỉ trên subset bằng chứng đã preload và đã verify, không tự cấp citation và không được đề xuất thêm tool call; điều phối viên nhận nhận định đó như dữ liệu chưa tin cậy và chỉ publish qua citation gate hiện hành. Không lưu state để resume, không chuyển quyền, không chép toàn bộ transcript; ref sai scope, subset chưa verify hoặc chuyên trách đề xuất tool đều fail-closed trước khi publish. Cách bật và đọc mục `handoff` trong output: [hướng dẫn baseline §5.3](docs/single-agent-baseline-guide.md).
- Hướng dẫn tự tái tạo baseline single-agent theo một trình tự duy nhất (điều kiện/quyền/chi phí Free Edition → đồng bộ ba nơi → environment sạch → chọn snapshot/cutoff → probe on-demand/preloaded → case đủ/thiếu/follow-up với budget đã kiểm chứng → citation/gap → mở lại trace → dừng an toàn), tách rõ phần đã quan sát, có trong code và bị chặn: [hướng dẫn baseline](docs/single-agent-baseline-guide.md) (**các bước Sprint 4 dùng CLI/API, không có media UI**).
- [Tách thay đổi ranking khỏi filter trên cùng tập ứng viên](docs/retrieval-ranking.md) — pass thứ hai có giải thích, tie-break cố định và không tính overlap thành chứng cứ mới (**runtime đã chạy; chưa có bằng chứng rerank native**).
- [Hồ sơ chấm retrieval-only](docs/retrieval-scoring.md) — quy tắc tách miss, overlap, sai revision và câu không có đáp án. Scorer local cũ không phải đường chạy hiện hành.
- [Chuẩn bị nguồn Delta cho đường AI Search có điều kiện](docs/retrieval-delta-source.md) — bảng đoạn Delta do dự án sở hữu, cột đồng bộ tối thiểu, CDF, khóa duy nhất, guard trộn snapshot và version index chưa sync; mặc định dry run (**đã có một lần ghi/sync/query có điều kiện; version từ raw REST TRIGGERED, snapshot/config từ hàng index**).
- [Hồ sơ retrieval/native và evidence UI S03](docs/retrieval-reproduction.md).
- [Hồ sơ thiết kế generator](docs/synthetic-data-generator.md) và [runbook lịch sử S02](docs/sprint-2-data-runbook.md).
- [Hợp đồng chạy notebook và hồ sơ T23](docs/notebook-pipeline.md). T23 đã chạy Bronze → Silver → Gold → corpus và resume sau lỗi corpus trên pin cũ, chưa chứng minh sinh raw trên Databricks.
- Đường pipeline cấu trúc fleet v2 (24 incident, Bronze → replay → Silver `PARTIAL` đúng thiết kế → publish-corpus (`retrieval-corpus-v2`, 108 file/manifest row đọc lại) → materialize-chunks (888 chunk cấu trúc section/600 byte/overlap 0) → batch correction riêng → Gold lặp đủ 36 cutoff, mỗi cặp đọc lại và ghi ledger): notebook `notebooks/fleet_pipeline_run.py`, xem mục fleet trong [hướng dẫn notebook](docs/notebook-pipeline.md#10-chạy-pipeline-cấu-trúc-fleet-v2-24-incident-36-cutoff). Luồng v1 ở trên giữ nguyên.
- [Hồ sơ bộ 96 case fleet-v2](docs/evaluation-data.md): chia dev/holdout theo incident và họ tài liệu, pin snapshot/chunk/metric. Không tái dùng bộ dữ liệu hoặc nhãn local để replay.
- Dependency trên phiên Serverless sạch được xác nhận bằng lần đọc fixture và chạy pipeline. Fixture mới chia sẻ topology Silver hiện có tại cùng mốc hiệu lực; rerun không ghi thêm, còn cutoff muộn tạo snapshot Gold mới mà vẫn giữ snapshot cũ.
- Quy trình tái tạo an toàn **local → GitHub → Databricks Git folder**, kiểm tra ref/SHA/status, lịch sử và loại trừ dữ liệu: [hướng dẫn đồng bộ Git](docs/git-sync-runbook.md).
- [Hồ sơ Sprint 5 (fleet-v2)](docs/sprint-5-reproduction.md): vật hóa fleet, hiệu chuẩn dev, mở holdout và bằng chứng đóng sprint; không dùng quy trình validator/staging local cũ.
- Đặc tả bộ ca Sprint 6 cho truy vấn định lượng (selector Gold, định nghĩa `LAT-MEAN`/`DEP-MEAN`/`DEPLOY-DELTA`, ca rõ/mơ hồ/thiếu telemetry, lát cắt v1 cùng định nghĩa và đường giải bẫy S1/S3/S4/S5/S6/S9; kỳ vọng tính local từ fixture, SQL live chờ hết chặn quota): [đặc tả bộ ca Sprint 6](docs/sprint-6-case-spec.md).
- SQL chuẩn tham số hóa cho bộ ca Sprint 6 trên Gold `incident_timeline` (template trung bình theo selector, delta hai cửa sổ quanh mốc deploy, cổng làm rõ ca mơ hồ, minh họa resolve alias và dedupe replay theo khóa/version/hash; binding tường minh từng ca C01–C09, lineage khóa nguồn và kiểm logic local bằng DuckDB trên fixture xác định — chạy live chờ hết chặn quota tại S06-T04): [SQL chuẩn Sprint 6](docs/sprint-6-standard-sql.md).
- Kết quả kiểm quota ngày và chạy live SQL chuẩn Sprint 6 trên warehouse dự án (probe đã lọc, chỉ `SELECT` khi warehouse chạy được; ngày 2026-12-11 vẫn bị chặn quota ngày nên chưa có bằng chứng live, kèm phần đối chiếu local riêng và bước mở lại): [Chạy live SQL chuẩn Sprint 6](docs/sprint-6-live-sql.md).
- Đặc tả cấu hình context Genie cho lab Sprint 6 (nguồn UC được phép trên mặt đọc Gold đã duyệt, từ vựng/đơn vị canonical `ms`, instructions về cutoff hai chân thời gian/hỏi lại khi mơ hồ/gap khác 0, câu hỏi mẫu trung tính từ input tối thiểu C01..C06 không chứa đáp án, ánh xạ trusted asset từ SQL chuẩn T03 theo từng ca) kèm lượt áp live đã kiểm chứng: tạo lab mới riêng cho Sprint 6 và đọc lại cấu hình khớp ngữ nghĩa, trong khi hỏi thật thuộc S06-T06: [Cấu hình context Genie Sprint 6](docs/sprint-6-genie-context.md).
- Lượt hỏi thật Genie Sprint 6 trên lab riêng và đối chiếu với SQL chuẩn (probe đã lọc theo thứ tự ca rõ C01 → mơ hồ C05 → làm rõ C06 → thiếu telemetry C04 → correction C02; ngày 2026-12-11 message Genie thất bại với lỗi hết budget ngày nên không lượt nào có câu trả lời để so, mọi lượt ghi verdict riêng không chạy được, không gán *verified*, kèm bước mở lại sau khi quota đặt lại): [Đối chiếu Genie Sprint 6](docs/sprint-6-genie-compare.md).
- Probe đường gọi Genie từ runtime đích có điều kiện (tiêu chí A5): bước read-only qua CLI đã duyệt xác minh auth, metadata lab S06-only và quyền hiệu lực, nhưng không chọn tích hợp trong S06 vì thiếu phê duyệt route notebook/runtime, quota ngày 2026-12-11 vẫn chặn thực thi và chưa có đối chứng SQL live; không gửi câu hỏi nào, không tạo adapter, S04 giữ nguyên trạng: [Probe runtime Genie Sprint 6](docs/sprint-6-genie-runtime-probe.md).
- Hướng dẫn tái tạo Sprint 6 từ phiên sạch (pin fixture `cc407677`/snapshot corpus, chọn nhánh SQL live/Genie cấu hình-hỏi/probe runtime theo quyền thực có, verdict riêng từng bề mặt: SQL live và hỏi Genie bị chặn quota ngày 2026-12-11, tạo/đọc lại lab Genie đạt, runtime không-chọn-tích-hợp; kèm lệnh mở lại sau quota reset và chỉ mục artifact T01–T07): [Hướng dẫn tái tạo Sprint 6](docs/sprint-6-reproduction.md).
- [Hồ sơ Sprint 7 (Lakebase)](docs/sprint-7-reproduction.md): checkpoint A, negative control, budget và pha ấm đã đo trên lab cũ; pha lạnh và notebook identity chưa xác minh. Replay S09-T11: preflight chỉ-đọc bằng SP reader/writer từ Git folder vẫn FAIL ở pha auth (`SERVER_CLOSED` cả direct lẫn pooled host) trên serverless — blocker admin/platform đã loại trừ host/mạng/TLS, không thử bằng admin; session A/B, ref-read trước citation, guard, negative control, byte/token và pha lạnh đều là GAP; đường mở lại duy nhất là App thật bind Lakebase bằng resource `postgres` ở S13 (App SP mint OAuth credential) — không rerun notebook-SP khi cổng auth thông.
- [Hồ sơ tái tạo Sprint 8](docs/sprint-8-reproduction.md): đã có cohort ba mode, ref-verify và một inference trace trên compute. Replay S09-T12: ba mode FULL/TRIM/COMPACT chạy live từ cùng prefix trên scope v2 (TRIM publish PASS cả sáu tiêu chí rubric; FULL và COMPACT dừng `BUDGET_EXHAUSTED` chưa publish, COMPACT truy được 10/11 summary ref); oracle đóng băng và checkpoint đã verify vẫn là GAP, compaction giữ opt-in không thay mặc định. Lượt rerun phiên sạch khi đóng S09 cho thấy TRIM chưa ổn định qua phiên (xem hồ sơ chốt S09 §3.2).
- Hồ sơ input và validator cục bộ là [tài liệu lịch sử](docs/evaluation-data.md), không phải nguồn dữ liệu S09. Replay dùng case và output được tạo trên Databricks, với nhãn đánh giá cách ly khỏi agent.
- Quyết định kiến trúc: [.agents/memory/decisions.md](.agents/memory/decisions.md)
- **Baseline S09 đã chốt:** hệ thống được dựng lại live trên Databricks từ Git folder đã pin (raw → Bronze/Silver/Gold/corpus → retrieval → agent → fleet → SQL chuẩn/Genie → compaction) và đối chiếu lại từ phiên compute sạch ở lượt đóng. Ma trận gate trung thực gồm cả nhánh FAIL có điều kiện (gate retrieval dev k=3 của fleet: 7/15 ngoài dải {8..12}; correction trên Gold không có hàng ở cả hai cutoff; follow-up cùng phiên của agent chưa publish được ở cả ba lượt hợp lệ nên nhánh S04 là PARTIAL/FAIL-có-điều-kiện, không phải blocker platform) và nhánh GAP-BLOCKED (memory Lakebase kẹt cổng auth serverless — mở lại duy nhất bằng App binding ở S13, native AI Search chưa có index resolve được): [runbook Sprint 9](docs/sprint-9-runbook.md) ghi SHA/entrypoint/pin, ma trận gate và điều kiện + lệnh mở lại từng nhánh. Các guide sprint ở trên là hồ sơ lịch sử — không chạy lại lệnh local trong đó; đường chạy hiện hành theo [luật thực thi](.agents/rules/execution-evidence.md).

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
   databricks current-user me --profile AI-Incident-Commander --output json
   ```

3. Kiểm tra quy tắc ignore trước khi commit để bảo đảm `.env`, credentials và file tạm không bị Git theo dõi:

   ```powershell
   git status
   ```

## Chạy trên Databricks

1. [Đồng bộ và đối chiếu Git folder](docs/git-sync-runbook.md) trước khi chạy notebook/job.
2. Sinh raw trên Databricks bằng `notebooks/raw_generate.py` chạy từ Git folder đã sync (widget `scenario`/`seed`/`scenario_clock_utc`/`traffic_scale`; notebook sinh dữ liệu trên compute và ghi staged fixture thẳng vào `/Volumes/ai_incident_commander/bronze_layer/incident_corpus/fixtures/<batch_id>/`), sau đó chạy pipeline từ raw đến Gold/corpus bằng `notebooks/pipeline_run.py` (v1) và `notebooks/fleet_pipeline_run.py` (v2); không lấy batch đầu vào từ máy dev. Chi tiết entrypoint sinh raw: [hợp đồng chạy notebook](docs/notebook-pipeline.md). So sánh compaction FULL/TRIM/COMPACT là nhánh opt-in, không đổi mặc định, chạy bằng `notebooks/context_compaction.py` từ Git folder đã sync với scope/prefix/câu hỏi/cap được pin; checkpoint vắng mặt ghi GAP chứ không giả lập.
3. Chạy kiểm tra và tái hiện thao tác trên đúng bề mặt Databricks, ghi evidence theo [quy tắc](.agents/rules/execution-evidence.md). Nếu còn thiếu bước trên platform thì ghi blocker; không quay về các lệnh sinh/stage/ingest/chấm local.

## Ghi chú phạm vi

- Kết quả xác thực từ máy local không thay thế cho bằng chứng chạy từ runtime đích trên Databricks (ví dụ Databricks Apps hoặc Serverless Notebook/Job).
- Chi tiết trạng thái khả thi và các giới hạn quan sát được trên workspace Free Edition được cập nhật tại [docs/sprint-plans/sprint-1.md](docs/sprint-plans/sprint-1.md).
