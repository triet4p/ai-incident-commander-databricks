# AI Incident Commander on Databricks

Bài lab SRE dùng dữ liệu hoàn toàn giả lập trên **Databricks Free Edition** để thực hành và ôn tập **Databricks Certified Generative AI Engineer Associate** và **Databricks Certified Context Engineer Associate**.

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
- Hai chế độ cấp context và follow-up trong cùng một phiên điều tra (preloaded trước inference, on-demand sau call, provenance trên từng lần giao, tái dùng chứng cứ đã verify và tách biệt scope/phiên): [hướng dẫn context và phiên](docs/context-delivery-session.md) (**đã kiểm local bằng transcript synthetic; chưa có vòng gọi thật**).
- Trace tối thiểu của một lần điều tra allowlist ranh giới runtime, nối run/turn/call/result/evidence/citation với snapshot/cấu hình; SDK trace export mặc định tắt, còn bridge opt-in lọc span client-side và ghi projection vào artifact trong run thuộc experiment đã duyệt: [hướng dẫn trace an toàn](docs/safe-trace-recording.md) (**kiểm local bằng sentinel synthetic; chưa ghi/mở lại trace hoặc artifact runtime**).
- Bộ kịch bản smoke trung tính cho ca có/thiếu chứng cứ, so sánh preloaded/on-demand trên cùng scope, snapshot, cutoff và cấu hình kèm follow-up cùng phiên; input chỉ có trường được phép và projection không có body: [hướng dẫn chuẩn bị kịch bản](docs/smoke-scenario-preparation.md) (**đã kiểm local; chưa chạy model/judge hay gắn snapshot live**).
- Hướng dẫn tái tạo điều tra read-only trên notebook `ResponsesAgent`, gồm điều kiện an toàn, sync/setup, probe/follow-up, trace và giới hạn: [hướng dẫn tái tạo điều tra](docs/incident-investigation-reproduction.md) (**T14 live proof vẫn chưa được chứng minh: lần trước scope neutral không có Gold snapshot và arguments không khớp; T15 giữ native tắt, demo/follow-up/trace/UI chưa được xác minh hoàn tất**).
- Điểm vào notebook mỏng và giao diện MLflow `ResponsesAgent` chính thức cho agent điều tra, dùng đúng một vòng điều phối đã review, chỉ đọc secret qua tham chiếu, dừng an toàn khi thiếu route/guard, giữ trace body-free theo mặc định và chỉ export projection đã lọc sau các gate: [hướng dẫn entrypoint](docs/notebook-investigation-entrypoint.md) (**đã kiểm local với schema MLflow thật trong venv tạm; chưa chạy notebook/compute, chưa gọi model hay export trace**).
  Notebook nhận thêm `preload_plan_json` cho lượt `PRELOADED` và nguồn timeline giả lập demo chỉ khi bật rõ `demo_synthetic_observation=true` (demo, không phải chứng cứ thật).
- Hướng dẫn tự tái tạo baseline single-agent theo một trình tự duy nhất (điều kiện/quyền/chi phí Free Edition → đồng bộ ba nơi → environment sạch → chọn snapshot/cutoff → probe on-demand/preloaded → case đủ/thiếu/follow-up với budget đã kiểm chứng → citation/gap → mở lại trace → dừng an toàn), tách rõ phần đã quan sát, có trong code và bị chặn: [hướng dẫn baseline](docs/single-agent-baseline-guide.md) (**các bước Sprint 4 dùng CLI/API, không có media UI**).
- [Tách thay đổi ranking khỏi filter trên cùng tập ứng viên](docs/retrieval-ranking.md) — pass thứ hai có giải thích, tie-break cố định và không tính overlap thành chứng cứ mới (**runtime đã chạy; chưa có bằng chứng rerank native**).
- [Chấm retrieval-only bằng kỳ vọng riêng tư](docs/retrieval-scoring.md) — scorer local-only tách miss, overlap trùng, sai revision và câu không có đáp án; nhãn/raw result chỉ ở `data/` ignored, export theo allowlist body-free (**tổng hợp đã rà chỉ trong artifact riêng**).
- [Chuẩn bị nguồn Delta cho đường AI Search có điều kiện](docs/retrieval-delta-source.md) — bảng đoạn Delta do dự án sở hữu, cột đồng bộ tối thiểu, CDF, khóa duy nhất, guard trộn snapshot và version index chưa sync; mặc định dry run (**đã có một lần ghi/sync/query có điều kiện; version từ raw REST TRIGGERED, snapshot/config từ hàng index**).
- **Quy trình tự tái tạo retrieval/native theo thứ tự an toàn** (quyền/quota, snapshot, đồng bộ, dependency, notebook, index/query, truy nguồn, chấm local, giới hạn và privacy): [hướng dẫn tái tạo](docs/retrieval-reproduction.md). Evidence UI T14 đã PASS; media chỉ local/ignored, không nhúng ảnh hay đồng bộ Git.
- Hướng dẫn sinh fixture giả lập nguồn và tài liệu cục bộ: [docs/synthetic-data-generator.md](docs/synthetic-data-generator.md)
- Lộ trình tự học, dựng, chạy, rerun và kiểm tra dữ liệu Sprint 2: [hướng dẫn người học](docs/sprint-2-data-runbook.md) (đường notebook mặc định; smoke UI thủ công thuộc T13).
- Đường notebook Databricks (mặc định cho mọi transform): [hướng dẫn notebook](docs/notebook-pipeline.md). T23 đã xác minh fixture mới chạy đủ Bronze → Silver → Gold → corpus và một lần resume sau lỗi corpus bằng chính code SHA/input/widgets ban đầu; fixture lỗi cũ vẫn được giữ nguyên ở trạng thái một phần.
- Đường pipeline cấu trúc fleet v2 (24 incident, Bronze → replay → Silver `PARTIAL` đúng thiết kế → publish-corpus (`retrieval-corpus-v2`, 108 file/manifest row đọc lại) → materialize-chunks (888 chunk cấu trúc section/600 byte/overlap 0) → batch correction riêng → Gold lặp đủ 36 cutoff, mỗi cặp đọc lại và ghi ledger): notebook `notebooks/fleet_pipeline_run.py`, xem mục fleet trong [hướng dẫn notebook](docs/notebook-pipeline.md#10-chạy-pipeline-cấu-trúc-fleet-v2-24-incident-36-cutoff). Luồng v1 ở trên giữ nguyên.
- Bộ case đánh giá fleet-v2 đã đóng băng trước mọi baseline (96 case: quota track/nhóm khớp ledger, mỗi bẫy retrieval tách đúng 2 dev / 2 holdout kể cả sentinel/cross-reference/near-metric ở họ thứ hai, chia dev/holdout theo incident và họ tài liệu, khóa chứng cứ phân giải được từ batch đã sinh, freeze snapshot/chunk/metric): case và freeze thật chỉ ở `data/private/` bị ignore; schema, validator và lệnh tái sinh cục bộ ở [dữ liệu đánh giá cục bộ](docs/evaluation-data.md#Bộ-case-đóng-băng-fleet-v2-96-case), kiểm chứng bằng `uv run pytest tests/test_fleet_cases.py -q`.
- Dependency trên phiên Serverless sạch được xác nhận bằng lần đọc fixture và chạy pipeline. Fixture mới chia sẻ topology Silver hiện có tại cùng mốc hiệu lực; rerun không ghi thêm, còn cutoff muộn tạo snapshot Gold mới mà vẫn giữ snapshot cũ.
- Quy trình tái tạo an toàn **local → GitHub → Databricks Git folder**, kiểm tra ref/SHA/status, lịch sử và loại trừ dữ liệu: [hướng dẫn đồng bộ Git](docs/git-sync-runbook.md).
- Quy trình tái tạo Sprint 5 (fleet-v2) từ phiên sạch — suite/validator local, đồng bộ ba nơi, materialize fleet, hiệu chuẩn dev theo gate chunk đã sửa, holdout mở một lần, smoke A6 — kèm gói bằng chứng đóng sprint và mục giới hạn/chưa kiểm chứng: [hướng dẫn tái tạo Sprint 5](docs/sprint-5-reproduction.md).
- Đặc tả bộ ca Sprint 6 cho truy vấn định lượng (selector Gold, định nghĩa `LAT-MEAN`/`DEP-MEAN`/`DEPLOY-DELTA`, ca rõ/mơ hồ/thiếu telemetry, lát cắt v1 cùng định nghĩa và đường giải bẫy S1/S3/S4/S5/S6/S9; kỳ vọng tính local từ fixture, SQL live chờ hết chặn quota): [đặc tả bộ ca Sprint 6](docs/sprint-6-case-spec.md).
- SQL chuẩn tham số hóa cho bộ ca Sprint 6 trên Gold `incident_timeline` (template trung bình theo selector, delta hai cửa sổ quanh mốc deploy, cổng làm rõ ca mơ hồ, minh họa resolve alias và dedupe replay theo khóa/version/hash; binding tường minh từng ca C01–C09, lineage khóa nguồn và kiểm logic local bằng DuckDB trên fixture xác định — chạy live chờ hết chặn quota tại S06-T04): [SQL chuẩn Sprint 6](docs/sprint-6-standard-sql.md).
- Kết quả kiểm quota ngày và chạy live SQL chuẩn Sprint 6 trên warehouse dự án (probe đã lọc, chỉ `SELECT` khi warehouse chạy được; ngày 2026-12-11 vẫn bị chặn quota ngày nên chưa có bằng chứng live, kèm phần đối chiếu local riêng và bước mở lại): [Chạy live SQL chuẩn Sprint 6](docs/sprint-6-live-sql.md).
- Đặc tả cấu hình context Genie cho lab Sprint 6 (nguồn UC được phép trên mặt đọc Gold đã duyệt, từ vựng/đơn vị canonical `ms`, instructions về cutoff hai chân thời gian/hỏi lại khi mơ hồ/gap khác 0, câu hỏi mẫu trung tính từ input tối thiểu C01..C06 không chứa đáp án, ánh xạ trusted asset từ SQL chuẩn T03 theo từng ca) kèm lượt áp live đã kiểm chứng: tạo lab mới riêng cho Sprint 6 và đọc lại cấu hình khớp ngữ nghĩa, trong khi hỏi thật thuộc S06-T06: [Cấu hình context Genie Sprint 6](docs/sprint-6-genie-context.md).
- Lượt hỏi thật Genie Sprint 6 trên lab riêng và đối chiếu với SQL chuẩn (probe đã lọc theo thứ tự ca rõ C01 → mơ hồ C05 → làm rõ C06 → thiếu telemetry C04 → correction C02; ngày 2026-12-11 message Genie thất bại với lỗi hết budget ngày nên không lượt nào có câu trả lời để so, mọi lượt ghi verdict riêng không chạy được, không gán *verified*, kèm bước mở lại sau khi quota đặt lại): [Đối chiếu Genie Sprint 6](docs/sprint-6-genie-compare.md).
- Probe đường gọi Genie từ runtime đích có điều kiện (tiêu chí A5): bước read-only qua CLI đã duyệt xác minh auth, metadata lab S06-only và quyền hiệu lực, nhưng không chọn tích hợp trong S06 vì thiếu phê duyệt route notebook/runtime, quota ngày 2026-12-11 vẫn chặn thực thi và chưa có đối chứng SQL live; không gửi câu hỏi nào, không tạo adapter, S04 giữ nguyên trạng: [Probe runtime Genie Sprint 6](docs/sprint-6-genie-runtime-probe.md).
- Hướng dẫn tái tạo Sprint 6 từ phiên sạch (pin fixture `cc407677`/snapshot corpus, chọn nhánh SQL live/Genie cấu hình-hỏi/probe runtime theo quyền thực có, verdict riêng từng bề mặt: SQL live và hỏi Genie bị chặn quota ngày 2026-12-11, tạo/đọc lại lab Genie đạt, runtime không-chọn-tích-hợp; kèm lệnh mở lại sau quota reset và chỉ mục artifact T01–T07): [Hướng dẫn tái tạo Sprint 6](docs/sprint-6-reproduction.md).
- Hướng dẫn tái tạo Sprint 7 từ phiên sạch (pin scope/record fixture và contract versions, cổng G0→G3, hợp đồng checkpoint và harness local, negative control cách ly và ngân sách context; live trên lab `s07-memory-lab`: checkpoint A, negative, budget và pha ấm đã đo, pha lạnh và notebook-identity chưa xác minh; kèm lệnh mở lại sau TTL và chỉ mục artifact T01–T08): [Hướng dẫn tái tạo Sprint 7](docs/sprint-7-reproduction.md).
- Hướng dẫn tái tạo Sprint 8 (context compaction) từ phiên sạch — pin/identity, nạp fixture synthetic, cổng preflight → đặc tả phép chiếu → ca biên/oracle → harness ba mode (full/trimming/compaction) → giữ–mất/truy nguồn → đo lượng; verdict riêng `local`/`CLI-observed`/`platform` (platform/G2 chưa xác minh, dừng ở G0-platform), kèm bảng ngưỡng và lệnh mở lại từ G0/G1/G2: [hướng dẫn tái tạo Sprint 8](docs/sprint-8-reproduction.md).
- Tệp input case công khai thực tế chỉ lưu cục bộ trong `data/public/historical-agent-inputs.json` đã được Git ignore.
- Hướng dẫn validator và ranh giới dữ liệu: [dữ liệu đánh giá cục bộ](docs/evaluation-data.md).
- Quyết định kiến trúc: [.agents/memory/decisions.md](.agents/memory/decisions.md)

> **Đường vận hành mặc định:** chạy dữ liệu bằng notebook Databricks, bắt đầu từ `notebooks/pipeline_run.py` (widget batch/incident/cutoff/manifest, tự chạy tiếp từ output bền vững). Các lệnh CLI bên dưới chỉ sinh fixture local, kiểm thử adapter hoặc legacy verification; SQL Editor chỉ đọc để kiểm chứng.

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

## Sinh fixture giả lập cục bộ

Cài phụ thuộc bằng `uv sync --group dev`, rồi sinh fixture với seed, scenario clock UTC và output path được khai báo rõ:

```powershell
uv run python -m synthetic_incidents generate `
  --scenario walkthrough-a `
  --seed 42 `
  --scenario-clock-utc 2030-04-15T14:20:00Z `
  --output-dir data/generated/incident-fixture-a
```

Fixture generator chỉ tạo tệp local và không kết nối Databricks. Tệp SQL xuất ra là bản xem trước; dùng lệnh `ingest-bronze` bên dưới để nạp dữ liệu có guard. Xem [hướng dẫn generator và Bronze](docs/synthetic-data-generator.md) trước khi chạy trên workspace.

## Nạp Bronze trên Databricks

**Đường mặc định:** notebook `notebooks/bronze_ingest.py` (chạy trực tiếp hoặc qua `pipeline_run`). Lệnh `ingest-bronze` dưới đây chỉ là legacy local verification.

Sinh fixture vẫn là thao tác offline. Để nạp dữ liệu giả lập vào đúng hai bảng Bronze của dự án, dùng lệnh có profile và warehouse tường minh:

```powershell
uv run python -m synthetic_incidents ingest-bronze `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --scenario walkthrough-a `
  --seed 42 `
  --scenario-clock-utc 2030-04-15T14:20:00Z
```

Lệnh kiểm tra schema, tên bảng đích, owner, marker sở hữu và schema cột trước khi tạo bảng hoặc ghi dữ liệu. Nó dùng `MERGE` theo batch, giữ payload gốc cùng SHA-256, và kiểm đọc lại trước khi đánh dấu batch hoàn tất. Xem [hướng dẫn generator và Bronze](docs/synthetic-data-generator.md) để biết điều kiện chạy, giới hạn và cách kiểm tra. Tệp `bronze.sql` chỉ là bản xem trước; không chạy trực tiếp vì sẽ bỏ qua guard ownership.

### Đường notebook Bronze

Code notebook nằm tại `notebooks/bronze_ingest.py` và dùng cùng contract với lệnh trên. Sinh staged fixture local rồi đưa đúng các file trong manifest lên Volume được duyệt ở `bronze_layer` (T22), sau đó chạy notebook với `batch_id`. Notebook kiểm manifest/batch/hash trước, từ chối target hoặc nội dung xung đột trước khi ghi, và replay cùng fixture không nhân bản. Lệnh tạo input local:

```powershell
uv run python -m synthetic_incidents stage-fixture `
  --scenario walkthrough-b `
  --seed 720716 `
  --scenario-clock-utc 2030-04-15T14:20:00Z `
  --traffic-scale 1.05 `
  --output-dir data/generated/staged/YOUR_LOCAL_FIXTURE_DIR
```

Preflight đã xác nhận clock này tạo đúng service/dependency natural key và `source_version` đang có trong Silver; thay seed và traffic scale tạo batch/ID khác mà vẫn giữ topology dùng chung. Ví dụ runtime hoàn tất cả bốn stage, rerun chính xác là no-op và cutoff muộn giữ snapshot cũ. Không tái sử dụng fixture khác đang `PARTIAL`; xem [hướng dẫn notebook](docs/notebook-pipeline.md) để kiểm tra collision, hash và staging không ghi đè.

## Chuẩn hóa Silver trên Databricks

**Đường mặc định:** notebook `notebooks/silver_normalize.py` (chạy trực tiếp hoặc qua `pipeline_run`). Lệnh `normalize-silver` dưới đây chỉ là legacy local verification.

Sau khi Bronze báo batch hoàn tất, chuẩn hóa riêng batch đó bằng profile và warehouse đã chọn:

```powershell
uv run python -m synthetic_incidents normalize-silver `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --batch-id YOUR_BRONZE_BATCH_ID
```

Lệnh chỉ đọc batch đã chỉ định cùng các quan sát Bronze trùng source key/version cần để dedupe hoặc phát hiện xung đột. Trước khi ghi, nó kiểm tra owner, marker và schema của các bảng Silver đích; object không khớp sẽ dừng thay vì bị thay thế. Bản chuẩn hóa giữ lineage và business hash; row nghiệp vụ lỗi được giữ trong `quarantine_record` cùng rule code. Cùng batch chạy lại là idempotent. Xem [hướng dẫn dữ liệu giả lập](docs/synthetic-data-generator.md) để biết trạng thái `PARTIAL`, dữ liệu đến muộn và cách kiểm tra.

### Đường notebook Silver

Notebook Silver đã hoàn tất cho fixture mới với `SILVER_COMPLETE`, không quarantine; service/dependency được dùng lại từ topology hiện có nên không tạo bản sao. Một fixture cũ khác vẫn có nguồn `PARTIAL`; xem [hướng dẫn notebook](docs/notebook-pipeline.md) trước khi tiếp tục batch đó.

## Công bố và truy vấn Gold trên Databricks

**Đường mặc định:** notebook `notebooks/gold_publish.py` (chạy trực tiếp hoặc qua `pipeline_run`). Lệnh `publish-gold` dưới đây chỉ là legacy local verification; `query-gold` chỉ đọc để kiểm chứng.

Sau khi batch Silver báo `SILVER_COMPLETE`, công bố timeline cho một incident với cutoff điều tra rõ ràng:

```powershell
uv run python -m synthetic_incidents publish-gold `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --incident-id YOUR_INCIDENT_ID `
  --diagnostic-cutoff-utc 2030-04-15T14:20:00Z
```

Cutoff và hai biên cửa sổ tùy chọn phải có offset ISO-8601; nếu truyền cửa sổ thì phải truyền cả hai biên, nằm trong incident window và dùng khoảng `[start,end)`. Runner chỉ xét service cùng environment và dependency có hướng đang hiệu lực; evidence phải có `source_available_at_utc <= cutoff`. Bảng Gold chỉ giữ observation cùng lineage về Bronze. Snapshot đã công bố là insert-only; nếu dữ liệu làm thay đổi cùng incident/cutoff, runner dừng để người học dùng cutoff mới thay vì viết lại lịch sử. Một incident/cutoff mới vẫn có thể được thêm vào bảng đã chứa incident khác; xung đột chỉ áp dụng khi snapshot cùng incident/cutoff đã có rows và nội dung thay đổi. Non-incident evidence phải có `incident_evidence_link` khớp incident/source key; cùng environment/service/window không đủ để trộn một case khác vào context. Link cross-batch được phép khi được gắn rõ với incident. CLI in service scope và loại telemetry không có quan sát; không tạo metric zero hay kết luận nguyên nhân.

Đọc timeline và coverage gap đã công bố mà không ghi workspace:

```powershell
uv run python -m synthetic_incidents query-gold `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --incident-id YOUR_INCIDENT_ID `
  --diagnostic-cutoff-utc 2030-04-15T14:20:00Z `
  --max-rows 1000
```

Lệnh đọc yêu cầu snapshot Gold khớp context Silver hiện tại tại cutoff, có thể giới hạn thêm bằng hai biên cửa sổ và dừng nếu vượt số hàng. Câu SQL đọc trực tiếp, ví dụ liên kết alert → service/dependency → metric và truy lại payload Bronze, nằm trong [hợp đồng dữ liệu](docs/synthetic-incident-data-contract.md); quy trình đầy đủ ở [hướng dẫn dữ liệu giả lập](docs/synthetic-data-generator.md).

Thêm `--alert-event-id YOUR_ALERT_EVENT_ID` vào `query-gold` để nối alert với service version và dependency edge hiệu lực, rồi đọc metric theo service/dependency ID. Deployment và incident event vẫn được trả về như evidence riêng trong timeline, tránh join chéo tạo fan-out.

### Đường notebook Gold

Pipeline Gold đã tạo snapshot ban đầu và snapshot cutoff muộn cho fixture mới; snapshot cũ được giữ nguyên và rerun toàn luồng nhận diện mọi stage `ALREADY_COMPLETE`. Corpus mới có năm tài liệu đọc lại đúng hash. Fixture lỗi trước đó vẫn không có Gold/corpus; chi tiết và giới hạn ở [hướng dẫn notebook](docs/notebook-pipeline.md).

## Bàn giao corpus retrieval trên Databricks

**Đường mặc định:** notebook `notebooks/corpus_publish.py` (chạy trực tiếp hoặc qua `pipeline_run`). Lệnh `publish-corpus` dưới đây chỉ là legacy local verification.

Sau khi `normalize-silver` báo `SILVER_COMPLETE`, lưu các tài liệu được phép đọc và xuất manifest cho đúng batch:

```powershell
uv run python -m synthetic_incidents publish-corpus `
  --profile AI-Incident-Commander `
  --warehouse-id YOUR_SQL_WAREHOUSE_ID `
  --batch-id YOUR_SILVER_COMPLETE_BATCH_ID `
  --manifest-version retrieval-v1
```

Lệnh chỉ lấy các version trong `silver_layer.document_version` khớp source của batch Bronze đã chọn; allowlist dương chỉ nhận `RUNBOOK` và `POSTMORTEM`. File UTF-8 bất biến được lưu ở managed Volume `/Volumes/ai_incident_commander/bronze_layer/incident_corpus` theo document ID, document/source version và content hash. `gold_layer.retrieval_document_manifest` ghi URI, content hash, payload hash và lineage tới Silver/Bronze; MERGE chỉ thêm version mới, không ghi đè version cũ.

Chạy lại cùng batch và `--manifest-version` là idempotent. Dùng manifest version mới cho một lần công bố allowlist mới. Consumer retrieval chỉ đọc URI được tham chiếu trong Gold manifest; không quét Volume bằng glob và không tạo index trong bước này. Lệnh dừng nếu Volume không truy cập được hoặc target không vượt ownership/schema guard; không chuyển sang table-backed corpus, `default` hay cloud storage ngoài phạm vi. Dataset/rubric evaluator không thuộc luồng này.

### Đường notebook corpus

Notebook `notebooks/corpus_publish.py` nhận `batch_id`, `manifest_version` và tùy chọn `project_src_path`; chạy bằng Spark session notebook và `dbutils.fs`, không gọi CLI local hoặc SQL Statements API. Notebook đọc batch `SILVER_COMPLETE`, allowlist dương `RUNBOOK`/`POSTMORTEM`, ghi đúng URI content-addressed trong managed Volume với overwrite disabled, đọc lại bytes/hash rồi mới insert-only merge Gold manifest. Replay cùng batch/version giữ file và row cũ; URI ngoài Volume, content conflict, ownership/schema sai hoặc thiếu quyền làm stage dừng. Không đọc staging/evaluator, glob Volume hay tạo index. Notebook/code hiện mới có kiểm thử local; T23 vẫn sở hữu xác minh runtime Databricks.

Tham số, thứ tự guard, kiểm read-back và lệnh test được mô tả trong [hướng dẫn notebook](docs/notebook-pipeline.md#6-chạy-notebook-công-bố-corpus).

## Đọc snapshot allowlist cho retrieval

Notebook `notebooks/retrieval_snapshot.py` nhận `batch_id`, `manifest_version`, fingerprint tùy chọn và `project_src_path`; chỉ đọc đúng cặp khóa đó từ Gold manifest rồi mới đọc từng URI đã allowlist trong managed Volume. Trước khi dùng bytes, notebook kiểm provenance/kind, URI content-addressed, khóa trùng, fingerprint 19 trường, hash và UTF-8; không glob, không đọc Silver làm nội dung thay thế, không ghi nguồn cũ và không in body. Output chỉ là metadata/`document_key` kèm status `VERIFIED`/`PARTIAL` và lý do lỗi.

Chạy và giải thích các guard, mã lý do, replay với `expected_snapshot_sha256` và lệnh test tại [hướng dẫn đọc snapshot](docs/retrieval-snapshot.md). Đây là bước chuẩn bị snapshot cho retrieval, không phải bằng chứng đã chạy notebook trên workspace.

## Baseline lexical retrieval ở mức tài liệu

Notebook `notebooks/retrieval_baseline.py` dùng lại bộ đọc snapshot rồi xếp hạng tài liệu theo số term truy vấn có mặt trong body; metadata không cộng điểm và không có term nào khớp thì trả rỗng. Cấu hình baseline, tie-break, `k`, as-of/filter và ba ca minh họa (literal, rỗng, tài liệu trông đúng nhưng thiếu chứng cứ cụ thể) nằm tại [hướng dẫn baseline](docs/retrieval-baseline.md). Notebook chưa được chạy trên workspace trong bước này; không có kết luận native hay dữ liệu evaluator trong Git.

## Chia tài liệu thành đoạn chứng cứ

Notebook `notebooks/retrieval_chunking.py` dùng lại bộ đọc snapshot rồi chia mỗi tài liệu thành các đoạn theo section hoặc theo ngân sách byte với overlap khai báo. Mỗi đoạn là span byte nửa mở trên đúng bytes đã xác minh; text hash và `unit_id` được tính lại từ span + cấu hình, nên rerun cùng cấu hình giữ nguyên ID/hash. Notebook so baseline tài liệu với chunk trên cùng snapshot, query, cutoff, `k`, filter và ranking, ghi rõ chỉ đơn vị chứng cứ thay đổi và không tính metric chất lượng. Cấu hình, widget, điều kiện rerun và các ca test nằm tại [hướng dẫn chunking](docs/retrieval-chunking.md). Notebook chưa được chạy trên workspace trong bước này.

## Chiếu metadata lên đoạn chứng cứ

Notebook `notebooks/retrieval_metadata.py` chiếu có chủ đích service/topic/kind, mốc khả dụng/hiệu lực, version và provenance từ manifest đã allowlist lên từng chunk. `service_id` nullable giữ nghĩa "không gắn service" (`service_binding = UNASSIGNED`), hai revision cùng `document_id` không trộn lineage và bước chiếu không đổi rank/điểm của chunk search. Cấu hình trường, guard và các ca kiểm nằm tại [hướng dẫn chiếu metadata](docs/retrieval-metadata.md). Notebook chưa được chạy trên workspace trong bước này.

## Chuẩn bị nguồn Delta cho đường AI Search có điều kiện

Notebook `notebooks/retrieval_delta_source.py` dựng bảng Delta đoạn **do dự án sở hữu** từ đúng snapshot/chunk/metadata đã xác minh, với khóa `unit_id` duy nhất, cột đồng bộ tối thiểu, yêu cầu CDF theo loại endpoint và guard chặn trộn snapshot/cấu hình hoặc query khi index chưa sync đúng version. Mặc định là dry run; notebook không tạo endpoint/index, không sync, không gọi embedding hay query, và không sửa nguồn S02. Quy trình, widget, mã lỗi và giới hạn nằm tại [hướng dẫn nguồn Delta](docs/retrieval-delta-source.md). Chưa có bảng/index hay runtime native nào được tạo hoặc xác minh trong bước này.

## Chạy hoặc tiếp tục toàn pipeline bằng notebook

`notebooks/pipeline_run.py` là điểm vào mặc định cho cả bốn stage. Notebook chạy các notebook cùng thư mục theo thứ tự Bronze → Silver → Gold → corpus qua `dbutils.notebook.run`, không tạo hoặc giả định Jobs/Workflows. Một request cố định `batch_id` (Bronze/Silver/corpus), `manifest_version` (corpus) và incident/cutoff/window (Gold); mọi stage dùng target FQN cố định của dự án.

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Batch staged fixture/Bronze đã upload ở T22. |
| `incident_id` | Có | Incident cho snapshot Gold. |
| `diagnostic_cutoff_utc` | Có | ISO-8601 có offset UTC. |
| `window_start_utc`, `window_end_utc` | Không | Đi cùng nhau; cửa sổ `[start,end)` cho Gold. |
| `manifest_version` | Có | Version allowlist retrieval của corpus. |
| `project_src_path` | Không | Thư mục `src` đồng bộ cùng notebook. |

Tiến độ được suy ra từ output bền vững: status batch Bronze/Silver trong `bronze_layer.ingest_batch`, snapshot trong `gold_layer.incident_timeline`, và manifest + file content-addressed của corpus. Stage đã hoàn tất được bỏ qua, không ghi lại; stage lỗi dừng luồng; `COMPLETE` chỉ xuất hiện sau khi cả bốn stage được đọc lại. Khi lỗi, notebook in JSON `status: FAILED`, `failed_stage`, các stage đã chạy/đã hoàn tất, rồi raise. Chỉ chạy lại cùng widget sau khi nguyên nhân đã sửa và các row bền vững đã được kiểm tra. Một lần chạy batch mới đã ghi Bronze manifest/source nhưng dừng trước `BRONZE_COMPLETE`: đọc lại các row cho thấy `scenario_clock_utc` đến từ Spark dưới dạng `datetime` không có timezone, trong khi validator yêu cầu timestamp có offset. Chưa có resume, Silver, Gold, corpus hoặc `COMPLETE` cho batch này.

Tham số, bảng bằng chứng tiến độ và hành vi lỗi đầy đủ ở [hướng dẫn notebook](docs/notebook-pipeline.md#7-chạy-toàn-luồng-bằng-một-notebook).

### Legacy local verification

Các lệnh `ingest-bronze`, `normalize-silver`, `publish-gold`, `publish-corpus` và `query-gold` vẫn tồn tại để kiểm thử adapter hoặc đọc chẩn đoán qua SQL Warehouse; chúng **không phải** đường vận hành chính và không thay bằng chứng notebook runtime. Lệnh `run-pipeline` cũ đã được bỏ để không còn hai đường orchestration cạnh tranh.

Trước khi stage fixture, chạy cổng validate cấu trúc local `validate-fixtures` để kiểm tra định danh, số lượng, tham chiếu, khoảng thời gian, đơn vị, ngân sách chunk và rò rỉ nhãn trên plan đã sinh mà không cần workspace; lệnh ghi báo cáo không chứa body/ground truth với một verdict PASS/FAIL duy nhất. Cách chạy và danh sách kiểm tra ở [hướng dẫn notebook](docs/notebook-pipeline.md#11-validate-cấu-trúc-local-cho-fixture-v1-và-fleet-v2).


## Ghi chú phạm vi

- Kết quả xác thực từ máy local không thay thế cho bằng chứng chạy từ runtime đích trên Databricks (ví dụ Databricks Apps hoặc Serverless Notebook/Job).
- Chi tiết trạng thái khả thi và các giới hạn quan sát được trên workspace Free Edition được cập nhật tại [docs/sprint-plans/sprint-1.md](docs/sprint-plans/sprint-1.md).
