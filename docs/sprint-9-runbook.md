# Runbook Sprint 9 — baseline live, ma trận gate và lệnh mở lại

Runbook tracked này là đường tới baseline Sprint 9 cho người nhận checkout: pin/SHA/entrypoint, ma trận gate trung thực và điều kiện + lệnh mở lại từng nhánh. Nội dung đã lọc — không chứa raw evidence, nhãn scorer hay nội dung dữ liệu; mọi số đo chi tiết nằm trong hồ sơ lượt chạy trên workspace/Volume, không chép vào repo. Đường chạy hiện hành theo [luật thực thi](../.agents/rules/execution-evidence.md): chỉ chạy từ Databricks Git folder đã đối chiếu SHA, bằng profile tường minh; không chạy nghiệp vụ từ local.

## 1. Pin và entrypoint

- Git folder repo `374051229431632`, branch `main`; luôn đối chiếu SHA bằng `repos get` trước khi chạy (lệnh ở mục 4). Profile: `AI-Incident-Commander`.
- Lineage SHA đã chốt: pipeline v2 `27fbfd2da7d3cece2e29c40eb8559cd5cd7b68e629871f5d21da1defcb72b5b1`; scorer verdict `5a5ca997b66f03a57045df95b2367995334d97d41451c226ffd9cf5d1eae9293`; lượt rerun đóng dùng Git folder `277794264a5f1cc8bbc53021be1aeba5cf848bb002ad189e7dbd6c486020c821`; commit docs sau đó (`dc2385e…`) chỉ đổi docs trên nền `2777942…`, không đổi entrypoint; producer tái hiện F1 tại `90fcfe3caa1b79a3dab8050717b2076ad387595c62e529133e1cccce3a181e08`.
- Freeze fleet v2: `freeze_id=93b85edf39458bf3cc9c9f83976eb5c473f6649a14e3ad29fa5dcaa865eeac9e`, `case_set_sha256=81909c2b4348a47504a9b72c8acfc31eea7cc9cabecabc06266dd12492ac536e`, `k=3`; snapshot `374f9c9e492deb1142878ac5900f2e6d8ae0662f7a9e6059fda2c60cc2d1bd11`; batch v2 `batch-8399001a8aa1aa51d0e2d7ba`, manifest `retrieval-corpus-v2` (108 documents), chunks 888.
- Entrypoint trong Git folder (`notebooks/`): `raw_generate.py`, `pipeline_run.py`, `fleet_pipeline_run.py`, `fleet_bundle_producer.py`, `fleet_scorer_run.py`, `retrieval_baseline.py`, `agent_investigation.py`, `investigation_memory.py`, `context_compaction.py` (cùng các notebook publish/ingest của từng stage). Job đã pin ở mục 4: lấy `notebook_params` từ `jobs get` của chính job, không bịa params.
- Warehouse SQL: `0ece8c3a3b000035` (Statement Execution API v1); Genie space `01f1f53c5c901189b7c868ce850ba89d`; catalog `ai_incident_commander.{bronze_layer,silver_layer,gold_layer}`.

## 2. Ma trận gate (trung thực — không nâng trạng thái)

| Nhánh | Gate cuối | Căn cứ chốt |
|---|---|---|
| S01 preflight | **PASS** | Kiểm kê + preflight + cutover/source probe đạt trong phạm vi đã ghi |
| S02 pipeline v1 | **PASS** | Complete idempotent; rerun `ALREADY_COMPLETE` cả 4 stage |
| S03 retrieval lexical | **PASS cho lexical** | Snapshot VERIFIED; rerun khớp pin từng trường |
| S03 native AI Search | **GAP-BLOCKED** | Endpoint ONLINE nhưng 0 index resolve được; native giữ TẮT (`NOT_VERIFIED`) |
| S04 single-agent | **PARTIAL — FAIL có điều kiện ở ca A** | Các ca thiếu chứng cứ/denied/preloaded PASS; follow-up cùng phiên FAIL publish ở cả 3 lượt hợp lệ |
| S05 fleet v2 + gate dữ liệu | **Pipeline PASS; gate định lượng dev FAIL có điều kiện** | Pipeline/snapshot/freeze PASS; **dev k=3: 7/15 ngoài dải {8..12}**; holdout 10/15 báo riêng, không cứu dev |
| S06 SQL chuẩn | **PASS trừ correction — FAIL có điều kiện** | Ca rõ/thiếu/gate/replay/unit/grain PASS; **correction trước/sau cutoff FAIL trên Gold** ở cả hai cutoff |
| S06 Genie | **PASS cho các lượt đã hỏi; không claim *verified*** | Các lượt đã hỏi khớp benchmark; UI chưa hiển thị tín hiệu verified; hai ca deploy/alias chưa có benchmark live |
| S07 memory Lakebase | **GAP-BLOCKED ở cổng preflight** | Auth serverless-notebook-SP → Lakebase FAIL (`SERVER_CLOSED`, direct+pooled) sau khi TLS qua; giả thuyết sai-user đã loại trừ bằng quan sát (run `776243717590522`: `user` = đúng applicationId). Đường notebook-SP không phải đường support — **chưa đạt end-to-end qua memory; reopen duy nhất là App binding ở S13** |
| S08 compaction | **PASS có điều kiện một phiên; độ ổn định là GAP** | Một phiên TRIM publish PASS; lượt lặp TRIM lật sang `CITATION_REJECTED`; oracle đóng băng và checkpoint đã verify vẫn GAP |

Không nhánh nào được nâng trạng thái nhờ lượt rerun đối chiếu: các nhánh deterministic giữ nguyên kết quả, các nhánh FAIL/GAP giữ nguyên nhãn trên.

## 3. Điều kiện mở lại từng nhánh (thống nhất)

| Nhánh | Điều kiện mở lại | Bước đầu tiên |
|---|---|---|
| S07 memory (T11) | App thật bind Lakebase bằng resource `postgres` (quyết định App-first S10) | Preflight App SP → session A ghi checkpoint thật → session B sạch đọc/verify/resume; không rerun notebook-SP, không thử bằng admin |
| S03 native AI Search | Có index resolve được trên endpoint và quyền sync/query trong quota | Tạo/sync index cho corpus v2 rồi chạy lại nhánh native; lexical PASS không thay thế |
| S04 follow-up (ca A) | Thiết kế lại ngân sách follow-up là quyết định task riêng | Một phiên mới với budget đã pin lại; kỳ vọng publish hoặc FAIL-closed có lý do đo được |
| S05 gate dev k=3 | **Dev chạy lại trên cùng freeze `93b85edf…`** sau khi sửa retrieval/ranking ở task chất lượng riêng; **holdout tương lai bắt buộc freeze mới** — bộ holdout đã báo cáo coi như burned, cấm tái mở trên cùng freeze | Dev: producer dev → scorer dev trên freeze cũ; holdout: chỉ mở sau freeze mới khóa |
| S06 correction trên Gold | Quyết định publish record đã sửa vào `incident_timeline`, hoặc quyết định đặc tả correction metric không thuộc bề mặt Gold | Task riêng ở bước Gold publish; sau đó chạy lại cặp cutoff của T09 |
| S06 Genie verified + deploy/alias | UI thực sự hiển thị tín hiệu verified; có anchor deploy + benchmark live | Hỏi lại trong phiên Genie sạch khi UI có tín hiệu; pin anchor trên Gold mới trước khi hỏi |
| S08 độ ổn định + oracle | Cohort lặp ≥2 phiên cho thấy publish ổn định (hoặc chấp nhận tỉ lệ); oracle đóng băng trong vùng scorer; checkpoint thông sau khi cổng memory mở | Lặp `run_modes` với cùng pin; đóng băng oracle rồi chấm lại bằng SP |
| SQL `.sql` versioned | Quyết định của Main về việc materialize template chuẩn thành file trong Git folder | Tạo file từ đặc tả SQL chuẩn, chạy lại bộ ca từ file đó |

## 4. Lệnh mở lại

Đọc SHA Git folder và params của job đã pin trước mọi lượt (params lấy từ `jobs get`, không chép tay):

```bash
databricks --profile AI-Incident-Commander repos get 374051229431632 --output json
databricks --profile AI-Incident-Commander jobs get <job_id> --output json
databricks --profile AI-Incident-Commander jobs run-now --json '{"job_id":<job_id>,"notebook_params":{...}}' --no-wait --output json
databricks --profile AI-Incident-Commander jobs get-run <run_id> --output json
databricks --profile AI-Incident-Commander jobs get-run-output <task_run_id> --output json
```

Job đã pin theo nhánh: raw v1 `270362554967197` / raw v2 `69310637112142`; pipeline v1 `967615445444651`; retrieval baseline `143680462196064`; fleet pipeline `419898211204672`; fleet snapshot `952633885320859`; agent `965851362086584`; memory preflight `1101707887335526` (lịch sử notebook-SP — không dùng để mở lại T11; đường mở lại duy nhất là App binding S13 theo §3); compaction zone_check `653802922064783`, `run_modes` `983783560220965`. Trên UI mở job theo run ID trên host workspace đích (dạng `…#job/<job_id>/run/<run_id>`).

### 4.1 Fleet: tái hiện freeze/verdict từ producer Git folder (F1)

Thứ tự tròn đã tái hiện freeze khớp từng ký tự và verdicts 7/15 (dev) + 10/15 (holdout) tại SHA producer `90fcfe3…`:

| Bước | Job | Run |
|---|---|---|
| Producer dev | `709400317074447` | `240626527529670` |
| Scorer dev (SP, `open_holdout=false`) | `508746640160893` | `289632550919668` |
| Producer holdout | `145219484399329` | `230310662700210` |
| Scorer holdout (SP, `open_holdout=true`) | `222783528882277` | `845335241627546` |

```bash
databricks --profile AI-Incident-Commander jobs get-run 240626527529670 --output json
databricks --profile AI-Incident-Commander jobs get-run 289632550919668 --output json
databricks --profile AI-Incident-Commander jobs get-run 230310662700210 --output json
databricks --profile AI-Incident-Commander jobs get-run 845335241627546 --output json
databricks --profile AI-Incident-Commander fs cat /Volumes/ai_incident_commander/scorer_only/verdicts/t08-dev-retrieval/verdict.json
databricks --profile AI-Incident-Commander fs cat /Volumes/ai_incident_commander/scorer_only/verdicts/t08-holdout-retrieval/verdict.json
```

Mở lại gate dev: sửa retrieval/ranking ở task riêng, regenerate dev projection bằng producer Git folder trên **cùng freeze** rồi chấm dev như trên. Holdout đã báo cáo ở lượt tái hiện này coi như **burned**: muốn gate holdout mới phải khóa freeze mới trước, không tuning rồi tái mở bộ này. Bundle sau producer holdout ở trạng thái projection holdout — chấm dev luôn phải regenerate dev projection trước (scorer có guard từ chối chạy dev khi projection holdout đang hiện diện).

### 4.2 SQL đối chứng (warehouse, Statement API v1)

```bash
databricks --profile AI-Incident-Commander api post /api/2.0/sql/statements --json '{"warehouse_id":"0ece8c3a3b000035","statement":"SELECT 1","wait_timeout":"30s","disposition":"INLINE","format":"JSON_ARRAY"}' --output json
```

## 5. Ranh giới

- Không chạy lại guide lịch sử bằng lệnh local trong thân guide; các guide sprint là hồ sơ đối chiếu, đường chạy hiện hành là mục 4 ở trên.
- Cutover S10 (2026-12-13): probe SQL MCP của T01 giữ vai trò lịch sử — không sync/rerun, không dùng SQL tùy ý làm đường nghiệm thu. Tool là UC function `ai_incident_commander.gold_layer.read_incident_timeline_v1`; managed MCP chỉ nghiệm thu trên App ở S13 (xem [kế hoạch S10 §S13](sprint-plans/sprint-10.md#s13--tích-hợp-live-trên-một-appdab)). Dispatcher S09 giữ làm baseline/default.
- Chấm đáp án: đường hiện hành là scorer trên Databricks (`fleet_scorer_run.py`, mode `contract_check`) chạy từ Git folder dưới scorer SP, đọc bundle đã khóa (freeze/labels/producer) trong vùng `scorer_only` và ghi verdict đã lọc vào `verdicts`; hướng dẫn chấm local/`data/`, upload harness rời và bản lọc local không còn là đường chạy hay nguồn cho scorer. Producer thiếu output theo từng claim thì báo chưa chấm (`NOT_SCORED_*`), không gán 0 cho đáp án không tồn tại. Harness đo cặp giữ vai trò đo/đọc đối chứng, không thay evaluator.
- Không chép raw evidence, nhãn scorer, corpus hay ground truth vào repo — runbook này chỉ chứa pin, nhãn gate tổng hợp và lệnh mở lại.
- Mọi thay đổi số/verdict phải đến từ lượt chạy thật trên compute từ Git folder đã pin và được ghi ở hồ sơ lượt đó; runbook không tự nâng trạng thái.
