# Tái tạo điều tra sự cố từ notebook Databricks

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Replay dùng source từ Git folder và Gold/corpus của pipeline mới, không dùng demo synthetic observation, dữ liệu hay output local làm chứng cứ. Xem [luật hiện hành](../.agents/rules/execution-evidence.md) và [chốt baseline S09](../artifacts/sprint-9/t13-close/closeout.md) (ma trận gate + lệnh mở lại từng nhánh).

> **Trạng thái hiện tại:** T14 chưa đạt kiểm chứng end-to-end vì evidence sanitized mới nhất ghi nhận một Gold `HIT` đã giao, sau đó `ERROR` / `INVALID_ANSWER`; không có câu trả lời được publish hay citation pass. Các probe trước đó từng dừng ở `OUTPUT_TRUNCATED` hoặc `PAYLOAD_LIMIT`; không gộp các phân loại khác nhau thành một nguyên nhân. T15 giữ native retrieval **tắt**; `ONLINE`/`ready` không chứng minh cutoff/as-of. Demo hai ca present/missing, follow-up, mở lại trace và UI evidence chưa được xác minh hoàn tất. Hướng dẫn mô tả code và cách tự làm lại; không thay bằng chứng runtime.
>
> Hãy phân biệt **Đã quan sát** (được hồ sơ sanitized xác nhận), **Có trong code** (chưa chứng minh chạy ở runtime), **Hướng dẫn** (cần tự làm lại) và **Chưa xác minh**. Một notebook/job `SUCCESS` tự nó không chứng minh đã gọi model, dùng tool, đọc đúng dữ liệu hay ghi trace.

Tài liệu nối [README](../README.md), [hợp đồng điều tra](agent-investigation-contract.md), [hợp đồng chứng cứ retrieval](retrieval-evidence-contract.md), [hướng dẫn notebook entrypoint](notebook-investigation-entrypoint.md), [kịch bản smoke synthetic](smoke-scenario-preparation.md), [trace an toàn](safe-trace-recording.md) và [runbook Git sync](git-sync-runbook.md). Đây là lớp hướng dẫn thực hành; các tài liệu contract vẫn là nguồn chuẩn cho schema và bất biến.

## 1. Điều kiện, quyền và chi phí — dừng trước khi chạy

Trước khi bật `run_probe`, người phụ trách phải duyệt rõ:

- identity thực thi notebook và quyền đọc đúng nguồn Gold/corpus trong Unity Catalog;
- model route/provider, secret scope/key **chỉ dưới dạng tên tham chiếu**, egress tới route và quota có sẵn;
- dữ liệu được phép gửi tới provider, retention/log policy và giới hạn chi phí;
- snapshot/manifest/cutoff, scope, cửa sổ, validity policy và fingerprint cần pin;
- trace sink, quyền đọc/ghi, retention, autolog/debug settings và điều kiện export — nếu trace export được yêu cầu.

Secret value không được đặt trong widget, notebook, source, job JSON, log, artifact hay chat. Cấp credential chỉ qua cơ chế secret được duyệt; notebook chỉ nhận `secret_scope` và `secret_key`. Output redaction không thay thế ACL. Không coi `.env` là đường cấp phát mặc định hoặc upload cả file; nếu owner cần chuyển credential đã được duyệt từ local source, chỉ dùng prompt/stdin như mục dưới. Không đổi provider, không dùng proxy/tunnel và không nới egress/quota để vượt guard.

### Provisioning secret cho notebook (chủ sở hữu thao tác; ngoài repo)

Không đọc, ghi lại hoặc gửi secret value cho trợ lý. Chủ sở hữu tự provision qua workspace/terminal đã được duyệt. Dùng một **scope riêng** dành cho ứng dụng, chỉ chứa key đã duyệt; quyền `READ` áp dụng cho mọi key trong scope, không tách theo key. Databricks khuyến nghị scope theo role/application; scope/key names không phải secret value.

```powershell
databricks secrets create-scope <SCOPE> --profile <PROFILE>
databricks secrets put-acl <SCOPE> <NOTEBOOK-PRINCIPAL> READ --profile <PROFILE>
databricks secrets put-secret <SCOPE> <KEY> --profile <PROFILE>
```

Trên Windows PowerShell, chạy lệnh `put-secret` ở trên; CLI nhận single-line value tại interactive prompt, tách khỏi command line/history. Đây là lựa chọn đơn giản: chỉ nhập trong terminal riêng, không ghi transcript/screen capture. CLI cũng nhận secret qua stdin. Nếu owner cần lấy secret từ local source, parser được duyệt phải chạy trong tiến trình kiểm soát và chuyển chính xác UTF-8 bytes qua stdin; không để value trong argv/history/log/file, không dùng `echo $secret | ...`, không dùng `--string-value`, `--bytes-value` hoặc inline JSON. Không bao giờ upload cả `.env`; local `.env` không phải default learner workflow.


Trước khi ghi, xác nhận tên scope/key đích và kiểm tra key mới chưa tồn tại; `put-secret` sẽ **ghi đè** key trùng theo Databricks CLI `put-secret --help`. Nếu key đã tồn tại hoặc scope không chuyên biệt, dừng để owner duyệt thay vì overwrite/nhét vào scope dùng chung. Scope `READ` bao trùm mọi key trong scope; vì vậy dùng scope riêng chỉ chứa key được duyệt và chỉ cấp `READ` cho đúng notebook execution principal đã xác minh. Không suy identity notebook từ CLI profile hay job creator. Nếu không thể đặt và kiểm scope ACL hẹp do quyền/workspace plan, dừng và nhờ workspace owner/admin cấu hình — không mở quyền toàn workspace để unblock.

Xác minh chỉ metadata/tên, không đọc value:

```powershell
databricks secrets list-scopes --profile <PROFILE>
databricks secrets list-secrets <SCOPE> --profile <PROFILE>
databricks secrets get-acl <SCOPE> <NOTEBOOK-PRINCIPAL> --profile <PROFILE>
```

Notebook dùng đúng hai **widget name** (`secret_scope`, `secret_key`); runtime resolver gọi `dbutils.secrets.get(scope, key)` lúc probe cần credential. Đây là Databricks secret lookup trong notebook runtime, không phải dependency trong Environment, không phải Spark/model-serving environment variable và không phải Model Serving deployment. Redaction không thay ACL. Nếu reference thiếu, notebook phải dừng fail-closed (`SECRET_REF_MISSING`), không dùng key dự phòng/provider khác.

Khi rotate, tạo/thay credential theo quy trình của provider; kiểm tra target key và thực hiện precheck absent cho key mới. `put-secret` overwrite key hiện hữu theo tài liệu CLI; vì vậy rotation cùng key chỉ làm khi owner chủ ý. Cập nhật value qua stdin/prompt, chạy tối đa một probe đã duyệt để xác nhận ref mới hoạt động, sau đó revoke credential cũ ở provider. Nếu ref bị thiếu/không hợp lệ, kỳ vọng fail-closed; không gửi lại credential cũ để “test”. Ghi ngày, scope/key names và kết quả phân loại, không ghi value. Rotation không phải lý do lặp probe vô hạn.

Nguồn chính: [Databricks CLI `secrets` commands](https://docs.databricks.com/aws/en/dev-tools/cli/reference/secrets-commands) (prompt/stdin, `put-secret` overwrite, scope ACL) và [Workspace secret scopes](https://docs.databricks.com/aws/en/security/secrets/workspace-secret-scopes) (scope-wide permissions, ACL và redaction). Scope/ACL write là thao tác người có quyền; tài liệu này không thực hiện hoặc khẳng định đã cấp quyền cho lần chạy mới.


`budget_profile=probe` là preset thử nghiệm nhỏ (2 vòng và 2 tool call mỗi turn,
4 call trong cả session, payload 65.536 byte và 30 giây mỗi turn). Chọn `custom`
để dùng các widget giới hạn có thể chỉnh; mặc định là 12 vòng, 24 call mỗi turn,
48 call mỗi session, payload 262.144 byte, tối đa 300 giây mỗi turn và timeout
20 giây cho mỗi request model. Đây là trần vận hành, không phải mục tiêu chất
lượng hay cam kết chi phí. Giá trị custom phải nằm trong phạm vi widget (vòng
1–64, call/turn 1–256, call/session 1–1.024, payload 1–1.048.576 byte, timeout
1–3.600 giây); giới hạn session phải đủ ít nhất một turn và timeout request không
được vượt timeout turn. Mặc định core rộng hơn preset probe; vẫn giữ các guard
payload, kích thước response, provider và wall-clock. Không có trần token do ứng
dụng tự đặt hay trần chi phí suy đoán. Chủ sở hữu vẫn cần duyệt route, identity,
dữ liệu, quota và spend; nếu guard dừng run, chỉ xem output đã lọc và chỉ đổi
setting sau khi được duyệt lại.

## 2. Đồng bộ và kiểm snapshot code

Làm theo [Git sync runbook](git-sync-runbook.md) từ repo đã được ủy quyền; không coi SHA trong tài liệu hay artifact cũ là ref hiện tại.

1. Chốt commit SHA đầy đủ được phép chạy. Kiểm tra root repo, branch, `HEAD`, `git status`, remote và quan hệ local với `origin/main`; rà outgoing content để chắc không có `data/`, evaluator riêng, secret hay media.
2. Chỉ khi clean, không diverged và có quyền push: đồng bộ local → GitHub theo quy trình đã duyệt. Không force/reset/clean/stash hoặc ghi đè trạng thái chưa hiểu.
3. Cập nhật Databricks Git folder theo branch đã duyệt, không discard workspace changes. Đọc lại trạng thái repo và xác nhận branch + full SHA khớp cả ba nơi.
4. Xác nhận notebook `notebooks/agent_investigation.py`, `requirements.txt` và `src/incident_investigation/` cùng thuộc snapshot đó; xác nhận notebook được nhận diện dạng Python notebook. Nếu bất kỳ ref, status, file/hash hay quyền nào lệch, dừng.

T13 evidence ghi nhận sync snapshot đã qua đối chiếu; đó là bằng chứng lịch sử cho snapshot khi ấy, không thay preflight của lần chạy mới. Không đẩy thêm thay đổi chỉ để làm cho ba nơi có vẻ khớp.

## 3. Mở notebook sạch và cài dependency

Mở `notebooks/agent_investigation.py` bên trong Git folder đã kiểm tra, dùng session/compute Serverless sạch theo chính sách workspace. Trong Environment → Dependencies, khai báo requirements từ đúng Git folder, ví dụ:

```text
-r /Workspace/Users/<authorized-user>/<git-folder>/requirements.txt
```

Apply dependency và khởi động lại Python process/cell theo UI nếu yêu cầu. Không thay placeholder bằng đường dẫn người dùng khác và không chép credential vào Environment. `requirements.txt` của entrypoint là nguồn dependency; Spark và `dbutils` do Databricks runtime cung cấp. T14 đã quan sát một lần cài requirements trong environment Serverless và import thành công `mlflow.pyfunc.ResponsesAgent` cùng `mlflow.types.responses`, nhưng lần chạy đó không qua secret gate và không chứng minh các điều kiện khác của runtime.

Notebook dò `src/` đồng thời với file notebook; `project_src_path` chỉ cần khi autodiscovery không tìm package trong Git folder. Import failure hoặc `PROJECT_SRC_NOT_FOUND` là lý do dừng để kiểm SHA/path, không phải lý do thêm package hay đường dẫn tùy tiện.

## 4. Chọn snapshot và cấu hình notebook

`scope_config_json` rỗng dùng fixture neutral có sẵn trong notebook; đó là cấu hình synthetic để kiểm bootstrap, **không phải snapshot Gold live**. Một lần điều tra live cần truyền scope mapping đã được xác minh, pin tường minh `batch_id`, `manifest_version`, `diagnostic_cutoff_utc`, cửa sổ, fingerprint và các cấu hình retrieval theo contract. Không chọn "latest" và không sửa scope giữa các chiến lược context hoặc follow-up.

Khi bật `prove_public_read`, chọn một scope synthetic **đã được pipeline
publish** thay vì giả định fixture neutral có snapshot live. Xác minh incident
và cutoff chính xác bằng truy vấn đọc; ví dụ CLI giới hạn số hàng:

```powershell
uv run python -m synthetic_incidents query-gold `
  --profile AI-Incident-Commander `
  --warehouse-id <approved-warehouse-id> `
  --incident-id <published-incident-id> `
  --diagnostic-cutoff-utc <exact-ISO-8601-cutoff>
```

`query-gold` trả observation rows; chỉ dùng dữ liệu synthetic được phép và không
chép observation/raw logs vào artifact. Khi chỉ cần xác nhận publication, dùng
SQL aggregate `COUNT(*)` cùng `source_name`/`source_batch_id` trên cùng bảng
`ai_incident_commander.gold_layer.incident_timeline`, với đúng `incident_id` và
cutoff; không chọn “latest” hoặc thử cutoff rộng hơn. Notebook tự kiểm tra cùng
exact pair trước model, pin fingerprint và chặn nếu snapshot vắng mặt; thay đổi
snapshot giữa preflight và call tạo `SNAPSHOT_DRIFT`. Không có thao tác publish
hoặc sửa dữ liệu trong probe.

Các widget hiện có trong `notebooks/agent_investigation.py`:

| Widget | Mặc định | Cách dùng / ranh giới |
| --- | --- | --- |
| `run_probe` | `false` | Công tắc rõ ràng; `false` chỉ kiểm cấu hình và trả `PROBE_NOT_RUN`, không gọi model. Chỉ bật sau khi toàn bộ điều kiện ở §1–3 đạt. |
| `run_follow_up` | `false` | Chỉ bật cho follow-up cùng phiên sau probe đã chạy; không đổi incident, scope, cutoff hay session. |
| `context_strategy` | `PRELOADED` | Chọn `PRELOADED` hoặc `ON_DEMAND`; phép so sánh giữ nguyên scope, snapshot, cutoff, cấu hình và budget, chỉ khác thời điểm giao context. |
| `budget_profile` | `probe` | Preset nhỏ 2 rounds/2 calls mỗi turn/4 calls mỗi session; `custom` dùng sáu giới hạn có thể chỉnh bên dưới. Không ép cap 1/1. |
| `max_rounds` | `12` | Chỉ dùng với `custom`; 1–64 bước model mỗi turn. |
| `max_tool_calls` | `24` | Chỉ dùng với `custom`; 1–256 tool call mỗi turn. |
| `max_session_tool_calls` | `48` | Chỉ dùng với `custom`; trần tích lũy của dispatcher cho turn đầu và follow-up, 1–1.024, tối thiểu bằng `max_tool_calls`. |
| `max_payload_bytes` | `262144` | Chỉ dùng với `custom`; trần payload mỗi turn, 1–1.048.576 byte. |
| `wall_clock_timeout_s` | `300` | Chỉ dùng với `custom`; thời gian tổng mỗi turn, 1–3.600 giây. |
| `model_request_timeout_s` | `20` | Chỉ dùng với `custom`; timeout HTTP từng request, 1–3.600 giây và không vượt timeout turn. |
| `run_id` | rỗng | ID run được cấp trước khi chạy, không chứa dữ liệu riêng. |
| `model_adapter_config_id` | rỗng | Tên cấu hình route đã duyệt, không phải credential. |
| `secret_scope`, `secret_key` | rỗng | Tên tham chiếu Databricks Secret; không bao giờ truyền secret value. |
| `trace_sink_id` | rỗng | Khi bật bridge đã duyệt, phải là `mlflow-experiment:3151670112221752`; sink khác bị từ chối. |
| `trace_export_approved` | `false` | Assertion vận hành, không tự bật filter hay cấp quyền; chỉ bật sau T12 PASS/checkpoint, sync và ủy quyền T17. |
| `trace_sdk_logging_disabled` | `false` | Chỉ xác nhận `true` khi mọi MLflow SDK/autolog tích hợp đã tắt. |
| `trace_raw_dump_disabled` | `false` | Chỉ xác nhận `true` khi debug/raw dump đã tắt; thiếu xác nhận thì bridge dừng. |
| `question` | rỗng | Câu hỏi user; rỗng dùng câu neutral synthetic. Câu hỏi là dữ liệu không tin cậy, không thể đổi scope. |
| `scope_config_json` | rỗng | Mapping scope đã validate; rỗng dùng fixture synthetic, không đại diện dữ liệu live. |
| `project_src_path` | rỗng | Override tùy chọn tới `src/` trong Git folder khi autodiscovery không tìm được package. |

Trace export chỉ được cấu hình sau khi `install_approved_mlflow_export()` đã cài
filter client-side cho experiment `3151670112221752` và bật MLflow tracing. Chỉ bật
các cờ export sau T12 review PASS, exact-snapshot checkpoint, sync T13 và ủy quyền
T17; local test không ghi trace/artifact lên workspace. Export projection T10 dùng
`MlflowExperimentTraceSink` trong run caller-owned ở đúng experiment; artifact giữ
liên kết call/result/evidence/citation nhưng không có body. Mục tiêu 30 ngày là xóa
thủ công khi được phép; không có TTL tự động.

Để tái tạo điều tra, chọn `custom` và ghi lại đủ sáu giá trị cùng scope/snapshot
đã pin và adapter config. Mặc định hiển thị cho phép nhiều vòng hơn preset probe
nhưng vẫn có trần; hãy điều chỉnh theo thử nghiệm đã duyệt, không xem mặc định là
mục tiêu chung cho mọi workload. `run_follow_up=true` dùng chung session cap nên
cần để đủ call cho cả hai turn. Giới hạn cao không đảm bảo có câu trả lời cuối:
payload, citation, provider và timeout guard vẫn dừng run khi chạm trần.

`max_tool_calls` và `max_session_tool_calls` chỉ có hiệu lực ở profile `custom`;
chọn cap theo probe đã duyệt và giữ tổng session không nhỏ hơn mỗi turn. Không
đổi production limits để bù cho scope chưa publish.

Trước khi gửi run, xác nhận người vận hành đọc được Jobs `get-run` và
`get-run-output` trên profile/identity đã duyệt. Sau run, lưu run/task IDs,
start/end times, trạng thái, exact closed `reason_codes`, paired call ID,
`gated_in`/`delivered`, số source calls và projection proof; so sánh arguments
trong bộ nhớ theo key/type/value rồi chỉ giữ `argument_checks` (type và kết quả
per-key) đã redacted, không ghi argument values. Không lưu credentials, raw
answer/evidence hoặc payload model. Nếu output/log endpoint không truy cập được,
dừng trước lần probe tiếp theo.

`native_retrieval` không phải widget bật/tắt ở notebook: scope notebook giữ native off. Không thêm native bằng tay, không coi index readiness là as-of evidence.

## 5. Probe, hai ca và follow-up

Trình tự code đã thiết kế: validate một request user → entrypoint/session → một tool loop → dispatcher chỉ đọc → ghép tool result theo call ID → citation gate → `ResponsesAgentResponse`. `ResponsesAgent` ở đây là giao diện client/agent của MLflow; route model bên dưới là adapter riêng. Nó không tự tạo endpoint, Model Registry, Agent Runtime hay Model Serving deployment.

Ở widget panel, chỉ bật probe sau khi hoàn tất preflight §1–4, đã chọn scope/
snapshot và route được duyệt. Giữ `native_retrieval=false` theo cấu hình notebook
và `trace_export_approved=false` nếu chưa có permit/sink đã kiểm; chọn `custom`,
ghi lại sáu budget values và xác nhận session cap đủ cho follow-up. Sau đó đặt
`run_probe=true`; chỉ đặt `run_follow_up=true` khi muốn chạy thêm câu hỏi trong
cùng session với cùng scope. Không dùng preset `probe` như cấu hình workload:
nó cố ý nhỏ để thử nghiệm có giới hạn. Mọi giá trị, scope, snapshot và adapter
config cần được giữ lại để có thể tái lập run đã duyệt.

Để tái tạo:

1. Trước hết chạy local focused tests ở §8. Dùng input synthetic; không lấy nhãn, rubric, ground truth, raw output hay corpus riêng làm model input.
2. Lập kế hoạch hai ca present/missing trên cùng scope/cutoff/snapshot đã xác minh; phép so sánh runtime này **chưa được chứng minh hoàn tất**. `build_neutral_scenarios()` chỉ dựng fixture synthetic local, không phải dữ liệu live.
3. So sánh `PRELOADED` và `ON_DEMAND` trên cùng snapshot, scope, cutoff, adapter config và budget; chỉ ghi khác biệt quan sát được. Theo [smoke scenario guide](smoke-scenario-preparation.md), `build_neutral_scenarios()` tạo ca synthetic present/missing, nhưng binding của fixture không chứng minh snapshot live.
4. Chạy follow-up trong cùng session và scope. Follow-up không được đổi incident/cutoff/snapshot; citation chỉ dùng chứng cứ đã giao và đã verify trong phiên.
5. Rerun chỉ sau khi cùng snapshot/config được xác nhận và nguyên nhân lỗi đã được xử lý. So sánh các identifier, fingerprint, status/lý do và summary đã lọc; không yêu cầu text trả lời giống từng chữ.

Notebook mặc định chỉ hiển thị summary đã allowlist và kết thúc bằng `dbutils.notebook.exit(...)`. Với Jobs API, đọc `notebook_output.result`; cell `print()` không phải output API. `TERMINATED/SUCCESS` chỉ mô tả trạng thái task, không chứng minh provider response, tool call/result, citation hay answer. Đối chiếu cùng call ID, stop/reason, evidence/citation ID và scope hash từ summary; nếu thiếu/không khớp, dừng và báo gap, không đọc hoặc xuất payload thô.

`INVALID_ANSWER` là nhãn từ parser/validator cục bộ sau khi nhận message hoàn tất,
không phải mã lỗi provider và cũng không phải citation rejection. Summary probe
đã lọc hiện có thể thêm `provider.answer_validation` với ba giá trị đóng:
`rejection_subtype`, lớp `finish_reason` và kiểu JSON của content. Trường này chỉ
xác định điều kiện contract bị từ chối; nó không tiết lộ nội dung, citation,
prompt, evidence hay provider message. Nếu thiếu hoặc không hợp lệ, projection
trả `null`, không suy đoán subtype. Xem giá trị này trong
`notebook_output.result` chỉ sau khi candidate được review/checkpoint và probe
được cho phép; không in hoặc thu thập response body để chẩn đoán.

Trước thiết kế, đối chiếu tài liệu chính thức Databricks về
[Chat Completions response](https://docs.databricks.com/aws/en/machine-learning/model-serving/query-chat-models)
và
[structured outputs](https://docs.databricks.com/aws/en/machine-learning/model-serving/structured-outputs).
Databricks mô tả response envelope và có structured-output API, nhưng envelope
không định nghĩa schema năm phần của ứng dụng. Chưa xác minh route/model của
probe hỗ trợ schema đó; structured output cũng có giới hạn với tools/tool choice
ở một số route/model. Vì vậy diagnostic chỉ đo chính xác nhánh validator hiện
có, không tự bật `response_format` hay đổi hành vi model.

T14 chưa đạt end-to-end: lỗi `INVALID_ANSWER` mới nhất xuất hiện sau khi một
Gold `HIT` được giao, nhưng record sanitized không có subtype, response content
hay finish metadata. Không kết luận citation gate thất bại: nó chạy sau khi
adapter trả được `FinalAnswer`, trong khi probe này chưa có answer. Diagnostic
candidate chỉ thêm lớp phân loại kín cho lần probe tương lai; chưa có subtype
runtime được quan sát, chưa có câu trả lời/citation hợp lệ, và không có job mới
được chạy trong task này.

## 6. Xem trace và provenance — chỉ sau T17

Trace projection của code là body-free allowlist; recorder mặc định không có sink và export tắt. Chưa có bằng chứng mở lại trace thật, kiểm quyền/retention hay sentinel trong span/export; không dùng `TraceRecord.to_json()` hoặc trace in-memory từ test làm trace runtime.

Khi T17 đã có bằng chứng và quyền phù hợp, tài liệu phải được cập nhật với thao tác UI/API chính xác đã thực hiện: mở đúng run/trace, lần theo run → turn → call → result → evidence → citation, đối chiếu snapshot/config/cutoff và kiểm destination, retention, reader permissions, export/log. Chỉ chia sẻ metadata/body-free đã allowlist. Nếu không có quyền hoặc trace sink an toàn, giữ capture/export ở trạng thái tắt, ghi nơi dừng và gap quan sát được; không tạo sink để minh họa.

## 7. UI evidence và riêng tư

Trong lần tự thực hiện có UI, capture theo đúng thứ tự xảy ra: Git folder/ref → mở notebook → Environment/dependency → run hoặc output đã lọc → trace đã được phép mở → UI index chỉ khi thật sự dùng. Manifest phải ghi thứ tự và mô tả capture; rà/redact cả pixel lẫn metadata trước khi tham chiếu. Không chụp login/MFA, thông tin identity không cần thiết, credential, private body, evaluator, nhãn hay ground truth. Giữ ảnh/video và manifest local trong vùng `artifacts/` ignored; không commit, upload hay nhúng vào trang public. Link trong hướng dẫn chỉ được thêm tới media thật đã rà, đúng bước; hiện chưa có media T18 nên không có link ảnh/video.

Ảnh UI chỉ chứng minh thao tác màn hình. Nó không thay ref/SHA/hash, notebook output, API/query, trace hay runtime evidence. Nếu không làm được UI step, ghi chính xác điểm dừng và bằng chứng thay thế có thật; không dựng ảnh hoặc tạo endpoint/App chỉ để có hình.

## 8. Kiểm tra tập trung và fixture synthetic

Từ gốc repo, lệnh focused được ghi cho notebook entrypoint:

```powershell
uv run pytest tests/test_notebook_entrypoint.py tests/test_safe_trace.py tests/test_smoke_scenarios.py tests/test_runtime_trust_dispatcher.py tests/test_tool_calling_orchestration.py tests/test_context_delivery_session.py tests/test_opencode_go_adapter.py -q
```

`tests/test_responses_agent.py` có thể skip nếu MLflow chưa cài; ghi skip đúng như đã quan sát, không suy runtime compatibility từ local test. [Smoke scenario guide](smoke-scenario-preparation.md) có targeted test `uv run pytest tests/test_smoke_scenarios.py -q`; [trace guide](safe-trace-recording.md) liệt kê thêm test trace/session/orchestration. Chạy đúng test concern đang thay đổi; local tests không gọi model, secret, Databricks hoặc trace sink.

Khi tự viết fixture, dùng cấu trúc inline như `tests/_investigation_fixtures.py`: bytes synthetic do test sở hữu, document/version/availability rõ, snapshot hash tính từ bytes đó, scope cố định và native off. Viết fixture cho present, missing, expired/unavailable và lỗi đọc riêng biệt; assert status, provenance, call ID/citation linkage và projection body-free phù hợp. Không đọc `data/`, không dùng case private và không chép body/label/ground truth vào test, docs hoặc artifact. Fixture không chứng minh dữ liệu live hay chất lượng mô hình.

## 9. Phân biệt giao diện và giới hạn hiện tại

- **Notebook `ResponsesAgent`:** giao diện client-callable trong notebook; nó bọc core/adapter đã chọn, không đồng nghĩa model endpoint hay deployment.
- **Inference route:** adapter model thực hiện inference theo route đã duyệt. Có giao diện `ResponsesAgent` không chứng minh egress/auth/quota/streaming hay tool call thật hoạt động.
- **Agent Runtime / legacy Model Serving:** là các khái niệm triển khai/dịch vụ khác; task này không tạo, deploy hay xác minh chúng. Không gọi one-time notebook job là model serving.
- **Native retrieval:** T15 chưa đạt điều kiện as-of và giữ native ngoài context. Không query hay bật native để tạo minh họa.
- **Trace:** chưa có trace runtime được T17 mở lại; local allowlist/sentinel test không thay thế.
- **UI:** T14 không dùng UI; T18 media chưa được tạo. Không suy từ tài liệu cũ của retrieval sang ảnh UI cho agent investigation.

## Tài liệu liên quan

- [README](../README.md) — bản đồ tài liệu và trạng thái dự án.
- [Notebook entrypoint](notebook-investigation-entrypoint.md) — module, widget, response shape, probe và focused tests.
- [Smoke scenarios](smoke-scenario-preparation.md) — fixture neutral và present/missing/follow-up.
- [Evidence contract](retrieval-evidence-contract.md) — snapshot, as-of, provenance và retrieval status.
- [Trace recording](safe-trace-recording.md) — allowlist và export fail-closed.
- [Git sync runbook](git-sync-runbook.md) — quy trình local → GitHub → Databricks Git folder.
