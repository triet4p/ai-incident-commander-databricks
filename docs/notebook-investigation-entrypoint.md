# Điểm vào notebook và giao diện `ResponsesAgent` của agent điều tra

> **Ràng buộc khi chạy:** notebook, `project_src_path` và dependencies phải từ cùng Databricks Git folder đã pin SHA; nguồn đọc của lượt nghiệm thu phải do pipeline Databricks tạo. Fixture inline chỉ để smoke logic, không dùng để nghiệm thu. Xem [luật hiện hành](../.agents/rules/execution-evidence.md).

> Trạng thái: **bằng chứng tiền runtime**. Notebook, adapter và wrapper là mã thật,
> nhưng chưa có notebook nào chạy trên compute Databricks, chưa gọi model, chưa
> export trace và chưa chạy native retrieval. Mọi kết luận runtime vẫn thuộc T14–T17.

Trang này nối [hợp đồng điều tra](agent-investigation-contract.md),
[vòng điều phối](tool-calling-orchestration.md),
[adapter đường model](model-route-adapter.md),
[context và phiên](context-delivery-session.md) và
[trace an toàn](safe-trace-recording.md). Nó giải thích cách một người học gọi
agent từ notebook bằng đúng giao diện chính thức của MLflow mà **không** tạo thêm
vòng điều phối thứ hai.

## 1. Căn cứ tài liệu chính thức đã đối chiếu

| Nguồn | Điều đọc được | Hệ quả thiết kế |
| --- | --- | --- |
| [MLflow `ResponsesAgent`](https://mlflow.org/docs/latest/genai/serving/responses-agent/) | `predict` nhận `ResponsesAgentRequest` (có thể truyền dict khớp schema), trả `ResponsesAgentResponse`; helper `create_text_output_item`, `create_function_call_item`, `create_function_call_output_item`, `create_text_delta`; stream dùng `response.output_item.done` với `item_id` ổn định. | Dùng kiểu request/response chính thức, helper của MLflow để tạo item; không tự dựng schema riêng. |
| [MLflow API reference](https://mlflow.org/docs/latest/api_reference/python_api/mlflow.types.html) | Request có `input`, `tools`, `tool_choice`, `custom_inputs`, `context`, `stream`, `metadata`, `user`; response có `output`, `custom_outputs`, `usage`. | Mọi field do caller gửi đều là dữ liệu; chỉ một message `role=user` được lấy làm câu hỏi. Các field còn lại bị từ chối. |
| [Redacting traces](https://mlflow.org/docs/latest/genai/tracing/observe-with-traces/masking/) | `mlflow.tracing.configure(span_processors=[...])` chạy **trước** khi span rời client; processor nhận `LiveSpan` và có `set_inputs`/`set_outputs`/`set_attribute`. | Chuẩn bị bộ lọc span nhưng không cài đặt khi chưa có đích được duyệt. |
| [Databricks govern/redact](https://docs.databricks.com/aws/en/mlflow3/genai/tracing/govern-redact) | Lọc sau khi lưu bằng Lakeflow/`ai_mask` không thay thế kiểm soát trước export. | Không coi quyền lọc sau này là giấy phép export raw. |
| [Databricks secrets](https://docs.databricks.com/aws/en/security/secrets/workspace-secret-scopes.md#read-a-secret) | `dbutils.secrets.get(scope, key)` là đường đọc trong notebook; redaction output không thay ACL. | Notebook chỉ giữ **tên** scope/key; resolver được gọi khi cần, không in giá trị. |
| [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) | Compute serverless và quota hữu hạn; egress theo trusted domain. | Probe có trần vòng/call/payload/timeout; không suy egress hay quota từ tài liệu. |
| [Get the output for a single run](https://docs.databricks.com/api/jobs/v2/get-run-output) | Với notebook task, API trả `notebook_output.result` là giá trị `dbutils.notebook.exit(...)`; `print()` của cell không nằm trong output. | Cell cuối trả projection đã lọc qua `dbutils.notebook.exit`, không coi `SUCCESS` là bằng chứng kết quả. |
| [Databricks notebook widgets](https://docs.databricks.com/aws/en/notebooks/widgets) | Widget API values are notebook parameters supplied as strings. | Expose editable validated runtime limits as widgets; keep probe mode visibly distinct from custom investigation settings. |

Điểm mấu chốt: `ResponsesAgent` là **hợp đồng giữa client và agent**. Nó không
buộc model phía sau dùng Responses API, không chọn nhà cung cấp và không cần
Model Registry, endpoint hay deploy. Ở đây model vẫn là adapter Chat Completions
đã review ở T08.

## 2. Ba lớp và ranh giới

| Lớp | Module | Trách nhiệm |
| --- | --- | --- |
| Giao diện agent | `src/incident_investigation/responses_agent.py` | Validate request, gọi một turn của core, trả response/item/event chuẩn MLflow. Không tự thực thi tool hay sinh citation. |
|entrypoint notebook | `src/incident_investigation/notebook_entrypoint.py` | Ghép config do runtime cấp với dispatcher/loop/session đã review; stop an toàn; summary và trace body-free. |
| Notebook | `notebooks/agent_investigation.py` | Widget, import, source/factory, resolver secret, probe có switch. Không chứa logic điều phối. |

Một request đi theo đường:

```text
ResponsesAgentRequest.input (untrusted)
  → _question(): đúng 1 message user, mọi role/tool/context khác bị từ chối
  → InvestigationEntrypoint.ask()/follow_up()
  → InvestigationSession → ToolLoop (duy nhất) → dispatcher → FinalAnswer đã gate
  → ResponsesAgentResponse(output=[text item], custom_outputs=ids/số)
```

Không có `ToolLoop` thứ hai trong wrapper; tool items phía client cũng không được
dựng từ argument do caller gửi. Liên kết call ID vẫn có trong core (`call_id`
runtime + `protocol_call_id`) và được đưa vào `custom_outputs` để người học đối
chiếu, nhưng không cấp quyền gì cho caller.

## 3. Trust ở biên giao diện

Request hợp lệ là **một** item `role=user` với `content` là chuỗi không rỗng. Bị từ
chối trước khi gọi core:

- message `system`/`developer`/`assistant` do caller gửi, kể cả chuỗi giả vai;
- item `function_call`/`function_call_output` hoặc citation giả do caller gửi;
- `tools`, `tool_choice`, `custom_inputs`, `context`, `metadata`, `user` do caller gửi;
- hai message user trở lên.

Mã lỗi cố định: `UNSUPPORTED_INPUT_ITEM`, `CALLER_TOOL_REJECTED`,
`CALLER_CONTEXT_REJECTED`, `INVALID_TURN_SHAPE`, `INVALID_REQUEST`. Schema sai
ngay từ pydantic bị MLflow chặn trước khi vào wrapper; đó vẫn là fail-closed nhưng
không được trình bày là kiểm soát phân quyền của dự án.

Tham chiếu: citation trong answer chỉ là citation mà `CitationCheck` cấp từ envelope
đã dispatch. Khi gate từ chối, `custom_outputs.stop = CITATION_REJECTED` và
`citation_passed = false`; text trả về là thông báo không công bố, không phải câu
trả lời có vẻ đáng tin. `HIT` vẫn chỉ là một phần chứng cứ, không tự thành sự thật.

## 4. Usage/cost: sửa lại điểm T08 reviewer nêu

Reviewer T08 ghi nhận adapter bỏ `usage`/`cost` nên probe T14 không ghi được số
dù route có trả. Đây đã được xử lý **không làm đổi `ModelStepResult` đã đóng**:

- `OpenCodeGoChatAdapter` nhận `usage_observer` tùy chọn do runtime truyền. Chỉ
  `prompt_tokens`, `completion_tokens`, `total_tokens` được chép thành
  `input_tokens`, `output_tokens`, `total_tokens` (khóa nằm trong allowlist T10).
- Observer chỉ được gọi cho model step hoàn tất; lỗi observer không làm đổi kết
  quả. Exchange dừng vì `finish_reason: length` vẫn có nhãn `OUTPUT_TRUNCATED` và
  có thể mang `failed_exchange` riêng trong probe: lớp đóng `LENGTH` cùng các số
  token allowlist có sẵn. Nó không tăng `steps_completed` hay ghi đè usage của
  exchange hoàn tất; response text và trường usage khác không được lưu.

- `NotebookConfig`/trace dùng usage của exchange hoàn tất khi có; nếu không có
  thì `usage = {}`. Bộ đếm cho exchange thất bại chỉ nằm trong bản ghi riêng này.
- `cost`, `opencode.allowance` không được ghi vào trace, không suy ra chi phí và
  **không** dùng làm trần chi phí có thể thực thi. Ngân sách vòng/call/payload/
  timeout là hàng rào vận hành; trần chi phí phải được chủ dự án duyệt riêng.

Request model không gửi trần `max_tokens` do ứng dụng tự chọn. Giới hạn output
và rate limit của provider/model vẫn tồn tại; adapter tiếp tục giới hạn kích
thước response và HTTP timeout, còn loop giữ nguyên các budget iteration, call,
payload và wall-clock do runtime cấu hình. Nếu provider trả `finish_reason:
length`, adapter vẫn phát sinh `OUTPUT_TRUNCATED` đã sanitize và chỉ ghi usage
allowlist của exchange thất bại. Lượt tiếp diễn trước đó báo `LENGTH` cùng 1.024
completion token, trùng với trần ứng dụng cũ nhưng không chứng minh đây là
nguyên nhân duy nhất hay token reasoning đã được dùng.

Vì vậy T14 có thể ghi số đã quan sát riêng theo kết quả exchange mà không tuyên
bố đã kiểm soát spend.

Notebook widget `budget_profile=probe` selects the explicitly small experimental
preset; `custom` reads validated per-turn rounds/calls/payload/wall-clock limits,
a cumulative session-call ceiling for follow-ups, and a model-request timeout.
The current custom defaults permit multiple tool/model rounds and follow-up but
stay bounded (including a 1 MiB payload ceiling); the exact resolved limits are
recorded in the body-free trace config. The session call cap is distinct from
each turn's `max_tool_calls`. Reaching the per-turn call count still permits a
final model response while rounds/time remain, but any proposed extra tool call
is rejected before dispatcher/source I/O. These settings do not impose a token
ceiling or make provider quota/spend observable.

## 5. Streaming

Model route hiện tại không stream. `predict_stream` của wrapper chỉ phát **một**
sự kiện chuẩn `response.output_item.done` cho cùng item mà `predict` trả; không có
`output_text.delta`, không có tool chunk cần gh ép. Giao diện này chấp nhận
`stream: true` ở `predict_stream` để client dùng kênh stream vẫn nhận được cùng
answer đã gate, nhưng nó vẫn là một sự kiện kết thúc duy nhất — không có token
liên tục. Ở `predict`, `stream: true` bị từ chối (`CALLER_STREAM_REJECTED`).
Nếu sau này bật streaming thật, phải kiểm riêng việc gh ép token/tool call.

## 6. Trace: chuẩn bị nhưng không export

`agent.project_trace()` trả projection allowlist của T10: run/turn/call/result/
evidence/citation + snapshot/config/timing/usage, không có câu hỏi, prompt, body,
header hay chain-of-thought. Mặc định `TraceRecorder` không có sink; mọi export
bị chặn (`EXPORT_DISABLED`).

`src/incident_investigation/trace_bridge.py` cung cấp sẵn:

- `redact_span()` đặt `set_inputs`/`set_outputs` thành `[REDACTED]` và đỏ các
  attribute raw biết tên trước khi span rời client;
- `install_span_redactor()` chỉ cài processor khi config có đích được duyệt và
  xác nhận autolog/debug tắt;
- `export_filtered()` chỉ viết `record.to_json()` cho đúng sink có permit;
- `sentinel_absent()` kiểm sentinel trên chuỗi đã lọc, không gửi payload đi đâu.

**Cấu hình capture:** MLflow 3.18 tự động bọc mọi `predict`/`predict_stream` của
lớp con `ResponsesAgent` bằng `mlflow.trace` lúc tạo class. Nếu không xử lý, mỗi
`agent.predict` trong probe T14 sẽ ghi prompt thô vào experiment mặc định, vượt
qua allowlist T10. Wrapper gọi `mlflow.tracing.disable()` lúc khởi tạo và lại ở
đầu mỗi lần gọi khi không có permit export; T10 projection là bề mặt capture
duy nhất. Bộ kiểm bật tracing trước và sau khi tạo agent rồi xác nhận **0 trace**
được ghi vào store tạm. Đây là cấu hình capture cho đường không export, không
phải tuyên bố đã cài exporter an toàn.
T02 không tìm thấy experiment/đích trace được duyệt cho dự án, nên **không cài**
processor, không gọi SDK export và không có media trace giả. T17 mới mở lại trace
thật nếu có quyền. Attribute/events tùy lạ vẫn là gap; permit không thay việc kiểm
sink.

## 7. Kết quả probe qua Jobs API

Endpoint trên trả `notebook_output.result` cho notebook task; `print()` của cell
không có trong API. Cell cuối của `notebooks/agent_investigation.py` vì vậy gọi
`dbutils.notebook.exit(json.dumps(probe_exit, sort_keys=True))` với projection do
`build_probe_exit_result()` dựng từ các turn mà vòng điều phối **đã thực sự chạy**.

Payload `investigation-probe-result/v1` gồm:

- `stop`: trạng thái, detail và mã lý do của turn cuối, hoặc `PROBE_NOT_RUN`;
  guard trả `BLOCKED` kèm lý do cố định trước khi có turn nào.
- `provider`: tên config route, số model step hoàn thành và `response_observed`
  (có step trả kết quả), cộng usage số nếu adapter có trả; **không** suy
  auth/egress/quota từ `SUCCESS` hay từ số step.
- `provider.answer_validation`: với answer cuối bị từ chối, projection gồm ba
  giá trị đóng `rejection_subtype`, `finish_reason_class` và `content_json_type`;
  nếu không có diagnostic thì là `null`. Giá trị lạ bị lọc thành `null`. Đây là
  chẩn đoán riêng trong probe output, không thuộc `TraceRecord` hay trace export.
- `tool.calls` và `result.by_call_id`: call ID runtime, protocol ID, tên tool,
  vòng, status, mã lý do, hash envelope, số evidence key, byte và cờ
  `delivered`/`gated_in`, ghép theo cùng call ID; không có body hay snippet.
- `answer`: có answer được publish hay không, số claim/gap, `citation_passed` và
  citation ID; **không** có text câu hỏi hay câu trả lời.
- `trace`: schema/run/scope hash, số turn, dropped field và state projection;
  không tuyên bố đã export.
- `proof`: `valid_expected_args` và `synthetic_value_match` chỉ là
  `MATCH`/`MISMATCH`/`UNKNOWN`; `runtime_identity` giữ `UNKNOWN` cùng
  `runtime_identity_reason: COMPARISON_SOURCE_NOT_AUTHORIZED` vì chưa có nguồn
  so sánh identity được duyệt. `dependencies` chỉ ghi `imported` và phiên bản
  metadata thực tế của `pydantic`/`mlflow` trong interpreter; không bịa phiên bản
  kỳ vọng hay khẳng định lệnh cài đặt đã chạy.

Tùy chọn `prove_public_read=true` dành cho một lần đọc timeline thật trên snapshot
synthetic đã publish. `scope_config_json` rỗng chỉ dùng scope neutral để kiểm
bootstrap; không mặc định scope đó có hàng Gold. Với mapping khác, notebook vẫn
giữ `scope` đã validate và yêu cầu `context_strategy=ON_DEMAND`, nhưng trước khi
gọi model nó kiểm tra snapshot chính xác theo incident/cutoff, tạo fingerprint
cấu trúc và chặn trước model với `PROOF_REQUIRES_PUBLISHED_SCOPE` nếu chưa có
snapshot không rỗng. Fingerprint được pin vào `TimelineReadConfig`; call thật
phải thấy cùng snapshot, nếu không sẽ bị `SNAPSHOT_DRIFT`.

Contract không nhận tool/evidence/service tùy ý: chỉ
`read_incident_timeline`, `evidence_types=[ALERT_EVENT]`, đúng một
`service_ids=[scope.affected_service_id]` và `page_size=1`. Dispatcher vẫn kiểm
schema, membership theo service scope, cutoff/window và fixed Gold source. Proof
so sánh proposal thực với các giá trị trên; chỉ cùng call phải trả `HIT`, được
gửi về model, và trường `observation_summary` phải không có trong message trước
call. Sau đó answer phải chứa đúng giá trị ấy trong claim có citation từ cùng
paired call và qua citation gate. `published_scope` trong projection ghi trạng
thái preflight; `argument_checks` ghi theo từng key contract loại expected/observed
và trạng thái `MATCH`/`TYPE_MISMATCH`/`VALUE_MISMATCH`/`MISSING`, kèm việc có key
lạ hay không. Giá trị tham số, tên key lạ, ID, fingerprint, observation và answer
không được xuất vào projection. `valid_expected_args` và `synthetic_value_match`
vẫn chỉ là `MATCH`/`MISMATCH`/`UNKNOWN`. Đây là bằng chứng literal echo/citation
của một call đã đọc; không chứng minh entailment rộng hơn hay tính đúng của toàn
bộ câu trả lời.

### Chạy `PRELOADED` qua widget và nguồn giả lập demo

Widget `preload_plan_json` nhận một JSON list các proposal gồm `tool_name`, `arguments` và `proposal_id` tùy chọn. Notebook parse giá trị này bằng `parse_preload_plan_json()` thành `tuple[ProposedToolCall]` rồi truyền vào `NotebookConfig(preload_plan=...)`; validation sẵn có vẫn áp dụng, gồm từ chối plan khi `context_strategy=ON_DEMAND` (`PRELOAD_NOT_ALLOWED`) và mọi kiểm tra của dispatcher tại thời điểm dispatch. Giá trị trống là mặc định và giữ nguyên hành vi on-demand; lưu ý `PRELOADED` với plan trống vẫn chưa preload chứng cứ nào, nên chỉ khác nhãn chiến lược.

Widget `demo_synthetic_observation=true` là opt-in tường minh duy nhất cho nguồn timeline giả lập demo (`DemoSyntheticTimelineSource(enabled=True)`): một observation synthetic chứa sentinel vô hại đi qua đúng dispatcher, envelope, delivery và citation gate như dữ liệu kênh `TOOL` không đáng tin. Nguồn này **không phải chứng cứ thật**, không truy cập SQL/DBFS/mạng và không ghi dữ liệu; retrieval vẫn dùng nguồn thật. Kết hợp với `prove_public_read=true` bị chặn trước mọi lần đọc (`DEMO_SOURCE_NOT_EVIDENCE`) vì nguồn demo không thể thỏa mãn proof trên snapshot Gold đã publish. Không bật widget này cho điều tra thật.

Không có nguồn so sánh identity operator nào được duyệt nên không truy vấn hoặc
xuất `session_user()` trong check này; status là `UNKNOWN` kèm reason, không thay
bằng OS/process user. Dependency observations đọc import presence và installed
version từ interpreter đang chạy, nhưng không nhận version kỳ vọng vì
`requirements.txt` khai báo range; các quan sát này không chứng minh installer
đã chạy ở lượt hiện tại. Khi không bật proof check, argument/value/identity vẫn
`UNKNOWN`; metadata dependency chỉ phản ánh interpreter tại thời điểm projection.

Kiểm tra cục bộ thực thi dispatcher/loop/entrypoint với fixture tổng hợp, gồm
argument đúng, argument sai nhưng schema-valid, value đã có trước call, unknown
và kiểm không lộ operand:

```powershell
uv run pytest tests/test_notebook_entrypoint.py tests/test_tool_calling_orchestration.py -q
```


For `INVALID_ANSWER`, `rejection_subtype` identifies the first rejected
validation check (in source order):

| Subtype | Rejected condition |
| --- | --- |
| `INVALID_JSON` | Content could not be parsed as JSON. |
| `ROOT_NOT_OBJECT` | Parsed JSON root was not an object. |
| `SECTION_NOT_ARRAY` | A present answer section was neither an array nor `null`. |
| `CLAIM_NOT_OBJECT` | A section item was not an object. |
| `CLAIM_TEXT_INVALID` | A claim had missing, non-string, or blank `text`. |
| `CLAIM_CITATIONS_INVALID` | `citations` was not a string array. |
| `CLAIM_SCOPE_INVALID` | Present `scope_sha256` was not a string. |

`finish_reason_class` is one of `MISSING`, `STOP`, `TOOL_CALLS`, `LENGTH`,
`CONTENT_FILTER`, or `OTHER`. `content_json_type` is one of `INVALID_JSON`,
`OBJECT`, `ARRAY`, `STRING`, `NUMBER`, `BOOLEAN`, or `NULL`; these categories
never include the parsed value. This summary is downstream of the local
validation path. Citation-gate failures remain distinct and retain their existing
`CITATION_REJECTED` status.

Mọi giá trị được lọc lại theo vocabulary/định dạng cố định; giá trị lạ trở thành
chuỗi rỗng hoặc `UNCLASSIFIED`. Payload này là nơi quan sát kết quả probe có
xác thực trong tương lai; bản thân thay đổi mã này **không** chạy notebook, gọi
provider hay ghi workspace.

## 8. Chạy lại an toàn

Từ Git folder đã sync đúng SHA (T13), trong phiên Serverless sạch:

```powershell
%pip install -r <git-folder>/requirements.txt
```

Sau đó mở `notebooks/agent_investigation.py`, giữ `run_probe=false` để xem cấu hình
và trace projection mà không gọi model; bật `run_probe=true` chỉ khi đã có:

1. scope/batch/manifest/fingerprint đã verify (`scope_config_json` hoặc fixture binding công khai);
2. `run_id`, `model_adapter_config_id`, `secret_scope`, `secret_key` (tên, không phải giá trị);
3. route/egress/quota được chủ dự án duyệt và secrets có sẵn cho identity notebook;
4. `trace_export_approved=false` trừ khi có đích trace đã kiểm.

Tín hiệu dừng: `BLOCKED` kèm `MLFLOW_UNAVAILABLE`, `SECRET_REF_MISSING`,
`ADAPTER_CONFIG_MISSING`; `PROBE_NOT_RUN`; `CITATION_REJECTED`; `BUDGET_EXHAUSTED`
với `detail = PAYLOAD_LIMIT/CALL_LIMIT/ROUND_LIMIT`; lỗi adapter là nhãn cố định
không kèm request/header. Không đổi provider, không mở native, không tạo endpoint,
không retry tự động.

Khi chạy bằng Jobs API, đọc `notebook_output.result` rồi parse JSON; nếu rỗng thì
không có kết quả probe để suy luận. `TERMINATED/SUCCESS` chỉ nói notebook kết
thúc, không thay thế bằng chứng tool hay model.

## 9. Tự kiểm local

```powershell
uv run pytest tests/test_notebook_entrypoint.py tests/test_trace_bridge.py tests/test_usage_observation.py tests/test_opencode_go_adapter.py tests/test_tool_calling_orchestration.py -q
uv run pytest tests/test_responses_agent.py -q    # bị skip nếu chưa cài mlflow
```

Bộ kiểm không mạng, không model, không secret thật: marker/cell/import của
notebook; config fail-closed; scope lệch; citation/gap; payload nhỏ; role/call/
result giả; item/event MLflow thật (khi có package); sentinel trước export; usage
chỉ là số. Bộ kiểm còn thực thi đúng cell exit và cell guard của notebook với
`dbutils` giả, kiểm payload có call/result/answer/stop thật cùng đường không có
probe, lỗi provider và dữ liệu độc hại bị lọc. Để kiểm hợp đồng MLflow thật mà
không sửa môi trường dự án, cài package vào venv tạm đã được ignore rồi chạy file
test với `PYTHONPATH=src` và tracking URI tạm.

## 10. Giới hạn hiện tại

- Chưa có bằng chứng notebook chạy trên compute, egress/tool calling/usage thật,
  secret scope đúng identity hay quota còn; T14/T15/T16/T17 chưa làm.
- Chưa có sink trace được duyệt; capture là in-process, export tắt.
- Streaming chỉ là terminal event, không phát token liên tục.
- Fixture scope trong notebook là binding synthetic để kiểm cấu hình, không phải
  snapshot live đã gán cho case công khai.
- Không có server, registry, UC model version, Agent Runtime hay deploy nào được
  tạo; các thiết kế tham chiếu của Databricks không được trình bày là đã làm.
- Chưa có lần chạy Jobs API nào trả payload này sau thay đổi mã; khả năng đọc
  kết quả được kiểm bằng cell notebook thật trong test local, không phải bằng
  chứng runtime.

## Tài liệu liên quan

- [Adapter model](model-route-adapter.md) — protocol, secret và nhãn lỗi cố định.
- [Trace an toàn](safe-trace-recording.md) — allowlist và điều kiện export.
- [Kịch bản smoke](smoke-scenario-preparation.md) — case trung tính và follow-up.
- [README](../README.md) — sơ đồ module trong repo.
