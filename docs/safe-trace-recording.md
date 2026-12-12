# Trace tối thiểu cho một lần điều tra

> **Ràng buộc khi chạy:** trace/artefact nghiệm thu do runtime Databricks tạo và lưu trên Databricks; smoke local chỉ kiểm logic lọc với input inline, không làm evidence của một lượt chạy thật. Xem [luật hiện hành](../.agents/rules/execution-evidence.md).

Trang này mô tả projection trace allowlist trước khi ghi/export. Mặc định code
không gọi model, Databricks hay mạng; bridge chỉ gọi MLflow khi operator bật rõ
đúng experiment sau khi filter client-side đã cài.

Nguyên tắc dẫn quyết định: trace dùng để **tái lập đường đi của identifier**, không phải để lưu lại nội dung. Muốn biết câu hỏi, đoạn tài liệu hay header đã gửi đi thì đọc ở nguồn được phép, không đọc trong trace.

## Trách nhiệm module

| Module | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/safe_trace.py` | Định nghĩa schema allowlist, kiểm hình dạng giá trị, nối run/turn/call/result/evidence/citation, serialize JSON ổn định và kiểm soát export. | Đọc nguồn, gọi model, lưu đĩa, gửi mạng, đọc nội dung message hay evidence. |
| `InvestigationSession`, `SessionTurn`, `RunResult`, `PairedToolResult`, `ContextDelivery` | Cung cấp dữ liệu có cấu trúc do runtime tạo, đã có `call_id`, envelope hash, evidence key và citation. | Tự ghi trace hay quyết định sink. |
| `InMemoryTraceSink` | Nhận **chuỗi JSON đã lọc** và giữ trong bộ nhớ tiến trình. | Không có file, endpoint, SDK hay đường egress nào được cài sẵn. |
| `MlflowExperimentTraceSink` | Ghi JSON T10 đã lọc thành artifact trong active run thuộc experiment được duyệt. | Không tạo run, không ghi raw input/output và không tự đặt retention. |
| Runtime/người vận hành | Đóng băng scope, cấp `run_id` và permit, xác nhận autolog/debug tắt, chọn nơi lưu có quyền/retention đã duyệt. | Không truyền prompt, body, exception thô hay object SDK vào serializer. |

## Allowlist của một bản ghi

`TraceRecord.to_json()` tạo JSON có khóa sắp xếp, không khoảng trắng thừa. Mọi trường được tạo từ danh sách tên cố định; không có đường `dict.update` hay sao chép object đầu vào.

| Nhóm | Trường được phép |
| --- | --- |
| Định danh | `schema_version`, `run_id`, `investigation_id`, `session_id`, `scope_sha256` |
| `snapshot` | `batch_id`, `manifest_version`, `retrieval_snapshot_sha256`, `diagnostic_cutoff_utc`, `window_start_utc`, `window_end_utc`, `validity_policy`, `native_retrieval`, `unit_config_sha256`, `ranking_config_sha256`, `retrieval_engine` gồm `schema`/`kind`/`id`/`config_sha256` |
| `config` | `context_strategy`, `max_rounds`, `max_tool_calls`, `max_session_tool_calls`, `max_payload_bytes`, `wall_clock_timeout_s`, `model_request_timeout_s`, `model_adapter_config_id` (tên cấu hình, không phải khóa hay secret) |
| Thời gian/usage | `timing_s`, `usage` với các khóa số `rows`, `bytes`, `duration_ms`, `input_tokens`, `output_tokens`, `total_tokens` |
| `turns[]` | `turn_index`, `strategy`, `stop`, `reason_codes`, `detail`, `rounds`, `calls`, `source_calls`, `elapsed_s`, `answer_present`, `claim_count`, `citation_passed`, `finding_count`, `granted_citations`, `reused_call_ids`, `results` |
| `results[]` | `call_id`, `envelope_sha256`, `status`, `tool_name`, `delivered`, `citable`, `payload_bytes`, `evidence_keys`, `citations`, `limits_applied`, `usage` |
| `links[]` | `kind`, `from`, `to` — cạnh nối có nhãn cố định |
| Kiểm toán lọc | `dropped_field_count` — số giá trị/tên bị bỏ, **không phải nội dung bị bỏ** |

Không có trường nào cho câu hỏi người dùng, prompt/system message, `Claim.text`, `Message.content`, snippet, chunk text, response header, secret, exception thô, chain-of-thought, nhãn, rubric hay ground truth. `answer_present` và `claim_count` chỉ là số; văn bản answer không bao giờ được đọc vào record.

## Ba lớp kiểm soát

### 1. Tên và hình dạng được phép, fail closed khi sai khóa nối

Một identifier chỉ được chép nếu khớp đúng regex của nó: `run-…`, `call-…`, `sc1_<64 hex>`, `env1_<64 hex>`, `cit1_<64 hex>`, `obs1_/chk1_<64 hex>`, timestamp UTC dạng `…Z` và hash 64 ký tự hex. Enum `status`, `stop`, `strategy`, `reason_codes` lấy từ tập đóng của contract. `detail` lạ được thay bằng `UNLISTED_DETAIL`, không chép nguyên chuỗi adapter.

Khi một **khóa nối bắt buộc** (`run_id`, `scope_sha256`, `call_id`, `envelope_sha256`, `turn_index`, scope/snapshot/config) sai hình dạng, `build_trace_record` nêu `TraceRejected("<mã cố định>")` và **không trả record nào**. Thông báo lỗi không chứa giá trị bị từ chối, nên sentinel trong dữ liệu không thể lọt vào log qua thông báo này. Scope của session và scope truyền vào phải cùng hash; budget phải khớp caps của session; nếu không, dừng trước khi serialize.

Các metadata tùy chọn (usage, limits, reason code lạ) bị bỏ và tăng `dropped_field_count`. Dù `ContextDelivery.limits_applied` hay envelope có chứa khóa lạ, bộ chiếu chỉ lấy đúng khóa trong schema số đã khai báo.

### 2. Một cửa export, mặc định tắt

`TraceRecorder()` không có sink: `record()` nêu `ExportRejected("EXPORT_DISABLED")`. Muốn ghi thì runtime phải đưa đồng thời sink và `ExportPermit` khớp `sink_id`, với ba xác nhận: `runtime_approved`, `sdk_autolog_disabled`, `debug_raw_dump_disabled`. Thiếu một xác nhận hoặc sink khác tên thì constructor nêu `SINK_NOT_APPROVED`; không có ghi một phần, không fallback sang sink khác.

Sink chỉ nhận `record.to_json()` — một chuỗi đã lọc. `debug_view()` trả cùng mapping
allowlist, không phải object gốc. Ngoài sink trong bộ nhớ, `MlflowExperimentTraceSink`
chỉ ghi artifact JSON trong run caller-owned thuộc đúng experiment; không tạo run,
file hay đường egress khác và không tự đặt retention.

Đường nối tại `src/incident_investigation/trace_bridge.py` lọc ở client trước
export MLflow: input/output thành `[REDACTED]`; chỉ giữ `mlflow.traceRequestId`
do SDK span context sinh ra để deserializer của MLflow có thể mở lại span. Giá
trị này được dựng lại từ context, không lấy từ attribute map có thể bị đầu vào
tùy ý sửa. MLflow setter lưu lại hai trường inputs/outputs chỉ với marker cố
định trên; mọi attribute khác, event/link và attachment bị xóa. Tên span và mô
tả lỗi được chuẩn hóa. Nếu không thể lấy ID từ context hoặc xóa cấu trúc SDK,
filter dừng với mã cố định. Call/result/evidence/citation không được suy từ span.

Các liên kết nghiệp vụ nằm trong projection T10 đã allowlist. `MlflowExperimentTraceSink`
ghi đúng JSON đó thành artifact `investigation-trace.json` trong run hiện hành của
experiment khớp ID; nó từ chối nếu không có run hoặc run thuộc experiment khác.
Thiết lập `TraceBridgeConfig` phải bind `sink_id` dạng
`mlflow-experiment:<experiment_id>` với ID số, xác nhận autolog/raw debug đã tắt,
cài processor, chọn experiment rồi mới bật MLflow tracing. `ResponsesAgent` không
bật auto-trace chỉ vì permit có mặt: bridge phải được cài trong process cho đúng sink.


`autolog_disabled` và `raw_dump_disabled` là xác nhận của operator, không phải
cơ chế tự phát hiện. Không bật SDK autolog hay debug dump khác; mọi span đi qua
processor vẫn bị lọc trước export. Databricks/MLflow khuyến nghị lọc client-side
trước khi lưu; redaction sau lưu không thay thế biện pháp này.

Experiment workspace được duyệt có ID `3151670112221752`; quyền hiện quan sát được
là quyền của identity hiện tại, chưa phải bằng chứng trace đã ghi/đọc lại hay reviewer
độc lập đã có quyền. Mục tiêu lưu 30 ngày là **xóa thủ công** khi được phép; không
có TTL hay tự động xóa được cấu hình hoặc xác minh.

### 3. Liên kết có thể đi từ citation ngược về scope

`links[]` gồm các cạnh: `RUN_SCOPE`, `RUN_TURN`, `TURN_CALL`, `CALL_RESULT`, `RESULT_EVIDENCE`, `EVIDENCE_CITATION`. Mỗi `citations` trên result nối đúng evidence key đã được giao; `granted_citations` ở turn chỉ chứa citation mà citation gate thật sự cấp. Follow-up chỉ có `reused_call_ids`, không sinh result mới hay citation mới. Nhờ vậy có thể đi `run → turn → call → result → evidence → citation` mà không cần đọc body.

## Cách dùng trong runtime

```python
from incident_investigation import TraceInputs, TraceRecorder

recorder = TraceRecorder()
record = recorder.project(
    TraceInputs(
        run_id="run-demo-01",
        session=session,          # phiên có scope đã đóng băng
        scope=scope,              # cùng scope_sha256 với session
        budget=budget,            # khớp caps của session
        model_adapter_config_id="adapter-demo-01",
        usage={},                 # để trống nếu route không báo số
    )
)
print(record.to_json())
```

```python
import mlflow
from incident_investigation import (
    MlflowExperimentTraceSink,
    TraceBridgeConfig,
    export_filtered,
    install_span_redactor,
)

experiment_id = "3151670112221752"  # experiment riêng đã được duyệt
bridge = TraceBridgeConfig(
    enabled=True,
    sink_id=f"mlflow-experiment:{experiment_id}",
    experiment_id=experiment_id,
    autolog_disabled=True,
    raw_dump_disabled=True,
)
install_span_redactor(bridge)  # filter được cài trước khi tracing bật
sink = MlflowExperimentTraceSink(experiment_id)
# Reuse `record`, projected with TraceRecorder from the preceding section.
with mlflow.start_run(experiment_id=experiment_id):
    export_filtered(record, config=bridge, sink=sink)
```
`record.to_json()` là projection để người có quyền xem lại; bản thân nó không chứng
minh trace runtime đã chạy. Để gửi projection vào experiment, dùng ví dụ kế tiếp sau
khi runtime route, quyền và các gate T12/T13/T17 đã mở.

## Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run --with "mlflow>=3,<4" pytest tests/test_trace_bridge.py tests/test_notebook_entrypoint.py tests/test_responses_agent.py -q
uv run pytest tests/test_safe_trace.py tests/test_trace_bridge.py tests/test_notebook_entrypoint.py tests/test_responses_agent.py tests/test_context_delivery_session.py tests/test_tool_calling_orchestration.py -q
uvx ruff check src/incident_investigation/safe_trace.py tests/test_safe_trace.py --output-format concise
uvx ruff format --check src/incident_investigation/safe_trace.py tests/test_safe_trace.py
uvx pyright --pythonpath .venv/Scripts/python.exe src/incident_investigation/safe_trace.py tests/test_safe_trace.py
```

Bộ kiểm dùng sentinel synthetic vô hại đặt trên span inputs/outputs, attribute
tùy ý, event/exception, links, attachments, tên/status, response/request và T10
projection. Kiểm riêng gọi processor runner của MLflow với `LiveSpan` thật, sau
đó serialize và deserialize bằng SDK; không ghi backend. Các kiểm tra khác xác
nhận bề mặt span bị lọc, artifact chỉ nhận JSON allowlist, experiment/run binding,
mã lỗi cố định, quyền export mặc định tắt và link T10 còn đầy đủ. Không gọi
Databricks hay model.

## Giới hạn hiện tại

- Chưa có trace/artifact runtime được ghi hoặc mở lại; local sentinel test không thay thế kiểm tra trên workspace.
- Quyền experiment được kiểm tra ở mức metadata/ACL cho identity hiện tại; quyền reader độc lập và readback thực tế còn phải xác minh.
- Mục tiêu 30 ngày là xóa thủ công khi được phê duyệt; không có enforcement hoặc tự động xóa.
- Usage/timing chỉ ghi lại khi runtime truyền số quan sát được; không bịa số, không suy chi phí từ token.
- `InMemoryTraceSink` chỉ phục vụ kiểm trong tiến trình; artifact sink chỉ hoạt động khi run do caller mở nằm đúng experiment.
- Trace local không thay thế đối chiếu trên trace thật của notebook đích.
- MLflow client-side masking: <https://mlflow.org/docs/latest/genai/tracing/observe-with-traces/masking/>.
- Databricks trace governance: <https://docs.databricks.com/aws/en/mlflow3/genai/tracing/govern-redact>.

## Tài liệu liên quan

- [Hợp đồng điều tra](agent-investigation-contract.md) — scope, run config, envelope, citation và checklist trace.
- [Vòng điều phối](tool-calling-orchestration.md) — call ID, paired result, budget và citation gate.
- [Context và phiên](context-delivery-session.md) — delivery projection body-free và tái dùng chứng cứ cùng scope.
- [Chính sách tin cậy](runtime-trust-policy.md) — kênh policy/user/tool và từ chối không I/O.
- [README](../README.md) — vị trí module trong repo.
