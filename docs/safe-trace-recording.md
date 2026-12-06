# Trace tối thiểu cho một lần điều tra

Trang này giải thích cách runtime chiếu một phiên điều tra thành **một bản ghi trace chỉ chứa allowlist**, trước khi ghi hoặc export. Đây là phần quan sát của [hợp đồng điều tra](agent-investigation-contract.md), tiêu thụ [vòng điều phối](tool-calling-orchestration.md) và [chế độ cấp context/phiên](context-delivery-session.md). Mã trong repo **không gọi model, Databricks, mạng hay SDK trace nào**; nó định nghĩa ranh giới chiếu mà một runtime được phép dùng sau này.

Nguyên tắc dẫn quyết định: trace dùng để **tái lập đường đi của identifier**, không phải để lưu lại nội dung. Muốn biết câu hỏi, đoạn tài liệu hay header đã gửi đi thì đọc ở nguồn được phép, không đọc trong trace.

## Trách nhiệm module

| Module | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/safe_trace.py` | Định nghĩa schema allowlist, kiểm hình dạng giá trị, nối run/turn/call/result/evidence/citation, serialize JSON ổn định và kiểm soát export. | Đọc nguồn, gọi model, lưu đĩa, gửi mạng, đọc nội dung message hay evidence. |
| `InvestigationSession`, `SessionTurn`, `RunResult`, `PairedToolResult`, `ContextDelivery` | Cung cấp dữ liệu có cấu trúc do runtime tạo, đã có `call_id`, envelope hash, evidence key và citation. | Tự ghi trace hay quyết định sink. |
| `InMemoryTraceSink` | Nhận **chuỗi JSON đã lọc** và giữ trong bộ nhớ tiến trình. | Không có file, endpoint, SDK hay đường egress nào được cài sẵn. |
| Runtime/người vận hành | Đóng băng scope, cấp `run_id` và permit, quyết định nơi lưu có quyền/retention đã duyệt. | Không truyền prompt, body, exception thô hay object SDK vào serializer. |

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

Sink chỉ nhận `record.to_json()` — một chuỗi đã lọc. Vì vậy autolog/SDK/debug gắn vào sink cũng chỉ thấy chuỗi đó; chúng không bao giờ nhận object `RunResult`, message hay envelope thô. `debug_view()` trả chính mapping đã lọc của bản ghi cuối, không phải object gốc. Module không cung cấp sink file, HTTP hay SDK nào: đường lưu bền vững phải được Runtime và quyền/retention duyệt riêng.

Đường nối tùy chọn nằm ở `src/incident_investigation/trace_bridge.py`: bộ lọc span
client-side `redact_span()` đặt inputs/outputs thành `[REDACTED]`, chỉ cài khi có
permit và sink được duyệt, và `export_filtered()` chỉ viết chuỗi JSON đã lọc. Vì T02
không xác nhận đích trace được duyệt, cấu hình mặc định là tắt: không processor, không
export, không tuyên bố đã ghi MLflow. T17 mới mở lại trace thật nếu có quyền.

Lưu ý với `ResponsesAgent`: MLflow 3.18 tự bọc `predict`/`predict_stream` của lớp
con bằng `mlflow.trace`, nên không được coi việc "không thêm decorator" là an toàn.
`responses_agent.py` tắt tracing trên đường không export ở khởi tạo và ở mỗi lần
gọi; permit chỉ được phép xem xét khi có sink đã kiểm ở T17.

### 3. Liên kết có thể đi từ citation ngược về scope

`links[]` gồm các cạnh: `RUN_SCOPE`, `RUN_TURN`, `TURN_CALL`, `CALL_RESULT`, `RESULT_EVIDENCE`, `EVIDENCE_CITATION`. Mỗi `citations` trên result nối đúng evidence key đã được giao; `granted_citations` ở turn chỉ chứa citation mà citation gate thật sự cấp. Follow-up chỉ có `reused_call_ids`, không sinh result mới hay citation mới. Nhờ vậy có thể đi `run → turn → call → result → evidence → citation` mà không cần đọc body.

## Cách dùng trong runtime

```python
from incident_investigation import (
    ExportPermit,
    InMemoryTraceSink,
    TraceInputs,
    TraceRecorder,
)

permit = ExportPermit(
    sink_id="in-memory",
    runtime_approved=True,
    sdk_autolog_disabled=True,
    debug_raw_dump_disabled=True,
)
recorder = TraceRecorder(sink=InMemoryTraceSink(), permit=permit)
record = recorder.record(
    TraceInputs(
        run_id="run-demo-01",
        session=session,          # phiên có scope đã đóng băng
        scope=scope,              # cùng scope_sha256 với session
        budget=budget,            # khớp caps của session
        model_adapter_config_id="adapter-demo-01",
        usage={},                 # chỉ số nhật được từ route; để trống nếu không có
    )
)
print(record.to_json())
```

`record.to_json()` là dữ liệu để người có quyền xem lại; nó **không phải bằng chứng trace runtime**. Chưa có route model, sink được duyệt hay phiên notebook thật trong bước này, nên mở lại trace thật và kiểm ranh giới lưu/chia sẻ vẫn là bước riêng.

## Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run pytest tests/test_safe_trace.py tests/test_context_delivery_session.py tests/test_tool_calling_orchestration.py -q
uvx ruff check src/incident_investigation/safe_trace.py tests/test_safe_trace.py --output-format concise
uvx ruff format --check src/incident_investigation/safe_trace.py tests/test_safe_trace.py
uvx pyright --pythonpath .venv/Scripts/python.exe src/incident_investigation/safe_trace.py tests/test_safe_trace.py
```

Bộ kiểm dùng sentinel synthetic vô hại đặt ở prompt, body evidence, header, chain-of-thought, ground truth, khóa usage lạ và detail lạ; kiểm chúng không xuất hiện trong JSON, allowlist trường, tính ổn định của serialization, sáu loại cạnh liên kết, scope/budget lệch bị từ chối, mã lỗi cố định không lộ giá trị, và các đường export bị chặn khi thiếu permit hoặc sai sink. Không đọc `data/`, không gọi Databricks hay model.

## Giới hạn hiện tại

- Chưa có sink bền vững hay quyền đọc trace được phê duyệt; `InMemoryTraceSink` chỉ phục vụ kiểm và hiển thị trong tiến trình.
- Usage/timing chỉ ghi lại khi runtime transmit số quan sát được; không bịa số, không suy chi phí từ token.
- Auto reproduction của SDK là giả định do permit xác nhận, không phải kiểm phát hiện tự động; runtime phải bảo đảm autolog/debug thô tắt trước khi cấp permit.
- Trace local không thay thế đối chiếu trên trace thật của notebook đích.

## Tài liệu liên quan

- [Hợp đồng điều tra](agent-investigation-contract.md) — scope, run config, envelope, citation và checklist trace.
- [Vòng điều phối](tool-calling-orchestration.md) — call ID, paired result, budget và citation gate.
- [Context và phiên](context-delivery-session.md) — delivery projection body-free và tái dùng chứng cứ cùng scope.
- [Chính sách tin cậy](runtime-trust-policy.md) — kênh policy/user/tool và từ chối không I/O.
- [README](../README.md) — vị trí module trong repo.
