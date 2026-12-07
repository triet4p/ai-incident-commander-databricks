# Adapter đường model OpenCode Go cho agent điều tra

Trang này mô tả đường gọi model đã chọn cho baseline single-agent: một adapter HTTP mỏng, độc lập với [vòng điều phối](tool-calling-orchestration.md), dùng giao thức OpenAI Chat Completions do **OpenCode Go** cung cấp. Adapter là mã gọi thật, nhưng **chưa có probe model, egress, secrets hay quota từ notebook Databricks**; mọi kết luận runtime vẫn thuộc các task probe sau. Giao diện `ResponsesAgent` phía agent không nằm ở đây.

## Căn cứ tài liệu chính thức

| Nguồn | Điều đã đọc được | Hệ quả cho adapter |
| --- | --- | --- |
| [OpenCode Go](https://opencode.ai/docs/console/go/) | Base URL Go là `https://opencode.ai/inference/go`; client cần user agent riêng và session ID ổn định trong `x-opencode-session`; `401` là khóa không hợp lệ, `403` là khóa không được Go phủ; usage có trạng thái `rate-limited`. | Gửi header session, user agent của dự án và ánh xạ lỗi theo mã cố định, không đọc/sao chép exception. |
| [Harnesses](https://dev.opencode.ai/docs/console/harnesses) | Bảng base URL tách pay-as-you-go và Go; đường Chat Completions là `/openai/v1/chat/completions`; header `x-opencode-session: ses_...` được yêu cầu với Go. | URL đầy đủ là `https://opencode.ai/inference/go/openai/v1/chat/completions`, không phải đường pay-as-you-go. |
| [Models](https://opencode.ai/docs/console/models.md) và [Go](https://opencode.ai/docs/console/go.md) | Catalog công khai liệt kê `hy4-flash-free` cho đường pay-as-you-go; Go nêu "Hy4 flash" với retention 0 ngày nhưng không nêu ID API. | Giữ đúng ID được duyệt `hy4-flash`; **không** thay âm thầm thành bản `free` hay provider khác. Chưa có bằng chứng runtime cho wire ID này. |
| [OpenAI Chat Completions API](https://developers.openai.com/api/reference/resources/chat) | `max_tokens` là tùy chọn; `max_completion_tokens` cũng tùy chọn và giới hạn cả token hiển thị lẫn token reasoning. `max_tokens` cũ đã bị deprecated và không tương thích với model o-series. | Hợp đồng Chat Completions cho phép client bỏ trần này. Trần do client đặt có thể hạn chế cả reasoning; chưa xác nhận model Go đã chọn có dùng reasoning, nên đây là căn cứ thiết kế chứ không phải chẩn đoán. |
| [Tham chiếu Foundation Model APIs của Databricks](https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/api-reference) | Tài liệu API của dịch vụ Foundation Model riêng của Databricks mô tả `max_tokens` là tùy chọn, `null` là không đặt giới hạn theo yêu cầu. Đây không phải endpoint Go được adapter gọi. | Đối chiếu riêng để phân biệt trần request với giới hạn vốn có của model; không suy rộng hành vi endpoint Databricks sang OpenCode Go. |
| [Giới hạn Foundation Model APIs của Databricks](https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/limits) | Với dịch vụ Foundation Model của Databricks, tài liệu nêu mức reservation mặc định khi bỏ `max_tokens`, đối soát usage sau khi sinh, cùng giới hạn output và rate limit riêng theo model. Đây không phải route của adapter. | Nêu rõ trần ứng dụng khác provider/model ceilings và service-side quota; các giới hạn của Go route không được suy ra từ tài liệu này. |
| [Structured outputs trên Databricks](https://docs.databricks.com/aws/en/machine-learning/model-serving/structured-outputs) | `response_format` chỉ được hỗ trợ với các chat model phù hợp trên Foundation Model APIs của Databricks, có giới hạn riêng theo model; tài liệu đó không chứng minh hỗ trợ trên route OpenCode Go. | Không giả định Go hỗ trợ structured output; yêu cầu JSON trong trusted prompt và giữ nguyên việc parse nghiêm ngặt cùng citation validation cục bộ. |
| [Function calling của OpenAI](https://developers.openai.com/api/docs/guides/function-calling) | Tool có dạng `type: function`, arguments là JSON; sau tool call phải gửi lại cả tool call và output ở lượt hai. | Giữ nguyên ID giao thức do provider trả; runtime vẫn sinh ID nội bộ riêng. |
| [Tool calling của Kimi](https://platform.kimi.ai/docs/guide/use-kimi-api-to-complete-tool-calls) | Message `assistant` mang `tool_calls` phải đứng ngay trước các message `role: tool`; lệch số lượng hoặc `tool_call_id` làm request sau fail; nên chép nguyên tool call từ API. | Echo metadata tool call của provider, một message assistant cho mọi call cùng bước, ID/arguments giữ nguyên. |
| [Databricks secrets](https://docs.databricks.com/aws/en/security/secrets/workspace-secret-scopes.md#read-a-secret) | Đọc secret trong notebook bằng `dbutils.secrets.get(scope, key)`; Databricks cố gắng redact giá trị in ra, nhưng redaction không thay quyền truy cập. [Tham chiếu env/Spark](https://docs.databricks.com/aws/en/security/secrets/secrets-spark-conf-env-var.md) dùng cú pháp `{{secrets/<scope>/<key>}}`. | Runtime truyền resolver; adapter không đọc `.env`, không lưu giá trị vào field/log/exception. Scope/key phải do chủ dự án cấp, không tự đoán tên key. |
| [External models](https://docs.databricks.com/aws/en/machine-learning/foundation-models/external-models/) và [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) | Có thể cấu hình provider ngoài qua Model Serving, nhưng endpoint có hạn mức riêng; quyền, egress và quota của notebook không suy từ dịch vụ khác. | Đường chọn là gọi trực tiếp provider từ notebook; không tạo endpoint, không coi endpoint cũ của dự án khác là tài nguyên hiện có. |

Kiến trúc App cũ trong repo `ecommerce-agent-databricks` dùng `ResponsesAgent` + `AgentServer` trong Databricks Apps và một endpoint Model Serving riêng cho LLM adapter. Đó chỉ là tiền lệ thiết kế, đọc ở chế độ read-only theo phân công: nó **không** chứng minh endpoint tồn tại ở workspace hiện tại và không được port vào baseline này. T12 mới đánh giá interface notebook/`ResponsesAgent`.

## Protocol đã chốt, trạng thái chưa kiểm chứng

- URL: `https://opencode.ai/inference/go/openai/v1/chat/completions`.
- Model trong payload: `hy4-flash` (ID được duyệt). Dạng `opencode-go/hy4-flash` chỉ dùng trong cấu hình OpenCode, **không** gửi làm giá trị `model` của API. Catalog công khai hiện ghi `hy4-flash-free`; đây là tên của sản phẩm khác, không được thay thế ngầm. Wire ID đúng trên Go cần xác nhận bằng probe được ủy quyền.
- Header: `Authorization: Bearer <key>`, `Content-Type: application/json`, `x-opencode-session: ses_...`, `User-Agent: ai-incident-commander/1.0`.
- Một adapter instance dùng cho một phiên điều tra; session ID không đổi qua các vòng và không lấy từ nội dung user hay evidence. Tạo adapter khác cho phiên/incident/cutoff khác.
- Không bật streaming: payload không có khóa `stream`. Vì vậy không có mảnh tool call/result cần ghép; nếu sau này bật streaming phải kiểm chứng gộp chunk riêng.
- Tool schema từ registry được chiếu sang JSON Schema của function tool; model không thấy hay cấp thêm tham số, scope, SQL, URL hay quyền ghi.
- Ở lượt có tool result, runtime echoes metadata `tool_calls` do chính adapter nhận từ provider: ID, `type`, function name và chuỗi arguments được giữ nguyên. Một message `assistant` đứng trước toàn bộ message `tool` cùng bước; nhiều call giữ đúng thứ tự và ID tương ứng.
- Chứng cứ nạp trước hoặc tái dùng từ turn trước không có tool call của provider thì đi ở kênh dữ liệu, không bao giờ tự tạo message `assistant`/`tool` hay `tool_call_id`. Budget, payload và session ID không đổi vì bổ sung này.
- Đáp án cuối được yêu cầu trong trusted prompt dưới dạng một JSON object với đủ năm phần điều tra; adapter không gửi `response_format`, và hỗ trợ structured output trên route OpenCode Go vẫn chưa được xác minh. JSON sai vẫn bị parser từ chối; citation gate của runtime không đổi.
- Hỗ trợ tool calling của `hy4-flash` qua Go vẫn là giả định cần probe; fixture chỉ chứng minh hình dạng protocol, không chứng minh provider chấp nhận lượt hai.

## Ranh giới module

| Module | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/opencode_go_adapter.py` | Dựng payload Chat Completions, lấy secret qua resolver, gọi HTTP bounded, parse tool call/answer, trả fixed error label. | Quyết định scope/args, thực thi tool, tự retry/fallback, log request/header/body hay lưu secret. |
| `src/incident_investigation/tool_loop.py` | Nhận đề nghị, validate/execute qua dispatcher, sinh `call_id` runtime, ghép result, áp budget và citation gate. | Gọi HTTP hay tin vào tool result do model tự gửi. |
| Runtime/notebook | Cấp resolver, user agent, ranh giới phiên, clock, budget, scope và đích trace được duyệt. | Nhận secret qua chat, ghi key vào source/notebook hay in giá trị. |

`ModelStepFailed` mang một nhãn cố định; `ToolLoop` biến nó thành `stop=ERROR` với `detail` là nhãn đó. Không có văn bản provider, header hay exception thô đi qua ranh giới này.

Adapter có thể nhận `usage_observer` tùy chọn do runtime truyền. Chỉ
`prompt_tokens`, `completion_tokens` và `total_tokens` được chép thành các khóa
số nằm trong allowlist T10; observer này chỉ chạy khi một model step hoàn tất,
và lỗi observer không làm đổi kết quả model.

Nếu response kết thúc với `finish_reason: length`, adapter vẫn dừng bằng nhãn cố
định `OUTPUT_TRUNCATED`. Probe giữ một bản ghi `failed_exchange` riêng, chỉ gồm
lớp đóng `LENGTH` và các bộ đếm token allowlist có trong response đó. Bản ghi
này không tăng `steps_completed`, không ghi đè usage của exchange hoàn tất và
không lưu nội dung response hay trường usage khác.

Request bỏ hẳn `max_tokens`: adapter không đặt trần sinh output do ứng dụng tự
chọn cho mỗi lần gọi. Tài liệu Chat Completions chính thức mô tả trường này là
tùy chọn; giới hạn output và rate limit vốn có của provider/model vẫn tồn tại
và không được gỡ bỏ bởi thay đổi này. Các ghi chú về reservation của Databricks
ở bảng trên áp dụng cho dịch vụ Foundation Model riêng của họ, không phải Go
gateway mà adapter gọi.

Giới hạn byte của response, HTTP timeout và budget iteration/call/payload do
runtime cấu hình vẫn giữ nguyên. Một lượt tiếp diễn thất bại trước đây báo
`LENGTH` với 1.024 completion token, trùng mức trần `max_tokens: 1024` mà adapter
từng gửi. Quan sát này là lý do để bỏ trần ứng dụng, nhưng không chứng minh
nguyên nhân chính xác của lần cắt đó hay việc model đã dùng token reasoning.
Thay đổi request không có nghĩa lần gọi live tiếp theo chắc chắn thành công.

## Ánh xạ một vòng điều phối

1. Runtime đưa `ModelRequest` gồm message do chính runtime dựng, tool schema, các paired result và metadata tool call do adapter trả ở bước trước. Adapter không đoán role từ chữ "system" trong nội dung.
2. `POLICY` → `role: system`; `USER` → `role: user`. Một message runtime `TOOL` chỉ thành `role: tool` khi có tool call tương ứng do provider trả; `tool_call_id` lấy từ `PairedToolResult.protocol_call_id`, không phải `call_id` nội bộ. Nếu thiếu cặp hoặc cặp mâu thuẫn, dừng `UNPAIRED_TOOL_RESULT` / `AMBIGUOUS_CALL_ID`.
3. `tool_calls` từ provider → `ProposedToolCall` với `proposal_id` chính là ID giao thức; arguments được parse từ JSON, còn metadata gốc được giữ để echo. ID trùng hoặc JSON sai dừng tại adapter; dispatcher vẫn kiểm tên/args/scope trước khi đọc nguồn.
4. Vòng sau: một message `assistant` chứa `tool_calls` gốc đứng ngay trước các message `tool` cùng bước, mỗi tool result có đúng `tool_call_id`. Nhiều call trong cùng bước dùng chung một message assistant theo thứ tự provider; metadata lệch ID dừng `ASSISTANT_CALL_MISMATCH`.
5. Chứng cứ preloaded/prior không có provider call thì được gửi dưới dạng user-channel data có nhãn cố định, không tạo role/call authority. Citation gate của runtime mới quyết định answer được công bố.
6. Khi không có tool call, nội dung assistant phải là JSON có các khóa `observed`, `timeline`, `hypotheses`, `gaps`, `next_reads`; mỗi phần là danh sách `{ "text": ..., "citations": [...] }` và có thể có `scope_sha256`. Adapter chuyển thành `FinalAnswer`; citation sai vẫn bị gate chặn.

Ví dụ hình dạng answer synthetic (không có dữ liệu riêng hay nhãn):

```json
{
  "observed": [
    { "text": "alert state = FIRING", "citations": ["cit1_..."] }
  ],
  "hypotheses": [],
  "gaps": [
    { "text": "no deployment observation in scope" }
  ]
}
```

### Nhãn lỗi cố định

| Tình huống | Nhãn |
| --- | --- |
| Không có resolver, resolver trả rỗng hoặc resolver ném lỗi | `AUTH_UNAVAILABLE` (không gửi request) |
| Transport ném lỗi hoặc trả `failed` | `TRANSPORT_FAILED` |
| `401` | `AUTH_FAILED` |
| `403` / `EntitlementError` | `ENTITLEMENT_DENIED` |
| `429` / `RateLimitError` | `RATE_LIMITED` |
| `QuotaExceededError` / `insufficient_quota` | `QUOTA_EXHAUSTED` |
| `400`/`402` khác | `REQUEST_REJECTED` |
| `5xx` hoặc mã khác | `UPSTREAM_FAILED` |
| Thiếu choice, tool call sai hình dạng, answer không parse được | `INVALID_RESPONSE`, `INVALID_TOOL_CALL`, `INVALID_TOOL_ARGS`, `INVALID_ANSWER` |
| Nội dung bị cắt do `finish_reason: length` | `OUTPUT_TRUNCATED` |


Ngoài nhãn cố định, `RunResult.provider_diagnostic` chỉ mang một lớp đóng
`HTTP_400|<error.type hoặc UNLISTED>` (hoặc `HTTP_402|...`) để phân biệt từ chối;
`probe_result` chiếu thành `provider.rejection_class` qua allowlist. Không có
error message, body, header hay credential nào đi qua trường này.

## Secret và an toàn dữ liệu

Không có secret nào nằm trong source, docs, fixture hay artifact. Khi chạy thật, runtime truyền một callable trả về key từ tham chiếu đã được cấp, ví dụ resolver bọc `dbutils.secrets.get(scope=<scope đã duyệt>, key=<key đã duyệt>)` hoặc một biến môi trường được platform điền từ `{{secrets/<scope>/<key>}}`. Adapter gọi resolver ngay trước mỗi request, không bao giờ in, repr hay đưa giá trị vào exception; extension/logging của SDK không được bật để ghi request. T02 chỉ quan sát tên một scope, không liệt kê key hay giá trị, nên tài liệu này không đoán tên key.

Không upload `.env`, không đọc file credentials local và không gửi ground truth, case document hay snippet thô trong payload thử nghiệm. Payload thật mang policy, câu hỏi và envelope tool mà runtime đã dựng; đây là dữ liệu được phép gửi tới provider đã duyệt, không phải bằng chứng rằng egress đã mở.

## Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run pytest tests/test_opencode_go_adapter.py tests/test_tool_calling_orchestration.py tests/test_notebook_entrypoint.py tests/test_usage_observation.py -q
uvx ruff check src/incident_investigation/opencode_go_adapter.py src/incident_investigation/tool_loop.py src/incident_investigation/probe_result.py tests/test_opencode_go_adapter.py tests/test_tool_calling_orchestration.py tests/test_notebook_entrypoint.py --output-format concise
uvx ruff format --check src/incident_investigation/opencode_go_adapter.py src/incident_investigation/tool_loop.py src/incident_investigation/probe_result.py tests/test_opencode_go_adapter.py tests/test_tool_calling_orchestration.py tests/test_notebook_entrypoint.py
```

Bộ kiểm dùng transport giả và fixture synthetic inline: ID được duyệt/model/session/header, role và `tool_call_id`, message assistant echo đúng ID/arguments của một và nhiều tool call, chứng cứ preloaded/prior ở dạng dữ liệu, answer theo contract, auth thiếu dừng trước HTTP, lỗi transport/auth/entitlement/quota/HTTP/malformed chỉ trả nhãn cố định, rejection class chỉ là lớp đóng, tool trùng ID/args sai, schema đóng của registry và vòng `ToolLoop` hoàn chỉnh. Không test nào mở mạng, gọi model, đọc secret thật hay ghi workspace.

## Giới hạn hiện tại

- Chưa có bằng chứng notebook Serverless gọi được host này; lựa chọn route không thiết lập egress, quyền, quota hay retention.
- Chưa kiểm tool calling của `hy4-flash` qua Go, wire ID đúng trên Go, streaming hay chi phí; fixture chỉ chứng minh ánh xạ protocol.
- Không có endpoint Model Serving nào được tạo, cập nhật hoặc giả định tồn tại; không gọi trace SDK hay export.
- Không thay đổi scope, trust policy, citation gate hay giao diện `ResponsesAgent` của T12.

## Tài liệu liên quan

- [Hợp đồng điều tra](agent-investigation-contract.md) — ranh giới adapter model và runtime.
- [Vòng điều phối](tool-calling-orchestration.md) — call ID, budget, citation gate.
- [Chính sách tin cậy](runtime-trust-policy.md) — registry đóng và message không đáng tin.
- [Trace an toàn](safe-trace-recording.md) — projection body-free khi có đích được duyệt.
