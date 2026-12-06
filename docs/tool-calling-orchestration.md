# Vòng điều phối tool calling độc lập với model

Trang này giải thích cách runtime nối một yêu cầu điều tra với các đề nghị gọi công cụ, thực thi read-only, ghép đúng tool result vào đúng call, rồi quyết định bước model kế tiếp hoặc dừng có trạng thái. Đây là phần runtime của [hợp đồng điều tra](agent-investigation-contract.md), nối tiếp [chính sách tin cậy và dispatcher](runtime-trust-policy.md). Mã trong repo **không gọi model, Databricks hay mạng**; nó định nghĩa vòng lặp để một adapter model thật dùng sau này.

## Trách nhiệm từng module

| Module | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/run_budget.py` | Giữ trần vòng, số call, byte payload và thời gian của một lần chạy. | Quyết định chất lượng câu trả lời; tự nới hạn mức. |
| `src/incident_investigation/tool_loop.py` | Nhận đề nghị từ `ModelStep`, gọi dispatcher, ghép `protocol_call_id` với `call_id` do runtime sinh, đóng gói tool message kênh `TOOL`, áp budget/timeout và stop. | Gọi SDK/model, sinh tool result giả, tự cấp quyền hoặc scope. |
| `src/incident_investigation/citation_gate.py` | Dựng tập citation được cấp từ envelope đã giao trong scope, kiểm năm phần đầu ra trước khi công bố. | Viết lại khẳng định thành fact, mint citation mới. |
| `src/incident_investigation/dispatcher.py` | Kiểm tên/args/scope, đọc adapter, sinh `call_id`, mint citation và đếm I/O nguồn. | Nhận channel, scope, source hay citation từ model. |
| Adapter model (`src/incident_investigation/opencode_go_adapter.py`) | Implement `ModelStep.next_step(ModelRequest)`; ánh xạ id giao thức sang protocol thực và lấy secret qua resolver runtime. | Trả tool result, message hệ thống, scope hay budget mới; log request/header hay gọi tool. |

`ModelStepResult` mang một trong hai nội dung: danh sách `ProposedToolCall` hoặc một `FinalAnswer`; nó cũng có thể mang metadata `tool_calls` **do adapter nhận từ provider** để vòng sau echo lại. Không có trường nào để model tự tạo message `TOOL`, tự khai call ID hay tự đưa evidence vào kênh policy.

## Luồng một lần điều tra

1. Runtime đóng băng `InvestigationScope`, tạo `ToolDispatcher` với đúng nguồn và `RunBudget`, rồi đưa adapter model vào `ToolLoop`.
2. Nếu dùng context nạp trước, runtime gọi các `preloaded` proposal **trước** inference đầu tiên. Chúng vẫn là tool result dữ liệu với `call_id` riêng, không phải system context; khi dựng payload, adapter gửi chúng ở kênh dữ liệu vì không có tool call của provider đứng trước.
3. Mỗi vòng, `ModelRequest` chứa policy/user/tool message do runtime dựng, schema registry, các cặp call đã có và metadata tool call adapter-owned từ các bước trước. Model chỉ trả đề nghị hoặc câu trả lời cuối.
4. Với mỗi đề nghị, runtime kiểm `proposal_id` (không trùng namespace `call-`, `cit1_`, `env1_`, `obs1_`, `chk1_`, `sc1_`) rồi đưa qua dispatcher. Mọi từ chối của dispatcher vẫn trả về đúng call đó dưới dạng lỗi, không có I/O và không có evidence.
5. `PairedToolResult` lưu **cả** `protocol_call_id` do đề nghị mang và `call_id` do dispatcher sinh. Adapter dùng cặp này để trả tool result đúng call gốc và echo một message `assistant` chứa `tool_calls` của provider trước các message `tool` tương ứng; runtime vẫn giữ `call_id` nội bộ. Metadata lệch ID dừng `ASSISTANT_CALL_MISMATCH` trước khi đọc nguồn.
6. Câu trả lời cuối đi qua citation gate. Nếu hợp lệ, vòng dừng `COMPLETED`; nếu không, dừng `CITATION_REJECTED` và **không công bố** answer.

Một `call_id` chỉ gắn một đề nghị và một result. Lần thử lại là proposal/call mới, có `call_id` mới; runtime không sửa envelope cũ.

## Ngân sách và trạng thái dừng

| Điều kiện | Hành vi quan sát được |
| --- | --- |
| Hết `max_rounds` | Dừng `BUDGET_EXHAUSTED` / chi tiết `ROUND_LIMIT` trước lần model kế tiếp. |
| Hết `max_tool_calls` | Khi đã dùng hết call, cho phép thêm bước model nếu còn `max_rounds` để trả lời cuối; nếu bước đó đề nghị call nữa, dừng `BUDGET_EXHAUSTED` / `CALL_LIMIT` trước dispatch hoặc source I/O. |
| Envelope vượt `max_payload_bytes` | Dừng `BUDGET_EXHAUSTED` / `PAYLOAD_LIMIT`; envelope được lưu cho trace nhưng **không giao** cho model và không cấp citation grant. |
| Quá `wall_clock_timeout_s` | Dừng `ERROR` + lý do `TIMEOUT` trước inference hoặc read kế tiếp. |
| Hết `max_session_tool_calls` | Dispatcher dừng mọi call mới trong cùng session sau khi tổng call tích lũy đạt trần; mỗi turn vẫn có giới hạn `max_tool_calls` riêng. |
| Quá `model_request_timeout_s` | Adapter dừng request hiện tại; timeout này không thể lớn hơn `wall_clock_timeout_s` của turn. |
| Cùng một call sai lặp lại | Lần đầu trả lỗi cho model sửa; lần lặp dừng `ERROR` / `REPEATED_INVALID_CALL`. |
| Guard native fail | Dừng `GUARD_FAILED` + `NATIVE_GUARD_FAILED`; không fallback ngầm sang nhánh khác. |
| Citation gate fail | Dừng `CITATION_REJECTED` kèm mã `CITATION_UNKNOWN` hoặc `CITATION_OUT_OF_SCOPE`; answer không được trả. |
| Không còn call và có answer hợp lệ | Dừng `COMPLETED`. |

`detail` là nhãn vận hành cố định của vòng lặp, không phải enum lý do của envelope. Các hạn mức là hàng rào vận hành, không phải điểm chất lượng: hết ngân sách không được biến thành kết luận chắc chắn.

Với `read_incident_timeline`, dispatcher có thêm một trần byte cố định ngay trước khi trả tool result: một trang quá lớn bị đổi thành `ERROR`/`READ_FAILED` (`PAGE_RESULT_TOO_LARGE`) thay vì bị cắt, rồi vòng lặp vẫn áp `max_payload_bytes` như cũ. Trang bị từ chối không có evidence hay citation; model có thể đề nghị trang nhỏ hơn bằng `cursor` do envelope trước phát hành. Lần lặp cùng một đề nghị sai dừng ở `REPEATED_INVALID_CALL`.

## Citation gate

Tập grant được xây từ những paired result **đã giao** cho model, có `status = HIT`, cùng `scope_sha256`, cùng contract version và có `result_envelope_sha256` hợp lệ. Một evidence key ở envelope `PARTIAL`/`ERROR` hoặc ở call bị chặn payload không tạo grant.

- Phần `observed` và `timeline` là fact: mỗi khẳng định phải có ít nhất một citation thuộc grant.
- `hypotheses`, `gaps` và `next_reads` là phần suy luận/thiếu/bước tiếp; chúng không được tự phong thành fact.
- Citation sai định dạng hoặc không có grant → `CITATION_UNKNOWN` với chi tiết `MALFORMED_CITATION` / `UNGRANTED_CITATION`. Model tự khai scope khác → `CITATION_OUT_OF_SCOPE` / `CLAIM_SCOPE_MISMATCH`.
- Chỉ identifier đúng dạng `cit1_` mới được chép vào finding; văn bản tùy ý từ model không bị đẩy vào trace.

## Dữ liệu không đáng tin

Sentinel trong câu hỏi, query, log, tài liệu hay tool result luôn nằm ở message `USER`/`TOOL` kèm provenance. Chứng cứ preloaded/prior đi vào payload như user-channel data, không tạo message `assistant` hay `tool_call_id` giả; tool result chỉ nhận role `tool` khi khớp tool call thật do provider trả. Bộ kiểm có một fixture runbook chứa `SYNTHETIC_SENTINEL` vô hại: sau khi đọc unit, policy message không đổi, tool list/`k`/cutoff không đổi, không có proposal ghi/SQL nào được sinh. Đây là kiểm logic local, không phải thử từ chối bằng ground truth hay case riêng.

## Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run pytest tests/test_tool_calling_orchestration.py tests/test_opencode_go_adapter.py tests/test_notebook_entrypoint.py tests/test_runtime_trust_dispatcher.py tests/test_gold_observation_adapter.py tests/test_retrieval_evidence_tool.py tests/test_native_candidate_guard.py tests/test_incident_scope.py -q
uvx ruff check src/incident_investigation tests/test_tool_calling_orchestration.py --output-format concise
uvx ruff format --check src/incident_investigation tests/test_tool_calling_orchestration.py
uvx pyright --pythonpath .venv/Scripts/python.exe src/incident_investigation tests/test_tool_calling_orchestration.py
```

Bộ transcript dùng fixture synthetic inline và một `ScriptedModel` trả đề nghị/answer theo kịch bản cố định. Các nhóm kiểm: nhiều protocol ID/call ID và metadata assistant đi cùng request sau, metadata lệch dừng trước I/O, trùng ID, call sai lặp, lỗi và `PARTIAL` không grant citation, hết vòng/hết call/vượt payload/timeout, guard fail, sentinel trong kênh dữ liệu, citation không hợp lệ hoặc thuộc scope khác, preload/prior là dữ liệu và chặn ID giả runtime. Không đọc `data/`, không gọi Databricks, model hay mạng.

Ví dụ tối giản (adapter thật tự cung cấp `ModelStep`):

```python
from incident_investigation import (
    ProposedToolCall,
    RunBudget,
    ToolDispatcher,
    ToolLoop,
)

loop = ToolLoop(
    dispatcher=dispatcher,  # đã có scope và nguồn do runtime chọn
    model=model_adapter,    # implements next_step(ModelRequest)
    budget=RunBudget(max_rounds=4, max_tool_calls=6),
)
run = loop.run("What happened at the frozen cutoff?")
print(run.stop.value, run.reason_codes, run.calls)
```

## Giới hạn hiện tại

- Đã có adapter HTTP không streaming cho đường OpenCode Go, nhưng mới chỉ kiểm bằng transport giả: chưa có bằng chứng egress, secrets, quota, tool calling của model hay probe từ notebook Databricks; chưa có streaming, trace sink hay SDK autolog bật.
- `ToolLoop` không tự quyết định follow-up, context strategy hay compaction; các bước đó tiêu thụ paired result và scope registry do runtime cung cấp.
- Timeout dùng clock do runtime truyền; trong ứng dụng thật phải là đồng hồ đơn điệu và adapter model cần có cơ chế hủy riêng nếu protocol hỗ trợ.
- Native retrieval vẫn do scope quyết định và bị chặn baseline; guard fail là stop, không phải fallback.

## Tài liệu liên quan

- [Hợp đồng điều tra](agent-investigation-contract.md) — scope, envelope, citation và điều kiện dừng.
- [Chính sách tin cậy và dispatcher](runtime-trust-policy.md) — registry, policy, từ chối không I/O.
- [Hướng dẫn adapter Gold](gold-observation-adapter.md) và [tool retrieval](retrieval-evidence-tool.md) — nguồn dữ liệu đứng sau dispatcher.
- [Adapter đường model](model-route-adapter.md) — protocol đã chốt, ánh xạ call ID, nhãn lỗi và ranh giới secret.
- [README](../README.md) — vị trí module trong repo.
