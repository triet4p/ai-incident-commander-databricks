# Hai chế độ cấp context và follow-up trong một phiên điều tra

Trang này giải thích cách runtime cấp chứng cứ cho model theo hai chiến lược `PRELOADED` và `ON_DEMAND`, cách ghi nguồn gốc trên **từng lần giao**, và cách follow-up trong cùng phiên dùng lại chứng cứ đã verify mà không tạo memory xuyên phiên. Đây là phần tiêu thụ [vòng điều phối](tool-calling-orchestration.md), [dispatcher tin cậy](runtime-trust-policy.md), [adapter Gold](gold-observation-adapter.md) và [tool retrieval](retrieval-evidence-tool.md). Mã trong repo **không gọi model, Databricks hay mạng**; các kiểm là transcript synthetic xác định.

## Trách nhiệm từng module

| Module | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/context_delivery.py` | Định nghĩa `ContextCaps`, `ContextDelivery` và `DeliveryLedger`; ghi chiến lược, provenance, hạn mức và tập citation được cấp cho mỗi envelope đã giao. | Đọc nguồn, gọi model, mint citation mới hoặc lưu state toàn cục. |
| `src/incident_investigation/investigation_session.py` | Giữ scope, dispatcher, budget và ledger của **một** phiên; điều khiển lượt đầu và follow-up; kiểm citation tái dùng. | Ghi đĩa, tạo phiên khác, đổi scope/cutoff hay cấp quyền mới. |
| `src/incident_investigation/tool_loop.py` | Nhận `prior_results` do phiên truyền vào để citation gate công nhận chứng cứ đã giao ở lượt trước. | Tự quyết chiến lược context, tự chọn chứng cứ từ phiên khác hoặc re-dispatch result cũ. |
| `native_context.py` (`ContextMode`) | Cung cấp enum chiến lược dùng chung; không định nghĩa lại ở đây. | Quyết định nội dung payload của vòng điều tra. |

`ContextMode` được tái dùng từ phần guard native: `PRELOADED` và `ON_DEMAND` là run config, **không** nằm trong `scope_sha256`. Vì vậy khi so sánh hai chiến lược trên cùng case, scope, snapshot, cutoff, model config và budget đều giữ nguyên; chỉ thời điểm cấp context đổi.

## Hai chiến lược, một hợp đồng chứng cứ

| | `PRELOADED` | `ON_DEMAND` |
| --- | --- | --- |
| Thời điểm | Runtime dispatch các proposal `preload_plan` **trước** inference đầu tiên. | Không có envelope nào trước call; model đề nghị tool rồi runtime mới dispatch. |
| Envelope | Cùng schema, cùng dispatcher, cùng budget và cùng adapter đã verify. | Như vậy. |
| Citation | Runtime mint theo envelope preload, gắn `call_id` riêng. | Runtime mint theo envelope on-demand. |
| Dữ liệu gửi model | Tool message kênh `TOOL`, không phải system/policy. | Như vậy, chỉ xuất hiện sau call. |

Một proposal nạp trước vẫn đi qua dispatcher: tên, args, scope, hạn mức và trạng thái được kiểm như call thông thường. `ON_DEMAND` khởi tạo với `preload_plan` không rỗng bị từ chối ngay, không dispatch và không có I/O. Không chiến lược nào đưa hit chưa verify, revision xung đột hay `PARTIAL`/`ERROR` vào tập có citation.

Ở notebook điều tra, plan này đến từ widget `preload_plan_json` (mặc định trống): notebook parse bằng `parse_preload_plan_json()` thành `tuple[ProposedToolCall]` và truyền vào `NotebookConfig`, không tự thêm logic dispatch riêng. Plan trống giữ hành vi on-demand; `PRELOADED` với plan trống không preload chứng cứ nào.

## Provenance trên mỗi lần giao

Mỗi `ContextDelivery` ghi: `session_id`, `turn_index`, `strategy`, `scope_sha256`, `as_of_utc`, `call_id`, `tool_name`, `status`, `envelope_sha256`, `evidence_keys`, `citations`, `delivered`, `payload_bytes`, `caps` và `limits_applied` lấy từ envelope. Đây là projection chỉ identifier/số đếm: không chứa snippet, prompt, nhãn hay ground truth.

`ContextCaps` gồm `max_rounds`, `max_tool_calls` và `max_payload_bytes`, tạo từ `RunBudget` và dùng chung cho hai chiến lược. Hạn mức của riêng từng call (ví dụ `page_size`, `max_rows_per_call`) vẫn nằm nguyên trong `limits_applied` của envelope; ledger không tự nới hay thay thế hạn mức. Một envelope vượt trần payload được ghi lại để trace nhưng `delivered = False`, không tạo citation grant và không vào tập tái dùng.

Trần `page_size` do runtime sở hữu cũng xuất hiện trong `limits_applied`; dispatcher từ chối trước I/O nếu proposal vượt trần, nên ledger không ghi nhận một phần trang bị cắt ngầm. Một envelope bị từ chối vì trần byte không được giao và không tạo citation grant.

`citable` chỉ đúng khi result thực sự được giao cho model, có `status = HIT`, có evidence key và envelope hash hợp lệ. `DeliveryLedger.for_citation()` trả bản ghi chỉ khi các điều kiện đó đạt; citation lạ, sai scope hoặc từ envelope chưa verify đều không resolve.

## Vòng đời phiên và follow-up

```python
from incident_investigation import (
    ContextMode,
    InvestigationSession,
    ProposedToolCall,
    RunBudget,
)

session = InvestigationSession(
    session_id="sess-demo-01",
    scope=scope,                     # do runtime đóng băng từ config đã duyệt
    dispatcher=dispatcher,           # phải có cùng scope_sha256
    model=model_adapter,             # implement ModelStep.next_step
    strategy=ContextMode.PRELOADED,
    budget=RunBudget(max_rounds=4, max_tool_calls=6),
    preload_plan=(
        ProposedToolCall("search_evidence", {"query_text": "checkout runbook"}, "pre.search"),
    ),
)
first = session.ask("What does the runbook say?")
citation = session.eligible_citations()[0]
follow_up = session.follow_up("Does that still hold?", reuse=(citation,))
```

1. `ask()` chỉ chạy lượt đầu. Với `PRELOADED`, các call được dispatch trước rồi mới gọi `ModelStep`; với `ON_DEMAND`, request đầu không có tool message hay evidence body.
2. `follow_up()` yêu cầu đã có lượt trước. `reuse=()` mang theo mọi citation đã verify của phiên; truyền danh sách citation thì chỉ mang các envelope tương ứng.
3. Prior result được tìm trong các turn **của chính phiên này**, không nhận từ đối số bên ngoài. `ToolLoop` kiểm lại trạng thái `HIT`, contract version và `scope_sha256` trước khi cho citation đó vào gate.
4. Model có thể thêm call mới trong follow-up. Envelope mới được ghi với `turn_index` và `strategy` riêng; budget và citation gate vẫn như lượt đầu.
5. Mọi state nằm trong instance `InvestigationSession`. Không có module-level registry, file trace hay memory xuyên phiên; tạo session khác là ledger rỗng.

Isolation theo scope được bảo đảm ở hai lớp: constructor từ chối dispatcher có `scope_sha256` khác scope của phiên, và citation phải resolve trong ledger của chính phiên đó.

| Thay đổi | Hành vi |
| --- | --- |
| Khác `session_id` / `investigation_id` | Scope/call id khác, citation không resolve; `SessionEvidenceRejected` / `CITATION_OUT_OF_SESSION`, không gọi model. |
| Khác `incident_id`, service, environment hoặc snapshot | `scope_sha256` đổi; phải tạo dispatcher và phiên mới, không thừa hưởng evidence. |
| Khác `diagnostic_cutoff_utc` | Scope mới; availability/validity được lọc lại từ đầu, không dùng result của cutoff cũ. |
| Citation lặp trong một lần `reuse` | Từ chối `DUPLICATE_REUSE_CITATION`, không dispatch. |

## Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run pytest tests/test_context_delivery_session.py tests/test_tool_calling_orchestration.py -q
uvx ruff check src/incident_investigation tests/test_context_delivery_session.py --output-format concise
uvx ruff format --check src/incident_investigation tests/test_context_delivery_session.py
uvx pyright --pythonpath .venv/Scripts/python.exe src/incident_investigation tests/test_context_delivery_session.py
```

Bộ kiểm dùng document/Gold fixture synthetic inline và `ScriptedModel` trả đề nghị hoặc answer theo transcript cố định. Các nhóm kiểm: preloaded có evidence trước inference đầu, on-demand không có retrieval body trước call, hai chiến lược cùng evidence key/`as_of`/caps, follow-up tái dùng không đọc nguồn lại, follow-up thêm call với provenance từng turn, từ chối citation của phiên/incident/cutoff khác, loại envelope `PARTIAL` và chặn payload vượt trần ở cả hai chiến lược.

## Giới hạn hiện tại

- Chưa có adapter model/SDK, HTTP, secret, streaming, trace sink hay probe từ notebook Databricks; transcript local không thay vòng gọi runtime thật.
- `InvestigationSession` không lưu state giữa các tiến trình và không có compaction; nếu tắt context giữa lượt, chứng cứ đã cite vẫn phải nằm trong registry của phiên, nếu không citation gate sẽ từ chối.
- `ContextDelivery.mapping()` là projection body-free để trace sau này; task này chưa ghi hay export trace, và không dùng nền tảng trace nào.
- Native retrieval vẫn mặc định tắt; chiến lược context không bật nhánh native và không thay guard as-of.

## Tài liệu liên quan

- [Hợp đồng điều tra](agent-investigation-contract.md) — scope, run config, delivery registry, follow-up và bốn bước truy citation.
- [Vòng điều phối](tool-calling-orchestration.md) — call/result pairing, budget và citation gate.
- [Chính sách tin cậy](runtime-trust-policy.md) — kênh policy/user/tool và từ chối không I/O.
- [Tool retrieval](retrieval-evidence-tool.md) và [adapter Gold](gold-observation-adapter.md) — nguồn chứng cứ phía sau dispatcher.
- [README](../README.md) — vị trí module trong repo.
