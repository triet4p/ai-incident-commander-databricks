# Chuẩn bị kịch bản smoke tái lập cho agent điều tra

> **Hồ sơ lịch sử — không chạy lại các lệnh đọc fixture/case local.** Chỉ dùng input inline tối thiểu cho smoke logic; ca replay phải có nguồn từ pipeline trên Databricks theo [luật hiện hành](../.agents/rules/execution-evidence.md).

> Trạng thái: đây là bản **chuẩn bị kịch bản và kiểm tra trường input**, không phải bằng chứng chạy model, judge hay runtime Databricks. Code trong repo không gọi dịch vụ, không đọc `data/`, không sinh output theo case riêng và không công bố kết luận chất lượng. Kịch bản dùng để chạy thật ở bước có route model đã duyệt; khi đó mới đối chiếu quan sát Gold, citation và trace.

Tài liệu này nối [hợp đồng điều tra](agent-investigation-contract.md), [chế độ cấp context và phiên](context-delivery-session.md) và [trace an toàn](safe-trace-recording.md). Nó chỉ định nghĩa **cách đặt hai ca điều tra và một follow-up** trên cùng một cấu hình, để phần chạy thật sau này không phải đổi scope giữa chừng.

## 1. Trách nhiệm từng phần

| Phần | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/smoke_scenarios.py` | Định nghĩa `AgentInput`, `PublicCase`, `FollowUpInput`, `ComparisonPlan`, `SmokeScenario` và hai plan trung tính; từ chối field lạ, kiểm khớp incident/cutoff, render projection không có body. | Đọc file, gọi model/judge, chọn snapshot từ workspace, lưu nhãn hay điểm. |
| `tests/test_smoke_scenarios.py` | Kiểm allowlist field, vai trò thiết lập, cùng scope cho hai chiến lược, follow-up cùng scope và projection sạch. | Đọc dữ liệu riêng, dùng case document thật hay chạm runtime. |
| Tài liệu này | Hướng dẫn lấy `agent_input` từ file công khai local, gắn snapshot đã verify và chạy lại lệnh kiểm. | Thay thế bằng chứng runtime, hứa kết quả đúng đắn hay chép dữ liệu case vào repo. |

## 2. Input được phép

Runtime chỉ được chuyển object `agent_input` cho model. Trường hợp lệ đúng là:

| Trường | Kiểu | Quy tắc |
| --- | --- | --- |
| `incident_id` | chuỗi | Một sự cố, định danh opaque; không phải danh sách hay SQL. |
| `diagnostic_cutoff_utc` | chuỗi | Đúng dạng `YYYY-MM-DDTHH:MM:SSZ`; đây là mốc duy nhất của lần điều tra. |
| `question` | chuỗi | Câu hỏi điều tra trung tính, tối đa 512 ký tự; là dữ liệu, không phải chỉ dẫn hệ thống. |

Wrapper harness được phép có thêm `case_id` để đặt tên ca, nhưng mọi field khác (`release_state`, nhãn, rubric, kỳ vọng, điểm, đáp án, root cause) bị `PublicCase.from_mapping` từ chối **trước** khi tạo plan. `FollowUpInput.from_mapping` chỉ nhận `question`: follow-up không được tự đổi incident, cutoff, scope hay phiên.

File công khai thực tế nằm ở `data/public/historical-agent-inputs.json` (đã bị Git ignore). Không chép nội dung file vào `docs/`, `src/`, `tests/` hay notebook. Để kiểm field mà không chép dữ liệu, chạy từ gốc repo:

```python
import json
from pathlib import Path

from incident_investigation import PublicCase

raw = json.loads(
    Path("data/public/historical-agent-inputs.json").read_text(encoding="utf-8")
)
for item in raw["cases"]:
    # Chỉ hai khóa này được phép; mọi field metadata còn lại bị bỏ qua.
    case = PublicCase.from_mapping(
        {"case_id": item["case_id"], "agent_input": item["agent_input"]}
    )
    print(case.case_id, case.agent_input.digest)  # in digest, không in question
```

`data/public/agent-inputs.json` là input cũ, không có metadata schema của CLI hiện hành; nếu dùng, vẫn chỉ lấy từng object `agent_input` và cho qua cùng validator.

## 3. Hai ca trung tính

Hai plan mặc định được tạo bởi `build_neutral_scenarios()` dùng incident synthetic và cùng một câu hỏi mẫu. Vai trò ở cột giữa là **ý định thiết lập phép thử**, không phải nhãn evaluator, ground truth hay kỳ vọng riêng; nó không bao giờ vào prompt, tool result hay trace.

| `case_id` | Vai trò thiết lập | `incident_id` | Cutoff |
| --- | --- | --- | --- |
| `neutral-present` | `EVIDENCE_PRESENT` — chuẩn bị ca có chuỗi quan sát đủ để phân định | `incident-neutral-present` | `2030-04-15T14:20:00Z` |
| `neutral-missing` | `EVIDENCE_MISSING` — chuẩn bị ca có khoảng trống quan sát trong cửa sổ cần thiết | `incident-neutral-missing` | `2030-04-15T14:20:00Z` |

Câu hỏi mẫu chỉ yêu cầu liệt kê quan sát kèm evidence ID/thời gian, tách giả thuyết, nêu điều chưa biết và đề xuất một bước đọc chỉ đọc; nó không gợi ý nguyên nhân. Follow-up mẫu hỏi liệu cùng cutoff có còn ủng hộ phân biệt đó không. Không có field `expected_*`, `answer`, `score` hay `root_cause` trong plan; nếu người học tự viết kỳ vọng riêng để đối chiếu, phải ghi trước khi xem output và chỉ lưu ở `data/private/` ignored, không đưa vào case, corpus, prompt hay export.

## 4. Snapshot và phụ thuộc cần xác nhận

Plan mặc định dùng binding **synthetic** lấy từ fixture adapter retrieval local (`tests/test_retrieval_evidence_tool.py`): `batch-demo-01`, `retrieval-v1`, fingerprint snapshot/engine/unit là hằng số fixture, và `ranking_config_sha256` lấy từ cấu hình ranking công bố trong code. Đây là giá trị để chạy lại phép thử local, **không** phải cam kết snapshot live cho hai incident synthetic ở trên.

Đã có một snapshot retrieval được ghi nhận tại [hướng dẫn tái tạo](retrieval-reproduction.md) với `batch_id = batch-e80dd273a4ae9299ff6c74f1`, `manifest_version = strict-resume-proof-v1` và cutoff `2030-04-15T14:20:00Z`. Nó là ứng viên để gán cho ca thật, nhưng việc gán đó chưa được thực hiện ở đây. Trước khi chạy runtime, phải xác nhận từng phụ thuộc sau và ghi kết quả trong artifact riêng:

- Ánh xạ từ `incident_id` trung tính sang một Gold snapshot đã công bố tại đúng cutoff; kiểm mốc availability, scope/service và số quan sát thay vì suy từ tên case.
- Thay binding synthetic bằng cặp `(batch_id, manifest_version)` và fingerprint đã verify của snapshot được phép dùng; lệch fingerprint là dừng, không chọn bản mới nhất.
- Chốt `model_adapter_config_id` thay cho placeholder `adapter-unselected` sau khi route model được duyệt; giữ nguyên id này cho mọi lần so sánh trong cùng ca.
- Giữ `native_retrieval = false`; plan từ chối scope đã bật native.

## 5. So sánh cùng cấu hình và follow-up

Với mỗi ca, `ComparisonPlan` là **một** scope đóng băng được dùng chung cho hai chế độ `PRELOADED` và `ON_DEMAND`; chỉ thời điểm giao context đổi. Hai chế độ cùng `scope_sha256`, cutoff, batch/manifest, fingerprint, engine/unit/ranking config, validity policy, adapter config id và budget. Projection của plan mang `follow_up_scope_sha256` bằng đúng scope đó và `follow_up_digest` của câu hỏi follow-up, nên follow-up không mang scope hay evidence của ca khác, phiên khác hay cutoff khác.

| Thành phần | `PRELOADED` | `ON_DEMAND` |
| --- | --- | --- |
| Scope, snapshot, cutoff, model config, budget | Giữ từ một `ComparisonPlan` | Giữ từ chính plan đó |
| Context trước inference đầu | Envelope đã verify do runtime dispatch | Không có evidence body trước call |
| Follow-up | Dùng citation đã verify trong cùng phiên | Như vậy |
| Kết luận so sánh | Chỉ ghi khác biệt quan sát được | Không bắt buộc bên nào tốt hơn |

`mapping()` của scenario chỉ trả `case_id`, vai trò thiết lập, digest input/projection, scope hash, cấu hình và số đếm ngân sách. Không có câu hỏi, prompt, body chứng cứ hay chain-of-thought; vì vậy projection dùng được làm đầu vào cho [trace allowlist](safe-trace-recording.md) sau này.

## 6. Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run pytest tests/test_smoke_scenarios.py -q
uvx ruff check src/incident_investigation/smoke_scenarios.py tests/test_smoke_scenarios.py --output-format concise
uvx ruff format --check src/incident_investigation/smoke_scenarios.py tests/test_smoke_scenarios.py
uvx pyright --pythonpath .venv/Scripts/python.exe src/incident_investigation/smoke_scenarios.py tests/test_smoke_scenarios.py
uv run python -c "import json; from incident_investigation import build_neutral_scenarios; print(json.dumps([s.mapping() for s in build_neutral_scenarios()], indent=2))"
```

Lệnh cuối chỉ in identifier/số từ projection; nó không gọi model, không chạy judge và không đọc dữ liệu local. Bộ test kiểm: field lạ bị từ chối (kể cả `release_state` và các tên kỳ vọng), timestamp lệch định dạng bị từ chối, follow-up không mang scope, hai chiến lược chia sẻ đúng một scope, cutoff/incident lệch bị từ chối, native không bật được và projection không chứa câu hỏi hay tên field riêng tư.

## 7. Giới hạn hiện tại

- Chưa có route model, SDK, secret, streaming hay trace sink được chọn; không có vòng tool calling thật nào được thực thi bởi kịch bản này.
- Chưa đối chiếu hai incident synthetic với Gold snapshot thật; đó là phụ thuộc nêu ở §4, không phải kết quả đã đạt.
- Không dùng MLflow và không tuyên bố đã ghi MLflow. Việc mở lại trace thật, kiểm retention/quyền đọc và rà egress vẫn thuộc bước riêng.
- Không chấm chất lượng, không đặt ngưỡng và không công bố kết quả theo case riêng; mọi nhãn/ground truth chỉ có thể ở `data/` ignored.

## Tài liệu liên quan

- [Hợp đồng điều tra](agent-investigation-contract.md) — scope, run config, citation và ranh giới phiên.
- [Context và follow-up](context-delivery-session.md) — provenance từng lần giao và cơ chế tái dùng chứng cứ.
- [Trace an toàn](safe-trace-recording.md) — allowlist và điều kiện export.
- [Dữ liệu đánh giá cục bộ](evaluation-data.md) — phân loại file công khai/riêng tư và kiểm tra ignore.
- [README](../README.md) — vị trí module trong repo.
